module Ordering

// Does cleanup order matter? Three workers stage rows in a shared table. On failure a worker rolls its rows
// back (150 ms). On interruption a worker checkpoints the table so a retry can resume from it. A checkpoint
// taken while the failed worker is still rolling back records rows that are about to disappear.

open System
open System.Collections.Generic
open System.Diagnostics
open System.Threading
open System.Threading.Tasks
open Axial

type Event = { ms: int64; node: int; kind: string }
type Checkpoint = { worker: int; ms: int64; rows: int array }
type Result = { mode: string; failed: int; checkpoints: Checkpoint array; phantomRows: int array; returnedMs: int64; events: Event array }

let workers = [1; 2; 3]
let failing = 2
let rowsOf w = [ for i in 0..4 -> w * 10 + i ]
let failAtMs = 100
let workMs = 2000
let rollbackStepMs = 30
let checkpointMs = 20

type Staging() =
    let gate = obj ()
    let rows = HashSet<int>()
    member _.Add r = lock gate (fun () -> rows.Add r |> ignore)
    member _.Remove r = lock gate (fun () -> rows.Remove r |> ignore)
    member _.Snapshot() = lock gate (fun () -> Seq.toArray rows |> Array.sort)

type private Recorder() =
    let clock = Stopwatch.StartNew()
    let events = ResizeArray<Event>()
    let checkpoints = ResizeArray<Checkpoint>()
    member val Staging = Staging()
    member _.Now = clock.ElapsedMilliseconds
    member _.Emit node kind = lock events (fun () -> events.Add { ms = clock.ElapsedMilliseconds; node = node; kind = kind })
    member this.Checkpoint w rows = lock checkpoints (fun () -> checkpoints.Add { worker = w; ms = this.Now; rows = rows })
    member _.Events = lock events (fun () -> events.ToArray())
    member _.Checkpoints = lock checkpoints (fun () -> checkpoints.ToArray())

// ---------------------------------------------------------------------------
// Tasks. `cancelAtRaise` cancels siblings where the failure is raised, before the worker's own rollback.
// Otherwise a wrapper cancels once the child task has finished, i.e. after its rollback: the same order Axial uses.
// ---------------------------------------------------------------------------

let private taskRun (r: Recorder) cancelAtRaise = task {
    use cts = new CancellationTokenSource()
    let worker w = task {
        for row in rowsOf w do r.Staging.Add row
        r.Emit w "staged"
        try
            do! Task.Delay((if w = failing then failAtMs else workMs), cts.Token)
            if w = failing then
                r.Emit w "failed"
                if cancelAtRaise then cts.Cancel()
                failwith $"worker {w} failed"
            r.Emit w "committed"
        with
        | :? OperationCanceledException as e ->
            r.Emit w "interrupted"
            let rows = r.Staging.Snapshot()
            do! Task.Delay checkpointMs
            r.Checkpoint w rows
            r.Emit w "checkpointed"
            return raise e
        | e ->
            for row in rowsOf w do
                do! Task.Delay rollbackStepMs
                r.Staging.Remove row
            r.Emit w "rolled-back"
            return raise e
    }
    let supervised (child: Task) : Task = task {
        try do! child
        with e ->
            if not (e :? OperationCanceledException) then cts.Cancel()
            return raise e
    }
    try do! Task.WhenAll [ for w in workers -> supervised (worker w) ]
    with _ -> ()
}

// ---------------------------------------------------------------------------
// Axial: the exit-dependent cleanup is an onExit handler.
// ---------------------------------------------------------------------------

let private axialRun (r: Recorder) : Flow<unit, string, unit> =
    let note w kind = Flow.sync (fun () -> r.Emit w kind)
    let rollback w : Flow<unit, Never, unit> =
        flow {
            for row in rowsOf w do
                do! Flow.sleep (TimeSpan.FromMilliseconds(float rollbackStepMs))
                r.Staging.Remove row
            r.Emit w "rolled-back"
        }
    let checkpoint w : Flow<unit, Never, unit> =
        flow {
            let rows = r.Staging.Snapshot()
            do! Flow.sleep (TimeSpan.FromMilliseconds(float checkpointMs))
            r.Checkpoint w rows
            r.Emit w "checkpointed"
        }
    let worker w =
        flow {
            do! Flow.sync (fun () ->
                for row in rowsOf w do r.Staging.Add row
                r.Emit w "staged")
            do! Flow.sleep (TimeSpan.FromMilliseconds(float (if w = failing then failAtMs else workMs)))
            if w = failing then
                do! note w "failed"
                return! Flow.fail $"worker {w} failed"
            do! note w "committed"
        }
        |> Flow.onExit (function
            | Exit.Success () -> Flow.ok ()
            | Exit.Failure cause when Cause.isInterrupted cause && List.isEmpty (Cause.failures cause) && List.isEmpty (Cause.defects cause) -> note w "interrupted" |> Flow.bind (fun () -> checkpoint w)
            | Exit.Failure _ -> rollback w)
    workers |> List.map worker |> Flow.sequencePar |> Flow.map ignore

let modes = [ "Tasks: cancel at raise"; "Tasks: cancel after child exits"; "Axial" ]

let runOne mode =
    let r = Recorder()
    match mode with
    | "Axial" -> App.run () (axialRun r) |> Async.RunSynchronously |> ignore
    | m -> (taskRun r (m = "Tasks: cancel at raise")).GetAwaiter().GetResult()
    let returnedMs = r.Now
    r.Emit 0 "returned"
    let checkpoints = r.Checkpoints
    let phantom = checkpoints |> Array.collect _.rows |> Array.filter (fun row -> row / 10 = failing) |> Array.distinct |> Array.sort
    { mode = mode; failed = failing; checkpoints = checkpoints; phantomRows = phantom; returnedMs = returnedMs; events = r.Events }

let run () = [| for m in modes -> runOne m |]
