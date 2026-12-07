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

type Checkpoint = {
    worker: int
    ms: int64
    rows: int array
}

type Result = {
    mode: string
    failed: int
    checkpoints: Checkpoint array
    phantomRows: int array
    returnedMs: int64
    events: Event array
}

let workers = [ 1; 2; 3 ]
let failing = 2

let rowsOf workerId = [ for offset in 0..4 -> workerId * 10 + offset ]

let failAtMs = 100
let workMs = 2000
let rollbackStepMs = 30
let checkpointMs = 20

type Staging() =
    let gate = obj ()
    let rows = HashSet<int>()

    member _.Add row =
        lock gate (fun () -> rows.Add row |> ignore)

    member _.Remove row =
        lock gate (fun () -> rows.Remove row |> ignore)

    member _.Snapshot() =
        lock gate (fun () -> Seq.toArray rows |> Array.sort)

type private Recorder() =
    let clock = Stopwatch.StartNew()
    let events = ResizeArray<Event>()
    let checkpoints = ResizeArray<Checkpoint>()
    member val Staging = Staging()
    member _.Now = clock.ElapsedMilliseconds

    member _.Emit node kind =
        lock events (fun () ->
            events.Add {
                ms = clock.ElapsedMilliseconds
                node = node
                kind = kind
            })

    member this.Checkpoint workerId rows =
        lock checkpoints (fun () ->
            checkpoints.Add {
                worker = workerId
                ms = this.Now
                rows = rows
            })

    member _.Events = lock events (fun () -> events.ToArray())
    member _.Checkpoints = lock checkpoints (fun () -> checkpoints.ToArray())

// ---------------------------------------------------------------------------
// Tasks. `cancelAtRaise` cancels siblings where the failure is raised, before the worker's own rollback.
// Otherwise a wrapper cancels once the child task has finished, i.e. after its rollback: the same order Axial uses.
// ---------------------------------------------------------------------------

let private taskRun (recorder: Recorder) cancelAtRaise =
    task {
        use cts = new CancellationTokenSource()

        let worker workerId =
            task {
                for row in rowsOf workerId do
                    recorder.Staging.Add row

                recorder.Emit workerId "staged"

                try
                    do! Task.Delay((if workerId = failing then failAtMs else workMs), cts.Token)

                    if workerId = failing then
                        recorder.Emit workerId "failed"

                        if cancelAtRaise then
                            cts.Cancel()

                        failwith $"worker {workerId} failed"

                    recorder.Emit workerId "committed"
                with
                | :? OperationCanceledException as error ->
                    recorder.Emit workerId "interrupted"
                    let rows = recorder.Staging.Snapshot()
                    do! Task.Delay checkpointMs
                    recorder.Checkpoint workerId rows
                    recorder.Emit workerId "checkpointed"
                    return raise error
                | error ->
                    for row in rowsOf workerId do
                        do! Task.Delay rollbackStepMs
                        recorder.Staging.Remove row

                    recorder.Emit workerId "rolled-back"
                    return raise error
            }

        let supervised (child: Task) : Task =
            task {
                try
                    do! child
                with error ->
                    if not (error :? OperationCanceledException) then
                        cts.Cancel()

                    return raise error
            }

        try
            do! Task.WhenAll [ for workerId in workers -> supervised (worker workerId) ]
        with _ ->
            ()
    }

// ---------------------------------------------------------------------------
// Axial: the exit-dependent cleanup is an onExit handler.
// ---------------------------------------------------------------------------

let private axialRun (recorder: Recorder) : Flow<unit, string, unit> =
    /// emit as a Flow step: runs when the flow runs, not when built.
    let note workerId kind =
        Flow.sync (fun () -> recorder.Emit workerId kind)

    let rollback workerId : Flow<unit, Never, unit> =
        flow {
            for row in rowsOf workerId do
                do! Flow.sleep (TimeSpan.FromMilliseconds(float rollbackStepMs))
                recorder.Staging.Remove row

            recorder.Emit workerId "rolled-back"
        }

    let checkpoint workerId : Flow<unit, Never, unit> =
        flow {
            let rows = recorder.Staging.Snapshot()
            do! Flow.sleep (TimeSpan.FromMilliseconds(float checkpointMs))
            recorder.Checkpoint workerId rows
            recorder.Emit workerId "checkpointed"
        }

    let worker workerId =
        flow {
            do!
                Flow.sync (fun () ->
                    for row in rowsOf workerId do
                        recorder.Staging.Add row

                    recorder.Emit workerId "staged")

            do! Flow.sleep (TimeSpan.FromMilliseconds(float (if workerId = failing then failAtMs else workMs)))

            if workerId = failing then
                do! note workerId "failed"
                return! Flow.fail $"worker {workerId} failed"

            do! note workerId "committed"
        }
        |> Flow.onExit (function
            | Exit.Success() -> Flow.ok ()
            | Exit.Failure cause ->
                let interruptedOnly =
                    Cause.isInterrupted cause
                    && List.isEmpty (Cause.failures cause)
                    && List.isEmpty (Cause.defects cause)

                if interruptedOnly then
                    flow {
                        do! note workerId "interrupted"
                        return! checkpoint workerId
                    }
                else
                    rollback workerId)

    workers |> List.map worker |> Flow.sequencePar |> Flow.map ignore

let modes = [ "Tasks: cancel at raise"; "Tasks: cancel after child exits"; "Axial" ]

let runOne mode =
    let recorder = Recorder()

    match mode with
    | "Axial" -> App.run () (axialRun recorder) |> Async.RunSynchronously |> ignore
    | mode -> (taskRun recorder (mode = "Tasks: cancel at raise")).GetAwaiter().GetResult()

    let returnedMs = recorder.Now
    recorder.Emit 0 "returned"
    let checkpoints = recorder.Checkpoints

    let phantom =
        checkpoints
        |> Array.collect _.rows
        |> Array.filter (fun row -> row / 10 = failing)
        |> Array.distinct
        |> Array.sort

    {
        mode = mode
        failed = failing
        checkpoints = checkpoints
        phantomRows = phantom
        returnedMs = returnedMs
        events = recorder.Events
    }

let run () = [| for mode in modes -> runOne mode |]
