module Stress

open System
open System.Diagnostics
open System.Threading
open System.Threading.Tasks
open Axial

type Event = { seq: int; ms: int64; node: int; kind: string }
type Check = { name: string; passed: bool; detail: string }
type Plan = { seed: int; acquire: int array; work: int array; cleanup: int array; fail: int; cancel: int }
type Metrics = { writesAfterFailure: int; failureToReturnMs: int64; interruptedSiblings: int; orderedRelease: bool }
type Run = { mode: string; plan: Plan; outcome: string; events: Event array; checks: Check array; metrics: Metrics }

let leaves = [4..9]
let children b = [2*b+2; 2*b+3]
let parentOf id = if id < 4 then 0 else (id - 2) / 2
let kids n = if n = 0 then [1;2;3] elif n < 4 then children n else []
let rec subtree n = n :: (kids n |> List.collect subtree)
let delay n = TimeSpan.FromMilliseconds(float n)

/// Longest possible leaf (acquire 7 + work 34 + cleanup 19 = 60 ms) is well inside this window,
/// so any work that escapes the root is observed. The same window applies to every implementation.
let observationMs = 150

/// A sibling write later than this after the failure/cancel trigger means interruption did not propagate.
/// Covers timer resolution and the race where a sibling's delay completes as the trigger fires.
let propagationGraceMs = 5L

let planClass p = if p.fail >= 0 then "failure" elif p.cancel >= 0 then "cancellation" else "success"

let plan seed =
    let r = Random seed
    { seed=seed
      acquire=Array.init 10 (fun _ -> r.Next(1,8))
      work=Array.init 10 (fun _ -> r.Next(12,35))
      cleanup=Array.init 10 (fun _ -> r.Next(8,20))
      fail=(if seed%3=1 then r.Next(4,10) else -1)
      cancel=(if seed%3=2 then r.Next(10,25) else -1) }

// ---------------------------------------------------------------------------
// Axial: nested sequencePar, one scoped resource per leaf.
// ---------------------------------------------------------------------------

let axial emit p : Flow<unit,int,unit> =
    let note id kind = Flow.sync (fun () -> emit id kind)
    let track id (f: Flow<unit,int,unit>) =
        Flow.delay(fun () ->
            emit id "started"
            f |> Flow.onExit (function
                | Exit.Success () -> note id "completed"
                | Exit.Failure c -> note id (if Cause.isInterrupted c && List.isEmpty (Cause.failures c) && List.isEmpty (Cause.defects c) then "interrupted" else "failed")))
    let leaf id =
        Flow.scoped (flow {
            do! Flow.sleep (delay p.acquire[id])
            do! Flow.scopeAcquireRelease (note id "acquired")
                    (fun () ->
                        note id "cleanup-start"
                        |> Flow.bind (fun () -> Flow.sleep (delay p.cleanup[id]))
                        |> Flow.bind (fun () -> note id "released"))
            do! Flow.sleep (delay p.work[id])
            if id = p.fail then
                do! note id "injected-failure"
                return! Flow.fail id
            else do! note id "write"
        }) |> track id
    let branch id = children id |> List.map leaf |> Flow.sequencePar |> Flow.map ignore |> track id
    [1..3] |> List.map branch |> Flow.sequencePar |> Flow.map ignore |> track 0

// ---------------------------------------------------------------------------
// Manual: the correct, idiomatic Task version, and the mutation-test subject.
// Each mutant changes one ownership or coordination rule, never the checker.
// ---------------------------------------------------------------------------

let manualModes =
    [ "Manual"; "Skip cleanup"; "Early return"; "Interrupt cleanup"; "Double release"
      "Swallow failure"; "No sibling cancel"; "Unlinked token" ]

let manual mode emit p (ct: CancellationToken) = task {
    let cts =
        if mode = "Unlinked token" then new CancellationTokenSource()
        else CancellationTokenSource.CreateLinkedTokenSource(ct)
    let token = cts.Token
    let leaf id = task {
        emit id "started"
        let mutable acquired = false
        let mutable outcome = "completed"
        try
            do! Task.Delay(p.acquire[id], token)
            acquired <- true
            emit id "acquired"
            do! Task.Delay(p.work[id], token)
            if id = p.fail then
                emit id "injected-failure"
                outcome <- "failed"
                if mode <> "No sibling cancel" then cts.Cancel()
            else emit id "write"
        with :? OperationCanceledException -> outcome <- "interrupted"
        if acquired && mode <> "Skip cleanup" then
            emit id "cleanup-start"
            try
                do! Task.Delay(p.cleanup[id], (if mode = "Interrupt cleanup" then token else CancellationToken.None))
                emit id "released"
                if mode = "Double release" then emit id "released"
            with :? OperationCanceledException -> emit id "cleanup-interrupted"
        emit id outcome
        return outcome
    }
    let combine (outcomes: string array) =
        if Array.contains "failed" outcomes then "failed"
        elif Array.contains "interrupted" outcomes then "interrupted"
        else "completed"
    let branch id = task {
        emit id "started"
        let! outcomes = children id |> List.map leaf |> Task.WhenAll
        let outcome = combine outcomes
        emit id outcome
        return outcome
    }
    emit 0 "started"
    let jobs = [1..3] |> List.map branch |> List.toArray
    let joined = Task.WhenAll jobs
    if mode = "Early return" then
        // Returns once any branch finishes; the rest escape the caller.
        let! _ = Task.WhenAny(jobs)
        emit 0 "completed"
        joined.ContinueWith(fun (_: Task) -> cts.Dispose()) |> ignore
        return "success"
    else
        let! outcomes = joined
        cts.Dispose()
        let outcome = if mode = "Swallow failure" then "completed" else combine outcomes
        emit 0 outcome
        return (if outcome = "completed" then "success" else outcome)
}

// ---------------------------------------------------------------------------
// Invariants
// ---------------------------------------------------------------------------

let check p outcome (events: Event array) =
    let terminal e = List.contains e.kind ["completed";"failed";"interrupted"]
    let before = events |> Array.takeWhile (fun e -> e.kind <> "returned")
    // The cancellation timer may fire after a fast plan has returned; that is not work.
    let after = events |> Array.skip before.Length |> Array.skip 1 |> Array.filter (fun e -> e.kind <> "cancel-requested")
    let count kind id = before |> Array.filter (fun e -> e.node = id && e.kind = kind) |> Array.length
    let ends id = before |> Array.filter (fun e -> e.node = id && terminal e)
    let mk name passed detail = { name=name; passed=passed; detail=detail }
    let badResource = leaves |> List.filter (fun id -> count "acquired" id <> count "released" id)
    let badRelease = leaves |> List.filter (fun id -> count "released" id > 1 || count "released" id > count "acquired" id)
    let badLifetime =
        [0..9] |> List.filter (fun id ->
            let starts = count "started" id
            let es = ends id
            starts <> es.Length
            || (id > 0 && starts > 0
                && (let pe = ends (parentOf id) in pe.Length <> 1 || es.Length <> 1 || es[0].seq > pe[0].seq)))
    let badCleanup =
        leaves |> List.filter (fun id ->
            count "cleanup-start" id <> count "acquired" id
            || count "cleanup-interrupted" id > 0
            || count "released" id < count "cleanup-start" id)
    let injected = events |> Array.exists (fun e -> e.kind = "injected-failure")
    // Failure: ordered propagation. At each level on the path from the failing leaf to the root, siblings of the
    // failing node may not do work after that node has settled (plus grace). Eager cancellation satisfies this
    // trivially; Axial satisfies it by interrupting each level once the failing child's finalizers have run.
    let failureLate =
        if p.fail < 0 || not injected then [||]
        else
            [ p.fail; parentOf p.fail ]
            |> List.toArray
            |> Array.collect (fun x ->
                match events |> Array.tryFind (fun e -> e.node = x && terminal e) with
                | None -> [||]
                | Some settled ->
                    let siblings = kids (parentOf x) |> List.filter ((<>) x) |> List.collect subtree
                    events |> Array.filter (fun e ->
                        e.kind = "write" && List.contains e.node siblings && e.ms > settled.ms + propagationGraceMs))
    // Cancellation: every leaf is told directly, so no write may follow the request (plus grace).
    let cancelLate =
        match events |> Array.tryFind (fun e -> e.kind = "cancel-requested") with
        | Some t when before |> Array.exists (fun e -> e.seq = t.seq) ->
            events |> Array.filter (fun e -> e.kind = "write" && e.ms > t.ms + propagationGraceMs)
        | _ -> [||]
    let describeLate (ws: Event array) =
        ws |> Array.map (fun w -> sprintf "node %d at %d ms" w.node w.ms) |> String.concat ", "
    let cancelObserved = before |> Array.exists (fun e -> e.kind = "cancel-requested")
    let interruptedLeaf = before |> Array.exists (fun e -> e.kind = "interrupted" && e.node >= 4)
    let expected =
        if injected then outcome = "failed"
        elif cancelObserved && interruptedLeaf then outcome = "interrupted"
        elif p.cancel < 0 && p.fail < 0 then outcome = "success"
        else outcome = "interrupted" || outcome = "success"
    [| mk "Resource conservation" (List.isEmpty badResource) (sprintf "Unbalanced nodes: %A" badResource)
       mk "Structured lifetime" (List.isEmpty badLifetime) (sprintf "Unsettled or out-of-order nodes: %A" badLifetime)
       mk "Exactly-once cleanup" (List.isEmpty badRelease) (sprintf "Invalid releases: %A" badRelease)
       mk "No work after return" (Array.isEmpty after) (sprintf "%d subsequent events" after.Length)
       mk "Exit outcome" expected (sprintf "Injected failure: %b; outcome: %s" injected outcome)
       mk "Cleanup completion" (List.isEmpty badCleanup) (sprintf "Incomplete cleanup: %A" badCleanup)
       mk "Failure propagation" (Array.isEmpty failureLate)
          (if p.fail < 0 then "No failure in this run"
           elif Array.isEmpty failureLate then "No sibling worked after the failing node at its level settled"
           else sprintf "Sibling work after the failing node settled: %s" (describeLate failureLate))
       mk "Cancellation propagation" (Array.isEmpty cancelLate)
          (if Array.isEmpty cancelLate then "No write after cancellation was requested"
           else sprintf "Writes after cancellation: %s" (describeLate cancelLate)) |]

/// Measurements, not pass/fail: the cost of each propagation policy under failure, and whether interrupted
/// siblings released only after the failing leaf had released.
let measure p (events: Event array) =
    match events |> Array.tryFind (fun e -> e.kind = "injected-failure") with
    | None -> { writesAfterFailure = -1; failureToReturnMs = -1L; interruptedSiblings = 0; orderedRelease = false }
    | Some f ->
        let returned = events |> Array.find (fun e -> e.kind = "returned")
        let failedRelease = events |> Array.tryFind (fun e -> e.node = p.fail && e.kind = "released")
        let interrupted = events |> Array.filter (fun e -> e.kind = "interrupted" && e.node >= 4) |> Array.map _.node
        let ordered =
            match failedRelease with
            | None -> false
            | Some fr ->
                events |> Array.forall (fun e ->
                    not (e.kind = "released" && Array.contains e.node interrupted) || e.seq > fr.seq)
        { writesAfterFailure = events |> Array.filter (fun e -> e.kind = "write" && e.seq > f.seq) |> Array.length
          failureToReturnMs = returned.ms - f.ms
          interruptedSiblings = interrupted.Length
          orderedRelease = ordered }

// ---------------------------------------------------------------------------
// Harness: identical for every implementation.
// ---------------------------------------------------------------------------

let runOne mode p =
    let clock = Stopwatch.StartNew()
    let events = ResizeArray<Event>()
    let emit node kind = lock events (fun () -> events.Add { seq=events.Count; ms=clock.ElapsedMilliseconds; node=node; kind=kind })
    use cts = new CancellationTokenSource()
    use _registration = cts.Token.Register(fun () -> emit 0 "cancel-requested")
    if p.cancel >= 0 then cts.CancelAfter p.cancel
    let outcome =
        if mode = "Axial" then
            match App.runWithCancellation cts.Token () (axial emit p) |> Async.RunSynchronously with
            | Exit.Success () -> "success"
            | Exit.Failure cause -> if Cause.isInterrupted cause && List.isEmpty (Cause.failures cause) && List.isEmpty (Cause.defects cause) then "interrupted" else "failed"
        else (manual mode emit p cts.Token).GetAwaiter().GetResult()
    emit 0 "returned"
    // Bounded observation of escaped work: an observation, not a proof.
    Thread.Sleep observationMs
    let snapshot = lock events (fun () -> events.ToArray())
    { mode=mode; plan=p; outcome=outcome; events=snapshot; checks=check p outcome snapshot; metrics=measure p snapshot }

let modes = "Axial" :: manualModes

let run count seed =
    [| for i in 0..count-1 do
        let p = plan (seed+i)
        for mode in modes do
            yield runOne mode p |]

let violated r = r.checks |> Array.exists (fun c -> not c.passed)
let failedChecks rs = rs |> Seq.collect (fun r -> r.checks) |> Seq.filter (fun c -> not c.passed) |> Seq.map _.name |> Seq.distinct |> List.ofSeq
