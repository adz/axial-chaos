module Stress

open System
open System.Diagnostics
open System.Threading
open System.Threading.Tasks
open Axial

/// What happened to a node, and when. Node 0 is root, 1-3 branches, 4-9 leaves.
type Event = {
    seq: int
    ms: int64
    node: int
    kind: string
}

/// One invariant's verdict on one run.
type Check = {
    name: string
    passed: bool
    detail: string
}

/// Seeded workload: delays per node in ms; which leaf fails or when to cancel (-1 = none).
type Plan = {
    seed: int
    acquire: int array
    work: int array
    cleanup: int array
    fail: int
    cancel: int
}

/// Measured, not checked.
type Metrics = {
    writesAfterFailure: int
    failureToReturnMs: int64
    interruptedSiblings: int
    orderedRelease: bool
}

/// One implementation on one plan. A row of stress.json.
type Run = {
    mode: string
    plan: Plan
    outcome: string
    events: Event array
    checks: Check array
    metrics: Metrics
}

/// Node layout: root 0, branches 1-3, leaves 4-9.
module Tree =
    let leaves = [ 4..9 ]

    let children branch = [ 2 * branch + 2; 2 * branch + 3 ]

    let parentOf id = if id < 4 then 0 else (id - 2) / 2

    let kids node =
        if node = 0 then [ 1; 2; 3 ]
        elif node < 4 then children node
        else []

    let rec subtree node =
        node :: (kids node |> List.collect subtree)


let delay milliseconds =
    TimeSpan.FromMilliseconds(float milliseconds)

/// Longest possible leaf (acquire 7 + work 34 + cleanup 19 = 60 ms) is well inside this window,
/// so any work that escapes the root is observed. The same window applies to every implementation.
let observationMs = 150

/// Seeded workloads.
module Plan =
    let classify plan =
        if plan.fail >= 0 then "failure"
        elif plan.cancel >= 0 then "cancellation"
        else "success"

    let make seed =
        let random = Random seed

        {
            seed = seed
            acquire = Array.init 10 (fun _ -> random.Next(1, 8))
            work = Array.init 10 (fun _ -> random.Next(12, 35))
            cleanup = Array.init 10 (fun _ -> random.Next(8, 20))
            fail = if seed % 3 = 1 then random.Next(4, 10) else -1
            cancel = if seed % 3 = 2 then random.Next(10, 25) else -1
        }

// ---------------------------------------------------------------------------
// Axial: nested sequencePar, one scoped resource per leaf.
// ---------------------------------------------------------------------------

let axial emit plan : Flow<unit, int, unit> =
    /// emit as a Flow step: runs when the flow runs, not when built.
    let note id kind = Flow.sync (fun () -> emit id kind)

    let track id (work: Flow<unit, int, unit>) =
        flow {
            do! note id "started"
            return! work
        }
        |> Flow.onExit (function
            | Exit.Success() -> note id "completed"
            | Exit.Failure cause ->
                let interruptedOnly =
                    Cause.isInterrupted cause
                    && List.isEmpty (Cause.failures cause)
                    && List.isEmpty (Cause.defects cause)

                note id (if interruptedOnly then "interrupted" else "failed"))

    let release id =
        flow {
            do! note id "cleanup-start"
            do! Flow.sleep (delay plan.cleanup[id])
            do! note id "released"
        }

    let leaf id =
        Flow.scoped (
            flow {
                do! Flow.sleep (delay plan.acquire[id])
                do! Flow.scopeAcquireRelease (note id "acquired") (fun () -> release id)
                do! Flow.sleep (delay plan.work[id])

                if id = plan.fail then
                    do! note id "injected-failure"
                    return! Flow.fail id
                else
                    do! note id "write"
            }
        )
        |> track id

    let branch id =
        Tree.children id
        |> List.map leaf
        |> Flow.sequencePar
        |> Flow.map ignore
        |> track id

    [ 1..3 ] |> List.map branch |> Flow.sequencePar |> Flow.map ignore |> track 0

// ---------------------------------------------------------------------------
// Manual: the correct, idiomatic Task version, and the mutation-test subject.
// Each mutant changes one ownership or coordination rule, never the checker.
// ---------------------------------------------------------------------------

type ManualMode =
    /// The control. Should never fail a check.
    | Correct
    /// Never releases.
    | SkipCleanup
    /// Root returns on the first branch; the rest escape.
    | EarlyReturn
    /// Cancellation can abandon a release.
    | InterruptCleanup
    /// Releases twice.
    | DoubleRelease
    /// Root always reports success.
    | SwallowFailure
    /// Failure doesn't stop siblings.
    | NoSiblingCancel
    /// Caller's cancellation never arrives.
    | UnlinkedToken

    /// As shown in stress.json and the viewer.
    member mode.Name =
        match mode with
        | Correct -> "Correct"
        | SkipCleanup -> "Skip cleanup"
        | EarlyReturn -> "Early return"
        | InterruptCleanup -> "Interrupt cleanup"
        | DoubleRelease -> "Double release"
        | SwallowFailure -> "Swallow failure"
        | NoSiblingCancel -> "No sibling cancel"
        | UnlinkedToken -> "Unlinked token"

let manualModes = [
    Correct
    SkipCleanup
    EarlyReturn
    InterruptCleanup
    DoubleRelease
    SwallowFailure
    NoSiblingCancel
    UnlinkedToken
]

/// The hand-written Task implementation. mode injects one fault; Correct injects none.
let manual (mode: ManualMode) emit plan (cancellationToken: CancellationToken) =
    task {
        let cts =
            if mode.IsUnlinkedToken then
                new CancellationTokenSource()
            else
                CancellationTokenSource.CreateLinkedTokenSource(cancellationToken)

        let token = cts.Token

        let leaf id =
            task {
                emit id "started"
                let mutable acquired = false
                let mutable outcome = "completed"

                try
                    do! Task.Delay(plan.acquire[id], token)
                    acquired <- true
                    emit id "acquired"
                    do! Task.Delay(plan.work[id], token)

                    if id = plan.fail then
                        emit id "injected-failure"
                        outcome <- "failed"

                        if not mode.IsNoSiblingCancel then
                            cts.Cancel()
                    else
                        emit id "write"
                with :? OperationCanceledException ->
                    outcome <- "interrupted"

                if acquired && not mode.IsSkipCleanup then
                    emit id "cleanup-start"

                    let cleanupToken =
                        if mode.IsInterruptCleanup then
                            token
                        else
                            CancellationToken.None

                    try
                        do! Task.Delay(plan.cleanup[id], cleanupToken)

                        emit id "released"

                        if mode.IsDoubleRelease then
                            emit id "released"
                    with :? OperationCanceledException ->
                        emit id "cleanup-interrupted"

                emit id outcome
                return outcome
            }

        let combine (outcomes: string array) =
            if Array.contains "failed" outcomes then
                "failed"
            elif Array.contains "interrupted" outcomes then
                "interrupted"
            else
                "completed"

        let branch id =
            task {
                emit id "started"
                let! outcomes = Tree.children id |> List.map leaf |> Task.WhenAll
                let outcome = combine outcomes
                emit id outcome
                return outcome
            }

        emit 0 "started"
        let jobs = [ 1..3 ] |> List.map branch |> List.toArray
        let joined = Task.WhenAll jobs

        if mode.IsEarlyReturn then
            // Returns once any branch finishes; the rest escape the caller.
            let! _ = Task.WhenAny(jobs)
            emit 0 "completed"
            joined.ContinueWith(fun (_: Task) -> cts.Dispose()) |> ignore
            return "success"
        else
            let! outcomes = joined
            cts.Dispose()

            let outcome =
                if mode.IsSwallowFailure then
                    "completed"
                else
                    combine outcomes

            emit 0 outcome
            return if outcome = "completed" then "success" else outcome
    }

// ---------------------------------------------------------------------------
// Invariants
// ---------------------------------------------------------------------------

/// The invariants every implementation must keep, and nothing else.
module Invariants =
    /// A sibling write later than this after the failure/cancel trigger means interruption did not propagate.
    /// Covers timer resolution and the race where a sibling's delay completes as the trigger fires.
    let propagationGraceMs = 5L

    // Helpers

    let private isTerminal event =
        List.contains event.kind [ "completed"; "failed"; "interrupted" ]

    /// Events up to the root returning.
    let private beforeReturn events =
        events |> Array.takeWhile (fun event -> event.kind <> "returned")

    /// Events after the root returned. A late cancellation timer isn't work.
    let private afterReturn events =
        events
        |> Array.skip ((beforeReturn events).Length + 1)
        |> Array.filter (fun event -> event.kind <> "cancel-requested")

    let private count (events: Event array) kind id =
        events
        |> Array.filter (fun event -> event.node = id && event.kind = kind)
        |> Array.length

    let private ends (events: Event array) id =
        events |> Array.filter (fun event -> event.node = id && isTerminal event)

    let private wasInjected events =
        events |> Array.exists (fun event -> event.kind = "injected-failure")

    let private describeLate (lateWrites: Event array) =
        lateWrites
        |> Array.map (fun write -> sprintf "node %d at %d ms" write.node write.ms)
        |> String.concat ", "

    let private makeCheck name passed detail = {
        name = name
        passed = passed
        detail = detail
    }

    // Checks: plan -> outcome -> events -> Check

    /// Every acquire is released.
    let resourceConservation _ _ events =
        let before = beforeReturn events

        let bad =
            Tree.leaves
            |> List.filter (fun id -> count before "acquired" id <> count before "released" id)

        makeCheck "Resource conservation" (List.isEmpty bad) (sprintf "Unbalanced nodes: %A" bad)

    /// Every node settles once, before its parent.
    let structuredLifetime _ _ events =
        let before = beforeReturn events

        let bad =
            [ 0..9 ]
            |> List.filter (fun id ->
                let starts = count before "started" id
                let nodeEnds = ends before id

                starts <> nodeEnds.Length
                || (id > 0
                    && starts > 0
                    && (let parentEnds = ends before (Tree.parentOf id) in

                        parentEnds.Length <> 1
                        || nodeEnds.Length <> 1
                        || nodeEnds[0].seq > parentEnds[0].seq)))

        makeCheck "Structured lifetime" (List.isEmpty bad) (sprintf "Unsettled or out-of-order nodes: %A" bad)

    /// Nothing is released twice.
    let exactlyOnceCleanup _ _ events =
        let before = beforeReturn events

        let bad =
            Tree.leaves
            |> List.filter (fun id ->
                count before "released" id > 1
                || count before "released" id > count before "acquired" id)

        makeCheck "Exactly-once cleanup" (List.isEmpty bad) (sprintf "Invalid releases: %A" bad)

    /// Nothing happens after the root returns.
    let noWorkAfterReturn _ _ events =
        let after = afterReturn events
        makeCheck "No work after return" (Array.isEmpty after) (sprintf "%d subsequent events" after.Length)

    /// The root reports what happened.
    let exitOutcome plan outcome events =
        let before = beforeReturn events
        let injected = wasInjected events

        let cancelObserved =
            before |> Array.exists (fun event -> event.kind = "cancel-requested")

        let interruptedLeaf =
            before
            |> Array.exists (fun event -> event.kind = "interrupted" && event.node >= 4)

        let expected =
            if injected then
                outcome = "failed"
            elif cancelObserved && interruptedLeaf then
                outcome = "interrupted"
            elif plan.cancel < 0 && plan.fail < 0 then
                outcome = "success"
            else
                outcome = "interrupted" || outcome = "success"

        makeCheck "Exit outcome" expected (sprintf "Injected failure: %b; outcome: %s" injected outcome)

    /// Every release starts and finishes.
    let cleanupCompletion _ _ events =
        let before = beforeReturn events

        let bad =
            Tree.leaves
            |> List.filter (fun id ->
                count before "cleanup-start" id <> count before "acquired" id
                || count before "cleanup-interrupted" id > 0
                || count before "released" id < count before "cleanup-start" id)

        makeCheck "Cleanup completion" (List.isEmpty bad) (sprintf "Incomplete cleanup: %A" bad)

    /// Siblings stop once a failure settles.
    let failurePropagation plan _ events =
        // At each level on the path from the failing leaf to the root, siblings of the failing node may not do work
        // after that node has settled (plus grace). Eager cancellation satisfies this trivially; Axial satisfies it
        // by interrupting each level once the failing child's finalizers have run.
        let late =
            if plan.fail < 0 || not (wasInjected events) then
                [||]
            else
                [ plan.fail; Tree.parentOf plan.fail ]
                |> List.toArray
                |> Array.collect (fun pathNode ->
                    match events |> Array.tryFind (fun event -> event.node = pathNode && isTerminal event) with
                    | None -> [||]
                    | Some settled ->
                        let siblings =
                            Tree.kids (Tree.parentOf pathNode)
                            |> List.filter ((<>) pathNode)
                            |> List.collect Tree.subtree

                        events
                        |> Array.filter (fun event ->
                            event.kind = "write"
                            && List.contains event.node siblings
                            && event.ms > settled.ms + propagationGraceMs))

        let detail =
            if plan.fail < 0 then
                "No failure in this run"
            elif Array.isEmpty late then
                "No sibling worked after the failing node at its level settled"
            else
                sprintf "Sibling work after the failing node settled: %s" (describeLate late)

        makeCheck "Failure propagation" (Array.isEmpty late) detail

    /// Leaves stop once cancellation is requested.
    let cancellationPropagation _ _ events =
        // Every leaf is told directly, so no write may follow the request (plus grace).
        let before = beforeReturn events

        let late =
            match events |> Array.tryFind (fun event -> event.kind = "cancel-requested") with
            | Some cancelRequest when before |> Array.exists (fun event -> event.seq = cancelRequest.seq) ->
                events
                |> Array.filter (fun event -> event.kind = "write" && event.ms > cancelRequest.ms + propagationGraceMs)
            | _ -> [||]

        let detail =
            if Array.isEmpty late then
                "No write after cancellation was requested"
            else
                sprintf "Writes after cancellation: %s" (describeLate late)

        makeCheck "Cancellation propagation" (Array.isEmpty late) detail

    /// Runs every check, in viewer order.
    let checkAll (plan: Plan) (outcome: string) (events: Event array) =
        [|
            resourceConservation
            structuredLifetime
            exactlyOnceCleanup
            noWorkAfterReturn
            exitOutcome
            cleanupCompletion
            failurePropagation
            cancellationPropagation
        |]
        |> Array.map (fun check -> check plan outcome events)

/// Measurements, not pass/fail: the cost of each propagation policy under failure, and whether interrupted
/// siblings released only after the failing leaf had released.
let measure plan (events: Event array) =
    match events |> Array.tryFind (fun event -> event.kind = "injected-failure") with
    | None -> {
        writesAfterFailure = -1
        failureToReturnMs = -1L
        interruptedSiblings = 0
        orderedRelease = false
      }
    | Some injectedFailure ->
        let returned = events |> Array.find (fun event -> event.kind = "returned")

        let failedRelease =
            events
            |> Array.tryFind (fun event -> event.node = plan.fail && event.kind = "released")

        let interrupted =
            events
            |> Array.filter (fun event -> event.kind = "interrupted" && event.node >= 4)
            |> Array.map _.node

        let ordered =
            match failedRelease with
            | None -> false
            | Some failedLeafRelease ->
                events
                |> Array.forall (fun event ->
                    not (event.kind = "released" && Array.contains event.node interrupted)
                    || event.seq > failedLeafRelease.seq)

        {
            writesAfterFailure =
                events
                |> Array.filter (fun event -> event.kind = "write" && event.seq > injectedFailure.seq)
                |> Array.length
            failureToReturnMs = returned.ms - injectedFailure.ms
            interruptedSiblings = interrupted.Length
            orderedRelease = ordered
        }

// ---------------------------------------------------------------------------
// Harness: identical for every implementation.
// ---------------------------------------------------------------------------

/// What the harness runs.
type Implementation =
    | AxialFlow
    | ManualTask of ManualMode

    member impl.Name =
        match impl with
        | AxialFlow -> "Axial"
        | ManualTask mode -> mode.Name

let runOne (impl: Implementation) plan =
    let clock = Stopwatch.StartNew()
    let events = ResizeArray<Event>()

    let emit node kind =
        lock events (fun () ->
            events.Add {
                seq = events.Count
                ms = clock.ElapsedMilliseconds
                node = node
                kind = kind
            })

    use cts = new CancellationTokenSource()
    use _registration = cts.Token.Register(fun () -> emit 0 "cancel-requested")

    if plan.cancel >= 0 then
        cts.CancelAfter plan.cancel

    let outcome =
        match impl with
        | AxialFlow ->
            match App.runWithCancellation cts.Token () (axial emit plan) |> Async.RunSynchronously with
            | Exit.Success() -> "success"
            | Exit.Failure cause ->
                let interruptedOnly =
                    Cause.isInterrupted cause
                    && List.isEmpty (Cause.failures cause)
                    && List.isEmpty (Cause.defects cause)

                if interruptedOnly then "interrupted" else "failed"
        | ManualTask mode -> (manual mode emit plan cts.Token).GetAwaiter().GetResult()

    emit 0 "returned"
    // Bounded observation of escaped work: an observation, not a proof.
    Thread.Sleep observationMs
    let snapshot = lock events (fun () -> events.ToArray())

    {
        mode = impl.Name
        plan = plan
        outcome = outcome
        events = snapshot
        checks = Invariants.checkAll plan outcome snapshot
        metrics = measure plan snapshot
    }

let implementations = AxialFlow :: (manualModes |> List.map ManualTask)

let run count seed = [|
    for offset in 0 .. count - 1 do
        let plan = Plan.make (seed + offset)

        for impl in implementations do
            yield runOne impl plan
|]

let violated result =
    result.checks |> Array.exists (fun check -> not check.passed)

let failedChecks results =
    results
    |> Seq.collect (fun result -> result.checks)
    |> Seq.filter (fun check -> not check.passed)
    |> Seq.map _.name
    |> Seq.distinct
    |> List.ofSeq
