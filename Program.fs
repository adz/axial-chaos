open System
open System.Diagnostics
open System.Threading
open System.Threading.Tasks
open System.IO
open System.Text.Json
open Axial

type Event = { ms: int64; node: int; kind: string }

type Trace = {
    mode: string
    scenario: string
    events: Event array
}

let branches = [ 1..3 ]

let children branch = [ 2 * branch + 2; 2 * branch + 3 ]

let duration failAt id =
    if Some id = failAt then 350 else 1800 + id * 100

let cleanupMs = 180

let delay milliseconds =
    TimeSpan.FromMilliseconds(float milliseconds)

// ---------------------------------------------------------------------------
// Task baselines. Both use the same shape as the Axial version: a node's
// terminal event is recorded after its resource has been released.
// ---------------------------------------------------------------------------

let taskRun coordinated emit failAt (token: CancellationToken) =
    task {
        use cts = CancellationTokenSource.CreateLinkedTokenSource(token)
        let token = cts.Token

        let tracked id (work: unit -> Task) : Task =
            task {
                emit id "started"

                try
                    do! work ()
                    emit id "completed"
                with error ->
                    let outcome =
                        if error :? OperationCanceledException then
                            "interrupted"
                        else
                            "failed"

                    emit id outcome

                    return raise error
            }

        let resource id =
            emit id "acquired"

            { new IAsyncDisposable with
                member _.DisposeAsync() =
                    ValueTask(
                        task {
                            do! Task.Delay cleanupMs // release is not cancellable
                            emit id "released"
                        }
                        :> Task
                    )
            }

        let leaf id () : Task =
            task {
                use _ = resource id
                do! Task.Delay(duration failAt id, token)

                if Some id = failAt then
                    emit id "injected-failure"

                    if coordinated then
                        cts.Cancel()

                    failwith $"Injected failure at {id}"
            }

        let all (jobs: Task list) () = Task.WhenAll jobs

        let branch id =
            tracked id (all [ for leafId in children id -> tracked leafId (leaf leafId) ])

        try
            do! tracked 0 (all [ for branchId in branches -> branch branchId ])
        with _ ->
            ()
    }

// ---------------------------------------------------------------------------
// Axial: nested sequencePar with a scoped resource per leaf.
// ---------------------------------------------------------------------------

let axialRun emit failAt =
    /// emit as a Flow step: runs when the flow runs, not when built.
    let note id kind = Flow.sync (fun () -> emit id kind)

    let leaf id : Flow<unit, int, unit> =
        Flow.scoped (
            flow {
                do!
                    Flow.scopeAcquireRelease (note id "acquired") (fun () ->
                        flow {
                            do! Flow.sleep (delay cleanupMs)
                            do! note id "released"
                        })

                do! Flow.sleep (delay (duration failAt id))

                if Some id = failAt then
                    do! note id "injected-failure"
                    return! Flow.fail id
            }
        )

    let tracked id (work: Flow<unit, int, unit>) =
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

    let branch id =
        children id
        |> List.map (fun leafId -> leaf leafId |> tracked leafId)
        |> Flow.sequencePar
        |> Flow.map ignore
        |> tracked id

    branches |> List.map branch |> Flow.sequencePar |> Flow.map ignore |> tracked 0

let record mode scenario failAt cancelAfter =
    let clock = Stopwatch.StartNew()
    let events = ResizeArray<Event>()

    let emit node kind =
        lock events (fun () ->
            events.Add {
                ms = clock.ElapsedMilliseconds
                node = node
                kind = kind
            })

    use cts = new CancellationTokenSource()
    use _registration = cts.Token.Register(fun () -> emit 0 "cancel-requested")
    cancelAfter |> Option.iter (fun delayMs -> cts.CancelAfter(delayMs: int))

    if mode = "Axial" then
        App.runWithCancellation cts.Token () (axialRun emit failAt)
        |> Async.RunSynchronously
        |> ignore
    else
        (taskRun (mode = "Coordinated tasks") emit failAt cts.Token).GetAwaiter().GetResult()

    emit 0 "returned"
    let snapshot = lock events (fun () -> events.ToArray())

    let nodes kinds =
        snapshot
        |> Array.filter (fun event -> List.contains event.kind kinds)
        |> Array.map _.node
        |> Array.sort

    if nodes [ "acquired" ] <> nodes [ "released" ] then
        failwith $"Resource imbalance: {mode}/{scenario}"

    if nodes [ "started" ] <> nodes [ "completed"; "failed"; "interrupted" ] then
        failwith $"Work imbalance: {mode}/{scenario}"

    {
        mode = mode
        scenario = scenario
        events = snapshot
    }

[<EntryPoint>]
let main args =
    let count = if args.Length > 0 then int args[0] else 100
    let seed = if args.Length > 1 then int args[1] else 1000

    let traces = [
        for scenario, failure, cancel in
            [
                "Success", None, None
                "Failure", Some 6, None
                "Cancellation", None, Some 500
            ] do
            for mode in [ "Task.WhenAll"; "Coordinated tasks"; "Axial" ] do
                printfn "%s / %s" mode scenario
                yield record mode scenario failure cancel
    ]

    let ordering = Ordering.run ()
    let leaks = Leaks.run ()
    let stress = Stress.run count seed
    let template = File.ReadAllText("viewer.html")
    File.WriteAllText("stress.json", JsonSerializer.Serialize stress)

    File.WriteAllText(
        "report.html",
        template
            .Replace("/*TRACE_DATA*/[]", JsonSerializer.Serialize traces)
            .Replace("/*ORDER_DATA*/[]", JsonSerializer.Serialize ordering)
            .Replace("/*LEAK_DATA*/[]", JsonSerializer.Serialize leaks)
            .Replace("/*STRESS_DATA*/[]", JsonSerializer.Serialize stress)
    )

    printfn "\nFailure trace: injected failure -> last sibling leaf settled"

    for trace in traces |> List.filter (fun trace -> trace.scenario = "Failure") do
        let raised =
            trace.events |> Array.find (fun event -> event.kind = "injected-failure")

        let lastLeaf =
            trace.events
            |> Array.filter (fun event ->
                event.node >= 4
                && event.node <> 6
                && List.contains event.kind [ "completed"; "interrupted" ])
            |> Array.map _.ms
            |> Array.max

        let returned = trace.events |> Array.find (fun event -> event.kind = "returned")

        printfn
            "  %-18s raised %4d ms, siblings settled %4d ms, root returned %4d ms"
            trace.mode
            raised.ms
            lastLeaf
            returned.ms

    printfn "\nCleanup order: checkpoints taken while worker %d rolled back" Ordering.failing

    for orderingRun in ordering do
        let phantomRows =
            if orderingRun.phantomRows.Length = 0 then
                "none"
            else
                String.Join(",", orderingRun.phantomRows)

        printfn
            "  %-32s returned %4d ms, phantom rows in checkpoints: %s"
            orderingRun.mode
            orderingRun.returnedMs
            phantomRows

    printfn "\nStress: executions with violations, by plan class"
    let classes = [ "success"; "failure"; "cancellation" ]

    for impl in Stress.implementations do
        let mode = impl.Name
        let runs = stress |> Array.filter (fun result -> result.mode = mode)

        let cells =
            classes
            |> List.map (fun planClass ->
                let classRuns =
                    runs
                    |> Array.filter (fun result -> Stress.Plan.classify result.plan = planClass)

                sprintf
                    "%s %d/%d"
                    planClass
                    (classRuns |> Array.filter Stress.violated |> Array.length)
                    classRuns.Length)

        printfn "  %-18s %s  %s" mode (String.Join(" | ", cells)) (String.Join(", ", Stress.failedChecks runs))

    let byMode mode =
        stress |> Array.filter (fun result -> result.mode = mode)

    printfn "\nCost of each policy under failure (measured, not pass/fail)"

    for mode in [ Stress.AxialFlow.Name; Stress.Correct.Name ] do
        let failureMetrics =
            byMode mode
            |> Array.map _.metrics
            |> Array.filter (fun metrics -> metrics.failureToReturnMs >= 0L)

        if failureMetrics.Length > 0 then
            printfn
                "  %-8s sibling writes after failure %.2f, failure -> return %.1f ms, interrupted siblings released after failing leaf %d/%d"
                mode
                (failureMetrics
                 |> Array.averageBy (fun metrics -> float metrics.writesAfterFailure))
                (failureMetrics
                 |> Array.averageBy (fun metrics -> float metrics.failureToReturnMs))
                (failureMetrics
                 |> Array.filter (fun metrics -> metrics.interruptedSiblings > 0 && metrics.orderedRelease)
                 |> Array.length)
                (failureMetrics
                 |> Array.filter (fun metrics -> metrics.interruptedSiblings > 0)
                 |> Array.length)

    let controlBroken = byMode Stress.Correct.Name |> Array.exists Stress.violated
    let axialBroken = byMode Stress.AxialFlow.Name |> Array.exists Stress.violated

    let undetected =
        Stress.manualModes
        |> List.filter (fun mode -> not mode.IsCorrect)
        |> List.map _.Name
        |> List.filter (fun name -> not (byMode name |> Array.exists Stress.violated))

    let orderingBroken =
        ordering
        |> Array.exists (fun orderingRun ->
            orderingRun.mode <> "Tasks: cancel at raise"
            && orderingRun.phantomRows.Length > 0)

    if controlBroken then
        printfn "\nFAIL: the correct manual control violated an invariant."

    if axialBroken then
        printfn "\nFAIL: Axial violated: %s" (String.Join(", ", Stress.failedChecks (byMode Stress.AxialFlow.Name)))

    if not undetected.IsEmpty then
        printfn "\nFAIL: undetected mutants: %s" (String.Join(", ", undetected))

    if orderingBroken then
        printfn "\nFAIL: an ordered implementation checkpointed phantom rows."

    printfn "\nOpen report.html"

    if controlBroken || axialBroken || orderingBroken || not undetected.IsEmpty then
        1
    else
        0
