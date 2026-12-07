open System
open System.Diagnostics
open System.Threading
open System.Threading.Tasks
open System.IO
open System.Text.Json
open Axial

type Event = { ms: int64; node: int; kind: string }
type Trace = { mode: string; scenario: string; events: Event array }
let branches = [1..3]
let children b = [2*b+2; 2*b+3]
let duration failAt id = if Some id = failAt then 350 else 1800 + id*100
let cleanupMs = 180
let ms n = TimeSpan.FromMilliseconds(float n)

// ---------------------------------------------------------------------------
// Task baselines. Both use the same shape as the Axial version: a node's
// terminal event is recorded after its resource has been released.
// ---------------------------------------------------------------------------

let taskRun coordinated emit failAt (token: CancellationToken) = task {
    use cts = CancellationTokenSource.CreateLinkedTokenSource(token)
    let ct = cts.Token
    let tracked id (work: unit -> Task) : Task = task {
        emit id "started"
        try
            do! work ()
            emit id "completed"
        with e ->
            emit id (if e :? OperationCanceledException then "interrupted" else "failed")
            return raise e
    }
    let resource id =
        emit id "acquired"
        { new IAsyncDisposable with
            member _.DisposeAsync() =
                ValueTask(task {
                    do! Task.Delay cleanupMs // release is not cancellable
                    emit id "released"
                } :> Task) }
    let leaf id () : Task = task {
        use _ = resource id
        do! Task.Delay(duration failAt id, ct)
        if Some id = failAt then
            emit id "injected-failure"
            if coordinated then cts.Cancel()
            failwith $"Injected failure at {id}"
    }
    let all (jobs: Task list) () = Task.WhenAll jobs
    let branch id = tracked id (all [ for n in children id -> tracked n (leaf n) ])
    try do! tracked 0 (all [ for b in branches -> branch b ])
    with _ -> ()
}

// ---------------------------------------------------------------------------
// Axial: nested sequencePar with a scoped resource per leaf.
// ---------------------------------------------------------------------------

let axialRun emit failAt =
    let note id kind = Flow.sync (fun () -> emit id kind)
    let leaf id : Flow<unit, int, unit> =
        Flow.scoped (flow {
            do! Flow.scopeAcquireRelease
                    (note id "acquired")
                    (fun () -> Flow.sleep (ms cleanupMs) |> Flow.bind (fun () -> note id "released"))
            do! Flow.sleep (ms (duration failAt id))
            if Some id = failAt then
                do! note id "injected-failure"
                return! Flow.fail id
        })
    let tracked id (work: Flow<unit,int,unit>) =
        Flow.delay (fun () -> emit id "started"; work)
        |> Flow.onExit (function
            | Exit.Success () -> note id "completed"
            | Exit.Failure cause ->
                note id (if Cause.isInterrupted cause && List.isEmpty (Cause.failures cause) && List.isEmpty (Cause.defects cause) then "interrupted" else "failed"))
    let branch id =
        children id |> List.map (fun n -> leaf n |> tracked n)
        |> Flow.sequencePar |> Flow.map ignore |> tracked id
    branches |> List.map branch |> Flow.sequencePar |> Flow.map ignore |> tracked 0

let record mode scenario failAt cancelAfter =
    let clock = Stopwatch.StartNew()
    let events = ResizeArray<Event>()
    let emit node kind = lock events (fun () -> events.Add {ms=clock.ElapsedMilliseconds;node=node;kind=kind})
    use cts = new CancellationTokenSource()
    use _registration = cts.Token.Register(fun () -> emit 0 "cancel-requested")
    cancelAfter |> Option.iter (fun n -> cts.CancelAfter(n: int))
    if mode = "Axial" then
        App.runWithCancellation cts.Token () (axialRun emit failAt) |> Async.RunSynchronously |> ignore
    else
        (taskRun (mode = "Coordinated tasks") emit failAt cts.Token).GetAwaiter().GetResult()
    emit 0 "returned"
    let snapshot = lock events (fun () -> events.ToArray())
    let nodes kinds = snapshot |> Array.filter (fun e -> List.contains e.kind kinds) |> Array.map _.node |> Array.sort
    if nodes ["acquired"] <> nodes ["released"] then failwith $"Resource imbalance: {mode}/{scenario}"
    if nodes ["started"] <> nodes ["completed";"failed";"interrupted"] then failwith $"Work imbalance: {mode}/{scenario}"
    {mode=mode;scenario=scenario;events=snapshot}

[<EntryPoint>]
let main args =
    let count = if args.Length > 0 then int args[0] else 100
    let seed = if args.Length > 1 then int args[1] else 1000
    let traces =
        [ for scenario, failure, cancel in ["Success",None,None; "Failure",Some 6,None; "Cancellation",None,Some 500] do
            for mode in ["Task.WhenAll";"Coordinated tasks";"Axial"] do
                printfn "%s / %s" mode scenario
                yield record mode scenario failure cancel ]
    let ordering = Ordering.run ()
    let leaks = Leaks.run ()
    let stress = Stress.run count seed
    let template = File.ReadAllText("viewer.html")
    File.WriteAllText("stress.json", JsonSerializer.Serialize stress)
    File.WriteAllText("report.html",
        template.Replace("/*TRACE_DATA*/[]", JsonSerializer.Serialize traces)
                .Replace("/*ORDER_DATA*/[]", JsonSerializer.Serialize ordering)
                .Replace("/*LEAK_DATA*/[]", JsonSerializer.Serialize leaks)
                .Replace("/*STRESS_DATA*/[]", JsonSerializer.Serialize stress))

    printfn "\nFailure trace: injected failure -> last sibling leaf settled"
    for t in traces |> List.filter (fun t -> t.scenario = "Failure") do
        let raised = t.events |> Array.find (fun e -> e.kind = "injected-failure")
        let lastLeaf = t.events |> Array.filter (fun e -> e.node >= 4 && e.node <> 6 && List.contains e.kind ["completed";"interrupted"]) |> Array.map _.ms |> Array.max
        let returned = t.events |> Array.find (fun e -> e.kind = "returned")
        printfn "  %-18s raised %4d ms, siblings settled %4d ms, root returned %4d ms" t.mode raised.ms lastLeaf returned.ms

    printfn "\nCleanup order: checkpoints taken while worker %d rolled back" Ordering.failing
    for o in ordering do
        printfn "  %-32s returned %4d ms, phantom rows in checkpoints: %s" o.mode o.returnedMs
            (if o.phantomRows.Length = 0 then "none" else String.Join(",", o.phantomRows))

    printfn "\nStress: executions with violations, by plan class"
    let classes = ["success";"failure";"cancellation"]
    for mode in Stress.modes do
        let runs = stress |> Array.filter (fun r -> r.mode = mode)
        let cells =
            classes |> List.map (fun c ->
                let rs = runs |> Array.filter (fun r -> Stress.planClass r.plan = c)
                sprintf "%s %d/%d" c (rs |> Array.filter Stress.violated |> Array.length) rs.Length)
        printfn "  %-18s %s  %s" mode (String.Join(" | ", cells)) (String.Join(", ", Stress.failedChecks runs))

    let byMode m = stress |> Array.filter (fun r -> r.mode = m)
    printfn "\nCost of each policy under failure (measured, not pass/fail)"
    for mode in ["Axial"; "Manual"] do
        let ms = byMode mode |> Array.map _.metrics |> Array.filter (fun m -> m.failureToReturnMs >= 0L)
        if ms.Length > 0 then
            printfn "  %-8s sibling writes after failure %.2f, failure -> return %.1f ms, interrupted siblings released after failing leaf %d/%d"
                mode (ms |> Array.averageBy (fun m -> float m.writesAfterFailure)) (ms |> Array.averageBy (fun m -> float m.failureToReturnMs))
                (ms |> Array.filter (fun m -> m.interruptedSiblings > 0 && m.orderedRelease) |> Array.length) (ms |> Array.filter (fun m -> m.interruptedSiblings > 0) |> Array.length)

    let controlBroken = byMode "Manual" |> Array.exists Stress.violated
    let axialBroken = byMode "Axial" |> Array.exists Stress.violated
    let undetected = Stress.manualModes |> List.tail |> List.filter (fun m -> not (byMode m |> Array.exists Stress.violated))
    let orderingBroken = ordering |> Array.exists (fun o -> o.mode <> "Tasks: cancel at raise" && o.phantomRows.Length > 0)
    if controlBroken then printfn "\nFAIL: the correct manual control violated an invariant."
    if axialBroken then printfn "\nFAIL: Axial violated: %s" (String.Join(", ", Stress.failedChecks (byMode "Axial")))
    if not undetected.IsEmpty then printfn "\nFAIL: undetected mutants: %s" (String.Join(", ", undetected))
    if orderingBroken then printfn "\nFAIL: an ordered implementation checkpointed phantom rows."
    printfn "\nOpen report.html"
    if controlBroken || axialBroken || orderingBroken || not undetected.IsEmpty then 1 else 0
