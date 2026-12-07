module Leaks

open System
open System.Threading.Tasks
open Axial

type PoolEvent = { connection: int; kind: string }

type Batch = {
    mode: string
    batch: int
    available: int
    leaked: int
    outcome: string
    events: PoolEvent array
}

type Pool() =
    let gate = obj ()
    let free = System.Collections.Generic.Queue<int>(seq { 1..24 })
    let events = ResizeArray<PoolEvent>()

    member _.Acquire() =
        lock gate (fun () ->
            if free.Count = 0 then
                None
            else
                let id = free.Dequeue()
                events.Add { connection = id; kind = "acquired" }
                Some id)

    member _.Release(id: int) =
        lock gate (fun () ->
            free.Enqueue id
            events.Add { connection = id; kind = "released" })

    member _.FinishBatch() =
        lock gate (fun () ->
            let snapshot = events.ToArray()
            events.Clear()
            free.Count, snapshot)

let acquireTask (pool: Pool) fail index =
    task {
        do! Task.Delay(if index = 2 then 12 else 2)

        if fail && index = 2 then
            failwith "Acquisition failed"

        return pool.Acquire() |> Option.defaultWith (fun () -> failwith "Pool exhausted")
    }

let manual mode (pool: Pool) fail =
    task {
        let owned = System.Collections.Concurrent.ConcurrentBag<int>()

        let acquire index =
            task {
                let! id = acquireTask pool (fail && mode <> "Missing finally") index

                if mode = "Explicit ownership" then
                    owned.Add id

                return id
            }

        try
            if mode = "Explicit ownership" then
                try
                    let! _ = Task.WhenAll([| for index in 0..2 -> acquire index |])
                    return "success"
                finally
                    for id in owned do
                        pool.Release id
            else
                let! ids = Task.WhenAll([| for index in 0..2 -> acquire index |])

                if mode = "Missing finally" then
                    if fail then
                        failwith "Processing failed"

                    for id in ids do
                        pool.Release id
                else
                    try
                        ()
                    finally
                        for id in ids do
                            pool.Release id

                return "success"
        with error ->
            return error.Message
    }

let scoped (pool: Pool) fail : Flow<unit, string, unit> =
    let acquire index : Flow<unit, string, int> =
        flow {
            do! Flow.sleep (TimeSpan.FromMilliseconds(if index = 2 then 12.0 else 2.0))

            if fail && index = 2 then
                return! Flow.fail "Acquisition failed"
            else
                let! connection = Flow.sync (fun () -> pool.Acquire())
                return! Flow.fromOption "Pool exhausted" connection
        }

    let acquireScoped index =
        Flow.scopeAcquireRelease (acquire index) (fun id -> Flow.sync (fun () -> pool.Release id))

    flow {
        let! _ = [ 0..2 ] |> List.map acquireScoped |> Flow.sequencePar
        return ()
    }
    |> Flow.scoped

let run () = [|
    for mode in [ "Missing finally"; "Late ownership"; "Explicit ownership"; "Axial scope" ] do
        let pool = Pool()

        yield {
            mode = mode
            batch = 0
            available = 24
            leaked = 0
            outcome = "ready"
            events = [||]
        }

        for batch in 1..16 do
            let fail = batch % 3 <> 0

            let outcome =
                if mode = "Axial scope" then
                    match App.run () (scoped pool fail) |> Async.RunSynchronously with
                    | Exit.Success() -> "success"
                    | Exit.Failure _ -> "failure"
                else
                    (manual mode pool fail).GetAwaiter().GetResult()

            let available, events = pool.FinishBatch()

            if (mode = "Explicit ownership" || mode = "Axial scope") && available <> 24 then
                failwith $"Unexpected leak: {mode}, batch {batch}"

            yield {
                mode = mode
                batch = batch
                available = available
                leaked = 24 - available
                outcome = outcome
                events = events
            }
|]
