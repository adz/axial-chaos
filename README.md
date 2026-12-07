# Concurrency under chaos

Companion code for the F# Advent Calendar post “Concurrency is easy until something goes wrong.”

Requires the .NET 10 SDK and Axial 0.17.0 (the same version as `../pixelripper`).

```sh
dotnet run -- 100 1000   # 100 seeded plans starting at seed 1000 (default)
dotnet run -- 30 1000    # runs the plans used for the published replay
```

Run from this directory. Outputs `report.html` (open in a browser, no server or JS dependencies) and `stress.json` (raw plans, events and checks). The page replays recorded execution events; nothing is simulated in the browser.

## Experiments

1. **Nested failure and cancellation** (`Program.fs`). A root, three branches and six leaves; each leaf holds a resource with a 180 ms release. Success, one injected failure, and external cancellation, run with `Task.WhenAll`, coordinated tasks (shared linked `CancellationTokenSource`), and Axial (`sequencePar` + `scopeAcquireRelease`). Every implementation records a node's terminal event after its resource is released.
2. **Where did the connections go?** (`Leaks.fs`). 16 batches against four pools of 24 connections: missing `finally`, late ownership (has a `finally`, still leaks on partial acquisition), explicit ownership (correct), Axial scope. Each pool records acquisition and release by connection ID. The viewer replays those events in order at a readable pace and marks the connections still held when a batch returns. Correct variants assert full recovery after every batch.
3. **Torture wall** (`Stress.fs`). Seeded plans of acquire/work/cleanup delays with an optional failure or cancellation, run against Axial, a correct manual Task implementation and single-rule mutants of it. We check a bunch of invariants on every run. A seed reproduces the plan, not the scheduler interleaving.

The program exits 1 if the correct manual control violates an invariant or a mutant is never detected. A small seed range can miss mutants even when the recorder works. Axial violations are reported separately.

Interruption propagation is checked with a 5 ms grace after the observed trigger; late events are observed for 150 ms after the root returns. Both are bounded observations, not proofs.
