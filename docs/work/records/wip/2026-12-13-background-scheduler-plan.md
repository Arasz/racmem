# Plan: scan CPU, runtime metrics, background scheduler

Date: 2026-12-13. State: rulings taken 2026-12-13; PR 1 (#1038) and PR 2 (#1039) merged.
Input: the owner's design and three reviews (architecture, .NET performance, testability).
Evidence for the load problem: [research record](2026-12-12-read-io-and-cpu-load-research.md).

## All three reviews agree

- Add the `entries(source_file)` partial index first. On a copy of a 1.3 GB bank the per-file query went
  from `SCAN entries` (18.3 ms) to an index seek (under 0.01 ms).
- Read and remove a request. The database rows stay the durable record. A poison request is counted on the
  row, not held at the head of a channel.
- Keep out of the scheduler: both watchdogs, the shutdown flushes, the watch event source.
- Take a CPU profile on the Windows machine before the refactor. The CPU cause is not proven.

## Checked after the reviews

- `SqliteCommand.Cancel` does nothing (Microsoft Learn). `src` calls neither `sqlite3_interrupt` nor ONNX
  `RunOptions.Terminate`. A time budget is soft today. A hard stop needs those two calls and loses the
  partial work; a VACUUM longer than its budget never finishes.
- The heavy maintenance pass and the 15 s poll both call `MaintenanceJobRunner.RunDueAsync` with no guard
  (`BankMaintenanceHostedService.cs`). This is a defect of its own, whatever the scheduler becomes.
- The project uses `Microsoft.NET.Sdk.Web` and sets no GC mode, so it runs Server GC.

## What could give 1000 % CPU (inferred, not profiled)

ONNX intra-op threads default to half the cores (8 on the owner's machine). Watch digests are limited per
project (4, at most 16), with no global limit. Server GC can use one GC thread per core.

## PR order

| # | PR | Proof |
|---|---|---|
| 1 | `source_file` partial index; check the chunk-column recompute scans too | query-plan test fails without the index |
| 2 | Persist `System.Runtime` metrics (CPU time, working set, GC, thread pool) through `IMeasurementRecorder`; on Windows add `GetProcessIoCounters` (includes cache hits, no built-in .NET instrument exists) | rows after one flush, fake clock |
| 3 | Single-flight guard for maintenance jobs | a test that runs both loops and sees one execution |
| 4 | Profile with PR 2, then cap CPU: one global digest limit, ONNX thread cap, GC mode | CPU time for 500 edits, before and after |
| 5 | ADR for the scheduler, including "no scheduler" as an option | decision recorded |
| 6+ | Scheduler, one service per PR: sweep, extraction, maintenance poll, embed drain last | the criteria below |

## Scheduler shape (proposed, depends on the rulings)

```csharp
public interface IBackgroundTask
{
    string Name { get; }
    int Order { get; }
    long Lag { get; }   // from durable rows or EventPump<T>.QueuedCount
    Task<SliceResult> RunSliceAsync(WorkBudget budget, CancellationToken ct);
}
```

One `BackgroundScheduler` runs a round in `Order` and skips idle tasks. Producers keep `IEventPump<T>`, so
`IExecutionRequest` and a channel dictionary are not needed. Embedding keeps one ONNX caller.

## Acceptance criteria (fake `TimeProvider`; each must be seen to fail)

1. A slice is cancelled at its budget, not one tick before.
2. Tasks start in the declared order.
3. An idle task gives its slot away at once.
4. A task that ignores its token is counted as an overrun.
5. Lag is the count after the slice.
6. A signal that arrives during a run causes one more run.
7. A request that always fails is parked after N attempts, and the next ones run.
8. A cancelled job leaves no "done" stamp, and the rerun gives the same rows.
9. Shutdown ends within 10 s with hanging stores; the log flush runs last.
10. After a restart, work is found again from the database.
11. A task that is not registered fails a test.

## Owner's rulings (2026-12-13)

1. Budget: work units (rows or files). Time is measured and overruns are reported; nothing is cancelled.
2. Requests: removed on read. The database row stays the record; failures are counted on it and the row is
   parked after N attempts.
3. Parallel: inside one task, under one global limit. Tasks run one after another. Watchdogs, shutdown
   flushes and the watch event source stay outside the scheduler.
4. Start now: PR 1 (index), then PR 2 (metrics).

Ruling 1 replaces acceptance criteria 1 and 4: a slice takes at most its unit limit, and a slice longer than
its expected time is counted, not cancelled. Criterion 8 stays for host shutdown.
