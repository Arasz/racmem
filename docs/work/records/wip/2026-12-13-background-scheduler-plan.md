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

## Owner's rulings, round 2 (2026-12-13)

The decision is [ADR-0174](../../../adr/0174-all-background-work-goes-through-a-two-lane-executor.md). The rulings
came after the architect's two review rounds and the owner's review on PR #1046. In the owner's words:

1. "we can do vacuum every 4h and we don't care for delays for now"
2. "we can add priority embedding only topic, but it needs to be clearly presented and controlled by types"
3. "drain should be: amount at the start - amount processed -> it is possible that it will not be 0"
4. "sweep limit, the extraction read, then parallel work in this feature branch"
5. "there is no need for cpu limits if we will have at most 2 processing task"
6. "vacuum, retention etc are the same execution request as everything else"; two lanes by type.
7. "trigger sends task execution request (it can be a timer or event or anything), most important point is all
   background work goes through executor"
8. "lets add to the request failure count and drop it after 3 failures were achived"
9. "lag means topic not empty"
10. "flushes -> through executor"; "watchdogs need to be separate"
11. "lets increase the log buffer"

What they replace: ruling 3 ("tasks run one after another", and what stays outside); acceptance criterion 5
("lag is the count after the slice"); the `IBackgroundTask` shape above; and the deferred items in `spec.json`.
Ruling 9 defines lag. Ruling 3 of this list stays as the drain's metric number.

## Plan, round 2

Each slice is one PR into `feature/execution-scheduler`, test first, version 6.1.0, one changelog line. The
slices run one after another because they share the executor.

| Slice | Change | Acceptance criteria | Test that must fail first |
|---|---|---|---|
| 0 | ADR-0174, this section, spec | `spec_holes.py` reports 0 open holes | - |
| 1 | Request contract, executor with 2 lanes, turn result, coalescing with failure count, architecture test with today's loops on its list | 2 tasks at most; topics served in order; full batch by rows selected; third failure drops; lag returns to 0 | one failed row of 128 leaves the rest without a request; adding a `PeriodicTimer` fails the architecture test |
| 2 | Existing tasks, maintenance and flushes become requests; poll and heavy pass removed; vacuum 4 h; log buffer 16,384; shutdown flush last | one job per turn; migration on lane 1; lane 1 pauses in vacuum; no log line lost at 10,000 lines | a blocked vacuum does not delay a lane-1 request made before it; 10,000 lines at buffer 2,048 drop some |
| 3 | Watch digests and folder scan through the executor | one digest at a time; a full topic falls back to a rescan | more events than the topic holds, then assert every file digested |
| 4 | `PriorityEmbedRequest` and `BacklogEmbedRequest` | priority rows are embedded in the next turn; only writers that receive the topic can send it | new chunks behind a backlog are embedded last today |
| 5 | Sweep unit limit with a cursor on `id`; one connection per turn | at most 128 deletions per turn | 384 expired entries are deleted in one turn |
| 6 | Bounded shared-index read in extraction | a turn reads no more than its limit | the read returns every shared row |

After each slice the architecture test's list gets shorter. After slice 6, correct the description of PR #1046.

## Open design points for slice 1

- **Coalescing and the failure count.** `EventPump<T>` coalesces by value equality and frees the key when the
  request is read. A failure count inside the record would make a retry and a new trigger two different
  requests, and "drop after 3" might never fire. Rule: the failure count is not part of equality, and the topic
  keeps the higher count when it merges two requests.
- **Tool calls that expect a result.** `trigger_maintenance` returns a result to its caller. Check whether its
  actions run synchronously today. If they do, the tool must wait for its request to end.
- **Log buffer size.** The right size depends on the vacuum time and the log rate, which are not measured. A
  `log_entries` row holds 2-6 KB, so 16,384 buffered lines can cost about 30-100 MB. The setting
  `logs.buffer-capacity.global` can lower it.
