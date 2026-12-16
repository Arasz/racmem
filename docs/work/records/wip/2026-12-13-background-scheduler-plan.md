# Plan: scan CPU, runtime metrics, background scheduler

Date: 2026-12-13. State: rulings taken 2026-12-13; PR 1 (#1038) and PR 2 (#1039) merged.
Input: the owner's design and three reviews (architecture, .NET performance, testability).
Evidence for the load problem: [research record](2026-12-12-read-io-and-cpu-load-research.md).

The [design review follow-up](2026-12-13-background-scheduler-design-review.md) records the changes
proposed on PR #1047. The implementation plan below incorporates them. Earlier sections record how the
design evolved.

## Findings from the first reviews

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

## Original PR order

| # | PR | Proof |
|---|---|---|
| 1 | `source_file` partial index; check the chunk-column recompute scans too | query-plan test fails without the index |
| 2 | Persist `System.Runtime` metrics (CPU time, working set, GC, thread pool) through `IMeasurementRecorder`; on Windows add `GetProcessIoCounters` (includes cache hits, no built-in .NET instrument exists) | rows after one flush, fake clock |
| 3 | Single-flight guard for maintenance jobs | a test that runs both loops and sees one execution |
| 4 | Profile with PR 2, then cap CPU: one global digest limit, ONNX thread cap, GC mode | CPU time for 500 edits, before and after |
| 5 | ADR for the scheduler, including "no scheduler" as an option | decision recorded |
| 6+ | Scheduler, one service per PR: sweep, extraction, maintenance poll, embed drain last | the criteria below |

## Original scheduler shape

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

## Original acceptance criteria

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

## Proposed refinements after review

- Keep one turn per topic per round. Each lane advances after a turn, including a flush that queues a
  continuation. The two-task limit counts background turns. Search and the first chunk of `add_memory`
  embed on the foreground request path.
- Make vacuum take exclusive admission with respect to lane 1 turns. Wait for any active turn to finish,
  keep pending work queued, and release admission after the job exits. Apply this to both vacuum jobs.
- Keep 128 as the sweep deletion ceiling across a turn, and examine at most 128 project entry rows in that
  turn. Advance by the last examined ID even on a page with no deletions. The next pass handles rows that
  appear behind the cursor or above the pass bound.
- Keep the existing results of the cleanup and sharing tools. The caller waits outside the executor across
  continuation turns.
- Keep 16,384 as the configurable log buffer default. Check persistence after a blocked lane recovers, and
  measure retained heap and catch-up time with representative logs.

## Implementation plan

Each slice is one PR into `feature/execution-scheduler`, test first, version 6.1.0, one changelog line. The
slices run one after another because they share the executor.

On 2026-12-13 the owner moved the completion contract from slice 1 to slice 5, where its first caller is.

| Slice | Change | Acceptance criteria | Test that must fail first |
|---|---|---|---|
| 0 | ADR-0174, this section, spec | `spec_holes.py` reports 0 open holes | - |
| 1 | Add typed requests, two lanes, turn results, coalescing, and an architecture allowlist for existing runners | Each lane visits topics in order and runs one request per visit. A full batch continues based on rows selected. A third failure drops the coalesced request. The drain figure reaches zero when no rows remain. | Keep log and digest ready through a full round and assert the exact seven-topic order and one turn per topic. Use 130 pending rows with one failure in the first 128 and assert the drain continues. Send a duplicate during the third attempt and assert a terminal failure leaves no retry queued. Add an unapproved `PeriodicTimer` and assert the architecture test detects it. |
| 2 | Route existing tasks, maintenance and regular flushes through the executor. Remove the poll and heavy pass as runners. Add the vacuum handoff, four-hour default and 16,384-entry log buffer | Run one maintenance job per turn. Both vacuum jobs wait for active lane 1 work, block new admission and release it on exit. Preserve the cadence override. A log flush persists at most 2,000 rows per turn and requests a follow-up when more remain. Final shutdown flush respects the host deadline and sink ownership. | Use barriers to hold a lane 1 turn and then vacuum, in both arrival orders. Assert no overlap, queued work resumes after success, failure and cancellation, and both vacuum jobs use the handoff. During a blocked turn queue 10,000 distinct records into an empty buffer. Release the turn and assert each record reaches storage once, no records are dropped, and the other topics advance between batches. Run with the previous default of 2,048 to prove the persistence test fails. |
| 3 | Route watch digests and folder scans through the executor | Run one digest at a time. Recover a full topic with a rescan. | Submit more distinct changes than the digest topic can hold and assert that every changed file is indexed. |
| 4 | Add `PriorityEmbedRequest` and `BacklogEmbedRequest` | Select pending rows named by the priority request at its next eligible topic visit. Only writers that receive the topic can submit it. Preserve request-path embedding. | Add a multi-chunk memory behind a large backlog just after the priority visit. At the next priority visit, assert that its pending rows run before that round's backlog, and that the foreground chunk is not embedded twice. |
| 5 | Add a completion contract for tool requests. Run sweep and manual cleanup in bounded pages on lane 2 | Each turn uses one project and connection, examines at most 128 project rows and deletes at most 128 actual entry rows. Continue after a page with zero deletions. Preserve shared protection, access modes, dry run and tombstones. Return the final cleanup result to the caller. Tool waiters settle on every terminal outcome. | Seed 384 expired entries across projects and place protected or ineligible rows in the first page. Assert both limits per turn, then verify every eligible row is swept. Exercise manual dry run and destructive cleanup across pages, and assert the response comes after the last turn with the full result. |
| 6 | Bound extraction's shared-index read and route extraction through lane 2 | Each turn reads at most its row limit. The sharing call receives its existing result when the operation completes. | Seed more shared rows than one turn may read. Assert the read limit on each turn and the same final sharing result as before the bounded read. |

After each slice, remove any obsolete runner exceptions from the architecture test. After slice 6, correct the
description of PR #1046.

## Implementation details

- **Coalescing.** `EventPump<T>` frees the key when it reads a request. Keep the failure count out of the
  identity, and atomically merge pending duplicates with the highest count across the active turn and its
  continuation. On the third failure, drop that request and its pending duplicate. A trigger after that
  terminal outcome can start a fresh request.
- **Tool completion.** `trigger_maintenance` currently awaits the result of cleanup and sharing. Keep one
  completion per call. The tool submits work and waits outside the lane. Each turn returns control to the
  lane before any continuation runs. Preserve cancellation and access checks. Settle the caller on
  completion, terminal failure, cancellation, shutdown or queue refusal.
- **Log buffer size.** The 30–100 MB estimate assumes 2–6 KB retained per buffered entry. Measure heap and
  catch-up time on the target machine. Use `logs.buffer-capacity.global` to lower the default.
- **Shutdown.** Keep the final log flush after any shutdown checkpoint and stop regular flush admission
  first. Give the final attempt only the remaining host shutdown budget. If an active flush still owns the
  sink at the deadline, record the skipped attempt and end shutdown. A work budget reports an overrun and
  leaves the running turn in place. The host deadline bounds the wait.
