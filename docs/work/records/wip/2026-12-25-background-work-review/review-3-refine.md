# Refinements to the two-lane executor (PR #1046, head 008bc43e)

Scope: the two-lane executor of ADR-0174 stays. This document only corrects and completes it.

Paths are relative to `tree-pr`. `INF` = `src/AiRaccoon.Infrastructure`.

Evidence labels:

- **Read**: follows from the cited lines.
- **Measured**: I ran it (method given).
- **Inferred**: follows from the code, but I did not reproduce it.
- **Unverified**: needs the stated check first.

I did not build the code or run any test. "Test" means a test to write. By reading, most fail on this head; the text says where a test only confirms or protects behaviour.

**Owner decision** marks a refinement that changes ADR-0174 or an owner ruling: A1, A2, A7, A12 and the interim limit in B1.

## 1. Verdict

The core is sound. Requests are typed, equal requests coalesce, a turn failure does not stop its lane, two callers can no longer run the same job at once, and vacuum has a tested handoff with lane 1.

Three gaps stop the change from meeting the problem's outcomes:

1. **The largest load source is not on the executor.** Watch digests and scans still run as before. "At most two background tasks" is not true on this head.
2. **One turn can hold everything.** A model migration is one turn without a limit. A vacuum or repair that waits for it holds lane 2 too, so logs, metrics and checkpoints stop.
3. **Backlog and delay are still mostly invisible.** The new gauges can show 0 while work waits, and they make an idle server write to the bank every 30 s.

Part A lists defects in what is built. Part B lists ADR-0174 slices that are not built. The plan and changelog already admit some of part B.

| ID | Refinement | Priority |
|---|---|---|
| A1 | Bound the migration turn and the wait to close lane 1 | must |
| A2 | Start a migration without lane 2; no embed turn before its reconcile | must |
| A3 | Stop writing lag rows on an idle server | must |
| A4 | Back off a job that keeps failing | must |
| A5 | Make waiting, age, failures and drops visible | must |
| B1 | Put digests and scans on lane 2 | must |
| A6 | Pin the pending-row SELECTs to their index | should (cheap, do early) |
| A7 | Correct the drain lag figure | should |
| A8 | Put lane 2 topics in the ADR order | should |
| A9 | Make shutdown losses smaller and always counted | should |
| A10 | Restart a lane that stops | should |
| A11 | Give failed sweep and extraction turns the retry the ADR promises | should |
| A12 | Vacuum only when there is space to reclaim | should |
| A13 | Signal the embed drain directly from the check | should |
| B2 | Bound sweep and extraction turns; route the tool path | should |
| B3 | Priority embedding | should |
| B4 | Mark what is built in the ADR and the spec | must (documents only) |
| A14 | One way to declare "needs lane 1 closed" | could |
| A15 | Small corrections | could |

## 2. Part A: defects in the built slices

### A1. A migration can block both lanes without limit (must) — Read

**Where**

- `INF/Embedding/EntryEmbedder.cs:190-207`: `DrainMigrationAsync` loops until no pending row is left. It is one lane 1 turn (`INF/Maintenance/MaintenanceTurns.cs:142-157`).
- `INF/Execution/LaneAdmission.cs:61-78`: `CloseAsync` waits for the running lane 1 turn with no limit.
- `INF/Maintenance/MaintenanceTurns.cs:88-91` and `MaintenanceJobs.cs:57,109`: repairs and both vacuum jobs make that wait inside a lane 2 turn.

**Effect.** If a vacuum or repair becomes due during a migration, lane 2 waits for the rest of the migration. Log flush, metrics flush, WAL checkpoint, sweep and extraction all stop. The log buffer (16,384) then refuses entries. The WAL is not truncated while the migration writes the whole bank. The code embed drain also waits, although a code row has nothing to do with a memory migration. A comment in the code mentions an owner backlog of 47,723 rows.

In the base, the flushers had their own loops, so this stall of the flushers is new.

**Refinement**

1. *Must.* Do not wait for a migration. If the running lane 1 turn is a migration, return "deferred" at once and do not close the lane. The job turn then ends without a failure count and without a ledger stamp, so the next 15 s check queues it again.
   - Keep the full wait for an ordinary embed batch. That turn has a row limit, and closing first stops the next one. A flat time limit is wrong here: drain turns run back to back in a backlog and may take longer than the limit, so vacuum and repairs could be deferred forever.
   - **Owner decision:** the ADR says "an active turn finishes first". This adds one exception.
2. *Should.* Bound the turn. One migration turn embeds one drain batch, renews or releases the lease, and queues itself again while rows remain. The `model_migration` row is already the durable record.
   - Run the vec-dimension reconcile and `chunkBudgets.RunAsync` (lines 175-184) only in the first turn of a migration. Record that this phase is done; do not repeat it per turn. The re-chunk phase itself stays one unbounded turn until someone splits it.
   - `FinishModelMigration` runs only when no pending row is left.

Step 1 alone removes the lane 2 stall. Step 2 also lets code embedding and vacuum in between batches. With step 1 only, a vacuum is deferred until the migration ends. This fits the ruling "we don't care for delays for now".

**Tests**

- Hold a *migration* turn on a barrier and make vacuum due. Assert: a log flush turn runs, lane 1 admission is open, `maintenance_jobs` has no new vacuum stamp, and the failure count is 0.
- Keep the embed topic full with ordinary batches and make vacuum due. Assert that vacuum runs after the current batch (protects today's behaviour).
- Seed 3 batches of pending rows under an open migration and one pending code row. Assert the code row is embedded before the migration finishes.
- Measurement: during a migration on a large bank, the longest gap between two log flushes and the peak WAL size.

### A2. Migration start depends on lane 2, and an embed turn can run first (must)

**Late start — Read.** The only producer of the lane request is `MaintenanceTurns.cs:55`, inside the check turn on lane 2. `Settings/SettingsEndpoint.cs:132` commits the migration but signals nothing (its `ModelMigrationRequest` is a different type with the same name). `ToolGate` refuses bank tools while a migration is open. So any long lane 2 turn extends an outage that the user sees. In the base, a long heavy pass did not block the 15 s poll that started migrations.

**Wrong order — Inferred.** Lane 1 visits the embed drain before the migration (`src/AiRaccoon/Setup/AppRegistrations.cs:269-270`). `EmbedPendingBatchAsync` (`EntryEmbedder.cs:314-325`) checks only that a provider exists, not that a migration is open.

Between the migration commit and its first turn, a drain can embed rows with the new engine before `ReconcileVecDimensionsAsync` has rebuilt the vector table. If the dimensions differ, I expect the write to fail. `IsRowFailure` (line 535) accepts that error, the engine probe succeeds, and each row is charged an attempt (line 500). After three such turns the rows leave `SelectAllPendingForEmbed`, so the migration closes without them. They keep no vector until the next engine change resets the attempts. The drain itself is the same in the base, so this risk is not new.

**Refinement**

- Queue the lane request right after the migration commits, from the server-side store method that commits it. Keep the 15 s request as recovery.
- Put the migration topic first in lane 1. **Owner decision:** the ADR lists it last. The guard in the next point is the actual protection; the order only saves one turn.
- Skip the memory drain while a migration is open. That is one indexed read at the start of the turn; queue the migration request and return. The migration embeds those rows anyway.

**Tests**

- Block lane 2 on a barrier, start a migration through the endpoint, assert that it starts without a lane 2 turn.
- Bank with 384-dimension vectors, a full pending backlog, a queued memory drain, and a migration to another dimension. Assert `embed_attempts = 0` on every row and that all rows are embedded at the end. This test also confirms or refutes the inferred part.

### A3. An idle server never stops writing to the bank (must) — Read; amount calculated

**Where**

- `INF/Execution/LaneTopic.cs:69-78` records a lag row after **every** turn.
- `MaintenanceTurns.cs:35-37` and `138-140` pass a recorder. Both turns run every 15 s on an idle server.
- `INF/Metrics/MetricsFlusher.cs:170` counts those rows as real work, so each 30 s flush commits them and then commits five self-metric rows (`:309-322`).

**Effect.** About 4 lag rows and 5 self-metric rows per flush, in two commits. That is a rate of roughly 26,000 rows and 5,800 commits per 24 h of idle uptime. The default idle shutdown after 4 h limits one session to about a sixth of that. Each commit moves `data_version`, so the other pooled connections run the full schema pass at their next open (`INF/Sqlite/SqliteConnectionFactory.cs:467-475`).

The ADR amendment of 2026-12-14 names this exact problem and fixes it only for the two flush topics. The changelog also says that a topic reports lag "with a request left after a turn", which is not what the code does.

**Refinement.** Record on change only: write 1 when the topic starts to lag, write 0 once when it stops, write nothing while it stays at 0. Then remove the "null recorder means the turn records its own lag" rule and the two flush exceptions, because one rule covers all topics. A5 gives the live figure.

**Tests**

- Unit: run 20 check turns with an empty queue after each. Assert zero recorded lag rows. Then leave a request queued, run it, and assert exactly one 1 and one 0.
- Host: idle server on a `FakeTimeProvider` for 10 minutes. Assert that `metrics` holds only runtime samples (every 5 minutes).

### A4. A job that cannot succeed runs 12 times per minute (must) — Read

**Where.** `LaneTopic.cs:80-107` retries at once and drops after the third failure. The next check finds the job still due, because a failure leaves no stamp (`MaintenanceJobRunner.cs:142-148, 198-209`), and starts again with a fresh count. The changelog documents "3 times in each 15 s". The base tried about once per 15 s.

**Effect.** For a vacuum that fails late, for example on a full disk, this is up to three rewrites of the bank per cycle, each with lane 1 closed. A short busy period uses all three attempts at once, because no time passes between them. Each cycle writes three warnings and one error to the log sink.

**Refinement.** Keep "drop after 3 failures". Add a not-before time per job name. Keep it in `MaintenanceJobRunner`, which sees both the failed run and the due-check; the check turn cannot see a drop in `LaneTopic`. After every third failure in a row, wait 1 minute, then double, up to 1 hour or the job's own interval, whichever is smaller. Memory only; a restart or a success clears it. A user-requested repair may start at once when a new request row appears.

Also protect the ledger stamp (`MaintenanceJobRunner.cs:150-155`). It is outside the `try`, so a busy or cancelled stamp after a finished vacuum makes the vacuum run again. Write it with `CancellationToken.None` and with the existing `BusyRetry`. Limit: if shutdown arrives during `VACUUM`, the `ANALYZE` that follows gets the cancelled token, so the body fails before the stamp (Inferred). To cover that, treat the job as done once `VACUUM` returns and leave `ANALYZE` to the next check.

**Tests**

- A job that always throws, 10 minutes of fake time. Assert the number of runs (120 today; about 12 with the backoff, 3 per cycle).
- Cancel the token after the job body and before the stamp. Assert the stamp exists. Repeat with one busy error on the stamp and assert that the body ran once.

### A5. The operator still cannot see what waits, how long, or what failed (must) — Read

**Where**

- `LaneTopic.cs:76-77`: the only general figure is 0 or 1, written after a turn. While a turn is stuck nothing is written, for that topic or for the topics behind it.
- `LaneTopic.cs:71-74`: an overrun is logged only when the turn ends. A turn that never ends is never reported.
- `LaneTopic.cs:96-107`: failures and drops exist only as log lines, and the log sink itself needs lane 2.
- `LaneTopic.cs:42-46`: a duplicate that arrived during the third attempt is discarded with no log at all.

**Effect.** Problem 3 asks for amount, lateness and failure state per kind of work. Only a yes/no answer exists, and it is missing exactly when a lane is blocked.

**Refinement.** Keep the owner's meaning of lag ("topic not empty"). Add an in-memory status per topic: queued count, time of the oldest queued request, start time of the running turn, last result, failures in a row, total drops, and next retry time (from A4). `EventPump` stores the enqueue time next to the coalescing key; the first enqueue wins.

- Expose it as observable instruments on the existing meter and in one existing status tool or command. It costs no bank write.
- Write one histogram row, queue wait in ms, only for turns that did work.
- A turn that passes its expected duration logs once *while running*, from the existing trigger side, not from the blocked lane.

Do not add a new store or a new background loop for this.

**Tests**

- Block lane 2 with a barrier, queue a sweep, advance 10 minutes. Assert: status shows sweep waiting 10 minutes and the blocker running 10 minutes, and one overrun log exists before the turn ends.
- Drop a request after three failures. Assert drops = 1 and the last error is visible.

### A6. The drain's SELECTs still scan the whole table after ANALYZE (should; cheap) — Measured on a model table

**Where.** `INF/Sqlite/MemorySql.cs:362-364` (`SelectAllPendingForEmbed`) and `:415-418` (`SelectAllPendingCodeForEmbed`). The due-check queries (`:322`, `:393`) and the new count (`:406`) are pinned to the index; the SELECTs that feed every drain turn are not. This is not new, but it is the "15 s poll scans its table" cost in another place.

**Measurement.** In-memory table, 100,000 rows of about 1 KB, index `(embed_state, project_id)`, statistics taken when all rows were embedded. System SQLite 3.54.0, **not** the bundled SQLite3MC. One run each.

| Query | 11 pending rows at the end | All rows pending |
|---|---|---|
| Today (`ORDER BY id`) | `SCAN entries`, 11.9 ms | scan, stops at the limit, 0.07 ms |
| Pinned, `ORDER BY id` | index + sort, 0.09 ms | index + sort of the full backlog, 51 ms |
| Pinned, `ORDER BY project_id, id` | index, no sort, 0.03 ms | index, no sort, 0.16 ms |

The normal case is the first column: every write or digest signals a drain for a few new rows at the end of a large table. On disk the difference is larger, because the scan reads the row pages.

**Refinement.** Pin the index and use `ORDER BY project_id, id`. Do **not** pin with `ORDER BY id`: that makes a large backlog slow. The third form alone can starve a project: if an early project keeps receiving rows, a later one never drains, which today's id order prevents. So rotation is part of the refinement. Keep the last project in the drain turn, select from the next `project_id` above it, and wrap at the end. The migration loop needs no rotation, because it drains everything. Check callers and tests that expect id order (`EntryEmbedderMarksABatchInOneTransactionTests.cs:58`).

**Test.** Extend `PendingPollPlanTests` with both SELECTs on an analysed bank. Assert `SEARCH ... USING INDEX` and no `TEMP B-TREE`. Add two projects, refill the first after every turn, and assert that the second project drains.

### A7. The drain lag shows 0 while rows wait (should) — Read

**Where.** `INF/Embedding/EmbedDrainTurn.cs:51-78`.

- **Failed pass.** `RunAsync` logs the failure and does not throw. The request is gone, so the queue is empty, `ReportLag` clears `_owed`, and the gauge writes 0 although the full backlog remains.
- **Growing backlog.** `_owed` is counted once. If 10 rows wait and a mass edit then adds 5,000, the figure reaches 0 after the first batch and stays there, because `??=` does not count again on 0.

**Refinement.** After a failed pass, keep the last count. When the figure reaches 0 but the topic still has a request, set `_owed = null` so that the next turn counts again (one indexed count).

This stays inside the ruling "amount at the start minus amount processed": it starts a new "start". It changes the ADR sentence on lag slightly (**owner decision**), so amend it.

**Tests.** Engine that throws with 5 pending rows: the gauge must not be 0. Start with 10 rows, add 5,000 during the first turn: the second turn must report more than 0.

### A8. Lane 2 visits topics in another order than the ADR (should) — Read

`AppRegistrations.cs:272-279` puts check, job, sweep and extraction before the two flushes. ADR-0174 lists the flushes first. `LaneCompositionTests` asserts the built order, so the difference is locked in.

**Effect.** When a round starts with a due vacuum, buffered logs wait for the vacuum and for the unbounded sweep and extraction turns. With the ADR order, the buffer is empty before the long turn starts. A round still visits every topic once, so this lowers the peak and does not remove the delay.

**Refinement.** Order: log flush, metrics flush, check, job, (digest, scan), sweep, extraction. Change the composition test to match the ADR.

**Test.** Queue a flush and a blocking job for the same round. Assert that the flush runs first.

### A9. Shutdown can lose buffered rows, partly without a count (should)

**Budget — Read.** Host shutdown has 10 s in total (`src/AiRaccoon/Hosting/Node/ShutdownEndpoint.cs`), and Microsoft documents that `ShutdownTimeout` includes `StoppedAsync`. `FlushLifecycleService.StoppedAsync` runs last, on that same budget. If a vacuum or an ONNX call holds a lane for 10 s, the token is already cancelled and both final flushes give up immediately.

**Interrupted flush — Read.** A regular flush turn that is running when the host stops:

- *Logs* (`INF/Logging/LogFlusher.cs:136-179`): the drained rows that are not yet written are counted as dropped, although a final flush follows a moment later and the bank is healthy.
- *Metrics* (`INF/Metrics/MetricsFlusher.cs:180, 248-262`): the cancellation is thrown before line 186 counts the rows. Up to 5,000 rows are lost and `metrics.abandoned` does not show them. The base has the same throw; the row cap is new.

**Refinement**

1. Keep the drained but unwritten rows in the flusher under its `_sink` lock, and let the next flush write them first. Final flush included. This removes both losses with one field per flusher. Memory stays bounded by one batch. Hold them only after cancellation, so the ADR rule for failed writes does not change.
2. Reserve time for the final flush: let the executor stop waiting for a lane after 7 s, which leaves 3 s. This helps when an ONNX call holds the lane. When a vacuum holds it, the write lock is still taken, so the reserve mostly lets the loss be counted and not written. Only step 3 helps there.
3. *Could, Unverified.* Interrupt a running vacuum at shutdown with `sqlite3_interrupt` on the connection handle, registered on the token around the statement. Cancelling the command does nothing today (problem definition). First prove that it works with the bundled SQLite3MC. It would also shorten restart and self-update.

**Tests**

- Cancel the lane token between two chunks of a 2,000-row flush, then run the final flush. Assert that every row is stored exactly once and that dropped = 0. Same for metrics.
- Hold lane 2 on a barrier for longer than the budget. Assert that the final flush still gets a live token, and that every row it cannot write is counted.
- For step 3: vacuum a large file, cancel, assert that the statement ends early and `PRAGMA integrity_check` is ok.

### A10. A lane that stops stays stopped (should) — Read

`INF/Execution/Executor.cs:27-42` logs event 546 and never starts the part again. The process continues without embedding or without flushes and maintenance. If lane 2 is the dead one, event 546 cannot reach the bank log. I found no path that throws out of `Lane.RunAsync` today, so the chance is low and the effect is large.

**Refinement.** Loop in `RunPartAsync`: log, wait 5 s on the `TimeProvider`, start the part again. Create a new `Lane` or trigger run from the same topics. Show it in the A5 status.

**Test.** A topic whose `RunOneAsync` throws once. Assert that a second request on the same lane still runs.

### A11. Most topics never use the failure rule (should) — Read

The executor retries when a turn throws. But sweep (`INF/Degradation/SweepTask.cs:39-49`), extraction (`INF/Extraction/ExtractionTask.cs:38-48`) and the embed drain (`EmbedDrainTurn.cs:59-62`) catch everything. For them the count is always 0 and the A5 status would show "succeeded".

- **Embed drain:** the next 15 s check finds the pending rows again. Keep it, but report the failure.
- **Sweep:** a busy bank at the wrong moment delays it by 24 h, the default interval. Server restarts make this worse: the first run comes one full interval after start, and the default idle timeout is 4 h, so a server that starts on demand may never sweep. That second part is the same in the base.

**Refinement.** Let sweep and extraction throw after logging. Return an explicit turn result (done, failed, deferred) from the turn if you add "deferred" for A1; do not use exceptions for three meanings. For sweep, keep its own topic, store the last run in `maintenance_jobs`, and let the trigger compute the first wait from it. If no stamp exists, write "now" and do not sweep: the due rule for jobs treats a missing stamp as due (`MaintenanceJobRunner.cs:198-203`), and sweep deletes entries. For the same reason, do not turn sweep into an `IMaintenanceJob`.

**Tests.** Sweep store that is busy once: the sweep completes on the second attempt without waiting 24 h. A bank with a sweep stamp 25 h old: a sweep is queued soon after start. A bank with no stamp: no sweep at start, and a stamp exists.

### A12. Vacuum rewrites the bank even when nothing can be reclaimed (should) — Read

`MaintenanceJobs.cs:49-67` runs `VACUUM; ANALYZE;` every 4 h without looking at free space. While it runs, both lanes are blocked, and foreground writes and digests can hit the 5 s busy timeout.

**Refinement.** Keep the ruling of 4 h as the *check* interval. In the job, read `PRAGMA freelist_count` and `page_count`. Run `VACUUM` only above a threshold (start with 10 % or 64 MB free); otherwise run only `PRAGMA optimize`. An explicit `maintenance.vacuum-interval-days` can keep the unconditional behaviour. **Owner decision:** this narrows the 4 h ruling. Free pages do not show fragmentation inside pages; keep an unconditional vacuum every 7 days if that matters.

**Tests.** Bank with an empty freelist: no `VACUUM` statement in the trace and admission never closes. Bank with 20 % free pages: it runs. Measurement: bytes written per day, before and after.

### A13. The embed signal takes a detour through lane 2 (should) — Read

`PendingEmbedJob` and `CodeReindexJob` only queue an embed request (`CodeReindexJob.cs:47-51`). To do that they use a job turn: open the bank, signal, stamp the ledger (a write), count all pending rows.

**Effect**

- After a restart, the jobs queue in list order (`AppRegistrations.cs:191-230`). The signal waits behind every due repair and vacuum, so embedding of waiting rows can start much later than needed.
- During a long backlog, both jobs repeat every 15 s with one ledger write each.

**Refinement.** Let `MaintenanceCheckTurn` queue the `EmbedDrainRequest` directly when `HasWorkAsync` is true. Delete the two jobs and `IReportsOutstandingRows`; the drain lag gives the backlog. Keep the fingerprint reconcile as a step of the check. If anything reads `job.pending-embed.*` or `job.code-reindex.*`, keep the names or note the removal in the changelog.

**Test.** Start with pending rows and a due job that blocks on a barrier. Assert that an embed turn runs before the barrier opens.

### A14. Two ways to close lane 1 (could) — Read

Vacuum jobs receive `LaneAdmission` and close the lane themselves (`MaintenanceJobs.cs:43,57,104,109`). Repairs set `RewritesEntries` and the turn closes it (`MaintenanceTurns.cs:88-91`). The vacuum constructors also fall back to a **private** `new LaneAdmission()`, so a wiring mistake gives a vacuum with no handoff and no error. Lane 2 also creates an admission object that nothing ever closes (`INF/Execution/Lane.cs:6`).

**Refinement.** One property on `IMaintenanceJob`, for example `NeedsEmbeddingLaneClosed`. Only the turn closes the lane. Remove the constructor parameters and the `_inTurn` guard if no job can reach the admission object. This also gives A1 a single place for the deferral.

**Test.** For each registered job with the property, assert that admission is closed while its body runs (protects today's behaviour). `VacuumHandoffTests` move to the turn level.

### A15. Small corrections (could) — Read

- `src/AiRaccoon/Setup/Cli/CliCommandTree.cs:718` still says "default 7". It is 4 hours.
- `AppRegistrations.cs:98-100`: `BankMaintenanceHostedService` is registered after the executor, so its shutdown checkpoint runs while both lanes still write. It is often deferred, and the lanes then grow the WAL again. If the checkpoint should count, run it after the executor stops and before the final log flush, which keeps the ADR order.
- `BankMaintenanceHostedService.cs:25-40` now waits for the first checkpoint inside `StartAsync`. In the base it ran in `ExecuteAsync`. A large leftover WAL can delay server start (amount Unverified). Measure start time with a 1 GB WAL, or make it the first lane 2 request.
- `CadenceTrigger.cs:38-51` reads an interval only after a tick. Changing sweep from 24 h to 1 h takes effect after up to 24 h. Say so in the settings help.
- `INF/Metrics/MetricsFlusher.cs:53-55` has two `<summary>` blocks on one constant.
- `src/AiRaccoon.Core/EventPump/EventPump.cs:22` has a conditional with two equal branches.

## 3. Part B: decided in ADR-0174, not built on this head

### B1. Digests and scans on lane 2 (must before the outcomes can be claimed) — Read

**Where**

- `INF/Watch/WatchScheduler.cs` is identical to the base: 4 to 16 digests at once **per project**, no limit across projects (`:29-36, 90-107`).
- `INF/Watch/WatchPipeline.cs:66`: the event channel is unbounded. `_pending` (`:70`) coalesces by path but has no limit either.
- `WatchPipeline.cs:317-323`: a tick waits for the whole batch. `RunBatchAsync` waits for one project's gate before it dispatches the next job. So one file changed in project B can wait for thousands of files of project A.
- `BackgroundWorkGateTests` approves the watch loop, the scan `Task.Run` and the scheduler `Task.Run`, so the gate test passes.

**Effect.** With *n* active projects the bound is 4*n* digests plus scans, plus the two lanes. This is the load peak in the problem definition. The digests also compete for the SQLite writer with both lanes and with clients. A vacuum closes lane 1 only, so digests still collide with it. A digest gives up after three busy waits and waits for the next changed-files scan (5 minutes).

**Refinement for slice 3**

1. Queue one coalesced `WatchDigestRequest`: "there are pending paths". Keep the paths in `_pending`. Do not put one request per file in the topic. Then the topic cannot overflow.
2. Bound the memory: above a limit per watch (start with 10,000 paths), drop that watch's paths and set "changed-files scan needed". The fingerprint scan already is the recovery path. Bound `_events` in the same way.
3. **A turn takes a batch, not one file.** Take up to N files (start with 32), at most a few per watch in rotation, on one bank connection, one after another. The ADR plans one digest at a time and accepts delays, and "one at a time" stays true.
   - Reason: one file opens the bank about 7 times, at about 43 ms each with a passphrase. That is about 0.3 s per file, or 20 minutes for 4,000 files before any chunking (calculated, not measured). One connection per turn removes most of it.
   - One file per lane round would also add one visit of every other topic per file.
4. A folder scan is also a bounded turn: enumerate up to M files, keep the cursor in memory, queue itself again. After a restart the scan starts over; stamps make that cheap.
5. Remove the three watch entries from the approved list in the same PR.

**If slice 3 does not ship in this release,** add one process-wide `SemaphoreSlim(4)` in `WatchScheduler` now. It is a few lines and gives a real upper bound across projects. **Owner decision:** the ADR lists a digest limit under "Options not chosen", because at most two tasks would run. On this head that condition is not yet true.

**Tests**

- The plan's test (more changes than the limit; every file is indexed), plus: 4,000 changes in project A, then one in project B. Assert that B is digested within two digest turns.
- Counter around the digest body over 5 projects: maximum concurrency 1 (4 with the interim limit; 20 today).
- Measurement first: files per second for one digest at a time, with and without a passphrase. If 4,000 files take longer than the owner accepts, raise N or allow bounded parallel reads and chunking inside the turn, with one writer.

### B2. Sweep, extraction and the tool path (should) — Read

- `SweepTask.cs:83-109` handles all projects in one turn. The ADR allows one project and 128 rows.
- `ExtractionTask.cs:120-180` loads the whole shared index and handles all projects in one turn.
- `src/AiRaccoon/Tools/MaintenanceTools.cs:126` calls the sweeper directly on the request path, so a manual cleanup can run beside a scheduled one.

**Refinement.** Do the cheap half now: one project per turn, carried by a cursor in the task, then queue itself again. This needs no new SQL and limits the delay of the other topics to one project. Row paging and the tool completion contract can follow as planned.

**Test.** Three projects, a log flush queued during the first. Assert that the flush runs before the second project.

### B3. Priority embedding (should) — Read

The lane has one embed topic, and it takes the oldest rows first. A new memory waits behind a full backlog, which is hours after a large ingest or a code reindex. Only its first chunk is embedded on the request path.

**Refinement.** Build slice 4 as decided, with one simplification to consider: the request carries row ids, up to one batch; more ids than that go to the backlog. Then the topic needs no paging. The A6 order makes this slice more important, because it stops being oldest-first across projects.

**Test.** The plan's test for slice 4.

### B4. The documents describe more than the code does (must; documents only) — Read

`execution-scheduler.feature` and ADR-0174 describe priority requests, digest topics, paged sweep, tool completion and lane order as facts. The status is "Accepted for 6.1.0", and `spec.json` says `"deferred": []`. A reader cannot derive the real bound from them, which is one of the wanted outcomes.

**Refinement.** Add an "Implemented" column to the ADR lane table or tag the scenarios `@pending`. Correct the changelog lines on lag (A3). Update the PR description after the last slice, as the plan already says.

## 4. CPU: measure before any limit

The owner ruled that two tasks need no CPU limit. That ruling holds for the *number* of tasks, not for cores: one embed turn may use half of the cores (plan, line 31), and during a backlog lane 1 runs turn after turn without a pause. So the bound that follows from the code is "half the cores for ONNX, plus one lane, plus digests", and it lasts as long as the backlog.

I do not propose a limit now. Measure CPU time per lane during a 10,000-row backlog with a second CPU-heavy process on the machine. If interactive query latency (p95) rises above the target, the smallest change is a lower intra-op thread count for the background generator only. That needs an owner decision.

## 5. Order of work

1. **Small, independent PRs:** A3, A6, A8, A4, B4 and the interim digest limit from B1.
2. **Handoff:** A14 then A1 step 1, together with A2. One place closes the lane, and it never waits for a migration.
3. **Visibility:** A5, A7, A10, A11. They share one turn result and one status record.
4. **Slice 3 (B1).** Do it after A5, because the status shows whether the batch size is right.
5. **Then:** A9, A12, A13, B2, A1 step 2, B3.

Steps 1 and 2 plus B1 are the minimum before a claim that the refactor solves the problem.

## 6. What to keep unchanged

- One pump per request type, and coalescing with the key released on read. A write that arrives during a turn queues a new turn, so no wake-up is lost.
- Triggers that only queue requests, with intervals from `TimeProvider`.
- The self-requeue that is based on rows selected, not on rows embedded.
- `LaneAdmission` reopening on every exit path.
- `BackgroundWorkGateTests`. Only its approved list must shrink.
- No SQLite-backed queue. The bank rows are already the durable record.

## 7. Not checked

- No build, test run, profile or load run. All effects without "Measured" are from reading the code.
- The A6 numbers come from system SQLite and a model table, one run each.
- The dimension-mismatch failure in A2 and `sqlite3_interrupt` in A9 are not reproduced.
- Lock behaviour between vacuum and digests is inferred from the SQLite single-writer rule and the 5 s timeout.
