# Review 2: PR #1046 (head 008bc43e) against the problem definition

**Verdict: modify.** Keep the executor core. Do not merge it as "all background work, at most 2 tasks":
the largest load peak (watch digests and scans) is not on it, and it adds three regressions.

Method: read-only review of `tree-base` and `tree-pr`. Nothing was built, run or measured.
Paths are relative to `tree-pr/src/` unless they start with `docs/`, `tests/` or `tree-base/`.
`Infra` = `AiRaccoon.Infrastructure`, `Core` = `AiRaccoon.Core`, `Host` = `AiRaccoon`.

Each finding has one tag:

- **REGRESSION**: worse than base because of this PR.
- **PRE-EXISTING**: in base, and not fixed by the PR.
- **NOT BUILT**: promised by ADR-0174 or `spec.json`, absent at head.
- **NEW BEHAVIOUR**: introduced by the PR, not clearly worse than base.

"Unverified" marks a claim that the code alone does not prove.

## 1. What the PR gets right

- **Maintenance jobs can no longer run twice at once.** Base had two loops calling the same runner
  (`tree-base/src/AiRaccoon.Infrastructure/Maintenance/BankMaintenanceHostedService.cs:112-114, 143, 197`).
  Now one lane runs one job per turn (`Infra/Maintenance/MaintenanceTurns.cs:82-119`).
- **VACUUM and embedding no longer collide.** `Infra/Execution/LaneAdmission.cs:61-94` closes the lane before
  it waits, and reopens in `finally`. I found no lost-wake-up or deadlock in this class.
- **Signals are not lost during a turn.** `Core/EventPump/EventPump.cs:82-93` frees the coalescing key on
  drain, so a write during a turn queues a new request.
- **Embedding no longer waits for sweep or maintenance**, and each backlog turn is row-limited
  (`Infra/Embedding/EmbedDrainTurn.cs:95-115`, default 128 rows).
- **A log flush no longer meets a VACUUM.** A failed log write drops the drained batch
  (`Infra/Logging/LogFlusher.cs:136, 172-178`). On the same lane as VACUUM, the flush waits instead.
  Any change to the flush placement must keep this property.

## 2. Outcomes

| # | Outcome | Result | Evidence |
|---|---|---|---|
| 1 | Interactive requests stay fast, no busy failures | **Partly** | Fewer background writers overlap. Foreground writes are not coordinated with VACUUM, and ADR-0174 accepts this ("Foreground writes can still hit the existing 5-second SQLite busy timeout"). Busy timeout is 5 s: `Infra/Sqlite/SqliteConnectionFactory.cs:577`. |
| 2 | CPU and I/O bounded, derivable from code | **Not met** | Digests: 4 per project by default, 16 maximum, no limit across projects (`Infra/Watch/WatchScheduler.cs:10-11, 27-36`). One embed turn uses half the cores (`Infra/Embedding/EmbeddingService.cs:363`). "Two turns" is not "two cores". |
| 3 | No unbounded starvation; changed file searchable in predictable time | **Partly** | Embedding improved. A new edit still waits for the whole current digest batch (`Infra/Watch/WatchPipeline.cs:279-323`). Sweep and extraction turns have no limit and hold lane 2. |
| 4 | Long operations do not stall urgent work without limit | **Not met** | Migration is one unbounded turn (`Infra/Embedding/EntryEmbedder.cs:190-207`) and can block lane 2 as well (finding F3). |
| 5 | Defined results for overflow, failure, shutdown, restart | **Partly** | Retry, drop and coalescing are defined (`Infra/Execution/LaneTopic.cs:42-108`). Durable rows recover embedding. Shutdown can still abandon buffers (F6). |
| 6 | Queue memory bounded | **Partly** | Executor topics are bounded (`Host/Setup/AppRegistrations.cs:248-264`). The watch event channel is unbounded (`Infra/Watch/WatchPipeline.cs:66`), and `_pending` has no cap, only one entry per path. |
| 7 | Backlog, lag, failures, drops observable per kind | **Partly** | Embed lag is a real row count. Other topics report only 0 or 1, after a turn ends (`LaneTopic.cs:69-78`). There is no wait time, no digest backlog and no "running now". |

## 3. Findings

### F1. The main load peak is outside the executor (NOT BUILT, high)

- `WatchHostedService`, `WatchScheduler` and `WatchScanGuard` still start their own work. The gate test lists
  them under "To move onto the executor" (`tests/AiRaccoon.Tests/Unit/Execution/BackgroundWorkGateTests.cs:39-46`).
- The `src` diff in `Infra/Watch` is one comment in `WatchDigestExecutor.cs`. Digest load is unchanged from base.
- With P projects changing, up to 4 x P digests run together, beside lane 1, lane 2 and foreground requests.
- `RunBatchAsync` waits on one project's gate inside one loop (`WatchScheduler.cs:29-34`). A slow project can
  therefore delay the start of digests for other projects.
- ADR-0174 is marked "Accepted for 6.1.0" and says at most 2 background tasks run. At head that is false.

### F2. VACUUM is not coordinated with digests (PRE-EXISTING, high)

- `LaneAdmission` is passed to lane 1 only (`Infra/Execution/Executor.cs:19-20`).
- A digest that stays busy for 3 attempts is logged and dropped (`WatchPipeline.cs:77, 389-397`). It waits for the
  next changed-files scan, up to 5 minutes later (`Infra/Watch/WatchHostedService.cs:73`). The delay is defined,
  but it hits exactly the mass-edit case.
- The PR halves the frequency (VACUUM every 4 h, not 2 h) but not the collision.
- Unverified: how long VACUUM holds the write lock on a 1-3 GB bank. Measure it (B2).
- Unverified: whether a digest can also conflict with a `RewritesEntries` repair, as the migration does. The ADR
  amendment closes lane 1 for these jobs but does not discuss digests.

### F3. A migration can stop all of lane 2 (REGRESSION, high)

- `DrainMigrationAsync` rechunks, then loops until no row is pending, in one lane 1 turn (`EntryEmbedder.cs:183-207`).
- If a VACUUM or `RewritesEntries` job becomes due, lane 2 waits in `CloseAsync` for that whole turn
  (`LaneAdmission.cs:61-78`; `MaintenanceTurns.cs:88-91`).
- During that wait there is no log flush, metrics flush, due-check, checkpoint, sweep or extraction. The log buffer
  holds 16,384 entries and refuses more.
- In base a migration also blocked the 15 s maintenance poll, but the flushers, sweep and extraction were separate
  services and kept running
  (`tree-base/src/AiRaccoon/Setup/AppRegistrations.cs:260, 276, 387-388`).
- ADR-0174 says lane 2 waits for the active turn. It does not say that this turn can be a whole migration.

### F4. An idle server now writes to the bank about every 30 s (REGRESSION, high, small fix)

Found by reading the code path end to end; not observed at run time. B4 settles it.

- The 15 s check always queues a migration request (`MaintenanceTurns.cs:55`). Both topics pass a recorder
  (`:35-37`, `:138-140`), so each records a `scheduler.*.lag` row every 15 s, even when idle.
- `MetricsFlusher` treats everything except `dotnet.*` and `process.io.*` as work
  (`Infra/Metrics/MetricsFlusher.cs:170`; `Infra/Metrics/RuntimeMetricsSampler.cs:41-43`). Each 30 s flush then
  writes about 4 lag rows plus 5 self-metric rows. By calculation, this is about 26,000 rows a day.
- This breaks `docs/features/execution-scheduler/spec.json:36`: "An idle server does no database write that it does
  not do today". The flush topics omit their lag row for this same reason (ADR-0174, amendment "flushes").
- Each commit moves `data_version`. Other pooled connections then run the full schema pass on their next open
  (`SqliteConnectionFactory.cs:467-475`), which was a known idle CPU cost (`:38-39`).
- The existing test covers the log flush turn only (`tests/AiRaccoon.Tests/Integration/Logging/LogFlusherTests.cs:166`).

### F5. Flushes run last on a lane with unlimited turns (REGRESSION and NOT BUILT, medium)

- Code order: check, job, sweep, extraction, log flush, metrics flush (`AppRegistrations.cs:272-279`). ADR-0174 and
  `spec.json:53` put both flushes first.
- One round can hold a VACUUM, a sweep of all projects and an extraction of all projects before a flush.
- The sweep reads metadata one entry at a time (`Infra/Degradation/SweepService.cs:31-42`). The 128-row limit in the
  ADR is not built, and the changelog says so.
- Reordering alone is not enough, because a running turn cannot be preempted.

### F6. Shutdown can abandon buffers (PRE-EXISTING, medium)

- All services share 10 s (`Host/Hosting/Node/ShutdownEndpoint.cs:16`). Native calls are not interrupted, so a
  running VACUUM can use the whole budget. The final flush then gets little or no time, and the remaining entries are
  counted as dropped (`LogFlusher.cs:66-101`). Loss is defined for logs, but still loss.
- `BankMaintenanceHostedService` is registered after the executor (`AppRegistrations.cs:98-100`), so it stops first.
  Its "final" checkpoint runs while the lanes and the watcher are active. Base had the same order.
- Unverified: whether the host passes an already cancelled token to `StoppedAsync` after the timeout.

### F7. Retry has no delay (REGRESSION, medium)

- A failed job is requeued at once, up to 3 attempts, then queued again by the next 15 s check. The changelog states
  that a job that cannot succeed runs 3 times in each 15 s. The base poll ran it once.
- A failing VACUUM or repair closes lane 1 on every attempt. A migration with no provider fails the same way
  (`EntryEmbedder.cs:157-170`).

### F8. A lane that stops never restarts (NEW BEHAVIOUR, low likelihood, high impact)

- `Executor.cs:27-42` logs event 546 and ends that part for the life of the process. If lane 2 stops, the log flusher
  stops with it, so the event reaches the bank only at a clean shutdown.
- I found no concrete exception path that escapes `LaneTopic`, so this is a hardening item.

### F9. Other promised parts are absent (NOT BUILT)

- **Priority embedding.** `add_memory` embeds its first chunk on the request path (ADR-0174, Consequences). Later chunks
  are pending rows, selected `ORDER BY id`, so after a mass edit they wait for the backlog. Keyword search is not affected.
- **Tool calls through the executor** (`spec.json:33`). `memory_cleanup` still calls the sweeper on the request path
  (`Host/Tools/MaintenanceTools.cs:126`), so it can overlap a scheduled sweep.

### Facts in the problem definition that this PR does not change

- The 449 MB idle poll and the per-digest full scan are already fixed in `tree-base` (`INDEXED BY` in
  `HasPendingEmbed`; `docs/changelog/6.0.8`, ADR-0171). Do not credit this PR for them.
- The digest code path is unchanged, so the cost of about 7 bank opens per changed file should remain (inferred; I did not count them).
- The report of about 1000 % CPU is still unexplained. F1 plus ONNX threads is a hypothesis only.

## 4. Over-engineering check

- **Justified:** `Lane`, `LaneAdmission`, `CadenceTrigger`, coalescing topics. They are small and have clear jobs.
- **Heavier than needed:** the generic three-strike logic in `LaneTopic`. Embed and sweep turns catch their own errors
  (`EmbedDrainTurn.cs:59-62`; `Infra/Degradation/SweepTask.cs:38-47`), so it mainly serves maintenance and migration. The
  15 s check already is a retry. Removing the immediate retry would simplify the class and fix F7.
- **Do not build:** the result-returning tool path through the lane, unless overlap with a scheduled sweep is shown to
  cause harm. It adds completion, cancellation and continuation state for a rare manual call.

## 5. Proposed solution

Keep two work lanes and add three small things: a sink lane, one digest limit, and one shared admission gate.

```
Work lane 1   embed drain, migration slice            enters admission
Work lane 2   check, maintenance job, sweep, extract  closes admission for VACUUM and RewritesEntries jobs
Sink lane     log flush, metrics flush                enters admission
Digests       existing WatchScheduler, global limit   enters admission
```

**I advise against the ADR plan to run digests one at a time on lane 2.** A changed file would then wait behind VACUUM,
sweep and extraction. That conflicts with outcome 3. A global limit gives the same derivable bound with a smaller
change, and keeps the existing round-robin, claim, retry and set-aside logic.

**Three points need an owner ruling**, because they change recorded decisions:

- ADR-0174 accepts slower indexing after a mass edit, with digests one at a time ("The owner accepts delays").
- `spec.json:18` puts CPU caps (digest limit, ONNX threads) out of scope. Without them, outcome 2 cannot be met.
- A sink lane makes three lanes. The flushes stay on the executor, as ruled, but "at most 2 turns" becomes 3.

The resulting bound: at most 1 lane 1 turn + 1 lane 2 turn + 1 sink turn + D digests, with ONNX using T threads.

### Must (before merge)

1. **Stop the idle write (F4).** Record a lag value only when it differs from the last recorded one. Add a test: 10
   minutes of fake time on an idle server gives zero commits, apart from the 5-minute runtime sample.
2. **Split the migration into bounded turns (F3).** One turn embeds at most N rows, renews the lease and requeues. The
   rechunk phase needs its own limit or a resume point. Do this before items 3 and 4: while a closer waits for the active
   turn, the gate also blocks every other entrant, so an unsliced migration would then block flushes and digests too.
3. **Move both flushes to a sink lane that enters the shared admission (F3, F5).** They then run beside sweep and
   extraction, but still wait during VACUUM and repairs (as they do now), so no drained batch is lost to a busy bank.
4. **Limit digests globally and make them enter the admission (F1, F2).** Start with D = 4 in total. Take the slot first,
   then enter admission. Replace the per-project wait in the launch loop, so one project cannot hold up others.
5. **Correct the claims.** Mark ADR-0174 as partly implemented, or amend it with this shape. Update the PR description.

### Should

6. Remove the immediate retry for maintenance and migration, or add a growing delay (F7).
7. Run VACUUM when the bank has enough free pages, with the interval as a minimum spacing. Skip it while a digest or
   embed backlog exists, up to a maximum deferral.
8. Limit sweep and extraction to one project or one page per turn (F5).
9. Record per topic: oldest-request age, wait time, run time, failures, drops, and "running now". Add the digest backlog.
10. Give background embedding an explicit thread budget, after the benchmark shows the effect on throughput.
11. Let digests start continuously instead of waiting for the full batch.

### Could

12. Priority embedding for direct writes (F9).
13. Restart a stopped lane with a delay, and report it in health (F8).
14. Run the final checkpoint after the lanes stop, and refuse to start a VACUUM once shutdown begins (F6).
15. Cap the watch event channel, and use the existing overflow rescan when it is full.

### Alternatives rejected

- **Accept as is:** adds F3, F4, F5 and F7, and leaves the main peak unbounded.
- **Replace with independent loops and one shared semaphore:** simpler, but loses the serialized jobs, coalescing and
  the VACUUM handoff, which already work.
- **Everything on two serial lanes (the full ADR):** easiest bound to state, but the worst file-to-search delay.

## 6. Migration risk

| Change | Risk | Control |
|---|---|---|
| Migration slices | High. Closing the migration early leaves rows pending; the rechunk resume is delicate. Embed turns would also run between slices: unverified that this is safe while a migration is open | Finish only when no row is pending, under the lease. Test a restart between slices |
| Digests enter admission | Medium. VACUUM waits for D active digests and one embed turn. Digests then wait for VACUUM and for each repair job, which can be long | Measure repair time; if it is long, let digests enter during repairs, after checking they cannot conflict. No digest may close the gate. The guard against a nested close (`LaneAdmission.cs:106-112`) works only for callers that call `MarkTurn`, so digests must call it too |
| Lower digest concurrency | Medium. Many-project catch-up gets slower | Benchmark D = 2, 4, 8 before fixing the default |
| Sink lane | Low. One more concurrent writer beside lane 2 | Same admission; compare busy errors |
| Lag recorded on change | Low. Fewer points in reports | Document that a missing point means "unchanged" |

Rollback is easy at the storage level: I saw no schema change in the PR's `Infra/Sqlite` diff, only `MemorySql.cs`. The
default VACUUM interval and log buffer size do change for users who upgrade.

## 7. Benchmark measurements

Run base and PR on the same bank copy (1-3 GB), once with and once without a passphrase, with about 60 % background CPU.
Thresholds are my proposals, not existing targets. Read server metrics from outside the bank where possible: lane 2
blocking delays the server's own metrics.

| ID | Scenario | Measure | Confirms the concern if | Refutes it if |
|---|---|---|---|---|
| B1 (F1) | Edit 500 files in each of 1, 4 and 8 projects | Process CPU, peak concurrent digests, edit-to-searchable p50/p95/max | Concurrent digests or CPU grow with the project count | Both stay flat from 4 to 8 projects |
| B2 (F2) | B1 during a forced VACUUM | VACUUM time, event 304 count, busy errors, edit-to-searchable max | Any file waits for the 5-minute scan | No dropped digest |
| B3 (F3) | Open migration with 20,000+ pending rows; make VACUUM due | Longest gap between flushes, log refusals, lane 2 wait | Flush gap is longer than 60 s | Gap stays near 30 s |
| B4 (F4) | Idle server, 10 minutes, after warm-up | Commits, metric rows by name, WAL bytes, CPU-seconds | PR commits more than base | Equal to base |
| B5 (F5) | Many projects and entries; sweep and extraction due together | Flush delay, check delay, turn times (event 544) | Flush delay is longer than 60 s | Delay stays near 30 s |
| B6 (F6) | SIGTERM during VACUUM, and during a digest burst | Time to exit, entries abandoned (991, 992), WAL size, recovery at restart | Entries are abandoned in the PR | No loss, exit within 10 s |
| B7 (F7) | One job that always fails, 5 minutes | Attempts, lane 1 closed time, CPU | About 3 times the base attempts | Equal to base |
| B8 | Search and add/update/delete at a steady rate during B1-B3 | p50/p95/p99, busy errors | Any busy error, or p99 over 2x idle | No error and p99 within 2x idle |
| B9 | Embed backlog only, threads = 1, 2, 4, default | Rows per second, CPU, search p99 | Default threads raise search p99 with little extra throughput | Throughput scales and p99 is stable |
| B10 (F9) | `add_memory` with several chunks during a 10,000-row embed backlog | Time until the last vector exists | Delay grows with backlog size | Delay is constant |

Check first that the data is trustworthy:

- Compare like with like. `tree-base` is 6.0.9 and the PR is 6.1.0. If the published baseline is another version, its
  other changes mix with the effect of this PR. Run 6.0.9 as well in that case.
- Compare `scheduler.*.lag` with an external count of pending rows. For most topics it shows only 0 or 1.
- Count dropped logs and metrics in every run. A run that lost records cannot support a comparison.
- Take a CPU profile in B1 and B4. The cause of the reported 1000 % CPU is still not proven.

## 8. Limits of this review

- No build, test or profile was run. Row and time estimates come from reading the code.
- I did not trace `SaveBatchAsync` under cancellation, the repair endpoints, or non-ONNX engines.
- VACUUM lock duration and host token behaviour at the shutdown timeout are unverified.
