# Independent proposal: background work in the racmem server

Blind design study. Inputs: `problem-definition.md` and the exported tree `tree-base` (VERSION 6.0.9).
Paths are relative to `tree-base/src/`; `Infra` = `AiRaccoon.Infrastructure`.

## 0. Blindness disclosure and evidence labels

My injected session context contained solution hints. I did not open any of them:

- An auto-memory index line names a "Scheduler feature branch" / `feature/execution-scheduler`.
- The coordinator background links a refactor PR (#1046) and says it contains a solution.

So I knew that a "scheduler" exists as an idea, but no detail of it. Section 8 argues against a central
scheduler on its merits; treat that comparison as possibly biased in either direction. The source tree also
holds ADR numbers in comments; I used them only as descriptions of current behaviour.

Labels:

- **[code]** read in the tree at the cited line.
- **[probe]** I measured it on a synthetic 598 MB unencrypted database with Python's SQLite 3.55 on this Mac.
  This is not the product's sqlite3mc build. It shows the mechanism, not product timings.
- **[derived]** arithmetic or inference from code.
- **[unverified]** not checked.
- **Target** is a proposed acceptance number, not a measurement.

I did not build, run or profile the server.

## 1. Recommendation in short

**Fixed lanes, not a scheduler.** Replace the independent loops with three lanes, each with a constant
worker count, and keep the two small flushers:

| Lane | Workers | Owns |
|---|---|---|
| Ingest | 2, process-wide | file digests and catch-up scan slices |
| Embed | 1 | every *background* ONNX run: model migration, memory rows, code rows |
| Upkeep | 1 | maintenance jobs, retention, sweep, extraction, checkpoint, space reclaim |
| Flush (exists) | 2 short loops | log flush, metrics flush |

Three rules make this enough:

1. **Work is a durable fact, a queue is only a hint.** Disk + `watch_files`, `embed_state`, and the job
   ledger already say what is owed. In-memory state is bounded and may be dropped, because a scan rebuilds it.
2. **Every write slice is short.** The lane may be busy for long; the write lock may not.
3. **VACUUM is not periodic work.** It runs only when it is worth it and nobody is using the server, and it
   is interrupted when a client arrives.

Fixed lanes give "no starvation" by construction: no lane can take another lane's worker. The CPU bound is a
sum of constants. No priorities, aging, permits or persisted queue are needed.

Before that restructure, ship a set of small fixes (section 7, step 1). I expect them to remove most of the waste.

## 2. How it runs today

| Work | Trigger | Concurrency | Evidence |
|---|---|---|---|
| Watch reconcile | 10 s poll or signal | 1 | `Infra/Watch/WatchHostedService.cs:64`, `:214-244` |
| Digest | 1 s tick, whole batch awaited | 4 per project (max 16), no global limit | `Infra/Watch/WatchPipeline.cs:199-216`, `:322-323`; `WatchScheduler.cs:10-11`, `:90-107` |
| Catch-up scan | start, overflow, recovery, 5 min heal | one `Task.Run` **per watch**, no global limit | `WatchScanGuard.cs:42`; `WatchHostedService.cs:73`, `:460-464` |
| Embed drain | coalescing signal, capacity 8 | 1 consumer, 128 rows per pass | `Infra/Embedding/EmbedDrainService.cs:48-51`, `:81`; `AiRaccoon.Core/Memory/BankMaintenanceConfigKeys.cs:38` |
| Maintenance heavy pass | start, then 60 min | 1 | `Infra/Maintenance/BankMaintenanceHostedService.cs:89`, `:117-119` |
| Maintenance on-demand poll | 15 s | 1, **parallel to the heavy pass** | `:44`, `:112-114` |
| Sweep / extraction | 24 h / 30 min | 1 each | `SweepHostedService.cs:40-44`; `ExtractionHostedService.cs:29-32` |
| Log / metrics flush | 30 s (log default) | 1 each | `LogFlusher.cs:46-52`; `MetricsFlusher.cs:67-74` |

Things that already work well, and that I keep:

- `embed_state = 'pending'` is a durable outbox (`WatchDigestExecutor.cs:275-277`).
- Inference runs outside the write transaction (`EntryEmbedder.cs:546-571`), one row per session run, with a
  cancellation check per row (`OnnxEmbeddingGenerator.cs:781-791`, `:813`).
- Chunking runs outside the replace transaction (`SqliteMemoryStore.Replace.cs:272-281`).
- `EventPump` is bounded and counts drops (`AiRaccoon.Core/EventPump/EventPump.cs:37-59`). The flushers have
  pass deadlines and count abandoned rows.
- Scan and migration leases protect against other processes. Lanes are in-process only, so these stay.

### Thread demand today [derived]

`4 x P (digests) + S (scans, one per watch) + T (ONNX) + 2 (maintenance) + 2 (flush) + 1 (sweep) + 1 (extraction)`

`T` defaults to half the cores (`EmbeddingService.cs:363`). CPU-only sessions keep ONNX spin-waiting
(comment at `OnnxEmbeddingGenerator.cs:60-65`). With 8 active projects on 10 cores the formula gives
32 + S + 5 + 6 runnable threads. That *permits* 1000 % CPU. It does not prove that this caused the report.

## 3. Problem statement checked against the code

| Claim | Result |
|---|---|
| Nothing coordinates; watch limit is per project | **Confirmed.** Also: `RunBatchAsync` waits on project gates in list order (`WatchScheduler.cs:29-33`), so one full project blocks admission for the others; and the tick awaits the whole batch, so one slow digest delays every newer event. |
| 15 s poll scans the whole table when statistics exist | **Appears already fixed in this tree.** Both polls force the index with `INDEXED BY` (`MemorySql.cs:322-323`, `:393-394`). The 449 MB figure probably describes an earlier build. Re-measure before using it as a baseline. |
| Digest and memory writes run a full scan of `entries` | **Appears stale for the digest and the recompute.** `idx_entries_source_file` exists (`MemorySchema.cs:753`). Simplified copies of the recompute and of the digest's citing-rows lookup (`MemorySql.cs:969-973`, called at `FileIngestor.cs:338`) both seek it **[probe]**. The digest's queue capture and restore start from the promotion queue and look up `entries` by project and hash (`MemorySql.cs:876-915`), and `hash` is indexed (`MemorySchema.cs:522`). Confirm with `EXPLAIN QUERY PLAN` on a real bank. But `add_memory` still looks up `value = @value` per project (`MemorySql.cs:58-63`), and I found no index on `value`. |
| VACUUM and ANALYZE every 2 h | **Confirmed, and a documentation bug.** An unset setting means 2 h (`MaintenanceJobs.cs:22`, `:54`, `:77-79`), while the CLI help says "default 7" days (`Setup/Cli/CliCommandTree.cs:718`) and the settings list prints 7 (`MaintenanceCommands.cs:64-76`). |
| About 43 ms CPU per bank open with a passphrase | **Cause found.** `EnsureKeyCheck` runs on *every* open, pooled or not (`SqliteConnectionFactory.cs:433-441`), and verifies with PBKDF2-SHA256 at 256,000 iterations (`KeyCheckSidecar.cs:30`, `:97-102`, `:161-170`). It is a diagnostic aid, not access control (`SqliteConnectionFactory.cs:354-359`). The same derivation costs about 19 ms in Python here **[probe]**; the remainder is not explained. |
| One changed file opens the bank about 7 times | **Confirmed by reading.** Gate, fingerprint, claim, release, replace, stamp, last-change (`WatchDigestExecutor.cs:160`, `:176`, `:204`, `:247`, `:266`, `:272`, `:279`). |
| Job runner has no guard | **Confirmed.** Two loops call `RunDueAsync` (`BankMaintenanceHostedService.cs:143`, `:197`). |
| Backlog and delay invisible | **Mostly confirmed.** Two outstanding-row gauges exist (`IReportsOutstandingRows`), but only after a job ran. Digest queue depth, age, retries and losses are not reported. |

### Additional defects found

1. **A failing maintenance job retries every 15 s forever.** The ledger is stamped only on success
   (`MaintenanceJobRunner.cs:90-108`) and `IsDue` stays true (`:154-165`). A VACUUM that fails (disk full,
   busy) or a backfill that throws restarts from zero every 15 s. This is a credible candidate for the CPU
   report **[derived, not proven]**: look for event 526 repeating in that machine's logs.
2. **Migration waits behind unrelated work while clients are refused.** While a migration is open, `ToolGate`
   refuses project tools (`AiRaccoon/Tools/ToolGate.cs:25-32`, `:44`). `ModelMigrationJob` is eighth in a
   serial list, after chunk backfill, boundary repair and both VACUUM jobs (`AppRegistrations.cs:187-204`).
3. **Two embedders can run at once.** `DrainMigrationAsync` runs on the maintenance loop; `EmbedDrainService`
   selects the same pending memory rows, with no open-migration check (`EntryEmbedder.cs:190-200`, `:314-325`).
4. **Digest work is lost on a busy bank.** After the retries the event is only logged; the file waits for a later
   scan (`WatchPipeline.cs:389-397`), up to 5 minutes.
5. **A rename can lose its old path.** `_pending` is last-write-wins by path (`WatchPipeline.cs:285`). Rename
   followed by a change replaces the event that carried `OldPath`; stale rows stay until the heal scan.
6. **The event channel is unbounded** (`WatchPipeline.cs:66`), and scans write every due file into it
   (`WatchCatchUp.cs:216`).
7. **Commits multiply open cost.** Another connection's commit changes `data_version`, so each pooled handle
   repeats the full `EnsureAsync` on its next open (`SqliteConnectionFactory.cs:467-475`). Outside the shared
   project, a digest commits **once per inserted chunk** (`FileIngestor.cs:284-290`, `:368`).
8. **Some write statements are not bounded.** Metrics retention is one `DELETE` (`MaintenanceJobs.cs:162-164`);
   log retention rolls up and deletes in one transaction (`LogRetentionService.cs:114-131`); chunk backfill ends
   with a bank-wide `UPDATE` (`ChunkBackfill.cs:119-120`) and first loads all entry text into memory (`:43-53`).
9. **The shutdown checkpoint runs too early.** Maintenance is registered last (`AppRegistrations.cs:97`), hosted
   services stop in reverse (`:83-84`), and `StopAsync` checkpoints before it cancels its own loop
   (`BankMaintenanceHostedService.cs:148-168`). Later flushes write to the WAL again.
10. **The changed-files scan can miss a restored file.** It tests `mtime >= stamp or size differs`
    (`WatchCatchUp.cs:118-119`). A same-size file restored with an older mtime is not due. That matters more
    once overflow relies on this scan.
11. **Pending rows are sorted in full for every batch.** `ORDER BY id LIMIT` over the pending set
    (`MemorySql.cs:362-364`) sorts the whole backlog each time: about 22 ms at 50,000 pending rows, against about
    0 ms without the sort **[probe]**. A migration selects 32 rows at a time, so total cost grows with the square of
    the backlog. Dropping `ORDER BY id` fixes it.
12. **Two migrations of state start by themselves from the 15 s poll**, each in one large transaction: engine
    fingerprint drift for memory (`EntryEmbedder.cs:82-88`, `:399-424`) and for code (`CodeEmbedder.cs:106-127`).
    Tools are not refused during the code one, so client writes can meet a busy bank.

## 4. Architecture

### 4.1 Components

| Component | Responsibility | Change |
|---|---|---|
| `DirtyFiles` | Bounded set of `(project, path)` that need a look, with `firstDirtyAt`; round-robin by watch; one `needsScan` flag per watch | New; replaces `_events`, `_pending` and `WatchScheduler` |
| `ScanCursor` | A paused directory walk: yields up to N due files per slice, keeps the existing lease | Refactor of `WatchCatchUp` |
| `IngestLane` | 2 workers. Takes one digest or one scan slice at a time | New loop; digest executor kept |
| `EmbedLane` | 1 worker. Next batch: open migration first, else alternate memory and code | Extends `EmbedDrainService` |
| `UpkeepLane` | 1 worker. Runs the most overdue job, then looks again | Replaces 2 maintenance loops, sweep loop, extraction loop |
| `SpaceReclaim` | Decides if VACUUM is worth it and allowed; interrupts it | New small job in Upkeep |
| `ClientActivity` | Last tool-call time, tool calls in flight, "call started" event. It counts tool calls, not HTTP requests, because a long-lived `/mcp` stream would look busy forever | New singleton; the current activity signal exists only with the idle watchdog |
| Watch reconcile loop, watchdogs | Unchanged owners and timers. Reconcile only starts or stops watchers and sets `needsScan` | Kept; short and rare |
| `LaneStatus` | Counters and gauges per kind | New; read by the metrics sampler and the CLI stats endpoint |

`IMaintenanceJob`, `ISweepService` and `ISharedExtractionRunner` keep their logic. Only who calls them changes.

### 4.2 Data flow

```
FileSystemWatcher --mark--> DirtyFiles --+
      | overflow: needsScan              +--> IngestLane (2) --> entries / code_entries (pending)
      +--> ScanCursor --only when room---+                            |
                                                              signal  |  (hint)
clients --write--> bank (pending rows) ------------------------------>+--> EmbedLane (1) --> vectors
model set --> model_migration row ----------------------------------->+
clock + ledger + repair_requests --> UpkeepLane (1) --> short slices --> bank
log / metric buffers (bounded) --> flushers --> bank
```

### 4.3 Ingest lane

**The dirty mark carries no event kind.** A digest already decides from the disk whether a file exists. It uses
`kind` only to delete a rename's old path (`WatchDigestExecutor.cs:72-75`). So:

- Created, Changed and Deleted mark one path. Renamed marks two: old and new. This removes defect 5.
- **Exception: a rename that changes only letter case.** On a case-insensitive disk `File.Exists(old)` is still true.
  macOS compares paths by exact case and Windows does not (`IngestPath.cs:12-19`, `WatchKey.cs:6-10`). So this rename
  makes one mark for the new path that also carries the old spelling, and merging keeps it. The digest first deletes the
  old spelling's rows if the parent directory no longer lists that exact name.
- An ignore file that moves away still works. Its old path is digested as a missing ignore file, which
  invalidates the rules and queues a full scan (`:67-70`, `:93-105`).
- The cost: between the two digests, both copies or neither copy may be searchable for a short time.

**Rules**

- A path is eligible 1 s after it was *first* marked (today's tick). Continued edits do not push it back.
- One digest per path at a time. A mark that arrives during a digest is kept and runs afterwards.
- Watches take turns. Files within a watch are oldest first.
- Capacity target: 10,000 paths in total. At about 300 bytes each that is about 3 MB **[derived]**.
- **Overflow:** evict a mark from the watch that holds the *most* marks, set `needsScan` on that watch, and count
  it. Then accept the new mark. The flooding watch pays, so one edit in a quiet watch is never dropped. The disk still
  holds the truth.
- **Scans never overflow the set.** A scan slice runs only while the set is under half full, and it inserts at
  most the free part of that half. Without this rule, overflow starts a scan that causes the next overflow.
- At most one scan slice runs at a time, so one worker always remains for digests.
- A waiting cursor holds no worker. The lane loop renews its lease at the existing 20 s heartbeat.
- If `needsScan` is set during a scan, one more scan follows. Overflow, recovery and heal all use this flag.

**Failure**

- Busy bank: mark the path again with backoff (1, 2, 4 ... 60 s). It is not counted as a file failure.
- Other failures: keep the set-aside and five-failure stop rules and their status output.

**Per-file cost**

- Verify the key check once per process for each key and sidecar state, not on every open. Use the platform
  crypto as today; keep only "already verified" in memory, invalidated when the sidecar file changes.
- Insert a file's chunks in one transaction of at most 200 rows, after chunking. Today chunking and inserting are
  in one method (`FileIngestor.cs:292-422`), so split them; do not wrap the method as it is.
- Reuse one connection per digest only if opens are still visible in a profile after these two changes.

### 4.4 Embed lane

- It is the only background caller of the ONNX engine. Slice = one 32-row batch.
- Order: an open migration first, because clients are refused until it ends; then memory and code in turn.
- During an open memory migration the normal memory drain does not run. This removes defect 3.
- **A migration that cannot progress must not block code rows.** With no provider the drain throws and the migration
  stays open (`EntryEmbedder.cs:157-169`); if another process holds the lease it returns false (`:129-133`). In both
  cases the migration backs off (15 s doubling to 5 min) and the lane serves code rows meanwhile.
- **Engine outage:** an outage is not charged to rows (`:491-497`), so the lane itself backs off that corpus with the
  same rule and reports it.
- **Exclusion with repairs:** the migration re-chunks the bank (`:176-184`), and two repairs load a snapshot of all
  rows before they write (`ChunkBackfill.cs:43-58`, `ChunkBoundaryRepair.cs:48-66`). Today they share one serial list.
  After the split: no chunk-rewriting repair slice starts while a migration is open, and the re-chunk phase waits for
  the current repair slice to end. One async lock, held per slice, is enough. It is the only lock between lanes, and it
  requires the repairs to be paged first.
- Signals stay as they are. The existing 15 s check remains as the safety net for a lost signal and for rows
  written by another process.
- The migration's re-chunk phase and progress stay as today, under the existing lease.
- Client embeddings (queries, and the inline embed in `add_memory`, `SqliteMemoryStore.cs:121`) stay outside the
  lane, so a client never queues behind a backlog. On GPU/MLX sessions a run waits for the lock or executor
  (`OnnxEmbeddingGenerator.cs:372-385`), and background work releases it after each row.

### 4.5 Upkeep lane

One loop: choose a due job, run it, record the result, look again. Repairs that have never run keep today's list order,
because some depend on earlier ones; after them, the most overdue periodic job runs first. One loop means one entry
to the runner, so the missing guard needs no lock.

- Kinds: repair jobs, retention, checkpoint, sweep, extraction, planner statistics, space reclaim.
- `PendingEmbedJob`, `CodeReindexJob` and `ModelMigrationJob` move to the embed lane as due checks.
- **Backoff on failure:** 15 s doubling to 1 h, in memory, with the last error kept. A success resets it. A
  restart retries at once.
- **Slices:** retention deletes at most 1,000 rows per transaction; repair jobs commit per file or note group, as
  the boundary repair already does. The backfill and the boundary repair read rows in pages; the backfill recomputes positions per source file.
- A long repair delays sweep and extraction. That is acceptable: their periods are 24 h and 30 min. It does not
  delay digests or embedding.
- **Checkpoint:** `PASSIVE` hourly; `TRUNCATE` only when no client request is in flight or the WAL is above a
  size limit. Keep the 250 ms busy limit.
- **Statistics:** `PRAGMA analysis_limit=400; ANALYZE`, daily. It is separate from VACUUM.

### 4.6 VACUUM: the one job that cannot be sliced

"Do not block writers" and "never starve any work" conflict here. In the probe, a 598 MB VACUUM took 2.4 s;
readers continued, but 320 of 390 write attempts failed as busy **[probe]**. On a 1 to 3 GB encrypted bank it can
exceed the 5 s busy timeout **[derived]**. My ruling: **client writes win, and reclaim is best effort.**

Run only when all are true:

- free pages are at least 25 % of the bank **and** at least 256 MB (or a one-time reclaim is owed);
- no client request for 10 minutes, no dirty files and no pending rows;
- free disk space is at least twice the bank size;
- the `vacuum-interval` setting has passed since the last success; its default becomes the documented 7 days.

When a client request starts, call `sqlite3_interrupt` on that connection. In the probe an interrupted VACUUM
stopped in 6 ms and `quick_check` was `ok` **[probe]**. This is a direct SQLite call; it differs from cancelling
the command object, which the constraints say does nothing. It is **[unverified]** with sqlite3mc and
`SQLitePCLRaw`, so it is step 0. If it does not work there, automatic VACUUM is removed and only the manual command remains.

If the server is never idle, VACUUM never runs. SQLite reuses free pages, so the bank stops growing but does not
shrink. The state `reclaim deferred, N MB free` is visible, and the operator can run it by hand. I found no manual
VACUUM command today, only the interval setting, so that command is **new work**.

A server started with a short `--idle-timeout` can exit before 10 idle minutes pass, so the gate would never open. The
idle condition is therefore the smaller of 10 minutes and half the configured idle timeout.

### 4.7 Client requests and other boundaries

- `trigger_maintenance`, `ingest_directory` and direct writes keep running in the request and return the same
  results. They are client work, so they are outside the background bound.
- Cloud sync is out of scope. Its `VACUUM INTO` (`SyncService.cs:193`) reads the bank for its whole duration, which
  can keep the WAL from shrinking. The lanes tolerate that.
- CLI processes and a second server on the same bank are not covered by lanes. Leases, claims and the busy timeout
  still protect them.

## 5. Bounds

### CPU

`background threads <= T + 2 (ingest) + 1 (upkeep) + 2 (flush, brief) + 1 (watch reconcile and watchdogs, brief)`

This does not depend on the number of projects or watches. On 10 cores with today's `T = 5` it is 8 sustained and
11 at the worst moment. That is bounded, but not low. **Owner decision:** I recommend a default of
`T = max(1, cores / 4)`, giving 5 sustained on 10 cores. `T` belongs to the session that queries also use, so
measure query latency first. A second session for background work would double model memory; I rejected it.

I/O is bounded by the number of workers, not by bytes per second. With whole-table polls and periodic VACUUM gone,
I do not expect a byte limit to be needed **[unverified; the benchmark decides]**.

### Write lock

- Targets: background write transaction p99 at most 100 ms, maximum 500 ms.
- At most 6 background writers exist (2 + 1 + 1 + 2). One slow round is 6 x 0.5 = 3 s, below the 5 s timeout
  **[derived]**. SQLite does not grant the lock in order, so this is a strong indication, not a guarantee.
- If client write waits fail their target, add one process-wide mutex around background write transactions. I do not
  add it now because those methods are shared with client requests.
- **Known exemptions, both able to start from the poll (defect 12):** the memory migration marks every embedded row
  in one transaction. It must be atomic, and tools are refused after that commit. The code fingerprint change does the
  same for code rows while tools still run. Slice that one: commit the new engine value and vector table first, then
  mark rows in pages. The engine guard in `MarkCodeEmbedded` (`MemorySql.cs:422-425`) blocks vectors from the old
  engine; **[unverified]** that code search tolerates the partly marked state.

### Time until a changed file is searchable

`lag <= 1 s + files x s / w + longest digest`, where `s` is seconds per digest and `w` is 2, or 1 while a scan slice
runs. Vectors follow after `rows x e`. Measure `s` and `e`. Example with an assumed `s = 50 ms`: 5,000 files take
125 to 250 s for keyword search. One changed file takes about 1 s plus one digest.

Two global workers replace four per project. This is only a gain if the per-file cost falls first, which is why the
cheap fixes come before the lanes. If the lag target fails, raise the ingest constant; the CPU bound rises by the
same number.

## 6. Defined results, shutdown and observability

| Situation | Files | Rows to embed | Jobs | Logs and metrics |
|---|---|---|---|---|
| Queue full | `needsScan`, counted | signal merges; the row stays pending | no queue | dropped, counted (today) |
| Failure | backoff, then set aside; visible | bad row: 3 attempts, then abandoned; engine outage: lane backoff; both visible | backoff, last error visible | bounded retry, counted (today) |
| Normal stop | dropped; startup scan finds them | stays pending | ledger not stamped, so it runs again | final flush, 5 s limit |
| Crash | same | same; at most one batch repeated | same; jobs must be repeatable | buffered rows lost |

For defect 10, `mtime` is already stored (`TouchFileStampAsync`), so the scan should treat any *difference* as due. A set-aside file
stores no mtime on purpose (`WatchDigestExecutor.cs:149-153`); null must keep today's rule, or it is retried on every heal.

**Shutdown order:** stop watchers and scans; stop taking slices; let the current slice end (ONNX stops after the
current row; VACUUM is interrupted); flush logs, then metrics; checkpoint last. Register the final checkpoint
*first*, because services stop in reverse. Everything shares the 10 s limit (`ShutdownEndpoint.cs:16`). A slice that
exceeds it is abandoned, which is safe because each slice is one transaction or repeatable.

**Observability.** For each kind (`digest`, `scan`, `embed.memory`, `embed.code`, `migration`, each upkeep job):

- `backlog` and `oldest_age_s`
- `running` and current slice time
- slice duration and result (existing `IOperationTelemetry`)
- `failures`, `next_retry_at`, `last_error`, `dropped`
- background write wait and hold time, extending the existing replace metrics
  (`SqliteMemoryStore.Replace.cs:419-428`)

Expose this through stored metrics and the CLI maintenance-stats endpoint. MCP tool output does not change. Sample
in the existing 5-minute sampler: a write on every idle tick would itself cause cost (`MetricsFlusher.cs:78-82`).

## 7. Migration steps

Each step is its own PR and can be reverted alone. Write an ADR for the lanes and one for the VACUUM policy first.

0. **Measure and probe.** Record a baseline with the load in section 9. Test `sqlite3_interrupt` with sqlite3mc on
   macOS, Linux and Windows. Search the reporter's logs for repeating event 526.
1. **Small fixes, no new structure:** (a) failure backoff in the job runner; (b) one maintenance loop; (c) the
   worth, idle and disk gate on the existing `VacuumJob`, with ANALYZE split out and limited; (d) key check once per key;
   (e) migration first in the job order. Include the shutdown checkpoint order and the removal of `ORDER BY id`: both are
   one-line-scale changes.
2. **Short writes:** one transaction per file for chunk inserts; retention in slices; backfill and boundary repair
   paged. Step 4 depends on this.
3. **Lane status** for the existing loops, so steps 4 to 6 can be compared with a baseline.
4. **Embed lane:** move the migration drain into the single consumer.
5. **Ingest lane:** `DirtyFiles`, `ScanCursor`, two global workers. This is the largest and riskiest step.
   `watch.concurrency` settings need a decision: I suggest one global value and a warning for the per-project key.
6. **Upkeep lane:** move sweep and extraction in; move the VACUUM gate into `SpaceReclaim`; add interrupt and the manual
   command if step 0 allows. Until then the gated VACUUM can still block a client that arrives while it runs.

**Stop rule:** measure again after step 3. If steps 1 and 2 already meet the targets, do step 5 for its bounds and its
lost-work fixes, and treat step 6 as optional tidying.

## 8. Rejected alternatives

| Alternative | Reason |
|---|---|
| Central scheduler with priorities, aging and one queue | It must solve starvation, which fixed lanes do not have. Every job must yield correctly, or it blocks all kinds. Its one real advantage is a lower total peak, because it can enforce one budget across kinds. |
| One shared semaphore around the current loops | Smaller change. But long jobs hold a permit for minutes, so it needs per-kind limits, which are lanes again. **This is my fallback** if the summed peak is too high. |
| Persisted work queue | Repeats state that disk, `embed_state` and the ledger hold, and adds commits to the one writer. I found no kind of work that needs it. |
| CPU-percentage throttling | Unstable on a shared machine, hard to test, and not derivable from code. |
| Pausing all background work during client requests | Agents call constantly, so indexing could starve. Used only for VACUUM. |
| Separate worker process | A second process contends for the same writer lock and holds a second model in memory. |
| Step 1 only | Leaves the unbounded channel, `4 x P` digests, unlimited scans and lost events. |

## 9. Risks and proof

| Risk | Mitigation |
|---|---|
| Two workers are too slow for many projects | Per-file cost first; lag is a release criterion; one constant to change |
| Rename as two marks changes visible timing | Test both digest orders; document the short window |
| Lease lost while a cursor waits | Lane loop renews; a lost lease ends the cursor and sets `needsScan` |
| Interrupt unsupported or slow | Step 0 decides; fallback is a CLI-only VACUUM |
| Fewer VACUUMs leave a larger file | Free space is visible; the operator can reclaim |
| One long repair delays other upkeep | Accepted; its running time is visible |
| Repair and migration rewrite the same chunks | Per-slice lock and paged repairs (4.4) |
| Lower `T` slows a migration while tools are refused | Measure; `embedding.threads` stays configurable |

**Tests use `FakeTimeProvider` and controllable fakes. Each must first fail with the named defect.**

| Good outcome | Criterion (target) | Deterministic test | Defect that must turn it red |
|---|---|---|---|
| Clients stay fast | Under load: 0 busy errors; search p95 at most 1.5 x idle; client write p99 at most 1 s | A blocked digest holds no write lock; the transaction-row limit holds | Put chunking inside the transaction |
| Bounded CPU | Active workers never above 2 / 1 / 1 with 20 projects and 50 watches | Blocking fakes count concurrent calls | Create the limit per project |
| No starvation | 5,000 files: keyword-searchable within 5 min; an edit in a quiet watch during that within 10 s | Flood watch A **beyond capacity**, mark one file in B; B runs within one turn | Drop the incoming mark, or use one FIFO |
| Long work does not stall urgent work | Digests and embedding continue during a blocked upkeep job | Block a fake repair, advance time, assert both progress | Run a repair on the ingest lane |
| Migration is prompt | It is the next embed slice after the current repair slice | Pause between repair slices, open a migration, assert the drain starts and no repair slice follows | Hold the lock for the whole repair |
| Stuck migration is harmless | Code rows embed while a migration has no provider | Migration always throws; assert code progress | Retry migration without backoff |
| Case-only rename | Only the new spelling is indexed | `foo.md` to `Foo.md` on macOS and Windows CI | Use plain `File.Exists` |
| VACUUM yields | Interrupted within 250 ms of a client request; `quick_check` is ok | Fake activity calls interrupt once; integration test with sqlite3mc | Remove the activity subscription |
| No silent loss | After overflow, busy errors and a restart: the index equals the disk | Capacity 10, 1,000 files; compare the final sets | Drop the mark without `needsScan` |
| Overflow converges | Scan-caused overflow count is 0 | Tree 100 x larger than capacity | Let the scan ignore the half-full rule |
| No hot retry | A failing job runs at most 9 times in the first hour | Job always throws; advance 1 h; count | Remove backoff (240 runs) |
| Bounded memory | Dirty set never above capacity | Property test with random events | Use an unbounded channel |
| Observable | Each kind reports backlog, age, failures, drops | Force each state; read the status | Omit one kind from the list |

**Load test (old build against new, same bank and machine):** 1.3 GB bank, plain and passphrase; 8 projects; about 60 %
CPU background load; a branch switch over 5,000 files, 20 edits per second, and concurrent searches and writes. Run
three times each and report the spread. Compare process CPU, bytes read and written, client latency, busy errors, lag,
and write hold time. Add a 2 h idle run: the target is under 1 % of one core on average and no write larger than the
flushes. Confirm first that both builds expose the same measurements.

## 10. Not verified

- The cause of the 1000 % CPU report. Defect 1, per-project fan-out with the per-open key check, and ONNX spinning are
  candidates that need a profile.
- Real values of `s`, `e`, VACUUM time and query plans on a large product bank.
- ONNX behaviour when a query and a batch share one session's thread pool.
- `sqlite3_interrupt` in the product's SQLite build and on Windows.
- Whether every repair job is safe to repeat after a crash between slices. Check this in step 2.
- All targets, the capacity of 10,000, and the VACUUM thresholds are proposals to tune.
