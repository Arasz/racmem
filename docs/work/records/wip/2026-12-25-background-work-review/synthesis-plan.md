# Plan: background work in the racmem server, from three reviews of PR #1046

Date: 2026-12-25. PR head: `008bc43e`. Base: `tree-base` (6.0.9).

Reviews: **R1** = blind design. **R2** = free review of the PR. **R3** = refine only.

Paths are relative to `tree-pr/src/` unless they start with `tree-base/`, `docs/` or `tests/`.
`INF` = `AiRaccoon.Infrastructure`, `HOST` = `AiRaccoon`.

Evidence labels:

- **[V]** I checked it in the code, in git, or with a probe.
- **[R]** Reviewer claim only. I did not check it.
- **[M]** Needs a measurement or a test before anybody relies on it.

I did not build, test, run or profile the server. My SQL and PBKDF2 probes used Python with system SQLite 3.55 and an
in-memory table. They show a mechanism, not product times.

## 1. Result in short

- **Keep the executor core. Do not merge the PR as it is.** Fix five items first (section 5).
- **Do not put digests on lane 2.** Give them one global limit in the existing `WatchScheduler`, with a bounded number of
  files per tick. This changes ADR-0174.
- **Make each digest cheaper before, or together with, the lower limit.** Otherwise indexing becomes slower.
- **The PR is slices 1 and 2 of a six-slice plan [V]** (`docs/work/records/wip/2026-12-13-background-scheduler-plan.md:133-138`). Digests (3), priority
  embedding (4), paged sweep (5) and bounded extraction (6) are not built.
- **The PR does not solve the main load peak.** The `INF/Watch` code is the same as the base except for one comment [V].
- **The cause of the 1000 % CPU report is still not proven.** No review and no check of mine changes that.

Two facts that no reviewer reported:

1. **The PR conflicts with `main`, and its version number is too old [V].** `main` is at 6.2.0; the PR is 6.1.0. GitHub reports
   `CONFLICTING`. A trial merge conflicts in `VERSION`, `docs/adr/README.md` and `docs/changelog/README.md`, and in no `src` file.
2. **The current published version is 6.2.0, not 6.0.7 [V].** The NuGet index lists 6.0.7 and then 6.2.0. The prepared benchmark arm
   `bench/arms/a1` is 6.0.7. It lacks the 6.0.8 index and the 6.0.9 runtime metrics, so it is not a fair baseline for this PR.
   From 6.0.9 to `main`, `src` changed in 9 files, all in `HOST/.mcp`, `HOST/Hosting` and `HOST/Setup`.

## 2. The problem statement, checked

R1 says that parts of the problem statement are already fixed in the base. **R1 is right**, and R2 agrees.

| Claim in the problem statement | Result |
|---|---|
| Each 15 s poll scans its table | **Stale [V].** Both polls use `INDEXED BY` in the base (`tree-base/.../MemorySql.cs:323, 394`), fixed in 6.0.7, ADR-0170. **A variant remains:** the drain SELECTs are not pinned (`INF/Sqlite/MemorySql.cs:362-364, 415-418`). |
| Each digest and memory write scans `entries` | **Stale for the source-file lookup [V].** 6.0.8 added `idx_entries_source_file` (`tree-base/.../MemorySchema.cs:753`). R1 adds that `add_memory` looks up by `value`; I found the query (`MemorySql.cs:58-63`) and no index on `value` [V]. Its cost is [M]. |
| VACUUM and ANALYZE every 2 h | **True in the base [V]** (`tree-base/.../MaintenanceJobs.cs:22`). The PR makes it 4 h (`BankMaintenanceConfigKeys.cs:13`). The CLI help still says "default 7" days (`HOST/Setup/Cli/CliCommandTree.cs:718`). |
| About 43 ms CPU per bank open with a passphrase | **Cause found by R1 [V].** Every open calls `EnsureKeyCheck` (`INF/Sqlite/SqliteConnectionFactory.cs:440`), which runs PBKDF2 with 256,000 iterations (`KeyCheckSidecar.cs:30, 97-102`). R1 measured 19 ms and could not explain the rest. My probe: 20 ms with OpenSSL, 37 ms with Apple CommonCrypto. That .NET uses the Apple path here is inferred. |
| One changed file opens the bank about 7 times | **Call sites confirmed [V]** (`INF/Watch/WatchDigestExecutor.cs:160, 176, 204, 247, 266, 272, 279`). Not counted at run time. |
| The job runner has no guard | **True in the base [V]** (`tree-base/.../BankMaintenanceHostedService.cs:143, 197`). **The PR fixes it.** |

**Consequence:** the PR gets no credit for the poll fix or the index. The benchmark must not count them as gains of the PR.

## 3. Comparison of the three reviews

R2 and R3 saw the PR, so they share its framing. R3 had to keep the two lanes. R3's support for digests on lane 2 is
therefore not independent evidence. Agreement between R1 and R2 is the stronger signal. R1 is not perfectly blind: it states that its
session context named a "scheduler" and PR #1046, and that it opened neither.

### 3.1 Agreements

| Topic | R1 | R2 | R3 | My check |
|---|---|---|---|---|
| Digest concurrency has no limit across projects | yes | yes | yes | **[V]** The gate is per project, 4 by default, 16 maximum (`WatchScheduler.cs:10-11, 29-33, 90-107`). |
| A quiet edit waits for the whole batch | yes | yes | yes | **[V]** The tick takes all due paths and awaits them (`WatchPipeline.cs:289-323`). |
| A migration must not be one unlimited blocking turn | yes | yes | yes | **[V]** Loop at `EntryEmbedder.cs:190-207`; the closer waits without limit (`LaneAdmission.cs:61-78`). |
| VACUUM only when free pages justify it | yes | yes | yes | **[V]** The PR runs it by time only (`MaintenanceJobs.cs:49-67`). R1: 25 % and 256 MB, and 10 idle minutes. R2: "enough" free pages and no backlog. R3: 10 % or 64 MB. |
| A failing job needs a delay | yes | yes | yes | **[V]** See 3.2. |
| Backlog and age are not visible | yes | yes | yes | **[V]** The general figure is 0 or 1, written only after a turn (`LaneTopic.cs:76-77`). |
| No persisted work queue | yes | not raised | yes | Agreed. The bank rows are the durable record. |

### 3.2 Decisive claims, checked

| Claim | By | Result |
|---|---|---|
| An idle server now writes to the bank | R2, R3 | **[V], regression.** Check and migration turns run every 15 s with a recorder (`MaintenanceTurns.cs:35-37, 55, 138-140`). The flusher counts their rows as work (`MetricsFlusher.cs:170`). About 9 rows per 30 s, so 26,000 rows per 24 h of uptime (calculated). The default idle stop after 4 h limits one session. This breaks `spec.json:36`. |
| A migration can stop lane 2, with log and metric flushes | R2, R3 | **[V], regression.** Repairs close lane 1 from a lane 2 turn (`MaintenanceTurns.cs:88-91`). In the base the flushers were separate services (`tree-base/.../AppRegistrations.cs:260, 276`). |
| A job that always fails runs 3 times per 15 s | R2, R3 | **[V], regression.** Immediate retry (`LaneTopic.cs:80-107`), no stamp on failure (`MaintenanceJobRunner.cs:142-148`). The changelog says it too. The base poll tried once per 15 s. |
| Flushes run last on lane 2, not first | R2, R3 | **[V]** `AppRegistrations.cs:272-279` against the ADR-0174 lane table. |
| A vacuum collides with digests | R2, R3 | **[V]** Admission guards lane 1 only (`Executor.cs:19-20`). A digest that stays busy is logged and not queued again (`WatchPipeline.cs:389-397`). It waits for a later scan, up to 5 minutes (`WatchHostedService.cs:73`). Not new. |
| An embed drain can run while a migration is open and use up row attempts | R1, R3 | **Path [V]:** no open-migration check (`EntryEmbedder.cs:314-325`); the drain topic is first (`AppRegistrations.cs:269-270`); failures are charged (`:500`). **That a wrong vector size is rejected is [M].** If it is, rows can leave a migration without a vector. Not new. |
| A migration starts only after a lane 2 turn | R3 | **[V], mixed, not a plain regression.** In the base the migration was one of the last jobs in a serial list (R1; `tree-base/.../BankMaintenanceHostedService.cs:140-144`), so it could also wait. The PR removes the wait for the job list, but any long lane 2 turn now delays it. The only producer is `MaintenanceTurns.cs:55`. The endpoint queues nothing (`SettingsEndpoint.cs:131-159`), and tools are refused while a migration is open (`ToolGate.cs:25-32`). |
| The startup checkpoint now delays start | R3 | **Code [V]:** awaited in `StartAsync` (`BankMaintenanceHostedService.cs:25-40`); the base ran it in `ExecuteAsync`. **The delay is [M].** |
| A cancelled metrics flush loses rows without a count | R3 | **[V]** The throw at `MetricsFlusher.cs:248-262` skips the count at `:186-190`. The base has the same throw [V] (`tree-base/.../MetricsFlusher.cs:243-245`). |
| A finished job can run again because its stamp fails | R3 | **[V]** The stamp is outside the `try` (`MaintenanceJobRunner.cs:150-155`), so a busy stamp after a finished VACUUM repeats it. Not new. |
| Chunks are committed one by one outside the shared project | R1 | **[V]** `FileIngestor.cs:287-290`, and the insert loop at `:342-414`. |
| A rename can lose its old path | R1 | **[V]** `_pending` keeps only the last event for a path (`WatchPipeline.cs:285`). |
| A same-size file restored with an older time is missed by the scan | R1 | **[V]** `WatchCatchUp.cs:118-119`. |
| Dropping `ORDER BY id` fixes the drain SELECT | R1 | **Refuted [V].** See 3.3. |
| `sqlite3_interrupt` can stop a VACUUM | R1, R3 | R1 probed it on system SQLite [R]. Not proven for SQLite3MC [M]. |

### 3.3 Conflicts and my ruling

**Where do digests run?** R1: two global workers. R2: the present scheduler with a global limit of 4. R3: batches on lane 2.
(R3 also offers a limit of 4 as an interim step.)
**Ruling: the present scheduler with one global limit.** On lane 2, a changed file waits behind VACUUM, repairs, sweep and
extraction, all of which have no time limit today [V]. R1 and R2 reached "separate from upkeep" independently.

**A global limit alone is not enough.** The tick awaits its whole batch. With fewer slots, a mass edit in project A holds a
quiet edit in project B for longer than today. All three reviews name this wait, and each proposes a form of turn-taking
between watches. I use the smallest: a bounded take per tick, in rotation over watches. The launch loop must also stop waiting on one project's
gate while other projects are ready (R2).

**How do digests avoid VACUUM?** R2: digests enter the shared admission. R1: mark the path again when the bank is busy.
**Ruling: queue again on busy.** Admission would also stop digests during every long repair. A `Requeue` method exists
(`WatchPipeline.cs:327-333`). Use a growing delay, because each lost attempt already holds a slot for the busy timeout. A failed
rename becomes two plain marks, old path and new path; the digest decides from the disk (`WatchDigestExecutor.cs:85-107`).
Exception, from R1: a case-only rename keeps its rename event. This changes ADR-0168 decision 2.

**How to stop the migration stall?** R2: slice the migration before merge. R3: do not wait for a migration; slice later.
**Ruling: R3's order.** Slicing is delicate: the re-chunk phase counts its own attempts (`ChunkBudgetReconciler.cs:249-256`),
so running it per slice would turn retryable groups into "unprovable" ones. The deferral must be decided inside
`LaneAdmission`, under its lock. A database check before closing can race, because the migration turn can open a migration
itself (`EntryEmbedder.cs:82-88`).

**A sink lane for flushes?** R2: yes. R3: reorder only. **Ruling: not now.** Deferral removes the unlimited stall, ADR order
empties the buffer before a long turn, and one project per sweep turn limits the rest. Add the lane only if H4 fails.

**The drain SELECT.** In-memory probe, 100,000 rows, statistics without STAT4, 32 rows selected after the first N rows are embedded:

| N embedded | Today, `ORDER BY id` | Pinned index, `ORDER BY project_id, id` |
|---|---|---|
| 0 | 0.01 ms, scan | 0.013 ms, index |
| 50,000 | 3.5 ms, scan | 0.013 ms, index |
| 90,000 | 9.0 ms, scan | 0.013 ms, index |

- Without an `ORDER BY`, the unpinned query still scans (8.7 ms with few pending rows), so R1's fix does not work.
- Pinned with `ORDER BY id`, it sorts the whole backlog (about 37 ms), so a pin alone is also wrong.
- With STAT4 statistics the scan did not appear. ADR-0170 recorded the scan on a real bank, so the product seems to have no STAT4 (inferred).

**Ruling: R3's form, with project rotation in the normal drain.** The migration loop needs no rotation.

**Retry.** R1: 15 s, doubling to 1 h. R2: remove the immediate retry. R3: keep three fast tries, then back off.
**Ruling: R1 and R2 together.** The 15 s check is already a retry. Three tries with no delay only repeat a busy error.

### 3.4 Unique findings

- **R1:** the key-check cause; commits per chunk; the lost rename; the restored-file gap; snapshot-based repairs that conflict
  with a migration; unbounded retention deletes [R]; a code engine change that marks all code rows in one transaction [R];
  each commit makes other pooled connections repeat the full schema pass at their next open [V] (`SqliteConnectionFactory.cs:467-475`; also R2 and R3).
- **R2:** the property that a flush waits for VACUUM and so loses no batch (keep it); the warning not to build the tool path
  through the lane; benchmark table B1 to B10 with refutation criteria.
- **R3:** the unprotected ledger stamp; the embed signal that takes a detour through lane 2; a sweep that may never run on a server that stops
  when idle; the migration start delay; the wrong drain figure after a failure (`EmbedDrainTurn.cs:59-78`) [V]; uncounted metric
  loss; the measured SELECT form; the startup checkpoint; two ways to close lane 1.

## 4. Recommended shape

```
Lane 1 (1 turn)      model migration, embed drain           ONNX, T threads
Lane 2 (1 turn)      log flush, metrics flush, check, one job, sweep, extraction
Digest pool (max D)  existing WatchScheduler + global limit + bounded take per tick
Scans (max 1)        existing WatchScanGuard + one process-wide slot
Outside              watchdogs, watch event source, triggers, last flush at shutdown
```

**Bound that the code will then show:** 1 lane 1 turn + 1 lane 2 turn + D digests + 1 scan, with ONNX on T threads. T is half
the cores by default (`EmbeddingService.cs:363`). This is a bound on tasks and threads. It is not a low CPU use. The documents must say so.

**Why this shape**

- The executor core is small (489 lines in `INF/Execution`) and has clear value: one job at a time, coalesced requests, and a
  tested handoff between VACUUM and embedding.
- Digests keep their round-robin, claim, retry and set-aside rules. A limit is a smaller change than a move.
- Upkeep can be long without delaying a changed file.

**Simpler alternatives**

| Alternative | Decision |
|---|---|
| No executor: the base plus small fixes, a guard on the job runner and one semaphore (close to R1 step 1) | **This would be my choice if the PR did not exist.** It is less code. Now it means removing working code and building the VACUUM handoff again. Keep it as the fallback if the benchmark shows no gain from the PR. |
| The full ADR-0174, digests on lane 2 | Rejected. Easiest bound to state, worst delay for a changed file. |
| R1's full lane design (`DirtyFiles`, `ScanCursor`, `ClientActivity`) | Rejected for now. Largest change. Take its rules one by one if H1 or H3 fails. |

## 5. Work packages

**Rule for "blocks merge": the PR makes something worse than the base in a way that can lose data or hold up users, or it
makes a false claim.** Defects that the base already has do not block. Sizes: S = up to a day of human work, M = a few days, L = a week
or more. These are rough estimates.

### Phase A: before the merge of #1046

| WP | Work | Acceptance criteria | Proof (must fail first) | Size | Needs |
|---|---|---|---|---|---|
| **A1** | Merge `main` into the branch. Set the version to the next minor after 6.2.0 (6.3.0 today). Rename the changelog file; correct "6.1.0" in ADR-0174. | GitHub reports no conflict. `VERSION`, changelog and ADR name one version. | CI on the merged branch | S | - |
| **A2** | Write a lag row only when the value changes. | An idle server makes no commit that the base does not make. | 20 idle check turns give 0 lag rows. One late request gives exactly one 1 and one 0. Host test: 10 idle minutes of fake time leave only runtime samples. | S | - |
| **A3** | Migration handoff. (a) The migration turn marks itself as long inside `LaneAdmission` before it drains. (b) A closer that meets a long turn, also while it waits, gets "deferred" and reopens the lane. (c) Deferred means no failure count and no ledger stamp. (d) Only the turn closes the lane, through one job property. (e) The memory drain does not run while a migration is open. (f) The store that commits a migration queues its request; migration comes first in lane 1. | During a migration, flushes and checks continue. A migration starts without a lane 2 turn. No row is charged an attempt before the vector table is rebuilt. | Hold a migration on a barrier with VACUUM due: a flush runs, admission is open, no stamp. Same test with the migration opened by the turn itself while the closer waits. Migration to another vector size with a queued drain: all attempts are 0 at the end. | M | - |
| **A4** | Per-job delay after a failure: 15 s, doubling to 1 h, in memory. No immediate retry for jobs and migration. **For the migration the limit is 5 minutes, not 1 h,** because clients are refused while it is open (R1). Success, restart or a new user request clears it. Write the ledger stamp with a busy retry and without the cancelled token. | A job that always fails runs at most 9 times in its first hour. | 1 h of fake time with a failing job. Today: 720 runs (3 per 15 s, calculated). One busy error on the stamp: the job body runs once. | S | - |
| **A5** | Truth and order. Mark each ADR-0174 and spec item as built or not built. Remove "at most 2 background tasks" as a present fact. Correct the lag line in the changelog, the CLI help and the PR title and text. Put both flushes first in lane 2. | No document claims an unbuilt part. The flush runs before a long job in the same round. | Lane order test follows the ADR. A reviewer who is not the author checks each claim against the code. | S | - |

**Regressions that I propose to accept at merge, with a visible note:**

- A flush can wait for one sweep or extraction pass. The buffer holds 16,384 entries. H4 measures it; B5 reduces it.
- The startup checkpoint delays start. H9 measures it. If start is more than 1 s slower than the base with a 1 GB WAL, make it a lane 2 request before release.

**Merge gate:** A1 to A5 are done, and the PR arm is not worse than 6.2.0 in H4, H5, H7 and H8.

**Where I overrule the reviews on merge timing.** R2 lists the digest limit, the sliced migration and the sink lane as "must before merge". R3 wants an
interim limit of 4 in this release if digests do not move. I put the limit in B4, after merge, for two reasons: the unlimited digests are not worse than
the base, and a limit without B1, B2 and the bounded take can make a quiet edit wait longer than today. The cost: until B4 ships, the PR has no digest
bound, and no document may claim one. If the owner prefers R2 and R3, choose option (b) in D4.

### Phase B: the load peak (needed before "the refactor solves the problem" can be claimed)

| WP | Work | Acceptance criteria | Proof | Size | Needs |
|---|---|---|---|---|---|
| **B1** | Run the key check once per process for each bank, key and sidecar state. A changed key or a changed sidecar file must run it again. Keep the platform crypto. | One PBKDF2 run for 100 opens. A rekey still rewrites the sidecar. | Count the derivations. Rekey, then assert that the sidecar matches the new key. | S | - |
| **B2** | One transaction for the chunk inserts of one file, at most 200 rows each. Chunk the text before the transaction starts. | A 50-chunk file makes 1 insert commit, not 50. No chunking under the write lock. | Commit counter; a chunker on a barrier while another writer succeeds | M | - |
| **B3** | Pin both drain SELECTs with `ORDER BY project_id, id`. Rotate projects in the normal drain. | No table scan and no sort with statistics present. No project starves. | Extend `PendingPollPlanTests`. Refill project 1 after each turn: project 2 still drains. | S | - |
| **B4** | Global digest limit D, bounded take per tick in rotation over watches, one process-wide scan slot. Queue again on busy, with a growing delay. Rename rule from 3.3. | Never more than D digests or 1 scan. A quiet edit starts within two ticks' batches during a flood. No digest is lost to a busy bank. | 8 projects with blocking fakes: the maximum is D (32 today). 4,000 files in A, then 1 in B. Hold the write lock past three attempts: the file is indexed without a scan. | M | B1, B2, D1 |
| **B5** | One project per sweep turn and per extraction turn, with a cursor, then queue again. | A flush waits for at most one project. | 3 projects, flush queued during the first | S | A5 |
| **B6** | VACUUM gate: free pages at least 10 % **and** at least 64 MB, and no digest or embed backlog, with a maximum deferral of 24 h. Otherwise refresh statistics only. An explicit interval setting keeps its meaning. | No VACUUM on a bank with an empty free list. | SQL trace on a compact bank and on one with 20 % free | S | D2 |

B6 uses both conditions on purpose. With "10 % or 64 MB", a 3 GB bank would be rewritten to regain 2 %.

### Phase C: visibility and completion

| WP | Work | Acceptance criteria and proof | Size | Needs |
|---|---|---|---|---|
| **C1** | In-memory status per kind of work, digests and scans included: queued, oldest age, running since, last result, failures, drops, next retry. Show it on the existing meter and in the existing maintenance status. No bank write. Correct the drain figure after a failed pass and after growth. | Block lane 2 for 10 minutes: the status shows the blocker and the waiting age. Failed drain with 5 rows: the figure is not 0. | M | A2, A4 |
| **C2** | Slice the migration: one batch per turn, the re-chunk phase once and recorded as done. | A code row embeds before a 3-batch migration ends. Restart between slices: no row stays pending. | L | A3 |
| **C3** | Shutdown: keep drained rows for the last flush, count cancelled metric rows, run the last checkpoint after the lanes stop, start no VACUUM during shutdown. | Cancel between two chunks: each row is stored once, none is dropped. | M | - |
| **C4** | Bound the watch memory: above 10,000 paths per watch, drop the paths and mark "scan needed". Treat any time difference as due in the scan; keep the rule for set-aside files. | Capacity 10, 1,000 files: the index equals the disk. Restored older file with the same size: indexed. | M | B4 |
| **C5** | Restart a stopped lane after 5 s. Let failed sweep and extraction turns report failure. Queue the embed drain directly from the check. | A topic that throws once: the next request runs. | S | C1 |

**Do later, or not at all**

- Priority embedding: after H10 shows a real delay.
- Sink lane: only if H4 fails after A3, A5 and B5.
- ONNX thread limit: only after H6 (decision D5).
- `sqlite3_interrupt`: first a small test with SQLite3MC on three systems.
- Paged retention and repairs (R1), and a stored last-run time for sweep (R3): useful, not needed for the load peak.
- Tool calls through the lane: do not build it without proof of harm from an overlap.

**Order:** A1 first. A2, A4 and A5 can run in parallel, then A3. B1, B2 and B3 are independent of the PR and can go to `main` at once.
B4 comes after B1 and B2. Measure again after B4, before C2 and C4.

**Files that change most:** `Execution/LaneAdmission.cs`, `LaneTopic.cs`, `Maintenance/MaintenanceTurns.cs`, `MaintenanceJobRunner.cs`, `MaintenanceJobs.cs`,
`Embedding/EntryEmbedder.cs`, `EmbedDrainTurn.cs`, `Watch/WatchScheduler.cs`, `WatchPipeline.cs`, `Sqlite/SqliteConnectionFactory.cs`, `Ingestion/FileIngestor.cs`.
Tests: `VacuumHandoffTests`, `LaneCompositionTests`, `PendingPollPlanTests`, `BackgroundWorkGateTests`.

## 6. Where each decision comes from

"Synthesis" marks a part that no review contains.

| Decision | R1 | R2 | R3 | Synthesis |
|---|---|---|---|---|
| Keep the executor core | - | yes | yes | Fallback named |
| A1 merge `main`, new version | - | - | - | **new** |
| A2 lag row on change | - | yes | yes | - |
| A3 defer, do not wait | - | problem | yes | Decide under the admission lock, also for a waiting closer |
| A3 no drain during a migration; migration first | yes | - | yes | - |
| A3 queue the request at commit | - | - | yes | - |
| A4 failure delay | **yes** (15 s to 1 h) | remove fast tries | variant | Combination |
| A4 protected stamp | - | - | yes | - |
| A5 correct the documents; flush order | - | yes | yes | - |
| B1 key check once | **yes** | - | effect only | CommonCrypto figure |
| B2 one transaction per file | **yes** | - | - | - |
| B3 pinned SELECT with rotation | problem | - | **yes** | Half-drained case measured |
| B4 global digest limit in the scheduler | variant (2 workers) | **yes** (4) | interim only (4) | - |
| B4 turn-taking between watches | yes | continuous start; no wait on one project | yes, on lane 2 | Smallest form: bounded take per tick |
| B4 one scan at a time | **yes** | - | scan slices on lane 2 | - |
| B4 rename as two marks | **yes** | - | - | - |
| B4 queue again on busy | **yes** | - | - | Reuse `Requeue` |
| B5 one project per turn | - | yes | yes | - |
| B6 VACUUM gate | yes (both conditions) | yes (backlog, maximum deferral) | yes (values, 4 h check) | Combination |
| C1 status per kind | yes | yes | **yes** | - |
| C2 sliced migration | keeps the re-chunk phase whole | yes | yes | After merge |
| C3 shutdown | order | order | rows and count | - |
| C4 bounded watch memory; restored file | **yes** | partly | partly | - |
| C5 lane restart | - | yes | yes | - |
| C5 direct embed signal | yes | - | yes | - |

### What I rejected, and why

| From | Rejected | Reason |
|---|---|---|
| R1 | Build new lanes instead of an executor (R1 did not see the PR) | The PR already gives an embedding lane and an upkeep lane. |
| R1 | `DirtyFiles`, `ScanCursor`, `ClientActivity` as one step | Large. B4 and C4 take the useful rules in small steps. |
| R1 | Drop `ORDER BY id` | My probe still shows a table scan. |
| R1 | VACUUM only after 10 idle minutes, with interrupt | Depends on an unproven native call. A server in constant use never reclaims space. |
| R2 | Sink lane before merge | A third lane is not needed once the migration stall is gone. H4 decides. |
| R2 | Digests enter the shared admission | It stops digests during every repair. |
| R2, R3 | A digest limit before merge, or in the same release | Not a regression of the PR; harmful alone. Moved to B4. The owner can reverse this in D4. |
| R2 | Slice the migration before merge | High risk, as R2 says. Deferral removes the regression. |
| R3 | Digests and scans on lane 2 | Puts file changes behind unlimited upkeep turns. |
| R3 | Three fast tries, then a delay | The fast tries do not help with a busy bank. |
| R3 | "10 % or 64 MB" for VACUUM | Rewrites a large bank for a small gain. |

### How each review influenced the plan

**R1** changed the order of the work. It looked at the cost of one digest, not only at the number of digests, so B1 and B2 come before the
lower limit. Its independent choice to separate file work from upkeep is the main reason to reject digests on lane 2. It also showed that
two items in the problem statement were stale. Its large new structure is not used.

**R2** gave the final shape: keep the core, limit digests in place, and correct the claims before merge. It separated regressions from old defects,
and that became the merge rule. Its benchmark table is the basis of section 8. Its two structural additions (sink lane, shared admission) are not used.

**R3** gave the most detail for phase A: the deferral, the migration start, the idle writes, and tests for each. It had the only
form for the drain SELECT that held in my probe. Its placement of digests was fixed by its task, so I did not count it as support for that design.

## 7. Owner decisions

D1 to D4 and D6 change a recorded ruling, so the owner must decide. D5 does so only if a limit is chosen.

| # | Question | Options | Recommendation |
|---|---|---|---|
| **D1** | Where do digests run, and with what limit? ADR-0174 says one at a time on lane 2, and rejects a digest limit. | (a) Global limit in the scheduler. (b) Lane 2 in batches. (c) R1's ingest lane. | **(a), start with D = 4.** That is today's limit for one project, so one project alone loses no concurrency. Choose the final value from H1 with D = 2, 4, 8. |
| **D2** | When does VACUUM run? The ruling is "every 4 hours". | (a) Every 4 h always. (b) Check every 4 h, run only above the free-space threshold. (c) Manual only. | **(b).** |
| **D3** | May VACUUM and repairs be deferred during a migration? ADR-0174 says that an active turn finishes first. | (a) Yes, only for a migration turn. (b) Wait, and add a sink lane. (c) Slice the migration first. | **(a)** now, slicing later (C2). |
| **D4** | Merge #1046 before digests are limited? The recorded plan completes six slices before the PR text is final; two are built. | (a) After phase A, with corrected claims. (b) After phase A, B1, B2 and B4 (closest to R2 and R3). (c) After all ADR slices. | **(a).** It fixes the double job run and the VACUUM and embed collision. Do not describe it as a CPU fix. |
| **D5** | Limit ONNX threads for background work? The ruling is "no CPU limits". | (a) Keep half the cores. (b) A quarter (R1). (c) A lower value for background work only (R2, R3). | **Decide after H6.** Keep (a) until then. |
| **D6** | Is it acceptable that a job no longer gets three fast tries? The ruling is "dropped after 3 failures". | (a) Delay from the first failure. (b) Three tries, then a delay. | **(a).** |

## 8. Hypotheses for the load benchmark

**Arms**

| Arm | Build | Purpose |
|---|---|---|
| Published | **6.2.0 from NuGet** | The baseline the user asked for |
| PR | PR head merged with `main` (A1) | Effect of the refactor |
| PR + A | After phase A | Merge gate |
| PR + A + B | After B4, with D = 2, 4, 8 | Effect on the load peak |

If A1 is not ready, compare 6.0.9 with the present PR head. Use 6.0.7 only to show the value of the 6.0.8 fix.

H1, H4, H5, H7, H10 and H12 come from R2's B1, B3, B4, B2, B10 and B7. H6 comes from B9. H8 comes from B8. H2 comes from R1, H3 from R1 and R3,
H9 from R3, H11 from R1 and R3.

**Conditions:** the same bank copy (1 to 3 GB); plain and passphrase; 1, 4 and 8 projects; about 60 % background CPU; three runs per case; report the spread.

**Check the data first.** Take CPU, I/O and latency from outside the server. Its own metrics stop when lane 2 is blocked. Count dropped logs and
metrics; reject a run that lost records. Record a CPU profile in H1 and H6.

| ID | Hypothesis | Supports it | Refutes it | Decides |
|---|---|---|---|---|
| **H1** | Digest load grows with the number of projects, in both 6.2.0 and the PR. | Peak digests and CPU rise from 1 to 4 to 8 projects in both arms | Flat from 4 to 8 projects | B4, D1 |
| **H2** | The key check is a large part of digest CPU with a passphrase. | PBKDF2 is a top item in the profile; passphrase arm clearly slower than plain | Less than 5 % of digest CPU | B1. Also a candidate for the 1000 % CPU report |
| **H3** | A quiet edit waits for the whole flood batch. | Edit in B searchable only after thousands of files in A | Within 10 s in all arms | Bounded take in B4 |
| **H4** | In the PR, a migration with VACUUM due stops flushes. After A3 it does not. | Longest flush gap over 60 s in the PR and near 30 s after A3 | Gap near 30 s in the PR | A3, sink lane |
| **H5** | An idle PR server writes more than 6.2.0. | More commits and rows in 10 idle minutes | Equal | A2 |
| **H6** | ONNX threads, not digests, set the CPU level in a long backlog. | CPU follows T; query p95 improves with a lower T | CPU and p95 do not change with T | D5 |
| **H7** | A VACUUM during a mass edit causes busy errors and late files. | Client busy errors, or files that wait for the 5-minute scan | No busy error and no late file | B4, B6, D2 |
| **H8** | The PR does not slow client requests. | Search and write p95 and p99 within the run spread of 6.2.0 | Clearly worse | Merge gate |
| **H9** | A large WAL delays start in the PR. | Start more than 1 s slower than 6.2.0 with a 1 GB WAL | Equal | Startup checkpoint |
| **H10** | A new multi-chunk memory waits for the whole embed backlog. | Time to the last vector grows with the backlog | Constant | Priority embedding |
| **H11** | The drain SELECT becomes slower as a backlog is worked off. | Read bytes per batch grow with progress; the query plan shows `SCAN` | Flat, plan shows the index | B3 |
| **H12** | A job that always fails costs about 3 times the base attempts. | 3 runs per 15 s in the PR, 1 in 6.2.0 | Equal | A4 |

Starting targets, not agreed limits: no client busy error; search p95 at most 1.5 times idle; 5,000 changed files searchable by keyword within 5 minutes;
a quiet edit within 10 s.

## 9. What stays open

- The cause of the 1000 % CPU report. H1, H2 and H6 test three candidates. A match in the benchmark is still not proof for that machine. R1 also
  suggests a search for repeated event 526 in its logs.
- The behaviour of a wrong vector size in vec0, and of `sqlite3_interrupt` in SQLite3MC.
- The real VACUUM lock time and the real cost of one digest on a 1 to 3 GB bank.
- The values D = 4, 10 %, 64 MB, 24 h and 10,000 paths. They are starting points.
- Items marked [R] in section 3.

## Owner rulings (2026-12-25)

- D1, D3, D4, D5, D6: the recommendation in section 7 is accepted.
- D2: the recommendation is accepted, with a 1 h compaction interval instead of 4 h: check every
  1 h, run VACUUM only with enough free pages. `maintenance.vacuum-interval-days` takes whole days
  only, so 1 h needs a code change (the default, or a setting with a smaller unit).
