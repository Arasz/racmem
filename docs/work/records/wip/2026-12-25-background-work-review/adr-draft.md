# Draft ADR amendments: background work, 2026-12-25

Apply in step `a-record-decisions`, before code. No new ADR number is needed. Text in *italics* is a note for the
editor, not ADR text. The owner decided O1 to O6 on 2026-12-25; no question is open.

## 1. ADR-0174: change the header

> Status: Accepted, for release 6.3.0. Amended 2026-12-14 and 2026-12-25. Parts of the decision are not built; see
> "What is built".

*Replace "Two lanes, so at most 2 background tasks run at once" with "Two lanes. Each runs one turn at a time". Remove
"watch digest" and "folder scan" from the lane 2 row. In "Consequences", replace
"digests run one at a time" with "at most 4 digests run at once". In "Options not chosen", remove "digest limit" from
the CPU limits. Add a pointer to the amendment
at the paragraphs Failures, Maintenance and Vacuum handoff. Correct "Accepted for 6.1.0" in line 5.*

## 2. ADR-0174: add this amendment

**Amendment 2026-12-25: digests stay in the watch scheduler, upkeep yields to a migration, and VACUUM needs free pages.**

### Context

Three reviews of PR #1046 compared the built code with this record
([synthesis](../work/records/wip/2026-12-25-background-work-review/synthesis-plan.md)). They found:

- Digests never moved to lane 2. Their limit is 4 for each project (16 at most), with no limit for the process.
- A job that closes lane 1 waits without a limit for a migration turn. Log and metrics flushes then stop too.
- A failing job runs three times in each 15 s check. The runner it replaced ran it once.
- The lag figure is written after each turn, so an idle server writes to the bank.
- VACUUM runs by time only, also when it can free nothing.

The cause of the reported 1000 % CPU use is still not proven. This amendment does not claim to fix it.

### Decision

1. **Digests and scans run outside the lanes, with a process limit.** The watch scheduler runs at most 4 digests in
   the process. A project setting can lower its own share; it cannot raise the process limit. Each tick takes a
   limited number of due files, in turn over the watches. At most one folder scan runs. This replaces the ruling that
   digests and scans are lane 2 requests, and the rejection of a digest limit under "Options not chosen".
2. **The bound.** One lane 1 turn, one lane 2 turn, 4 digests and 1 scan. Model threads, foreground requests and the
   work under "Outside the executor" come on top. This is a limit on tasks. It does not promise low CPU use.
3. **A closer does not wait for a migration.** A migration turn marks itself as long inside the lane admission. A job
   that needs lane 1 closed is then deferred, also when it already waits. A deferred job gets no ledger stamp, no
   failure and no delay, and the next check queues it again. All other active turns still finish first. Only the job
   turn closes the lane.
4. **A migration starts when it is committed.** A drain that already runs cannot write a vector or charge an
   attempt after the engine changed. The store that commits it queues the request. Migration is first in
   lane 1. The memory drain embeds nothing while a migration is open. Code drains continue.
5. **Failures of jobs and of the migration.** There is no immediate retry. The next try waits 15 s, then twice as long
   each time, up to 1 h, or up to 5 minutes for the migration, because tools are refused while it is open. The delay
   is in memory. A success, a restart or a new user request clears it. This replaces "drop after 3 failures" for these
   two topics. The stamp of a finished job is retried when the bank is busy and is not cancelled.
6. **VACUUM.** The server checks once each hour. It runs VACUUM only when at least 10 % of the pages **and** at least
   64 MB are free. A digest backlog or an embed backlog defers it, for at most 24 h; that limit never removes the
   free-page condition. Rows that no engine can embed are not a backlog. A check that declines writes nothing. The
   one-time vector-table reclaim has no gate. An explicit `maintenance.vacuum-interval-days` changes only the time
   between runs. This replaces "every 4 hours".
7. **Statistics.** ANALYZE still follows a VACUUM. A bank that needs no VACUUM gets its statistics
   refreshed at most once in 24 h, also for tables that have none.
8. **Order.** Lane 1: model migration, priority embed, embed drain. Lane 2: log flush, metrics flush, maintenance check, maintenance
   job, sweep, extraction.
9. **Sweep and extraction** handle one project in each turn and queue the rest. A failed turn is reported and waits
   for its next interval, with no immediate retry.
10. **Lag** is recorded only when it changes. An in-memory status shows waiting age, current work, last result,
    failures and next retry for each kind of work. It writes nothing to the bank.
11. **A stopped lane starts again after 5 s.** The maintenance check signals the embed drain directly, so the two jobs
    that only sent this signal are removed, with their `job.pending-embed.*` and `job.code-reindex.*` metrics.
12. **A migration is sliced later in the same release.** Each turn embeds one batch. The re-chunk phase runs once and
    is recorded as done. VACUUM and entry repairs stay deferred until the migration finishes or fails.
13. **Shutdown.** The lanes and the watches stop, then the last checkpoint runs, then the last flushes. A cancelled flush keeps or
    counts its rows. No new VACUUM starts.
14. **The earlier commitments stay and ship in this release.** Priority embedding, sweep pages of 128 rows, a limited
    shared-index read for extraction (1,000 rows in each turn, a starting value) and tool calls that wait for their
    result outside the lane. A manual cleanup or sharing call can then wait behind a long lane 2 job.
15. **Release gate.** The branch merges to main only after a benchmark against 6.2.0 shows no slower client requests.

### What is built

*Owners: `a-close-docs` (S2), `b6-vacuum-gate` (S3 to S5), `c1-work-status` (S6), `c3-shutdown` (S7),
`d4-tool-completion` (S8). `join-integration` checks it.*

| Part | State on 2026-12-25 |
|---|---|
| Two lanes, coalesced requests, VACUUM handoff, flushes on lane 2 | built |
| Decision items 3 (deferral), 4, 5, 8, and lag on change | planned, slice S2 |
| Items 1, 2 | planned, slice S4 |
| Items 6, 7, one project in each turn | planned, slice S5 |
| Status, failure reports, item 11 | planned, slice S6 |
| Items 12, 13 | planned, slice S7 |
| Priority embed topic; 128-row sweep pages; limited extraction read; tool completion contract | planned, slice S8 |

### Alternatives considered

- **Digests on lane 2.** The bound is easier to state, but a changed file waits behind VACUUM, repairs and sweep.
- **Digests enter the lane admission.** This stops all digests during each repair. A busy digest is queued again instead.
- **A third lane for flushes.** Not needed when no job waits for a migration. The benchmark decides.
- **Slice the migration first.** Correct in the end, but riskier than the deferral, which removes the stall alone.
- **"10 % or 64 MB".** It rewrites a 3 GB bank to regain 2 %.
- **No executor, only small fixes to the old services.** Less code, but it removes tested work. It is the fallback if
  the benchmark shows no gain.

### Consequences

- Positive: the number of background tasks can be read from the code. A migration cannot stop the flushes. A compact
  bank is never rewritten. An idle server does not write lag rows.
- Negative: a mass edit in many projects is indexed with fewer parallel digests. Cheaper digests (one key check for
  each process, one insert transaction for each file) must ship first. VACUUM and repairs can wait for a whole
  migration. A bank with free pages under the limit keeps them. After an error, a job can wait up to 1 h.
- Neutral: the values 4, 10 %, 64 MB and 24 h are starting points; the load benchmark can change them. The file does
  not get smaller at once after a large delete, but SQLite uses the free pages again.

## 3. ADR-0168: add this amendment

**Amendment 2026-12-25: a busy digest is queued again.** Decision 2 gave a digest three attempts in its slot and then
left the file for the next scan. With a process limit of 4, such digests can hold every slot. A busy digest now makes
one attempt, releases its slot and is queued again after 1 s, then 2, 4 and so on, up to 60 s for each file. It still
counts as no failure of the file or of the watch. A newer event for the same file is kept. A rename is handled as two
files, the old path and the new path, and the disk decides what each one means. A rename that changes only letter case
stays one event, because the old name still seems to exist on some disks.

Consequence: no change is lost to a busy bank, and no scan is needed. For a short time after a rename, both paths or
neither path can be in the index.

## 4. ADR-0010: update the default

*Change the VACUUM default to the rule in ADR-0174, amendment 2026-12-25, item 6. Do this in step `b6-vacuum-gate`.*

## 5. spec.json

*Scope: remove "Four-hour default vacuum interval". outOfScope: remove "digest limit" from the CPU caps. deferred: stays
empty. Constraint "At most 2 executor turns run at once" stays true. Rulings: add these.*

| Ruling (owner, 2026-12-25) | Replaces |
|---|---|
| D1: digests stay in the watch scheduler, process limit starts at 4 | round 2, rulings 5 and 7, for digests |
| D2: check VACUUM every 1 h, run only with enough free pages | round 2, ruling 1 |
| D3: VACUUM and repairs are deferred during a migration | "an active turn finishes first" |
| O5: #1046 merges only after the benchmark shows no client slowdown | D4 "merge after phase A" of the same day |
| O1: the four earlier commitments ship in this task | unchanged rulings of round 2 |
| D5: no ONNX thread limit until the benchmark | unchanged |
| D6: no three fast tries for jobs and migration | round 2, ruling 8, for these topics |
