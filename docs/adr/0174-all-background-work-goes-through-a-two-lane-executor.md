# ADR-0174: All background work goes through a two-lane executor

Date: 2026-12-13

Status: Accepted, for release 6.3.0. Amended 2026-12-14 and 2026-12-25. Parts of the decision are not built; see
"What is built". It supersedes
[ADR-0173](0173-one-scheduler-runs-background-tasks-in-turn.md), which describes the code as it is on
`feature/execution-scheduler` today.

## Context

A review of the ADR-0173 code found these faults:

- The 15 s poll runs every maintenance job inside the serial scheduler, so a `VACUUM` blocks the embed drain.
- A queued signal can miss the next round when a timer is already due.
- The drain counts its whole backlog after every turn.
- The lag gauge never returns to 0.
- File-watch digests, the heavy maintenance pass and the flushers run outside the scheduler.

The owner then ruled on the shape ([plan](../work/records/wip/2026-12-13-background-scheduler-plan.md), round 2).
All background work goes through the executor. The
[design review follow-up](../work/records/wip/2026-12-13-background-scheduler-design-review.md)
explains the refinements to this proposal.

## Decision

**Triggers request, the executor runs.** A trigger is a timer, a file event, a store write or a tool call. It
only puts an execution request in a topic. It does no work itself. Timers own their own cadence, so the
executor has no clock.

**Each request type has its own topic** (`IEventPump<TRequest>`). There is no dictionary of channels. A class
can send only the request types whose topic it receives.

**Two lanes. Each runs one turn at a time.** (See the amendment 2026-12-25, items 2 and 8.)

| Lane | Requests, in this order |
|---|---|
| 1, embedding | priority embed, backlog embed, model migration |
| 2, everything else | log flush, metrics flush, maintenance job, sweep, extraction |

A lane visits each topic in order, takes at most one request per visit, and skips empty topics. It advances
after each turn, even when that turn queues more work. This gives sweep and extraction a visit in every round
while they have work. A long turn still delays the rest of the round.

**A turn has a unit limit.** When rows remain after a full batch, the task puts a new request in its topic.
A full batch is measured by rows selected. Sweep examines at most 128 project entry rows and deletes
at most 128 actual entry rows in a turn, including work for a manual cleanup. Each turn handles one project
on one connection. Page by entry ID and carry the last examined ID forward after a successful turn, even if
the page yields no deletions. Use an upper ID bound per project pass so new writes cannot extend that pass
indefinitely. Check shared protection against the page without loading the shared context. Preserve TTL,
rating, scope, access and dry-run rules. Delete only selected row IDs and retain the existing tombstone
behavior in the same transaction. Use durable rows to start a new pass after restart.

**Priority.** A priority request names its rows, because a wake-up alone would still embed the oldest rows
first. Direct `add_memory` and ingest writes request priority for their pending rows. File-watch and re-index
work stays on the backlog topic. The next priority visit handles a pending priority request before the
backlog visit in that round. A request larger than the turn limit continues in later rounds.

**Failures.** A failed turn puts the request back with its failure count incremented. For coalesced work,
keep the highest count even if another trigger arrives while the turn is active. After a third failure, drop
the retry and any pending duplicate for that request. A later trigger can start a new request from the
durable rows. The limit of 3 embed attempts for each row stays.
The amendment 2026-12-25, item 5, replaces this paragraph for jobs and the migration.

**Lag.** A topic lags while it is not empty. The drain also records a number: the rows waiting when it went
from idle to busy, minus the rows processed since, never below 0.

**Maintenance.** Vacuum, retention and repairs are requests like all others, one job in each turn. The 15 s
poll and the heavy pass stop being separate runners. The default vacuum interval changes from 2 hours to
4 hours. An explicit `maintenance.vacuum-interval-days` setting still takes precedence.
The amendment 2026-12-25, item 6, replaces the default.

**Vacuum handoff.** When lane 2 takes a vacuum job, it closes lane 1 admission atomically with respect to the
start of any lane 1 turn. An active turn finishes first. Lane 2 waits without holding a SQLite transaction
or lock that the active turn needs. Queued work stays queued. Use this handoff for both the regular vacuum
and one-off vector-table reclaim, and preserve the existing post-vacuum maintenance. Reopen admission
when the job exits, including on failure or cancellation.
The amendment 2026-12-25, item 3, changes this for a migration turn.

**Tools that return a result.** A scheduled tool operation submits a request and awaits its result on the
request path. Each call retains its own completion, result and cancellation. The lane runs one turn and
queues any continuation before advancing. The caller receives the existing result after the final turn.
Queue refusal, terminal failure, cancellation and shutdown settle the caller with an error or cancellation.
When a caller cancels, stop its remaining turns and preserve any committed changes.

**Flushes.** A log flush takes at most the existing 2,000 rows per turn. If rows remain after a batch is
persisted, request another turn and advance to the next topic. The buffer defaults to 16,384 entries.
Operators can lower it with `logs.buffer-capacity.global`. When the writer is available after a blocked
turn, a burst of 10,000 test records queued into an empty buffer must all reach storage without drops.
Keep the existing dropped-record accounting for overflow and failed writes.

**Outside the executor.** Watchdogs run while a lane is blocked. The watch event source and cadence timers
submit requests. The final log flush follows the shutdown checkpoint and stays outside the executor. Stop regular flush admission
before the final bounded attempt. Within the host shutdown budget, wait for an active regular flush to give
up ownership of the sink. If it still owns the sink at the deadline, record the skipped attempt and
finish shutdown.

**The rule is a test.** An architecture test fails when `src` starts a background loop, timer or task outside
the approved executor, trigger and exception list.

**Amendment 2026-12-14: flushes.** One lifecycle service runs the last flushes after every hosted service
stopped: logs first, then metrics, because the log flush still records its loss count. This replaces the
registration order that did the same before. A metrics turn takes at most 5,000 rows. The two flush topics record
no lag figure: the row would sit in the buffer, so an idle server would write on every tick.

**Amendment 2026-12-14: repairs use the same handoff.** A model migration on lane 1 rechunks entry rows. A
repair job that rewrites those rows can restore old content if both run at once. Each such job
(`NeedsEmbeddingLaneClosed`, first named `RewritesEntries`) therefore closes lane 1 for its whole run. Background embedding stops until the job ends.

**Amendment 2026-12-25: digests stay in the watch scheduler, upkeep yields to a migration, and VACUUM needs free pages.**

#### Context

Three reviews of PR #1046 compared the built code with this record
([synthesis](../work/records/wip/2026-12-25-background-work-review/synthesis-plan.md)). They found:

- Digests never moved to lane 2. Their limit is 4 for each project (16 at most), with no limit for the process.
- A job that closes lane 1 waits without a limit for a migration turn. Log and metrics flushes then stop too.
- A failing job runs three times in each 15 s check. The runner it replaced ran it once.
- The lag figure is written after each turn, so an idle server writes to the bank.
- VACUUM runs by time only, also when it can free nothing.

The cause of the reported 1000 % CPU use is still not proven. This amendment does not claim to fix it.

#### Paragraphs this replaces

| Paragraph or ruling above | Replaced by |
|---|---|
| Lane table (lane 2 row, lane 1 order); round 2 rulings 5 and 7 for digests | items 1, 2 and 8 (D1) |
| Failures; round 2 ruling 8 for jobs and migration | item 5 (D6) |
| Maintenance (4-hour default); round 2 ruling 1 | item 6 (D2) |
| Vacuum handoff ("An active turn finishes first"); repairs amendment 2026-12-14 | item 3 (D3) |
| "Options not chosen": the digest limit among the CPU limits | item 1 |
| "Consequences": "digests run one at a time" after a mass edit | items 1 and 2 |

#### Decision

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

#### What is built


| Part | State on 2026-12-25 |
|---|---|
| Two lanes, coalesced requests, VACUUM handoff, flushes on lane 2 | built |
| Decision items 3 (deferral), 4, 5, and lag on change | built (slice S2) |
| Item 8, order | built (slice S2), without priority embed (slice S8) |
| Items 1, 2 | planned, slice S4 |
| Item 9; the pending-embed drain takes projects in turn | built (slice S5) |
| Items 6, 7 | planned, slice S5 |
| Status, failure reports, item 11 | planned, slice S6 |
| Items 12, 13 | planned, slice S7 |
| Priority embed topic; 128-row sweep pages; limited extraction read; tool completion contract | planned, slice S8 |

#### Alternatives considered

- **Digests on lane 2.** The bound is easier to state, but a changed file waits behind VACUUM, repairs and sweep.
- **Digests enter the lane admission.** This stops all digests during each repair. A busy digest is queued again instead.
- **A third lane for flushes.** Not needed when no job waits for a migration. The benchmark decides.
- **Slice the migration first.** Correct in the end, but riskier than the deferral, which removes the stall alone.
- **"10 % or 64 MB".** It rewrites a 3 GB bank to regain 2 %.
- **No executor, only small fixes to the old services.** Less code, but it removes tested work. It is the fallback if
  the benchmark shows no gain.

#### Consequences

- Positive: the number of background tasks can be read from the code. A migration cannot stop the flushes. A compact
  bank is never rewritten. An idle server does not write lag rows.
- Negative: a mass edit in many projects is indexed with fewer parallel digests. Cheaper digests (one key check for
  each process, one insert transaction for each file) must ship first. VACUUM and repairs can wait for a whole
  migration. A bank with free pages under the limit keeps them. After an error, a job can wait up to 1 h.
- Neutral: the values 4, 10 %, 64 MB and 24 h are starting points; the load benchmark can change them. The file does
  not get smaller at once after a large delete, but SQLite uses the free pages again.

## Options not chosen

- **One serial scheduler with its own clock (ADR-0173).** A long job blocks all others, and much background
  work stays outside it.
- **Take the 15 s poll out of the scheduler again.** It contradicts the ruling that all work goes through.
- **One executor for all requests.** A long vacuum or migration would stop model work too.
- **Two equal executors on one queue.** It needs an extra guard so that only one of them calls the model.
- **CPU limits** (ONNX thread cap, GC mode). Not needed for now.

## Consequences

- Indexing after a mass edit takes longer, because at most 4 digests run at once (planned, slice S4). The owner accepts delays.
- A repair that a user asks for waits for its turn in lane 2.
- Vacuum can delay both lanes. Foreground writes can still hit the existing 5-second SQLite busy timeout.
- Long lane 2 turns and failed log writes can still cause drops. A full buffer may retain roughly 30–100 MB
  based on an estimated 2–6 KB per record. Measure retained heap and catch-up time with representative logs.
- Search embeds its query and `add_memory` embeds its first chunk on the foreground request path, as today.
  The two-task limit counts executor turns. Foreground requests and model worker threads can still add CPU load.
- `cloud_sync` runs only when a tool call asks for it, on the request path. It does not go through the executor.
- The exact CPU cause on the affected machine is still not measured.
