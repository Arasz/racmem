# ADR-0174: All background work goes through a two-lane executor

Date: 2026-12-13

Status: Accepted for 6.1.0. It supersedes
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

**Two lanes, so at most 2 background tasks run at once.**

| Lane | Requests, in this order |
|---|---|
| 1, embedding | priority embed, backlog embed, model migration |
| 2, everything else | log flush, metrics flush, maintenance job, watch digest, folder scan, sweep, extraction |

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

**Lag.** A topic lags while it is not empty. The drain also records a number: the rows waiting when it went
from idle to busy, minus the rows processed since, never below 0.

**Maintenance.** Vacuum, retention and repairs are requests like all others, one job in each turn. The 15 s
poll and the heavy pass stop being separate runners. The default vacuum interval changes from 2 hours to
4 hours. An explicit `maintenance.vacuum-interval-days` setting still takes precedence.

**Vacuum handoff.** When lane 2 takes a vacuum job, it closes lane 1 admission atomically with respect to the
start of any lane 1 turn. An active turn finishes first. Lane 2 waits without holding a SQLite transaction
or lock that the active turn needs. Queued work stays queued. Use this handoff for both the regular vacuum
and one-off vector-table reclaim, and preserve the existing post-vacuum maintenance. Reopen admission
when the job exits, including on failure or cancellation.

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
(`RewritesEntries`) therefore closes lane 1 for its whole run. Background embedding stops until the job ends.

## Options not chosen

- **One serial scheduler with its own clock (ADR-0173).** A long job blocks all others, and much background
  work stays outside it.
- **Take the 15 s poll out of the scheduler again.** It contradicts the ruling that all work goes through.
- **One executor for all requests.** A long vacuum or migration would stop model work too.
- **Two equal executors on one queue.** It needs an extra guard so that only one of them calls the model.
- **CPU limits** (digest limit, ONNX thread cap, GC mode). Not needed for now with at most 2 tasks.

## Consequences

- Indexing after a mass edit takes longer, because digests run one at a time. The owner accepts delays.
- A repair that a user asks for waits for its turn in lane 2.
- Vacuum can delay both lanes. Foreground writes can still hit the existing 5-second SQLite busy timeout.
- Long lane 2 turns and failed log writes can still cause drops. A full buffer may retain roughly 30–100 MB
  based on an estimated 2–6 KB per record. Measure retained heap and catch-up time with representative logs.
- Search embeds its query and `add_memory` embeds its first chunk on the foreground request path, as today.
  The two-task limit counts executor turns. Foreground requests and model worker threads can still add CPU load.
- `cloud_sync` runs only when a tool call asks for it, on the request path. It does not go through the executor.
- The exact CPU cause on the affected machine is still not measured.
