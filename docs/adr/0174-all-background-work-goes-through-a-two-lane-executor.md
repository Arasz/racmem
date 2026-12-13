# ADR-0174: All background work goes through a two-lane executor

Date: 2026-12-13

Status: Proposed for 6.1.0. It waits for the owner's read. It supersedes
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
The most important ruling: all background work goes through the executor.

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

A lane takes one request from each topic that is not empty, in the declared order, then starts again. So many
digests cannot starve the sweep.

**A turn has a unit limit.** When rows remain after a full batch, the task puts a new request in its topic.
"Full" means rows *selected*, not rows that succeeded.

**Priority.** A priority request names its rows, because a wake-up alone would still embed the oldest rows
first. Direct `add_memory` and ingest writes are priority. File-watch and re-index work is not.

**Failures.** A request carries a failure count. A failed turn puts it back with the count plus 1, and the
third failure drops it. The database rows stay the durable record, so a later trigger can send a new request.
The limit of 3 embed attempts for each row stays.

**Lag.** A topic lags while it is not empty. The drain also records a number: the rows waiting when it went
from idle to busy, minus the rows processed since, never below 0.

**Maintenance.** Vacuum, retention and repairs are requests like all others, one job in each turn. The 15 s
poll and the heavy pass stop being separate runners. The vacuum interval changes from 2 hours to 4 hours.

**Outside the executor: the watchdogs.** They must run when a lane is blocked.

**The rule is a test.** An architecture test fails when `src` starts a background loop, timer or task outside
an approved list.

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
- Lane 1 pauses while `VACUUM` runs. The busy timeout is 5 seconds, so writes would fail during a long vacuum.
  Writes from requests in the foreground can still fail then, as they can today.
- Logs can be lost while lane 2 is blocked for a long time. The log buffer default rises to 16,384.
- Foreground calls are not background work: search embeds its query and `add_memory` embeds its first chunk on
  the request's own thread, as today.
- "At most 2 tasks" does not bound CPU inside one task. Without CUDA, ONNX can use all cores.
- The exact CPU cause on the affected machine is still not measured.
