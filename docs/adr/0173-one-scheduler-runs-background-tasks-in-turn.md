# ADR-0173: One scheduler runs background tasks in turn

Date: 2026-12-13

Status: Accepted for 6.1.0.

## Context

The server runs several background services, each with its own timer or queue and nothing that orders them.
The owner wants one hosted service that runs them in a declared order, with a lag figure per task and load
that follows from the code ([plan](../work/records/wip/2026-12-13-background-scheduler-plan.md),
[spec](../features/execution-scheduler/execution-scheduler.feature)). No CPU profile from the affected machine
exists, so this decision is about order and visibility, not a proven CPU fix.

## Decision

`BackgroundScheduler` owns the clock. Each `IBackgroundTask` gives its name, order, interval, expected
duration and one `RunAsync` that returns the units still waiting.

- A task is first due one interval after start, so a restart never deletes or rewrites anything at once.
- Tasks that are due run one at a time, in order. A task that throws is logged and the next one runs.
- A task that reports waiting units is due again at once, unless the count did not fall.
- Time is measured and an overrun is logged. Nothing is cancelled except at host shutdown.
- Lag comes from the task's own result. The scheduler never counts rows to find work.

Services move one pull request at a time, all in 6.1.0. Sweep moves first. The heavy maintenance pass stays outside until lag figures
exist. The 15 s maintenance poll does not move before maintenance jobs have a single-flight guard.

The embed drain is a task with a signal (`ISignalledTask`): the scheduler waits for the clock or for the
embed pump, whichever is first, so a new write is embedded without waiting for an interval. The drain reports
the rows still to embed as its waiting count, without the abandoned ones; a pass that used its whole row budget
also signals itself again. Sweep, extraction and the poll leave nothing behind, so they report no lag. A shared limit for parallel
work inside a task waits for a task that runs work in parallel.

## Options not chosen

- **No scheduler, one shared lock that every service takes.** About ten lines per service, and it gives "one at
  a time". It gives no order, no lag figure and no single place to read the schedule. The owner asked for all
  three.
- **A request channel per task, filled by producers.** The database rows are already the durable record and the
  existing event pumps carry signals, so a second queue would add state that a restart loses.

## Consequences

- A long task delays every task after it. That is why the slow ones move last.
- Each moved service must keep its cadence and its tests.
- Embedding of a new write waits for a running sweep, extraction or poll turn to end.
