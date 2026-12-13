# ADR-0172: The server persists its own runtime metrics

Date: 2026-12-13

Status: Accepted for 6.0.9.

## Context

A user reports high CPU and disk reads on an encrypted bank, and no profile from that machine exists. The
`System.Runtime` meter is exported only when OTLP is configured, so the bank holds no CPU, memory or I/O
history ([plan](../work/records/wip/2026-12-13-background-scheduler-plan.md)).

## Decision

On each metrics flush tick the server reads five `System.Runtime` instruments with a `MeterListener` and
saves them through the existing measurement buffer, under `__self_metrics__`. On Windows it adds the
`GetProcessIoCounters` totals, because .NET has no built-in instrument for process I/O.

- A second exporter or store was not chosen: the flusher already batches, retries and expires rows.
- Reading `Environment` and `GC` properties directly was not chosen: the built-in instruments give the same
  figures under names that other .NET tools use.

## Consequences

- About 5 rows each 30 s (9 on Windows), so about 14,000 to 26,000 rows a day. The retention job removes rows
  older than `metrics.retention-days` (default 28) for every project id, and cloud sync does not carry the
  `metrics` table.
- An idle server now commits one small transaction each flush interval, over a pooled connection, where it
  wrote nothing before. A longer flush interval lowers both the rate and the sample count.
- Counters are totals since start, so a rate needs two rows.
- An idle flush that holds only samples records no `metrics.flush` span.
