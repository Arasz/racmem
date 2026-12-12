# ADR-0170: The pending-row polls name their index

Date: 2026-12-12

Status: Accepted for 6.0.7.

## Context

`PendingEmbedJob` and `CodeReindexJob` ask every 15 s whether a row waits for an embedding. After
`ANALYZE` on a bank with no pending row, SQLite's statistics say that one `embed_state` value covers the
whole table, so the planner scans it. `embed_state` sits after `value`, so the scan also reads every
overflow page. On a 1.31 GB bank one idle poll read about 449 MB
([research](../work/records/wip/2026-12-12-read-io-and-cpu-load-research.md)).

## Decision

`HasPendingEmbed` and `HasPendingCodeEmbed` use `INDEXED BY` on the `embed_state` index.

- A partial index on pending rows was not chosen: it needs a schema change, and it was not tested.
- Removing `ANALYZE` was not chosen: other queries use the statistics.

## Consequences

- An idle poll reads a few index pages.
- `INDEXED BY` makes a missing index an error instead of a scan. The schema DDL creates both indexes.
- Other full scans named in the research are not changed here.
