# ADR-0171: The source-file lookup has its own index

Date: 2026-12-13

Status: Accepted for 6.0.8.

## Context

A digest of a non-code file looks up the rows that cite it (`SelectCitingRows`), and each memory write
renumbers the chunks of one source file (`RecomputeChunkColumnsForContext`). Both filter on `source_file`,
and no index led with it, so both scanned `entries`. On an encrypted bank each scanned page is also
decrypted ([research](../work/records/wip/2026-12-12-read-io-and-cpu-load-research.md)).

## Decision

A partial index `idx_entries_source_file ON entries(source_file) WHERE source_file IS NOT NULL`. It is part
of the schema DDL, so existing banks get it on their next open, and of the table-rebuild step that recreates
the indexes.

- A full index was not chosen: rows without a source file are never looked up this way.

## Consequences

- One extra index entry is written for each row that has a source file.
- The first open of a large bank builds the index once.
