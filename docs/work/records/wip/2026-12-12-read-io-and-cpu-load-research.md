# Research: disk reads and CPU load of a long-running racmem server

**Date:** 2026-12-12
**Question:** Which code reads the bank or files, how much does each reader cost over 8 hours on a 3 GB encrypted bank on Windows, and what can drive about 1000 % CPU during a mass edit?

No log, trace or bank from the affected machine was available. "Local" below means the maintainer's
Apple M4 and its own bank (`~/.ai-raccoon/memory.db`, 1.31 GB main file, **not encrypted**,
SQLite 3.55.0 (Python) for plans and 3.54.0 (`/usr/bin/sqlite3`) for page counts, SQLite3MC 3.54.1 for the engine check).

Chart inputs (assumptions, not observations): 3 GB bank, 8 h, a code engine and a memory engine
configured, 500 edited Markdown files, 425 searches, 30 memory writes.

```chart:bars
title: GB read in 8 h (assumed inputs above)
code pending poll: 1410
memory pending poll: 570
search queries: 370
markdown digests (500 edits): 150
vacuum + analyze: 36
wal checkpoint: 25
memory writes: 10
watch heal + reconcile: 1
```

## Findings

### F1 — Both 15-second pending-row polls scan their whole table on a bank that has planner statistics [MEASURED]

`HasPendingEmbed` and `HasPendingCodeEmbed` run `SCAN entries` and `SCAN code_entries`, although
`idx_entries_embed_state` and `idx_code_entries_embed_state` exist. Without `sqlite_stat1` the same
statements use the index. With the bank's statistics they scan. The statistics say that one
`embed_state` value covers every row, which is the normal state of an idle bank. `ANALYZE` runs in
`VacuumJob` every 2 hours, so the behaviour can start after some uptime.

**Evidence:** `EXPLAIN QUERY PLAN` on a schema-only copy, with and without the bank's
`sqlite_stat1` rows, in `SQLite3MC.PCLRaw.bundle` 2.7.1 (SQLite 3.54.1), local M4. Callers:
`src/AiRaccoon.Infrastructure/Maintenance/BankMaintenanceHostedService.cs:135-145`,
`src/AiRaccoon.Infrastructure/Embedding/CodeEmbedder.cs:154-164` (returns before the scan when no code model is set), `PendingEmbedJob.cs:29-39` (same gate on the memory provider), `src/AiRaccoon.Infrastructure/Sqlite/MemorySql.cs:322,393`.

### F2 — One idle poll reads about 449 MB on the local 1.31 GB bank [MEASURED]

78,125 pages for `code_entries` and 31,558 pages for `entries`, 4 KB each. `embed_state` sits after
`value` in both tables, so the scan also walks the overflow chains. Forcing the index costs 1,719 VM
steps and 0.4 ms instead of 227,918 and 61 ms. At 1,920 polls in 8 hours this is 0.86 TB of SQLite
page reads from an idle server.

**Evidence:** `.stats on` in `/usr/bin/sqlite3 -readonly` ("Page cache misses"); `dbstat` page counts;
local bank, 22,470 memory rows and 75,400 code rows.

### F3 — On a 3 GB bank the two polls are about 2 TB in 8 hours [INFERRED]

From F2, scaled by 3 GB / 1.31 GB. The code poll (1.4 TB) exists only with a code engine configured;
without one the total is about 0.6 TB. It assumes the affected bank has the same mix of tables. A
code-heavy bank reads more.

### F4 — A keyword search with a long OR query reads about 160 MB; vector legs can add up to 440 MB [MEASURED]

FTS with a 12-term OR query: 9,639 pages on `entries_fts` + `entries`, 29,732 on `code_fts` +
`code_entries`. The vector upper bound is the size of `vec_entries`, `vec_code` and `vec_structure`
chunks (436 MB); vec0 reads only the matching partitions, so this bound was not measured.

**Evidence:** `.stats on` as in F2; `dbstat`. Local mean FTS leg time from `metrics` is 533 ms over
7,666 searches. Only the FTS page counts are measured.

### F5 — The local server saw 17.6 searches per active hour and at most 1,007 in one 8-hour window [MEASURED]

Hooks that query memory before each shell command raise this rate. The affected machine's rate is
not known. At the local rates and F4 cost, searches are 0.05 to 1.4 TB in 8 hours at 3 GB.

**Evidence:** `select ... from metrics where name='query'` bucketed by hour and by 8 hours.

### F6 — Every digest of a non-code file runs one full scan of `entries` [MEASURED]

`SelectCitingRows` filters on `source_file` alone, and no index leads with `source_file`: 31,503
pages (129 MB) locally, about 300 MB at 3 GB. 500 edited Markdown files cost about 150 GB.

**Evidence:** `.stats on` on the statement; `src/AiRaccoon.Infrastructure/Ingestion/FileIngestor.cs:43-47,345`.

### F7 — Memory add, update and delete run a full-scan chunk-column recompute [MEASURED]

`RecomputeChunkColumnsForContext` and `CompactChunkColumnsAfterDelete` plan as `SCAN entries`. They
run per tool call (`WriteAsync`, `AddContentAsync`, `DeleteCoreAsync`), not per watched file.

**Evidence:** `EXPLAIN QUERY PLAN` over 151 compiled SQL constants;
`SqliteMemoryStore.cs:118,342`, `SqliteMemoryStore.Deletes.cs:148`.

### F8 — VACUUM and ANALYZE run every 2 hours and rewrite the whole bank [READ]

A VACUUM reads the bank, writes a temporary copy and writes it back through the WAL.

**Evidence:** `src/AiRaccoon.Infrastructure/Maintenance/MaintenanceJobs.cs:22,38-76`.

### F9 — VACUUM, checkpoint, retention and heal together are below 100 GB in 8 hours [INFERRED]

From F8 (about 3 passes over 3 GB, 4 times), an hourly checkpoint of a WAL not larger than the bank,
and `watch_files` at 2.5 MB read by the 5-minute heal. None was measured under load.

### F10 — 6.0.4 stops the digest from reading unchanged files; it does not change the polls [READ]

ADR-0168 records an earlier server with 600–800 % CPU and 3.4 TB of reads. Its fix compares length
and write time before reading a file. The polls in F1 are unchanged on `main` (6.0.5). The version on
the affected machine is not known.

**Evidence:** `docs/adr/0168-bank-busy-is-transient-and-an-unchanged-file-is-not-read.md`,
`docs/changelog/6.0.4-busy-retry-and-no-read.md`, `git log` `eae703b9`.

### F11 — Encryption multiplies the CPU cost of a page read by about 6.5 [MEASURED]

A 411 MB full scan took 73 ms plain, 459 ms with a passphrase key and 488 ms with a raw key: about
0.95 ms of extra CPU per MB. A new physical connection cost 15.6 ms (passphrase) against 0.8 ms (raw
key). This is a synthetic database on an M4, not the affected bank and not Windows x64.

**Evidence:** `dotnet run` file app, SQLite3MC 2.7.1, `cipher=chacha20`, 100,000 rows, 5 scans.

### F12 — A passphrase key adds a PBKDF2 key check to every bank open [READ]

`EnsureKeyCheck` runs after each open. ADR-0111 records about 43 ms per PBKDF2-SHA256 call of
256,000 iterations on an M-series Mac. A raw `x'…'` key (Bitwarden, 1Password) skips it.

**Evidence:** `SqliteConnectionFactory.cs:360-393,440`; `docs/adr/0111-*.md:56-71`;
`KeyCheckSidecar.cs:12`.

### F13 — Encryption does not change how many bytes the server reads [INFERRED]

The cipher works page by page with the same page count, and no `mmap_size` or `cache_size` pragma is
set. From `SqliteConnectionFactory.cs:550-580` and F2.

### F14 — The Windows I/O counter includes reads that the file cache serves [INFERRED]

`IO_COUNTERS.ReadTransferCount` accounts for all I/O operations of the process. So 4 TB means bytes
requested by the process, not bytes read from the disk.

### F15 — The server has no global CPU or I/O budget [READ]

Limits are local: ONNX intra-op threads `max(1, cores/2)` per session, watch concurrency 4 per
project, one embed drain consumer with 128 rows per run in batches of 32, maintenance interval
clocks, and a 5 s SQLite busy timeout. Server GC is on. Nothing adds these up.

**Evidence:** `EmbeddingService.cs:363-397`, `WatchScheduler.cs:90-110`, `WatchConfig.cs:25`,
`BankMaintenanceConfigKeys.cs:38-54`, `bin/Release/net11.0/osx-arm64/*.runtimeconfig.json`
(`System.GC.Server: true`).

### F17 — With a passphrase key, one changed file costs about 0.3 CPU-seconds in key checks [INFERRED]

A changed file opens the bank about 7 times: `IsMigratedAsync` (not cached), fingerprint read, claim,
release, replace, file stamp, last-change stamp. An unchanged file opens it about 4 times. At 43 ms
per open (F12), 1,000 changed files are about 300 CPU-seconds. Digests run 4 at a time per project,
with no limit across projects, so three busy projects could hold about 12 cores on key checks. A raw
key pays nothing. Reasoned from the call sites (`SqliteProjectIdsMigrationGate.cs:15-23`,
`WatchStore.cs:205-305`, `SqliteMemoryStore.Replace.cs:62-95`, `WatchDigestExecutor.cs:41-282`), F12
and F15. Not measured, and not on Windows.

### F16 — The 1000 % CPU has three candidates that can use 10 cores at once [UNVERIFIED]

Candidate A: the CUDA session is not active and the CPU session runs, with intra-op spinning on;
memory and code engines each have a session. Candidate B: Server GC under heavy allocation on all
cores. Candidate C: passphrase key checks during a mass edit on three or more watched projects (F17).
Without a passphrase key, watch digests (4 per project), one drain and searches alone are unlikely to reach 10 cores. No profile from the
affected machine exists.

## Facts from the owner, added after the findings

- A code engine is configured, so both polls in F1 run on this machine and F3 applies.
- CUDA is active, checked at run time. Candidate A of F16 is out.
- The key is in 1Password. That source derives a raw `x'…'` key
  (`OnePasswordEncryptionKeyProvider`), so F17 does not apply if `racmem encryption show` reports
  `1password`. A passphrase injected through the environment would still apply.
- 16 logical cores; at most 3 of about 20 projects active. That is 12 concurrent digests, which could
  reach the observed 10 cores (with Server GC, candidate B). Not measured.

6.0.7 (ADR-0170) fixes the polls in F1. It does not change the scans in F6 and F7. The citing-row scan
of F6 runs before the write transaction opens (`SqliteMemoryStore.Replace.cs`, `IngestFileAsync`, then
`BeginTransaction`), so up to 12 of them can run at once during a mass edit. That is a plausible CPU
source (F6 with F11). Inferred, not measured.

## Still open

- The split of the 4 TB on the affected machine. The polls explain about 2 TB (F3). Search rate and
  number of edited files decide the rest. `procmon` or the server's metrics over 1 hour settle it.
- The CPU cause (F16): digest parallelism or Server GC. Take `dotnet-trace` or per-thread CPU during a mass edit.
- The affected version (F10), and whether a code engine is configured (F1).
- 15 of 166 compiled SQL constants did not prepare in the probe and have no plan.
- Reads of the extraction pass (30 min), sweep (24 h) and cloud sync were not measured.
- Windows x64 cipher throughput and PBKDF2 time.
- The local WAL was 1.28 GB during this work. Why it was not truncated was not examined.
