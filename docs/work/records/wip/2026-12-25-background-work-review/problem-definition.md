# Problem definition: background work in the racmem server

## System

racmem (repository `ai-raccoon`) is a long-running .NET 10 MCP server that gives AI agents project
memory. It stores everything in one SQLite bank (WAL, one writer at a time, 5 s busy timeout,
optionally encrypted). Clients send interactive requests (search, add, update, delete). The server
also does work that no client waits for:

- file watching: many watched paths, change events, digests (read, chunk, store) and catch-up scans
- embedding of pending memory and code rows (local ONNX model)
- bank maintenance: repair jobs, model migration, reindex, retention, VACUUM, ANALYZE, WAL checkpoint
- sweep (degradation of old entries) and shared-tier extraction
- flushing buffered logs and metrics to the bank
- process watchdogs

In the analysed code each of these has its own trigger (timer, queue or event) and its own loop.
It runs on a developer machine that is also running builds, IDEs and agents. Banks of 1 to 3 GB exist.

## Problem

1. **Nothing coordinates the background work.** Independent loops can run at the same time and
   contend for CPU, disk and the single SQLite writer, against each other and against interactive
   requests. There is no global CPU or I/O budget; each limit is local (ONNX threads, watch
   concurrency 4 per project with no limit across projects, batch sizes, intervals).
2. **Resource use is high and hard to predict from the code.** A user reported about 1000 % CPU on a
   long-running server. The cause is **not proven**: no profile of that machine exists. Measured or
   read facts about the same code:
   - Each 15 s pending-row poll scans its whole table when the bank has planner statistics. One idle
     poll read about 449 MB on a 1.31 GB bank.
   - Every digest of a non-code file runs a full scan of `entries`; memory add, update and delete run
     a full-scan recompute.
   - VACUUM and ANALYZE run every 2 hours and rewrite the whole bank.
   - With a passphrase key, each bank open costs about 43 ms of CPU, and one changed file opens the
     bank about 7 times.
   - The same maintenance job runner can be entered by two callers at once with no guard.
3. **Backlog and delay are invisible.** It is not possible to say, per kind of work, how much is
   waiting, how late it is, or whether it failed and will be tried again.
4. **Load peaks are real.** A branch switch or a mass edit in several watched repositories produces
   thousands of file events while clients keep searching and writing.

## What a good outcome looks like

- Interactive requests stay fast and do not fail with a busy bank while background work runs.
- Background CPU and I/O are bounded, and the bound can be derived by reading the code.
- No kind of work is starved for an unbounded time. A changed file becomes searchable in a
  predictable time, also after a mass edit.
- Long operations (VACUUM, migration, reindex) do not stall unrelated urgent work without limit.
- Work is not silently lost: overflow, failure, shutdown and restart have defined results.
- Memory held by queues and buffers is bounded.
- Backlog, lag, failures and drops are observable per kind of work.

## Constraints

- One process, one SQLite bank, one writer at a time. No external services or brokers.
- Cross-platform (macOS, Linux, Windows). Long native calls (SQLite statements, ONNX runs) are not
  interrupted today: cancelling a command object does nothing.
- MCP tool behaviour seen by clients stays compatible.
- Behaviour must be testable without real waiting (injected `TimeProvider`).
- Prefer the simplest shape that meets the outcome.

## Not in scope

Search ranking quality, the storage schema beyond what the work needs, cloud sync.
