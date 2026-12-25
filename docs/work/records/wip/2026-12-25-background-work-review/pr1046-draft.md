Title: feat: one executor runs most background work (6.3.0)

Embedding, model migration, maintenance, sweep, extraction and the log and metrics flushes run on a two-lane
executor. Each lane runs one turn at a time. File-watch digests and folder scans still run outside it.

- A failed maintenance job or migration waits before its next try (15 s, doubling, up to 1 h; migration 5 min).
- A job that needs the embedding lane closed is deferred while a model migration runs.
- A migration starts when it is committed; a running drain cannot write a vector for the old engine.
- Lag rows are written only on change. Flushes go first on the second lane.

Decision: ADR-0174 (amended 2026-12-25; parts are planned, see "What is built").
Merge gate: the benchmark against 6.2.0 must show no slower client requests.

🤖 Generated with [Claude Code](https://claude.com/claude-code)

https://claude.ai/code/session_01KZAYkhLH4No7AAKM1ZUocX
