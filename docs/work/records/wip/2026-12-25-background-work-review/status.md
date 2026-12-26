# Status on 2026-12-25, 20:55 CET

- PR #1059 (phase A), head 78328a59: CI green. Merge into feature/execution-scheduler with a merge commit, not a squash.
- PR #1060 (b1, b2), head 559c816f: CI green. Merge after #1059. It contains phase A up to 8d6d1641.
- PR #1046: held until the benchmark. Draft title and text: pr1046-draft.md.
- Open in phase A: a-close-docs ac2 (no mutation table; the last doc fix has no second reader).
- Fix before #1046 merges: if the bank cannot open on a job turn, only Debug event 541 shows it and the job retries every 15 s (MaintenanceTurns.cs:123,169; found by reading).
- Low: a failed ledger stamp does not queue embed drains; optional JobRetryDelays and migrationPump constructor parameters.
- #1060 low, open: no failing non-shared file test in block 2; FileInsertTransactionTests.cs:78 busy_timeout does not bound the wait.
- Process: a4 and the deferral were proved by mutation after the code, not test-first.
- CI: build-slow sometimes hits its 20 minute limit (known hang). Not fixed.
- Not started: b3, b4-*, b5, b6 (1 h vacuum check), phase C, d1-d4, join, benchmark gate.
- Benchmark: campaign not run. Background load reached 37-46%, target 60%. Ramp, full run and 600 MB bank not verified.
- Ruled 2026-12-25 (owner): generator slip limit 25 ms. Run the campaign with --slip-ms 25.
- The task-graph step statuses were not updated; use this file.

## Update 2026-12-26, 03:40 CET

- Phase B is built and reviewed: #1060 (b1, b2), #1061 (b3, b5, bank-open and stamp fixes), #1062 (b4), #1063 (b6, 1 h vacuum check). CI green on all, and on #1059.
- Merge order: #1059 (merge commit), #1060, #1061 and #1062, then #1063. Retarget #1061, #1062, #1063 to feature/execution-scheduler before merging.
- The lines above about b3, b4, b5, b6 and the bank-open fault are out of date.
- Still open: a-close-docs ac2; phase C, d1-d4, join, benchmark campaign (--slip-ms 25).
- Known limits: case-only rename on a case-sensitive macOS volume; rows without a watch fingerprint under a re-made directory may stay (read, not tested); one unexplained LaneTests failure.
