# Review of task-plan.json and adr-draft.md

Paths are relative to the worktree `air-executor-review-improvements-apply`. `INF` = `src/AiRaccoon.Infrastructure`.
No build and no test was run.

## Coverage: this review is PARTIAL

A tool proxy cut long outputs, and its retrieval limit was then reached. These parts were NOT read:

- `a-record-decisions`, `a2-lag-on-change`, `a-lane-order`: instructions and criteria.
- `a3-defer-closers`: instructions, ac1, ac2. This is the most delicate step of phase A.
- `a4-failure-delay`: ac1, ac2, ac4. `a3-migration-start`: criteria. `a-close-docs`: instructions, ac1.
- `b1` and `b2`: criteria (`b2`: also instructions). `b4-digest-limit`: all. `b4-busy-requeue`: instructions.
- `b5`: ac1. `b6-vacuum-gate`: instructions, ac1 to ac3.
- `c4`: all. `c5-lane-restart`: instructions, ac1. `c5-direct-embed-signal`: criteria. `c1-work-status`: instructions.
- `c2`: criteria. `c3`: all. `join-integration`: instructions, ac1.
- `synthesis-plan.md` lines 260-355 (sections 6 to 8, with the text of D1 to D6 and H1 to H10).

Items marked CHECK depend on an unread part. A second reviewer must read `a3-defer-closers`, `b4-digest-limit`,
`b6-vacuum-gate` and `c3-shutdown` before those steps start.

What was checked over all 24 steps by script: no two steps that can run in parallel list the same file.

## MUST

### M1. The merge gate and the re-measurement have no step
- Evidence: the synthesis merge gate (line 195) is "A1 to A5 are done, and the PR arm is not worse than 6.2.0 in H4, H5,
  H7 and H8". Line 235: "Measure again after B4, before C2 and C4". None of the 24 step ids is a benchmark. The plan
  says that the benchmark "runs after this step [join] by owner ruling". That ruling is not in the synthesis rulings
  (lines 362-367), nor in the task brief.
- Effect: C2 and C4 are built before the figures that justify them. ADR text such as "the benchmark decides" has no owner.
- Change: ask the owner for the source of that ruling. If it is confirmed, quote it in `task_context`. If not, add
  `bench-after-a` (after `a-close-docs`; gates the merge of #1046) and `bench-after-b4` (after `b4-busy-requeue` and
  `b4-one-scan`; `c4-watch-memory` and `c2-sliced-migration` depend on it).

### M2. A drain that is already running can leave old-engine vectors, and the step only reports it
- Evidence: `MarkEmbedded` (`INF/Sqlite/MemorySql.cs:335-337`) ends in `WHERE id = @id`, with no state or engine guard.
  A migration can commit from the settings endpoint (`src/AiRaccoon/Settings/SettingsEndpoint.cs:150`) while a drain turn
  runs. The commit marks rows `pending`; the old turn then writes the old vector and marks them `embedded`. The
  migration does not select them again. The planned EXISTS check runs only at the start of the batch.
- The step says "report it to the coordinator before you widen the step". The hole is visible in the SQL now.
- Change in `a3-migration-start`: put the guard in scope. Write the vector only if the engine setting is still the engine
  that made it, as `MarkCodeEmbedded` does (`MemorySql.cs:427-430`). A failed attempt needs the same guard. Add
  `INF/Sqlite/MemorySql.cs` to `files` if absent. New criterion: stop a drain after the model call, commit a
  migration to another engine, release the drain; at the end each vector is from the new engine and all attempts are 0.
  Seen failing: remove the guard.

### M3. "Check each hour" needs its own timer state (CHECK in b6)
- Evidence: `IsDue` (`INF/Maintenance/MaintenanceJobRunner.cs:198-209`) is true with no ledger row, and stays true once the
  interval has passed. ADR item 6 says "A check that declines writes nothing". Without a stamp the job is due again at
  the next 15 s check: 240 checks each hour, not 1, each one a request that can close lane 1.
- `b6` ac4 (at most 1 statistics commit in 24 h) stays green in that state, because it counts commits, not checks.
- Change in `b6-vacuum-gate`: keep the time of the last check in memory, decide before the lane closes, and add a
  criterion: 24 h of fake time on a compact bank gives 24 checks (25 with the one at start), 0 VACUUM and 0 closed-lane
  periods. Seen failing: remove the in-memory time.

### M4. O5 reverses an accepted ruling by default
- Evidence: D4 is accepted; ADR draft section 5 records it as "#1046 may merge after phase A, with corrected claims". The
  plan default for O5 is "hold".
- The plan names a real problem: the repository deletes the head branch at merge, so later slices lose their base.
- Change: ask O5 before S2 lands. State the two consequences: merge at S2 and then retarget S3 to S7, or hold and
  record that D4 is replaced. Do not leave it as a silent default.

## SHOULD

### S1. The ADR status table has no owner in the slices
- Evidence: the ADR draft says "Update this table in each slice". Only `a1`, `a-record-decisions` and `join-integration` list
  ADR-0174. `a-close-docs` does not, but its ac2 needs true claims at S2, the point where #1046 may merge.
- Change: add ADR-0174 and `spec.json` to `files` of `a-close-docs`, `b4-busy-requeue`, `b6-vacuum-gate`, `c1-work-status` and
  `c3-shutdown`. Or drop "in each slice", keep `a-close-docs` and the join only.

### S2. S3 and S4 have no changelog owner
- Evidence: the owners are `a-close-docs` (S2), `b6` (S5), `c1-work-status` (S6) and `c3` (S7). S4 changes behaviour that
  users see: the digest limit, busy requeue and one scan.
- Change: make `b2-one-insert-transaction` the owner for S3 and `b4-busy-requeue` for S4, or state that `b6` writes the S3
  and S4 lines.

### S3. `c5-direct-embed-signal` breaks the shared-file rule
- Evidence: it lists `logging-event-ids.md`, but the rule gives that file only to the changelog owner of the slice
  (`c1-work-status` in S6). They run in series, so this is a rule conflict, not a merge conflict.
- Change: remove the file from the step, or name the step as an exception.

### S4. Parallel lanes can take the same log event id
- Evidence: `src` uses 541 to 546, and the plan says only "547 and higher". Each lane sees 547 as free. The id test
  then fails after the merge, not in the lane.
- Change: give each step that adds events a fixed range in `task_context`, for example S2 547-549, S4 550-554, S5 555-559,
  S6 560-564, S7 565-569. Check that the ranges are free on `main` after `a1`.

### S5. Review criteria do not have a result that can be checked
- Evidence: the last criterion of S3 to S6 is "review-tests ...; no open finding". It passes if nobody runs a mutation.
- Change: require as evidence a table with one row for each criterion of the slice: mutation, test, red output, green output.

### S6. The failure-delay bound needs a lower limit (CHECK in a4 ac1)
- Evidence: the synthesis criterion is "at most 9 times in its first hour". A job that never runs again also passes.
- Calculation: 15 s, doubled each time, gives runs at 0, 15, 45, 105, 225, 465, 945 and 1905 s, so 8 runs.
- Change: assert the exact run times in fake time, rounded up to the 15 s check, and that the delay stops at 1 h.

### S7. `PRAGMA optimize` is a new decision
- Evidence: the synthesis says for B6 "Otherwise refresh statistics only" (line 211). ADR item 7 changes this to `PRAGMA
  optimize`, at most once in 24 h. That command can decide to do nothing, so it is not the same promise.
- Change: list it under the open decisions, or use ANALYZE. Test that statistics exist after the first run on a bank that
  has none.

## Could

- **C1. Simplify C2, or do it last.** The plan itself says that `c2-sliced-migration` can be left out and that `a3` already
  removes the stall. Phase C is in scope by owner ruling, so do not cut it alone. Ask the owner after `bench-after-b4`.
  Nothing except the join depends on it, so a cut is cheap.
- **C2. Dependency `c4-watch-memory` on `b3-drain-select`.** `c4` is watch work and shares no file with `b3`. If it only keeps
  the slice order, LANDING does that already. Remove it.
- **C3. `join-integration` ac2.** "Seen failing: the present PR conflicts with main" is no longer true after S1. Use a
  failing required check on an earlier commit as the red case.
- **C4. `a1-merge-main`.** `scripts/version-bump.py` exists and names `VersionContractTests` as its check. Use it instead of a
  manual edit of `VERSION`, if it accepts 6.3.0 from the merged state.
- **C5. One scan slot.** One hung scan now blocks the scans of all watches. Add a criterion to `b4-one-scan`: cancel of the
  running scan releases the slot. The present ac2 covers only a waiting scan and a failed scan.

## Conflicts with ADR-0174

The present record conflicts with the plan at line 38 (digest and scan on lane 2), lines 59-61 (three failures), lines
67-68 (4 h), lines 70-73 (the handoff waits for the active turn), line 113 (digest limit rejected) and line 117 (one digest at
a time). The draft replaces each of them. Its editor note names lines 38, 113 and 117, but for 59-61, 67-68 and 70-73 it only says
"add a pointer at each changed paragraph". Change: name those three paragraphs in the note.

## No problem found

- `b3`: `entries.id` is `INTEGER PRIMARY KEY` and `idx_entries_embed_state` is on `(embed_state, project_id)` (`MemorySchema.cs:1855,
  1967`), so `ORDER BY project_id, id` needs no sort.
- `b1`: the factory is a singleton (`AppRegistrations.cs:382`), so a cache in it is one for each process.
- The `dotnet test --project ... --filter` form is the one that CI uses (`.github/workflows/build.yml:174`).
