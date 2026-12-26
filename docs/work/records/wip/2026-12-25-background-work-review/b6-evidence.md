# b6-vacuum-gate evidence (2026-12-26)

Class: `VacuumJobTests` (filter `FullyQualifiedName~VacuumJobTests`). Green for every row: 30 total, 30 succeeded,
0 failed. Red before the implementation (API skeleton, old behaviour): 29 total, 20 failed, 9 succeeded.

## Acceptance criteria

| Criterion | Mutation | Test | Red output | Green |
|---|---|---|---|---|
| ac1 | `MayRunAsync` returns true at once | `ACompactBank_IsNeverVacuumed` (14 tests fail) | `due.Jobs should be empty but had 1 item and was [VacuumJob]` | passed |
| ac2 | decline only when both limits fail | `Vacuum_NeedsATenthOfThePages_AndSixtyFourMegabytes` (4 cases) | `should be False but was True` | passed |
| ac3 | the 24 h rule also ends the free-page condition | `AfterADayOfBacklog_ACompactBankIsStillNotVacuumed` (4 tests fail) | `should be False but was True` | passed |
| ac4 | stamp each declined check | `ADayOfIdleChecks_CommitsNothingAfterTheFirstStatisticsRun` | `commits should be 0 but was 23` | passed |
| ac5 | review by somebody other than the author | `review-tests` on the S5 diff | OPEN: not done by the author | OPEN |
| ac6 | remove the in-memory time | `ADayOfChecksOnACompactBank_ReadsThePagesOnceAnHour` | `_pageReads should be 25 but was 5761` | passed |
| ac7 | `PRAGMA optimize` without the mask | `ABankWithoutStatistics_HasThemAfterTheFirstStatisticsRun` | `analyzed should contain "plain" but was actually [...]` | passed |

## Further mutations

| Mutation | Test that failed (1 each) |
|---|---|
| an accepted check also starts the hour | `AnAcceptedVacuumThatDidNotRun_IsStillDueAtTheNextCheck` |
| keep the deferral clock when too few pages are free | `TooFewFreePages_RestartTheDayABacklogMayDefer` |
| keep the deferral clock after a VACUUM | `AVacuumThatRan_RestartsTheDayABacklogMayDefer` |
| memory rows count without an engine | `WithoutAnEngine_PendingRowsDoNotDeferTheVacuum` |
| pending digests ignored | `APendingDigest_IsABacklog` |
| a backlog decline does not start the hour | `ABacklog_DefersTheVacuum_ForAtMostADay` (`_pageReads should be 24 but was 5760`) |
| keep the deferral clock after the backlog ends | `ALaterBacklog_MayDeferForAnotherDay` (`should be False but was True`) |

## Notes

- ac1, ac6: "admission never closes" is proven indirectly. No due job means no job request, and only a job turn closes
  the lane.
- ac7: on this SQLite version `PRAGMA optimize` without the mask still analyzes tables that have an index without
  statistics, so an assertion on `entries` stays green. The test asserts on a table with no index.
- ac4: the statement's "at most 1 statistics commit" means 1 run; one run makes 2 commits (statistics, ledger stamp).
- ac4: the plan expects 24 commits; the test counts commits after the first check, so the mutation gives 23.
- A check that accepts does not start the hour: a VACUUM that a migration defers is queued again 15 s later (item 3).
- CLI text, help and default tests were seen red (3 failed of 51) before the text changed.
- `CliBankWriteLedgerDriftTests` went red on the new `statistics` job until the fixture list named it.
