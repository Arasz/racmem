# S4 evidence: watch digest and scan limits

Runs on macOS, 2026-12-25 and 2026-12-26. "Old code" means the test ran before the production change.
Green for every row: `--filter-class '*Watch*' '*BackgroundWorkGate*' '*Feature*'`, 803 total, 0 failed,
798 passed, 5 skipped (none of them is an S4 test). Linux skips the case-only rename tests.

## Acceptance criteria

| Criterion | Mutation | Test | Red output | Green output |
|---|---|---|---|---|
| b4-digest-limit ac1 | Old code: no process limit | `EightProjects_RunAtMostFourDigests` | `runner.Started should be 4 but was 32` | passed |
| b4-digest-limit ac2 | Old code: the loop awaits gates in list order | `AFullProject_DoesNotHoldBackAnother` | `System.TimeoutException : The operation has timed out.` | passed |
| b4-digest-limit ac3 | Old code: one tick takes all paths, the next waits 1 s | `AQuietEdit_StartsWithinTwoBatchesOfAFlood` | `GetElapsedTime(started) should be less than 00:00:20 but was 00:00:20.0061063` | passed |
| b4-busy-requeue ac1 | Old code: three attempts in place, then drop | `ALongLock_IsRequeued_AndTheFileIsIndexed` | `executor.DigestCalls should be 1 but was 3` | passed |
| b4-busy-requeue ac2 | Old code: `_pending` keeps only the last event | `ARenameThenAnEdit_StillRemovesTheOldPath` (both orders), `ADirectoryRename_RemovesTheOldDirectory` | `DeletedPaths should contain (acme, .../a.md) but was actually [(acme, .../b.md)]`; other order: `TimeoutException` | passed |
| b4-busy-requeue ac3 | Split the case-only rename too | `CaseOnlyRename_LeavesOnlyTheNewSpelling` | `DeletedPaths should contain an element satisfying Equals(d.Item2, oldFile, Ordinal) but does not` | passed |
| b4-busy-requeue ac4 | Review by somebody other than the author | `review-tests` on the S4 diff | OPEN: not done by the author | OPEN |
| b4-one-scan ac1 | Old code: no scan slot | `FiveWatches_ScanOneAtATime` | `max should be 1 but was 5` | passed |
| b4-one-scan ac2 | Release the slot only after success | `ACancelledOrFailedScan_HandsTheSlotToTheNext` (both cases) | `System.TimeoutException : The operation has timed out.` | passed |
| b4-one-scan ac3 | Release the slot only after success | `CancelOfTheRunningScan_ReleasesTheSlot` | `System.TimeoutException : The operation has timed out.` | passed |

## Design risks

| Risk | Mutation | Test | Red output | Green output |
|---|---|---|---|---|
| Tick spins while every path is blocked | Tick at once while anything is pending | `EveryPathInBackoff_DoesNotSpin` | `policy.Asked should be 14066 but was 26300` | passed |
| A lost claim spins | Requeue with no not-before time | `EveryClaimLost_WaitsForTheClock` | `Calls.Count should be 70 but was 16064` | passed |
| Newer paths pass an older one | Take in dictionary order | `AnOlderPath_IsNotPassedByNewerPathsOfItsWatch` | `Count(old) should be 200 but was 192` | passed |
| More watches than one batch starve | Old code: no bound | `MoreWatchesThanABatch_TheOnesLeftOutGoFirstNextTick` | `Calls.Count should be 128 but was 140` | passed |
| A failed limit lookup loses paths | Old code | `ALimitLookupThatFails_KeepsThePaths` | `Calls.Count should be 3 but was 0` | passed |
| VACUUM starts inside a flood | `HasPendingDigests` returns false | `HasPendingDigests_CountsQueuedPendingAndRunning` | `HasPendingDigests should be True but was False` | passed |
| A requeue replaces a newer event | The requeued event wins | `ARequeue_DoesNotReplaceANewerPendingEvent` | `OldPath should be .../foo.md but was null` | passed |

## Tests changed because the ruling changed

- `WatchSchedulerTests`: a project setting above 4 now runs 4, not 16.
- `WatchPipelineBusyRetryTests`: the three-attempt tests are replaced by requeue tests.
- `WatchPipelineFailingFileTests.StorageFailures_NeverSetTheFileAside`: a busy file now lands later.
- `WatchScanGuardTests.Cancel_WithAScanInFlight_CancelsOnlyThatWatch`: the second scan now waits.
- `WatchCatchUpTests`: a pre-cancelled scan ends cancelled; 200 files need more than one tick.
- `WatchIntegrationTests`: the large-directory test waits until no digest is pending.
