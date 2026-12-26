# S4 evidence: watch digest and scan limits

Runs on macOS, 2026-12-25 and 2026-12-26. "Old code" means the test ran before the production change.
The named tests of ac3 and ac2 are in `WatchPipelineDigestLimitTests` and `WatchPipelineRenameTests`, so the
plan filter `~WatchPipelineTests` does not select them; use `~WatchPipeline`.

`WatchDigestConcurrencyTests` repeats busy ac1 (a real write lock held through four attempts), ac2 and the
directory case on a real bank. Run on the base commit `2886b095` (the `HasPendingDigests` lines removed, as
the base has no such member), ac1 and ac2 fail and the two "moved away" tests pass.

A drain of one watch took 2.0 s for 4,000 paths and 49 s for 20,000 when each tick looked up every pending
path again. With the cached lookup it took 0.24 s and 4.1 s.

Green for every row: `--filter-class '*Watch*' '*BackgroundWorkGate*' '*Feature*'`, 922 total, 0 failed,
917 passed (with `*GateCoverage*`, `*RetrySurface*`, `*LoggerMessage*`, `*MemoryStorePort*`,
`*SqliteMemoryStoreIntegration*`, `*SharedProject*`, `*Architecture*`), 5 skipped (none of them is an S4 test). Linux skips the case-only rename tests.

## Acceptance criteria

| Criterion | Mutation | Test | Red output | Green output |
|---|---|---|---|---|
| b4-digest-limit ac1 | Old code: no process limit | `EightProjects_RunAtMostFourDigests` | `runner.Started should be 4 but was 32` | passed |
| b4-digest-limit ac2 | Old code: the loop awaits gates in list order | `AFullProject_DoesNotHoldBackAnother` | `System.TimeoutException : The operation has timed out.` | passed |
| b4-digest-limit ac3 | Old code: one tick takes all paths, the next waits 1 s | `AQuietEdit_StartsWithinTwoBatchesOfAFlood` | `GetElapsedTime(started) should be less than 00:00:20 but was 00:00:20.0061063` | passed |
| b4-busy-requeue ac1 | Old code: three attempts in place, then drop | `ALongLock_IsRequeued_AndTheFileIsIndexed` | `executor.DigestCalls should be 1 but was 3` | passed |
| b4-busy-requeue ac2 | Old code: `_pending` keeps only the last event | `ARenameThenAnEdit_StillRemovesTheOldPath` (both orders) | `DeletedPaths should contain (acme, .../a.md) but was actually [(acme, .../b.md)]`; other order: `TimeoutException` | passed |
| b4-busy-requeue ac2, directory | A rename marks only the new path | `ADirectoryRename_RemovesTheOldDirectory` | `DeletedPaths should be [(acme, .../old)] but was []` | passed |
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
| More watches than one batch starve | No rotation cursor | `MoreWatchesThanABatch_TheOnesLeftOutGoFirstNextTick` | `Distinct().Count() should be 70 but was 64` | passed |
| A cached watch lookup goes stale | Watch changes do not clear the cache | `AWatchAddedInsideAnother_TakesThePathsThatStillWait` | `Watches should be [a, a/inner] but was [a, a]` | passed |
| A failed limit lookup loses paths | Old code | `ALimitLookupThatFails_KeepsThePaths` | `Calls.Count should be 3 but was 0` | passed |
| VACUUM starts inside a flood | `HasPendingDigests` returns false | `HasPendingDigests_CountsQueuedPendingAndRunning` | `HasPendingDigests should be True but was False` | passed |
| A requeue replaces a newer event | The requeued event wins | `ARequeue_DoesNotReplaceANewerPendingEvent` | `OldPath should be .../foo.md but was null` | passed |

## Review findings of #1062

| Finding | Mutation | Test | Red output | Green output |
|---|---|---|---|---|
| busy ac1 on a real bank | Base code | `ALongLock_IsRequeued_AndTheFileIsIndexed` | `v2body count should be greater than 0 but was 0` | passed |
| busy ac2 on a real bank | Base code | `ARenameThenAnEdit_LeavesOnlyTheNewPath` | `v1body count should be 0 but was 1` | passed |
| A moved directory, made again, keeps the old rows | Head before the fix | `ADirectoryMovedAwayAndMadeAgain_LosesTheRowsOfTheMovedFiles` | `movedbody count should be 0 but was 1` | passed |
| A renamed file replaced by a directory keeps its rows | Head before the fix | `AFileRenamedAndReplacedByADirectory_LosesItsRows` | `v1body count should be 0 but was 1` | passed |
| A full re-scan joins a queued changed-only scan | Head before the fix | `AFullScanRequest_TakesTheQueuedScansPlace`, `AFullScan_AskedWhileAChangedOnlyScanWaits_StillReadsEveryFile` | `ran should be ["second"] but was ["first"]`; `HasPendingDigests should be True but was False` | passed |
| The lost-claim test depended on one clock step | A second clock advance in the test | `EveryClaimLost_WaitsForTheClock` | `Calls.Count should be 70 but was 140` | passed, one advance |
| Busy count kept after a removed watch | Keep `_busyAttempts` in `UnregisterWatch` | `TheBusyWait_StartsAgain_AfterAFailureOrARemovedWatch(removed: True)` | `DigestCalls should be 4 but was 3` | passed |
| Busy count kept after another failure | No `ForgetBusy` on failure | the same test, `removed: False` | `DigestCalls should be 5 but was 4` | passed |
| An edited waiting path loses its place | `Put` gives a new order | `AnEditedWaitingPath_KeepsItsPlace` | `Calls should contain .../f0064.md` | passed |
| Removing a moved-away file also removed the files inside the directory that now has its name | Head `e7d3cf80` | `AFileRenamedAndReplacedByADirectory_LosesItsRows(childDigestedFirst: True)` | `childbody count should be greater than 0 but was 0` | passed, both orders |
| A moved-away mark dropped skip reasons of files that exist | Head `e7d3cf80` | `AMovedAwayDirectory_MadeAgain_KeepsItsSkippedFilesListed` | `Skipped should be [.../old/data.bin] but was []` | passed |

## Known limit

`IsCaseRename` asks for the OS, not the volume. On a case-sensitive macOS volume, a rename `foo` to `Foo` and
a new `foo` in the same tick fold into one entry, and the new `foo` is not digested until it changes again or a
scan runs. A test needs a case-sensitive volume, so this slice does not fix it.

## Tests changed because the ruling changed

- `WatchSchedulerTests`: a project setting above 4 now runs 4, not 16.
- `WatchPipelineBusyRetryTests`: the three-attempt tests are replaced by requeue tests.
- `WatchPipelineFailingFileTests.StorageFailures_NeverSetTheFileAside`: a busy file now lands later.
- `WatchScanGuardTests.Cancel_WithAScanInFlight_CancelsOnlyThatWatch`: the second scan now waits.
- `WatchCatchUpTests`: a pre-cancelled scan ends cancelled; 200 files need more than one tick.
- `WatchIntegrationTests`: the large-directory test waits until no digest is pending.
