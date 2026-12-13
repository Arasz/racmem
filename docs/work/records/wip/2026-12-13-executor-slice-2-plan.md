# Plan: ADR-0174 slice 2, existing tasks run through the executor

Date: 2026-12-13. Branch `task/air-existing-tasks-run-through-executor`, PR into `feature/execution-scheduler`.
Inputs: [ADR-0174](../../../adr/0174-all-background-work-goes-through-a-two-lane-executor.md),
[scheduler plan](2026-12-13-background-scheduler-plan.md) row 2, `docs/features/execution-scheduler/`.
Out of scope: tool completion contract (slice 5), sweep and extraction bounds (5, 6), digests (3), priority (4).

## Ground truth read before planning

- `BackgroundScheduler` runs `MaintenancePollTask` (15 s), `EmbedDrainTask` (signalled), `SweepTask`,
  `ExtractionTask`. EventIds 538-540. No drain lag figure exists yet (slice 1 did not add one).
- `BankMaintenanceHostedService` is a second runner: on its cadence a TRUNCATE checkpoint, noise purge,
  promotion and search-quality retention, `RunDueAsync`, and a checkpoint after a job ran. It also checkpoints
  at start and in `StopAsync`. EventIds 510-516, 520-524. `MaintenanceJobRunner._pass` makes it and the poll
  single-flight. `PendingEmbedJob` is last in the job list so it sees rows that earlier jobs made pending.
- `ModelMigrationJob.HasWorkAsync` calls `ReconcileFingerprintAsync` (can write); `RunAsync` calls the model.
  The repair jobs do not call the model. Requested repairs are durable `repair_requests` rows; run-once jobs
  are stamped in `maintenance_jobs`.
- `LogFlusher`, `MetricsFlusher`: `BackgroundService` + `PeriodicTimer`; `PassDeadline` 8 s per pass,
  `ShutdownFlushTimeout` 5 s for the final flush. Log buffer default 2,048, pump ceiling 16,384. Host stop
  budget `ShutdownEndpoint.DrainWindow` 10 s. Stop order (reverse registration): shutdown checkpoint,
  scheduler, final log flush, final metrics flush. Metrics go last: `RecordDroppedTotal` writes into them.
- `IEventPump<T>` does not say whether it coalesces; `LaneTopic<T>` accepts any pump.

## Target shape

| Lane | Topics, in order | Request types |
|---|---|---|
| 1 | embed drain, model migration | `EmbedDrainRequest(Corpus)` (exists), `ModelMigrationRequest` |
| 2 | log flush, metrics flush, maintenance check, maintenance job, sweep, extraction | `LogFlushRequest`, `MetricsFlushRequest`, `MaintenanceCheckRequest`, `MaintenanceJobRequest(Name)`, `SweepRequest`, `ExtractionRequest` |

Each type lives beside the concept it serves (`Logging/`, `Metrics/`, `Maintenance/`, `Degradation/`,
`Extraction/`). `Execution/` holds only `Executor`, `Lane`, `LaneTopic`, `LaneAdmission`, `CadenceTrigger<T>`.

- `Executor`: the one `BackgroundService`; `ExecuteAsync` awaits `Task.WhenAll` of both lanes and every
  trigger (no `Task.Run`). `CadenceTrigger<T>`: one `PeriodicTimer`, re-reads its interval each tick, keeps
  the last interval when a read throws, only enqueues.
- `MaintenanceCheckRequest` turn: run each due-check in list order; queue one `MaintenanceJobRequest(Name)`
  per due job, and always queue `ModelMigrationRequest` (coalesced, cheap). Queued also once at start
  (crash recovery, ADR-0076).
- `MaintenanceJobRequest(Name)` turn: `MaintenanceJobRunner.RunJobAsync` (run, stamp on success, rows gauge).
  When the job returns `createdWork`, queue `EmbedDrainRequest` for both corpora. This replaces the
  "PendingEmbedJob is last" rule.
- `ModelMigrationRequest` lane 1 turn: `HasWorkAsync` (the reconcile write) then `RunAsync`, so the reconcile
  and the model run in turn with embed turns. One model caller.
- Lag: `LaneTopic` records `scheduler.{topic}.lag` = 1 while its pump holds a request, else 0, after each turn.

**Lock order (decision).** `LaneAdmission` is taken before any other lock, always. `_pass` is deleted in
step 6: after that each job has one consumer, and a lane 1 migration turn waiting on `_pass` behind a lane 2
vacuum that waits on admission would deadlock.

## What runs where until slices 5 and 6

| Work | After this slice | Bounded turn |
|---|---|---|
| Embed drain | lane 1, rows-per-run batch, continuation from slice 1 | yes |
| Model migration | lane 1, whole open migration in one turn | no (open question 2) |
| 15 s poll, heavy pass | cadence triggers of `MaintenanceCheckRequest`; heavy pass becomes jobs | one job a turn |
| Sweep | lane 2 `SweepRequest`, every project in one turn | **no, until slice 5** |
| Extraction | lane 2 `ExtractionRequest`, full shared read in one turn | **no, until slice 6** |
| Manual cleanup, sharing | request path, unchanged | outside the 2-task limit |

A long sweep or extraction turn delays the flushes and maintenance on lane 2. Say so in the changelog line.

## Rule: every lane topic coalesces

Add `bool Coalesces` to `IEventPump<T>` (from `PumpTopic.Coalesce`); the `LaneTopic<T>` constructor throws
`ArgumentException` on a pump that does not coalesce. `LogBuffer` and `MeasurementBuffer` stay data pumps
drained by the flush turns and are never lane topics. Enforcing test,
`tests/AiRaccoon.Tests/Unit/Execution/LaneCompositionTests.cs`:
`LaneComposition_EveryTopicCoalesces_AndNoneCarriesLogEntryOrMeasurement`. It builds the production provider,
resolves both lane topic lists, and asserts the exact order above (grown per step), `Coalesces` on every
topic, and no `LogEntry` or `Measurement` request type. Mutation: register `LaneTopic<LogEntry>`; red.

## Sub-steps, one commit each

Each piece of work leaves its old runner in the commit where it joins a lane. "Gate" = exact strings in
`BackgroundWorkGateTests.Approved` (verified against the file). Move each kept entry out of the "To move" group. EventIds 544-546 and 992 are unused and
not reserved in `docs/reference/logging-event-ids.md` (checked 2026-12-13); each step updates that doc.

### Step 1. Executor host, cadence trigger, embed drain on lane 1, drain lag figure

Tests (all fail today: the types or members do not exist):
- `LaneTopic_OnANonCoalescingPump_Throws`. Mutation: delete the guard.
- `CadenceTrigger_EnqueuesOneRequestPerTick_AndRereadsTheInterval` (fake clock, 10 s then 20 s: requests at
  10 s and 30 s). Mutation: skip the re-read.
- `CadenceTrigger_AnIntervalReadThatThrows_KeepsTheLastInterval`. Mutation: fall back to the default.
- `Executor_ALane1TurnHeld_DoesNotBlockLane2` (barrier). Mutation: run the lanes one after the other.
- `EmbedDrain_AProducerEnqueue_RunsOneTurnOnLane1` (no clock advance). Mutation: no embed topic registered.
- `LaneTopic_RecordsLag1WhileQueued_And0WhenEmpty`. Mutation: always record 0.
- `DrainLag_300WaitingAtStart_128Processed_Is172` and `DrainLag_TopicEmptyAndNoRowWaits_Is0` (feature
  scenarios). Figure = rows waiting when the topic went idle to busy, minus rows processed, floor 0.
  Mutations: drop the floor; never reset at idle.
- `LaneComposition_...` with lane 1 = [embed drain].
Code: `IEventPump.cs`, `EventPump.cs`; `LaneTopic.cs` (guard, lag, overrun warning moved from the
scheduler); new `Execution/Executor.cs`, `Execution/CadenceTrigger.cs`; `EmbedDrainTask.cs` becomes
`EmbedDrainTurn` (drop `IBackgroundTask`, `Order`, `ReadIntervalAsync`, `CountWaitingAsync`; add the figure via
`EmbedDrainReporter`); `AppRegistrations.cs` (`RegisterExecutor` before
`RegisterBankMaintenanceBackgroundService`, to keep the stop order). Replaces scheduler tests
`WorkQueuedBeforeStart_...`, `ASignal_Wakes...`, `ASignalDuringATurn_...`, `AnIntervalReadThatThrows_...`.
Gate added: `AiRaccoon.Infrastructure/Execution/Executor.cs: : BackgroundService x1`,
`AiRaccoon.Infrastructure/Execution/CadenceTrigger.cs: new PeriodicTimer( x1`,
`AiRaccoon/Setup/AppRegistrations.cs: AddHostedService<Executor> x1`. Removed: none.
EventIds added: 544 Warning turn overran (LaneTopic), 545 Warning cadence interval read failed, 546 Error lane
stopped unexpectedly (Executor).

### Step 2. Sweep and extraction on lane 2

Tests: `Sweep_ACadenceTick_RunsOneSweepTurnOnLane2`, `Extraction_ACadenceTick_RunsOneExtractionTurnOnLane2`
(fail: no topic or trigger). Mutation: register no trigger. Their failure handling stays as today (open
question 4). Code: `SweepTask.cs`, `ExtractionTask.cs` drop `IBackgroundTask`; new `SweepRequest.cs`,
`ExtractionRequest.cs`; registrations. Gate: none. EventIds: none.

### Step 3. Vacuum handoff with lane 1

`Execution/LaneAdmission` (`SemaphoreSlim(1,1)`). Lane 1 takes it before it drains a request, so queued work
stays queued. `VacuumJob` and `Vec0ReclaimJob` take it before `VACUUM`, outside any transaction, run the
post-vacuum TRUNCATE checkpoint inside the hold, and release in `finally`. Tests (fail: no gate):
- `Vacuum_ArrivesDuringALane1Turn_WaitsForTheTurn_ThenBlocksNewTurns`;
  `ALane1Turn_ArrivesDuringVacuum_StaysQueued_AndRunsAfterRelease` (both arrival orders, overlap counter 0).
- `Vacuum_ReleasesAdmission_OnSuccess|OnFailure|OnCancellation` (theory). Mutation: drop the `finally`.
- `Vec0Reclaim_UsesTheSameHandoff`. Mutation: only `VacuumJob` takes the gate.
- `Vacuum_TakesAdmissionBeforeTheVacuumStatement`. Mutation: release before `VACUUM`.
Code: `MaintenanceJobs.cs`, lane 1 wiring in `Executor.cs`, registrations. Valid whichever runner calls the job.
Gate: none. EventIds: none.

### Step 4. Four-hour vacuum default

Test: `VacuumJob_NoConfiguredInterval_IsDueAfter4Hours_NotAfter2` (fails: 2 h today); the override test stays.
Mutation: revert to 2 h. Code: `MaintenanceJobDefaults.VacuumInterval`, the how-to naming 2 h.
Gate: none. EventIds: none.

### Step 5. Runner split, behaviour unchanged

`MaintenanceJobRunner` gains `FindDueAsync` and `RunJobAsync`; `RunDueAsync` becomes their composition (still
under `_pass`). Tests (fail: methods do not exist): `FindDue_ReturnsDueJobsInListOrder_WithoutRunningThem`,
`RunJob_Success_StampsTheLedger`, `RunJob_FailureOrCancellation_LeavesNoStamp`. Mutation: stamp before
`RunAsync`. The 30 existing `MaintenanceJobRunnerTests` stay green. Gate: none. EventIds: none.

### Step 6. Maintenance through the lanes; poll and heavy-pass job call leave together

Tests (fail: no maintenance topics):
- `MaintenanceCheck_QueuesOneJobRequestPerDueJob_AndRunsNone`; `MaintenanceJobTurn_RunsExactlyOneJob`.
- `AFailingJob_IsDroppedAfter3Turns_AndTheJobsAfterItStillRun`. Mutation: one request for all jobs.
- `ARunOnceJob_StampedDone_IsNotQueuedAgain`; `ACancelledRunOnceJob_IsQueuedAgainByTheNextCheck`.
- `ARepairRequestRow_IsRunByTheNextCheck`; `ACheckRequest_IsQueuedAtStart` (mutation: no start request).
- `AJobThatCreatesWork_QueuesTheEmbedDrain` replaces `EmbedSweepAfterJobsTests`'
  `APassWhoseJobCreatesPendingRows_SignalsTheDrainInTheSamePass`, which goes red here.
- `ModelMigration_RunsOnLane1_NeverBesideAnEmbedTurn`.
- `VacuumOnLane2_AndModelMigrationOnLane1_BothComplete_InEitherArrivalOrder` (10 s timeout). Mutation:
  take `_pass` before the gate; it hangs.
- `BankMaintenance_RunsNoJobs`. Mutation: put the `RunDueAsync` call back.
Code: new `Maintenance/MaintenanceCheckRequest.cs`, `MaintenanceJobRequest.cs`, `ModelMigrationRequest.cs`,
`MaintenanceTurns.cs`; `MaintenanceJobRunner.cs` (delete `_pass` and `RunDueAsync`, move its tests to the
step 5 methods); delete `MaintenancePollTask.cs`, `MaintenancePollTaskTests.cs`; remove the job call from
`BankMaintenanceHostedService.cs`; registrations. Gate: none. EventIds: none (529 stays).

### Step 7. Delete the scheduler

Delete `Scheduling/` (`BackgroundScheduler.cs`, `IBackgroundTask.cs`, `ISignalledTask.cs`) and
`BackgroundSchedulerTests.cs`; map each deleted test to its replacement in the PR body.
Gate removed: `AiRaccoon.Infrastructure/Scheduling/BackgroundScheduler.cs: : BackgroundService x1`,
`AiRaccoon/Setup/AppRegistrations.cs: AddHostedService<BackgroundScheduler> x1`. EventIds 538-540 retire.

### Step 8. The rest of the heavy pass becomes ledger jobs

`WalCheckpointJob` (existing checkpoint interval setting, 250 ms busy timeout, busy stays a Warning),
`NoiseRetentionJob`, `PromotionAndSearchQualityRetentionJob`; their `Log` methods move with the code, ids
unchanged. `BankMaintenanceHostedService` keeps the start and stop checkpoints as an `IHostedService`.
Tests: `WalCheckpointJob_IsDueOnTheCheckpointCadence` (fails: no job), `NoiseRetentionJob_PurgesExpiredRows`
(moved from `BankMaintenanceHostedServiceNoisePurgeTests`), `BankMaintenance_StartsNoLoop`. Mutation: keep
the timer. Gate removed: `AiRaccoon.Infrastructure/Maintenance/BankMaintenanceHostedService.cs: : BackgroundService x1`,
`AiRaccoon.Infrastructure/Maintenance/BankMaintenanceHostedService.cs: new PeriodicTimer( x1`; added `AiRaccoon.Infrastructure/Maintenance/BankMaintenanceHostedService.cs: IHostedService x1`.
`AddHostedService<BankMaintenanceHostedService> x1` stays.
EventIds: 513 and 514 retire; 515 stays.

### Step 9. Log flush on lane 2, 16,384 default, final log flush in the executor

`LogFlushRequest` turn: at most `PassRowCap` (2,000) rows under `PassDeadline` (8 s per turn, as today); if
rows remain after the save, queue `LogFlushRequest` again. A `SemaphoreSlim(1)` in `LogFlusher` is sink
ownership. `Executor.StopAsync`: stop triggers and lane admission, then the final log flush waits for the
sink for `min(ShutdownFlushTimeout, remaining host budget)`; if still owned, log 992 and count queued rows as
dropped (991); then `base.StopAsync`. `LogConfigKeys.DefaultBufferCapacity` = 16,384.
- `ABurstOf10000_IntoAnEmptyDefaultBuffer_DuringABlockedLane2_ReachesStorageOnce` (a barrier test topic holds
  lane 2). Expect 10,000 stored once, `DroppedCount` 0. Fails today: 2,048 drops 7,952. Mutation: 2,048.
- `AFlushTurn_TakesAtMost2000Rows_AndRequestsAFollowUp`. Mutation: remove the re-queue.
- `Lane2_RunsAnotherTopicBetweenFlushTurns` (test topic). Mutation: loop the flush inside one turn.
- `FinalFlush_WaitsForTheActiveFlushToReleaseTheSink` (no concurrent save). Mutation: skip the wait.
- `FinalFlush_SinkStillOwnedAtTheDeadline_Logs992_AndStopReturns` (fake clock, hanging store).
- `FinalFlush_GetsTheSmallerOfShutdownFlushTimeoutAndTheRemainingBudget`; `FinalFlush_RunsAfterTheShutdownCheckpoint`.
- `ParseBufferCapacity_Absent_Is16384`. Existing `LogFlusherTests` move to the turn.
Code: `LogFlusher.cs`, new `Logging/LogFlushRequest.cs`, `LogConfigKeys.cs`, `Executor.cs`, registrations,
`docs/how-to/configure-ai-raccoon-server.md`, `docs/how-to/read-error-logs.md` (2,048).
Gate removed: `AiRaccoon.Infrastructure/Logging/LogFlusher.cs: : BackgroundService x1`,
`AiRaccoon.Infrastructure/Logging/LogFlusher.cs: new PeriodicTimer( x1`,
`AiRaccoon/Setup/AppRegistrations.cs: AddHostedService<LogFlusher> x1`. EventIds: 992 added; 990 now means
"a flush turn failed", id kept.

### Step 10. Metrics flush on lane 2, final metrics flush last

Same shape: `MetricsFlushRequest`, sample on turn, `PassDeadline` per turn, final flush after the final log
flush with `min(ShutdownFlushTimeout, remaining)`. Tests: `MetricsFlush_ACadenceTick_RunsOneTurn` (fails: no
topic), `FinalMetricsFlush_RunsAfterFinalLogFlush_AndHoldsTheLogDropCount` (mutation: swap the two);
`MetricsFlusherTests` move. Gate removed: `AiRaccoon.Infrastructure/Metrics/MetricsFlusher.cs: : BackgroundService x1`,
`AiRaccoon.Infrastructure/Metrics/MetricsFlusher.cs: new PeriodicTimer( x1`, `AiRaccoon/Setup/AppRegistrations.cs: AddHostedService<MetricsFlusher> x1`.
EventIds: none.

Then one line in `docs/changelog/6.1.0-one-scheduler-runs-background-tasks.md` (version stays 6.1.0).

## PR split if one review is too large

- PR A, steps 1-2: host, trigger, drain figure, and the three scheduler tasks that move unchanged.
- PR B, steps 3-8: handoff, 4-hour default, maintenance. Steps 3-4 can also go alone after PR A.
- PR C, steps 9-10: flushes and shutdown. Depends only on step 1.

## Open questions, with the recommended answer

1. Cadence checkpoint and purges: ledger jobs (step 8) or one `BankUpkeepRequest` turn? Recommend ledger jobs.
2. Model migration is unbounded on lane 1 and stops the embed drain for its run. Recommend accept now
   (owner accepts delays), bound it in a later slice.
3. The feature says the log flush "runs last"; the drop count needs metrics after logs. Recommend final log
   flush, then final metrics flush, and correct the feature text.
4. Sweep and extraction catch all errors and return, so `LaneTopic` never retries them. Recommend keep this
   until slices 5 and 6 rewrite those turns.
5. Should a `repair_requests` write or a full log buffer also submit a request? Recommend no; keep the 15 s
   check and 30 s flush cadence.

Simpler shapes considered: keep `BackgroundScheduler` as the trigger source (keeps a second clock, against
the ADR); one maintenance request for all due jobs (one failing job would drop the rest). Neither is used.
