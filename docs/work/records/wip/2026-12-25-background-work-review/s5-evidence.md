# S5 evidence

One row for each fix and criterion. "Mutation" is the defect the test catches.

| Item | Mutation | Test | Red output | Green output |
|---|---|---|---|---|
| Fix 1, job turn | bank open not handled (code before the fix) | `MaintenanceTurnsTests.AJobWhoseBankDoesNotOpen_WarnsAndWaits` | `openedAt should be [0, 15, 45, 105] but was [0, 15, 30, 45, 60, 75, 90, 105]` | 53 of 53 pass (turns and runner classes) |
| Fix 1, migration turn | bank open not handled (code before the fix) | `MaintenanceTurnsTests.AMigrationWhoseBankDoesNotOpen_WarnsAndWaits` | `openedAt should be [0, 15, 45, 105] but was [0, 15, 30, 45, 60, 75, 90, 105]` | 53 of 53 pass |
| Fix 2 | stamp failure reports `CreatedWork=false` (code before the fix) | `MaintenanceTurnsTests.AJobThatCreatedWork_ButWasNotStamped_QueuesTheEmbedDrain` | `_embeds.DrainUpTo(10).Select(r => r.Corpus) should be [Memory, Code] but was []` | 53 of 53 pass |
| b3 ac1 | the SELECTs as before (no pin, `ORDER BY id`) | `PendingPollPlanTests.PendingSelect_OnAnAnalyzedBank_NeitherScansNorSorts` | `SEARCH entries USING INDEX idx_entries_embed_state (embed_state=?) \| USE TEMP B-TREE FOR ORDER BY` (same for code_entries). No `SCAN` line appeared, only the sort | four statements pass |
| b3 ac2 | pin with `ORDER BY project_id, id`, no rotation | `EmbedDrainContinuousTests.ARefilledProject_DoesNotStarveOthers`, `ARefilledCodeProject_DoesNotStarveOthers` | pending rows of other projects `should be 0L but was 4L` | pass |
| b3 ac3 | rotation keeps only the first row's project in each batch | `EmbedDrainContinuousTests.ABacklogOverThreeProjects_DrainsOnOneSignal` | `left should be 0L but was 86L` | pass; 150 passed, 1 skipped over the embed, plan and migration classes |
| b5 ac1, sweep | one turn handles all projects (code before the change) | `SweepTaskTests.AFlush_WaitsForAtMostOneProject` | `should be ["p1","flush","p2","p3"] but was ["p1","p2","p3","flush"]` | pass |
| b5 ac1, extraction | one turn handles all projects (code before the change) | `ExtractionTaskTests.AFlush_WaitsForAtMostOneProject` | `should be ["p1","flush","p2","p3"] but was ["p1","p2","p3","flush"]` | pass |
| b5 ac2, index | each turn reads the shared index again | `ExtractionTaskTests.AFailedProject_DoesNotStopTheNextOne_AndTheIndexIsReadOnce` | `store.SharedIndexReads should be 1 but was 4` (one read at open, one for each of 3 turns) | pass; 65 of 65 over the sweep, extraction, topic and architecture classes |
| b5 ac2, failure | the pass stops when a project fails | `AFailedProject_DoesNotStopTheNextOne` (sweep and extraction) | `should be ["p1","p2","p3"] but was ["p1"]` | pass |
| Review 1, sweep off mid-pass | `sweep.enabled` read once per pass | `SweepTaskTests.ASweepTurnedOffMidPass_SweepsNoFurtherProject` | `swept should be ["p1"] but was ["p1", "p2", "p3"]` | pass |
| Review 1, threshold | threshold read once per pass | `SweepTaskTests.AThresholdChangedMidPass_AppliesToTheNextProject` | `thresholds should be [0.5d, 0.1d] but was [0.5d, 0.5d]` | pass |
| Review 2, extraction settings | enabled, mode and threshold read once per pass | `ExtractionTaskTests.ASettingChangedMidPass_StopsSharingLaterProjects`, `AThresholdChangedMidPass_AppliesToTheNextProject` | `should be ["p1"] but was ["p1", "p2", "p3"]`; `scores should be [2d, 4d] but was [2d, 2d]` | pass |
| Review 3, b3 ac3 wrap | wrap only when the tail is empty (`rows.Count == 0`) | `EmbedDrainContinuousTests.ABacklogOverThreeProjects_DrainsOnOneSignal(136, 5, 5)` | failed: 1 of 2 cases, the `(44, 43, 43)` case stayed green | pass |
| Review 4, check turn | bank open not handled in the check turn | `MaintenanceTurnsTests.ACheckWhoseBankDoesNotOpen_WarnsEachTickWithoutAnError` | `opens() should be 4 but was 12` (each tick ran the thrown turn 3 times) | pass |
| Review 5, shutdown | an open pass is never closed | `SweepTaskConsentAndTelemetryTests.APassLeftOpenAtShutdown_IsReportedAsAbandoned` | `probe.Spans should have single item but had 0` | pass |
