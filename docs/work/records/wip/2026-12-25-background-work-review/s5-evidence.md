# S5 evidence

One row for each fix and criterion. "Mutation" is the defect the test catches.

| Item | Mutation | Test | Red output | Green output |
|---|---|---|---|---|
| Fix 1, job turn | bank open not handled (code before the fix) | `MaintenanceTurnsTests.AJobWhoseBankDoesNotOpen_WarnsAndWaits` | `openedAt should be [0, 15, 45, 105] but was [0, 15, 30, 45, 60, 75, 90, 105]` | 53 of 53 pass (turns and runner classes) |
| Fix 1, migration turn | bank open not handled (code before the fix) | `MaintenanceTurnsTests.AMigrationWhoseBankDoesNotOpen_WarnsAndWaits` | failed: opened on every check, no warning | 53 of 53 pass |
| Fix 2 | stamp failure reports `CreatedWork=false` (code before the fix) | `MaintenanceTurnsTests.AJobThatCreatedWork_ButWasNotStamped_QueuesTheEmbedDrain` | failed: no embed drain request queued | 53 of 53 pass |
| b3 ac1 | the SELECTs as before (no pin, `ORDER BY id`) | `PendingPollPlanTests.PendingSelect_OnAnAnalyzedBank_NeitherScansNorSorts` | `SEARCH entries USING INDEX idx_entries_embed_state (embed_state=?) \| USE TEMP B-TREE FOR ORDER BY` (same for code_entries). No `SCAN` line appeared, only the sort | four statements pass |
| b3 ac2 | pin with `ORDER BY project_id, id`, no rotation | `EmbedDrainContinuousTests.ARefilledProject_DoesNotStarveOthers`, `ARefilledCodeProject_DoesNotStarveOthers` | pending rows of other projects `should be 0L but was 4L` | pass |
| b3 ac3 | rotation keeps only the first row's project in each batch | `EmbedDrainContinuousTests.ABacklogOverThreeProjects_DrainsOnOneSignal` | `left should be 0L but was 86L` | pass; 150 passed, 1 skipped over the embed, plan and migration classes |
