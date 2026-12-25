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
