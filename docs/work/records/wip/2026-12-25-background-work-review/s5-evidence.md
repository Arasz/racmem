# S5 evidence

One row for each fix and criterion. "Mutation" is the defect the test catches.

| Item | Mutation | Test | Red output | Green output |
|---|---|---|---|---|
| Fix 1, job turn | bank open not handled (code before the fix) | `MaintenanceTurnsTests.AJobWhoseBankDoesNotOpen_WarnsAndWaits` | `openedAt should be [0, 15, 45, 105] but was [0, 15, 30, 45, 60, 75, 90, 105]` | 53 of 53 pass (turns and runner classes) |
| Fix 1, migration turn | bank open not handled (code before the fix) | `MaintenanceTurnsTests.AMigrationWhoseBankDoesNotOpen_WarnsAndWaits` | failed: opened on every check, no warning | 53 of 53 pass |
| Fix 2 | stamp failure reports `CreatedWork=false` (code before the fix) | `MaintenanceTurnsTests.AJobThatCreatedWork_ButWasNotStamped_QueuesTheEmbedDrain` | failed: no embed drain request queued | 53 of 53 pass |
