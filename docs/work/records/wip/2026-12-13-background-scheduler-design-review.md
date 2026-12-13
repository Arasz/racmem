# Background scheduler design review follow-up

Date: 2026-12-13. This proposal updates [PR #1047](https://github.com/Arasz/racmem/pull/1047)
before implementation. The [ADR](../../../adr/0174-all-background-work-goes-through-a-two-lane-executor.md)
records the decision. The [plan](2026-12-13-background-scheduler-plan.md) names the six implementation slices
and their failing tests. The [feature](../../../features/execution-scheduler/execution-scheduler.feature)
and [spec](../../../features/execution-scheduler/spec.json) describe observable behavior and scope.

## What changed and why

| Area | Proposed change | Reason |
|---|---|---|
| Lane 2 order | Keep the declared order. Visit each ready topic once per round, including when a flush queues a continuation. | The order puts flushes first at the start of each round. Advancing after every turn gives sweep and extraction a visit even with sustained log and watch traffic. A long job can still delay a round. |
| Vacuum | Close lane 1 admission, let its active turn finish, run the vacuum job, and reopen admission at exit. Apply the same rule to the regular vacuum and one-off vector-table reclaim. Keep the configured cadence override. | Blocking new turns after vacuum starts leaves a race with an active turn. Both jobs issue `VACUUM`, and the regular job already honors a configured interval. |
| Sweep | Examine and delete at most 128 entry rows per turn. Use a project-local page of entry IDs and continue from the last examined row, including when no row qualifies. Preserve scoped deletes, tombstones, shared protection and access checks. | The current sweep loads the project and shared contexts before checking each row's metadata. A delete limit alone leaves that scan unbounded. Deleting by selected IDs makes the ceiling apply to actual rows. |
| Tool results | Give each scheduled cleanup or sharing call its own completion. Return the existing response after its final turn. Settle the caller on refusal, terminal failure, cancellation or shutdown. | Both tool paths currently await and return the operation result. Waiting outside the lane allows continuations and other work to run. |
| Logs | Keep the 16,384-entry default and the 2,000-row flush cap. Queue another flush after a successful batch when records remain. Verify that 10,000 distinct records reach storage after a blocked lane resumes. | Checking the queue alone misses losses during writes. A 10,000-record backlog needs at least five flush turns, and a full buffer may retain 30–100 MB. |
| Foreground embedding | Keep search and the first chunk of `add_memory` on their request paths. Count background executor turns in the two-task limit. | The memory store already awaits these embeddings. Foreground requests and model worker threads can still add CPU load. |
| Shutdown | Stop regular flush admission before the final bounded attempt. Record a skipped attempt if a regular flush still owns the sink at the deadline. | The host can bound its wait even when a running operation cannot stop at the deadline. A second flush cannot safely assume ownership of the same sink. |

The proposal fits the current .NET layers. Keep queueing, coordination and SQLite work in Infrastructure.
Keep the degradation policy in Core and the tool adapter responsible for access checks and returning the
result. Check sweep access and eligibility at the point of mutation as well as at the tool boundary.

## Validation during implementation

Use deterministic barriers for the vacuum tests and a fake clock for cadence and shutdown. Test sweep
pages with sparse eligibility and multiple projects. Confirm that a page with zero deletions still makes
progress. After the blocked-log test passes, measure retained heap and log catch-up time with representative
messages. The Windows CPU profile remains the evidence needed to judge CPU load and foreground latency.

## Source checked

- [Maintenance jobs](../../../../src/AiRaccoon.Infrastructure/Maintenance/MaintenanceJobs.cs)
- [Sweep task](../../../../src/AiRaccoon.Infrastructure/Degradation/SweepTask.cs) and [sweep service](../../../../src/AiRaccoon.Infrastructure/Degradation/SweepService.cs)
- [Maintenance tools](../../../../src/AiRaccoon/Tools/MaintenanceTools.cs)
- [Log flusher](../../../../src/AiRaccoon.Infrastructure/Logging/LogFlusher.cs) and [log limits](../../../../src/AiRaccoon.Core/Memory/LogConfigKeys.cs)
- [Foreground embedding paths](../../../../src/AiRaccoon.Infrastructure/Sqlite/Memory/SqliteMemoryStore.cs)
