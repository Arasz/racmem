# Pump enqueue race — fix plan (PR #1048, head 6c2d4f2c)

## Verdict — CONFIRMED (residual R1 of the lane review plan)

`src/AiRaccoon.Core/EventPump/EventPump.cs:39-53`: `TryEnqueue` claims the key under `_coalesceGate` (`:86-91`) and
then releases the gate. It reserves capacity (`:48`), and on refusal it takes the gate again to remove the key (`:52`).
Between those two locks, `IsQueued` (`:74-80`) returns true for an item that is never queued. If the lane's third
failure of "a" falls in that window, `LaneTopic` keeps the terminal marker. The next accepted "a" is drained and
skipped without running: a lost trigger, with only the `RequestDropped` log of the earlier request. Codex's sequence is right.

## Design — one lock covers claim, reserve, write and rollback on a coalescing pump

- `TryEnqueue`: `if (!_coalesce) return Admit(item);`, then `lock (_coalesceGate) { if (!_inFlight.Add(item)) { coalesced++; return false; } if (!Admit(item)) { _inFlight.Remove(item); return false; } return true; }`.
  `Admit` is today's reserve, write and rollback block (`:48-58`) with no key handling. `ReleaseCoalesceKey` remains only
  for `DrainUpTo`. `TryClaimCoalesceKey` is deleted.
- Result: the key is in `_inFlight` only while the item is in the channel or in a drain between `TryRead` and the key
  release. Every reader of `_inFlight` takes the same gate, so no reader can see a claim that is then rolled back.
- Lock ordering: one lock, `_coalesceGate`. Inside it, `TryWrite` takes the channel's internal lock (gate, then
  channel). `DrainUpTo` calls `TryRead`, which leaves the channel lock, and only then takes the gate. No path takes
  channel, then gate, so a deadlock is not possible. `TryWrite` does not run reader continuations inline, because
  `AllowSynchronousContinuations` is false by default. Confirm this in the BCL docs with context7 before you merge.
- Hot path: the log (`LogBuffer.cs:41`) and metrics (`MeasurementBuffer.cs:17`) pumps do not coalesce. They take the
  `!_coalesce` branch and have no lock, the same as today. The coalescing pumps (embed, 8 slots, and the future lane
  topics) carry low traffic. Today they already lock twice on a refusal. After the fix they lock once, for a little
  longer: one `HashSet.Add`, 2 interlocked ops and a `TryWrite`. ADR-0091 "never blocks" stays true, because no wait
  depends on capacity.
- Rejected: reserve capacity before the claim (a coalesced producer then holds a slot for a moment, which gives other
  producers false capacity drops, and a `TryWrite` refusal still claims and then releases); a version or epoch check in
  `LaneTopic` (more state for the same window); a test-only hook inside `TryEnqueue` (production code for a test).
- Related, accepted: a producer between `TryRead` and the key release in `DrainUpTo` is coalesced into the request
  that is about to run. The run has not started yet, so that run serves the trigger. This is not a loss.

## Test — no deterministic red test without a hook; use an invariant stress test

The window is between two statements inside one method. Without a seam, nothing can stop a thread there. Plan:

`IsQueued_NeverSeesAKeyThatARefusedEnqueueClaimed` (`tests/AiRaccoon.Tests/Unit/EventPump/EventPumpTests.cs`)
- Arrange: `PumpTopic(1, 1, true)`. `TryEnqueue("x")` fills the pump. Thread P loops `TryEnqueue("a")` (always
  refused for capacity). Thread O loops `IsQueued("a")`. Both start on a `Barrier` and stop on the first true from O
  or after 2 s (`Stopwatch`).
- Expected: O never sees true. `CoalescedCount` is 0, and `DroppedCount` equals P's call count.
- Red today: probable, not certain. Before the fix, run it 20 times and record the red count in the PR. If fewer than
  18 of 20 are red, add a 2nd producer thread and record the count again.
- Green after the fix: guaranteed by construction, not by chance. A refused claim never leaves the gate, so O cannot
  see it. This is the evidence that proves the fix. Run it 20 times after the fix: 20 green.
- Mutation: move the rollback `_inFlight.Remove` out of the lock, after `Admit` fails. The test must go red again
  (same rate as today). The existing `EventPumpTests` stay green without changes.
- Category: Unit and Fast. Its upper limit is 2 s, but it normally stops much sooner when red and runs the full 2 s
  when green. If the Fast lane budget does not allow 2 s, make the limit 500 ms and record the red rate again.
