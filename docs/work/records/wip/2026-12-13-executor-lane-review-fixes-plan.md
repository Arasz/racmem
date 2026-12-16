# Executor lane review fixes — plan (PR #1048, head 59c5e210)

Two Codex P2 findings, checked against the source. TDD: write the tests in "Tests first", watch them fail, then make the changes.

## Verdicts

**F1 — CONFIRMED.** `src/AiRaccoon.Core/EventPump/EventPump.cs:79-93`. `Discard` removes the key and decrements `_queued`.
The item stays in the channel until `DrainUpTo` skips it (`EventPump.cs:66-70`). `TryEnqueue` checks `_queued` against
`_capacity` (`:49`), and then `TryWrite` checks the channel bound (`Ceiling`). With `PumpTopic(1, 1, true)`, the sequence
enqueue a, discard a, enqueue b gives a reservation of 1 <= 1, then `TryWrite` fails, so b is counted as dropped.
`QueuedCount` is 0 at that time. With `Ceiling > Capacity`, the hidden items do not refuse b. They take up channel slots
that `QueuedCount` does not show. In a lane, this lasts until the next visit to that topic (after the other topics' turns).

**F2 — CONFIRMED.** `src/AiRaccoon.Infrastructure/Execution/LaneTopic.cs:48-52`. `_failures[request]` is set, and then the
result of `pump.TryEnqueue(request)` is ignored. False has two causes:
- *coalesced* (a copy is pending): keeping the count is correct (ADR-0174 "Failures": keep the highest count);
- *full* (refused by capacity): the request is lost, no log is written, and its count stays. A later independent
  request with an equal value starts at that count and gets fewer than 3 attempts.
A fix that clears the count on every false return breaks the ADR rule. The fix must tell the two causes apart.

## Design

Remove `Discard`. Add one read-only query, `bool IsQueued(T item)`, to `IEventPump<T>`. On a coalescing topic, it is
true when the item's key is held. On a non-coalescing topic, it is always false. The lane keeps a "dropped" marker
(`_failures[r] = MaxAttempts`) and does not remove the pending copy from the pump. When the lane drains a marked request,
it removes the marker and skips the request without running it. This fixes both findings:
- F1 goes away: no item is ever hidden. The duplicate stays a normal queued item until the lane drains it.
- F2: a refused retry with `!IsQueued` is a capacity loss. Clear the count and log it. With `IsQueued`, keep the count.
Race note: only the owning lane drains, so a key that is held at the check stays held until this lane drains it.
Residual (not fixed, R1 below): a producer's `TryEnqueue` holds the key for a moment before a capacity refusal.

Rejected:
- *Fix `Discard` (also decrement in the channel / skip-count)*: you cannot take an item out of the middle of a `Channel<T>`.
  A "tombstone" count adds a second hidden fill that `QueuedCount` and `ApplyCapacity` must both respect.
- *Unbounded channel*: breaks ADR-0091 ("never grows").
- *Local retry slot in `LaneTopic`*: a copy that arrives during the turn is queued too, so the request runs twice. It also
  still cannot drop the pending copy without help from the pump.
- *Compare `DroppedCount`/`CoalescedCount` before and after*: other producers change those counters, so the result races.
- *`TryEnqueue` returns an enum*: changes every caller (about 10 source files) for one consumer.

## Tests first (`tests/AiRaccoon.Tests/Unit/Execution/LaneTests.cs`, reuse `Running`/`IdleAsync`)

T1 `ADroppedRequestsCopy_IsCountedWhileItWaits_AndIsSkippedNotRun` (F1)
- Arrange: lane `[A, B]`. Pump A is `PumpTopic(1, 1, true)`. B's run sets TCS `entered`, then awaits TCS `gate`.
  "a" on A always throws. Its 3rd run calls `A.TryEnqueue("a")` and `B.TryEnqueue("hold")`, then throws. Only "a" is
  queued at the start. The test awaits `entered`, so the lane sits in B's turn right after the 3rd failure.
- Expected, while B is held: `A.QueuedCount` is 1 (the copy is visible), and `A.TryEnqueue("b")` is false, which that
  count explains. Release `gate`, then `IdleAsync(A, B)`: "a" ran exactly 3 times, and `A.TryEnqueue("b")` is true.
- Fails today: `Discard` set `QueuedCount` to 0 while the item still fills the 1-slot channel. That is the hidden fill
  that Codex reports.
- Note: the copy holds its slot for at most one lane round. This is accepted, and it is honest in `QueuedCount`.

T2 `ARetryRefusedByAFullQueue_IsDropped_AndALaterRequestGetsThreeAttempts` (F2)
- Arrange: pump `PumpTopic(1, 1, true)`. "a" always throws. Its 2nd run first calls `pump.TryEnqueue("x")`, which
  fills the pump, so the 2nd retry is refused. (On the 1st run no count exists yet, so the fill must be on run 2.)
  "x" succeeds. Count the runs of "a". Start the lane, `IdleAsync`, then `pump.TryEnqueue("a")`, `IdleAsync`.
- Expected: "a" ran 5 times (2 + a fresh 3). `pump.DroppedCount` is 1.
- Fails today: the left-over count 2 is inherited, so the fresh "a" runs once (3 in total).

T3 `ACopySentDuringEveryFailedTurn_StillRunsThreeTimes` (guard for the ADR "keep the count" rule)
- Arrange: `Pump()` (16). Runs 1-5 call `pump.TryEnqueue(request)` and then throw. Later runs only throw, so a
  mutant stops quickly.
- Expected: after `IdleAsync`, it ran exactly 3 times. The existing `ADuplicateSentDuringTheThirdAttempt_...` covers
  only the 3rd attempt.
- Passes today. It is a guard for the fix, not a red-first test. Say so in the PR.

T4 `IsQueued_IsTrueOnlyWhileAnItemWaits` (`tests/AiRaccoon.Tests/Unit/EventPump/EventPumpTests.cs`)
- Coalescing (8, 8): false before enqueue, true after, false after `DrainUpTo`. Capacity (1, 1): the 2nd distinct item
  is refused, and `IsQueued` of it is false. Non-coalescing: false after enqueue.
- Fails today: does not compile (the member does not exist). That is the red step for a new member.

Delete `Discard_RemovesAPendingItem_AndASecondEnqueueIsDeliveredOnce` (`EventPumpTests.cs:19-34`).
The existing `ADuplicateSentDuringTheThirdAttempt_...` must stay green without changes. It covers "a later one starts fresh".

## Changes by file

1. `src/AiRaccoon.Core/EventPump/IEventPump.cs` — replace `Discard` with
   `/// <summary>True while an equal item waits on a coalescing topic; always false on a topic that does not coalesce.</summary> bool IsQueued(T item);`
2. `src/AiRaccoon.Core/EventPump/EventPump.cs` — `DrainUpTo` goes back to the base shape (decrement, `ReleaseCoalesceKey`,
   add; remove the skip at `:66-70`). Delete `Discard` and `TryReleaseCoalesceKey`. Add
   `IsQueued => lock (_coalesceGate) { _inFlight.Contains(item) }`. (A non-coalescing pump never claims a key, so the
   set stays empty and the result is false. No `_coalesce` check is needed.)
3. `tests/AiRaccoon.Tests/TestHelpers/NullEmbedDrainPump.cs` — replace the `Discard` stub with `IsQueued => false`.
4. `src/AiRaccoon.Infrastructure/Execution/LaneTopic.cs`
   - `RunOneAsync`: after the drain, `if (_failures.GetValueOrDefault(request) >= MaxAttempts) { _failures.Remove(request); return true; }`.
     Return true (the visit used the request). Do not drain again.
   - `Retry` when `failures < MaxAttempts`: `Log.TurnFailed`. Then, if `pump.TryEnqueue(request) || pump.IsQueued(request)`,
     set `_failures[request] = failures`. Otherwise `_failures.Remove(request)` and `Log.RetryRefused(logger, name, failures, exception)`.
   - Terminal branch: `Log.RequestDropped`. Then, if `pump.IsQueued(request)`, set `_failures[request] = MaxAttempts`.
     Otherwise `_failures.Remove(request)`.
   - New `[LoggerMessage(EventId = 543, Level = LogLevel.Error, Message = "Request {Topic} lost: retry refused, queue full, after {Attempts} failures")]`.
   - Class summary: "...the third failure drops it; a copy sent meanwhile is skipped when it is drained."
5. `docs/reference/logging-event-ids.md:17,258` — 541-543, count 243 to 244 (remeasure with the documented command).
6. The changelog line in `docs/changelog/6.1.0-...md` stays as it is (nothing is wired, and the behavior is unreleased).

## Mutations (each must turn its test red)

- T1: remove the marker skip in `RunOneAsync`, so "a" runs a 4th time. Also: put back a `_queued` decrement for the
  copy (today's `Discard`), so `QueuedCount` is 0 while it is held.
- T2: delete `_failures.Remove(request)` in the refused branch. The count 1 stays, so the fresh "a" runs 2 times (4 in total).
- T3: drop `|| pump.IsQueued(request)`, so the count is cleared on each coalesced retry, and it runs more than 3 times.
  In the terminal branch, always call `_failures.Remove`, so the copy runs again as a fresh request.
- T4: make `IsQueued` return `true` (fails the after-drain, refused and non-coalescing assertions). Make
  `DrainUpTo` skip `ReleaseCoalesceKey` (fails the after-drain assertion).

## Related checks

- R1 (residual, not fixed): `TryEnqueue` claims the key (`EventPump.cs:39`) before the capacity check. A concurrent
  producer refused for capacity holds the key for a moment. A lane check in that moment sees `IsQueued` true and keeps a
  stale count or marker. To close it, hold `_coalesceGate` across claim, reserve and write on coalescing topics. This is
  out of scope unless the reviewer asks. It cannot be tested deterministically.
- R2: `_failures` is keyed by value. On a non-coalescing pump, equal separate items share a count. No lane uses one yet
  (`grep "new PumpTopic("`: only the log and metrics pumps are non-coalescing, and they are not lane topics). When the
  wiring PR adds topics, require coalescing pumps there.
- R3: cancellation loses the drained request. This is accepted, because the ADR "Queue refusal ... cancellation and
  shutdown" rule settles callers at shutdown.
- Simpler shape? Yes. Removing `Discard` makes the pump diff almost zero (one query). It removes F1 by construction.
