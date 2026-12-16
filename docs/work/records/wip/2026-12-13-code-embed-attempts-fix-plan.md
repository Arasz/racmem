# Fix plan: a code-engine outage must not charge row attempts (PR #1049 review)

Date: 2026-12-13. Branch `task/air-embed-batch-continues-by-selected`, head 56b6c021.

## Verdict: the finding is correct

- `src/AiRaccoon.Infrastructure/Embedding/CodeEmbedder.cs:204-230` (`EmbedRowByRowAsync`) charges
  `IncrementCodeEmbedAttempts` on every row failure (216-219). It does not check the engine first.
- `EntryEmbedder.cs:476-505` probes the engine on the first row failure (`EngineAnswersAsync`, 507-520).
  If the probe fails, it rethrows and charges no row. ADR-0119 (line "An outage charges no row
  (differs from the code corpus)") records that the code corpus was left out on purpose.
- `EmbedDrainTask.cs:118` now requeues when `batch.Selected >= rowsPerRun`, also when `Embedded == 0`.
  Before the PR, a zero-embed batch waited for the 15 s poll: an outage abandoned about 128 rows
  per 45 s. Now passes run back to back: 3 turns abandon the first 128 rows, and the next turns do the
  same across the backlog in seconds. The PR did not cause the defect, but it makes it much faster.
- `SelectAllPendingCodeForEmbed` orders by id with `embed_attempts < 3`, so the same rows are
  charged on each turn until they drop out.

## Chosen design: mirror the EntryEmbedder probe in CodeEmbedder

On the first row failure in `EmbedRowByRowAsync`, probe the engine with a fixed text. If the probe
fails, rethrow the row's exception and charge nothing. If it answers, charge the row (as today).
A thrown pass never reaches `EmbedDrainTask.cs:118`, so an outage does not requeue. The 15 s poll
retries with no cost to the rows. The drain rule from ADR-0174 ("a full batch is measured by rows
selected") stays as it is.

## Options rejected

- **Drain only: `batch.Selected >= rowsPerRun && batch.Embedded > 0`.** One line, and it keeps the
  motivating case (127 of 128 embed). It loses: (1) a full batch where all rows fail (128 poison
  rows, or a partial outage) waits for the poll, which goes against ADR-0174 line 44-45;
  (2) it does not stop the abandonment. The poll still charges 128 healthy rows every 45 s in an
  outage, which is the pre-PR defect. It only slows the defect down.
- **Both changes.** Not necessary: when the probe fails, the pass throws and does not requeue.
- **A shared probe helper for both embedders.** Two small copies of a 10-line method. Do not extract.

## Failing tests to write first

1. `CodeEmbedderPoisonLoggingTests.EmbedPendingBatchAsync_EngineDown_ChargesNoRowAndFailsThePass`
   - Arrange: activate code model, seed 2 healthy rows. `FakeCodeEmbeddingService.OnGenerateAsync =
     () => throw new InvalidOperationException("engine down")` (the hook runs inside every call, the
     probe included, so the fake needs no change).
   - Act: call `EmbedPendingBatchAsync(connection, 32, ct)` `MaxEmbedAttempts + 2` times. Then set
     `OnGenerateAsync = null` and call one more time.
   - Expected: each outage call throws `InvalidOperationException`. `embed_attempts` is 0 on both
     rows. No log at Warning or above. The last call returns `Embedded == 2`.
   - Fails today: the call returns `EmbedBatch(2, 0)` and does not throw, attempts reach 3, two
     Error logs (event 423) are written, and the last call selects nothing (`Embedded == 0`).
2. `EmbedDrainContinuousTests.AFullCodeBatchThatThrows_DoesNotReSignal` (guard; passes today)
   - Arrange: stub code embedder throws on a full budget; enqueue one Code request.
   - Expected: after `DrainOnceAsync`/`RunAsync`, `pump.DrainUpTo(1)` is empty.
   - Why: it pins the property the chosen design depends on (a thrown pass does not requeue).

Existing tests keep the "probe answers, so charge the poison row" side:
`EmbedPendingBatchAsync_RowCannotEmbed_LogsAWarningCarryingTheException` and
`EmbedPendingBatchAsync_RowCrossesTheAttemptCeiling_LogsAnErrorNamingTheRow` (probe text is not poison).

## Code changes by file

- `src/AiRaccoon.Infrastructure/Embedding/CodeEmbedder.cs`
  - Add `private const string EngineProbeText = "ai-raccoon code engine probe";`.
  - `EmbedRowByRowAsync`: add `var engineAnswers = false;`. Set it to true after a row embeds. In
    the catch, when `!engineAnswers`, call `EngineAnswersAsync`. If false, call
    `ExceptionDispatchInfo.Throw(ex)`. Then charge the row as today.
  - Add `EngineAnswersAsync(generator, cancellationToken)`. It sends `[EngineProbeText]` and returns
    false on any exception except `OperationCanceledException`. The slice text is already
    `DocumentText`-wrapped at line 91. Pass `settings` in if the probe must be wrapped the same way.
  - Update the `EmbedRowByRowAsync` doc comment (1-3 lines): an outage charges no row.
- `docs/adr/0119-poison-memory-rows-are-isolated-and-abandoned.md`: amend the "differs from the code
  corpus" bullet. The code corpus now probes too (dated amendment line, reason: drain requeue
  from ADR-0174 made the outage cost immediate).
- `docs/changelog/6.1.0-one-scheduler-runs-background-tasks.md` (already in this PR): one line about this fix.
- `EmbedDrainTask.cs`: no change. Update the comment at 116-117 only if it then says less than
  "failed rows stop being selected after their third attempt; an engine outage throws instead".

## Mutations that prove each test

- Test 1: make `EngineAnswersAsync` always return true (or remove the `!engineAnswers` branch). It
  must go red on "throws" and on `embed_attempts == 0`.
- Test 1, recovery half: charge the row before the probe. It must go red on `embed_attempts == 0`.
- Test 2: move `pump.TryEnqueue(request)` in `EmbedDrainTask.DrainOnceAsync` into a `finally`.
  It must go red.
- Existing poison tests: make `EngineAnswersAsync` always return false. Both must go red (throw
  instead of charge).
