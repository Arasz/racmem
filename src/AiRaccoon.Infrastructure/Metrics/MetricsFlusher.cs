using AiRaccoon.Infrastructure.Execution;
using AiRaccoon.Core.EventPump;
using System.Diagnostics;
using AiRaccoon.Core.Memory;
using AiRaccoon.Core.Metrics;
using AiRaccoon.Core.Observability;
using AiRaccoon.Infrastructure.Maintenance;
using AiRaccoon.Infrastructure.Sqlite;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Logging;

namespace AiRaccoon.Infrastructure.Metrics;

/// <summary>
///     Fixed-interval background flusher (docs/plans/2026-08-15-performance-metrics-implementation.md,
///     WP3): on every tick, drains the buffer and batch-writes it. Only when that batch was
///     non-empty, it also records its own flush duration, batch size, cumulative drop count, the
///     buffer's live fill and the cumulative abandoned-row count directly to the store (F7 owner
///     ruling: no self-metrics for an empty run) — never through the buffer, so it cannot recurse by
///     construction. A pass is bounded by <see cref="PassDeadline" /> as well as the buffer's own row
///     bound, and a transient BUSY/LOCKED failure is retried on the store's committed prefix only
///     (ADR-0156 (a)), never on the whole batch.
/// </summary>
public sealed partial class MetricsFlusher(
    IMeasurementBuffer buffer,
    IMetricsStore store,
    ISettingsStore settings,
    TimeProvider timeProvider,
    IOperationTelemetry telemetry,
    IEventPump<MetricsFlushRequest> pump,
    ILogger<MetricsFlusher> logger,
    IRuntimeSampler? sampler = null)
    : ILaneTurn
{
    /// <summary>Span name and `operation` tag of one flush pass.</summary>
    internal const string OperationName = "metrics.flush";

    /// <summary>Attempts, at most: the first counts as an attempt too, so this is the retry ceiling, not a retry count.</summary>
    internal const int MaxSaveAttempts = 3;

    /// <summary>
    ///     ADR-0156 (a): a pass's wall-clock bound. Without it, 200 chunk transactions each waiting
    ///     out the 5 s busy timeout would hold a pass for many multiples of the flush interval.
    /// </summary>
    internal static readonly TimeSpan PassDeadline = TimeSpan.FromSeconds(8);

    /// <summary>Caps the shutdown-time final flush so a slow or hanging store can never hang shutdown.</summary>
    internal static readonly TimeSpan ShutdownFlushTimeout = TimeSpan.FromSeconds(5);

    /// <summary>Short and bounded — a convoy on the write lock clears in milliseconds, not seconds; TimeProvider-driven so tests never wait on the real clock.</summary>
    private static readonly TimeSpan SaveRetryDelay = TimeSpan.FromMilliseconds(50);

    /// <summary>Rows drained but not written, cumulative; reported on the next pass whose save succeeded.</summary>
    /// <summary>Most rows one turn takes; ten store chunks.</summary>
    internal const int PassRowCap = 5_000;

    // One writer at a time: the lane's turn and the shutdown flush.
    private readonly SemaphoreSlim _sink = new(1);
    private long _abandonedCount;

    /// <summary>Rows drained but never written, cumulative — the figure <c>metrics.abandoned</c> carries. Test seam.</summary>
    internal long AbandonedCount => Interlocked.Read(ref _abandonedCount);

    /// <summary>Completed after each flush pass (batch write + self-metrics write); test seam.</summary>
    internal TickSignal Flushes { get; } = new();

    /// <summary>
    ///     A commit makes every other pooled connection rerun the schema pass on its next open, so
    ///     an idle server must not write on every tick.
    /// </summary>
    private static readonly TimeSpan SampleInterval = TimeSpan.FromMinutes(5);

    private long? _sampledAt;
    private long _reportedLoss;

    /// <summary>A failed sample costs one reading, never the flush.</summary>
    private void SampleSafe()
    {
        if (_sampledAt is { } last && timeProvider.GetElapsedTime(last) < SampleInterval)
        {
            return;
        }

        _sampledAt = timeProvider.GetTimestamp();
        try
        {
            foreach (var measurement in sampler?.Sample() ?? [])
            {
                buffer.TryEnqueue(measurement);
            }
        }
        catch (Exception ex)
        {
            Log.SampleFailed(logger, ex);
        }
    }

    public ILaneTopic CreateTopic() => new LaneTopic<MetricsFlushRequest>(OperationName, pump,
        async (request, cancellationToken) =>
        {
            SampleSafe();
            if (await FlushOnceAsync(cancellationToken))
            {
                pump.TryEnqueue(request);
            }
        // No lag row: it would be in the buffer for the next turn, so an idle server would never stop writing.
        }, PassDeadline, timeProvider, recorder: null, logger);

    public ICadenceTrigger CreateTrigger() => new CadenceTrigger<MetricsFlushRequest>(pump, new MetricsFlushRequest(),
        cancellationToken => new ValueTask<TimeSpan>(ReadFlushIntervalSafeAsync(cancellationToken)), timeProvider,
        logger);

    /// <summary>
    ///     Writes whatever is still buffered as the host stops — without this, a session that never lives to
    ///     the next tick writes zero rows. Bounded by <see cref="ShutdownFlushTimeout" /> and
    ///     <paramref name="cancellationToken" />; what is left is counted as abandoned.
    /// </summary>
    internal async Task FlushAtShutdownAsync(CancellationToken cancellationToken)
    {
        using var timeoutCts = new CancellationTokenSource(ShutdownFlushTimeout, timeProvider);
        using var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, timeoutCts.Token);
        try
        {
            // A pass is capped, so repeat while the buffer still shrinks.
            long queued;
            do
            {
                queued = buffer.QueuedCount;
                await FlushOnceAsync(linkedCts.Token);
            } while (buffer.QueuedCount > 0 && buffer.QueuedCount < queued && !linkedCts.IsCancellationRequested);
        }
        catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
        {
            Log.ShutdownFlushTimedOut(logger);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            // The host's own shutdown token fired, not our timeout: nothing more to log.
        }
        catch (Exception ex)
        {
            Log.ShutdownFlushFailed(logger, ex);
        }

        Interlocked.Add(ref _abandonedCount, buffer.QueuedCount);
    }

    /// <summary>One flush pass: drain the buffer, batch-write it, then record self-metrics directly. Test seam.</summary>
    internal async Task<bool> FlushOnceAsync(CancellationToken cancellationToken)
    {
        await _sink.WaitAsync(cancellationToken);
        try
        {
            return await FlushBatchAsync(cancellationToken);
        }
        finally
        {
            _sink.Release();
        }
    }

    private async Task<bool> FlushBatchAsync(CancellationToken cancellationToken)
    {
        using var pass = telemetry.Begin(OperationName);
        var start = timeProvider.GetTimestamp();
        var fillAtDrain = buffer.QueuedCount;
        var batch = buffer.DrainUpTo(PassRowCap);

        // Runtime samples arrive on every tick, so they alone are not work worth a span.
        var hasWork = batch.Any(m => !RuntimeMetricsSampler.IsSample(m.Name));
        if (hasWork)
        {
            // A flush that persisted buffered measurements is always worth reading, unlike an
            // idle one (WP13 span-volume fix, SweepHostedService's precedent): NoteWork only
            // fires here, never unconditionally. At this cadence (default 30s) —
            // spanning every idle tick would flood span storage for no reason.
            pass.NoteWork();
        }

        var (batchFailure, consumed) = await TrySaveBatchAsync(batch, cancellationToken);

        // Rows drained but not written leave the buffer without moving DroppedCount, so they are
        // counted here, and the value reported is read after the add: the pass that lost the rows is
        // the pass that reports them, and the counter still carries them into every later pass
        // (ADR-0156 (a)/(d)).
        var unwritten = batch.Count - consumed;
        if (batchFailure is not null && unwritten > 0)
        {
            Interlocked.Add(ref _abandonedCount, unwritten);
        }

        var abandonedSoFar = Interlocked.Read(ref _abandonedCount);

        // F7 (owner ruling): self-metrics are worth a row under exactly the condition NoteWork()
        // already uses above — an empty run gets no self-metrics either, not just no span. A pass the
        // host cancelled writes none at all: the bank is going away with the process, and an
        // intentional shutdown is not a self-instrumentation failure worth a warning about. The
        // abandoned count still stands in the field the next pass reports from.
        // A lost row is reported even when the pass held only samples.
        var loss = buffer.DroppedCount + abandonedSoFar;
        var reports = batch.Count > 0 && (hasWork || loss > _reportedLoss) && !cancellationToken.IsCancellationRequested;
        var selfMetricsFailure = reports
            ? await RecordSelfMetricsAsync(start, batch.Count, fillAtDrain, abandonedSoFar, cancellationToken)
            : null;
        if (reports && selfMetricsFailure is null)
        {
            _reportedLoss = loss;
        }

        Flushes.Increment();

        var failure = batchFailure ?? selfMetricsFailure;
        if (failure is not null)
        {
            pass.Failed(failure);
        }
        else
        {
            pass.Succeeded();
        }

        return batchFailure is null && batch.Count == PassRowCap;
    }

    /// <summary>
    ///     Retries a transient BUSY/LOCKED failure on what the store has consumed, never on what it
    ///     committed: the two differ by the rows the save-time allowlist rejected, so skipping the
    ///     committed count alone re-offers rows a committed chunk already holds (ADR-0156 (a)).
    /// </summary>
    /// <returns>The failure (null on success) and how much of the batch the store is finished with.</returns>
    private async Task<(Exception? Failure, int Consumed)> TrySaveBatchAsync(
        IReadOnlyList<Measurement> batch, CancellationToken cancellationToken)
    {
        if (batch.Count == 0)
        {
            return (null, 0);
        }

        var consumed = 0;
        for (var attempt = 1; attempt <= MaxSaveAttempts; attempt++)
        {
            IReadOnlyList<Measurement> remainder = consumed == 0 ? batch : batch.Skip(consumed).ToArray();
            MetricsSaveResult result;
            try
            {
                result = await store.SaveBatchAsync(remainder, cancellationToken);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex)
            {
                Log.FlushFailed(logger, ex, batch.Count - consumed);
                return (ex, consumed);
            }

            var failure = result.Failure;
            if (failure is OperationCanceledException && cancellationToken.IsCancellationRequested)
            {
                throw failure;
            }

            consumed += result.Consumed;
            if (failure is null)
            {
                return (null, consumed);
            }

            if (failure is SqliteException busy && busy.IsBankBusy() && attempt < MaxSaveAttempts)
            {
                // SQLITE_BUSY / SQLITE_LOCKED: the same write-lock convoy WP12 shortens elsewhere.
                // Retried silently — only the final failure (below) is worth a log line.
                try
                {
                    await Task.Delay(SaveRetryDelay, timeProvider, cancellationToken);
                }
                catch (OperationCanceledException ex)
                {
                    // Shutdown began inside the backoff. The rows the batch still owes are
                    // abandoned, and the pass that abandons them counts them: throwing out of here
                    // skips that count entirely (ADR-0156 (a)/(d)).
                    return (ex, consumed);
                }

                continue;
            }

            Log.FlushFailed(logger, failure, batch.Count - consumed);
            return (failure, consumed);
        }

        // Unreachable: MaxSaveAttempts >= 1 guarantees the loop above always returns on its final
        // iteration (the BUSY/LOCKED retry branch is unreachable there).
        throw new UnreachableException();
    }

    /// <summary>
    ///     Written directly to the store — never through <see cref="IMeasurementBuffer" /> or
    ///     <see cref="IMeasurementRecorder" /> — so a flush cannot recurse into itself, and self-metrics
    ///     land even when the buffer is at capacity (AC5).
    /// </summary>
    private async Task<Exception?> RecordSelfMetricsAsync(long start, int batchSize, long fillAtDrain, long abandoned,
        CancellationToken cancellationToken)
    {
        var now = timeProvider.GetUtcNow();
        var durationMs = timeProvider.GetElapsedTime(start).TotalMilliseconds;
        const string selfMetricsProjectId = MetricsConfigKeys.SelfMetricsProjectId;
        Measurement[] selfMetrics =
        [
            new("metrics.flush.duration_ms", MeasurementKind.Histogram, durationMs, "ms", now, selfMetricsProjectId),
            new("metrics.flush.batch_size", MeasurementKind.Gauge, batchSize, "count", now, selfMetricsProjectId),
            new("metrics.dropped", MeasurementKind.Counter, buffer.DroppedCount, "count", now, selfMetricsProjectId),
            new(MetricsConfigKeys.BufferFillMetricName, MeasurementKind.Gauge, fillAtDrain, "count", now,
                selfMetricsProjectId),
            new(MetricsConfigKeys.AbandonedMetricName, MeasurementKind.Counter, abandoned, "count", now,
                selfMetricsProjectId)
        ];

        try
        {
            var result = await store.SaveBatchAsync(selfMetrics, cancellationToken);
            if (result.Failure is null)
            {
                return null;
            }

            Log.SelfMetricsWriteFailed(logger, result.Failure);
            return result.Failure;
        }
        catch (OperationCanceledException ex)
        {
            // A deadline- or shutdown-cancelled self-metrics write is a failed pass, not a crash:
            // the batch path above already rethrows on host shutdown.
            Log.SelfMetricsWriteFailed(logger, ex);
            return ex;
        }
        catch (Exception ex)
        {
            Log.SelfMetricsWriteFailed(logger, ex);
            return ex;
        }
    }

    internal async Task ApplyBufferCapacitySafeAsync(CancellationToken cancellationToken)
    {
        try
        {
            var raw = await settings.GetSettingAsync(MetricsConfigKeys.BufferCapacityGlobal, cancellationToken);
            buffer.ApplyCapacity(MetricsConfigKeys.ParseBufferCapacity(raw));
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            Log.SettingReadFailed(logger, ex);
        }
    }

    private async Task<TimeSpan> ReadFlushIntervalSafeAsync(CancellationToken cancellationToken)
    {
        try
        {
            var raw = await settings.GetSettingAsync(MetricsConfigKeys.FlushIntervalSecondsGlobal, cancellationToken);
            return TimeSpan.FromSeconds(MetricsConfigKeys.ParseFlushIntervalSeconds(raw));
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            Log.SettingReadFailed(logger, ex);
            return TimeSpan.FromSeconds(MetricsConfigKeys.DefaultFlushIntervalSeconds);
        }
    }

    private static partial class Log
    {
        [LoggerMessage(EventId = 970, Level = LogLevel.Warning,
            Message = "Metrics flush failed for {UnwrittenRows} unwritten row(s); those rows are counted in metrics.abandoned and not retried again")]
        public static partial void FlushFailed(ILogger logger, Exception exception, int unwrittenRows);

        [LoggerMessage(EventId = 975, Level = LogLevel.Warning, Message = "Runtime metrics sample failed")]
        public static partial void SampleFailed(ILogger logger, Exception exception);

        [LoggerMessage(EventId = 971, Level = LogLevel.Warning, Message = "Metrics self-instrumentation write failed")]
        public static partial void SelfMetricsWriteFailed(ILogger logger, Exception exception);

        [LoggerMessage(EventId = 972, Level = LogLevel.Warning,
            Message = "Metrics setting read failed; falling back to the default")]
        public static partial void SettingReadFailed(ILogger logger, Exception exception);

        [LoggerMessage(EventId = 973, Level = LogLevel.Warning,
            Message = "Shutdown metrics flush timed out; some buffered measurements from this session may be lost")]
        public static partial void ShutdownFlushTimedOut(ILogger logger);

        [LoggerMessage(EventId = 974, Level = LogLevel.Warning, Message = "Shutdown metrics flush failed")]
        public static partial void ShutdownFlushFailed(ILogger logger, Exception exception);
    }
}
