using AiRaccoon.Infrastructure.Execution;
using AiRaccoon.Core.EventPump;
using AiRaccoon.Core.Memory;
using AiRaccoon.Core.Metrics;
using AiRaccoon.Core.Observability;
using AiRaccoon.Infrastructure.Maintenance;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace AiRaccoon.Infrastructure.Logging;

/// <summary>
///     Drains the log buffer in bounded passes on lane 2 and writes rows to the bank. It reports failures without
///     stopping the host or re-queuing rows that the store did not write.
/// </summary>
public sealed partial class LogFlusher(
    ILogBuffer buffer,
    ILogStore store,
    ISettingsStore settings,
    LogLevelFloor minimumLevel,
    TimeProvider timeProvider,
    IOperationTelemetry telemetry,
    IMeasurementRecorder recorder,
    IEventPump<LogFlushRequest> pump,
    ILogger<LogFlusher> logger)
    : IHostedLifecycleService, ILaneTurn
{
    /// <summary>Span name and `operation` tag of one flush pass.</summary>
    internal const string OperationName = "logs.flush";

    /// <summary>Expected time of one pass; a longer one is reported, not cancelled.</summary>
    internal static readonly TimeSpan PassDeadline = TimeSpan.FromSeconds(LogConfigKeys.PassDeadlineSeconds);

    /// <summary>Caps the shutdown-time final flush so a slow or hanging store can never hang shutdown.</summary>
    internal static readonly TimeSpan ShutdownFlushTimeout = TimeSpan.FromSeconds(5);

    private static readonly LogLevel FallbackMinimumLevel = LogLevel.Warning;

    // One writer at a time: the lane's turn and the shutdown flush.
    private readonly SemaphoreSlim _sink = new(1);
    private long _droppedRows;
    private long _reportedRefusals;

    /// <summary>Where a loss is reported; stderr in the product, a StringWriter in tests.</summary>
    internal TextWriter StandardError { get; init; } = Console.Error;

    public ILaneTopic CreateTopic() => new LaneTopic<LogFlushRequest>(OperationName, pump,
        async (request, cancellationToken) =>
        {
            // Only after a full batch was saved: an unconditional follow-up would spin on a failing store.
            if (await FlushOnceAsync(cancellationToken))
            {
                pump.TryEnqueue(request);
            }
        // No lag row: one per turn would make the metrics flush commit on an idle server.
        }, PassDeadline, timeProvider, recorder: null, logger);

    public ICadenceTrigger CreateTrigger() => new CadenceTrigger<LogFlushRequest>(pump, new LogFlushRequest(),
        cancellationToken => new ValueTask<TimeSpan>(ReadFlushIntervalSafeAsync(cancellationToken)), timeProvider,
        logger);

    // Before any StartAsync, so the configured capacity is in force before the first turn.
    public Task StartingAsync(CancellationToken cancellationToken) => ApplyBufferCapacitySafeAsync(cancellationToken);

    public Task StartAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    public Task StartedAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    public Task StoppingAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    /// <summary>
    ///     Runs after every service has stopped, so their last log entries are written too. Bounded by
    ///     <see cref="ShutdownFlushTimeout" /> on the timer's own <see cref="TimeProvider" />, and what
    ///     the pass drained but could not write is counted, never silently lost.
    /// </summary>
    public async Task StoppedAsync(CancellationToken cancellationToken)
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
        catch (OperationCanceledException)
        {
            // Held by someone else: our own pass releases the sink on the way out.
            if (_sink.CurrentCount == 0)
            {
                Log.SinkStillOwned(logger);
            }
        }
        catch (Exception ex)
        {
            Log.ShutdownFlushFailed(logger, ex);
        }

        // Whatever the final pass could not take is still in the pump — the store was unavailable, or
        // the pass deadline stopped it before the drain. Those entries die with the process, so they
        // are counted here; a pass that drained them already counted them itself.
        var abandoned = (int)buffer.QueuedCount;
        if (abandoned > 0)
        {
            CountAbandonedAtShutdown(abandoned);
        }
    }

    /// <summary>Signals after each flush pass.</summary>
    internal TickSignal Flushes { get; } = new();

    /// <summary>One flush pass. Test seam: the periodic loop and shutdown both go through it.</summary>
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
        await RefreshMinimumLevelSafeAsync(cancellationToken);
        ReportPumpRefusals();

        if (!await IsStoreAvailableSafeAsync(cancellationToken))
        {
            // Nothing was drained: the entries are still in the pump, so nothing is lost and nothing
            // needs counting. Draining first is the defect this gate exists to prevent.
            Log.StoreUnavailable(logger);
            pass.Succeeded();
            Flushes.Increment();
            return false;
        }

        var batch = buffer.DrainUpTo(LogConfigKeys.PassRowCap);
        if (batch.Count == 0)
        {
            pass.Succeeded();
            Flushes.Increment();
            return false;
        }

        pass.NoteWork();
        pass.RecordRows(batch.Count);
        var saved = false;

        try
        {
            var snapshotId = await store.GetOrCreateSnapshotAsync(cancellationToken);
            var save = await store.SaveBatchAsync([.. batch.Select(entry => entry with { SnapshotId = snapshotId })],
                cancellationToken);
            if (save.Failure is null)
            {
                saved = true;
                pass.Succeeded();
            }
            else
            {
                // A chunk failure leaves the earlier chunks committed, so only the unwritten
                // remainder is a loss. The rows are dropped, not re-queued: a re-queue into a full
                // pump is how a sink becomes a leak.
                var unwritten = batch.Count - save.Committed;
                if (unwritten > 0)
                {
                    CountDropped(unwritten, save.Failure);
                }

                pass.Failed(save.Failure);
            }
        }
        catch (Exception ex)
        {
            // Anything thrown before the first chunk (the snapshot, the settings read, the connection)
            // committed nothing, so the whole drained batch is the remainder. A cancelled pass is the
            // same shape.
            CountDropped(batch.Count, ex);
            pass.Failed(ex);
        }

        Flushes.Increment();
        return saved && batch.Count == LogConfigKeys.PassRowCap;
    }

    private async Task<bool> IsStoreAvailableSafeAsync(CancellationToken cancellationToken)
    {
        try
        {
            return await store.IsAvailableAsync(cancellationToken);
        }
        catch (Exception)
        {
            return false;
        }
    }

    /// <summary>
    ///     Reports a loss where the failing store cannot swallow it: stderr and the measurement buffer,
    ///     which the metrics flusher writes to a different table on its own pass. Every write here is
    ///     guarded — a loss report is the last place allowed to throw, because a closed stderr throws
    ///     inside the caller's own catch and the exception would then leave the flush loop.
    /// </summary>
    private void CountDropped(int rows, Exception exception)
    {
        // One number for every row the sink lost: this write's failures plus whatever the pump itself
        // refused at its cap, which the pump counted on its own.
        var refused = buffer.DroppedCount;
        var total = Interlocked.Add(ref _droppedRows, rows) + refused;
        try
        {
            Log.FlushFailed(logger, exception, rows);
        }
        catch (Exception)
        {
            // A logger that throws must not become the failure it was reporting.
        }

        WriteStandardError(
            $"ai-raccoon: dropped {rows} log {(rows == 1 ? "entry" : "entries")} — the bank log sink write failed ({exception.GetType().Name}: {exception.Message}); {total} lost since start");
        RecordDroppedTotal(total, refused);
    }

    /// <summary>
    ///     Reports the entries shutdown left in the pump, where the failing store cannot swallow them.
    ///     Same shape as <see cref="CountDropped" />: the cumulative total already includes the pump's
    ///     own refusals, and the entries still queued are a new loss.
    /// </summary>
    private void CountAbandonedAtShutdown(int rows)
    {
        var refused = buffer.DroppedCount;
        var total = Interlocked.Add(ref _droppedRows, rows) + refused;
        try
        {
            Log.ShutdownAbandoned(logger, rows);
        }
        catch (Exception)
        {
            // A logger that throws must not become the failure it was reporting.
        }

        WriteStandardError(
            $"ai-raccoon: dropped {rows} log {(rows == 1 ? "entry" : "entries")} at shutdown — the sink could not write them; {total} lost since start");
        RecordDroppedTotal(total, refused);
    }

    /// <summary>Entries the full pump refused since the last report; a healthy store never surfaces them otherwise.</summary>
    private void ReportPumpRefusals()
    {
        var refused = buffer.DroppedCount;
        var fresh = refused - ClaimRefusals(refused);
        if (fresh <= 0)
        {
            return;
        }

        var total = Interlocked.Read(ref _droppedRows) + refused;
        WriteStandardError(
            $"ai-raccoon: the bank log buffer was full and refused {fresh} entries; {total} lost since start");
        RecordDroppedTotal(total, refused);
    }

    /// <summary>Raises the reported watermark to <paramref name="refused" />, never lowers it; returns the old one.</summary>
    private long ClaimRefusals(long refused)
    {
        long seen;
        do
        {
            seen = Interlocked.Read(ref _reportedRefusals);
        } while (refused > seen && Interlocked.CompareExchange(ref _reportedRefusals, refused, seen) != seen);

        return seen;
    }

    /// <summary><paramref name="refused" /> is the refusal count <paramref name="total" /> was built from.</summary>
    private void RecordDroppedTotal(long total, long refused)
    {
        ClaimRefusals(refused);
        try
        {
            recorder.Record(new Measurement(LogConfigKeys.DroppedMetricName, MeasurementKind.Counter, total,
                "count", timeProvider.GetUtcNow(), MetricsConfigKeys.SelfMetricsProjectId));
        }
        catch (Exception ex)
        {
            // Recording is best-effort diagnostics: the stderr line is already the record of the loss.
            WriteStandardError(
                $"ai-raccoon: the loss count could not be recorded in the measurement buffer ({ex.GetType().Name}: {ex.Message})");
        }
    }

    /// <summary>A stderr whose reader has gone away throws on write; that must never fail a pass.</summary>
    private void WriteStandardError(string message)
    {
        try
        {
            StandardError.WriteLine(message);
        }
        catch (Exception)
        {
            // The loss is already counted in logs.dropped; a closed pipe is not a second failure.
        }
    }

    private async Task RefreshMinimumLevelSafeAsync(CancellationToken cancellationToken)
    {
        try
        {
            var raw = await settings.GetSettingAsync(LogConfigKeys.MinimumLevelGlobal, cancellationToken);
            minimumLevel.Level = ParseLevel(LogConfigKeys.ParseMinimumLevel(raw));
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            minimumLevel.Level = FallbackMinimumLevel;
            Log.MinimumLevelReadFailed(logger, ex);
        }
    }

    private static LogLevel ParseLevel(string name) =>
        Enum.TryParse<LogLevel>(name, ignoreCase: true, out var level) && Enum.IsDefined(level)
            ? level
            : FallbackMinimumLevel;

    private async Task ApplyBufferCapacitySafeAsync(CancellationToken cancellationToken)
    {
        try
        {
            var raw = await settings.GetSettingAsync(LogConfigKeys.BufferCapacityGlobal, cancellationToken);
            buffer.ApplyCapacity(LogConfigKeys.ParseBufferCapacity(raw));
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
            var raw = await settings.GetSettingAsync(LogConfigKeys.FlushIntervalSecondsGlobal, cancellationToken);
            return TimeSpan.FromSeconds(LogConfigKeys.ParseFlushIntervalSeconds(raw));
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            Log.SettingReadFailed(logger, ex);
            return TimeSpan.FromSeconds(LogConfigKeys.DefaultFlushIntervalSeconds);
        }
    }

    private static partial class Log
    {
        [LoggerMessage(EventId = 985, Level = LogLevel.Warning,
            Message = "Bank log flush failed for a batch of {Rows}; the rows are dropped, and the exception says why")]
        public static partial void FlushFailed(ILogger logger, Exception exception, int rows);

        [LoggerMessage(EventId = 986, Level = LogLevel.Warning,
            Message = "Bank log minimum level could not be read; the sink falls back to Warning")]
        public static partial void MinimumLevelReadFailed(ILogger logger, Exception exception);

        [LoggerMessage(EventId = 987, Level = LogLevel.Debug,
            Message = "Bank log store is unavailable; the pass left the pump untouched")]
        public static partial void StoreUnavailable(ILogger logger);

        [LoggerMessage(EventId = 988, Level = LogLevel.Warning,
            Message = "Bank log setting read failed; falling back to the default")]
        public static partial void SettingReadFailed(ILogger logger, Exception exception);

        [LoggerMessage(EventId = 989, Level = LogLevel.Warning, Message = "Shutdown bank log flush failed")]
        public static partial void ShutdownFlushFailed(ILogger logger, Exception exception);

        [LoggerMessage(EventId = 990, Level = LogLevel.Warning,
            Message = "Bank log flush pass failed unexpectedly; the sink's loop continues")]
        public static partial void PassFailed(ILogger logger, Exception exception);

        [LoggerMessage(EventId = 991, Level = LogLevel.Warning,
            Message = "Shutdown abandoned {Rows} queued log entries; they are counted as dropped")]
        public static partial void ShutdownAbandoned(ILogger logger, int rows);

        [LoggerMessage(EventId = 992, Level = LogLevel.Warning,
            Message = "Shutdown bank log flush gave up: another pass still held the sink")]
        public static partial void SinkStillOwned(ILogger logger);
    }
}
