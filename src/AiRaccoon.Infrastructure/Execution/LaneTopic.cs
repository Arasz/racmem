using AiRaccoon.Core.EventPump;
using AiRaccoon.Core.Memory;
using AiRaccoon.Core.Metrics;
using CommunityToolkit.Diagnostics;
using Microsoft.Extensions.Logging;

namespace AiRaccoon.Infrastructure.Execution;

/// <summary>
///     Binds one coalescing request queue to its turn. A failed turn puts the request back; the last allowed
///     attempt (the third by default) drops it. With one attempt nothing is put back or dropped. A null recorder means the turn records its own lag.
/// </summary>
public sealed partial class LaneTopic<TRequest>(
    string name,
    IEventPump<TRequest> pump,
    Func<TRequest, CancellationToken, Task> run,
    TimeSpan expectedDuration,
    TimeProvider timeProvider,
    IMeasurementRecorder? recorder,
    ILogger logger,
    LogLevel retryLogLevel = LogLevel.Warning,
    int maxAttempts = LaneTopic<TRequest>.MaxAttempts) : ILaneTopic
    where TRequest : notnull
{
    private readonly IEventPump<TRequest> _pump = Coalescing(pump);

    internal const int MaxAttempts = 3;

    // Only the lane that owns this topic reads or writes it.
    private readonly Dictionary<TRequest, int> _failures = [];

    private int _lastLag;

    public Type RequestType => typeof(TRequest);

    public Task WaitForRequestAsync(CancellationToken cancellationToken) => _pump.WaitForItemAsync(cancellationToken);

    public async Task<bool> RunOneAsync(CancellationToken cancellationToken)
    {
        if (_pump.DrainUpTo(1) is not [var request])
        {
            return false;
        }

        if (_failures.GetValueOrDefault(request) >= maxAttempts)
        {
            _failures.Remove(request);
            return true;
        }

        var start = timeProvider.GetTimestamp();
        try
        {
            await run(request, cancellationToken);
            _failures.Remove(request);
        }
        catch (Exception ex) when (!cancellationToken.IsCancellationRequested)
        {
            Retry(request, ex);
        }

        Report(timeProvider.GetElapsedTime(start));
        return true;
    }

    private static IEventPump<TRequest> Coalescing(IEventPump<TRequest> pump)
    {
        Guard.IsTrue(pump.Coalesces, nameof(pump), "A lane topic needs a queue that coalesces equal requests.");
        return pump;
    }

    private void Report(TimeSpan elapsed)
    {
        if (elapsed > expectedDuration)
        {
            Log.TurnOverran(logger, name, elapsed.TotalSeconds, expectedDuration.TotalSeconds);
        }

        var lag = _pump.QueuedCount > 0 ? 1 : 0;
        if (recorder is null || lag == _lastLag)
        {
            return;
        }

        _lastLag = lag;
        recorder.Record(new Measurement($"{MetricsConfigKeys.SchedulerMetricPrefix}{name}.lag", MeasurementKind.Gauge,
            lag, "count", timeProvider.GetUtcNow(), MetricsConfigKeys.SelfMetricsProjectId));
    }

    private void Retry(TRequest request, Exception exception)
    {
        // One attempt: nothing to put back, and an equal request that arrived meanwhile is a new one.
        if (maxAttempts == 1)
        {
            Log.TurnFailed(logger, retryLogLevel, name, 1, exception);
            return;
        }

        var failures = _failures.GetValueOrDefault(request) + 1;
        if (failures < maxAttempts)
        {
            Log.TurnFailed(logger, retryLogLevel, name, failures, exception);
            if (_pump.TryEnqueue(request) || _pump.IsQueued(request))
            {
                _failures[request] = failures;
            }
            else
            {
                _failures.Remove(request);
                Log.RetryRefused(logger, name, failures, exception);
            }

            return;
        }

        Log.RequestDropped(logger, name, failures, exception);
        if (_pump.IsQueued(request))
        {
            _failures[request] = maxAttempts;
        }
        else
        {
            _failures.Remove(request);
        }
    }

    internal static partial class Log
    {
        [LoggerMessage(EventId = 541, Message = "Request {Topic} failed, attempt {Attempt}")]
        public static partial void TurnFailed(ILogger logger, LogLevel level, string topic, int attempt,
            Exception exception);

        [LoggerMessage(EventId = 542, Level = LogLevel.Error,
            Message = "Request {Topic} dropped after {Attempts} failures")]
        public static partial void RequestDropped(ILogger logger, string topic, int attempts, Exception exception);

        [LoggerMessage(EventId = 543, Level = LogLevel.Error,
            Message = "Request {Topic} lost: retry refused, queue full, after {Attempts} failures")]
        public static partial void RetryRefused(ILogger logger, string topic, int attempts, Exception exception);

        [LoggerMessage(EventId = 544, Level = LogLevel.Warning,
            Message = "Request {Topic} took {ElapsedSeconds} s, expected {ExpectedSeconds} s")]
        public static partial void TurnOverran(ILogger logger, string topic, double elapsedSeconds,
            double expectedSeconds);
    }
}
