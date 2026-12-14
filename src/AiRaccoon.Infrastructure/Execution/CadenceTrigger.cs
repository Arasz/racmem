using AiRaccoon.Core.EventPump;
using AiRaccoon.Infrastructure.Maintenance;
using Microsoft.Extensions.Logging;

namespace AiRaccoon.Infrastructure.Execution;

/// <summary>
///     Puts one request in its topic each interval, first one interval after start unless queued at start too. The interval is read again
///     after each request; a read that throws keeps the last one, and under 1 s is raised to 1 s.
/// </summary>
public sealed partial class CadenceTrigger<TRequest>(
    IEventPump<TRequest> pump,
    TRequest request,
    Func<CancellationToken, ValueTask<TimeSpan>> readInterval,
    TimeProvider timeProvider,
    ILogger logger,
    bool queueAtStart = false)
    : ICadenceTrigger
    where TRequest : notnull
{
    // A timer refuses a longer period; a longer interval is waited out in steps.
    private static readonly TimeSpan LongestStep = TimeSpan.FromDays(30);

    private static readonly TimeSpan ShortestInterval = TimeSpan.FromSeconds(1);

    private TimeSpan _interval = TimeSpan.FromHours(1);

    /// <summary>Counts each wait for the next tick; test seam.</summary>
    internal TickSignal Waits { get; } = new();

    public async Task RunAsync(CancellationToken cancellationToken)
    {
        if (queueAtStart)
        {
            pump.TryEnqueue(request);
        }

        var remaining = await ReadAsync(cancellationToken);
        using var timer = new PeriodicTimer(Step(remaining), timeProvider);
        while (true)
        {
            Waits.Increment();
            await timer.WaitForNextTickAsync(cancellationToken);
            remaining -= timer.Period;
            if (remaining <= TimeSpan.Zero)
            {
                pump.TryEnqueue(request);
                remaining = await ReadAsync(cancellationToken);
            }

            timer.Period = Step(remaining);
        }
    }

    private static TimeSpan Step(TimeSpan remaining) => remaining < LongestStep ? remaining : LongestStep;

    private async ValueTask<TimeSpan> ReadAsync(CancellationToken cancellationToken)
    {
        try
        {
            var interval = await readInterval(cancellationToken);
            _interval = interval > ShortestInterval ? interval : ShortestInterval;
        }
        catch (Exception ex) when (!cancellationToken.IsCancellationRequested)
        {
            Log.IntervalReadFailed(logger, typeof(TRequest).Name, ex);
        }

        return _interval;
    }

    private static partial class Log
    {
        [LoggerMessage(EventId = 545, Level = LogLevel.Warning,
            Message = "Interval read for {Request} failed; keeping the last interval")]
        public static partial void IntervalReadFailed(ILogger logger, string request, Exception exception);
    }
}
