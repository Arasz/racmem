using AiRaccoon.Core.EventPump;
using Microsoft.Extensions.Logging;

namespace AiRaccoon.Infrastructure.Execution;

/// <summary>
///     Binds one request queue to its turn. A failed turn puts the request back; the third failure drops it,
///     and a copy sent meanwhile is skipped when it is drained.
/// </summary>
public sealed partial class LaneTopic<TRequest>(
    string name,
    IEventPump<TRequest> pump,
    Func<TRequest, CancellationToken, Task> run,
    ILogger logger) : ILaneTopic
    where TRequest : notnull
{
    internal const int MaxAttempts = 3;

    // Only the lane that owns this topic reads or writes it.
    private readonly Dictionary<TRequest, int> _failures = [];

    public Task WaitForRequestAsync(CancellationToken cancellationToken) => pump.WaitForItemAsync(cancellationToken);

    public async Task<bool> RunOneAsync(CancellationToken cancellationToken)
    {
        if (pump.DrainUpTo(1) is not [var request])
        {
            return false;
        }

        if (_failures.GetValueOrDefault(request) >= MaxAttempts)
        {
            _failures.Remove(request);
            return true;
        }

        try
        {
            await run(request, cancellationToken);
            _failures.Remove(request);
        }
        catch (Exception ex) when (!cancellationToken.IsCancellationRequested)
        {
            Retry(request, ex);
        }

        return true;
    }

    private void Retry(TRequest request, Exception exception)
    {
        var failures = _failures.GetValueOrDefault(request) + 1;
        if (failures < MaxAttempts)
        {
            Log.TurnFailed(logger, name, failures, exception);
            if (pump.TryEnqueue(request) || pump.IsQueued(request))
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
        if (pump.IsQueued(request))
        {
            _failures[request] = MaxAttempts;
        }
        else
        {
            _failures.Remove(request);
        }
    }

    internal static partial class Log
    {
        [LoggerMessage(EventId = 541, Level = LogLevel.Warning, Message = "Request {Topic} failed, attempt {Attempt}")]
        public static partial void TurnFailed(ILogger logger, string topic, int attempt, Exception exception);

        [LoggerMessage(EventId = 542, Level = LogLevel.Error,
            Message = "Request {Topic} dropped after {Attempts} failures")]
        public static partial void RequestDropped(ILogger logger, string topic, int attempts, Exception exception);

        [LoggerMessage(EventId = 543, Level = LogLevel.Error,
            Message = "Request {Topic} lost: retry refused, queue full, after {Attempts} failures")]
        public static partial void RetryRefused(ILogger logger, string topic, int attempts, Exception exception);
    }
}
