using System.Collections.Concurrent;
using AiRaccoon.Core.EventPump;
using AiRaccoon.Infrastructure.Execution;
using Microsoft.Extensions.Logging.Abstractions;

namespace AiRaccoon.Tests.TestHelpers;

/// <summary>A lane with a flush topic ahead of the topic under test; records the order of what ran.</summary>
internal sealed class FlushBesideTurns
{
    private readonly IEventPump<string> _flushes = new EventPump<string>(new PumpTopic(1, 1, true));

    public ConcurrentQueue<string> Ran { get; } = new();

    public void QueueFlush() => _flushes.TryEnqueue("flush");

    /// <summary>Runs the lane until <paramref name="count" /> entries ran or 5 s passed.</summary>
    public async Task<string[]> RunAsync(ILaneTopic topic, int count, CancellationToken cancellationToken)
    {
        var flush = new LaneTopic<string>("flush", _flushes, (name, _) =>
        {
            Ran.Enqueue(name);
            return Task.CompletedTask;
        }, TimeSpan.FromSeconds(1), TimeProvider.System, null, NullLogger.Instance);
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        var lane = new Lane([flush, topic]).RunAsync(stop.Token);
        for (var attempt = 0; attempt < 500 && Ran.Count < count; attempt++)
        {
            await Task.Delay(10, cancellationToken);
        }

        await stop.CancelAsync();
        await lane.ContinueWith(_ => { }, CancellationToken.None, TaskContinuationOptions.None, TaskScheduler.Default);
        return [.. Ran];
    }
}
