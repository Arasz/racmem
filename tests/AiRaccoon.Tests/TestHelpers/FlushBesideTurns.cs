using System.Collections.Concurrent;
using AiRaccoon.Core.EventPump;
using AiRaccoon.Infrastructure.Execution;
using Microsoft.Extensions.Logging.Abstractions;

namespace AiRaccoon.Tests.TestHelpers;

/// <summary>A lane with a flush topic ahead of the topic under test; records the order of what ran.</summary>
internal sealed class FlushBesideTurns
{
    private readonly IEventPump<string> _flushes = new EventPump<string>(new PumpTopic(1, 1, true));

    private readonly ConcurrentQueue<string> _ran = new();
    private readonly TaskCompletionSource _reached = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private int _expected = int.MaxValue;

    public void Record(string entry)
    {
        _ran.Enqueue(entry);
        if (_ran.Count >= _expected)
        {
            _reached.TrySetResult();
        }
    }

    public void QueueFlush() => _flushes.TryEnqueue("flush");

    /// <summary>Runs the lane until <paramref name="count" /> entries ran, or returns what ran after 5 s.</summary>
    public async Task<string[]> RunAsync(ILaneTopic topic, int count, CancellationToken cancellationToken)
    {
        var flush = new LaneTopic<string>("flush", _flushes, (name, _) =>
        {
            Record(name);
            return Task.CompletedTask;
        }, TimeSpan.FromSeconds(1), TimeProvider.System, null, NullLogger.Instance);
        _expected = count;
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        var lane = new Lane([flush, topic]).RunAsync(stop.Token);
        await Task.WhenAny(_reached.Task.WaitAsync(TimeSpan.FromSeconds(5), cancellationToken));

        await stop.CancelAsync();
        await lane.ContinueWith(_ => { }, CancellationToken.None, TaskContinuationOptions.None, TaskScheduler.Default);
        return [.. _ran];
    }
}
