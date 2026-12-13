using System.Collections.Concurrent;
using AiRaccoon.Core.EventPump;
using AiRaccoon.Infrastructure.Execution;
using Microsoft.Extensions.Logging.Abstractions;
using Shouldly;
using Xunit;

namespace AiRaccoon.Tests.Unit.Execution;

[Trait(TestCategories.Category, TestCategories.Unit)]
[Trait(TestCategories.Speed, TestCategories.Fast)]
public sealed class LaneTests
{
    private static readonly TimeSpan Patience = TimeSpan.FromSeconds(10);

    private static EventPump<string> Pump() => new(new PumpTopic(16, 16, true));

    private static LaneTopic<string> Topic(string name, IEventPump<string> pump,
        Func<string, CancellationToken, Task> run) => new(name, pump, run, NullLogger.Instance);

    [Fact]
    public async Task ALane_VisitsTopicsInDeclaredOrder_OneRequestEach_EvenWhenATurnQueuesMore()
    {
        string[] names = ["log", "metrics", "maintenance", "digest", "scan", "sweep", "extraction"];
        var ran = new ConcurrentQueue<string>();
        var done = new TaskCompletionSource();
        var pumps = names.ToDictionary(n => n, _ => Pump());

        var topics = names.Select(name => (ILaneTopic)Topic(name, pumps[name], (request, _) =>
        {
            ran.Enqueue(name);
            if (name is "log" or "digest")
            {
                pumps[name].TryEnqueue(request);
            }

            if (ran.Count == 9)
            {
                done.TrySetResult();
            }

            return Task.CompletedTask;
        })).ToList();
        foreach (var pump in pumps.Values)
        {
            pump.TryEnqueue("work");
        }

        await using var lane = Running.Start(new Lane(topics));
        await done.Task.WaitAsync(Patience, TestContext.Current.CancellationToken);

        ran.Take(9).ShouldBe([.. names, "log", "digest"]);
    }

    [Fact]
    public async Task ALane_RunsOneTurnAtATime()
    {
        var release = new TaskCompletionSource();
        var started = new TaskCompletionSource();
        var turns = 0;
        var first = Pump();
        var second = Pump();
        Func<string, CancellationToken, Task> block = async (_, token) =>
        {
            Interlocked.Increment(ref turns);
            started.TrySetResult();
            await release.Task.WaitAsync(token);
        };
        first.TryEnqueue("a");
        second.TryEnqueue("b");

        await using var lane = Running.Start(new Lane([Topic("first", first, block), Topic("second", second, block)]));
        await started.Task.WaitAsync(Patience, TestContext.Current.CancellationToken);

        Volatile.Read(ref turns).ShouldBe(1);
        second.QueuedCount.ShouldBe(1);
        release.SetResult();
    }

    [Fact]
    public async Task AnIdleLane_RunsARequestThatArrivesLater()
    {
        var done = new TaskCompletionSource();
        var pump = Pump();

        await using var lane = Running.Start(new Lane([Topic("t", pump, (_, _) =>
        {
            done.TrySetResult();
            return Task.CompletedTask;
        })]));
        pump.TryEnqueue("late");

        await done.Task.WaitAsync(Patience, TestContext.Current.CancellationToken);
    }

    [Fact]
    public async Task ARequestThatAlwaysFails_RunsThreeTimes_AndTheNextTopicStillRuns()
    {
        var attempts = 0;
        var other = new TaskCompletionSource();
        var failing = Pump();
        var healthy = Pump();
        failing.TryEnqueue("bad");
        healthy.TryEnqueue("good");

        var topic = Topic("failing", failing, (_, _) =>
        {
            attempts++;
            throw new InvalidOperationException("no");
        });
        await using var lane = Running.Start(new Lane([topic, Topic("healthy", healthy, (_, _) =>
        {
            other.TrySetResult();
            return Task.CompletedTask;
        })]));
        await other.Task.WaitAsync(Patience, TestContext.Current.CancellationToken);
        await lane.IdleAsync(failing, healthy);

        attempts.ShouldBe(3);
    }

    [Fact]
    public async Task ADuplicateSentDuringTheThirdAttempt_IsDroppedWithIt_AndALaterOneStartsFresh()
    {
        var attempts = 0;
        var pump = Pump();
        var topic = Topic("t", pump, (request, _) =>
        {
            if (++attempts == 3)
            {
                pump.TryEnqueue(request);
            }

            throw new InvalidOperationException("no");
        });
        pump.TryEnqueue("bad");

        await using var lane = Running.Start(new Lane([topic]));
        await lane.IdleAsync(pump);
        attempts.ShouldBe(3);

        pump.TryEnqueue("bad");
        await lane.IdleAsync(pump);
        attempts.ShouldBe(6);
    }

    [Fact]
    public async Task Stopping_CancelsTheRunningTurn_AndDoesNotRetryIt()
    {
        var started = new TaskCompletionSource();
        var pump = Pump();
        pump.TryEnqueue("long");
        var lane = Running.Start(new Lane([Topic("t", pump, async (_, token) =>
        {
            started.TrySetResult();
            await Task.Delay(Timeout.Infinite, token);
        })]));
        await started.Task.WaitAsync(Patience, TestContext.Current.CancellationToken);

        await lane.DisposeAsync();

        pump.QueuedCount.ShouldBe(0);
    }

    private sealed class Running : IAsyncDisposable
    {
        private readonly CancellationTokenSource _stop = new();
        private Task _run = Task.CompletedTask;

        public static Running Start(Lane lane)
        {
            var running = new Running();
            running._run = Task.Run(() => lane.RunAsync(running._stop.Token));
            return running;
        }

        /// <summary>Waits until the topics are empty and the last turn has ended.</summary>
        public async Task IdleAsync(params IEventPump<string>[] pumps)
        {
            var quiet = 0;
            using var limit = new CancellationTokenSource(Patience);
            while (quiet < 5)
            {
                _run.IsFaulted.ShouldBeFalse();
                quiet = pumps.All(p => p.QueuedCount == 0) ? quiet + 1 : 0;
                await Task.Delay(10, limit.Token);
            }
        }

        public async ValueTask DisposeAsync()
        {
            await _stop.CancelAsync();
            await _run.ContinueWith(_ => { }, TaskScheduler.Default).WaitAsync(Patience);
            if (_run.IsFaulted)
            {
                await _run;
            }
        }
    }
}
