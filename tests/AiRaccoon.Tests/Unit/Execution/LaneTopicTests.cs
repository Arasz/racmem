using AiRaccoon.Core.EventPump;
using AiRaccoon.Infrastructure.Execution;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Testing;
using Microsoft.Extensions.Time.Testing;
using Shouldly;
using Xunit;

namespace AiRaccoon.Tests.Unit.Execution;

/// <summary>What a topic refuses, and what it reports about each turn.</summary>
[Trait(TestCategories.Category, TestCategories.Unit)]
[Trait(TestCategories.Speed, TestCategories.Fast)]
public sealed class LaneTopicTests
{
    private readonly FakeTimeProvider _time = new(new DateTimeOffset(2026, 1, 15, 12, 0, 0, TimeSpan.Zero));
    private readonly RecordingMeasurementRecorder _recorder = new();
    private readonly FakeLogger _logger = new();

    private static EventPump<string> Pump(bool coalesce = true) => new(new PumpTopic(16, 16, coalesce));

    private LaneTopic<string> Topic(IEventPump<string> pump, Func<string, CancellationToken, Task>? run = null) =>
        new("t", pump, run ?? ((_, _) => Task.CompletedTask), TimeSpan.FromMinutes(1), _time, _recorder, _logger);

    [Fact]
    public void LaneTopic_OnANonCoalescingPump_Throws() =>
        Should.Throw<ArgumentException>(() => Topic(Pump(coalesce: false)));

    [Fact]
    public async Task LaneTopic_RecordsLag1WhileQueued_And0WhenEmpty()
    {
        var pump = Pump();
        var topic = Topic(pump);
        pump.TryEnqueue("a");
        pump.TryEnqueue("b");

        await topic.RunOneAsync(TestContext.Current.CancellationToken);
        await topic.RunOneAsync(TestContext.Current.CancellationToken);
        await topic.RunOneAsync(TestContext.Current.CancellationToken);

        _recorder.Recorded.Where(m => m.Name == "scheduler.t.lag").Select(m => m.Value).ShouldBe([1, 0]);
    }

    [Fact]
    public async Task LaneTopic_TwentyIdleTurns_RecordNoLag()
    {
        var pump = Pump();
        var topic = Topic(pump);

        for (var i = 0; i < 20; i++)
        {
            pump.TryEnqueue("a");
            await topic.RunOneAsync(TestContext.Current.CancellationToken);
        }

        _recorder.Recorded.ShouldBeEmpty();
    }

    [Fact]
    public async Task LaneTopic_OneLateRequest_RecordsOne1AndOne0()
    {
        var pump = Pump();
        var late = true;
        var topic = Topic(pump, (_, _) =>
        {
            if (late)
            {
                late = false;
                pump.TryEnqueue("b");
            }

            return Task.CompletedTask;
        });
        pump.TryEnqueue("a");

        for (var i = 0; i < 5; i++)
        {
            await topic.RunOneAsync(TestContext.Current.CancellationToken);
            pump.TryEnqueue("a");
        }

        _recorder.Recorded.Select(m => m.Value).ShouldBe([1, 0]);
    }

    [Fact]
    public async Task ARequestDuringAFailingTurn_StillRuns_WithOneAttempt()
    {
        var pump = Pump();
        var runs = 0;
        var topic = new LaneTopic<string>("t", pump, (_, _) =>
        {
            if (++runs == 1)
            {
                pump.TryEnqueue("a");
                throw new InvalidOperationException("boom");
            }

            return Task.CompletedTask;
        }, TimeSpan.FromMinutes(1), _time, _recorder, _logger, maxAttempts: 1);
        pump.TryEnqueue("a");

        await topic.RunOneAsync(TestContext.Current.CancellationToken);
        await topic.RunOneAsync(TestContext.Current.CancellationToken);

        runs.ShouldBe(2);
        _logger.Collector.GetSnapshot().ShouldNotContain(r => r.Id.Id == 542);
    }

    [Fact]
    public async Task ATurnLongerThanExpected_IsLogged_AndNotCancelled()
    {
        var cancelled = true;
        var pump = Pump();
        var topic = Topic(pump, (_, token) =>
        {
            _time.Advance(TimeSpan.FromMinutes(2));
            cancelled = token.IsCancellationRequested;
            return Task.CompletedTask;
        });
        pump.TryEnqueue("a");

        await topic.RunOneAsync(TestContext.Current.CancellationToken);

        cancelled.ShouldBeFalse();
        _logger.Collector.GetSnapshot().Where(r => r.Id.Id == 544).ShouldHaveSingleItem().Level.ShouldBe(LogLevel.Warning);
    }

    [Fact]
    public async Task ATurnWithinItsExpectedDuration_LogsNothing()
    {
        var pump = Pump();
        var topic = Topic(pump);
        pump.TryEnqueue("a");

        await topic.RunOneAsync(TestContext.Current.CancellationToken);

        _logger.Collector.GetSnapshot().ShouldBeEmpty();
    }
}
