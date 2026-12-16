using AiRaccoon.Core.EventPump;
using AiRaccoon.Infrastructure.Execution;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Testing;
using Microsoft.Extensions.Time.Testing;
using Shouldly;
using Xunit;

namespace AiRaccoon.Tests.Unit.Execution;

/// <summary>When a cadence trigger sends its request.</summary>
[Trait(TestCategories.Category, TestCategories.Unit)]
[Trait(TestCategories.Speed, TestCategories.Fast)]
public sealed class CadenceTriggerTests : IAsyncLifetime
{
    private static readonly TimeSpan Patience = TimeSpan.FromSeconds(10);
    private static readonly TimeSpan Second = TimeSpan.FromSeconds(1);

    private readonly FakeTimeProvider _time = new(new DateTimeOffset(2026, 1, 15, 12, 0, 0, TimeSpan.Zero));
    private readonly FakeLogger _logger = new();
    private readonly EventPump<string> _pump = new(new PumpTopic(4, 4, true));
    private readonly CancellationTokenSource _stop = new();
    private CadenceTrigger<string>? _trigger;
    private Task _run = Task.CompletedTask;

    public ValueTask InitializeAsync() => ValueTask.CompletedTask;

    public async ValueTask DisposeAsync()
    {
        await _stop.CancelAsync();
        await _run.ContinueWith(_ => { }, TaskScheduler.Default).WaitAsync(Patience);
        _stop.Dispose();
    }

    [Fact]
    public async Task CadenceTrigger_EnqueuesOneRequestPerTick_AndRereadsTheInterval()
    {
        var intervals = new Queue<int>([10, 20, 20]);
        await StartAsync(() => TimeSpan.FromSeconds(intervals.Dequeue()));

        await AdvanceAsync(TimeSpan.FromSeconds(9), waits: 1);
        _pump.QueuedCount.ShouldBe(0);
        await AdvanceAsync(Second, waits: 2);
        _pump.DrainUpTo(4).ShouldBe(["work"]);
        await AdvanceAsync(TimeSpan.FromSeconds(19), waits: 2);
        _pump.QueuedCount.ShouldBe(0);
        await AdvanceAsync(Second, waits: 3);

        _pump.DrainUpTo(4).ShouldBe(["work"]);
    }

    [Fact]
    public async Task CadenceTrigger_AnIntervalReadThatThrows_KeepsTheLastInterval()
    {
        var reads = 0;
        await StartAsync(() => ++reads == 1
            ? TimeSpan.FromSeconds(10)
            : throw new InvalidOperationException("store down"));

        await AdvanceAsync(TimeSpan.FromSeconds(10), waits: 2);
        _pump.DrainUpTo(1);
        await AdvanceAsync(TimeSpan.FromSeconds(10), waits: 3);

        _pump.QueuedCount.ShouldBe(1);
        _logger.Collector.GetSnapshot().Count(r => r.Id.Id == 545 && r.Level == LogLevel.Warning).ShouldBe(2);
    }

    [Fact]
    public async Task AZeroInterval_IsRaisedToOneSecond()
    {
        await StartAsync(() => TimeSpan.Zero);

        _pump.QueuedCount.ShouldBe(0);
        await AdvanceAsync(Second, waits: 2);

        _pump.QueuedCount.ShouldBe(1);
    }

    [Fact]
    public async Task AnIntervalBeyondTheTimerLimit_IsWaitedOut_WithoutFaulting()
    {
        await StartAsync(() => TimeSpan.FromHours(1200));

        await AdvanceAsync(TimeSpan.FromDays(30), waits: 2);
        _pump.QueuedCount.ShouldBe(0);
        await AdvanceAsync(TimeSpan.FromHours(1200) - TimeSpan.FromDays(30), waits: 3);

        _pump.QueuedCount.ShouldBe(1);
        _run.IsCompleted.ShouldBeFalse();
    }

    private async Task StartAsync(Func<TimeSpan> interval)
    {
        _trigger = new CadenceTrigger<string>(_pump, "work", _ => new(interval()), _time, _logger);
        _run = _trigger.RunAsync(_stop.Token);
        await WaitsAsync(1);
    }

    private async Task AdvanceAsync(TimeSpan by, long waits)
    {
        _time.Advance(by);
        await WaitsAsync(waits);
    }

    private async Task WaitsAsync(long waits) =>
        (await _trigger!.Waits.WaitAsync(waits, Patience, TestContext.Current.CancellationToken)).ShouldBeTrue();
}
