using AiRaccoon.Core.EventPump;
using AiRaccoon.Infrastructure.Execution;
using Microsoft.Extensions.Logging.Testing;
using Shouldly;
using Xunit;

namespace AiRaccoon.Tests.Unit.Execution;

/// <summary>The two lanes run side by side, and a lane with no topics is not started.</summary>
[Trait(TestCategories.Category, TestCategories.Unit)]
[Trait(TestCategories.Speed, TestCategories.Fast)]
public sealed class ExecutorTests
{
    private static readonly TimeSpan Patience = TimeSpan.FromSeconds(10);

    private static LaneTopic<string> Topic(IEventPump<string> pump, Func<string, CancellationToken, Task> run) =>
        new("t", pump, run, TimeSpan.FromHours(1), TimeProvider.System, NoOpMeasurementRecorder.Instance,
            new FakeLogger());

    private static EventPump<string> Pump() => new(new PumpTopic(4, 4, true));

    [Fact]
    public async Task Executor_ALane1TurnHeld_DoesNotBlockLane2()
    {
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var other = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var first = Pump();
        var second = Pump();
        first.TryEnqueue("held");
        using var executor = new Executor(new ExecutorLanes(
            [Topic(first, async (_, token) =>
            {
                started.SetResult();
                await release.Task.WaitAsync(token);
            })],
            [Topic(second, (_, _) =>
            {
                other.SetResult();
                return Task.CompletedTask;
            })]), [], TestTelemetry.None, new FakeLogger<Executor>());

        await executor.StartAsync(TestContext.Current.CancellationToken);
        await started.Task.WaitAsync(Patience, TestContext.Current.CancellationToken);
        second.TryEnqueue("work");
        await other.Task.WaitAsync(Patience, TestContext.Current.CancellationToken);

        release.SetResult();
        await executor.StopAsync(TestContext.Current.CancellationToken);
    }

    [Fact]
    public async Task Executor_ALane1TurnThatBlocksItsThread_DoesNotBlockLane2()
    {
        using var release = new ManualResetEventSlim();
        var other = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var first = Pump();
        var second = Pump();
        first.TryEnqueue("held");
        second.TryEnqueue("work");
        using var executor = new Executor(new ExecutorLanes(
            [Topic(first, (_, token) =>
            {
                release.Wait(token);
                return Task.CompletedTask;
            })],
            [Topic(second, (_, _) =>
            {
                other.SetResult();
                return Task.CompletedTask;
            })]), [], TestTelemetry.None, new FakeLogger<Executor>());

        await executor.StartAsync(TestContext.Current.CancellationToken);
        await other.Task.WaitAsync(Patience, TestContext.Current.CancellationToken);

        release.Set();
        await executor.StopAsync(TestContext.Current.CancellationToken);
    }

    [Fact]
    public async Task ALaneWithNoTopics_IsNotStarted_AndLogsNothing()
    {
        var logger = new FakeLogger<Executor>();
        using var executor = new Executor(new ExecutorLanes([], []), [], TestTelemetry.None, logger);

        await executor.StartAsync(TestContext.Current.CancellationToken);
        await executor.ExecuteTask!.WaitAsync(Patience, TestContext.Current.CancellationToken);

        logger.Collector.GetSnapshot().ShouldBeEmpty();
    }

    [Fact]
    public async Task APartThatStopsUnexpectedly_IsLogged()
    {
        var logger = new FakeLogger<Executor>();
        using var executor = new Executor(new ExecutorLanes([], []), [new BrokenTrigger()], TestTelemetry.None, logger);

        await executor.StartAsync(TestContext.Current.CancellationToken);
        await executor.ExecuteTask!.WaitAsync(Patience, TestContext.Current.CancellationToken);

        logger.Collector.GetSnapshot().ShouldHaveSingleItem().Id.Id.ShouldBe(546);
    }

    private sealed class BrokenTrigger : ICadenceTrigger
    {
        public Task RunAsync(CancellationToken cancellationToken) => throw new InvalidOperationException("broken");
    }
}
