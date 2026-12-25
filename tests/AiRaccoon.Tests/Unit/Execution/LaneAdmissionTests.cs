using AiRaccoon.Infrastructure.Execution;
using Microsoft.Extensions.Logging.Abstractions;
using Shouldly;
using Xunit;

namespace AiRaccoon.Tests.Unit.Execution;

[Trait(TestCategories.Category, TestCategories.Unit)]
[Trait(TestCategories.Speed, TestCategories.Fast)]
public sealed class LaneAdmissionTests
{
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(5);

    [Fact]
    public async Task ALane1Turn_CannotStartWhileVacuumWaitsForTheActiveTurn()
    {
        var ct = TestContext.Current.CancellationToken;
        var admission = new LaneAdmission();
        await admission.EnterTurnAsync(ct).WaitAsync(Bound, ct);
        var close = admission.CloseAsync(ct);
        close.IsCompleted.ShouldBeFalse("a turn is still active");

        var second = admission.EnterTurnAsync(ct);
        second.IsCompleted.ShouldBeFalse("closing starts before the wait, so no new turn gets in");

        admission.ExitTurn();
        await close.WaitAsync(Bound, ct);
        second.IsCompleted.ShouldBeFalse("admission stays closed until Open");

        admission.Open();
        await second.WaitAsync(Bound, ct);
    }

    [Fact]
    public async Task Executor_AClosedAdmission_HoldsLaneOne_AndNotLaneTwo()
    {
        var ct = TestContext.Current.CancellationToken;
        var admission = new LaneAdmission();
        var one = new OneRequestTopic(held: true);
        var two = new OneRequestTopic(held: false);
        using var executor = new Executor(new ExecutorLanes([one], [two], admission), [], TestTelemetry.None,
            NullLogger<Executor>.Instance);
        await executor.StartAsync(ct);
        await one.Started.Task.WaitAsync(Bound, ct);
        await two.Started.Task.WaitAsync(Bound, ct);

        var close = admission.CloseAsync(ct);
        close.IsCompleted.ShouldBeFalse("lane one's turn holds admission; lane two's does not count");

        one.Release.SetResult();
        await close.WaitAsync(Bound, ct);
        admission.Open();
        await executor.StopAsync(ct).WaitAsync(Bound, ct);
    }

    [Fact]
    public async Task ALaneTurn_ThatClosesItsOwnAdmission_IsRefused_InsteadOfWaitingForItself()
    {
        var ct = TestContext.Current.CancellationToken;
        var admission = new LaneAdmission();
        var topic = new ClosingTopic(admission);
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(ct);
        var lane = new Lane([topic], admission).RunAsync(stop.Token);

        var refusal = await topic.Outcome.Task.WaitAsync(Bound, ct);

        refusal.ShouldBeOfType<InvalidOperationException>();
        await stop.CancelAsync();
        var exception = await Record.ExceptionAsync(() => lane.WaitAsync(Bound, ct));
        (exception is null or OperationCanceledException).ShouldBeTrue(exception?.ToString());
        await admission.CloseAsync(ct).WaitAsync(Bound, ct);
    }

    [Fact]
    public async Task AWaitingCloser_IsDeferred_WhenTheTurnBecomesLong()
    {
        var ct = TestContext.Current.CancellationToken;
        var admission = new LaneAdmission();
        await admission.EnterTurnAsync(ct);
        var ran = false;
        var closer = admission.RunClosedAsync(() =>
        {
            ran = true;
            return Task.CompletedTask;
        }, ct);
        closer.IsCompleted.ShouldBeFalse();

        admission.MarkLongTurn();

        (await closer.WaitAsync(TimeSpan.FromSeconds(10), ct)).ShouldBeFalse();
        ran.ShouldBeFalse();
        admission.IsClosed.ShouldBeFalse();
        admission.ExitTurn();
    }

    [Fact]
    public async Task AFailedLongTurn_ClearsItsMark()
    {
        var ct = TestContext.Current.CancellationToken;
        var admission = new LaneAdmission();
        await admission.EnterTurnAsync(ct);
        admission.MarkLongTurn();
        (await admission.RunClosedAsync(() => Task.CompletedTask, ct)).ShouldBeFalse();

        admission.ExitTurn();

        (await admission.RunClosedAsync(() => Task.CompletedTask, ct)).ShouldBeTrue();
    }

    [Fact]
    public async Task MarkingWithNoRunningTurn_DefersNothing()
    {
        var admission = new LaneAdmission();

        admission.MarkLongTurn();

        (await admission.RunClosedAsync(() => Task.CompletedTask, TestContext.Current.CancellationToken))
            .ShouldBeTrue();
    }

    private sealed class ClosingTopic(LaneAdmission admission) : ILaneTopic
    {
        private int _runs;

        public TaskCompletionSource<Exception?> Outcome { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public Type RequestType => typeof(ClosingTopic);

        public Task WaitForRequestAsync(CancellationToken cancellationToken) =>
            Task.Delay(Timeout.InfiniteTimeSpan, cancellationToken);

        public async Task<bool> RunOneAsync(CancellationToken cancellationToken)
        {
            if (Interlocked.Increment(ref _runs) > 1)
            {
                return false;
            }

            try
            {
                await admission.RunClosedAsync(() => Task.CompletedTask, cancellationToken);
                Outcome.SetResult(null);
            }
            catch (InvalidOperationException ex)
            {
                Outcome.SetResult(ex);
            }

            return true;
        }
    }

    private sealed class OneRequestTopic(bool held) : ILaneTopic
    {
        private int _runs;

        public TaskCompletionSource Started { get; } = Signal();

        public TaskCompletionSource Release { get; } = Signal();

        public Type RequestType => typeof(OneRequestTopic);

        public Task WaitForRequestAsync(CancellationToken cancellationToken) =>
            Task.Delay(Timeout.InfiniteTimeSpan, cancellationToken);

        public async Task<bool> RunOneAsync(CancellationToken cancellationToken)
        {
            if (Interlocked.Increment(ref _runs) > 1)
            {
                return false;
            }

            Started.SetResult();
            if (held)
            {
                await Release.Task.WaitAsync(cancellationToken);
            }

            return true;
        }

        private static TaskCompletionSource Signal() => new(TaskCreationOptions.RunContinuationsAsynchronously);
    }
}
