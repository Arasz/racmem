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
