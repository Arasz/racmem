using AiRaccoon.Core.Metrics;
using AiRaccoon.Core.Observability;
using AiRaccoon.Infrastructure.Scheduling;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Time.Testing;
using Shouldly;
using System.Threading.Channels;
using Xunit;

namespace AiRaccoon.Tests.Unit.Scheduling;

/// <summary>When due tasks run, in which order, and what the scheduler reports about each turn.</summary>
[Trait(TestCategories.Category, TestCategories.Unit)]
[Trait(TestCategories.Speed, TestCategories.Fast)]
public sealed class BackgroundSchedulerTests : IAsyncLifetime
{
    private static readonly TimeSpan Hour = TimeSpan.FromHours(1);
    private static readonly TimeSpan Deadline = TimeSpan.FromSeconds(10);

    private readonly FakeTimeProvider _time = new(new DateTimeOffset(2026, 1, 15, 12, 0, 0, TimeSpan.Zero));
    private readonly List<string> _runs = [];
    private readonly Recorder _recorder = new();
    private readonly Logger _logger = new();
    private readonly WorkTelemetry _telemetry = new();
    private BackgroundScheduler? _scheduler;

    public ValueTask InitializeAsync() => ValueTask.CompletedTask;

    public async ValueTask DisposeAsync()
    {
        if (_scheduler is not null)
        {
            await _scheduler.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task ATask_IsFirstRunOneIntervalAfterStart()
    {
        await StartAsync(Task("a", 1));

        await AdvanceAsync(Hour - TimeSpan.FromSeconds(1), waits: 1);
        _runs.ShouldBeEmpty();
        await AdvanceAsync(TimeSpan.FromSeconds(1), waits: 2);

        _runs.ShouldBe(["a"]);
    }

    [Fact]
    public async Task TasksDueTogether_RunInDeclaredOrder_NotInRegistrationOrder()
    {
        await StartAsync(Task("third", 3), Task("first", 1), Task("second", 2));

        await AdvanceAsync(Hour, waits: 2);

        _runs.ShouldBe(["first", "second", "third"]);
    }

    [Fact]
    public async Task ATaskThatIsNotDue_IsNotCalled()
    {
        var later = Task("later", 1);
        later.Interval = TimeSpan.FromHours(2);
        await StartAsync(later, Task("sooner", 2));

        await AdvanceAsync(Hour, waits: 2);

        _runs.ShouldBe(["sooner"]);
    }

    [Fact]
    public async Task ASecondTask_StartsOnlyAfterTheFirstTurnEnds()
    {
        var gate = new TaskCompletionSource<long>();
        var second = Task("second", 2);
        await StartAsync(new FakeTask("first", 1, Hour, _ => gate.Task, _runs), second);

        _time.Advance(Hour);
        await UntilAsync(() => _runs.Count == 1);
        await System.Threading.Tasks.Task.Delay(100, TestContext.Current.CancellationToken);
        _runs.ShouldBe(["first"]);
        gate.SetResult(0);
        await _scheduler!.Waits.WaitAsync(2, TestContext.Current.CancellationToken).WaitAsync(Deadline, TestContext.Current.CancellationToken);

        _runs.ShouldBe(["first", "second"]);
    }

    [Fact]
    public async Task ATaskThatThrows_DoesNotStopTheOthers_AndRunsAgainNextInterval()
    {
        var failing = new FakeTask("bad", 1, Hour, _ => throw new InvalidOperationException("boom"), _runs);
        await StartAsync(failing, Task("good", 2));

        await AdvanceAsync(Hour, waits: 2);
        await AdvanceAsync(Hour, waits: 3);

        _runs.ShouldBe(["bad", "good", "bad", "good"]);
        _logger.Entries.Count(e => e.EventId == 538).ShouldBe(2);
        // Only the failed turns are worth a span; the good task spans its own work.
        _telemetry.WorkNoted.ShouldBe(["bad", "bad"]);
    }

    [Fact]
    public async Task ATaskWithUnitsWaiting_RunsAgainAtOnce_UntilNoneAreLeft()
    {
        var waiting = new Queue<long>([15, 5, 0]);
        await StartAsync(new FakeTask("a", 1, Hour, _ => System.Threading.Tasks.Task.FromResult(waiting.Dequeue()), _runs));

        await AdvanceAsync(Hour, waits: 2);

        _runs.ShouldBe(["a", "a", "a"]);
        _recorder.Recorded.Where(m => m.Name == "scheduler.a.lag").Select(m => m.Value).ShouldBe([15, 5]);
    }

    [Fact]
    public async Task ATaskWhoseWaitingCountDoesNotFall_WaitsItsInterval()
    {
        // Gives up after 20 turns, so a scheduler that spins fails the test instead of hanging it.
        await StartAsync(new FakeTask("a", 1, Hour,
            _ => System.Threading.Tasks.Task.FromResult(_runs.Count < 20 ? 7L : 0L), _runs));

        await AdvanceAsync(Hour, waits: 2);
        _runs.Count.ShouldBe(2);
        await AdvanceAsync(Hour, waits: 3);

        _runs.Count.ShouldBe(4);
    }

    [Fact]
    public async Task ATurnLongerThanExpected_IsLogged_AndNotCancelled()
    {
        var cancelled = false;
        await StartAsync(new FakeTask("a", 1, Hour, token =>
        {
            _time.Advance(TimeSpan.FromMinutes(2));
            cancelled = token.IsCancellationRequested;
            return System.Threading.Tasks.Task.FromResult(0L);
        }, _runs) { ExpectedDuration = TimeSpan.FromMinutes(1) });

        await AdvanceAsync(Hour, waits: 2);

        cancelled.ShouldBeFalse();
        _logger.Entries.Where(e => e.EventId == 539).ShouldHaveSingleItem().Level.ShouldBe(LogLevel.Warning);
    }

    [Fact]
    public async Task AnIntervalChange_AppliesFromTheNextTurn()
    {
        var task = Task("a", 1);
        await StartAsync(task);
        task.Interval = TimeSpan.FromHours(3);

        await AdvanceAsync(Hour, waits: 2);
        await AdvanceAsync(Hour, waits: 2);
        _runs.Count.ShouldBe(1);
        await AdvanceAsync(TimeSpan.FromHours(2), waits: 3);

        _runs.Count.ShouldBe(2);
    }

    [Fact]
    public async Task Stop_CancelsTheRunningTurn_AndReturns()
    {
        var started = new TaskCompletionSource();
        await StartAsync(new FakeTask("a", 1, Hour, async token =>
        {
            started.SetResult();
            await System.Threading.Tasks.Task.Delay(Timeout.Infinite, token);
            return 0;
        }, _runs));
        _time.Advance(Hour);
        await started.Task.WaitAsync(Deadline, TestContext.Current.CancellationToken);

        await _scheduler!.StopAsync(TestContext.Current.CancellationToken).WaitAsync(Deadline, TestContext.Current.CancellationToken);

        _scheduler.ExecuteTask!.IsCompleted.ShouldBeTrue();
        _logger.Entries.ShouldNotContain(e => e.EventId == 538);
    }

    [Fact]
    public async Task AnIntervalBeyondTheTimerLimit_IsWaitedOut_WithoutFaultingTheScheduler()
    {
        var task = Task("a", 1);
        task.Interval = TimeSpan.FromHours(1200);
        await StartAsync(task);

        await AdvanceAsync(TimeSpan.FromDays(30), waits: 2);
        _runs.ShouldBeEmpty();
        await AdvanceAsync(TimeSpan.FromHours(1200) - TimeSpan.FromDays(30), waits: 3);

        _runs.ShouldBe(["a"]);
    }

    [Fact]
    public async Task AnIntervalReadThatThrows_KeepsTheLastInterval_AndTheOthersRun()
    {
        var broken = Task("broken", 1);
        await StartAsync(broken, Task("good", 2));
        broken.ReadFails = true;

        await AdvanceAsync(Hour, waits: 2);
        await AdvanceAsync(Hour, waits: 3);

        _runs.ShouldBe(["broken", "good", "broken", "good"]);
        _logger.Entries.Count(e => e.EventId == 540).ShouldBe(2);
    }

    [Fact]
    public async Task AZeroInterval_IsRaisedToOneSecond()
    {
        // Gives up after 20 turns, so a scheduler that spins fails the test instead of hanging it.
        var task = new FakeTask("a", 1, TimeSpan.Zero, _ => System.Threading.Tasks.Task.FromResult(0L), _runs);
        task.GiveUpAfter = 20;
        await StartAsync(task);
        _runs.ShouldBeEmpty();

        await AdvanceAsync(TimeSpan.FromSeconds(1), waits: 2);

        _runs.ShouldBe(["a"]);
    }

    [Fact]
    public async Task StoppingDuringATurn_IsNotAFailure()
    {
        await StartAsync(new FakeTask("a", 1, Hour, async ct =>
        {
            await System.Threading.Tasks.Task.Delay(Timeout.Infinite, ct);
            return 0;
        }, _runs));
        _time.Advance(Hour);
        await UntilAsync(() => _runs.Count == 1);

        await _scheduler!.StopAsync(TestContext.Current.CancellationToken);

        _logger.Entries.ShouldNotContain(e => e.EventId == 538);
    }

    [Fact]
    public async Task ASuccessfulTurn_OpensNoScope()
    {
        await StartAsync(Task("a", 1));

        await AdvanceAsync(Hour, waits: 2);

        _telemetry.Opened.ShouldBe(0);
    }

    [Fact]
    public async Task WorkQueuedBeforeStart_RunsWithoutWaitingForTheClock()
    {
        var task = new SignalledTask(_runs);
        task.Signal();

        await StartSignalledAsync(task);
        await UntilAsync(() => _runs.Count == 1);

        _runs.ShouldBe(["signalled"]);
    }

    [Fact]
    public async Task ASignal_WakesTheScheduler_WithoutWaitingForTheClock()
    {
        var task = new SignalledTask(_runs);
        await StartSignalledAsync(task);
        await AdvanceAsync(TimeSpan.Zero, waits: 1);
        _runs.ShouldBeEmpty();

        task.Signal();
        await AdvanceAsync(TimeSpan.Zero, waits: 2);

        _runs.ShouldBe(["signalled"]);
    }

    [Fact]
    public async Task ASignalDuringATurn_CausesExactlyOneMoreRun()
    {
        var gate = new TaskCompletionSource<long>(TaskCreationOptions.RunContinuationsAsynchronously);
        var task = new SignalledTask(_runs) { Gate = gate.Task };
        await StartSignalledAsync(task);
        task.Signal();
        await UntilAsync(() => _runs.Count == 1);

        task.Signal();
        gate.SetResult(0);
        await AdvanceAsync(TimeSpan.Zero, waits: 3);

        _runs.ShouldBe(["signalled", "signalled"]);
    }

    private async Task StartSignalledAsync(SignalledTask task)
    {
        _scheduler = new BackgroundScheduler([task], _time, _recorder, _telemetry, _logger);
        await _scheduler.StartAsync(TestContext.Current.CancellationToken);
    }

    private sealed class SignalledTask(List<string> runs) : ISignalledTask
    {
        private readonly Channel<int> _work = Channel.CreateUnbounded<int>();

        public Task<long>? Gate { get; set; }

        public string Name => "signalled";

        public int Order => 1;

        public TimeSpan ExpectedDuration => TimeSpan.FromHours(1);

        public void Signal() => _work.Writer.TryWrite(0);

        public async Task WaitForWorkAsync(CancellationToken cancellationToken) =>
            await _work.Reader.WaitToReadAsync(cancellationToken);

        public ValueTask<TimeSpan> ReadIntervalAsync(CancellationToken cancellationToken) => new(Hour);

        public Task<long> RunAsync(CancellationToken cancellationToken)
        {
            _work.Reader.TryRead(out _);
            runs.Add(Name);
            return Gate ?? System.Threading.Tasks.Task.FromResult(0L);
        }
    }

    private FakeTask Task(string name, int order) =>
        new(name, order, Hour, _ => System.Threading.Tasks.Task.FromResult(0L), _runs);

    private async Task StartAsync(params IBackgroundTask[] tasks)
    {
        _scheduler = new BackgroundScheduler(tasks, _time, _recorder, _telemetry, _logger);
        await _scheduler.StartAsync(TestContext.Current.CancellationToken);
        await _scheduler.Waits.WaitAsync(1, TestContext.Current.CancellationToken).WaitAsync(Deadline, TestContext.Current.CancellationToken);
    }

    private async Task AdvanceAsync(TimeSpan by, long waits)
    {
        _time.Advance(by);
        await _scheduler!.Waits.WaitAsync(waits, TestContext.Current.CancellationToken).WaitAsync(Deadline, TestContext.Current.CancellationToken);
    }

    private static async Task UntilAsync(Func<bool> condition)
    {
        using var cts = new CancellationTokenSource(Deadline);
        while (!condition())
        {
            await System.Threading.Tasks.Task.Delay(10, cts.Token).WaitAsync(TestContext.Current.CancellationToken);
        }
    }

    private sealed class FakeTask(
        string name,
        int order,
        TimeSpan interval,
        Func<CancellationToken, Task<long>> run,
        List<string> runs) : IBackgroundTask
    {
        public TimeSpan Interval { get; set; } = interval;

        public string Name => name;

        public int Order => order;

        public TimeSpan ExpectedDuration { get; init; } = TimeSpan.FromHours(1);

        public bool ReadFails { get; set; }

        public int GiveUpAfter { get; set; } = int.MaxValue;

        public ValueTask<TimeSpan> ReadIntervalAsync(CancellationToken cancellationToken) =>
            ReadFails ? throw new InvalidOperationException("store down") : new(Interval);

        public Task<long> RunAsync(CancellationToken cancellationToken)
        {
            runs.Add(name);
            if (runs.Count >= GiveUpAfter)
            {
                Interval = TimeSpan.FromDays(1);
            }

            return run(cancellationToken);
        }
    }

    private sealed class WorkTelemetry : IOperationTelemetry
    {
        public List<string> WorkNoted { get; } = [];

        public int Opened { get; private set; }

        public IOperationScope Begin(string operation)
        {
            Opened++;
            return new Scope(this);
        }

        private sealed class Scope(WorkTelemetry owner) : IOperationScope
        {
            private string _task = "";

            public void Tag(string key, string value) => _task = value;

            public void NoteWork() => owner.WorkNoted.Add(_task);

            public void RecordRows(long rows) { }

            public void Succeeded() { }

            public void Failed(Exception exception) { }

            public void PartiallyFailed(int failureCount) { }

            public void Dispose() { }
        }
    }

    private sealed class Recorder : IMeasurementRecorder
    {
        public List<Measurement> Recorded { get; } = [];

        public void Record(Measurement measurement) => Recorded.Add(measurement);
    }

    private sealed class Logger : ILogger<BackgroundScheduler>
    {
        public List<(int EventId, LogLevel Level)> Entries { get; } = [];

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception,
            Func<TState, Exception?, string> formatter) => Entries.Add((eventId.Id, logLevel));
    }
}
