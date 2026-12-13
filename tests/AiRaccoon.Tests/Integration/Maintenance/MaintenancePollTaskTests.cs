using AiRaccoon.Core.Metrics;
using AiRaccoon.Core.Observability;
using AiRaccoon.Infrastructure.Maintenance;
using AiRaccoon.Infrastructure.Scheduling;
using AiRaccoon.Tests.TestHelpers;
using AiRaccoon.Infrastructure.Sqlite;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Logging.Testing;
using Microsoft.Extensions.Time.Testing;
using Shouldly;
using Xunit;
using xRetry.v3;

namespace AiRaccoon.Tests.Integration.Maintenance;

/// <summary>
///     The maintenance poll as a scheduler task (ADR-0076): on-demand work is picked up within 15 s, a
///     job's own cadence is not changed by the polling, and a poll never waits behind a running pass.
/// </summary>
[Trait(TestCategories.Category, TestCategories.Integration)]
[Trait(TestCategories.Speed, TestCategories.Fast)]
public sealed class MaintenancePollTaskTests : IAsyncLifetime
{
    private static readonly DateTimeOffset FixedNow = new(2026, 8, 16, 12, 0, 0, TimeSpan.Zero);
    private static readonly TimeSpan Deadline = TimeSpan.FromSeconds(30);

    private readonly string _dataRoot = TestData.CreateTempRoot("maintenance-poll");
    private readonly SqliteConnectionFactory _factory;
    private readonly FakeTimeProvider _time = new(FixedNow);
    private readonly OnDemandJob _onDemandJob = new();
    private readonly CadenceJob _hourlyJob = new(TimeSpan.FromHours(1));
    private readonly RecordingTelemetry _telemetry = new();
    private readonly MaintenanceJobRunner _runner;
    private BackgroundScheduler? _scheduler;
    private int _waits;

    public MaintenancePollTaskTests()
    {
        var options = TestData.CreateInfrastructureOptions(_dataRoot);
        _factory = new SqliteConnectionFactory(options, NullKeyProvider.Resolver(options));
        _runner = new MaintenanceJobRunner(_time, new NoMeasurements(), NullLogger<MaintenanceJobRunner>.Instance);
    }

    public ValueTask InitializeAsync() => ValueTask.CompletedTask;

    public async ValueTask DisposeAsync()
    {
        if (_scheduler is not null)
        {
            await _scheduler.StopAsync(CancellationToken.None);
        }

        TestData.DeleteTempRoot(_dataRoot);
    }

    [RetryFact]
    public async Task NewOnDemandWork_IsPickedUpOnTheNextTurn()
    {
        await StartAsync(_onDemandJob);
        await TurnAsync();
        _onDemandJob.Runs.ShouldBe(1);

        _onDemandJob.SimulateNewWorkArriving();
        await TurnAsync();

        _onDemandJob.Runs.ShouldBe(2);
    }

    [RetryFact]
    public async Task ACadenceJob_KeepsItsOwnInterval()
    {
        await StartAsync(_hourlyJob);

        for (var turn = 0; turn < 40; turn++)
        {
            await TurnAsync();
        }

        _hourlyJob.Runs.ShouldBe(1);
    }

    [RetryFact]
    public async Task ATurn_DoesNotWaitForARunningPass()
    {
        var ct = TestContext.Current.CancellationToken;
        var blocked = new BlockingJob();
        await using var connection = await _factory.OpenBankAsync(ct);
        var heavy = _runner.RunDueAsync(connection, [blocked], ct);
        await blocked.Entered.Task.WaitAsync(Deadline, ct);
        await StartAsync(_onDemandJob);

        await TurnAsync(); // returns while the heavy pass still holds the runner

        _onDemandJob.Runs.ShouldBe(0);
        blocked.Release.SetResult();
        await heavy;
        await TurnAsync();
        _onDemandJob.Runs.ShouldBe(1);
    }

    [RetryFact]
    public async Task OnlyATurnThatRanAJob_IsWorthASpan()
    {
        await StartAsync(_onDemandJob);

        await TurnAsync();
        await TurnAsync();

        _telemetry.Operations.ShouldBe(["maintenance.poll"]);
    }

    [RetryFact]
    public async Task TheSpan_CoversTheJobsThatRan()
    {
        var openedWhenTheJobRan = 0;
        _onDemandJob.OnRun = () => openedWhenTheJobRan = _telemetry.Opened;
        await StartAsync(_onDemandJob);

        await TurnAsync();

        openedWhenTheJobRan.ShouldBe(1);
    }

    [RetryFact]
    public async Task AFailedJob_IsRecordedAsAPartialFailure()
    {
        _onDemandJob.OnRun = () => throw new InvalidOperationException("boom");
        await StartAsync(_onDemandJob);

        await TurnAsync();

        _telemetry.PartialFailures.ShouldBe([1]);
    }

    private async Task StartAsync(IMaintenanceJob job)
    {
        var poll = new MaintenancePollTask(_factory, _runner, [job], _telemetry);
        _scheduler = new BackgroundScheduler([poll], _time, new NoMeasurements(), TestTelemetry.None,
            NullLogger<BackgroundScheduler>.Instance);
        await _scheduler.StartAsync(TestContext.Current.CancellationToken);
        await WaitingAsync();
    }

    private async Task TurnAsync()
    {
        _time.Advance(MaintenancePollTask.Interval);
        await WaitingAsync();
    }

    private async Task WaitingAsync() =>
        (await _scheduler!.Waits.WaitAsync(++_waits, Deadline, TestContext.Current.CancellationToken)).ShouldBeTrue();

    private sealed class NoMeasurements : IMeasurementRecorder
    {
        public void Record(Measurement measurement) { }
    }

    private sealed class RecordingTelemetry : IOperationTelemetry
    {
        public List<string> Operations { get; } = [];

        public int Opened { get; private set; }

        public List<int> PartialFailures { get; } = [];

        public IOperationScope Begin(string operation)
        {
            Opened++;
            return new Scope(this, operation);
        }

        private sealed class Scope(RecordingTelemetry owner, string operation) : IOperationScope
        {
            public void Tag(string key, string value) { }

            public void NoteWork() => owner.Operations.Add(operation);

            public void RecordRows(long rows) { }

            public void Succeeded() { }

            public void Failed(Exception exception) { }

            public void PartiallyFailed(int failureCount) => owner.PartialFailures.Add(failureCount);

            public void Dispose() { }
        }
    }

    private sealed class BlockingJob : IMaintenanceJob
    {
        public TaskCompletionSource Entered { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource Release { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public string Name => "blocking-test-job";
        public string DisplayName => "blocking test job";
        public TimeSpan? Interval => null;

        public async ValueTask<bool> RunAsync(SqliteConnection connection, CancellationToken cancellationToken)
        {
            Entered.TrySetResult();
            await Release.Task.WaitAsync(cancellationToken);
            return false;
        }
    }

    private sealed class OnDemandJob : IMaintenanceJob
    {
        private bool _hasWork = true; // due on the very first pass, same as any never-run job

        public Action? OnRun { get; set; }

        public int Runs { get; private set; }

        public string Name => "on-demand-test-job";

        public string DisplayName => "on-demand test job";

        public TimeSpan? Interval => null;

        public void SimulateNewWorkArriving() => _hasWork = true;

        public ValueTask<bool> HasWorkAsync(SqliteConnection connection, CancellationToken cancellationToken) =>
            ValueTask.FromResult(_hasWork);

        public ValueTask<bool> RunAsync(SqliteConnection connection, CancellationToken cancellationToken)
        {
            OnRun?.Invoke();
            Runs++;
            _hasWork = false; // drained until SimulateNewWorkArriving is called again
            return ValueTask.FromResult(false);
        }
    }

    private sealed class CadenceJob(TimeSpan interval) : IMaintenanceJob
    {
        public int Runs { get; private set; }

        public string Name => "cadence-test-job";

        public string DisplayName => "cadence test job";

        public TimeSpan? Interval => interval;

        public ValueTask<bool> RunAsync(SqliteConnection connection, CancellationToken cancellationToken)
        {
            Runs++;
            return ValueTask.FromResult(false);
        }
    }
}
