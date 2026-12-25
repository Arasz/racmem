using NSubstitute;
using AiRaccoon.Tests.Unit.Sweep;
using AiRaccoon.Core.EventPump;
using AiRaccoon.Core.Access;
using AiRaccoon.Core.Degradation;
using AiRaccoon.Core.Memory;
using AiRaccoon.Core.Metrics;
using AiRaccoon.Infrastructure.Degradation;
using AiRaccoon.Infrastructure.Execution;
using AiRaccoon.Infrastructure.Sqlite;
using AiRaccoon.Tests.TestHelpers;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Logging.Testing;
using Microsoft.Extensions.Time.Testing;
using Shouldly;
using Xunit;
using xRetry.v3;
using SqliteMemoryStore = AiRaccoon.Infrastructure.Sqlite.Memory.SqliteMemoryStore;

namespace AiRaccoon.Tests.Integration.Sweep;

/// <summary>
///     The reaper contract over a real bank: a tick actually deletes the expired row, and the
///     kill switch (sweep.enabled.global=false) leaves it alone. Signal-driven (TickSignal +
///     FakeTimeProvider), no sleeps.
/// </summary>
[Trait(TestCategories.Category, TestCategories.Integration)]
[Trait(TestCategories.Speed, TestCategories.Fast)]
public sealed class SweepTaskTests : IDisposable
{
    private const string ProjectId = "acme";

    /// <summary>Longer than the entry's 1-day TTL, so one tick both fires and expires the row.</summary>
    private const int IntervalHours = 48;

    private static readonly TimeSpan Deadline = TimeSpan.FromSeconds(10);

    private static readonly DateTimeOffset FixedNow = new(2026, 1, 15, 12, 0, 0, TimeSpan.Zero);

    private readonly string _dataRoot = TestData.CreateTempRoot("sweep-hosted-service");
    private readonly Executor _executor;
    private readonly CadenceTrigger<SweepRequest> _trigger;
    private readonly TurnTelemetry _telemetry = new(SweepTask.OperationName);
    private readonly SqliteMemoryStore _store;
    private readonly CountingTimeProvider _time;

    public SweepTaskTests()
    {
        var options = TestData.CreateInfrastructureOptions(_dataRoot);
        var factory = new SqliteConnectionFactory(options, NullKeyProvider.Resolver(options));
        _time = new CountingTimeProvider(FixedNow);
        _store = TestData.CreateMemoryStore(factory,
            new FakeLogger<SqliteMemoryStore>(), new SqliteMemorySourceStore(factory), new SingleChunkChunker(), _time, TestData.CreateEmbeddingService(), null, null, null, null, null, null, null);
        var sweep = new SweepTask(_store, new SweepService(_store, _time), TestData.NewRequestPump<SweepRequest>(), _time,
            NoOpMeasurementRecorder.Instance, _telemetry,
            new FakeLogger<SweepTask>());
        _trigger = (CadenceTrigger<SweepRequest>)sweep.CreateTrigger();
        _executor = new Executor(new ExecutorLanes([], [sweep.CreateTopic()]), [_trigger], TestTelemetry.None,
            NullLogger<Executor>.Instance);
    }

    public void Dispose()
    {
        TestData.DeleteTempRoot(_dataRoot);
    }

    [RetryFact]
    public async Task ReaperTick_DeletesTheExpiredRow()
    {
        var hash = await SeedExpiringEntryAsync();

        await RunOneTickAsync();

        (await RemainingHashesAsync()).ShouldNotContain(hash,
            "the reaper tick must delete the expired row, not merely report it");
    }

    [RetryFact]
    public async Task ASweep_WaitsTheWholeConfiguredInterval()
    {
        var hash = await SeedExpiringEntryAsync();
        var ct = TestContext.Current.CancellationToken;
        await _executor.StartAsync(ct);
        (await _trigger.Waits.WaitAsync(1, Deadline, ct)).ShouldBeTrue();

        _time.Advance(TimeSpan.FromHours(IntervalHours - 1));

        // Advance runs a due timer's callback before it returns, so the count is final here.
        _time.Fired.ShouldBe(0, "the trigger's timer fired before the interval ended");
        (await RemainingHashesAsync()).ShouldContain(hash);
        _time.Advance(TimeSpan.FromHours(1));
        _time.Fired.ShouldBe(1);
        (await _telemetry.Turns.WaitAsync(1, Deadline, ct)).ShouldBeTrue();
        await _executor.StopAsync(ct).WaitAsync(Deadline, ct);
        (await RemainingHashesAsync()).ShouldNotContain(hash);
    }

    [RetryFact]
    public async Task ReaperTick_WhenSweepIsDisabled_LeavesTheRowPresent()
    {
        var hash = await SeedExpiringEntryAsync();
        await _store.SetSettingAsync(SweepConfigKeys.EnabledGlobal, "false",
            TestContext.Current.CancellationToken);

        await RunOneTickAsync();

        (await RemainingHashesAsync()).ShouldContain(hash);
    }

    /// <summary>
    ///     Writes one entry, gives it a 1-day TTL, and raises the threshold above the stored
    ///     rating: ratings only move on a search hit, so an unsearched entry sits at 0.5 forever.
    ///     Also opts the project into full access mode (H6): the reaper now honours the same
    ///     Destructive requirement trigger_maintenance action=memory_cleanup enforces at the MCP boundary, so a project that
    ///     has not consented no longer gets swept just because the caller is a timer.
    /// </summary>
    private async Task<string> SeedExpiringEntryAsync()
    {
        var cancellationToken = TestContext.Current.CancellationToken;
        var entry = await _store.WriteAsync(new MemoryWriteRequest(ProjectId, "an expiring note"),
            cancellationToken);
        (await _store.SetEntryTtlAsync(ProjectId, entry.Hash, EntryTtl.MinDays, cancellationToken))
            .ShouldBeTrue();
        await _store.SetSettingAsync(SweepThreshold.SettingKey, "0.9", cancellationToken);
        await _store.SetSettingAsync(SweepConfigKeys.IntervalHoursGlobal,
            IntervalHours.ToString(), cancellationToken);
        await _store.SetSettingAsync(AccessModePolicy.ProjectSettingKey(ProjectId), "full", cancellationToken);
        return entry.Hash;
    }

    /// <summary>Start, wait for the timer to arm, advance exactly one interval, wait for the pass.</summary>
    private async Task RunOneTickAsync()
    {
        var cancellationToken = TestContext.Current.CancellationToken;
        await _executor.StartAsync(cancellationToken);
        (await _trigger.Waits.WaitAsync(1, Deadline, cancellationToken)).ShouldBeTrue();

        _time.Advance(TimeSpan.FromHours(IntervalHours));

        (await _telemetry.Turns.WaitAsync(1, Deadline, cancellationToken)).ShouldBeTrue();
        await _executor.StopAsync(cancellationToken).WaitAsync(Deadline, cancellationToken);
    }

    private async Task<IReadOnlyList<string>> RemainingHashesAsync()
    {
        var entries = await _store.ListContextAsync(ProjectId, ContextNaming.ProjectContext(ProjectId),
            TestContext.Current.CancellationToken);
        return [.. entries.Select(e => e.Hash)];
    }

    /// <summary>Counts timer callbacks; the trigger's periodic timer is the only one on this clock.</summary>
    private sealed class CountingTimeProvider(DateTimeOffset start) : FakeTimeProvider(start)
    {
        private int _fired;

        public int Fired => Volatile.Read(ref _fired);

        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period) =>
            base.CreateTimer(s =>
            {
                Interlocked.Increment(ref _fired);
                callback(s);
            }, state, dueTime, period);
    }

    [RetryFact]
    public async Task AFlush_WaitsForAtMostOneProject()
    {
        var lane = new FlushBesideTurns();
        var (task, pump) = ThreeProjectSweep(projectId =>
        {
            lane.Record(projectId);
            if (projectId == "p1")
            {
                lane.QueueFlush();
            }
        });
        pump.TryEnqueue(new SweepRequest());

        var ran = await lane.RunAsync(task.CreateTopic(), 4, TestContext.Current.CancellationToken);

        ran.ShouldBe(["p1", "flush", "p2", "p3"]);
    }

    [RetryFact]
    public async Task AFailedProject_DoesNotStopTheNextOne()
    {
        var lane = new FlushBesideTurns();
        var (task, pump) = ThreeProjectSweep(projectId =>
        {
            lane.Record(projectId);
            if (projectId == "p1")
            {
                throw new InvalidOperationException("p1 fails");
            }
        });
        pump.TryEnqueue(new SweepRequest());

        var ran = await lane.RunAsync(task.CreateTopic(), 3, TestContext.Current.CancellationToken);

        ran.ShouldBe(["p1", "p2", "p3"]);
    }

    [RetryFact]
    public async Task ASweepTurnedOffMidPass_SweepsNoFurtherProject()
    {
        var swept = new List<string>();
        var store = new FakeSweepStore();
        var (task, _) = ThreeProjectSweep(swept.Add, store);
        var ct = TestContext.Current.CancellationToken;

        await task.RunAsync(ct);
        store.Settings[SweepConfigKeys.EnabledGlobal] = "false";
        await task.RunAsync(ct);
        await task.RunAsync(ct);

        swept.ShouldBe(["p1"]);
    }

    [RetryFact]
    public async Task AThresholdChangedMidPass_AppliesToTheNextProject()
    {
        var thresholds = new List<double>();
        var store = new FakeSweepStore();
        store.Settings[SweepThreshold.SettingKey] = "0.5";
        var (task, _) = ThreeProjectSweep(_ => { }, store, thresholds.Add);
        var ct = TestContext.Current.CancellationToken;

        await task.RunAsync(ct);
        store.Settings[SweepThreshold.SettingKey] = "0.1";
        await task.RunAsync(ct);

        thresholds.ShouldBe([0.5, 0.1]);
    }

    private (SweepTask Task, IEventPump<SweepRequest> Pump) ThreeProjectSweep(Action<string> onSweep,
        FakeSweepStore? settings = null, Action<double>? onThreshold = null)
    {
        var store = settings ?? new FakeSweepStore();
        store.Projects.Clear();
        store.Projects.AddRange(["p1", "p2", "p3"]);
        store.Settings[AccessModePolicy.GlobalSettingKey] = "full";
        var sweeper = Substitute.For<ISweepService>();
        sweeper.SweepAsync(Arg.Any<string>(), Arg.Any<double>(), Arg.Any<bool>(), Arg.Any<CancellationToken>())
            .Returns(call =>
            {
                onSweep(call.ArgAt<string>(0));
                onThreshold?.Invoke(call.ArgAt<double>(1));
                return Task.FromResult(new SweepOutcome([], []));
            });
        var pump = TestData.NewRequestPump<SweepRequest>();
        return (new SweepTask(store, sweeper, pump, _time, NoOpMeasurementRecorder.Instance, _telemetry,
            new FakeLogger<SweepTask>()), pump);
    }
}
