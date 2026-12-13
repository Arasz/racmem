using AiRaccoon.Core.Access;
using AiRaccoon.Core.Degradation;
using AiRaccoon.Core.Memory;
using AiRaccoon.Core.Metrics;
using AiRaccoon.Infrastructure.Degradation;
using AiRaccoon.Infrastructure.Scheduling;
using AiRaccoon.Infrastructure.Sqlite;
using AiRaccoon.Tests.TestHelpers;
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
    private readonly BackgroundScheduler _scheduler;
    private readonly SqliteMemoryStore _store;
    private readonly FakeTimeProvider _time;

    public SweepTaskTests()
    {
        var options = TestData.CreateInfrastructureOptions(_dataRoot);
        var factory = new SqliteConnectionFactory(options, NullKeyProvider.Resolver(options));
        _time = new FakeTimeProvider(FixedNow);
        _store = TestData.CreateMemoryStore(factory,
            new FakeLogger<SqliteMemoryStore>(), new SqliteMemorySourceStore(factory), new SingleChunkChunker(), _time, TestData.CreateEmbeddingService(), null, null, null, null, null, null, null);
        var sweep = new SweepTask(_store, new SweepService(_store, _time), TestTelemetry.None,
            new FakeLogger<SweepTask>());
        _scheduler = new BackgroundScheduler([sweep], _time, new NoMeasurements(), TestTelemetry.None,
            new FakeLogger<BackgroundScheduler>());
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
        await _scheduler.StartAsync(ct);
        (await _scheduler.Waits.WaitAsync(1, Deadline, ct)).ShouldBeTrue();

        _time.Advance(TimeSpan.FromHours(IntervalHours - 1));

        (await _scheduler.Waits.WaitAsync(2, TimeSpan.FromSeconds(2), ct))
            .ShouldBeFalse("a second wait means a turn ran before the interval ended");
        (await RemainingHashesAsync()).ShouldContain(hash);
        _time.Advance(TimeSpan.FromHours(1));
        (await _scheduler.Waits.WaitAsync(2, Deadline, ct)).ShouldBeTrue();
        await _scheduler.StopAsync(ct);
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
        await _scheduler.StartAsync(cancellationToken);
        (await _scheduler.Waits.WaitAsync(1, Deadline, cancellationToken)).ShouldBeTrue();

        _time.Advance(TimeSpan.FromHours(IntervalHours));

        (await _scheduler.Waits.WaitAsync(2, Deadline, cancellationToken)).ShouldBeTrue();
        await _scheduler.StopAsync(cancellationToken);
    }

    private async Task<IReadOnlyList<string>> RemainingHashesAsync()
    {
        var entries = await _store.ListContextAsync(ProjectId, ContextNaming.ProjectContext(ProjectId),
            TestContext.Current.CancellationToken);
        return [.. entries.Select(e => e.Hash)];
    }

    private sealed class NoMeasurements : IMeasurementRecorder
    {
        public void Record(Measurement measurement) { }
    }
}
