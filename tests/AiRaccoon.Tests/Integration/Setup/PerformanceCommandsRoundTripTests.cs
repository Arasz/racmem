using AiRaccoon.Core.Observability;
using AiRaccoon.Infrastructure.Execution;
using AiRaccoon.Infrastructure.Logging;
using AiRaccoon.Core.EventPump;
using AiRaccoon.Core.Memory;
using AiRaccoon.Core.Metrics;
using AiRaccoon.Infrastructure.Maintenance;
using AiRaccoon.Infrastructure.Metrics;
using AiRaccoon.Infrastructure.Sqlite;
using AiRaccoon.Setup.Cli.Commands;
using AiRaccoon.Tests.TestHelpers;
using Dapper;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Time.Testing;
using Shouldly;
using xRetry.v3;
using Xunit;
using LogEntry = AiRaccoon.Core.Observability.LogEntry;

namespace AiRaccoon.Tests.Integration.Setup;

/// <summary>
///     The round-trip gate: a value the CLI writes must be visible to the actual consuming
///     subsystem, not merely present as a settings row (a wrong settings key would pass a
///     write-only assertion but leave the reader on its default forever). Each test writes
///     through <see cref="PerformanceCommands" /> and then runs the real reader
///     (<see cref="MetricsFlusher" /> or <see cref="MetricsRetentionJob" />) against the same
///     underlying settings store — break it by writing to a different key and the reader keeps
///     using its default, failing the assertion.
/// </summary>
[Trait(TestCategories.Category, TestCategories.Integration)]
[Trait(TestCategories.Speed, TestCategories.Fast)]
public sealed class PerformanceCommandsRoundTripTests : IDisposable
{
    private static readonly DateTimeOffset FixedNow = new(2026, 8, 16, 0, 0, 0, TimeSpan.Zero);

    private readonly string _dataRoot = TestData.CreateTempRoot("performance-cli-roundtrip");

    public void Dispose() => TestData.DeleteTempRoot(_dataRoot);

    /// <summary>MetricsFlusher.ApplyBufferCapacitySafeAsync reads buffer capacity exactly once, at
    /// the top of ExecuteAsync — "next server restart" in product terms.</summary>
    [RetryFact]
    public async Task SetBufferCapacity_IsAppliedByMetricsFlusher_OnStartup()
    {
        var settings = new InMemorySettings();
        var (exit, _, _) = await CliRun.RunAsync(["settings", "metrics", "buffer-capacity", "17"],
            TestData.CreateConfigCommands(new DelegatingMemoryStore(settings), performance: new PerformanceCommands()));
        exit.ShouldBe(0);

        var buffer = new MeasurementBuffer(MetricsConfigKeys.DefaultBufferCapacity);
        var time = new FakeTimeProvider(FixedNow);
        var flusher = new MetricsFlusher(buffer, new NoopMetricsStore(), settings, time, TestTelemetry.None,
            new EventPump<MetricsFlushRequest>(new PumpTopic(1, 1, true)),
            NullLogger<MetricsFlusher>.Instance);

        var logs = new LogFlusher(new LogBuffer(1), new NoLogStore(), settings, new LogLevelFloor(), time,
            TestTelemetry.None, NoOpMeasurementRecorder.Instance,
            new EventPump<LogFlushRequest>(new PumpTopic(1, 1, true)), NullLogger<LogFlusher>.Instance);
        await new FlushLifecycleService(logs, flusher, TestTelemetry.None)
            .StartingAsync(TestContext.Current.CancellationToken);

        buffer.Capacity.ShouldBe(17, "MetricsFlusher must have read the CLI-set capacity, not the default");
    }

    /// <summary>MetricsFlusher.ReadFlushIntervalSafeAsync re-reads the interval for the
    /// cadence trigger — "next flush tick" in product terms.</summary>
    [RetryFact]
    public async Task SetFlushInterval_IsAppliedByMetricsFlusher_OnTheNextTick()
    {
        var settings = new InMemorySettings();
        var (exit, _, _) = await CliRun.RunAsync(["settings", "metrics", "flush-interval", "5"],
            TestData.CreateConfigCommands(new DelegatingMemoryStore(settings), performance: new PerformanceCommands()));
        exit.ShouldBe(0);

        var buffer = new MeasurementBuffer(1000);
        buffer.TryEnqueue(new Measurement("test.metric", MeasurementKind.Counter, 1, "count", FixedNow));
        var store = new RecordingMetricsStore();
        var time = new FakeTimeProvider(FixedNow);
        var flusher = new MetricsFlusher(buffer, store, settings, time, TestTelemetry.None,
            new EventPump<MetricsFlushRequest>(new PumpTopic(1, 1, true)),
            NullLogger<MetricsFlusher>.Instance);

        using var cts = new CancellationTokenSource();
        var topic = flusher.CreateTopic();
        var run = flusher.CreateTrigger().RunAsync(cts.Token);

        time.Advance(TimeSpan.FromSeconds(4));
        (await topic.RunOneAsync(cts.Token)).ShouldBeFalse("the CLI-set interval has not passed");
        time.Advance(TimeSpan.FromSeconds(1));
        await topic.WaitForRequestAsync(cts.Token).WaitAsync(TimeSpan.FromSeconds(10), cts.Token);
        (await topic.RunOneAsync(cts.Token)).ShouldBeTrue();

        store.Saved.ShouldContain(m => m.Name == "metrics.flush.duration_ms",
            "the flush must have run at the CLI-set 5s interval, not the 30s default");
        run.IsFaulted.ShouldBeFalse();
        await cts.CancelAsync();
    }

    /// <summary>MetricsRetentionJob re-reads the retention window on every maintenance pass —
    /// "next maintenance pass" in product terms. Reads through the real settings table, not a fake.</summary>
    [RetryFact]
    public async Task SetRetention_IsAppliedByMetricsRetentionJob_OnTheNextPass()
    {
        var options = TestData.CreateInfrastructureOptions(_dataRoot);
        var factory = new SqliteConnectionFactory(options, NullKeyProvider.Resolver(options));
        var store = new DelegatingMemoryStore(new SqliteSettingsStore(factory));

        var (exit, _, _) = await CliRun.RunAsync(["settings", "metrics", "retention", "5"],
            TestData.CreateConfigCommands(store, performance: new PerformanceCommands()));
        exit.ShouldBe(0);

        await using var connection = await factory.OpenBankAsync(TestContext.Current.CancellationToken);
        await SeedMetricAsync(connection, "outside-5-day-window", FixedNow.AddDays(-6).ToUnixTimeSeconds());
        await SeedMetricAsync(connection, "inside-5-day-window", FixedNow.AddDays(-4).ToUnixTimeSeconds());

        var time = new FakeTimeProvider(FixedNow);
        await new MaintenanceJobRunner(time, new NoOpMeasurementRecorder(), NullLogger<MaintenanceJobRunner>.Instance)
            .RunDueAsync(connection, [new MetricsRetentionJob(time)], TestContext.Current.CancellationToken);

        var survivors = (await connection.QueryAsync<string>("SELECT name FROM metrics ORDER BY name")).ToList();
        survivors.ShouldBe(["inside-5-day-window"],
            "the reaper must have purged at the CLI-set 5-day window, not the 28-day default");
    }

    private static async Task SeedMetricAsync(SqliteConnection connection, string name, long recordedAt) =>
        await connection.ExecuteAsync(
            "INSERT INTO metrics (name, kind, value, unit, recorded_at) VALUES (@name, 'counter', 1, 'ms', @recordedAt)",
            new { name, recordedAt });

    /// <summary>Forwards IMemoryStore's settings surface to a given ISettingsStore so a CLI write
    /// and a reader's own read go through the exact same backing store.</summary>
    private sealed class DelegatingMemoryStore(ISettingsStore inner) : FakeMemoryStore
    {
        public override Task<string?> GetSettingAsync(string key, CancellationToken cancellationToken = default) => inner.GetSettingAsync(key, cancellationToken);

        public override Task SetSettingAsync(string key, string value, CancellationToken cancellationToken = default) => inner.SetSettingAsync(key, value, cancellationToken);
    }

    private sealed class NoLogStore : ILogStore
    {
        public Task<bool> IsAvailableAsync(CancellationToken cancellationToken = default) => Task.FromResult(true);

        public Task<long> GetOrCreateSnapshotAsync(CancellationToken cancellationToken = default) => Task.FromResult(1L);

        public Task<LogSaveResult> SaveBatchAsync(IReadOnlyList<LogEntry> entries,
            CancellationToken cancellationToken = default) => Task.FromResult(new LogSaveResult(entries.Count, null));
    }

    private sealed class NoopMetricsStore : IMetricsStore
    {
        public Task<MetricsSaveResult> SaveBatchAsync(IReadOnlyList<Measurement> measurements, CancellationToken cancellationToken = default) =>
            Task.FromResult(new MetricsSaveResult(measurements.Count, measurements.Count, null));
    }

    private sealed class RecordingMetricsStore : IMetricsStore
    {
        public List<Measurement> Saved { get; } = [];

        public Task<MetricsSaveResult> SaveBatchAsync(IReadOnlyList<Measurement> measurements, CancellationToken cancellationToken = default)
        {
            Saved.AddRange(measurements);
            return Task.FromResult(new MetricsSaveResult(measurements.Count, measurements.Count, null));
        }
    }
}
