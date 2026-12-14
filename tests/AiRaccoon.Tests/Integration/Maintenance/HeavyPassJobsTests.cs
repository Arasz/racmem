using AiRaccoon.Core.Memory;
using AiRaccoon.Core.Memory.Filtering;
using AiRaccoon.Infrastructure.Maintenance;
using AiRaccoon.Core.SearchQuality;
using AiRaccoon.Infrastructure.Sqlite;
using AiRaccoon.Tests.TestHelpers;
using Dapper;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Logging.Testing;
using Microsoft.Extensions.Time.Testing;
using Shouldly;
using Xunit;
using xRetry.v3;

namespace AiRaccoon.Tests.Integration.Maintenance;

/// <summary>The WAL checkpoint and the retention purges run as ledger jobs on the checkpoint cadence.</summary>
[Trait(TestCategories.Category, TestCategories.Integration)]
[Trait(TestCategories.Speed, TestCategories.Fast)]
public sealed class HeavyPassJobsTests : IDisposable
{
    private readonly string _dataRoot = TestData.CreateTempRoot("heavy-pass-jobs");
    private readonly SqliteConnectionFactory _factory;
    private readonly FakeTimeProvider _time = new(new DateTimeOffset(2026, 8, 7, 12, 0, 0, TimeSpan.Zero));

    public HeavyPassJobsTests()
    {
        var options = TestData.CreateInfrastructureOptions(_dataRoot);
        _factory = new SqliteConnectionFactory(options, NullKeyProvider.Resolver(options));
    }

    public void Dispose() => TestData.DeleteTempRoot(_dataRoot);

    private IMaintenanceJob[] Jobs() =>
    [
        new WalCheckpointJob(NullLogger<WalCheckpointJob>.Instance),
        new NoiseRetentionJob(NoOpNoiseEntryStore.Instance, _time, NullLogger<NoiseRetentionJob>.Instance),
        new PromotionAndSearchQualityRetentionJob(new SqlitePromotionQueueStore(_factory, _time),
            new SqliteSearchQualityService(_factory, NullLogger<SqliteSearchQualityService>.Instance, _time), _time,
            NullLogger<PromotionAndSearchQualityRetentionJob>.Instance)
    ];

    [RetryFact]
    public async Task EachJob_IsDueOnTheConfiguredCheckpointCadence()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var connection = await _factory.OpenBankAsync(ct);
        await connection.ExecuteAsync(
            "INSERT OR REPLACE INTO settings (key, value) VALUES (@key, '7')",
            new { key = BankMaintenanceConfigKeys.CheckpointIntervalMinutesGlobal });

        foreach (var job in Jobs())
        {
            await job.RefreshIntervalAsync(connection, ct);

            job.Interval.ShouldBe(TimeSpan.FromMinutes(7), job.Name);
        }
    }

    [RetryFact]
    public async Task EachJob_WithUnreadableSettings_ReportsAFailedCheck_AndKeepsItsCadence()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var connection = await _factory.OpenBankAsync(ct);
        await connection.ExecuteAsync("DROP TABLE settings;");
        await connection.ExecuteAsync(
            "CREATE VIEW settings AS SELECT 'x' AS key, 'y' AS value FROM missing_table;");
        var jobs = Jobs();
        var runner = new MaintenanceJobRunner(_time, new NoOpMeasurementRecorder(),
            NullLogger<MaintenanceJobRunner>.Instance);

        var due = await runner.FindDueAsync(connection, jobs, ct);

        due.CheckFailures.Count.ShouldBe(jobs.Length);
        due.Jobs.ShouldBeEmpty();
        jobs.ShouldAllBe(job =>
            job.Interval == TimeSpan.FromMinutes(BankMaintenanceConfigKeys.DefaultCheckpointIntervalMinutes));
    }

    [RetryFact]
    public async Task WalCheckpointJob_TruncatesTheWal_AndRestoresTheBusyTimeout()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var connection = await _factory.OpenBankAsync(ct);
        await connection.ExecuteAsync("INSERT OR REPLACE INTO settings (key, value) VALUES ('probe.x', '1')");

        await new WalCheckpointJob(NullLogger<WalCheckpointJob>.Instance).RunAsync(connection, ct);

        new FileInfo(Path.Combine(_dataRoot, "memory.db-wal")).Length.ShouldBe(0);
        (await connection.ExecuteScalarAsync<long>("PRAGMA busy_timeout")).ShouldBe(5000);
    }

    [RetryFact]
    public async Task WalCheckpointJob_PinnedWal_IsAWarning_NotAFailure()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var connection = await _factory.OpenBankAsync(ct);
        await connection.ExecuteAsync("INSERT OR REPLACE INTO settings (key, value) VALUES ('probe.x', '1')");
        await using var reader = await _factory.OpenBankAsync(ct);
        await reader.ExecuteAsync("BEGIN;");
        await reader.ExecuteScalarAsync<long>("SELECT count(*) FROM settings");
        var logger = new FakeLogger<WalCheckpointJob>();

        await new WalCheckpointJob(logger).RunAsync(connection, ct);

        logger.Collector.GetSnapshot().ShouldContain(r => r.Id.Id == 511);
        await reader.ExecuteAsync("ROLLBACK;");
    }
}
