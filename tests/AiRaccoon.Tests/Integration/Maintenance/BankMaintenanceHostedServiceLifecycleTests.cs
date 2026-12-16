using AiRaccoon.Infrastructure.Maintenance;
using AiRaccoon.Infrastructure.Sqlite;
using Microsoft.Extensions.Logging.Testing;
using Shouldly;
using Xunit;
using xRetry.v3;

namespace AiRaccoon.Tests.Integration.Maintenance;

/// <summary>Lifecycle contract: one checkpoint at start, a best-effort one at stop, and no loop.</summary>
[Trait(TestCategories.Category, TestCategories.Integration)]
[Trait(TestCategories.Speed, TestCategories.Fast)]
public sealed class BankMaintenanceHostedServiceLifecycleTests : IDisposable
{
    private readonly string _dataRoot = TestData.CreateTempRoot("bank-maintenance");
    private readonly SqliteConnectionFactory _factory;
    private readonly FakeLogger<BankMaintenanceHostedService> _logger;
    private readonly BankMaintenanceHostedService _service;

    public BankMaintenanceHostedServiceLifecycleTests()
    {
        var options = TestData.CreateInfrastructureOptions(_dataRoot);
        _factory = new SqliteConnectionFactory(options, NullKeyProvider.Resolver(options));
        _logger = new FakeLogger<BankMaintenanceHostedService>();
        _service = new BankMaintenanceHostedService(_factory,
            new WalCheckpointJob(new FakeLogger<WalCheckpointJob>(_logger.Collector)), TestTelemetry.None, _logger);
    }

    public void Dispose() => TestData.DeleteTempRoot(_dataRoot);

    private string WalPath => Path.Combine(_dataRoot, "memory.db-wal");

    /// <summary>Step budget for the advance-until helpers: a count of fake-clock steps, never a wall-clock deadline (PR #464).</summary>
    [RetryFact]
    public async Task StartAsync_CheckpointsTheWal_AndStartsNoLoop()
    {
        await using (var seed = await _factory.OpenBankAsync(TestContext.Current.CancellationToken))
        {
            await using var command = seed.CreateCommand();
            command.CommandText = "INSERT OR REPLACE INTO settings (key, value) VALUES ('probe.x', '1')";
            await command.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
        }

        await _service.StartAsync(TestContext.Current.CancellationToken);

        new FileInfo(WalPath).Length.ShouldBe(0);
        _service.Ticks.Count.ShouldBe(1);
        _logger.Collector.GetSnapshot().ShouldContain(r => r.Id.Id == 510);
        await _service.StopAsync(TestContext.Current.CancellationToken);
        _logger.Collector.GetSnapshot().ShouldNotContain(r => r.Id.Id == 515);
    }
}
