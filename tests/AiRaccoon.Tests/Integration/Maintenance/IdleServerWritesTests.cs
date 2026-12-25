using AiRaccoon.Core.EventPump;
using AiRaccoon.Core.Projects;
using AiRaccoon.Infrastructure.Degradation;
using AiRaccoon.Infrastructure.Execution;
using AiRaccoon.Infrastructure.Logging;
using AiRaccoon.Infrastructure.Maintenance;
using AiRaccoon.Infrastructure.Metrics;
using AiRaccoon.Infrastructure.Options;
using AiRaccoon.Infrastructure.Sqlite;
using AiRaccoon.Setup;
using Dapper;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Time.Testing;
using Shouldly;
using Xunit;
using xRetry.v3;

namespace AiRaccoon.Tests.Integration.Maintenance;

/// <summary>What a server with no work writes to its bank.</summary>
[Trait(TestCategories.Category, TestCategories.Integration)]
[Trait(TestCategories.Speed, TestCategories.Fast)]
public sealed class IdleServerWritesTests : IDisposable
{
    private readonly string _dataRoot = TestData.CreateTempRoot("idle-writes");
    private readonly FakeTimeProvider _time = new(new DateTimeOffset(2026, 1, 15, 12, 0, 0, TimeSpan.Zero));

    public void Dispose() => TestData.DeleteTempRoot(_dataRoot);

    [RetryFact]
    public async Task TenIdleMinutes_WriteOnlyRuntimeSamplesAndTheirFlushFigures()
    {
        var ct = TestContext.Current.CancellationToken;
        var services = new ServiceCollection();
        services.AddLogging();
        services.RegisterMemoryServices(new InfrastructureOptions { DataRoot = _dataRoot, Scope = InstallScope.User });
        services.AddSingleton<TimeProvider>(_time);
        using var provider = services.BuildServiceProvider();
        var lanes = provider.GetRequiredService<ExecutorLanes>();

        await RunTicksAsync(provider, lanes, 8, ct);
        await using var connection = await provider.GetRequiredService<ISqliteConnectionFactory>().OpenBankAsync(ct);
        var settled = await connection.ExecuteScalarAsync<long>("SELECT COALESCE(MAX(rowid), 0) FROM metrics");

        await RunTicksAsync(provider, lanes, 40, ct);

        var names = (await connection.QueryAsync<string>(
            "SELECT DISTINCT name FROM metrics WHERE rowid > @settled", new { settled })).ToList();
        names.ShouldNotBeEmpty();
        names.ShouldAllBe(name => name.StartsWith("dotnet.", StringComparison.Ordinal)
                                  || name.StartsWith("metrics.", StringComparison.Ordinal));
    }

    // Each tick is what the 15 s timers queue, run until both lanes are empty.
    private async Task RunTicksAsync(ServiceProvider provider, ExecutorLanes lanes, int ticks,
        CancellationToken ct)
    {
        for (var tick = 0; tick < ticks; tick++)
        {
            provider.GetRequiredService<IEventPump<MaintenanceCheckRequest>>().TryEnqueue(new());
            provider.GetRequiredService<IEventPump<LogFlushRequest>>().TryEnqueue(new());
            provider.GetRequiredService<IEventPump<MetricsFlushRequest>>().TryEnqueue(new());
            var ran = true;
            while (ran)
            {
                ran = false;
                foreach (var topic in lanes.Embedding.Concat(lanes.Other))
                {
                    ran |= await topic.RunOneAsync(ct);
                }
            }

            _time.Advance(TimeSpan.FromSeconds(15));
        }
    }
}
