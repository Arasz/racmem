using AiRaccoon.Infrastructure.Metrics;
using AiRaccoon.Infrastructure.Logging;
using AiRaccoon.Infrastructure.Extraction;
using AiRaccoon.Infrastructure.Degradation;
using AiRaccoon.Core.Metrics;
using AiRaccoon.Core.Observability;
using AiRaccoon.Infrastructure.Embedding;
using AiRaccoon.Infrastructure.Execution;
using AiRaccoon.Infrastructure.Maintenance;
using AiRaccoon.Infrastructure.Options;
using AiRaccoon.Setup;
using Microsoft.Extensions.DependencyInjection;
using Shouldly;
using Xunit;

namespace AiRaccoon.Tests.Unit.Execution;

/// <summary>What the composition root puts on each lane, in the order a lane visits it.</summary>
[Trait(TestCategories.Category, TestCategories.Unit)]
[Trait(TestCategories.Speed, TestCategories.Fast)]
public sealed class LaneCompositionTests : IDisposable
{
    private readonly string _dataRoot = TestData.CreateTempRoot("lane-composition");

    public void Dispose() => TestData.DeleteTempRoot(_dataRoot);

    [Fact]
    public void LaneComposition_EveryTopicCoalesces_AndNoneCarriesLogEntryOrMeasurement()
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.RegisterMemoryServices(new InfrastructureOptions { DataRoot = _dataRoot, Scope = InstallScope.User });
        using var provider = services.BuildServiceProvider();

        var lanes = provider.GetRequiredService<ExecutorLanes>();

        // Lane 1 is exactly these two: nothing on it may vacuum, or the vacuum would wait for its own turn.
        lanes.Embedding.Select(t => t.RequestType)
            .ShouldBe([typeof(EmbedDrainRequest), typeof(ModelMigrationRequest)]);
        lanes.Other.Select(t => t.RequestType).ShouldBe([
            typeof(MaintenanceCheckRequest), typeof(MaintenanceJobRequest), typeof(SweepRequest),
            typeof(ExtractionRequest), typeof(LogFlushRequest),
            typeof(MetricsFlushRequest)
        ]);
        var all = lanes.Embedding.Concat(lanes.Other).ToList();
        all.ShouldNotContain(t => t.RequestType == typeof(LogEntry) || t.RequestType == typeof(Measurement));
    }
}
