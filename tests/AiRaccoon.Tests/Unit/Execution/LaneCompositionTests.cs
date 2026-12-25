using AiRaccoon.Infrastructure.Metrics;
using AiRaccoon.Infrastructure.Logging;
using AiRaccoon.Infrastructure.Extraction;
using AiRaccoon.Infrastructure.Degradation;
using AiRaccoon.Core.Metrics;
using AiRaccoon.Core.EventPump;
using AiRaccoon.Core.Observability;
using AiRaccoon.Infrastructure.Embedding;
using AiRaccoon.Infrastructure.Execution;
using AiRaccoon.Infrastructure.Maintenance;
using AiRaccoon.Infrastructure.Options;
using AiRaccoon.Setup;
using Microsoft.Data.Sqlite;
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
            .ShouldBe([typeof(ModelMigrationRequest), typeof(EmbedDrainRequest)]);
        lanes.Other.Select(t => t.RequestType).ShouldBe([
            typeof(LogFlushRequest), typeof(MetricsFlushRequest), typeof(MaintenanceCheckRequest),
            typeof(MaintenanceJobRequest), typeof(SweepRequest), typeof(ExtractionRequest)
        ]);
        var all = lanes.Embedding.Concat(lanes.Other).ToList();
        all.ShouldNotContain(t => t.RequestType == typeof(LogEntry) || t.RequestType == typeof(Measurement));
    }

    [Fact]
    public void TheCliGraph_ResolvesTheStoreAndItsMigrationQueue()
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.RegisterCoreMemoryServices(new InfrastructureOptions { DataRoot = _dataRoot, Scope = InstallScope.User });
        using var provider = services.BuildServiceProvider();

        provider.GetRequiredService<IEventPump<ModelMigrationRequest>>().ShouldNotBeNull();
    }

    [Fact]
    public async Task LaneTwo_FlushAndLongJobQueued_FlushRunsFirst()
    {
        var ct = TestContext.Current.CancellationToken;
        var services = new ServiceCollection();
        services.AddLogging();
        services.RegisterMemoryServices(new InfrastructureOptions { DataRoot = _dataRoot, Scope = InstallScope.User });
        var job = new BarrierJob();
        services.AddSingleton<IReadOnlyList<IMaintenanceJob>>([job, new BarrierJob(ModelMigrationJob.JobName)]);
        using var provider = services.BuildServiceProvider();
        var flushes = provider.GetRequiredService<IEventPump<LogFlushRequest>>();
        var flushWaiting = -1L;
        job.OnRun = () => flushWaiting = flushes.QueuedCount;
        provider.GetRequiredService<IEventPump<MaintenanceJobRequest>>()
            .TryEnqueue(new MaintenanceJobRequest(job.Name));
        flushes.TryEnqueue(new LogFlushRequest());

        using var stop = CancellationTokenSource.CreateLinkedTokenSource(ct);
        var lane = new Lane(provider.GetRequiredService<ExecutorLanes>().Other).RunAsync(stop.Token);
        await job.Started.Task.WaitAsync(TimeSpan.FromSeconds(30), ct);
        await stop.CancelAsync();
        job.Release.TrySetResult();
        await Should.ThrowAsync<OperationCanceledException>(() => lane);

        flushWaiting.ShouldBe(0);
    }

    private sealed class BarrierJob(string name = "barrier") : IMaintenanceJob
    {
        public string Name => name;
        public string DisplayName => name;
        public TimeSpan? Interval => null;
        public Action OnRun { get; set; } = static () => { };
        public TaskCompletionSource Started { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource Release { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public ValueTask<bool> HasWorkAsync(SqliteConnection connection, CancellationToken cancellationToken) =>
            ValueTask.FromResult(name == "barrier");

        public async ValueTask<bool> RunAsync(SqliteConnection connection, CancellationToken cancellationToken)
        {
            OnRun();
            Started.TrySetResult();
            await Release.Task.WaitAsync(cancellationToken);
            return false;
        }
    }
}
