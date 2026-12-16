using AiRaccoon.Core.Memory.Filtering;
using AiRaccoon.Core.EventPump;
using AiRaccoon.Infrastructure.Embedding;
using AiRaccoon.Infrastructure.Execution;
using AiRaccoon.Infrastructure.Maintenance;
using AiRaccoon.Infrastructure.Sqlite;
using AiRaccoon.Tests.TestHelpers;
using Dapper;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Logging.Testing;
using Microsoft.Extensions.Time.Testing;
using NSubstitute;
using Shouldly;
using Xunit;
using xRetry.v3;

namespace AiRaccoon.Tests.Integration.Maintenance;

/// <summary>
///     The acceptance gate for .NET-F1: `repair reingest --apply` (and any other writer) leaves
///     rows `embed_state = 'pending'`, and nothing drained them until the heavy pass's own
///     (default 60-minute) cadence — measured on the real bank, 14,941 rows sat unembedded for
///     hours. This drives the real executor and maintenance turns, not just
///     <see cref="PendingEmbedJob" /> in isolation, so it also proves the job is actually wired into
///     the maintenance machinery, not merely capable of draining if someone remembered to call it.
///     <para>
///         WP11-B2: <see cref="PendingEmbedJob" /> only signals now, so the first test also runs the
///         real <see cref="EmbedDrainTurn" /> consumer sharing the same pump — the production
///         wiring end to end, not just "the job enqueued something".
///     </para>
/// </summary>
[Trait(TestCategories.Category, TestCategories.Integration)]
[Trait(TestCategories.Speed, TestCategories.Fast)]
public sealed class PendingEmbedMaintenanceDrainTests : IDisposable
{
    private static readonly DateTimeOffset FixedNow = new(2026, 8, 17, 12, 0, 0, TimeSpan.Zero);

    private readonly string _dataRoot = TestData.CreateTempRoot("pending-embed-drain");
    private readonly SqliteConnectionFactory _factory;
    private readonly IModelMigrationLease _modelMigrationLease = Substitute.For<IModelMigrationLease>();
    private readonly FakeTimeProvider _time;

    public PendingEmbedMaintenanceDrainTests()
    {
        var options = TestData.CreateInfrastructureOptions(_dataRoot);
        _factory = new SqliteConnectionFactory(options, NullKeyProvider.Resolver(options));
        _time = new FakeTimeProvider(FixedNow);
    }

    public void Dispose() => TestData.DeleteTempRoot(_dataRoot);

    /// <summary>The first due-check is queued at start, so rows left pending before it are drained.</summary>
    [RetryFact]
    public async Task StartupCheck_WithPendingEmbedJobRegistered_DrainsPendingRows()
    {
        await SeedPendingRowsAsync(3);
        await ConfigureProviderAsync();
        var pump = TestData.NewEmbedDrainPump();
        var entryEmbedder = TestData.CreateEntryEmbedder(new CountingEmbeddingService(), _modelMigrationLease, _time, new VecDimensionReconciler());
        var drain = NewDrain(pump, entryEmbedder);
        using var executor = ExecutorWith([new PendingEmbedJob(entryEmbedder, pump)], drain, pump);

        await executor.StartAsync(TestContext.Current.CancellationToken);
        (await drain.Drains.WaitAsync(1, TimeSpan.FromSeconds(10), TestContext.Current.CancellationToken))
            .ShouldBeTrue();

        (await PendingCountAsync()).ShouldBe(0);
        await executor.StopAsync(TestContext.Current.CancellationToken).WaitAsync(TimeSpan.FromSeconds(10),
            TestContext.Current.CancellationToken);
    }

    [RetryFact]
    public async Task StartupCheck_WithNoEmbedJobRegistered_LeavesRowsPending()
    {
        await SeedPendingRowsAsync(3);
        await ConfigureProviderAsync();
        var pump = TestData.NewEmbedDrainPump();
        var entryEmbedder = TestData.CreateEntryEmbedder(new CountingEmbeddingService(), _modelMigrationLease, _time, new VecDimensionReconciler());
        var ran = new MarkerJob();
        using var executor = ExecutorWith([ran], NewDrain(pump, entryEmbedder), pump);

        await executor.StartAsync(TestContext.Current.CancellationToken);
        await ran.Ran.Task.WaitAsync(TimeSpan.FromSeconds(10), TestContext.Current.CancellationToken);
        await executor.StopAsync(TestContext.Current.CancellationToken).WaitAsync(TimeSpan.FromSeconds(10),
            TestContext.Current.CancellationToken);

        (await PendingCountAsync()).ShouldBeGreaterThan(0);
        pump.EnqueuedCount.ShouldBe(0);
    }

    private EmbedDrainTurn NewDrain(IEventPump<EmbedDrainRequest> pump, IEntryEmbedder entryEmbedder) =>
        new(pump, _factory, entryEmbedder, new FakeCodeEmbedder(), new SqliteSettingsStore(_factory),
            new EmbedDrainReporter(NoOpMeasurementRecorder.Instance, TimeProvider.System), TimeProvider.System,
            TestTelemetry.None, NullLogger<EmbedDrainTurn>.Instance);

    private sealed class MarkerJob : IMaintenanceJob
    {
        public TaskCompletionSource Ran { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public string Name => "marker";

        public string DisplayName => "marker";

        public TimeSpan? Interval => null;

        public ValueTask<bool> RunAsync(SqliteConnection connection, CancellationToken cancellationToken)
        {
            Ran.TrySetResult();
            return ValueTask.FromResult(false);
        }
    }

    private async Task SeedPendingRowsAsync(int count)
    {
        await using var connection = await _factory.OpenBankAsync(TestContext.Current.CancellationToken);
        for (var i = 0; i < count; i++)
        {
            await connection.ExecuteAsync(new CommandDefinition(
                """
                INSERT INTO entries (hash, path, value, scope, project_id, created_at, updated_at)
                VALUES (@hash, @path, @value, 'project', 'acme', 0, 0)
                """,
                new { hash = $"h{i}", path = $"p{i}.md", value = $"pending row {i}" },
                cancellationToken: TestContext.Current.CancellationToken));
        }
    }

    private async Task ConfigureProviderAsync()
    {
        await using var connection = await _factory.OpenBankAsync(TestContext.Current.CancellationToken);
        await connection.ExecuteAsync(new CommandDefinition(
            "INSERT OR REPLACE INTO settings (key, value) VALUES (@key, @value)",
            new { key = EmbeddingSettingsKeys.Provider, value = "local" },
            cancellationToken: TestContext.Current.CancellationToken));
    }

    private async Task<long> PendingCountAsync()
    {
        await using var connection = await _factory.OpenBankAsync(TestContext.Current.CancellationToken);
        return await connection.ExecuteScalarAsync<long>(new CommandDefinition(
            "SELECT count(*) FROM entries WHERE embed_state = 'pending'",
            cancellationToken: TestContext.Current.CancellationToken));
    }

    private Executor ExecutorWith(IReadOnlyList<IMaintenanceJob> jobs, EmbedDrainTurn drain,
        IEventPump<EmbedDrainRequest> pump)
    {
        var runner = new MaintenanceJobRunner(_time, new NoOpMeasurementRecorder(),
            NullLogger<MaintenanceJobRunner>.Instance);
        var checks = new EventPump<MaintenanceCheckRequest>(new PumpTopic(1, 1, true));
        var jobRequests = new EventPump<MaintenanceJobRequest>(new PumpTopic(8, 8, true));
        var check = new MaintenanceCheckTurn(_factory, runner, jobs, checks, jobRequests,
            new EventPump<ModelMigrationRequest>(new PumpTopic(1, 1, true)), _time, NoOpMeasurementRecorder.Instance,
            TestTelemetry.None, NullLogger<MaintenanceCheckTurn>.Instance);
        var job = new MaintenanceJobTurn(_factory, runner, jobs, jobRequests, pump, _time,
            NoOpMeasurementRecorder.Instance, TestTelemetry.None, NullLogger<MaintenanceJobTurn>.Instance, new LaneAdmission());
        return new Executor(new ExecutorLanes([drain.CreateTopic()], [check.CreateTopic(), job.CreateTopic()]),
            [check.CreateTrigger()], TestTelemetry.None, NullLogger<Executor>.Instance);
    }
}
