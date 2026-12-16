using AiRaccoon.Core.EventPump;
using AiRaccoon.Core.Memory;
using AiRaccoon.Core.Metrics;
using AiRaccoon.Infrastructure.Embedding;
using AiRaccoon.Infrastructure.Execution;
using AiRaccoon.Infrastructure.Maintenance;
using AiRaccoon.Infrastructure.Options;
using AiRaccoon.Infrastructure.Sqlite;
using AiRaccoon.Setup;
using AiRaccoon.Tests.TestHelpers;
using Dapper;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging.Abstractions;
using Shouldly;
using Xunit;
using xRetry.v3;

namespace AiRaccoon.Tests.Integration.Embedding;

/// <summary>
///     WP11-B2 (docs/work/records/indexed/2026-08-22-post-delta-3-plan.md, owner ruling G17): the embed topic's
///     single consumer. Fakes for <see cref="IEntryEmbedder" />/<see cref="ICodeEmbedder" /> — no
///     real ONNX — but a real bank connection (opening one is cheap; the fakes never touch its
///     content), matching this suite's neighbours (PendingEmbedJobTests, CodeReindexJobTests).
/// </summary>
[Trait(TestCategories.Category, TestCategories.Integration)]
[Trait(TestCategories.Speed, TestCategories.Fast)]
public sealed class EmbedDrainServiceTests : IDisposable
{
    private static readonly TimeSpan SignalTimeout = TimeSpan.FromSeconds(5);

    private readonly string _dataRoot = TestData.CreateTempRoot("embed-drain-service");
    private readonly SqliteConnectionFactory _factory;

    public EmbedDrainServiceTests()
    {
        var options = TestData.CreateInfrastructureOptions(_dataRoot);
        _factory = new SqliteConnectionFactory(options, NullKeyProvider.Resolver(options));
    }

    public void Dispose() => TestData.DeleteTempRoot(_dataRoot);

    private EmbedDrainTurn NewService(IEventPump<EmbedDrainRequest> pump, IEntryEmbedder? entry = null,
        ICodeEmbedder? code = null, IMeasurementRecorder? measurements = null) =>
        new(pump, _factory, entry ?? new RecordingEntryEmbedder(), code ?? new RecordingCodeEmbedder(),
            new SqliteSettingsStore(_factory),
            new EmbedDrainReporter(measurements ?? NoOpMeasurementRecorder.Instance, TimeProvider.System),
            TimeProvider.System,
            TestTelemetry.None, NullLogger<EmbedDrainTurn>.Instance);

    /// <summary>E1.</summary>
    [RetryFact]
    public async Task OneSignal_RunsExactlyOneDrainOfTheRowBudget()
    {
        var pump = TestData.NewEmbedDrainPump();
        var entry = new RecordingEntryEmbedder();
        var service = NewService(pump, entry: entry);

        using var cts = new CancellationTokenSource();
        var serviceScheduler = TestData.ExecuteAlone(service);
        var run = serviceScheduler.StartAsync(cts.Token);
        pump.TryEnqueue(new EmbedDrainRequest(EmbedCorpus.Memory)).ShouldBeTrue();
        (await service.Drains.WaitAsync(1, SignalTimeout, TestContext.Current.CancellationToken)).ShouldBeTrue();

        entry.Calls.ShouldHaveSingleItem().ShouldBe(BankMaintenanceConfigKeys.DefaultEmbedRowsPerRun);
        run.IsFaulted.ShouldBeFalse();
        await serviceScheduler.StopAsync(TestContext.Current.CancellationToken);
    }

    /// <summary>E2: ten enqueues while a drain is held open coalesce to at most one further pass.</summary>
    [RetryFact]
    public async Task ManySignalsForOneCorpus_CoalesceToAtMostOneFurtherDrain()
    {
        var pump = TestData.NewEmbedDrainPump();
        var entry = new RecordingEntryEmbedder();
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        entry.Gate = async () =>
        {
            entered.TrySetResult();
            await release.Task;
        };
        var service = NewService(pump, entry: entry);

        using var cts = new CancellationTokenSource();
        var serviceScheduler = TestData.ExecuteAlone(service);
        var run = serviceScheduler.StartAsync(cts.Token);
        pump.TryEnqueue(new EmbedDrainRequest(EmbedCorpus.Memory)).ShouldBeTrue();
        await entered.Task.WaitAsync(SignalTimeout, TestContext.Current.CancellationToken);

        for (var i = 0; i < 10; i++)
        {
            pump.TryEnqueue(new EmbedDrainRequest(EmbedCorpus.Memory));
        }

        pump.CoalescedCount.ShouldBe(9, "the first of the ten claims the coalesce key; the rest collapse into it");
        release.SetResult();
        (await service.Drains.WaitAsync(2, SignalTimeout, TestContext.Current.CancellationToken)).ShouldBeTrue();

        entry.Calls.Count.ShouldBeLessThanOrEqualTo(2);
        run.IsFaulted.ShouldBeFalse();
        await serviceScheduler.StopAsync(TestContext.Current.CancellationToken);
    }

    /// <summary>E3: a fake records the max observed concurrent entrants across BOTH corpora — the
    /// single reader means it can never exceed 1, by construction.</summary>
    [RetryFact]
    public async Task MemoryAndCodeSignals_NeverOverlapInTheEmbedder()
    {
        var pump = TestData.NewEmbedDrainPump();
        var probe = new ConcurrencyProbe();
        var entry = new RecordingEntryEmbedder(probe);
        var code = new RecordingCodeEmbedder(probe);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        entry.Gate = async () =>
        {
            entered.TrySetResult();
            await release.Task;
        };
        var service = NewService(pump, entry, code);

        using var cts = new CancellationTokenSource();
        var serviceScheduler = TestData.ExecuteAlone(service);
        var run = serviceScheduler.StartAsync(cts.Token);
        pump.TryEnqueue(new EmbedDrainRequest(EmbedCorpus.Memory)).ShouldBeTrue();
        await entered.Task.WaitAsync(SignalTimeout, TestContext.Current.CancellationToken);
        pump.TryEnqueue(new EmbedDrainRequest(EmbedCorpus.Code)).ShouldBeTrue();

        release.SetResult();
        (await service.Drains.WaitAsync(2, SignalTimeout, TestContext.Current.CancellationToken)).ShouldBeTrue();

        probe.MaxConcurrent.ShouldBe(1);
        entry.Calls.ShouldHaveSingleItem();
        code.Calls.ShouldHaveSingleItem();
        run.IsFaulted.ShouldBeFalse();
        await serviceScheduler.StopAsync(TestContext.Current.CancellationToken);
    }

    /// <summary>E4.</summary>
    [RetryFact]
    public async Task DrainThrows_LoopSurvives_AndTheNextSignalStillDrains()
    {
        var pump = TestData.NewEmbedDrainPump();
        var entry = new RecordingEntryEmbedder { ThrowOnce = new InvalidOperationException("drain boom") };
        var service = NewService(pump, entry: entry);

        using var cts = new CancellationTokenSource();
        var serviceScheduler = TestData.ExecuteAlone(service);
        var run = serviceScheduler.StartAsync(cts.Token);
        pump.TryEnqueue(new EmbedDrainRequest(EmbedCorpus.Memory)).ShouldBeTrue();
        (await service.Drains.WaitAsync(1, SignalTimeout, TestContext.Current.CancellationToken)).ShouldBeTrue();

        pump.TryEnqueue(new EmbedDrainRequest(EmbedCorpus.Memory)).ShouldBeTrue();
        (await service.Drains.WaitAsync(2, SignalTimeout, TestContext.Current.CancellationToken)).ShouldBeTrue();

        entry.Calls.Count.ShouldBe(2);
        run.IsFaulted.ShouldBeFalse("a per-pass exception must never fault the hosted service");
        await serviceScheduler.StopAsync(TestContext.Current.CancellationToken);
    }

    /// <summary>E5 (WP1, docs/work/records/indexed/2026-08-23-post-delta-4-plan.md): a partial-budget drain does
    /// not re-signal — only a full row budget does (see <c>EmbedDrainContinuousTests</c> for that
    /// half), so the pump stays empty until an external producer signals again.</summary>
    [RetryFact]
    public async Task PartialRows_NoSelfReEnqueue_TheNextSignalDoesTheRest()
    {
        var pump = TestData.NewEmbedDrainPump();
        var entry = new RecordingEntryEmbedder { RowsToReturn = BankMaintenanceConfigKeys.DefaultEmbedRowsPerRun - 1 };
        var service = NewService(pump, entry: entry);

        using var cts = new CancellationTokenSource();
        var serviceScheduler = TestData.ExecuteAlone(service);
        var run = serviceScheduler.StartAsync(cts.Token);
        pump.TryEnqueue(new EmbedDrainRequest(EmbedCorpus.Memory)).ShouldBeTrue();
        (await service.Drains.WaitAsync(1, SignalTimeout, TestContext.Current.CancellationToken)).ShouldBeTrue();

        pump.DrainUpTo(1).ShouldBeEmpty("a partial-budget drain must not queue its own next pass");
        pump.EnqueuedCount.ShouldBe(1);
        run.IsFaulted.ShouldBeFalse();
        await serviceScheduler.StopAsync(TestContext.Current.CancellationToken);
    }

    /// <summary>
    ///     E11, adapted to this topic's actual shape: item space is 2 (Memory|Code) and the topic's
    ///     capacity is 8 — a capacity-based drop (EventPump's <c>DroppedCount</c>) is structurally
    ///     unreachable here (8 &gt; 2, so the reservation counter can never be exceeded). The
    ///     equivalent "signal did not make it into the pump" case for a coalescing 2-value topic is
    ///     a coalesced signal, and the recovery argument is identical: the row stays
    ///     <c>embed_state='pending'</c> (the durable outbox, ADR-0076), so <c>HasWorkAsync</c> is
    ///     still true and the next poll's enqueue (once the coalesced-away duplicate's target is
    ///     taken) drains it.
    /// </summary>
    [RetryFact]
    public async Task CoalescedSignal_IsRecoveredByTheNextPoll()
    {
        var pump = TestData.NewEmbedDrainPump();
        pump.TryEnqueue(new EmbedDrainRequest(EmbedCorpus.Memory)).ShouldBeTrue();

        // A second signal for the same corpus while the first is still queued (not yet taken)
        // coalesces away — nothing observes it landed.
        pump.TryEnqueue(new EmbedDrainRequest(EmbedCorpus.Memory)).ShouldBeFalse();
        pump.CoalescedCount.ShouldBe(1);

        // The durable record (embed_state='pending') is what HasWorkAsync reads, not the pump —
        // a fresh PendingEmbedJob poll enqueues again once the queued item is taken and drained.
        await using var connection = await _factory.OpenBankAsync(TestContext.Current.CancellationToken);
        await SeedPendingProviderAndRowAsync(connection);
        var job = new PendingEmbedJob(TestData.CreateEntryEmbedder(new CountingEmbeddingService(),
            NSubstitute.Substitute.For<IModelMigrationLease>(), TimeProvider.System, new VecDimensionReconciler()), pump);
        (await job.HasWorkAsync(connection, TestContext.Current.CancellationToken)).ShouldBeTrue(
            "the coalesced signal cost nothing durable — the row is still pending");
    }

    [RetryFact]
    public async Task DrainLag_300WaitingAtStart_128Processed_Is172()
    {
        await SeedPendingEntriesAsync(300);
        var pump = TestData.NewEmbedDrainPump();
        var recorder = new RecordingMeasurementRecorder();
        var turn = NewService(pump, entry: new RecordingEntryEmbedder { RowsToReturn = 128 }, measurements: recorder);

        await RunTurnAsync(turn, pump);

        Lag(recorder).ShouldBe([172]);
    }

    [RetryFact]
    public async Task DrainLag_AContinuationTurn_SubtractsFromTheFirstCount()
    {
        await SeedPendingEntriesAsync(300);
        var pump = TestData.NewEmbedDrainPump();
        var recorder = new RecordingMeasurementRecorder();
        var turn = NewService(pump, entry: new RecordingEntryEmbedder { RowsToReturn = 128 }, measurements: recorder);

        await RunTurnAsync(turn, pump);
        await turn.RunAsync(pump.DrainUpTo(1).ShouldHaveSingleItem(), TestContext.Current.CancellationToken);

        Lag(recorder).ShouldBe([172, 44]);
    }

    [RetryFact]
    public async Task DrainLag_TopicEmptyAndNoRowWaits_Is0_AndTheNextBusySpellCountsAgain()
    {
        await SeedPendingEntriesAsync(130);
        var pump = TestData.NewEmbedDrainPump();
        var recorder = new RecordingMeasurementRecorder();
        var entry = new RecordingEntryEmbedder { RowsToReturn = 128 };
        var turn = NewService(pump, entry: entry, measurements: recorder);

        await RunTurnAsync(turn, pump);
        entry.RowsToReturn = 1;
        await turn.RunAsync(pump.DrainUpTo(1).ShouldHaveSingleItem(), TestContext.Current.CancellationToken);
        entry.RowsToReturn = 128;
        await RunTurnAsync(turn, pump);

        Lag(recorder).ShouldBe([2, 0, 2]);
    }

    [RetryFact]
    public async Task DrainLag_MoreProcessedThanCounted_IsNotBelow0()
    {
        await SeedPendingEntriesAsync(100);
        var pump = TestData.NewEmbedDrainPump();
        var recorder = new RecordingMeasurementRecorder();
        var turn = NewService(pump, entry: new RecordingEntryEmbedder { RowsToReturn = 128 }, measurements: recorder);

        await RunTurnAsync(turn, pump);

        Lag(recorder).ShouldBe([0]);
    }

    [RetryFact]
    public async Task DrainLag_CountsBothCorpora_WithoutTheAbandonedRows()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var connection = await _factory.OpenBankAsync(ct);
        await connection.ExecuteAsync(new CommandDefinition(
            """
            INSERT INTO entries (hash, path, value, scope, project_id, created_at, updated_at, embed_state, embed_attempts)
            VALUES ('m1', 'a.md', 'a', 'project', 'acme', 0, 0, 'pending', 0),
                   ('m2', 'b.md', 'b', 'project', 'acme', 0, 0, 'pending', 2),
                   ('m3', 'c.md', 'c', 'project', 'acme', 0, 0, 'pending', 3)
            """, cancellationToken: ct));
        await connection.ExecuteAsync(new CommandDefinition(
            """
            INSERT INTO code_entries (hash, path, value, source_file, line_start, line_end, project_id, created_at, updated_at, embed_state, embed_attempts)
            VALUES ('c1', 'src/A.cs', 'a', 'src/A.cs', 1, 2, 'acme', 1, 1, 'pending', 0),
                   ('c2', 'src/B.cs', 'b', 'src/B.cs', 1, 2, 'acme', 1, 1, 'pending', 3),
                   ('c3', 'src/C.cs', 'c', 'src/C.cs', 1, 2, 'acme', 1, 1, 'embedded', 0)
            """, cancellationToken: ct));
        var pump = TestData.NewEmbedDrainPump();
        var recorder = new RecordingMeasurementRecorder();
        var turn = NewService(pump, entry: new RecordingEntryEmbedder { RowsToReturn = 1 }, measurements: recorder);
        pump.TryEnqueue(new EmbedDrainRequest(EmbedCorpus.Memory)).ShouldBeTrue();
        pump.TryEnqueue(new EmbedDrainRequest(EmbedCorpus.Code)).ShouldBeTrue();

        await turn.RunAsync(pump.DrainUpTo(1).ShouldHaveSingleItem(), ct);

        Lag(recorder).ShouldBe([2]);
    }

    [RetryFact]
    public async Task EmbedDrain_AProducerEnqueue_RunsOneTurnOnLane1()
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.RegisterMemoryServices(new InfrastructureOptions { DataRoot = _dataRoot, Scope = InstallScope.User });
        await using var provider = services.BuildServiceProvider();
        var pump = provider.GetRequiredService<IEventPump<EmbedDrainRequest>>();
        var turn = provider.GetRequiredService<EmbedDrainTurn>();
        var executor = provider.GetServices<IHostedService>().OfType<Executor>().ShouldHaveSingleItem();

        pump.TryEnqueue(new EmbedDrainRequest(EmbedCorpus.Memory)).ShouldBeTrue();
        await executor.StartAsync(TestContext.Current.CancellationToken);
        (await turn.Drains.WaitAsync(1, SignalTimeout, TestContext.Current.CancellationToken)).ShouldBeTrue(
            "a request sent before start runs at once");
        pump.TryEnqueue(new EmbedDrainRequest(EmbedCorpus.Code)).ShouldBeTrue();
        (await turn.Drains.WaitAsync(2, SignalTimeout, TestContext.Current.CancellationToken)).ShouldBeTrue(
            "a request sent to an idle lane runs at once");

        await executor.StopAsync(TestContext.Current.CancellationToken);
    }

    private static IEnumerable<double> Lag(RecordingMeasurementRecorder recorder) =>
        recorder.Recorded.Where(m => m.Name == "scheduler.embed.drain.lag").Select(m => m.Value);

    private static async Task RunTurnAsync(EmbedDrainTurn turn, IEventPump<EmbedDrainRequest> pump)
    {
        pump.TryEnqueue(new EmbedDrainRequest(EmbedCorpus.Memory));
        await turn.RunAsync(pump.DrainUpTo(1).ShouldHaveSingleItem(), TestContext.Current.CancellationToken);
    }

    private async Task SeedPendingEntriesAsync(int count)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var connection = await _factory.OpenBankAsync(ct);
        await connection.ExecuteAsync(new CommandDefinition(
            """
            WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < @count)
            INSERT INTO entries (hash, path, value, scope, project_id, created_at, updated_at, embed_state, embed_attempts)
            SELECT 'h' || i, i || '.md', 'v', 'project', 'acme', 0, 0, 'pending', 0 FROM n
            """, new { count }, cancellationToken: ct));
    }

    private static async Task SeedPendingProviderAndRowAsync(SqliteConnection connection)
    {
        await connection.ExecuteAsync(new CommandDefinition(
            "INSERT OR REPLACE INTO settings (key, value) VALUES (@key, @value)",
            new { key = EmbeddingSettingsKeys.Provider, value = "local" },
            cancellationToken: TestContext.Current.CancellationToken));
        await connection.ExecuteAsync(new CommandDefinition(
            """
            INSERT INTO entries (hash, path, value, scope, project_id, created_at, updated_at)
            VALUES (@hash, @path, @value, 'project', 'acme', 0, 0)
            """,
            new { hash = Guid.NewGuid().ToString("N"), path = "p.md", value = "pending" },
            cancellationToken: TestContext.Current.CancellationToken));
    }

    /// <summary>Coalescing test: same corpus queued twice collapses to one item; different corpora queue separately.</summary>
    [RetryFact]
    public void TryEnqueue_SameCorpusTwice_CoalescesToOneItem_DifferentCorpora_QueueBoth()
    {
        var pump = TestData.NewEmbedDrainPump();

        pump.TryEnqueue(new EmbedDrainRequest(EmbedCorpus.Memory)).ShouldBeTrue();
        pump.TryEnqueue(new EmbedDrainRequest(EmbedCorpus.Memory)).ShouldBeFalse();
        pump.TryEnqueue(new EmbedDrainRequest(EmbedCorpus.Code)).ShouldBeTrue();

        pump.EnqueuedCount.ShouldBe(2);
        pump.CoalescedCount.ShouldBe(1);
        var drained = pump.DrainUpTo(10);
        drained.Count.ShouldBe(2);
        drained.ShouldContain(r => r.Corpus == EmbedCorpus.Memory);
        drained.ShouldContain(r => r.Corpus == EmbedCorpus.Code);
    }

    /// <summary>
    ///     The parallel-producer invariant the #490 reviewer asked for: every attempted enqueue is
    ///     accounted for exactly once, across concurrent producers.
    /// </summary>
    [RetryFact]
    public async Task ParallelProducers_EveryAttemptIsAccountedForExactlyOnce()
    {
        var pump = TestData.NewEmbedDrainPump();
        const int producers = 64;

        await Task.WhenAll(Enumerable.Range(0, producers).Select(i => Task.Run(() =>
            pump.TryEnqueue(new EmbedDrainRequest(i % 2 == 0 ? EmbedCorpus.Memory : EmbedCorpus.Code)))));

        (pump.EnqueuedCount + pump.DroppedCount + pump.CoalescedCount).ShouldBe(producers);
    }

    private sealed class ConcurrencyProbe
    {
        private readonly Lock _gate = new();
        private int _current;

        public int MaxConcurrent { get; private set; }

        public IDisposable Enter()
        {
            lock (_gate)
            {
                _current++;
                MaxConcurrent = Math.Max(MaxConcurrent, _current);
            }

            return new Exit(this);
        }

        private void Leave()
        {
            lock (_gate)
            {
                _current--;
            }
        }

        private sealed class Exit(ConcurrencyProbe probe) : IDisposable
        {
            public void Dispose() => probe.Leave();
        }
    }

    private sealed class RecordingEntryEmbedder(ConcurrencyProbe? probe = null) : IEntryEmbedder
    {
        public List<int> Calls { get; } = [];

        public int RowsToReturn { get; set; } = 1;

        public Func<Task>? Gate { get; set; }

        public Exception? ThrowOnce { get; set; }

        private bool _thrown;

        public async Task<EmbedBatch> EmbedPendingBatchAsync(SqliteConnection connection, int limit,
            CancellationToken cancellationToken)
        {
            using var scope = probe?.Enter();
            lock (Calls)
            {
                Calls.Add(limit);
            }

            if (ThrowOnce is { } ex && !_thrown)
            {
                _thrown = true;
                throw ex;
            }

            if (Gate is not null)
            {
                await Gate();
            }

            return new EmbedBatch(RowsToReturn, RowsToReturn);
        }

        public Task<EmbeddingConfig> StartMigrationAsync(SqliteConnection connection, string provider, string? model,
            string? baseUrl, DateTimeOffset now, CancellationToken cancellationToken) =>
            throw new NotSupportedException();

        public Task<bool> DrainMigrationAsync(SqliteConnection connection, CancellationToken cancellationToken) =>
            throw new NotSupportedException();

        public Task<bool> ReconcileFingerprintAsync(SqliteConnection connection, CancellationToken cancellationToken) => Task.FromResult(false);

        public Task ReconcileVecDimensionsAsync(SqliteConnection connection, CancellationToken cancellationToken) =>
            throw new NotSupportedException();

        public Task EmbedIfConfiguredAsync(SqliteConnection connection, long id, string value,
            CancellationToken cancellationToken) => throw new NotSupportedException();

        public Task<int> EmbedPendingAsync(SqliteConnection connection, string projectId, int? limit,
            CancellationToken cancellationToken) => throw new NotSupportedException();

        public Task<QueryVector> EmbedQueryAsync(SqliteConnection connection, string query,
            CancellationToken cancellationToken) => throw new NotSupportedException();

        public Task<EmbeddingSettings> ReadSettingsAsync(SqliteConnection connection,
            CancellationToken cancellationToken) => throw new NotSupportedException();
    }

    private sealed class RecordingCodeEmbedder(ConcurrencyProbe? probe = null) : ICodeEmbedder
    {
        public List<int> Calls { get; } = [];

        public int RowsToReturn { get; set; } = 1;

        public Func<Task>? Gate { get; set; }

        public async Task<EmbedBatch> EmbedPendingBatchAsync(SqliteConnection connection, int limit,
            CancellationToken cancellationToken)
        {
            using var scope = probe?.Enter();
            lock (Calls)
            {
                Calls.Add(limit);
            }

            if (Gate is not null)
            {
                await Gate();
            }

            return new EmbedBatch(RowsToReturn, RowsToReturn);
        }

        public Task<QueryVector> EmbedQueryAsync(SqliteConnection connection, string query,
            CancellationToken cancellationToken) => throw new NotSupportedException();

        public Task<bool> HasPendingWorkAsync(SqliteConnection connection, CancellationToken cancellationToken) =>
            throw new NotSupportedException();

        public Task<bool> ReconcileVecCodeDimensionsAsync(SqliteConnection connection, CancellationToken cancellationToken) =>
            Task.FromResult(false);

        public Task<bool> ReconcileFingerprintAsync(SqliteConnection connection, CancellationToken cancellationToken) =>
            throw new NotSupportedException();
    }
}
