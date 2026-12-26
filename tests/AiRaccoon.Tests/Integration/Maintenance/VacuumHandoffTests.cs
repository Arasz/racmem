using AiRaccoon.Infrastructure.Execution;
using AiRaccoon.Core.EventPump;
using AiRaccoon.Tests.TestHelpers;
using Microsoft.Extensions.Logging.Abstractions;
using AiRaccoon.Core.Metrics;
using AiRaccoon.Infrastructure.Maintenance;
using AiRaccoon.Infrastructure.Sqlite;
using Dapper;
using Microsoft.Data.Sqlite;
using Shouldly;
using SQLitePCL;
using Xunit;
using xRetry.v3;

namespace AiRaccoon.Tests.Integration.Maintenance;

/// <summary>The vacuum jobs keep lane 1 between turns while they compact the bank.</summary>
[Trait(TestCategories.Category, TestCategories.Integration)]
[Trait(TestCategories.Speed, TestCategories.Fast)]
public sealed class VacuumHandoffTests : IDisposable
{
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(5);

    private readonly LaneAdmission _admission = new();
    private readonly string _dataRoot = TestData.CreateTempRoot("vacuum-handoff");
    private readonly SqliteConnectionFactory _factory;

    public VacuumHandoffTests()
    {
        var options = TestData.CreateInfrastructureOptions(_dataRoot);
        _factory = new SqliteConnectionFactory(options, NullKeyProvider.Resolver(options));
    }

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    public void Dispose() => TestData.DeleteTempRoot(_dataRoot);

    [RetryFact]
    public async Task Vacuum_ArrivesDuringALane1Turn_WaitsForTheTurn_ThenBlocksNewTurns()
    {
        var topic = new HeldTopic();
        var overlaps = 0;
        var turnDuringStatement = false;
        Action<string> trace = _ =>
        {
            overlaps += topic.Active;
            // A turn asking for admission now must have to wait.
            turnDuringStatement |= !IsClosed();
        };
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        topic.Publish();
        var lane = new Lane([topic], _admission).RunAsync(stop.Token);
        await topic.Started(1).WaitAsync(Bound, Ct);

        var vacuum = RunThroughTurnAsync(Traced(VacuumJobs.Ungated(), trace), Ct);
        topic.Publish();
        vacuum.IsCompleted.ShouldBeFalse("the vacuum waits for the running turn");

        topic.Release();
        await vacuum.WaitAsync(Bound, Ct);
        await topic.Started(2).WaitAsync(Bound, Ct);
        topic.Release();

        overlaps.ShouldBe(0);
        turnDuringStatement.ShouldBeFalse();
        await StopAsync(stop, lane);
    }

    [RetryFact]
    public async Task ALane1Turn_ArrivesDuringVacuum_StaysQueued_AndRunsAfterRelease()
    {
        var topic = new HeldTopic();
        var inVacuum = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var resume = new ManualResetEventSlim();
        var overlaps = 0;
        Action<string> trace = sql =>
        {
            overlaps += topic.Active;
            if (sql.StartsWith("VACUUM", StringComparison.Ordinal) && inVacuum.TrySetResult())
            {
                resume.Wait(Bound);
            }
        };
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        var vacuum = Task.Run(() => RunThroughTurnAsync(Traced(VacuumJobs.Ungated(), trace), Ct), Ct);
        try
        {
            await inVacuum.Task.WaitAsync(Bound, Ct);

            topic.Publish();
            // A closed lane parks at admission before RunAsync returns, so the check below needs no wait.
            var lane = new Lane([topic], _admission).RunAsync(stop.Token);
            topic.Started(1).IsCompleted.ShouldBeFalse();

            resume.Set();
            await vacuum.WaitAsync(Bound, Ct);
            await topic.Started(1).WaitAsync(Bound, Ct);
            topic.Release();

            overlaps.ShouldBe(0);
            await StopAsync(stop, lane);
        }
        finally
        {
            // The statement callback must return before the connection and the event are disposed.
            resume.Set();
            await Task.WhenAny(vacuum).WaitAsync(Bound, Ct);
        }
    }

    [RetryTheory]
    [InlineData("success")]
    [InlineData("failure")]
    [InlineData("cancellation")]
    public async Task Vacuum_ReleasesAdmission_On(string outcome)
    {
        switch (outcome)
        {
            case "success":
                await RunThroughTurnAsync(VacuumJobs.Ungated(), Ct).WaitAsync(Bound, Ct);
                break;
            case "failure":
                // SQLite refuses VACUUM inside a transaction.
                var failing = Traced(VacuumJobs.Ungated(), before: connection => connection.ExecuteAsync("BEGIN IMMEDIATE;"));
                await RunThroughTurnAsync(failing, Ct).WaitAsync(Bound, Ct);
                failing.Error.ShouldBeOfType<SqliteException>();
                break;
            default:
                using (var cancel = CancellationTokenSource.CreateLinkedTokenSource(Ct))
                {
                    await _admission.EnterTurnAsync(Ct).WaitAsync(Bound, Ct);
                    var vacuum = RunThroughTurnAsync(VacuumJobs.Ungated(), cancel.Token);
                    vacuum.IsCompleted.ShouldBeFalse();
                    await cancel.CancelAsync();
                    await Should.ThrowAsync<OperationCanceledException>(() => vacuum.WaitAsync(Bound, Ct));
                    _admission.ExitTurn();
                }

                break;
        }

        IsClosed().ShouldBeFalse();
    }

    [RetryFact]
    public async Task Vec0Reclaim_UsesTheSameHandoff()
    {
        var closedAt = new List<(string Sql, bool Closed)>();
        await _admission.EnterTurnAsync(Ct).WaitAsync(Bound, Ct);

        var reclaim = RunThroughTurnAsync(
            Traced(new Vec0ReclaimJob(), sql => closedAt.Add((sql, IsClosed()))), Ct);
        reclaim.IsCompleted.ShouldBeFalse("the reclaim waits for the running turn");
        _admission.ExitTurn();
        await reclaim.WaitAsync(Bound, Ct);

        closedAt.ShouldContain(s => s.Sql.StartsWith("VACUUM", StringComparison.Ordinal) && s.Closed);
        closedAt.ShouldContain(s => s.Sql.Contains("wal_checkpoint(TRUNCATE)") && s.Closed);
        IsClosed().ShouldBeFalse();
    }

    [RetryFact]
    public async Task Vacuum_TakesAdmissionBeforeTheVacuumStatement()
    {
        var closedAt = new List<(string Sql, bool Closed)>();

        await RunThroughTurnAsync(Traced(VacuumJobs.Ungated(), sql => closedAt.Add((sql, IsClosed()))), Ct)
            .WaitAsync(Bound, Ct);

        closedAt.ShouldContain(s => s.Sql.StartsWith("VACUUM", StringComparison.Ordinal) && s.Closed);
        closedAt.ShouldContain(s => s.Sql.StartsWith("ANALYZE", StringComparison.Ordinal) && s.Closed);
        closedAt.ShouldContain(s => s.Sql.Contains("wal_checkpoint(TRUNCATE)") && s.Closed);
    }

    /// <summary>Runs the job the way the server does: the maintenance job turn decides whether to close.</summary>
    private async Task RunThroughTurnAsync(IMaintenanceJob job, CancellationToken cancellationToken)
    {
        var pump = TestData.NewRequestPump<MaintenanceJobRequest>();
        pump.TryEnqueue(new MaintenanceJobRequest(job.Name));
        var runner = new MaintenanceJobRunner(TimeProvider.System, NoOpMeasurementRecorder.Instance,
            NullLogger<MaintenanceJobRunner>.Instance);
        var topic = new MaintenanceJobTurn(_factory, runner, [job], pump, TestData.NewEmbedDrainPump(),
            TimeProvider.System, NoOpMeasurementRecorder.Instance, TestTelemetry.None,
            NullLogger<MaintenanceJobTurn>.Instance, _admission).CreateTopic();
        await topic.RunOneAsync(cancellationToken);
    }

    private static TracedJob Traced(IMaintenanceJob inner, Action<string>? onStatement = null,
        Func<SqliteConnection, Task>? before = null) => new(inner, onStatement, before);

    /// <summary>The job, with a hook on the connection its turn opens.</summary>
    private sealed class TracedJob(
        IMaintenanceJob inner,
        Action<string>? onStatement,
        Func<SqliteConnection, Task>? before) : IMaintenanceJob
    {
        public Exception? Error { get; private set; }

        public string Name => inner.Name;

        public string DisplayName => inner.DisplayName;

        public TimeSpan? Interval => inner.Interval;

        public bool NeedsEmbeddingLaneClosed => inner.NeedsEmbeddingLaneClosed;

        public async ValueTask<bool> RunAsync(SqliteConnection connection, CancellationToken cancellationToken)
        {
            if (before is not null)
            {
                await before(connection);
            }

            if (onStatement is not null)
            {
                TraceStatements(connection, onStatement);
            }

            try
            {
                return await inner.RunAsync(connection, cancellationToken);
            }
            catch (Exception ex)
            {
                Error = ex;
                throw;
            }
            finally
            {
                if (onStatement is not null)
                {
                    TraceStatements(connection, static _ => { });
                }
            }
        }
    }

    private static void TraceStatements(SqliteConnection connection, Action<string> onStatement) =>
        raw.sqlite3_trace(connection.Handle!, (strdelegate_trace)((_, sql) => onStatement(sql)), null);

    /// <summary>Asks for admission and gives it back: true when a turn would have to wait.</summary>
    private bool IsClosed()
    {
        using var give = new CancellationTokenSource();
        var enter = _admission.EnterTurnAsync(give.Token);
        if (!enter.IsCompleted)
        {
            give.Cancel();
            return true;
        }

        _admission.ExitTurn();
        return false;
    }

    private static async Task StopAsync(CancellationTokenSource stop, Task lane)
    {
        await stop.CancelAsync();
        // The lane ends by returning or by throwing, depending on where the cancel finds it.
        await Task.WhenAny(lane).WaitAsync(Bound, Ct);
        lane.IsCompleted.ShouldBeTrue();
    }

    /// <summary>A lane topic whose turns run until the test releases them.</summary>
    private sealed class HeldTopic : ILaneTopic
    {
        private readonly TaskCompletionSource[] _started = [Signal(), Signal()];
        private readonly SemaphoreSlim _release = new(0);
        private readonly SemaphoreSlim _requests = new(0);
        private int _turns;
        private volatile int _active;

        public int Active => _active;

        public Type RequestType => typeof(HeldTopic);

        public Task Started(int turn) => _started[turn - 1].Task;

        public void Publish() => _requests.Release();

        public void Release() => _release.Release();

        public async Task WaitForRequestAsync(CancellationToken cancellationToken)
        {
            await _requests.WaitAsync(cancellationToken);
            _requests.Release();
        }

        public async Task<bool> RunOneAsync(CancellationToken cancellationToken)
        {
            if (!await _requests.WaitAsync(0, cancellationToken))
            {
                return false;
            }

            _active = 1;
            _started[_turns++].TrySetResult();
            await _release.WaitAsync(cancellationToken);
            _active = 0;
            return true;
        }

        private static TaskCompletionSource Signal() => new(TaskCreationOptions.RunContinuationsAsynchronously);
    }
}
