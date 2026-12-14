using AiRaccoon.Infrastructure.Execution;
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
        await using var connection = await _factory.OpenBankAsync(Ct);
        var topic = new HeldTopic();
        var overlaps = 0;
        var turnDuringStatement = false;
        TraceStatements(connection, _ =>
        {
            overlaps += topic.Active;
            // A turn asking for admission now must have to wait.
            turnDuringStatement |= !IsClosed();
        });
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        topic.Publish();
        var lane = new Lane([topic], _admission).RunAsync(stop.Token);
        await topic.Started(1).WaitAsync(Bound, Ct);

        var vacuum = new VacuumJob(admission: _admission).RunAsync(connection, Ct).AsTask();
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
        await using var connection = await _factory.OpenBankAsync(Ct);
        var topic = new HeldTopic();
        var inVacuum = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var resume = new ManualResetEventSlim();
        var overlaps = 0;
        TraceStatements(connection, sql =>
        {
            overlaps += topic.Active;
            if (sql.StartsWith("VACUUM", StringComparison.Ordinal) && inVacuum.TrySetResult())
            {
                resume.Wait(Bound);
            }
        });
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        var vacuum = Task.Run(() => new VacuumJob(admission: _admission).RunAsync(connection, Ct).AsTask(), Ct);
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
        await using var connection = await _factory.OpenBankAsync(Ct);
        var job = new VacuumJob(admission: _admission);
        switch (outcome)
        {
            case "success":
                await job.RunAsync(connection, Ct).AsTask().WaitAsync(Bound, Ct);
                break;
            case "failure":
                // SQLite refuses VACUUM inside a transaction.
                await connection.ExecuteAsync("BEGIN IMMEDIATE;");
                await Should.ThrowAsync<SqliteException>(() =>
                    job.RunAsync(connection, Ct).AsTask().WaitAsync(Bound, Ct));
                break;
            default:
                using (var cancel = CancellationTokenSource.CreateLinkedTokenSource(Ct))
                {
                    await _admission.EnterTurnAsync(Ct).WaitAsync(Bound, Ct);
                    var vacuum = job.RunAsync(connection, cancel.Token).AsTask();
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
        await using var connection = await _factory.OpenBankAsync(Ct);
        var closedAt = new List<(string Sql, bool Closed)>();
        TraceStatements(connection, sql => closedAt.Add((sql, IsClosed())));
        await _admission.EnterTurnAsync(Ct).WaitAsync(Bound, Ct);

        var reclaim = new Vec0ReclaimJob(_admission).RunAsync(connection, Ct).AsTask();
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
        await using var connection = await _factory.OpenBankAsync(Ct);
        var closedAt = new List<(string Sql, bool Closed)>();
        TraceStatements(connection, sql => closedAt.Add((sql, IsClosed())));

        await new VacuumJob(admission: _admission).RunAsync(connection, Ct).AsTask().WaitAsync(Bound, Ct);

        closedAt.ShouldContain(s => s.Sql.StartsWith("VACUUM", StringComparison.Ordinal) && s.Closed);
        closedAt.ShouldContain(s => s.Sql.StartsWith("ANALYZE", StringComparison.Ordinal) && s.Closed);
        closedAt.ShouldContain(s => s.Sql.Contains("wal_checkpoint(TRUNCATE)") && s.Closed);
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
