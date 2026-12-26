using AiRaccoon.Core.EventPump;
using AiRaccoon.Core.Memory;
using NSubstitute;
using Microsoft.Extensions.DependencyInjection;
using AiRaccoon.Core.Projects;
using AiRaccoon.Setup;
using AiRaccoon.Infrastructure.Options;
using AiRaccoon.Infrastructure.Ingestion;
using AiRaccoon.Core.Ingestion;
using AiRaccoon.Core.Metrics;
using AiRaccoon.Core.Observability;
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
using Shouldly;
using Xunit;
using xRetry.v3;

namespace AiRaccoon.Tests.Integration.Maintenance;

/// <summary>The maintenance turns: a due-check queues one request per job, and each job runs in its own turn.</summary>
[Trait(TestCategories.Category, TestCategories.Integration)]
[Trait(TestCategories.Speed, TestCategories.Fast)]
public sealed class MaintenanceTurnsTests : IDisposable
{
    private static readonly TimeSpan Deadline = TimeSpan.FromSeconds(10);

    private readonly string _dataRoot = TestData.CreateTempRoot("maintenance-turns");
    private readonly SqliteConnectionFactory _factory;
    private readonly FakeTimeProvider _time = new(new DateTimeOffset(2026, 8, 16, 12, 0, 0, TimeSpan.Zero));
    private readonly RecordingTelemetry _telemetry = new();
    private readonly FakeLogger _logger = new();
    private readonly IEventPump<MaintenanceCheckRequest> _checks = Pump<MaintenanceCheckRequest>(1);
    private readonly IEventPump<MaintenanceJobRequest> _jobRequests = Pump<MaintenanceJobRequest>(64);
    private readonly IEventPump<ModelMigrationRequest> _migrations = Pump<ModelMigrationRequest>(1);
    private readonly IEventPump<EmbedDrainRequest> _embeds = TestData.NewEmbedDrainPump();
    private readonly SignallingRecorder _recorder = new();
    private readonly JobRetryDelays _delays;

    public MaintenanceTurnsTests()
    {
        _delays = new JobRetryDelays(_time);
        var options = TestData.CreateInfrastructureOptions(_dataRoot);
        _factory = new SqliteConnectionFactory(options, NullKeyProvider.Resolver(options));
    }

    public void Dispose() => TestData.DeleteTempRoot(_dataRoot);

    [RetryFact]
    public async Task MaintenanceCheck_QueuesOneJobRequestPerDueJob_AndRunsNone()
    {
        var first = new FakeJob("first");
        var idle = new FakeJob("idle", TimeSpan.FromHours(2));
        var last = new FakeJob("last");
        await StampAsync("idle");

        await CheckAsync(first, idle, last);

        _jobRequests.DrainUpTo(10).Select(r => r.Name).ShouldBe(["first", "last"]);
        _migrations.QueuedCount.ShouldBe(1);
        (first.Runs + idle.Runs + last.Runs).ShouldBe(0);
    }

    [RetryFact]
    public async Task MaintenanceJobTurn_RunsExactlyOneJob()
    {
        var first = new FakeJob("first");
        var second = new FakeJob("second");
        await CheckAsync(first, second);

        await JobTopic(first, second).RunOneAsync(TestContext.Current.CancellationToken);

        first.Runs.ShouldBe(1);
        second.Runs.ShouldBe(0);
        _jobRequests.QueuedCount.ShouldBe(1);
    }

    [RetryFact]
    public async Task AFailingJob_GetsOneAttempt_AndTheJobsAfterItStillRun()
    {
        var failing = new FakeJob("failing") { OnRun = _ => throw new InvalidOperationException("boom") };
        var healthy = new FakeJob("healthy");
        await CheckAsync(failing, healthy);

        await DrainJobsAsync(failing, healthy);

        failing.Attempts.ShouldBe(1);
        healthy.Runs.ShouldBe(1);
        _logger.Collector.GetSnapshot().ShouldNotContain(r => r.Id.Id == 542);
    }

    [RetryFact]
    public async Task AJobThatAlwaysFails_RunsAtTheDoubledTimes()
    {
        var failing = new FakeJob("failing") { OnRun = _ => throw new InvalidOperationException("boom") };
        var ranAt = new List<int>();

        for (var second = 0; second < 7500; second += 15)
        {
            var before = failing.Attempts;
            await CheckAsync(failing);
            await DrainJobsAsync(failing);
            if (failing.Attempts > before)
            {
                ranAt.Add(second);
            }

            _time.Advance(TimeSpan.FromSeconds(15));
        }

        // The delays reach 1 h at 3825 s and stay there.
        ranAt.ShouldBe([0, 15, 45, 105, 225, 465, 945, 1905, 3825, 7425]);
    }

    [RetryFact]
    public async Task AFailingMigration_WaitsAtMost5Minutes()
    {
        var migration = new FakeJob(ModelMigrationJob.JobName)
        {
            HasWork = true, OnRun = _ => throw new InvalidOperationException("boom")
        };
        var ranAt = new List<int>();

        for (var second = 0; second < 1500; second += 15)
        {
            var before = migration.Attempts;
            _migrations.TryEnqueue(new ModelMigrationRequest());
            await MigrationTopic(migration).RunOneAsync(TestContext.Current.CancellationToken);
            if (migration.Attempts > before)
            {
                ranAt.Add(second);
            }

            _time.Advance(TimeSpan.FromSeconds(15));
        }

        ranAt.ShouldBe([0, 15, 45, 105, 225, 465, 765, 1065, 1365]);
    }

    [RetryFact]
    public async Task ANewUserRequest_ClearsTheDelay()
    {
        var failing = new FakeJob("failing") { OnRun = _ => throw new InvalidOperationException("boom") };
        await CheckAsync(failing);
        await DrainJobsAsync(failing);
        var repairs = new SqliteRepairStore(_factory, Substitute.For<IFileTypeMatcher>(),
            Substitute.For<IEmbeddingService>(), new FakeMemoryStore(), _time, _delays);

        await repairs.RequestRepairAsync(RepairKind.Reingest, TestContext.Current.CancellationToken);
        await CheckAsync(failing);
        await DrainJobsAsync(failing);

        failing.Attempts.ShouldBe(2);
    }

    [RetryFact]
    public async Task ARequestDuringAFailingRun_IsNotHeldBackByThatFailure()
    {
        var failing = new FakeJob("failing")
        {
            OnRun = _ =>
            {
                _delays.Clear();
                throw new InvalidOperationException("boom");
            }
        };
        await CheckAsync(failing);
        await DrainJobsAsync(failing);

        await CheckAsync(failing);
        await DrainJobsAsync(failing);

        failing.Attempts.ShouldBe(2);
    }

    [RetryFact]
    public async Task ANewModelMigration_ClearsTheDelay()
    {
        var ct = TestContext.Current.CancellationToken;
        var services = new ServiceCollection();
        services.AddLogging();
        services.RegisterMemoryServices(new InfrastructureOptions { DataRoot = _dataRoot, Scope = InstallScope.User });
        using var provider = services.BuildServiceProvider();
        var delays = provider.GetRequiredService<JobRetryDelays>();
        delays.Failed(ModelMigrationJob.JobName, delays.Generation);

        await provider.GetRequiredService<IModelMigrationStore>()
            .StartModelMigrationAsync("local", null, null, ct);

        delays.IsWaiting(ModelMigrationJob.JobName).ShouldBeFalse();
    }

    [RetryFact]
    public async Task ARunOnceJob_StampedDone_IsNotQueuedAgain()
    {
        var once = new FakeJob("once");
        await CheckAsync(once);
        await DrainJobsAsync(once);

        await CheckAsync(once);

        _jobRequests.QueuedCount.ShouldBe(0);
    }

    [RetryFact]
    public async Task ACancelledRunOnceJob_IsQueuedAgainByTheNextCheck()
    {
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        var once = new FakeJob("once")
        {
            OnRun = token =>
            {
                stop.Cancel();
                token.ThrowIfCancellationRequested();
            }
        };
        await CheckAsync(once);
        await Should.ThrowAsync<OperationCanceledException>(() => JobTopic(once).RunOneAsync(stop.Token));

        await CheckAsync(once);

        _jobRequests.DrainUpTo(10).Select(r => r.Name).ShouldBe(["once"]);
    }

    [RetryFact]
    public async Task TwoChecksBeforeTheJobRuns_QueueItOnce()
    {
        var once = new FakeJob("once");
        await CheckAsync(once);
        await CheckAsync(once);

        await DrainJobsAsync(once);

        once.Runs.ShouldBe(1);
    }

    [RetryFact]
    public async Task NewOnDemandWork_IsQueuedByTheNextCheck()
    {
        var job = new FakeJob("on-demand") { HasWork = true };
        await CheckAsync(job);
        await DrainJobsAsync(job);
        await CheckAsync(job);
        _jobRequests.QueuedCount.ShouldBe(0);

        job.HasWork = true;
        await CheckAsync(job);

        _jobRequests.QueuedCount.ShouldBe(1);
    }

    [RetryFact]
    public async Task ACadenceJob_IsNotQueuedAgainBeforeItsInterval()
    {
        var job = new FakeJob("hourly", TimeSpan.FromHours(1));
        await CheckAsync(job);
        await DrainJobsAsync(job);

        _time.Advance(TimeSpan.FromMinutes(59));
        await CheckAsync(job);
        _jobRequests.QueuedCount.ShouldBe(0);

        _time.Advance(TimeSpan.FromMinutes(1));
        await CheckAsync(job);
        _jobRequests.QueuedCount.ShouldBe(1);
    }

    [RetryFact]
    public async Task ARepairRequestRow_IsRunByTheNextCheck()
    {
        var repair = new RepairJob();
        await CheckAsync(repair);
        await DrainJobsAsync(repair);
        await CheckAsync(repair);
        _jobRequests.QueuedCount.ShouldBe(0);

        await using (var connection = await _factory.OpenBankAsync(TestContext.Current.CancellationToken))
        {
            await connection.ExecuteAsync(MemorySql.RequestRepair,
                new { kind = RepairKinds.Reingest, requestedAt = 1L, mapJson = (string?)null });
        }

        await CheckAsync(repair);
        await DrainJobsAsync(repair);

        repair.Runs.ShouldBe(2);
    }

    [RetryFact]
    public async Task ACheckRequest_IsQueuedAtStart()
    {
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        var trigger = (CadenceTrigger<MaintenanceCheckRequest>)CheckTurn().CreateTrigger();

        var run = trigger.RunAsync(stop.Token);
        (await trigger.Waits.WaitAsync(1, Deadline, TestContext.Current.CancellationToken)).ShouldBeTrue();

        _checks.DrainUpTo(10).ShouldHaveSingleItem();
        _time.Advance(MaintenanceCheckTurn.Interval);
        (await trigger.Waits.WaitAsync(2, Deadline, TestContext.Current.CancellationToken)).ShouldBeTrue();
        _checks.QueuedCount.ShouldBe(1);
        await stop.CancelAsync();
        await Should.ThrowAsync<OperationCanceledException>(() => run.WaitAsync(Deadline));
    }

    [RetryFact]
    public async Task AJobThatCreatesWork_QueuesTheEmbedDrain()
    {
        var quiet = new FakeJob("quiet");
        var creating = new FakeJob("creating") { CreatesWork = true };
        await CheckAsync(quiet, creating);

        await JobTopic(quiet, creating).RunOneAsync(TestContext.Current.CancellationToken);
        _embeds.QueuedCount.ShouldBe(0);
        await JobTopic(quiet, creating).RunOneAsync(TestContext.Current.CancellationToken);

        _embeds.DrainUpTo(10).Select(r => r.Corpus).ShouldBe([EmbedCorpus.Memory, EmbedCorpus.Code]);
    }

    [RetryFact]
    public async Task MaintenanceCheck_LeavesTheMigrationJobToLane1()
    {
        var migration = new FakeJob(ModelMigrationJob.JobName);

        await CheckAsync(migration);

        migration.Checks.ShouldBe(0);
        _jobRequests.QueuedCount.ShouldBe(0);
        _migrations.QueuedCount.ShouldBe(1);
    }

    [RetryFact]
    public async Task ModelMigrationTurn_HasWorkFalse_DoesNotCallRunAsync()
    {
        var migration = new FakeJob(ModelMigrationJob.JobName);
        _migrations.TryEnqueue(new ModelMigrationRequest());

        await MigrationTopic(migration).RunOneAsync(TestContext.Current.CancellationToken);

        migration.Checks.ShouldBe(1);
        migration.Runs.ShouldBe(0);
    }

    [RetryFact]
    public async Task ModelMigrationTurn_HasWorkTrue_RunsTheJob()
    {
        var migration = new FakeJob(ModelMigrationJob.JobName) { HasWork = true };
        _migrations.TryEnqueue(new ModelMigrationRequest());

        await MigrationTopic(migration).RunOneAsync(TestContext.Current.CancellationToken);

        migration.Runs.ShouldBe(1);
    }

    [RetryFact]
    public async Task ModelMigration_RunsOnLane1_NeverBesideAnEmbedTurn()
    {
        var ct = TestContext.Current.CancellationToken;
        var release = Signal();
        var migration = new FakeJob(ModelMigrationJob.JobName) { HasWork = true, Block = release.Task };
        var embedPump = TestData.NewEmbedDrainPump();
        var embedded = Signal();
        var overlapped = false;
        var embed = new LaneTopic<EmbedDrainRequest>("embed", embedPump, (_, _) =>
        {
            overlapped |= !release.Task.IsCompleted;
            embedded.TrySetResult();
            return Task.CompletedTask;
        }, Deadline, _time, null, NullLogger.Instance);
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(ct);
        _migrations.TryEnqueue(new ModelMigrationRequest());
        var lane = new Lane([embed, MigrationTopic(migration)]).RunAsync(stop.Token);
        await migration.Entered.Task.WaitAsync(Deadline, ct);

        embedPump.TryEnqueue(new EmbedDrainRequest(EmbedCorpus.Memory));
        release.SetResult();
        await embedded.Task.WaitAsync(Deadline, ct);

        overlapped.ShouldBeFalse();
        await StopAsync(stop, lane);
    }

    [RetryFact]
    public async Task AJobThatNeedsEmbeddingLaneClosed_WaitsForTheLane1Turn_AndHoldsNewOnesUntilItEnds()
    {
        var ct = TestContext.Current.CancellationToken;
        var finish = Signal();
        var repair = new FakeJob("rewrite") { HasWork = true, NeedsEmbeddingLaneClosed = true, Block = finish.Task };
        await _admission.EnterTurnAsync(ct);
        _jobRequests.TryEnqueue(new MaintenanceJobRequest("rewrite"));

        var turn = JobTopic(repair).RunOneAsync(ct);
        await ClosedAsync(_admission);
        repair.Entered.Task.IsCompleted.ShouldBeFalse();
        _admission.ExitTurn();
        await repair.Entered.Task.WaitAsync(Deadline, ct);
        var next = _admission.EnterTurnAsync(ct);
        next.IsCompleted.ShouldBeFalse();
        finish.SetResult();

        await turn.WaitAsync(Deadline, ct);
        await next.WaitAsync(Deadline, ct);
    }

    [RetryFact]
    public async Task VacuumQueuedBehindAnotherTurn_RunsBeforeTheMigration_AndBothComplete()
    {
        var ct = TestContext.Current.CancellationToken;
        var migration = new FakeJob(ModelMigrationJob.JobName) { HasWork = true };
        var vacuumed = _recorder.Recorded("job.vacuum.duration_ms");
        var migrated = _recorder.Recorded($"job.{ModelMigrationJob.JobName}.duration_ms");
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(ct);
        var lane1 = new Lane([MigrationTopic(migration)], _admission).RunAsync(stop.Token);
        var lane2 = new Lane([JobTopic(VacuumJobs.Ungated())]).RunAsync(stop.Token);

        await _admission.EnterTurnAsync(ct);
        _jobRequests.TryEnqueue(new MaintenanceJobRequest(VacuumJob.JobName));
        await ClosedAsync(_admission);
        _migrations.TryEnqueue(new ModelMigrationRequest());
        _admission.ExitTurn();

        await Task.WhenAll(vacuumed, migrated).WaitAsync(Deadline, ct);
        migration.Runs.ShouldBe(1);
        await StopAsync(stop, lane1, lane2);
    }

    [RetryFact]
    public async Task AMigrationInProgress_DefersVacuum_AndFlushesContinue()
    {
        var ct = TestContext.Current.CancellationToken;
        var barrier = Signal();
        var migration = new FakeJob(ModelMigrationJob.JobName) { HasWork = true, Block = barrier.Task };
        var probe = new FakeJob("probe");
        var flushed = Signal();
        var flushes = Pump<string>(1);
        var flush = new LaneTopic<string>("flush", flushes, (_, _) =>
        {
            flushed.TrySetResult();
            return Task.CompletedTask;
        }, TimeSpan.FromMinutes(1), _time, null, NullLogger.Instance);
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(ct);
        var lane1 = new Lane([MigrationTopic(migration)], _admission).RunAsync(stop.Token);
        _migrations.TryEnqueue(new ModelMigrationRequest());
        await migration.Entered.Task.WaitAsync(Deadline, ct);

        _jobRequests.TryEnqueue(new MaintenanceJobRequest(VacuumJob.JobName));
        flushes.TryEnqueue("flush");
        _checks.TryEnqueue(new MaintenanceCheckRequest());
        var lane2 = new Lane([JobTopic(VacuumJobs.Ungated()), flush, CheckTurn(probe).CreateTopic()])
            .RunAsync(stop.Token);

        await Task.WhenAll(flushed.Task, probe.CheckEntered.Task).WaitAsync(Deadline, ct);
        _admission.IsClosed.ShouldBeFalse();
        await using (var connection = await _factory.OpenBankAsync(ct))
        {
            (await connection.ExecuteScalarAsync<long>(
                "SELECT COUNT(*) FROM maintenance_jobs WHERE name = 'vacuum'")).ShouldBe(0);
        }

        _recorder.Recorded("job.vacuum.duration_ms").IsCompleted.ShouldBeFalse();
        _logger.Collector.GetSnapshot().ShouldNotContain(r => r.Level >= Microsoft.Extensions.Logging.LogLevel.Warning);
        _delays.IsWaiting(VacuumJob.JobName).ShouldBeFalse();
        barrier.SetResult();
        await StopAsync(stop, lane1, lane2);
    }

    [RetryFact]
    public async Task OnlyATurnThatRanAJob_IsWorthASpan()
    {
        var job = new FakeJob("once");
        await CheckAsync(job);
        _telemetry.Worked.ShouldBeEmpty();
        await DrainJobsAsync(job);
        await CheckAsync(job);

        _telemetry.Worked.ShouldBe(["maintenance.poll"]);
    }

    [RetryFact]
    public async Task TheSpan_CoversTheJobThatRan()
    {
        var openedWhenTheJobRan = 0;
        var job = new FakeJob("spanned") { OnRun = _ => openedWhenTheJobRan = _telemetry.Open };
        await CheckAsync(job);

        await DrainJobsAsync(job);

        openedWhenTheJobRan.ShouldBe(1);
    }

    [RetryFact]
    public async Task AFailedJob_IsRecordedAsAPartialFailure()
    {
        var job = new FakeJob("failing") { OnRun = _ => throw new InvalidOperationException("boom") };
        await CheckAsync(job);

        await JobTopic(job).RunOneAsync(TestContext.Current.CancellationToken);

        _telemetry.PartialFailures.ShouldBe([1]);
        _telemetry.Worked.ShouldBe(["maintenance.poll"]);
    }

    [RetryFact]
    public async Task AFailedDueCheck_IsRecordedAsAPartialFailure()
    {
        var job = new FakeJob("broken") { BlockCheck = Task.FromException(new InvalidOperationException("boom")) };

        await CheckAsync(job);

        _telemetry.PartialFailures.ShouldBe([1]);
        _telemetry.Worked.ShouldBe(["maintenance.poll"]);
    }

    [RetryFact]
    public async Task AJobWhoseBankDoesNotOpen_WarnsAndWaits()
    {
        var job = new FakeJob("closed");
        var broken = BrokenFactory(out var opens);
        var topic = new MaintenanceJobTurn(broken, Runner(), [job], _jobRequests, _embeds, _time, _recorder,
            _telemetry, new FakeLogger<MaintenanceJobTurn>(_logger.Collector), _admission).CreateTopic();
        var openedAt = new List<int>();

        for (var second = 0; second < 120; second += 15)
        {
            var before = opens();
            await CheckAsync(job);
            await topic.RunOneAsync(TestContext.Current.CancellationToken);
            if (opens() > before)
            {
                openedAt.Add(second);
            }

            _time.Advance(TimeSpan.FromSeconds(15));
        }

        openedAt.ShouldBe([0, 15, 45, 105]);
        AssertWarnedWithoutError(4);
    }

    [RetryFact]
    public async Task AMigrationWhoseBankDoesNotOpen_WarnsAndWaits()
    {
        var broken = BrokenFactory(out var opens);
        var topic = new ModelMigrationTurn(broken, Runner(), [new FakeJob(ModelMigrationJob.JobName)], _migrations,
            _time, _recorder, _telemetry, new FakeLogger<ModelMigrationTurn>(_logger.Collector), _admission)
            .CreateTopic();
        var openedAt = new List<int>();

        for (var second = 0; second < 120; second += 15)
        {
            var before = opens();
            _migrations.TryEnqueue(new ModelMigrationRequest());
            await topic.RunOneAsync(TestContext.Current.CancellationToken);
            if (opens() > before)
            {
                openedAt.Add(second);
            }

            _time.Advance(TimeSpan.FromSeconds(15));
        }

        openedAt.ShouldBe([0, 15, 45, 105]);
        AssertWarnedWithoutError(4);
    }

    [RetryFact]
    public async Task ACheckWhoseBankDoesNotOpen_WarnsEachTickWithoutAnError()
    {
        var broken = BrokenFactory(out var opens);
        var topic = new MaintenanceCheckTurn(broken, Runner(), [new FakeJob("closed")], _checks, _jobRequests,
            _migrations, _time, _recorder, _telemetry, new FakeLogger<MaintenanceCheckTurn>(_logger.Collector))
            .CreateTopic();

        for (var tick = 0; tick < 4; tick++)
        {
            _checks.TryEnqueue(new MaintenanceCheckRequest());
            // Bounded: a topic that retries puts the request back and runs it again.
            for (var turn = 0; turn < 5 && await topic.RunOneAsync(TestContext.Current.CancellationToken); turn++)
            {
            }

            _time.Advance(TimeSpan.FromSeconds(15));
        }

        opens().ShouldBe(4);
        AssertWarnedWithoutError(4);
    }

    [RetryFact]
    public async Task AJobThatCreatedWork_ButWasNotStamped_QueuesTheEmbedDrain()
    {
        var creating = new FakeJob("creating") { CreatesWork = true };
        await CheckAsync(creating);
        await using (var connection = await _factory.OpenBankAsync(TestContext.Current.CancellationToken))
        {
            await connection.ExecuteAsync(
                "CREATE TRIGGER no_stamp BEFORE INSERT ON maintenance_jobs BEGIN SELECT RAISE(ABORT, 'no stamp'); END");
        }

        await JobTopic(creating).RunOneAsync(TestContext.Current.CancellationToken);

        _logger.Collector.GetSnapshot().ShouldContain(r => r.Id.Id == 547);
        _embeds.DrainUpTo(10).Select(r => r.Corpus).ShouldBe([EmbedCorpus.Memory, EmbedCorpus.Code]);
    }

    private static ISqliteConnectionFactory BrokenFactory(out Func<int> opens)
    {
        var count = 0;
        var factory = Substitute.For<ISqliteConnectionFactory>();
        factory.OpenBankAsync(Arg.Any<CancellationToken>()).Returns<Task<SqliteConnection>>(_ =>
        {
            count++;
            throw new InvalidOperationException("no bank");
        });
        opens = () => count;
        return factory;
    }

    private void AssertWarnedWithoutError(int warnings)
    {
        var records = _logger.Collector.GetSnapshot();
        records.Count(r => r.Level == Microsoft.Extensions.Logging.LogLevel.Warning).ShouldBe(warnings);
        records.ShouldNotContain(r => r.Level >= Microsoft.Extensions.Logging.LogLevel.Error);
    }

    private static TaskCompletionSource Signal() => new(TaskCreationOptions.RunContinuationsAsynchronously);

    private static IEventPump<T> Pump<T>(int capacity) =>
        new EventPump<T>(new PumpTopic(capacity, capacity, true));

    private static async Task ClosedAsync(LaneAdmission admission)
    {
        using var limit = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        limit.CancelAfter(Deadline);
        while (!admission.IsClosed)
        {
            limit.Token.ThrowIfCancellationRequested();
            await Task.Yield();
        }
    }

    private static async Task StopAsync(CancellationTokenSource stop, params Task[] lanes)
    {
        await stop.CancelAsync();
        var exception = await Record.ExceptionAsync(() => Task.WhenAll(lanes).WaitAsync(Deadline));
        (exception is null or OperationCanceledException).ShouldBeTrue(exception?.ToString());
    }

    private MaintenanceJobRunner Runner() =>
        new(_time, _recorder, new FakeLogger<MaintenanceJobRunner>(_logger.Collector), _delays);

    private MaintenanceCheckTurn CheckTurn(params IMaintenanceJob[] jobs) =>
        new(_factory, Runner(), jobs, _checks, _jobRequests, _migrations, _time, _recorder, _telemetry,
            new FakeLogger<MaintenanceCheckTurn>(_logger.Collector));

    private async Task CheckAsync(params IMaintenanceJob[] jobs)
    {
        _checks.TryEnqueue(new MaintenanceCheckRequest());
        (await CheckTurn(jobs).CreateTopic().RunOneAsync(TestContext.Current.CancellationToken)).ShouldBeTrue();
    }

    private readonly LaneAdmission _admission = new();
    private readonly Dictionary<string, ILaneTopic> _jobTopics = [];

    private ILaneTopic JobTopic(params IMaintenanceJob[] jobs)
    {
        var key = string.Join(',', jobs.Select(job => job.Name));
        if (!_jobTopics.TryGetValue(key, out var topic))
        {
            topic = new MaintenanceJobTurn(_factory, Runner(), jobs, _jobRequests, _embeds, _time, _recorder,
                _telemetry, new FakeLogger<MaintenanceJobTurn>(_logger.Collector), _admission).CreateTopic();
            _jobTopics[key] = topic;
        }

        return topic;
    }

    private ILaneTopic MigrationTopic(IMaintenanceJob job) =>
        new ModelMigrationTurn(_factory, Runner(), [job], _migrations, _time, _recorder, _telemetry,
            new FakeLogger<ModelMigrationTurn>(_logger.Collector), _admission).CreateTopic();

    private async Task<int> DrainJobsAsync(params IMaintenanceJob[] jobs)
    {
        var turns = 0;
        while (turns < 20 && await JobTopic(jobs).RunOneAsync(TestContext.Current.CancellationToken))
        {
            turns++;
        }

        return turns;
    }

    private async Task StampAsync(string name)
    {
        await using var connection = await _factory.OpenBankAsync(TestContext.Current.CancellationToken);
        await connection.ExecuteAsync(
            "INSERT INTO maintenance_jobs (name, last_run_at, run_count) VALUES (@name, @now, 1)",
            new { name, now = _time.GetUtcNow().ToUnixTimeSeconds() });
    }

    private sealed class FakeJob(string name, TimeSpan? interval = null) : IMaintenanceJob
    {
        public bool HasWork { get; set; }

        public bool CreatesWork { get; init; }

        public Action<CancellationToken>? OnRun { get; init; }

        public Task? Block { get; init; }

        public Task? BlockCheck { get; init; }

        public TaskCompletionSource Entered { get; } = Signal();

        public TaskCompletionSource CheckEntered { get; } = Signal();

        public int Checks { get; private set; }

        public int Attempts { get; private set; }

        public int Runs { get; private set; }

        public string Name => name;

        public string DisplayName => name;

        public TimeSpan? Interval => interval;

        public bool NeedsEmbeddingLaneClosed { get; init; }

        public async ValueTask<bool> HasWorkAsync(SqliteConnection connection, CancellationToken cancellationToken)
        {
            Checks++;
            CheckEntered.TrySetResult();
            if (BlockCheck is not null)
            {
                await BlockCheck.WaitAsync(cancellationToken);
            }

            return HasWork;
        }

        public async ValueTask<bool> RunAsync(SqliteConnection connection, CancellationToken cancellationToken)
        {
            Attempts++;
            Entered.TrySetResult();
            OnRun?.Invoke(cancellationToken);
            if (Block is not null)
            {
                await Block.WaitAsync(cancellationToken);
            }

            Runs++;
            HasWork = false;
            return CreatesWork;
        }
    }

    /// <summary>Due like the real repair relays: an open repair_requests row, which its run finishes.</summary>
    private sealed class RepairJob : IMaintenanceJob
    {
        public int Runs { get; private set; }

        public string Name => "repair-test";

        public string DisplayName => "repair test";

        public TimeSpan? Interval => null;

        public async ValueTask<bool> HasWorkAsync(SqliteConnection connection, CancellationToken cancellationToken) =>
            await connection.ExecuteScalarAsync<long>(
                "SELECT count(*) FROM repair_requests WHERE finished_at IS NULL") > 0;

        public async ValueTask<bool> RunAsync(SqliteConnection connection, CancellationToken cancellationToken)
        {
            Runs++;
            await connection.ExecuteAsync("UPDATE repair_requests SET finished_at = 1 WHERE finished_at IS NULL");
            return false;
        }
    }

    private sealed class SignallingRecorder : IMeasurementRecorder
    {
        private readonly Lock _gate = new();
        private readonly Dictionary<string, TaskCompletionSource> _signals = [];

        public Task Recorded(string name) => SignalFor(name).Task;

        public void Record(Measurement measurement) => SignalFor(measurement.Name).TrySetResult();

        private TaskCompletionSource SignalFor(string name)
        {
            lock (_gate)
            {
                if (!_signals.TryGetValue(name, out var signal))
                {
                    _signals[name] = signal = Signal();
                }

                return signal;
            }
        }
    }

    private sealed class RecordingTelemetry : IOperationTelemetry
    {
        public List<string> Worked { get; } = [];

        public List<int> PartialFailures { get; } = [];

        public int Open { get; private set; }

        public IOperationScope Begin(string operation)
        {
            Open++;
            return new Scope(this, operation);
        }

        private sealed class Scope(RecordingTelemetry owner, string operation) : IOperationScope
        {
            public void Tag(string key, string value) { }

            public void NoteWork() => owner.Worked.Add(operation);

            public void RecordRows(long rows) { }

            public void Succeeded() { }

            public void Failed(Exception exception) { }

            public void PartiallyFailed(int failureCount) => owner.PartialFailures.Add(failureCount);

            public void Dispose() => owner.Open--;
        }
    }
}
