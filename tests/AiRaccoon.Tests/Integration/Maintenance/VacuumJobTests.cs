using AiRaccoon.Core.Memory;
using AiRaccoon.Infrastructure.Embedding;
using AiRaccoon.Infrastructure.Options;
using AiRaccoon.Infrastructure.Watch;
using AiRaccoon.Setup;
using Microsoft.Extensions.DependencyInjection;
using SQLitePCL;
using AiRaccoon.Infrastructure.Maintenance;
using AiRaccoon.Infrastructure.Sqlite;
using Dapper;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Time.Testing;
using Shouldly;
using Xunit;
using xRetry.v3;
using Microsoft.Extensions.DependencyInjection.Extensions;
using AiRaccoon.Tests.TestHelpers;

namespace AiRaccoon.Tests.Integration.Maintenance;

/// <summary>
///     The vacuum contracts, re-homed from <c>BankMaintenanceHostedServiceRunOnceTests</c> when
///     vacuum became a job (ADR-0070). Three survived the move because they were the contract:
///     VACUUM+ANALYZE runs, a contended bank defers and retries, and an explicitly configured
///     interval is honoured.
///     <para>
///         One did not. <c>RunOnce_VacuumNotDue_OnFirstTick_SeedsTheClock</c> asserted that the first
///         pass deliberately does nothing — which is the defect ADR-0070 removes, not a contract. A
///         bank only ever opened by short-lived processes never got past that seeding pass, so 42 MB
///         of free pages on a real 183 MB bank were unreachable forever. It is deleted, not ported.
///     </para>
/// </summary>
[Trait(TestCategories.Category, TestCategories.Integration)]
[Trait(TestCategories.Speed, TestCategories.Fast)]
public sealed class VacuumJobTests : IDisposable
{
    private static readonly DateTimeOffset Start = new(2026, 8, 15, 12, 0, 0, TimeSpan.Zero);

    private readonly string _dataRoot = TestData.CreateTempRoot("vacuum-job");
    private readonly SqliteConnectionFactory _factory;
    private readonly FakeTimeProvider _time = new(Start);

    public VacuumJobTests()
    {
        var options = TestData.CreateInfrastructureOptions(_dataRoot);
        _factory = new SqliteConnectionFactory(options, NullKeyProvider.Resolver(options));
    }

    public void Dispose() => TestData.DeleteTempRoot(_dataRoot);

    // 64 MB of 4 KiB pages.
    private const long FloorPages = 16384;
    private const long PageSize = 4096;

    private static readonly PageCounts Compact = new(0, 100_000, PageSize);
    private static readonly PageCounts Sparse = new(20_000, 100_000, PageSize);

    private PageCounts _pages = Sparse;
    private int _pageReads;
    private readonly FakeBacklog _backlog = new();

    [RetryFact]
    public async Task ACompactBank_IsNeverVacuumed()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var connection = await _factory.OpenBankAsync(ct);
        var statements = new List<string>();
        strdelegate_trace hook = (_, sql) => statements.Add(sql);
        raw.sqlite3_trace(connection.Handle, hook, null);
        var job = new VacuumJob(_time, _backlog);

        for (var hour = 0; hour <= 25; hour++)
        {
            var due = await Runner().FindDueAsync(connection, [job], ct);
            due.Jobs.ShouldBeEmpty($"hour {hour}: a due VACUUM is what closes lane 1");
            due.CheckFailures.ShouldBeEmpty();
            _time.Advance(TimeSpan.FromHours(1));
        }

        statements.ShouldContain(sql => sql.Contains("freelist_count"), "the trace must see the gate's reads");
        statements.ShouldNotContain(sql => sql.TrimStart().StartsWith("VACUUM", StringComparison.OrdinalIgnoreCase));
        statements.ShouldNotContain(sql => sql.Contains("INSERT INTO maintenance_jobs"));
        GC.KeepAlive(hook);
    }

    [RetryTheory]
    [InlineData(20_000, 100_000, true)]
    [InlineData(FloorPages, FloorPages * 10, true)]
    [InlineData(FloorPages - 1, 100_000, false)]
    [InlineData(FloorPages, (FloorPages * 10) + 1, false)]
    [InlineData(2_000, 10_000, false)]
    [InlineData(FloorPages, FloorPages * 50, false)]
    public async Task Vacuum_NeedsATenthOfThePages_AndSixtyFourMegabytes(long free, long total, bool due)
    {
        await using var connection = await _factory.OpenBankAsync(TestContext.Current.CancellationToken);
        _pages = new PageCounts(free, total, PageSize);

        (await IsDueAsync(connection, Job())).ShouldBe(due);
    }

    [RetryFact]
    public async Task PagesThatBecomeFree_AreSeenAtTheNextHourlyCheck()
    {
        await using var connection = await _factory.OpenBankAsync(TestContext.Current.CancellationToken);
        var job = Job();
        _pages = Compact;
        (await IsDueAsync(connection, job)).ShouldBeFalse();
        _pages = Sparse;

        _time.Advance(TimeSpan.FromHours(1) - TimeSpan.FromSeconds(15));
        (await IsDueAsync(connection, job)).ShouldBeFalse("the hour since the last check is not over");

        _time.Advance(TimeSpan.FromSeconds(15));
        (await IsDueAsync(connection, job)).ShouldBeTrue();
    }

    [RetryFact]
    public async Task ADayOfChecksOnACompactBank_ReadsThePagesOnceAnHour()
    {
        await using var connection = await _factory.OpenBankAsync(TestContext.Current.CancellationToken);
        _pages = Compact;
        var job = Job();
        var due = 0;

        for (var tick = 0; tick <= 24 * 240; tick++)
        {
            due += await IsDueAsync(connection, job) ? 1 : 0;
            _time.Advance(TimeSpan.FromSeconds(15));
        }

        _pageReads.ShouldBe(25);
        due.ShouldBe(0);
    }

    // A migration can defer an accepted job; the next check has to queue it again.
    [RetryFact]
    public async Task AnAcceptedVacuumThatDidNotRun_IsStillDueAtTheNextCheck()
    {
        await using var connection = await _factory.OpenBankAsync(TestContext.Current.CancellationToken);
        var job = Job();
        (await IsDueAsync(connection, job)).ShouldBeTrue();

        _time.Advance(TimeSpan.FromSeconds(15));

        (await IsDueAsync(connection, job)).ShouldBeTrue();
    }

    [RetryFact]
    public async Task ABacklog_DefersTheVacuum_ForAtMostADay()
    {
        await using var connection = await _factory.OpenBankAsync(TestContext.Current.CancellationToken);
        _backlog.Waiting = true;
        var job = Job();

        for (var tick = 0; tick < 24 * 240; tick++)
        {
            (await IsDueAsync(connection, job)).ShouldBeFalse($"tick {tick}");
            _time.Advance(TimeSpan.FromSeconds(15));
        }

        _pageReads.ShouldBe(24, "a check that a backlog declines is not repeated for an hour");
        (await IsDueAsync(connection, job)).ShouldBeTrue();
    }

    [RetryFact]
    public async Task ABacklogThatEnds_LetsTheVacuumRunAtTheNextCheck()
    {
        await using var connection = await _factory.OpenBankAsync(TestContext.Current.CancellationToken);
        _backlog.Waiting = true;
        var job = Job();
        (await IsDueAsync(connection, job)).ShouldBeFalse();
        _backlog.Waiting = false;

        _time.Advance(TimeSpan.FromHours(1));

        (await IsDueAsync(connection, job)).ShouldBeTrue();
    }

    [RetryFact]
    public async Task ALaterBacklog_MayDeferForAnotherDay()
    {
        await using var connection = await _factory.OpenBankAsync(TestContext.Current.CancellationToken);
        _backlog.Waiting = true;
        var job = Job();
        (await IsDueAsync(connection, job)).ShouldBeFalse();
        _backlog.Waiting = false;
        _time.Advance(TimeSpan.FromHours(1));
        (await IsDueAsync(connection, job)).ShouldBeTrue();
        _backlog.Waiting = true;

        _time.Advance(TimeSpan.FromHours(24));

        (await IsDueAsync(connection, job)).ShouldBeFalse("this backlog has only now started to defer the VACUUM");
    }

    [RetryFact]
    public async Task AfterADayOfBacklog_ACompactBankIsStillNotVacuumed()
    {
        await using var connection = await _factory.OpenBankAsync(TestContext.Current.CancellationToken);
        _backlog.Waiting = true;
        var job = Job();
        (await IsDueAsync(connection, job)).ShouldBeFalse();
        _pages = Compact;

        _time.Advance(TimeSpan.FromHours(25));

        (await IsDueAsync(connection, job)).ShouldBeFalse();
    }

    [RetryFact]
    public async Task TooFewFreePages_RestartTheDayABacklogMayDefer()
    {
        await using var connection = await _factory.OpenBankAsync(TestContext.Current.CancellationToken);
        _backlog.Waiting = true;
        var job = Job();
        (await IsDueAsync(connection, job)).ShouldBeFalse();
        _pages = Compact;
        _time.Advance(TimeSpan.FromHours(23));
        (await IsDueAsync(connection, job)).ShouldBeFalse();
        _pages = Sparse;

        _time.Advance(TimeSpan.FromHours(1));

        (await IsDueAsync(connection, job)).ShouldBeFalse("the backlog has only now started to defer this VACUUM");
    }

    [RetryFact]
    public async Task AVacuumThatRan_RestartsTheDayABacklogMayDefer()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var connection = await _factory.OpenBankAsync(ct);
        _backlog.Waiting = true;
        var job = Job();
        (await IsDueAsync(connection, job)).ShouldBeFalse();
        _time.Advance(TimeSpan.FromHours(24));
        (await Runner().RunDueAsync(connection, [job], ct)).Single().Ran.ShouldBeTrue();

        _time.Advance(TimeSpan.FromHours(1));

        (await IsDueAsync(connection, job)).ShouldBeFalse();
    }

    [RetryFact]
    public async Task AConfiguredIntervalInDays_ChangesOnlyTheTimeBetweenRuns()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var connection = await _factory.OpenBankAsync(ct);
        await connection.ExecuteAsync("INSERT OR REPLACE INTO settings (key, value) VALUES (@key, '1')",
            new { key = BankMaintenanceConfigKeys.VacuumIntervalDaysGlobal });
        var job = Job();
        await Runner().RunDueAsync(connection, [job], ct);

        _time.Advance(TimeSpan.FromHours(5));
        await Runner().RunDueAsync(connection, [job], ct);
        (await RunCountAsync(connection, VacuumJob.JobName)).ShouldBe(1, "five hours is inside the configured one day");

        _time.Advance(TimeSpan.FromDays(1));
        _pages = Compact;
        await Runner().RunDueAsync(connection, [job], ct);
        (await RunCountAsync(connection, VacuumJob.JobName)).ShouldBe(1, "the free-page condition still applies");

        _time.Advance(TimeSpan.FromHours(1));
        _pages = Sparse;
        await Runner().RunDueAsync(connection, [job], ct);
        (await RunCountAsync(connection, VacuumJob.JobName)).ShouldBe(2);
    }

    [RetryTheory]
    [InlineData(null)]
    [InlineData("weekly")]
    public async Task WithoutAUsableInterval_TheCadenceIsOneHour(string? configured)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var connection = await _factory.OpenBankAsync(ct);
        if (configured is not null)
        {
            await connection.ExecuteAsync("INSERT OR REPLACE INTO settings (key, value) VALUES (@key, @configured)",
                new { key = BankMaintenanceConfigKeys.VacuumIntervalDaysGlobal, configured });
        }

        var job = Job();
        var first = await Runner().RunDueAsync(connection, [job], ct);
        first.Single().Error.ShouldBeNull("the job must actually run — a bare 'VACUUM' reaches Dapper as a stored-procedure name");

        _time.Advance(TimeSpan.FromMinutes(59));
        await Runner().RunDueAsync(connection, [job], ct);
        (await RunCountAsync(connection, VacuumJob.JobName)).ShouldBe(1);

        _time.Advance(TimeSpan.FromMinutes(1));
        await Runner().RunDueAsync(connection, [job], ct);
        (await RunCountAsync(connection, VacuumJob.JobName)).ShouldBe(2);
    }

    /// <summary>The real page counts: 80 MB dropped from a new bank is past both limits.</summary>
    [RetryFact]
    public async Task ABankWithEightyFreeMegabytes_IsVacuumedAtTheFirstCheck()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var connection = await _factory.OpenBankAsync(ct);
        (await connection.ExecuteScalarAsync<long>("PRAGMA auto_vacuum")).ShouldBe(0);
        await connection.ExecuteAsync("CREATE TABLE ballast (bytes BLOB)");
        for (var i = 0; i < 80; i++)
        {
            await connection.ExecuteAsync("INSERT INTO ballast VALUES (zeroblob(1048576))");
        }

        await connection.ExecuteAsync("DROP TABLE ballast");

        await Runner().RunDueAsync(connection, [new VacuumJob(_time, _backlog)], ct);

        (await FreelistAsync(connection)).ShouldBe(0);
    }

    /// <summary>VACUUM drops sqlite_stat1, so a job that skipped ANALYZE would leave the planner blind.</summary>
    [RetryFact]
    public async Task Vacuum_LeavesTheAnalyzeStatisticsInPlace()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var connection = await _factory.OpenBankAsync(ct);
        await InsertEntryAsync(connection, "keep", "other");

        await Job().RunAsync(connection, ct);

        var stat = await connection.ExecuteScalarAsync<long>(
            "SELECT count(*) FROM sqlite_master WHERE name = 'sqlite_stat1'");
        stat.ShouldBe(1);
    }

    [RetryFact]
    public async Task ABankWithoutStatistics_HasThemAfterTheFirstStatisticsRun()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var connection = await _factory.OpenBankAsync(ct);
        for (var i = 0; i < 100; i++)
        {
            await InsertEntryAsync(connection, $"h{i}", "other");
        }

        // A table with no index gets statistics only when optimize is told to look at every table.
        await connection.ExecuteAsync("CREATE TABLE plain (value TEXT); INSERT INTO plain VALUES ('a'), ('b')");
        (await connection.ExecuteScalarAsync<long>(
            "SELECT count(*) FROM sqlite_master WHERE name = 'sqlite_stat1'")).ShouldBe(0);

        await Runner().RunDueAsync(connection, [new StatisticsJob()], ct);

        var analyzed = (await connection.QueryAsync<string>("SELECT DISTINCT tbl FROM sqlite_stat1")).ToList();
        analyzed.ShouldContain("entries");
        analyzed.ShouldContain("plain");
    }

    [RetryFact]
    public async Task ADayOfIdleChecks_CommitsNothingAfterTheFirstStatisticsRun()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var connection = await _factory.OpenBankAsync(ct);
        await using var observer = await _factory.OpenBankAsync(ct);
        _pages = Compact;
        IMaintenanceJob[] jobs = [Job(), new StatisticsJob()];
        await Runner().RunDueAsync(connection, jobs, ct);
        var version = await observer.ExecuteScalarAsync<long>("PRAGMA data_version");
        var commits = 0;

        for (var tick = 1; tick < 24 * 240; tick++)
        {
            _time.Advance(TimeSpan.FromSeconds(15));
            await Runner().RunDueAsync(connection, jobs, ct);
            var now = await observer.ExecuteScalarAsync<long>("PRAGMA data_version");
            commits += now == version ? 0 : 1;
            version = now;
        }

        commits.ShouldBe(0);
        _time.Advance(TimeSpan.FromSeconds(15));
        await Runner().RunDueAsync(connection, jobs, ct);
        (await RunCountAsync(connection, StatisticsJob.JobName)).ShouldBe(2);
    }

    [RetryTheory]
    [InlineData(0, true)]
    [InlineData(3, false)]
    public async Task APendingMemoryRow_IsABacklog_OnlyWhileItCanStillBeEmbedded(int attempts, bool backlog)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var provider = Services();
        await using var connection = await provider.GetRequiredService<ISqliteConnectionFactory>().OpenBankAsync(ct);
        await SetAsync(connection, EmbeddingSettingsKeys.Provider, "local");
        await InsertEntryAsync(connection, "h", "acme");
        await connection.ExecuteAsync("UPDATE entries SET embed_attempts = @attempts", new { attempts });

        (await provider.GetRequiredService<IBankBacklog>().ExistsAsync(connection, ct)).ShouldBe(backlog);
    }

    [RetryTheory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task APendingCodeRow_IsABacklog_OnlyWithACodeEngine(bool engine)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var provider = Services();
        await using var connection = await provider.GetRequiredService<ISqliteConnectionFactory>().OpenBankAsync(ct);
        if (engine)
        {
            await SetAsync(connection, EmbeddingSettingsKeys.CodeModel, "some-model");
        }

        await connection.ExecuteAsync(
            """
            INSERT INTO code_entries (hash, path, value, source_file, line_start, line_end, project_id, created_at, updated_at)
            VALUES ('h', 'a.cs', 'class A;', 'a.cs', 1, 1, 'acme', 0, 0)
            """);

        (await provider.GetRequiredService<IBankBacklog>().ExistsAsync(connection, ct)).ShouldBe(engine);
    }

    [RetryFact]
    public async Task WithoutAnEngine_PendingRowsDoNotDeferTheVacuum()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var provider = Services();
        await using var connection = await provider.GetRequiredService<ISqliteConnectionFactory>().OpenBankAsync(ct);
        await InsertEntryAsync(connection, "h", "acme");
        var job = new VacuumJob(_time, provider.GetRequiredService<IBankBacklog>(), ReadPages);

        (await IsDueAsync(connection, job)).ShouldBeTrue();
    }

    [RetryFact]
    public async Task APendingDigest_IsABacklog()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var provider = Services();
        await using var connection = await provider.GetRequiredService<ISqliteConnectionFactory>().OpenBankAsync(ct);
        var backlog = provider.GetRequiredService<IBankBacklog>();
        (await backlog.ExistsAsync(connection, ct)).ShouldBeFalse();

        provider.GetRequiredService<WatchPipeline>().Enqueue(new WatchEvent("acme", "/tmp/a.md", WatchEventKind.Created));

        (await backlog.ExistsAsync(connection, ct)).ShouldBeTrue();
    }

    [RetryFact]
    public async Task AGraphWithoutWatchServices_StillResolvesTheVacuumJob()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var provider = Services(services => services.RemoveAll<IWatchPipeline>());
        await using var connection = await provider.GetRequiredService<ISqliteConnectionFactory>().OpenBankAsync(ct);

        var jobs = provider.GetRequiredService<IReadOnlyList<IMaintenanceJob>>();
        jobs.ShouldContain(job => job is StatisticsJob);
        await Runner().FindDueAsync(connection, [jobs.OfType<VacuumJob>().Single()], ct);
        (await provider.GetRequiredService<IBankBacklog>().ExistsAsync(connection, ct)).ShouldBeFalse();
    }

    private ServiceProvider Services(Action<IServiceCollection>? configure = null)
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.RegisterMemoryServices(new InfrastructureOptions { DataRoot = _dataRoot, Scope = InstallScope.User });
        configure?.Invoke(services);
        return services.BuildServiceProvider();
    }

    private VacuumJob Job() => new(_time, _backlog, ReadPages);

    private ValueTask<PageCounts> ReadPages(SqliteConnection connection, CancellationToken cancellationToken)
    {
        _pageReads++;
        return ValueTask.FromResult(_pages);
    }

    private async Task<bool> IsDueAsync(SqliteConnection connection, VacuumJob job)
    {
        var due = await Runner().FindDueAsync(connection, [job], TestContext.Current.CancellationToken);
        due.CheckFailures.ShouldBeEmpty();
        return due.Jobs.Count == 1;
    }

    private MaintenanceJobRunner Runner() => new(_time, new NoOpMeasurementRecorder(), NullLogger<MaintenanceJobRunner>.Instance);

    private static Task<int> SetAsync(SqliteConnection connection, string key, string value) =>
        connection.ExecuteAsync("INSERT OR REPLACE INTO settings (key, value) VALUES (@key, @value)", new { key, value });

    private static Task<int> InsertEntryAsync(SqliteConnection connection, string hash, string projectId) =>
        connection.ExecuteAsync(
            """
            INSERT INTO entries (hash, path, value, scope, project_id, created_at, updated_at)
            VALUES (@hash, @hash, 'kept', 'project', @projectId, 0, 0)
            """, new { hash, projectId });

    private static async Task<long> RunCountAsync(SqliteConnection connection, string job) =>
        await connection.ExecuteScalarAsync<long>(
            "SELECT run_count FROM maintenance_jobs WHERE name = @name", new { name = job });

    private static async Task<long> FreelistAsync(SqliteConnection connection) =>
        await connection.ExecuteScalarAsync<long>("PRAGMA freelist_count");

    private sealed class FakeBacklog : IBankBacklog
    {
        public bool Waiting { get; set; }

        public ValueTask<bool> ExistsAsync(SqliteConnection connection, CancellationToken cancellationToken) =>
            ValueTask.FromResult(Waiting);
    }
}
