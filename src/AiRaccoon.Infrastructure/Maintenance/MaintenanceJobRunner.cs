using System.Diagnostics;
using AiRaccoon.Core.Memory;
using AiRaccoon.Core.Metrics;
using AiRaccoon.Infrastructure.Embedding;
using AiRaccoon.Infrastructure.Sqlite;
using Dapper;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Logging;

namespace AiRaccoon.Infrastructure.Maintenance;

/// <summary>What one pass of the runner did, per job.</summary>
public sealed record MaintenanceJobOutcome(string Name, bool Ran, string? Error, bool CreatedWork = false);

/// <summary>The jobs that are due, in list order, and the ones whose due-check failed.</summary>
public sealed record MaintenanceDue(
    IReadOnlyList<IMaintenanceJob> Jobs,
    IReadOnlyList<MaintenanceJobOutcome> CheckFailures);

/// <summary>
///     Runs the due maintenance jobs and records each run in the bank (ADR-0070).
///     <para>
///         The ledger is in the bank rather than in the process on purpose. The clock it replaces was
///         a field seeded on first run, so a bank only ever opened by short-lived processes never
///         reached any interval at all — measured: a 183 MB bank held 42 MB of free pages that no
///         VACUUM would ever collect.
///     </para>
/// </summary>
public sealed partial class MaintenanceJobRunner(
    TimeProvider timeProvider,
    IMeasurementRecorder measurements,
    ILogger<MaintenanceJobRunner> logger,
    JobRetryDelays? retryDelays = null)
{
    private readonly JobRetryDelays _delays = retryDelays ?? new JobRetryDelays(timeProvider);

    // Each attempt waits the bank's 5 s busy timeout or more, so two can use the whole 10 s shutdown window.
    private readonly BusyRetry _stampRetry = new(2, TimeSpan.Zero, timeProvider);

    /// <summary>Asks every job whether it is due and runs none of them.</summary>
    public async Task<MaintenanceDue> FindDueAsync(SqliteConnection connection,
        IReadOnlyList<IMaintenanceJob> jobs, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentNullException.ThrowIfNull(jobs);

        var now = timeProvider.GetUtcNow();
        var due = new List<IMaintenanceJob>();
        var failures = new List<MaintenanceJobOutcome>();
        foreach (var job in jobs)
        {
            var check = await CheckAsync(connection, job, now, cancellationToken);
            if (check.Failure is not null)
            {
                failures.Add(check.Failure);
            }
            else if (check.Due)
            {
                due.Add(job);
            }
        }

        return new MaintenanceDue(due, failures);
    }

    /// <summary>Runs one job and stamps the ledger; a failed or cancelled run leaves no stamp.</summary>
    public Task<MaintenanceJobOutcome> RunJobAsync(SqliteConnection connection, IMaintenanceJob job,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentNullException.ThrowIfNull(job);

        return RunJobAsync(connection, job, timeProvider.GetUtcNow(), cancellationToken);
    }

    /// <summary>
    ///     Opens the bank for one job's turn. A failed open warns and makes the job wait like a failed run;
    ///     a job that is waiting gets no connection and no failure.
    /// </summary>
    public async Task<(SqliteConnection? Bank, MaintenanceJobOutcome? Failure)> OpenForJobAsync(
        ISqliteConnectionFactory factory, IMaintenanceJob job, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(factory);
        ArgumentNullException.ThrowIfNull(job);

        if (_delays.IsWaiting(job.Name))
        {
            return (null, null);
        }

        var generation = _delays.Generation;
        try
        {
            return (await factory.OpenBankAsync(cancellationToken), null);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            var failure = CheckFailed(job, ex);
            _delays.Failed(job.Name, generation);
            return (null, failure);
        }
    }

    /// <summary>Asks one job for work on demand, ignoring its ledger; a failed check counts as none.</summary>
    public async Task<(bool HasWork, MaintenanceJobOutcome? Failure)> AskForWorkAsync(SqliteConnection connection,
        IMaintenanceJob job, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentNullException.ThrowIfNull(job);

        if (_delays.IsWaiting(job.Name))
        {
            return (false, null);
        }

        try
        {
            return (await job.HasWorkAsync(connection, cancellationToken), null);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return (false, CheckFailed(job, ex));
        }
    }

    private async Task<(bool Due, MaintenanceJobOutcome? Failure)> CheckAsync(SqliteConnection connection,
        IMaintenanceJob job, DateTimeOffset now, CancellationToken cancellationToken)
    {
        if (_delays.IsWaiting(job.Name))
        {
            return (false, null);
        }

        try
        {
            // Reads the ledger's connection, so a broken settings read fails this job only.
            await job.RefreshIntervalAsync(connection, cancellationToken);

            var lastRun = await connection.ExecuteScalarAsync<long?>(new CommandDefinition(
                "SELECT last_run_at FROM maintenance_jobs WHERE name = @name",
                new { name = job.Name }, cancellationToken: cancellationToken));

            // On-demand due-ness (ADR-0076) is independent of the clock-gated IsDue check below —
            // it exists precisely so a job like ModelMigrationJob isn't run-once by the ledger stamp
            // every success writes. Checked first since it is the cheaper of the two most passes.
            var due = await job.HasWorkAsync(connection, cancellationToken)
                  || (IsDue(job, lastRun, now) && await job.MayRunAsync(connection, cancellationToken));
            return (due, null);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return (false, CheckFailed(job, ex));
        }
    }

    private MaintenanceJobOutcome CheckFailed(IMaintenanceJob job, Exception ex)
    {
        // A broken due-ness check must not stop the pass: it happened before the
        // run try/catch below, so an uncaught throw here used to skip every job
        // registered after it. No ledger write happens either way, so it retries
        // next pass — same semantics as a failed RunAsync.
        //
        // ADR-0116: this one cause is already being resolved on its own — InstallWatchdog
        // is shutting the process down — so it stays quiet (Debug) instead of repeating the
        // generic Warning every ~15s poll in the meantime.
        if (ex is BundledModelInstallReplacedException)
        {
            Log.JobCheckSkippedInstallReplaced(logger, job.DisplayName, job.Name);
        }
        else
        {
            Log.JobCheckFailed(logger, job.DisplayName, job.Name, ex);
        }

        return new MaintenanceJobOutcome(job.Name, false, ex.Message);
    }

    private async Task<MaintenanceJobOutcome> RunJobAsync(SqliteConnection connection, IMaintenanceJob job,
        DateTimeOffset now, CancellationToken cancellationToken)
    {
        var started = Stopwatch.GetTimestamp();
        var generation = _delays.Generation;
        bool createdWork;
        try
        {
            createdWork = await job.RunAsync(connection, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            // One job's failure must not stop the rest, and must not stamp the ledger: an
            // unstamped job retries next pass, which is the behaviour a transient lock wants.
            Log.JobFailed(logger, job.DisplayName, job.Name, ex);
            _delays.Failed(job.Name, generation);
            return new MaintenanceJobOutcome(job.Name, false, ex.Message);
        }

        try
        {
            // The work is done: neither a lock nor a shutdown may make it run again.
            await _stampRetry.RunAsync(() => connection.ExecuteAsync(
                """
                INSERT INTO maintenance_jobs (name, last_run_at, run_count) VALUES (@name, @now, 1)
                ON CONFLICT(name) DO UPDATE SET last_run_at = @now, run_count = run_count + 1
                """,
                new { name = job.Name, now = now.ToUnixTimeSeconds() }), CancellationToken.None);
        }
        catch (Exception ex)
        {
            JobRetryDelays.Log.StampFailed(logger, job.DisplayName, job.Name, ex);
            _delays.Failed(job.Name, generation);
            return new MaintenanceJobOutcome(job.Name, false, ex.Message, createdWork);
        }

        _delays.Succeeded(job.Name);
        var elapsedMs = Stopwatch.GetElapsedTime(started).TotalMilliseconds;
        Log.JobRan(logger, job.DisplayName, job.Name, elapsedMs);
        await RecordJobMetricsAsync(connection, job, elapsedMs, now, cancellationToken);
        return new MaintenanceJobOutcome(job.Name, true, null, createdWork);
    }

    /// <summary>
    ///     Route (a) (WP3, #477): the duration is data the runner already computes for the log line
    ///     above, so recording it costs nothing extra. The rows gauge only fires for a job that opts
    ///     into <see cref="IReportsOutstandingRows" /> (two of the ten today) — a job with nothing
    ///     to count records duration alone, never a fabricated zero.
    /// </summary>
    private async Task RecordJobMetricsAsync(SqliteConnection connection, IMaintenanceJob job, double elapsedMs,
        DateTimeOffset now, CancellationToken cancellationToken)
    {
        measurements.Record(new Measurement(MetricsConfigKeys.JobDurationMetricName(job.Name),
            MeasurementKind.Histogram, elapsedMs, "ms", now, MetricsConfigKeys.SelfMetricsProjectId));

        if (job is not IReportsOutstandingRows counter)
        {
            return;
        }

        try
        {
            var outstanding = await counter.CountOutstandingRowsAsync(connection, cancellationToken);
            measurements.Record(new Measurement(MetricsConfigKeys.JobRowsMetricName(job.Name),
                MeasurementKind.Gauge, outstanding, "count", now, MetricsConfigKeys.SelfMetricsProjectId));
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            // The job itself already ran and is already ledger-stamped above: a broken row count
            // must not undo that or retry a job that succeeded. It just means this pass's rows
            // gauge is missing, not zero.
            Log.JobRowsCountFailed(logger, job.DisplayName, job.Name, ex);
        }
    }

    private static bool IsDue(IMaintenanceJob job, long? lastRunAt, DateTimeOffset now)
    {
        if (lastRunAt is null)
        {
            return true;
        }

        // A run-once job that has a row has run. This is the whole reason the ledger stores a
        // timestamp rather than a boolean: the same table answers both questions.
        return job.Interval is { } interval
               && now - DateTimeOffset.FromUnixTimeSeconds(lastRunAt.Value) >= interval;
    }

    private static partial class Log
    {
        [LoggerMessage(EventId = 525, Level = LogLevel.Information,
            Message = "ai-raccoon: maintenance job '{DisplayName}' ({JobName}) ran in {ElapsedMs:F0} ms")]
        public static partial void JobRan(ILogger logger, string displayName, string jobName, double elapsedMs);

        [LoggerMessage(EventId = 526, Level = LogLevel.Warning,
            Message = "ai-raccoon: maintenance job '{DisplayName}' ({JobName}) failed; it will be retried")]
        public static partial void JobFailed(ILogger logger, string displayName, string jobName, Exception exception);

        [LoggerMessage(EventId = 527, Level = LogLevel.Warning,
            Message = "ai-raccoon: maintenance job '{DisplayName}' ({JobName}) due-check failed; it will be retried")]
        public static partial void JobCheckFailed(ILogger logger, string displayName, string jobName, Exception exception);

        [LoggerMessage(EventId = 528, Level = LogLevel.Warning,
            Message = "ai-raccoon: maintenance job '{DisplayName}' ({JobName}) outstanding-rows count failed; the job itself already ran, only its rows gauge is missing this pass")]
        public static partial void JobRowsCountFailed(ILogger logger, string displayName, string jobName, Exception exception);

        [LoggerMessage(EventId = 529, Level = LogLevel.Debug,
            Message = "ai-raccoon: maintenance job '{DisplayName}' ({JobName}) due-check skipped: its install was replaced; the install watchdog is already shutting this server down")]
        public static partial void JobCheckSkippedInstallReplaced(ILogger logger, string displayName, string jobName);
    }
}
