using AiRaccoon.Core.EventPump;
using AiRaccoon.Core.Metrics;
using AiRaccoon.Core.Observability;
using AiRaccoon.Infrastructure.Embedding;
using AiRaccoon.Infrastructure.Execution;
using AiRaccoon.Infrastructure.Sqlite;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Logging;

namespace AiRaccoon.Infrastructure.Maintenance;

internal static class MaintenanceTelemetry
{
    /// <summary>The operation name of a maintenance span; only a turn that ran or failed something gets one.</summary>
    internal const string OperationName = "maintenance.poll";
}

/// <summary>
///     Queues one request for each due job, and always one for the model migration, which only the
///     embedding lane checks and runs.
/// </summary>
public sealed partial class MaintenanceCheckTurn(
    ISqliteConnectionFactory factory,
    MaintenanceJobRunner runner,
    IReadOnlyList<IMaintenanceJob> jobs,
    IEventPump<MaintenanceCheckRequest> pump,
    IEventPump<MaintenanceJobRequest> jobRequests,
    IEventPump<ModelMigrationRequest> migrations,
    TimeProvider timeProvider,
    IMeasurementRecorder recorder,
    IOperationTelemetry telemetry,
    ILogger<MaintenanceCheckTurn> logger) : ILaneTurn
{
    internal static readonly TimeSpan Interval = TimeSpan.FromSeconds(15);

    public ILaneTopic CreateTopic() => new LaneTopic<MaintenanceCheckRequest>("maintenance.check", pump,
        (_, cancellationToken) => RunAsync(cancellationToken), TimeSpan.FromMinutes(1), timeProvider, recorder,
        logger);

    /// <summary>The first check is queued at start, so work a stopped process left is picked up at once.</summary>
    public ICadenceTrigger CreateTrigger() => new CadenceTrigger<MaintenanceCheckRequest>(pump,
        new MaintenanceCheckRequest(), _ => new ValueTask<TimeSpan>(Interval), timeProvider, logger,
        queueAtStart: true);

    private Task RunAsync(CancellationToken cancellationToken) =>
        telemetry.RunPassCountingFailuresAsync(MaintenanceTelemetry.OperationName, async (pass, token) =>
        {
            SqliteConnection bank;
            try
            {
                bank = await factory.OpenBankAsync(token);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                // The next tick is the retry: a thrown turn would log an Error on every third attempt.
                Log.BankNotOpened(logger, ex);
                pass.NoteWork();
                return 1;
            }

            await using var connection = bank;
            var due = await runner.FindDueAsync(connection,
                [.. jobs.Where(job => job.Name != ModelMigrationJob.JobName)], token);
            foreach (var job in due.Jobs)
            {
                jobRequests.TryEnqueue(new MaintenanceJobRequest(job.Name));
            }

            migrations.TryEnqueue(new ModelMigrationRequest());
            if (due.CheckFailures.Count > 0)
            {
                pass.NoteWork();
            }

            return due.CheckFailures.Count;
        }, cancellationToken);

    private static partial class Log
    {
        [LoggerMessage(EventId = 548, Level = LogLevel.Warning,
            Message = "ai-raccoon: the maintenance check could not open the bank; it tries again at the next check")]
        public static partial void BankNotOpened(ILogger logger, Exception exception);
    }
}

/// <summary>Runs the one job a request names. A job that creates work also asks for both embed drains.</summary>
public sealed class MaintenanceJobTurn(
    ISqliteConnectionFactory factory,
    MaintenanceJobRunner runner,
    IReadOnlyList<IMaintenanceJob> jobs,
    IEventPump<MaintenanceJobRequest> pump,
    IEventPump<EmbedDrainRequest> embeds,
    TimeProvider timeProvider,
    IMeasurementRecorder recorder,
    IOperationTelemetry telemetry,
    ILogger<MaintenanceJobTurn> logger,
    LaneAdmission admission) : ILaneTurn
{
    // The runner already warns once per failure with the job's name, so a retry adds only Debug.
    public ILaneTopic CreateTopic() => new LaneTopic<MaintenanceJobRequest>("maintenance.job", pump,
        RunAsync, TimeSpan.FromMinutes(5), timeProvider, recorder, logger, LogLevel.Debug, maxAttempts: 1);

    private async Task RunAsync(MaintenanceJobRequest request, CancellationToken cancellationToken)
    {
        var job = jobs.Single(candidate => candidate.Name == request.Name);
        MaintenanceJobOutcome? outcome = null;
        await telemetry.RunPassCountingFailuresAsync(MaintenanceTelemetry.OperationName, async (pass, token) =>
        {
            if (job.NeedsEmbeddingLaneClosed)
            {
                // The embedding lane rechunks the same rows while it finishes a model migration.
                await admission.RunClosedAsync(async () => outcome = await RunInPassAsync(pass, job, token), token);
            }
            else
            {
                outcome = await RunInPassAsync(pass, job, token);
            }

            return outcome?.Error is null ? 0 : 1;
        }, cancellationToken);

        // Deferred behind a long turn: nothing ran, and the next check queues the job again.
        if (outcome is null)
        {
            return;
        }

        // Before the throw: a run whose stamp failed still created its rows.
        if (outcome.CreatedWork)
        {
            embeds.TryEnqueue(new EmbedDrainRequest(EmbedCorpus.Memory));
            embeds.TryEnqueue(new EmbedDrainRequest(EmbedCorpus.Code));
        }

        if (outcome.Error is { } error)
        {
            throw new InvalidOperationException($"Maintenance job '{job.Name}' failed: {error}");
        }
    }

    private async Task<MaintenanceJobOutcome?> RunInPassAsync(IOperationScope pass, IMaintenanceJob job,
        CancellationToken cancellationToken)
    {
        var (bank, failure) = await runner.OpenForJobAsync(factory, job, cancellationToken);
        if (bank is null && failure is null)
        {
            return null;
        }

        pass.NoteWork();
        if (bank is null)
        {
            return failure;
        }

        await using var connection = bank;
        return await runner.RunJobAsync(connection, job, cancellationToken);
    }
}

/// <summary>
///     Reconciles the model fingerprint and finishes an open migration. It shares the embedding lane with
///     the drain, so only one of them calls the model at a time.
/// </summary>
public sealed class ModelMigrationTurn(
    ISqliteConnectionFactory factory,
    MaintenanceJobRunner runner,
    IReadOnlyList<IMaintenanceJob> jobs,
    IEventPump<ModelMigrationRequest> pump,
    TimeProvider timeProvider,
    IMeasurementRecorder recorder,
    IOperationTelemetry telemetry,
    ILogger<ModelMigrationTurn> logger,
    LaneAdmission admission) : ILaneTurn
{
    private readonly IMaintenanceJob _job = jobs.Single(job => job.Name == ModelMigrationJob.JobName);

    public ILaneTopic CreateTopic() => new LaneTopic<ModelMigrationRequest>("model.migration", pump,
        (_, cancellationToken) => RunAsync(cancellationToken), TimeSpan.FromMinutes(5), timeProvider, recorder,
        logger, LogLevel.Debug, maxAttempts: 1);

    private async Task RunAsync(CancellationToken cancellationToken)
    {
        string? error = null;
        await telemetry.RunPassCountingFailuresAsync(MaintenanceTelemetry.OperationName, async (pass, token) =>
        {
            var (ran, outcome) = await RunInPassAsync(pass, token);
            // A failed check waits for the next request; only a failed run is retried.
            error = ran ? outcome?.Error : null;
            return outcome?.Error is null ? 0 : 1;
        }, cancellationToken);

        if (error is not null)
        {
            throw new InvalidOperationException($"Maintenance job '{_job.Name}' failed: {error}");
        }
    }

    private async Task<(bool Ran, MaintenanceJobOutcome? Outcome)> RunInPassAsync(IOperationScope pass,
        CancellationToken cancellationToken)
    {
        var (bank, openFailure) = await runner.OpenForJobAsync(factory, _job, cancellationToken);
        if (bank is null)
        {
            if (openFailure is not null)
            {
                pass.NoteWork();
            }

            return (false, openFailure);
        }

        await using var connection = bank;
        var asked = await runner.AskForWorkAsync(connection, _job, cancellationToken);
        var outcome = asked.Failure;
        if (asked.HasWork)
        {
            // Before the run, which can take long; a job that closes this lane must not wait for it.
            admission.MarkLongTurn();
            outcome = await runner.RunJobAsync(connection, _job, cancellationToken);
        }

        if (outcome is not null)
        {
            pass.NoteWork();
        }

        return (asked.HasWork, outcome);
    }
}
