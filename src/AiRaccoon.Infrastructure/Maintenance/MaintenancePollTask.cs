using AiRaccoon.Core.Observability;
using AiRaccoon.Infrastructure.Scheduling;
using AiRaccoon.Infrastructure.Sqlite;

namespace AiRaccoon.Infrastructure.Maintenance;

/// <summary>
///     Asks every 15 s whether a maintenance job is due, so on-demand work does not wait for the heavy
///     pass. A job's own interval still decides how often it runs.
/// </summary>
public sealed class MaintenancePollTask(
    ISqliteConnectionFactory factory,
    MaintenanceJobRunner runner,
    IReadOnlyList<IMaintenanceJob> jobs,
    IOperationTelemetry telemetry) : IBackgroundTask
{
    internal static readonly TimeSpan Interval = TimeSpan.FromSeconds(15);

    internal const string OperationName = "maintenance.poll";

    public string Name => OperationName;

    public int Order => 1;

    public TimeSpan ExpectedDuration => TimeSpan.FromMinutes(5);

    public ValueTask<TimeSpan> ReadIntervalAsync(CancellationToken cancellationToken) => new(Interval);

    public async Task<long> RunAsync(CancellationToken cancellationToken)
    {
        await telemetry.RunPassCountingFailuresAsync(OperationName, RunPollAsync, cancellationToken);
        return 0;
    }

    /// <summary>Returns the number of jobs that failed; only a poll that ran or failed a job is worth a span.</summary>
    private async Task<int> RunPollAsync(IOperationScope pass, CancellationToken cancellationToken)
    {
        await using var connection = await factory.OpenBankAsync(cancellationToken);
        var outcomes = await runner.TryRunDueAsync(connection, jobs, cancellationToken);
        if (outcomes.Any(job => job.Ran || job.Error is not null))
        {
            pass.NoteWork();
        }

        return outcomes.Count(job => job.Error is not null);
    }
}
