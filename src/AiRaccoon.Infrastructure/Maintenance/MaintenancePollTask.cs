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
        await using var connection = await factory.OpenBankAsync(cancellationToken);
        var ran = await runner.TryRunDueAsync(connection, jobs, cancellationToken);
        if (ran.Any(job => job.Ran || job.Error is not null))
        {
            using var turn = telemetry.Begin(OperationName);
            turn.NoteWork();
            turn.Succeeded();
        }

        return 0;
    }
}
