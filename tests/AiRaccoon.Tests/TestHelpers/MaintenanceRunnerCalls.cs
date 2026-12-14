using AiRaccoon.Infrastructure.Maintenance;
using Microsoft.Data.Sqlite;

namespace AiRaccoon.Tests.TestHelpers;

/// <summary>Checks and runs the jobs one by one, for tests of a job's due-check and ledger behaviour.</summary>
internal static class MaintenanceRunnerCalls
{
    extension(MaintenanceJobRunner runner)
    {
        public async Task<IReadOnlyList<MaintenanceJobOutcome>> RunDueAsync(SqliteConnection connection,
            IReadOnlyList<IMaintenanceJob> jobs, CancellationToken cancellationToken = default)
        {
            var outcomes = new List<MaintenanceJobOutcome>(jobs.Count);
            foreach (var job in jobs)
            {
                var due = await runner.FindDueAsync(connection, [job], cancellationToken);
                outcomes.Add(due.Jobs.Count == 1
                    ? await runner.RunJobAsync(connection, job, cancellationToken)
                    : due.CheckFailures.SingleOrDefault() ?? new MaintenanceJobOutcome(job.Name, false, null));
            }

            return outcomes;
        }
    }
}
