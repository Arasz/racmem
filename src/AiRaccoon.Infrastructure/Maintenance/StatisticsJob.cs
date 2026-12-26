using Dapper;
using Microsoft.Data.Sqlite;

namespace AiRaccoon.Infrastructure.Maintenance;

/// <summary>Refreshes planner statistics once a day, also for a bank that no VACUUM ever analyzes.</summary>
public sealed class StatisticsJob : IMaintenanceJob
{
    public const string JobName = "statistics";

    public string Name => JobName;

    public string DisplayName => "refresh planner statistics";

    public TimeSpan? Interval => TimeSpan.FromHours(24);

    public async ValueTask<bool> RunAsync(SqliteConnection connection, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);
        // 0x02 analyzes, 0x10 limits the rows read, 0x10000 looks at every table, not only the ones this connection used.
        await connection.ExecuteAsync(new CommandDefinition("PRAGMA optimize=0x10012;",
            cancellationToken: cancellationToken));
        return false;
    }
}
