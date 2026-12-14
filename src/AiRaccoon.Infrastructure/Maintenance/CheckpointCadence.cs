using AiRaccoon.Core.Memory;
using AiRaccoon.Infrastructure.Sqlite;
using Microsoft.Data.Sqlite;

namespace AiRaccoon.Infrastructure.Maintenance;

/// <summary>The cadence shared by the WAL checkpoint and the retention purges.</summary>
internal static class CheckpointCadence
{
    public static readonly TimeSpan Default =
        TimeSpan.FromMinutes(BankMaintenanceConfigKeys.DefaultCheckpointIntervalMinutes);

    public static async Task<TimeSpan> ReadCheckpointCadenceAsync(this SqliteConnection connection,
        CancellationToken cancellationToken) =>
        TimeSpan.FromMinutes(BankMaintenanceConfigKeys.ParseCheckpointIntervalMinutes(
            await connection.ReadSettingAsync(BankMaintenanceConfigKeys.CheckpointIntervalMinutesGlobal,
                cancellationToken)));
}
