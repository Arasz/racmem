using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Logging;

namespace AiRaccoon.Infrastructure.Maintenance;

/// <summary>TRUNCATE checkpoint of the WAL (ADR-0010); a pinned WAL is deferred with a warning, not failed.</summary>
public sealed partial class WalCheckpointJob(ILogger<WalCheckpointJob> logger) : IMaintenanceJob
{
    public const string JobName = "wal-checkpoint";

    /// <summary>Contended checkpoints defer quickly instead of blocking the maintenance connection.</summary>
    private const int CheckpointBusyTimeoutMs = 250;

    private TimeSpan _interval = CheckpointCadence.Default;

    public string Name => JobName;

    public string DisplayName => "checkpoint the write-ahead log";

    public TimeSpan? Interval => _interval;

    public async Task RefreshIntervalAsync(SqliteConnection connection, CancellationToken cancellationToken) =>
        _interval = await connection.ReadCheckpointCadenceAsync(cancellationToken);

    public async ValueTask<bool> RunAsync(SqliteConnection connection, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);
        try
        {
            await ExecuteAsync(connection, $"PRAGMA busy_timeout={CheckpointBusyTimeoutMs}", cancellationToken);

            // wal_checkpoint returns (busy, log, checkpointed); busy>0 means a reader or writer pins the WAL.
            await using var command = connection.CreateCommand();
            command.CommandText = "PRAGMA wal_checkpoint(TRUNCATE)";
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            await reader.ReadAsync(cancellationToken);
            var busy = reader.GetInt32(0);
            if (busy > 0)
            {
                Log.CheckpointDeferred(logger, busy);
            }
            else
            {
                Log.Checkpoint(logger);
            }
        }
        finally
        {
            // The connection is pooled, so the short timeout must not stay on it.
            await ExecuteAsync(connection, "PRAGMA busy_timeout=5000", CancellationToken.None);
        }

        return false;
    }

    private static async Task ExecuteAsync(SqliteConnection connection, string sql, CancellationToken cancellationToken)
    {
        await using var command = connection.CreateCommand();
        command.CommandText = sql;
        await command.ExecuteNonQueryAsync(cancellationToken);
    }

    private static partial class Log
    {
        [LoggerMessage(EventId = 510, Level = LogLevel.Information, Message = "Bank WAL checkpoint complete")]
        public static partial void Checkpoint(ILogger logger);

        [LoggerMessage(EventId = 511, Level = LogLevel.Warning,
            Message = "Bank WAL checkpoint deferred: {Busy} frames busy (readers or a writer pin the WAL)")]
        public static partial void CheckpointDeferred(ILogger logger, int busy);
    }
}
