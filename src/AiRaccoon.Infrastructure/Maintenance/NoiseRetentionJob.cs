using AiRaccoon.Core.Memory.Filtering;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Logging;

namespace AiRaccoon.Infrastructure.Maintenance;

/// <summary>Deletes noise_entries rows past their TTL (ADR-0029); a failure is logged and waits for the next run.</summary>
public sealed partial class NoiseRetentionJob(
    INoiseEntryStore noiseEntryStore,
    TimeProvider timeProvider,
    ILogger<NoiseRetentionJob> logger) : IMaintenanceJob
{
    public const string JobName = "noise-retention";

    private TimeSpan _interval = CheckpointCadence.Default;

    public string Name => JobName;

    public string DisplayName => "purge expired noise entries";

    public TimeSpan? Interval => _interval;

    public async Task RefreshIntervalAsync(SqliteConnection connection, CancellationToken cancellationToken) =>
        _interval = await connection.ReadCheckpointCadenceAsync(cancellationToken);

    public async ValueTask<bool> RunAsync(SqliteConnection connection, CancellationToken cancellationToken)
    {
        try
        {
            var purged = await noiseEntryStore.PurgeExpiredAsync(timeProvider.GetUtcNow().ToUnixTimeSeconds(),
                cancellationToken);
            if (purged > 0)
            {
                Log.NoiseEntriesPurged(logger, purged);
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            Log.NoiseEntryPurgeFailed(logger, ex);
        }

        return false;
    }

    private static partial class Log
    {
        [LoggerMessage(EventId = 520, Level = LogLevel.Information, Message = "Noise entry retention purge removed {Count} expired row(s)")]
        public static partial void NoiseEntriesPurged(ILogger logger, int count);

        [LoggerMessage(EventId = 521, Level = LogLevel.Warning, Message = "Noise entry retention purge failed; retried on the next tick")]
        public static partial void NoiseEntryPurgeFailed(ILogger logger, Exception exception);
    }
}
