using AiRaccoon.Core.Memory;
using AiRaccoon.Core.SearchQuality;
using AiRaccoon.Infrastructure.Sqlite;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Logging;

namespace AiRaccoon.Infrastructure.Maintenance;

/// <summary>Purges old promotion discards and search-quality rows; a failure is logged and waits for the next run.</summary>
public sealed partial class PromotionAndSearchQualityRetentionJob(
    IPromotionQueueStore promotionQueueStore,
    ISearchQualityService searchQuality,
    TimeProvider timeProvider,
    ILogger<PromotionAndSearchQualityRetentionJob> logger) : IMaintenanceJob
{
    public const string JobName = "promotion-and-search-quality-retention";

    private TimeSpan _interval = CheckpointCadence.Default;

    public string Name => JobName;

    public string DisplayName => "purge old promotion discards and search-quality rows";

    public TimeSpan? Interval => _interval;

    public async Task RefreshIntervalAsync(SqliteConnection connection, CancellationToken cancellationToken) =>
        _interval = await connection.ReadCheckpointCadenceAsync(cancellationToken);

    public async ValueTask<bool> RunAsync(SqliteConnection connection, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);
        try
        {
            var now = timeProvider.GetUtcNow().ToUnixTimeSeconds();

            var discardDays = BankMaintenanceConfigKeys.ParsePromotionDiscardRetentionDays(
                await connection.ReadSettingAsync(BankMaintenanceConfigKeys.PromotionDiscardRetentionDaysGlobal,
                    cancellationToken));
            var discards = await promotionQueueStore.PurgeOldDiscardsAsync(now, discardDays, cancellationToken);
            if (discards > 0)
            {
                Log.PromotionDiscardsPurged(logger, discards, discardDays);
            }

            var qualityDays = BankMaintenanceConfigKeys.ParseSearchQualityRetentionDays(
                await connection.ReadSettingAsync(BankMaintenanceConfigKeys.SearchQualityRetentionDaysGlobal,
                    cancellationToken));
            var quality = await searchQuality.PurgeOlderThanAsync(now, qualityDays, cancellationToken);
            if (quality > 0)
            {
                Log.SearchQualityPurged(logger, quality, qualityDays);
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            Log.RetentionPurgeFailed(logger, ex);
        }

        return false;
    }

    private static partial class Log
    {
        [LoggerMessage(EventId = 522, Level = LogLevel.Information,
            Message = "Promotion-discard retention purge removed {Count} row(s) past {RetentionDays} day(s) whose entry is gone")]
        public static partial void PromotionDiscardsPurged(ILogger logger, int count, int retentionDays);

        [LoggerMessage(EventId = 523, Level = LogLevel.Information,
            Message = "Search-quality retention purge removed {Count} row(s) past {RetentionDays} day(s)")]
        public static partial void SearchQualityPurged(ILogger logger, int count, int retentionDays);

        [LoggerMessage(EventId = 524, Level = LogLevel.Warning,
            Message = "Retention purge failed; retried on the next tick")]
        public static partial void RetentionPurgeFailed(ILogger logger, Exception exception);
    }
}
