using AiRaccoon.Core.Chunking;
using AiRaccoon.Core.Ingestion;
using AiRaccoon.Core.Memory;
using AiRaccoon.Infrastructure.Embedding;
using AiRaccoon.Infrastructure.Ingestion;
using AiRaccoon.Infrastructure.Logging;
using AiRaccoon.Infrastructure.Sqlite;
using Dapper;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Logging;

namespace AiRaccoon.Infrastructure.Maintenance;

/// <summary>Cadences the jobs run at. Settings, because every one of these numbers is expected to move.</summary>
public static class MaintenanceJobDefaults
{
    /// <summary>How often the metrics reaper checks for rows past the retention window.</summary>
    public static readonly TimeSpan MetricsRetentionInterval = TimeSpan.FromHours(2);

    /// <summary>
    ///     How often the log reaper runs. Same starting value as the metrics reaper and independent of
    ///     it: `log_entries` holds 2-6 KB per row, so its ceiling and its window may move on their own.
    /// </summary>
    public static readonly TimeSpan LogRetentionInterval = TimeSpan.FromHours(2);
}

/// <summary>How many of the bank's pages are free.</summary>
public sealed record PageCounts(long Free, long Total, long PageSize);

/// <summary>
///     VACUUM + ANALYZE. Converted from the hosted service's own timer (ADR-0070). An explicitly
///     configured <c>maintenance.vacuum-interval-days</c> still wins over the default
///     <see cref="BankMaintenanceConfigKeys.DefaultVacuumInterval" />.
/// </summary>
public sealed class VacuumJob(
    TimeProvider timeProvider,
    IBankBacklog backlog,
    Func<SqliteConnection, CancellationToken, ValueTask<PageCounts>>? pageCounts = null,
    Func<SqliteConnection, CancellationToken, Task<TimeSpan?>>? configuredInterval = null)
    : IMaintenanceJob
{
    public const string JobName = "vacuum";

    private const long MinFreeBytes = 64L * 1024 * 1024;
    private const int MinFreeOneInPages = 10;
    private static readonly TimeSpan CheckSpacing = TimeSpan.FromHours(1);
    private static readonly TimeSpan MaxDeferral = TimeSpan.FromHours(24);

    // In memory: a restart checks at once and starts the deferral again.
    private DateTimeOffset? _declinedAt;
    private DateTimeOffset? _deferredSince;

    private TimeSpan? _resolved;

    public bool NeedsEmbeddingLaneClosed => true;

    public string Name => JobName;

    public string DisplayName => "compact the bank";

    public TimeSpan? Interval => _resolved ?? BankMaintenanceConfigKeys.DefaultVacuumInterval;

    /// <summary>
    ///     True when at least a tenth of the pages and 64 MB are free and no backlog waits, or one has waited a day.
    ///     A check that declines is not repeated for an hour.
    /// </summary>
    public async ValueTask<bool> MayRunAsync(SqliteConnection connection, CancellationToken cancellationToken)
    {
        var now = timeProvider.GetUtcNow();
        if (now - _declinedAt < CheckSpacing)
        {
            return false;
        }

        var pages = await (pageCounts ?? ReadPageCountsAsync)(connection, cancellationToken);
        if (pages.Free * MinFreeOneInPages < pages.Total || pages.Free * pages.PageSize < MinFreeBytes)
        {
            _deferredSince = null;
            _declinedAt = now;
            return false;
        }

        if (!await backlog.ExistsAsync(connection, cancellationToken))
        {
            _deferredSince = null;
            return true;
        }

        _deferredSince ??= now;
        if (now - _deferredSince >= MaxDeferral)
        {
            return true;
        }

        _declinedAt = now;
        return false;
    }

    private static async ValueTask<PageCounts> ReadPageCountsAsync(SqliteConnection connection,
        CancellationToken cancellationToken) =>
        await connection.QuerySingleAsync<PageCounts>(new CommandDefinition(
            """
            SELECT freelist_count AS Free, page_count AS Total, page_size AS PageSize
            FROM pragma_freelist_count(), pragma_page_count(), pragma_page_size()
            """, cancellationToken: cancellationToken));

    public async ValueTask<bool> RunAsync(SqliteConnection connection, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);
        // The trailing semicolons are load-bearing: Dapper infers CommandType.StoredProcedure for a
        // SQL string with no whitespace, so a bare "VACUUM" throws "The CommandType 'StoredProcedure'
        // is not supported" instead of running. Found by a test asserting the job actually ran.
        await connection.ExecuteAsync(new CommandDefinition("VACUUM;", cancellationToken: cancellationToken));
        // VACUUM drops sqlite_stat1, so ANALYZE has to follow it rather than precede it.
        await connection.ExecuteAsync(new CommandDefinition("ANALYZE;", cancellationToken: cancellationToken));
        // A busy checkpoint returns a row, not an error; the periodic checkpoint picks it up.
        await connection.ExecuteAsync(new CommandDefinition("PRAGMA wal_checkpoint(TRUNCATE);",
            cancellationToken: cancellationToken));
        _deferredSince = null;
        return false;
    }

    /// <summary>Reads the configured override, if any. Called by the runner before it asks for <see cref="Interval" />.</summary>
    public async Task RefreshIntervalAsync(SqliteConnection connection, CancellationToken cancellationToken)
    {
        if (configuredInterval is not null)
        {
            _resolved = await configuredInterval(connection, cancellationToken);
            return;
        }

        var raw = await connection.ReadSettingAsync(BankMaintenanceConfigKeys.VacuumIntervalDaysGlobal,
            cancellationToken);
        _resolved = BankMaintenanceConfigKeys.ParseVacuumIntervalDays(raw) is { } days
            ? TimeSpan.FromDays(days)
            : null;
    }
}

/// <summary>
///     Reclaims the pages ladder step v9 freed, once, without waiting for the vacuum cadence.
///     Separate from <see cref="VacuumJob" /> because it is a one-off consequence of a migration:
///     v9 rebuilds both vec0 tables and frees 42 MB on a real bank, and the file does not shrink
///     until something vacuums it.
/// </summary>
public sealed class Vec0ReclaimJob : IMaintenanceJob
{
    public const string JobName = "vec0-reclaim";

    public string Name => JobName;

    public string DisplayName => "reclaim vector-table space freed by the v9 migration";

    /// <summary>Once ever. The shape it reclaims is created exactly once, by the v9 migration.</summary>
    public TimeSpan? Interval => null;

    public bool NeedsEmbeddingLaneClosed => true;

    public async ValueTask<bool> RunAsync(SqliteConnection connection, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);
        await connection.ExecuteAsync(new CommandDefinition("VACUUM;", cancellationToken: cancellationToken));
        await connection.ExecuteAsync(new CommandDefinition("PRAGMA wal_checkpoint(TRUNCATE);",
            cancellationToken: cancellationToken));
        return false;
    }
}

/// <summary>
///     Splits rows holding more text than the embedding window into in-budget pieces (WP3 step 4).
///     Once ever: it heals a defect the write paths no longer create, so a second pass would find
///     nothing and cost a full-table tokenize to discover that. Renamed to "-v2" when the routing
///     rule gained per-file-type chunkers, so every bank still runs it once more under the new rule.
/// </summary>
public sealed class ChunkBackfillJob(
    IEntryKindClassifier entryTypeClassifier,
    IFileTypeMatcher fileTypeMatcher,
    IMarkdownChunker chunker,
    IPlainTextChunker fallbackChunker,
    TimeProvider timeProvider,
    IEmbeddingService embeddingService) : IMaintenanceJob
{
    public const string JobName = "chunk-backfill-v2";

    public string Name => JobName;

    public string DisplayName => "re-chunk entries larger than the embedding window";

    public TimeSpan? Interval => null;

    public bool NeedsEmbeddingLaneClosed => true;

    public async ValueTask<bool> RunAsync(SqliteConnection connection, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);
        var report = await new ChunkBackfill(entryTypeClassifier, fileTypeMatcher, chunker, fallbackChunker, timeProvider, embeddingService)
            .RunAsync(connection, false, cancellationToken);
        // Only a backfill that actually replaced rows leaves anything to embed.
        return report.RowsReplaced > 0;
    }
}

/// <summary>
///     Deletes `metrics` rows past the retention window
///     (docs/plans/2026-08-15-performance-metrics-implementation.md, WP4). Retention is best-effort:
///     the window bounds growth, it does not guarantee a ceiling — holding more than it is within
///     contract. Re-cast from the plan's original inline-purge shape onto ADR-0070's job list, the
///     same generalisation <see cref="VacuumJob" /> underwent.
/// </summary>
public sealed class MetricsRetentionJob(TimeProvider timeProvider) : IMaintenanceJob
{
    public const string JobName = "metrics-retention";

    public string Name => JobName;

    public string DisplayName => "purge metrics rows past the retention window";

    public TimeSpan? Interval => MaintenanceJobDefaults.MetricsRetentionInterval;

    public async ValueTask<bool> RunAsync(SqliteConnection connection, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);
        var days = await ReadRetentionDaysAsync(connection, cancellationToken);
        var cutoff = timeProvider.GetUtcNow().AddDays(-days).ToUnixTimeSeconds();
        await connection.ExecuteAsync(new CommandDefinition(
            "DELETE FROM metrics WHERE recorded_at < @cutoff",
            new { cutoff }, cancellationToken: cancellationToken));
        // A reaper only deletes; it never leaves a row needing an embedding.
        return false;
    }

    private static async Task<int> ReadRetentionDaysAsync(SqliteConnection connection,
        CancellationToken cancellationToken)
    {
        var raw = await connection.ReadSettingAsync(MetricsConfigKeys.RetentionDaysGlobal, cancellationToken);
        return MetricsConfigKeys.ParseRetentionDays(raw);
    }
}

/// <summary>
///     Runs the log retention service on a schedule. It rolls up expired or excess rows before deletion.
/// </summary>
public sealed partial class LogRetentionJob(ILogRetentionService retention, ILogger<LogRetentionJob> logger) : IMaintenanceJob
{
    public const string JobName = "log-retention";

    /// <summary>The retention pass this job runs: the container's, the same one `logs prune` calls.</summary>
    internal ILogRetentionService Retention => retention;

    public string Name => JobName;

    public string DisplayName => "roll up and delete log rows past their windows";

    public TimeSpan? Interval => MaintenanceJobDefaults.LogRetentionInterval;

    public async ValueTask<bool> RunAsync(SqliteConnection connection, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);
        var report = await retention.PruneAsync(connection, cancellationToken);
        Log.Pruned(logger, report.LiveRowsDeleted, report.AggregateRowsWritten, report.AggregatesPruned);
        if (report.OverflowRows > 0)
        {
            // Overflow is what the table held beyond the ceiling, so their sum is the count before the pass.
            Log.CeilingEnforced(logger, report.MaxRows + report.OverflowRows, report.MaxRows, report.OverflowRows);
        }

        // A reaper only deletes; it never leaves a row needing an embedding.
        return false;
    }

    private static partial class Log
    {
        [LoggerMessage(EventId = 980, Level = LogLevel.Information,
            Message = "Log retention rolled {LiveRows} live rows into {AggregateRows} aggregate rows and pruned {PrunedAggregates} expired aggregate rows")]
        public static partial void Pruned(ILogger logger, int liveRows, int aggregateRows, int prunedAggregates);

        [LoggerMessage(EventId = 981, Level = LogLevel.Warning,
            Message = "log_entries held {LiveRows} rows, over its {MaxRows}-row ceiling: the {Overflow} oldest were rolled up and deleted")]
        public static partial void CeilingEnforced(ILogger logger, int liveRows, int maxRows, int overflow);
    }
}
