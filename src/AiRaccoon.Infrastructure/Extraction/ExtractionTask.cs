using AiRaccoon.Core.EventPump;
using AiRaccoon.Core.Memory;
using AiRaccoon.Core.Metrics;
using AiRaccoon.Core.Observability;
using AiRaccoon.Infrastructure.Execution;
using AiRaccoon.Infrastructure.Maintenance;
using AiRaccoon.Infrastructure.Sqlite;
using Microsoft.Extensions.Logging;

namespace AiRaccoon.Infrastructure.Extraction;

/// <summary>
///     Shared extraction on the background scheduler: while enabled, a pass proposes or promotes each project's
///     committed memories to the shared tier, one project per turn (dedup, idempotent, never delete).
///     Off by default, settings-driven, and best-effort per project.
/// </summary>
public sealed partial class ExtractionTask(
    IMemoryStore store,
    ISharedExtractionRunner extraction,
    IPromotionQueue queue,
    IEventPump<ExtractionRequest> pump,
    TimeProvider timeProvider,
    IMeasurementRecorder recorder,
    IOperationTelemetry telemetry,
    ILogger<ExtractionTask> logger)
    : ILaneTurn, IDisposable
{
    /// <summary>Span name and `operation` tag of one extraction pass.</summary>
    internal const string OperationName = "extraction.pass";

    private PerProjectPass<ExtractionPass>? _perProject;

    private PerProjectPass<ExtractionPass> Passes => _perProject ??= new PerProjectPass<ExtractionPass>(telemetry,
        OperationName, OpenPassAsync, ExtractNextProjectAsync, Complete);

    /// <summary>Reports a pass that shutdown left open.</summary>
    public void Dispose() => _perProject?.Dispose();

    public ILaneTopic CreateTopic() => new LaneTopic<ExtractionRequest>("extraction", pump,
        (_, cancellationToken) => RunAsync(cancellationToken), TimeSpan.FromMinutes(5), timeProvider, recorder, logger);

    public ICadenceTrigger CreateTrigger() => new CadenceTrigger<ExtractionRequest>(pump, new ExtractionRequest(),
        cancellationToken => new ValueTask<TimeSpan>(ReadIntervalSafeAsync(cancellationToken)), timeProvider, logger);

    /// <summary>Runs one turn, one project, and queues the next one; a failed turn ends the pass until the next tick.</summary>
    public async Task RunAsync(CancellationToken cancellationToken)
    {
        try
        {
            await Passes.RunTurnAsync(cancellationToken);
            if (Passes.HasMore)
            {
                pump.TryEnqueue(new ExtractionRequest());
            }
        }
        catch (Exception ex) when (!cancellationToken.IsCancellationRequested)
        {
            OnPassFailed(ex);
        }
    }

    /// <summary>Interval from settings with a default fallback: a store failure must not kill the loop.</summary>
    private Task<TimeSpan> ReadIntervalSafeAsync(CancellationToken cancellationToken) =>
        BackgroundLoop.ReadOrFallbackAsync(ReadStoredIntervalAsync,
            TimeSpan.FromMinutes(ExtractionConfigKeys.DefaultIntervalMinutes), OnIntervalReadFailed,
            cancellationToken);

    // Transient contention: one line, no stack trace, and the loop retries on the next tick.
    private void OnPassFailed(Exception ex)
    {
        if (ex.IsBankBusy())
        {
            Log.RunDeferred(logger);
        }
        else
        {
            Log.RunFailed(logger, ex);
        }
    }

    private void OnIntervalReadFailed(Exception ex)
    {
        if (ex.IsBankBusy())
        {
            Log.IntervalReadDeferred(logger);
        }
        else
        {
            Log.IntervalReadFailed(logger, ex);
        }
    }

    /// <summary>One whole pass, turn after turn. Test seam.</summary>
    internal Task RunOnceAsync(CancellationToken cancellationToken) => Passes.RunAllAsync(cancellationToken);

    /// <summary>
    ///     Proposes or promotes for one project and returns 1 when it threw (H8): the telemetry uses the count to
    ///     decide Succeeded vs PartiallyFailed.
    /// </summary>
    private async Task<int> ExtractNextProjectAsync(string projectId, ExtractionPass pass,
        CancellationToken cancellationToken)
    {
        try
        {
            pass.Promoted += await ExtractProjectAsync(pass, projectId, cancellationToken);
            return 0;
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw; // shutdown: no per-project failure noise, no doomed round-trips (S5)
        }
        catch (Exception ex) when (ex.IsBankBusy())
        {
            // The project is deferred to the next pass (WP12 convoy), not failed with a stack trace.
            Log.ProjectDeferred(logger, projectId);
            return 1;
        }
        catch (Exception ex)
        {
            Log.ProjectFailed(logger, projectId, ex);
            return 1;
        }
    }

    private void Complete(IOperationScope scope, int projects, ExtractionPass pass)
    {
        scope.Tag("projects", projects.ToString());
        scope.Tag("promoted", pass.Promoted.ToString());
        // "failures" is tagged by PartiallyFailed (the telemetry), not here — one place sets it.
        Log.RunCompleted(logger, projects, pass.Promoted);
    }

    /// <summary>Proposes or promotes one project and returns how many memories it shared.</summary>
    private async Task<int> ExtractProjectAsync(ExtractionPass pass, string projectId, CancellationToken cancellationToken)
    {
        // Read in every turn: a pass stays open across other work, and the user can stop sharing in it.
        if (!ExtractionConfigKeys.ParseEnabled(
                await store.GetSettingAsync(ExtractionConfigKeys.EnabledGlobal, cancellationToken)))
        {
            Log.Skipped(logger);
            return 0;
        }

        var mode = ExtractionConfigKeys.ParseMode(
            await store.GetSettingAsync(ExtractionConfigKeys.ModeGlobal, cancellationToken));
        double? threshold = null;
        if (mode == ExtractMode.Promote)
        {
            // Propose mode ignores the threshold (it stays a full-fidelity review tool). A store
            // failure here fails this project closed: nothing is shared on a
            // pass that could not read its own guard rail.
            threshold = ExtractionConfigKeys.ParseAutoPromoteThreshold(
                await store.GetSettingAsync(ExtractionConfigKeys.AutoPromoteThresholdGlobal, cancellationToken));
        }

        var sharedIndex = pass.SharedIndex;
        var promotedTotal = 0;
        if (mode == ExtractMode.Promote)
        {
            if (threshold.HasValue)
            {
                // Score-gated auto-promote: rank fresh, queue only qualifiers, share them
                // in the same pass. Sub-threshold rows never enter the queue, so no review
                // backlog accumulates; the manual MCP promote path stays unfiltered.
                await extraction.ProposeAsync(projectId, sharedIndex,
                    false, SharedExtractionService.DefaultCandidateLimit, threshold,
                    cancellationToken);
            }

            // Promote-from-queue: the propose tier is the source of truth.
            var outcome = await queue
                .PromoteAsync([projectId], SharedExtractionService.DefaultCandidateLimit, threshold,
                    cancellationToken);
            promotedTotal += outcome.PromotedHashes.Count;
            var candidateCount = outcome.PromotedHashes.Count + outcome.Absorbed
                                                              + outcome.SkippedDuplicates + outcome.Failures.Count;
            Log.Pass(logger, projectId, mode, candidateCount, outcome.PromotedHashes.Count,
                outcome.Absorbed);
            if (outcome.Failures.Count > 0)
            {
                // One summary per batch; the per-failure detail lives in the outcome,
                // and the failure count is metered (ai_raccoon.queue.promote_failures).
                Log.PromoteFailures(logger, projectId, outcome.Failures.Count);
            }

            return promotedTotal;
        }

        var candidates = await extraction.ProposeAsync(projectId, sharedIndex,
            false, SharedExtractionService.DefaultCandidateLimit,
            cancellationToken: cancellationToken);

        // Per-pass summary only; candidate counts are metered, not logged per row.
        Log.Pass(logger, projectId, mode, candidates.Count, 0, 0);

        return promotedTotal;
    }

    /// <summary>The project list and shared index, read once per pass; null when there is nothing to do.</summary>
    private async Task<PassPlan<ExtractionPass>?> OpenPassAsync(IOperationScope scope,
        CancellationToken cancellationToken)
    {
        // Default 30-minute cadence (WP13 span-volume fix): low-volume enough that spanning every
        // pass costs nothing, so every pass is worth reading rather than distinguishing on candidates.
        scope.NoteWork();
        var enabled = ExtractionConfigKeys.ParseEnabled(
            await store.GetSettingAsync(ExtractionConfigKeys.EnabledGlobal, cancellationToken));
        if (!enabled)
        {
            Log.Skipped(logger);
            return null;
        }

        var projects = await store.GetProjectIdsAsync(cancellationToken);
        if (projects.Count == 0)
        {
            Log.NoProjects(logger);
            return null;
        }

        var sharedIndex = await store.GetSharedIndexAsync(cancellationToken);
        return new PassPlan<ExtractionPass>(projects,
            new ExtractionPass { SharedIndex = sharedIndex });
    }

    private async Task<TimeSpan> ReadStoredIntervalAsync(CancellationToken cancellationToken)
    {
        var minutes = ExtractionConfigKeys.ParseIntervalMinutes(
            await store.GetSettingAsync(ExtractionConfigKeys.IntervalMinutesGlobal, cancellationToken));
        return TimeSpan.FromMinutes(minutes);
    }

    private sealed class ExtractionPass
    {
        public required SharedIndex SharedIndex { get; init; }

        public int Promoted { get; set; }
    }

    private static partial class Log
    {
        [LoggerMessage(EventId = 497, Level = LogLevel.Warning,
            Message = "Extraction interval read deferred: the bank is busy (another writer holds the lock); using the default interval")]
        public static partial void IntervalReadDeferred(ILogger logger);

        [LoggerMessage(EventId = 498, Level = LogLevel.Warning,
            Message = "Extraction pass deferred: the bank is busy (another writer holds the lock)")]
        public static partial void RunDeferred(ILogger logger);

        [LoggerMessage(EventId = 499, Level = LogLevel.Warning,
            Message = "Extraction deferred for {ProjectId}: the bank is busy (another writer holds the lock)")]
        public static partial void ProjectDeferred(ILogger logger, string projectId);

        [LoggerMessage(EventId = 500, Level = LogLevel.Debug, Message = "Shared extraction disabled; skipping")]
        public static partial void Skipped(ILogger logger);

        [LoggerMessage(EventId = 501, Level = LogLevel.Debug, Message = "No projects in the bank; skipping")]
        public static partial void NoProjects(ILogger logger);

        [LoggerMessage(EventId = 502, Level = LogLevel.Debug,
            Message = "Extraction pass for {ProjectId} ({Mode}): {Candidates} claimed, {Promoted} promoted, {Absorbed} absorbed")]
        public static partial void Pass(ILogger logger, string projectId, ExtractMode mode, int candidates,
            int promoted, int absorbed);

        [LoggerMessage(EventId = 503, Level = LogLevel.Warning,
            Message = "Extraction pass failed for {ProjectId}")]
        public static partial void ProjectFailed(ILogger logger, string projectId, Exception exception);

        [LoggerMessage(EventId = 504, Level = LogLevel.Information,
            Message = "Extraction pass complete: {Projects} projects, {Promoted} promoted")]
        public static partial void RunCompleted(ILogger logger, int projects, int promoted);

        [LoggerMessage(EventId = 505, Level = LogLevel.Error, Message = "Extraction run failed")]
        public static partial void RunFailed(ILogger logger, Exception exception);

        [LoggerMessage(EventId = 506, Level = LogLevel.Warning,
            Message = "Extraction interval read failed; falling back to the default")]
        public static partial void IntervalReadFailed(ILogger logger, Exception exception);

        [LoggerMessage(EventId = 508, Level = LogLevel.Warning,
            Message = "Promote for {ProjectId} had {Count} candidate failure(s); details are in the outcome")]
        public static partial void PromoteFailures(ILogger logger, string projectId, int count);
    }
}
