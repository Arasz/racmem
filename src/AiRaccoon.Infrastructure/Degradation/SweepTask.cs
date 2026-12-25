using AiRaccoon.Core.Access;
using AiRaccoon.Core.Degradation;
using AiRaccoon.Core.EventPump;
using AiRaccoon.Core.Memory;
using AiRaccoon.Core.Metrics;
using AiRaccoon.Core.Observability;
using AiRaccoon.Infrastructure.Execution;
using AiRaccoon.Infrastructure.Maintenance;
using Microsoft.Extensions.Logging;

namespace AiRaccoon.Infrastructure.Degradation;

/// <summary>
///     The reaper: on its cadence it sweeps, one project per turn, every project's committed entries against the stored
///     rating threshold and deletes the expired ones (see docs/work/records/wip/features-agent-memory/spec-issue-1.md, FR-MEM-1.15).
/// </summary>
public sealed partial class SweepTask(
    IMemoryStore store,
    ISweepService sweeper,
    IEventPump<SweepRequest> pump,
    TimeProvider timeProvider,
    IMeasurementRecorder recorder,
    IOperationTelemetry telemetry,
    ILogger<SweepTask> logger)
    : ILaneTurn, IDisposable
{
    /// <summary>Never a setting: a dry-run knob would turn the reaper into a no-op. The kill switch is sweep.enabled.</summary>
    private const bool DryRun = false;

    internal const string OperationName = "sweep.reaper";

    private PerProjectPass<SweepPass>? _perProject;

    private PerProjectPass<SweepPass> Passes => _perProject ??= new PerProjectPass<SweepPass>(telemetry, OperationName,
        OpenPassAsync, SweepProjectAsync, Complete);

    /// <summary>Reports a pass that shutdown left open.</summary>
    public void Dispose() => _perProject?.Dispose();

    public ILaneTopic CreateTopic() => new LaneTopic<SweepRequest>("sweep", pump,
        (_, cancellationToken) => RunAsync(cancellationToken), TimeSpan.FromMinutes(1), timeProvider, recorder, logger);

    public ICadenceTrigger CreateTrigger() => new CadenceTrigger<SweepRequest>(pump, new SweepRequest(),
        cancellationToken => new ValueTask<TimeSpan>(ReadIntervalSafeAsync(cancellationToken)), timeProvider, logger);

    /// <summary>Runs one turn, one project, and queues the next one; a failed turn ends the pass until the next tick.</summary>
    public async Task RunAsync(CancellationToken cancellationToken)
    {
        try
        {
            await Passes.RunTurnAsync(cancellationToken);
            if (Passes.HasMore)
            {
                pump.TryEnqueue(new SweepRequest());
            }
        }
        catch (Exception ex) when (!cancellationToken.IsCancellationRequested)
        {
            Log.RunFailed(logger, ex);
        }
    }

    /// <summary>One whole pass, turn after turn. Test seam.</summary>
    internal Task RunOnceAsync(CancellationToken cancellationToken) => Passes.RunAllAsync(cancellationToken);

    /// <summary>Sweeps one project and returns 1 when it threw.</summary>
    private async Task<int> SweepProjectAsync(string projectId, SweepPass pass, CancellationToken cancellationToken)
    {
        var failures = 0;
        try
        {
            // Read in every turn: a pass stays open across other work, and the user can turn the sweep off in it.
            if (!SweepConfigKeys.ParseEnabled(
                    await store.GetSettingAsync(SweepConfigKeys.EnabledGlobal, cancellationToken)))
            {
                Log.Skipped(logger);
                return 0;
            }

            // Read the threshold directly: it is a bank-global setting (ForgettingPolicyService's
            // per-project Destructive gate exists for the caller's *consent to change it*, not for
            // reading it) and a timer has no caller to gate in the first place.
            var threshold = SweepThreshold.Parse(
                await store.GetSettingAsync(SweepThreshold.SettingKey, cancellationToken));

            // H6: the same Destructive requirement trigger_maintenance action=memory_cleanup enforces at the MCP boundary
            // (full mode only) applies here — a project that has not consented to destructive
            // operations does not lose that consent just because the caller is a timer.
            var mode = await ResolveModeAsync(projectId, cancellationToken);
            if (mode != AccessMode.Full)
            {
                Log.SkippedMode(logger, projectId, mode);
            }
            else
            {
                var outcome = await sweeper.SweepAsync(projectId, threshold, DryRun, cancellationToken);
                pass.Deleted += LogDeletions(projectId, outcome);
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            Log.ProjectFailed(logger, projectId, ex);
            failures++;
        }

        return failures;
    }

    private void Complete(IOperationScope scope, int projects, SweepPass pass)
    {
        if (pass.Deleted > 0)
        {
            // A pass that deleted user data is always worth reading, unlike an empty pass
            // (WP13 span-volume fix): NoteWork only fires here, never unconditionally.
            scope.NoteWork();
            scope.Tag("deleted", pass.Deleted.ToString());
        }

        Log.RunCompleted(logger, projects, pass.Deleted);
    }

    /// <summary>The project list, read once per pass; null when the sweep is off or there is no project.</summary>
    private async Task<PassPlan<SweepPass>?> OpenPassAsync(IOperationScope scope,
        CancellationToken cancellationToken)
    {
        var enabled = SweepConfigKeys.ParseEnabled(
            await store.GetSettingAsync(SweepConfigKeys.EnabledGlobal, cancellationToken));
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

        return new PassPlan<SweepPass>(projects, new SweepPass());
    }

    /// <summary>
    ///     Resolves one project's effective access mode: per-project setting, else global
    ///     default, else rw (mirrors AiRaccoon.Access.MemoryAccessGuard.ResolveAsync's rule via the
    ///     same Core policy, without a project reference back to the host layer — clean layering).
    ///     The per-project lookup also mirrors MemoryAccessGuard.ResolveAsync's legacy-key fallback
    ///     (MemoryAccessGuard.cs:23-26): the canonical key folds the id unconditionally, so an
    ///     unmigrated bank's exemption stored under the unfolded spelling would otherwise miss and
    ///     fail open to the global mode.
    ///     Never throws for an unparsable value; propagates a genuine store failure to the caller's
    ///     per-project catch, which counts it as this project's failure rather than aborting the pass.
    /// </summary>
    private async Task<AccessMode> ResolveModeAsync(string projectId, CancellationToken cancellationToken)
    {
        var perProjectRaw = await store
            .GetSettingAsync(AccessModePolicy.ProjectSettingKey(projectId), cancellationToken);
        if (perProjectRaw is null)
        {
            perProjectRaw = await store
                .GetSettingAsync(AccessModePolicy.LegacyProjectSettingKey(projectId), cancellationToken);
        }

        if (AccessModePolicy.Parse(perProjectRaw) is { } perProject)
        {
            return perProject;
        }

        var globalRaw = await store.GetSettingAsync(AccessModePolicy.GlobalSettingKey, cancellationToken);
        return AccessModePolicy.Resolve(AccessModePolicy.Parse(globalRaw), null);
    }

    /// <summary>Names every deleted hash and its rating — never the entry value — and returns the count.</summary>
    private int LogDeletions(string projectId, SweepOutcome outcome)
    {
        var deleted = outcome.DeletedHashes.ToHashSet(StringComparer.Ordinal);
        foreach (var candidate in outcome.Candidates.Where(c => deleted.Contains(c.Hash)))
        {
            Log.Deleted(logger, projectId, candidate.Hash, candidate.Rating, candidate.AgeDays);
        }

        return deleted.Count;
    }

    /// <summary>Interval from settings with a default fallback: a store failure must not kill the loop.</summary>
    private Task<TimeSpan> ReadIntervalSafeAsync(CancellationToken cancellationToken) =>
        BackgroundLoop.ReadOrFallbackAsync(async ct => TimeSpan.FromHours(SweepConfigKeys.ParseIntervalHours(
                await store.GetSettingAsync(SweepConfigKeys.IntervalHoursGlobal, ct))),
            TimeSpan.FromHours(SweepConfigKeys.DefaultIntervalHours), ex => Log.IntervalReadFailed(logger, ex),
            cancellationToken);

    private sealed class SweepPass
    {
        public int Deleted { get; set; }
    }

    private static partial class Log
    {
        [LoggerMessage(EventId = 530, Level = LogLevel.Debug, Message = "Sweep disabled; skipping")]
        public static partial void Skipped(ILogger logger);

        [LoggerMessage(EventId = 531, Level = LogLevel.Debug, Message = "No projects in the bank; skipping")]
        public static partial void NoProjects(ILogger logger);

        /// <summary>Hash, rating and age only — never the entry value, which the reaper has just destroyed.</summary>
        [LoggerMessage(EventId = 532, Level = LogLevel.Information,
            Message = "Swept {Hash} from {ProjectId} (rating {Rating}, age {AgeDays} days)")]
        public static partial void Deleted(ILogger logger, string projectId, string hash, double rating,
            double ageDays);

        [LoggerMessage(EventId = 533, Level = LogLevel.Warning, Message = "Sweep pass failed for {ProjectId}")]
        public static partial void ProjectFailed(ILogger logger, string projectId, Exception exception);

        [LoggerMessage(EventId = 534, Level = LogLevel.Information,
            Message = "Sweep pass complete: {Projects} projects, {Deleted} entries deleted")]
        public static partial void RunCompleted(ILogger logger, int projects, int deleted);

        [LoggerMessage(EventId = 535, Level = LogLevel.Error, Message = "Sweep run failed")]
        public static partial void RunFailed(ILogger logger, Exception exception);

        [LoggerMessage(EventId = 536, Level = LogLevel.Warning,
            Message = "Sweep interval read failed; falling back to the default")]
        public static partial void IntervalReadFailed(ILogger logger, Exception exception);

        /// <summary>H6: a project outside full access mode is skipped, not reaped.</summary>
        [LoggerMessage(EventId = 537, Level = LogLevel.Debug,
            Message = "Sweep skipped {ProjectId}: access mode {Mode} has not consented to destructive sweeps")]
        public static partial void SkippedMode(ILogger logger, string projectId, AccessMode mode);
    }
}
