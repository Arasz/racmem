using AiRaccoon.Core.Memory;
using AiRaccoon.Core.Observability;
using AiRaccoon.Core.Watch;
using AiRaccoon.Infrastructure.Maintenance;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace AiRaccoon.Infrastructure.Watch;

/// <summary>
///     Background re-watch loop: on a poll, load registrations; disabled projects keep their
///     registrations but start no checking (docs/plans/file-watcher-implementation.md §10 decision 3);
///     enabled ones get a watcher + catch-up scan; removed or disabled-flipped ones stop it.
/// </summary>
public sealed partial class WatchHostedService : BackgroundService
{
    /// <summary>Span name and `operation` tag of one reconcile pass.</summary>
    internal const string OperationName = "watch.reconcile";

    private readonly HashSet<WatchKey> _active = [];
    private readonly Lock _activeGate = new();
    private readonly WatchCatchUp _catchUp;
    private readonly WatchEventSource _eventSource;
    private readonly HashSet<WatchKey> _heldRescans = [];
    private readonly ILogger<WatchHostedService> _logger;
    private readonly IMemoryStore _memory;
    private readonly WatchPipeline _pipeline;
    private readonly Dictionary<WatchKey, Recovery> _recovering = [];
    private WatchKey? _starting;
    private string? _startError;
    private readonly WatchReconcileSignal _reconcileSignal;
    private readonly HashSet<WatchKey> _registered = [];
    private readonly IWatchStore _store;
    private readonly IOperationTelemetry _telemetry;
    private readonly TimeProvider _timeProvider;
    private DateTimeOffset? _nextHealAt;
    private CancellationToken _stopping;

    public WatchHostedService(IMemoryStore memory, IWatchStore store, WatchPipeline pipeline,
        WatchEventSource eventSource, WatchCatchUp catchUp, TimeProvider timeProvider,
        IOperationTelemetry telemetry, ILogger<WatchHostedService> logger, WatchReconcileSignal reconcileSignal)
    {
        _reconcileSignal = reconcileSignal;
        _memory = memory;
        _store = store;
        _pipeline = pipeline;
        _eventSource = eventSource;
        _catchUp = catchUp;
        _timeProvider = timeProvider;
        _telemetry = telemetry;
        _logger = logger;
        // The one removal choke point (docs/plans/2026-08-07-watch-scan-runaway-fix.md D-1): every
        // removal drops the key here instantly, so a remove-then-re-add never reads as continuously active.
        _pipeline.Unregistered += OnWatchUnregistered;
        _pipeline.Recovered += OnWatchRecovered;
        _eventSource.Overflowed += OnWatchOverflowed;
        _eventSource.Failed += OnWatcherFailed;
    }

    /// <summary>
    ///     How long the loop sleeps between passes. A watch change made in this process wakes it at once,
    ///     so this bounds only a change another process made — never how fast an event drains.
    /// </summary>
    public static TimeSpan PollInterval { get; } = TimeSpan.FromSeconds(10);

    /// <summary>The wait before each retry of a lost watcher.</summary>
    public static TimeSpan RecoveryInterval { get; } = TimeSpan.FromMinutes(5);

    /// <summary>
    ///     How often every enabled, non-stopped watch gets a changed-files scan, so a change whose
    ///     event never arrived heals without a restart. One pruned walk of the owner's roots costs about 0.1 CPU-s.
    /// </summary>
    public static TimeSpan HealInterval { get; } = TimeSpan.FromMinutes(5);

    private const int RecoveryAttempts = 3;
    private const string MissingPath = "watch path does not exist";
    private const string StartFailed = "watcher could not be started";

    private readonly record struct Recovery(int FailedAttempts, DateTimeOffset NextAttemptAt);

    private void OnWatcherFailed(string projectId, string path, string reason)
    {
        var key = new WatchKey(projectId, path);
        lock (_activeGate)
        {
            if (!_active.Contains(key))
            {
                // Raised while the pass is still starting this watcher: the pass counts it as a failed start.
                if (_starting == key)
                {
                    _startError = reason;
                }

                return;
            }
        }

        LoseWatcher(key, reason, _stopping);
    }

    /// <summary>
    ///     Stops the watcher, reports the watch as lost and schedules the first retry. The queued
    ///     changed-files scan deletes the entries of files that are gone.
    /// </summary>
    private void LoseWatcher(WatchKey key, string reason, CancellationToken cancellationToken)
    {
        _eventSource.Stop(key.ProjectId, key.Path);
        // One lock for the check and the writes: a watch unregistered or already lost is left alone.
        lock (_activeGate)
        {
            if (!_registered.Contains(key) || _recovering.ContainsKey(key) && !_active.Contains(key))
            {
                return;
            }

            _active.Remove(key);
            _heldRescans.Remove(key);
            _recovering[key] = new Recovery(0, _timeProvider.GetUtcNow() + RecoveryInterval);
            _pipeline.MarkWatcherLost(key.ProjectId, key.Path, reason);
        }

        Log.WatcherLost(_logger, key.ProjectId, key.Path, reason);
        _catchUp.EnqueueChangedFiles(key.ProjectId, key.Path, cancellationToken);
    }

    private static bool PathExists(string path) => Directory.Exists(path) || File.Exists(path);

    private void OnWatchRecovered(string projectId, string path)
    {
        Log.RecoveredScanQueued(_logger, projectId, path);
        _catchUp.EnqueueChangedFiles(projectId, path, _stopping);
    }

    private void OnWatchOverflowed(string projectId, string path)
    {
        var key = new WatchKey(projectId, path);
        if (!CanRescan(key))
        {
            return;
        }

        if (_catchUp.IsScanning(projectId, path))
        {
            lock (_activeGate)
            {
                _heldRescans.Add(key);
            }

            return;
        }

        _catchUp.EnqueueChangedFiles(projectId, path, _stopping);
    }

    private bool CanRescan(WatchKey key)
    {
        lock (_activeGate)
        {
            if (!_active.Contains(key))
            {
                return false;
            }
        }

        return !_pipeline.IsStopped(key.ProjectId, key.Path);
    }

    /// <summary>
    ///     Queues the rescans held behind a running scan, which may already have passed the lost change.
    ///     One whose watch went inactive or stopped meanwhile is dropped.
    /// </summary>
    private void DrainHeldRescans(IOperationScope pass, CancellationToken cancellationToken)
    {
        WatchKey[] held;
        lock (_activeGate)
        {
            held = [.. _heldRescans];
        }

        foreach (var key in held)
        {
            if (_catchUp.IsScanning(key.ProjectId, key.Path))
            {
                continue;
            }

            lock (_activeGate)
            {
                _heldRescans.Remove(key);
            }

            if (CanRescan(key))
            {
                pass.NoteWork();
                _catchUp.EnqueueChangedFiles(key.ProjectId, key.Path, cancellationToken);
            }
        }
    }

    private void OnWatchUnregistered(string projectId, string path)
    {
        // The key leaves _registered here, so the stale-registration sweep never sees it: stop its watcher now.
        _eventSource.Stop(projectId, path);
        lock (_activeGate)
        {
            _active.Remove(new WatchKey(projectId, path));
            _registered.Remove(new WatchKey(projectId, path));
            _heldRescans.Remove(new WatchKey(projectId, path));
            _recovering.Remove(new WatchKey(projectId, path));
            _pipeline.MarkWatcherRunning(projectId, path);
        }
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        _stopping = stoppingToken;
        // The 1s digest tick is a second loop beside reconciliation: without it, events
        // enqueue into the channel but nothing drains them in production.
        var pipelineLoop = _pipeline.RunAsync(stoppingToken);

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                await ReconcileAsync(stoppingToken);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                Log.ReconcileError(_logger, ex);
            }

            try
            {
                await WaitForNextPassAsync(stoppingToken);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
        }

        await pipelineLoop;
    }

    /// <summary>Waits for <see cref="PollInterval" /> on the time provider or for a wake request, whichever comes first.</summary>
    private async Task WaitForNextPassAsync(CancellationToken stoppingToken)
    {
        using var wake = CancellationTokenSource.CreateLinkedTokenSource(stoppingToken);
        var delay = Task.Delay(PollInterval, _timeProvider, wake.Token);
        var requested = _reconcileSignal.WaitAsync(wake.Token).AsTask();
        await Task.WhenAny(delay, requested);
        await wake.CancelAsync();
        try
        {
            await Task.WhenAll(delay, requested);
        }
        catch (OperationCanceledException) when (!stoppingToken.IsCancellationRequested)
        {
            // The loser of the race was cancelled above.
        }
    }

    public override async Task StopAsync(CancellationToken cancellationToken)
    {
        // Must run before the poll loop is considered stopped: without it, a scan enqueued by the
        // last reconcile keeps walking the tree and enqueueing into a pipeline nothing drains.
        _catchUp.CancelAllScans();
        _eventSource.StopAll();
        lock (_activeGate)
        {
            _active.Clear();
            _registered.Clear();
            _heldRescans.Clear();
            _recovering.Clear();
        }

        await base.StopAsync(cancellationToken);
    }

    /// <summary>
    ///     One reconcile pass: every registration gets pipeline runtime state; enabled ones get a
    ///     watcher + catch-up scan on first sight; removed/disabled ones drop their watcher.
    /// </summary>
    internal async Task ReconcileAsync(CancellationToken cancellationToken = default) => await _telemetry.RunPassAsync(OperationName, ReconcilePassAsync, cancellationToken);

    private async Task ReconcilePassAsync(IOperationScope pass, CancellationToken cancellationToken)
    {
        var registrations = await _store.ListWatchesAsync(cancellationToken);
        pass.Tag("registrations", registrations.Count.ToString());
        var seen = new HashSet<WatchKey>();
        int? bufferSize = null;
        foreach (var registration in registrations)
        {
            var key = new WatchKey(registration.ProjectId, registration.Path);
            seen.Add(key);
            _pipeline.RegisterWatch(registration.ProjectId, registration.Path);
            lock (_activeGate)
            {
                _registered.Add(key);
            }

            if (!await IsEnabledAsync(registration.ProjectId, cancellationToken))
            {
                bool wasActive;
                lock (_activeGate)
                {
                    wasActive = _active.Remove(key);
                    _recovering.Remove(key);
                }

                _pipeline.MarkWatcherRunning(registration.ProjectId, registration.Path);

                if (wasActive)
                {
                    _eventSource.Stop(registration.ProjectId, registration.Path);
                    pass.NoteWork();
                }

                continue;
            }

            bool active, recovering;
            Recovery recovery;
            lock (_activeGate)
            {
                active = _active.Contains(key);
                recovering = _recovering.TryGetValue(key, out recovery);
            }

            if (active)
            {
                if (!PathExists(registration.Path))
                {
                    pass.NoteWork();
                    LoseWatcher(key, MissingPath, cancellationToken);
                }

                continue;
            }

            if (recovering && _timeProvider.GetUtcNow() < recovery.NextAttemptAt)
            {
                continue;
            }

            pass.NoteWork();
            var exists = PathExists(registration.Path);
            string? startError = null;
            var running = false;
            if (exists)
            {
                bufferSize ??= await ReadBufferSizeAsync(cancellationToken);
                lock (_activeGate)
                {
                    _starting = key;
                    _startError = null;
                }

                _eventSource.Start(registration.ProjectId, registration.Path, bufferSize.Value);
                lock (_activeGate)
                {
                    _starting = null;
                    startError = _startError;
                    running = startError is null && _eventSource.IsWatching(registration.ProjectId, registration.Path);
                    if (running)
                    {
                        _active.Add(key);
                        _recovering.Remove(key);
                        // Under the same lock: a later failure must not have its marker cleared.
                        _pipeline.MarkWatcherRunning(registration.ProjectId, registration.Path);
                    }
                }
            }

            if (running)
            {
                if (registration.LastChangeTs == 0)
                {
                    _catchUp.EnqueueInitialScan(registration.ProjectId, registration.Path, cancellationToken);
                }
                else
                {
                    _catchUp.EnqueueChangedFiles(registration.ProjectId, registration.Path, cancellationToken);
                }
            }
            else if (!recovering)
            {
                LoseWatcher(key, startError ?? (exists ? StartFailed : MissingPath), cancellationToken);
            }
            else if (recovery.FailedAttempts + 1 < RecoveryAttempts)
            {
                _eventSource.Stop(registration.ProjectId, registration.Path);
                lock (_activeGate)
                {
                    _recovering[key] = new Recovery(recovery.FailedAttempts + 1,
                        _timeProvider.GetUtcNow() + RecoveryInterval);
                }

                // The scan guard drops a request made while a scan runs, so ask again before removal.
                _catchUp.EnqueueChangedFiles(registration.ProjectId, registration.Path, cancellationToken);
            }
            else
            {
                Log.WatchRecoveryExhausted(_logger, RecoveryAttempts, registration.ProjectId, registration.Path);
                await _store.RemoveWatchAsync(registration.ProjectId, registration.Path, cancellationToken);
                _pipeline.UnregisterWatch(registration.ProjectId, registration.Path);
            }
        }

        WatchKey[] stale;
        lock (_activeGate)
        {
            stale = [.. _registered.Where(k => !seen.Contains(k))];
        }

        DrainHeldRescans(pass, cancellationToken);
        HealIfDue(pass, cancellationToken);

        foreach (var s in stale)
        {
            pass.NoteWork();
            _eventSource.Stop(s.ProjectId, s.Path);
            // Raises WatchPipeline.Unregistered — the same removal choke point (D-1,
            // docs/plans/2026-08-07-watch-scan-runaway-fix.md) OnWatchUnregistered also handles.
            _pipeline.UnregisterWatch(s.ProjectId, s.Path);
            Log.StaleRegistrationUnregistered(_logger, s.ProjectId, s.Path);
        }
    }

    /// <summary>
    ///     Once per <see cref="HealInterval" />, queues a changed-files scan for every active watch that
    ///     has not stopped. The scan guard joins a scan already running instead of starting another.
    /// </summary>
    private void HealIfDue(IOperationScope pass, CancellationToken cancellationToken)
    {
        var now = _timeProvider.GetUtcNow();
        if (_nextHealAt is null)
        {
            _nextHealAt = now + HealInterval;
            return;
        }

        if (now < _nextHealAt)
        {
            return;
        }

        _nextHealAt = now + HealInterval;
        WatchKey[] active;
        lock (_activeGate)
        {
            active = [.. _active];
        }

        var queued = 0;
        foreach (var key in active.Where(k => !_pipeline.IsStopped(k.ProjectId, k.Path)))
        {
            _catchUp.EnqueueChangedFiles(key.ProjectId, key.Path, cancellationToken);
            queued++;
        }

        if (queued > 0)
        {
            pass.NoteWork();
            Log.HealScansQueued(_logger, queued);
        }
    }

    /// <summary>The configured buffer size, or the default when the bank cannot be read; a watch must start either way.</summary>
    private async Task<int> ReadBufferSizeAsync(CancellationToken cancellationToken)
    {
        try
        {
            return WatchBuffer.Resolve(await _memory.GetSettingAsync(WatchConfigKeys.BufferSizeGlobal, cancellationToken));
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            Log.BufferSettingUnreadable(_logger, ex);
            return WatchBuffer.Default;
        }
    }

    private async Task<bool> IsEnabledAsync(string projectId, CancellationToken cancellationToken)
    {
        var values = new Dictionary<string, string?>(StringComparer.Ordinal);
        foreach (var key in new[] { WatchConfigKeys.EnabledProject(projectId), WatchConfigKeys.EnabledGlobal })
        {
            values[key] = await _memory.GetSettingAsync(key, cancellationToken);
        }

        return WatchConfig.Resolve(projectId, key => values.GetValueOrDefault(key)).Enabled;
    }

    private static partial class Log
    {
        [LoggerMessage(EventId = 320, Level = LogLevel.Warning, Message = "Watch re-watch reconcile pass failed")]
        public static partial void ReconcileError(ILogger logger, Exception exception);

        [LoggerMessage(EventId = 321, Level = LogLevel.Information,
            Message = "Stale watch registration for project {ProjectId} at {Path} unregistered from the pipeline")]
        public static partial void StaleRegistrationUnregistered(ILogger logger, string projectId, string path);

        [LoggerMessage(EventId = 322, Level = LogLevel.Debug,
            Message = "Watch heal queued a changed-files scan for {Count} watches")]
        public static partial void HealScansQueued(ILogger logger, int count);

        [LoggerMessage(EventId = 324, Level = LogLevel.Warning,
            Message = "Watch buffer-size setting could not be read; starting the watcher with the default size")]
        public static partial void BufferSettingUnreadable(ILogger logger, Exception exception);

        [LoggerMessage(EventId = 325, Level = LogLevel.Warning,
            Message = "Watch for project {ProjectId} at {Path} has no watcher: {Reason}; retrying")]
        public static partial void WatcherLost(ILogger logger, string projectId, string path, string reason);

        [LoggerMessage(EventId = 326, Level = LogLevel.Warning,
            Message = "Watch recovery failed after {Attempts} attempts; watch {ProjectId} at {Path} will be removed")]
        public static partial void WatchRecoveryExhausted(ILogger logger, int attempts, string projectId, string path);

        [LoggerMessage(EventId = 323, Level = LogLevel.Information,
            Message = "Watch for project {ProjectId} at {Path} digested again after a failure; scanning it for changed files")]
        public static partial void RecoveredScanQueued(ILogger logger, string projectId, string path);
    }
}
