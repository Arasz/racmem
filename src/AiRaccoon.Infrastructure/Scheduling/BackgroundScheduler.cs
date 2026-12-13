using AiRaccoon.Core.Memory;
using AiRaccoon.Core.Metrics;
using AiRaccoon.Core.Observability;
using AiRaccoon.Infrastructure.Maintenance;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace AiRaccoon.Infrastructure.Scheduling;

/// <summary>
///     Owns the clock for every <see cref="IBackgroundTask" />: runs the due ones one at a time, in order.
///     A task is first due one interval after start.
/// </summary>
public sealed partial class BackgroundScheduler(
    IEnumerable<IBackgroundTask> tasks,
    TimeProvider timeProvider,
    IMeasurementRecorder recorder,
    IOperationTelemetry telemetry,
    ILogger<BackgroundScheduler> logger)
    : BackgroundService
{
    internal const string OperationName = "scheduler.turn";

    /// <summary>A timer cannot wait longer than about 49 days, so a longer interval is waited in parts.</summary>
    private static readonly TimeSpan LongestWait = TimeSpan.FromDays(30);

    private static readonly TimeSpan ShortestInterval = TimeSpan.FromSeconds(1);

    /// <summary>Completed each time the scheduler starts to wait; test seam.</summary>
    internal TickSignal Waits { get; } = new();

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var slots = new List<Slot>();
        foreach (var task in tasks.OrderBy(t => t.Order))
        {
            var slot = new Slot(task);
            slot.DueAt = timeProvider.GetUtcNow() + await ReadIntervalAsync(slot, stoppingToken);
            slots.Add(slot);
        }

        while (slots.Count > 0 && !stoppingToken.IsCancellationRequested)
        {
            var delay = slots.Min(s => s.DueAt) - timeProvider.GetUtcNow();
            if (delay > TimeSpan.Zero)
            {
                await ParkAsync(slots, delay < LongestWait ? delay : LongestWait, stoppingToken);
            }

            var now = timeProvider.GetUtcNow();
            foreach (var slot in slots.Where(s => s.DueAt <= now).ToList())
            {
                await RunTurnAsync(slot, stoppingToken);
            }
        }
    }

    /// <summary>Waits for the next due time, or for work a signalled task reports.</summary>
    private async Task ParkAsync(List<Slot> slots, TimeSpan delay, CancellationToken stoppingToken)
    {
        // Cancelled when the park ends, so the losing timer and waits do not pile up.
        using var park = CancellationTokenSource.CreateLinkedTokenSource(stoppingToken);
        var timer = Task.Delay(delay, timeProvider, park.Token);
        var signals = new List<(Slot Slot, Task Work)>();
        foreach (var slot in slots)
        {
            if (slot.Task is ISignalledTask signalled)
            {
                signals.Add((slot, signalled.WaitForWorkAsync(park.Token)));
            }
        }

        Waits.Increment();
        await Task.WhenAny(signals.Select(s => s.Work).Append(timer));
        stoppingToken.ThrowIfCancellationRequested();
        foreach (var (slot, work) in signals)
        {
            if (work.IsCompletedSuccessfully)
            {
                slot.DueAt = timeProvider.GetUtcNow();
            }
        }

        await park.CancelAsync();
    }

    private async Task RunTurnAsync(Slot slot, CancellationToken stoppingToken)
    {
        stoppingToken.ThrowIfCancellationRequested();
        var task = slot.Task;
        var start = timeProvider.GetTimestamp();
        long waiting = 0;
        try
        {
            waiting = await task.RunAsync(stoppingToken);
        }
        catch (Exception ex) when (!stoppingToken.IsCancellationRequested)
        {
            // A task spans its own work; only a turn that failed is worth a span here.
            using var turn = telemetry.Begin(OperationName);
            turn.Tag("task", task.Name);
            turn.NoteWork();
            turn.Failed(ex);
            Log.TaskFailed(logger, task.Name, ex);
        }

        var elapsed = timeProvider.GetElapsedTime(start);
        if (elapsed > task.ExpectedDuration)
        {
            Log.TaskOverran(logger, task.Name, elapsed.TotalSeconds, task.ExpectedDuration.TotalSeconds);
        }

        if (waiting > 0)
        {
            recorder.Record(new Measurement($"{MetricsConfigKeys.SchedulerMetricPrefix}{task.Name}.lag",
                MeasurementKind.Gauge, waiting, "count", timeProvider.GetUtcNow(),
                MetricsConfigKeys.SelfMetricsProjectId));
        }

        // Again at once only while the backlog falls, so a task that cannot progress does not spin.
        if (waiting > 0 && !(waiting >= slot.Waiting))
        {
            slot.Waiting = waiting;
            slot.DueAt = timeProvider.GetUtcNow();
            return;
        }

        slot.Waiting = null;
        slot.DueAt = timeProvider.GetUtcNow() + await ReadIntervalAsync(slot, stoppingToken);
    }

    /// <summary>A failed read keeps the last interval: one task must not stop the others.</summary>
    private async ValueTask<TimeSpan> ReadIntervalAsync(Slot slot, CancellationToken stoppingToken)
    {
        try
        {
            var interval = await slot.Task.ReadIntervalAsync(stoppingToken);
            slot.Interval = interval > ShortestInterval ? interval : ShortestInterval;
        }
        catch (Exception ex) when (!stoppingToken.IsCancellationRequested)
        {
            Log.IntervalReadFailed(logger, slot.Task.Name, ex);
        }

        return slot.Interval;
    }

    private sealed class Slot(IBackgroundTask task)
    {
        public IBackgroundTask Task { get; } = task;

        public DateTimeOffset DueAt { get; set; }

        /// <summary>The last interval read; an hour until a read succeeds.</summary>
        public TimeSpan Interval { get; set; } = TimeSpan.FromHours(1);

        /// <summary>The backlog after the last turn, while the task is being run again at once.</summary>
        public long? Waiting { get; set; }
    }

    private static partial class Log
    {
        [LoggerMessage(EventId = 538, Level = LogLevel.Error, Message = "Background task {Task} failed")]
        public static partial void TaskFailed(ILogger logger, string task, Exception exception);

        [LoggerMessage(EventId = 540, Level = LogLevel.Warning,
            Message = "Background task {Task} interval read failed; keeping the last interval")]
        public static partial void IntervalReadFailed(ILogger logger, string task, Exception exception);

        [LoggerMessage(EventId = 539, Level = LogLevel.Warning,
            Message = "Background task {Task} took {ElapsedSeconds} s, expected {ExpectedSeconds} s")]
        public static partial void TaskOverran(ILogger logger, string task, double elapsedSeconds,
            double expectedSeconds);
    }
}
