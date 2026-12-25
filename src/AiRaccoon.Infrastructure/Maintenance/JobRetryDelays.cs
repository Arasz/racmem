using Microsoft.Extensions.Logging;

namespace AiRaccoon.Infrastructure.Maintenance;

/// <summary>
///     Holds each failed job back: 15 s, then twice as long, up to the job's limit. In memory, so a restart
///     clears it; <see cref="Clear" /> is what a new user request calls.
/// </summary>
public sealed partial class JobRetryDelays(TimeProvider timeProvider)
{
    private static readonly TimeSpan First = TimeSpan.FromSeconds(15);
    private static readonly TimeSpan JobLimit = TimeSpan.FromHours(1);
    private static readonly TimeSpan MigrationLimit = TimeSpan.FromMinutes(5);

    private readonly Lock _gate = new();
    private readonly Dictionary<string, (long FailedAt, TimeSpan Delay)> _delays = [];
    private long _generation;

    /// <summary>Read before a run and handed back to <see cref="Failed" />.</summary>
    public long Generation
    {
        get
        {
            lock (_gate)
            {
                return _generation;
            }
        }
    }

    public bool IsWaiting(string job)
    {
        lock (_gate)
        {
            return _delays.TryGetValue(job, out var held) &&
                   timeProvider.GetElapsedTime(held.FailedAt) < held.Delay;
        }
    }

    /// <summary>Ignored when a request cleared the delays after the run began.</summary>
    public void Failed(string job, long generation)
    {
        lock (_gate)
        {
            if (generation != _generation)
            {
                return;
            }

            var limit = job == ModelMigrationJob.JobName ? MigrationLimit : JobLimit;
            var next = _delays.TryGetValue(job, out var held) ? held.Delay * 2 : First;
            _delays[job] = (timeProvider.GetTimestamp(), next < limit ? next : limit);
        }
    }

    public void Succeeded(string job)
    {
        lock (_gate)
        {
            _delays.Remove(job);
        }
    }

    public void Clear()
    {
        lock (_gate)
        {
            _generation++;
            _delays.Clear();
        }
    }

    internal static partial class Log
    {
        [LoggerMessage(EventId = 547, Level = LogLevel.Warning,
            Message = "ai-raccoon: maintenance job '{DisplayName}' ({JobName}) ran, but its ledger stamp failed; it waits before its next run")]
        public static partial void StampFailed(ILogger logger, string displayName, string jobName, Exception exception);
    }
}
