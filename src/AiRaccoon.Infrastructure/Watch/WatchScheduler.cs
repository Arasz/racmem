namespace AiRaccoon.Infrastructure.Watch;

/// <summary>
///     Runs digest jobs, at most <see cref="MaxDigests" /> at once in the process and at most
///     min(watch.concurrency.*, <see cref="MaxDigests" />) per project, with round-robin admission across
///     watches so one watch's flood cannot starve others (docs/features/file-watcher/file-watcher.feature rule 12).
/// </summary>
public sealed class WatchScheduler : IWatchScheduler
{
    /// <summary>The process-wide digest limit (ADR-0174 amendment).</summary>
    private const int MaxDigests = 4;

    private const int DefaultConcurrency = 4;

    private readonly SemaphoreSlim _digests = new(MaxDigests, MaxDigests);

    public async Task RunBatchAsync(
        IReadOnlyList<WatchJob> jobs,
        IReadOnlyDictionary<string, int> concurrencyByProject,
        Func<WatchJob, CancellationToken, Task> runJob,
        CancellationToken cancellationToken = default)
    {
        var waiting = OrderRoundRobin(jobs).ToList();
        var running = new Dictionary<Task, string>();
        var active = new Dictionary<string, int>(StringComparer.Ordinal);
        var started = new List<Task>(jobs.Count);
        try
        {
            while (waiting.Count > 0)
            {
                foreach (var done in running.Keys.Where(static t => t.IsCompleted).ToArray())
                {
                    active[running[done]]--;
                    running.Remove(done);
                }

                // The first job whose project has room: a full project never holds back the others.
                var next = waiting.FindIndex(j =>
                    active.GetValueOrDefault(j.Event.ProjectId) < LimitFor(j.Event.ProjectId, concurrencyByProject));
                if (next < 0)
                {
                    await Task.WhenAny(running.Keys);
                    continue;
                }

                await _digests.WaitAsync(cancellationToken);
                var job = waiting[next];
                waiting.RemoveAt(next);
                var projectId = job.Event.ProjectId;
                active[projectId] = active.GetValueOrDefault(projectId) + 1;
                // No token here: a task cancelled before it starts would never release its slot.
                var task = Task.Run(() => RunGuardedAsync(job, runJob, cancellationToken), CancellationToken.None);
                running[task] = projectId;
                started.Add(task);
            }
        }
        finally
        {
            await Task.WhenAll(started);
        }
    }

    private static int LimitFor(string projectId, IReadOnlyDictionary<string, int> concurrencyByProject) =>
        Math.Clamp(concurrencyByProject.GetValueOrDefault(projectId, DefaultConcurrency), 1, MaxDigests);

    /// <summary>Interleaves one job per watch per round (first-seen watch order).</summary>
    internal static IReadOnlyList<WatchJob> OrderRoundRobin(IReadOnlyList<WatchJob> jobs)
    {
        var queues = new List<Queue<WatchJob>>();
        var byWatch = new Dictionary<string, Queue<WatchJob>>(StringComparer.Ordinal);
        foreach (var job in jobs)
        {
            var key = WatchKey(job);
            if (!byWatch.TryGetValue(key, out var queue))
            {
                queue = new Queue<WatchJob>();
                byWatch[key] = queue;
                queues.Add(queue);
            }

            queue.Enqueue(job);
        }

        var result = new List<WatchJob>(jobs.Count);
        while (queues.Count > 0)
        {
            for (var i = 0; i < queues.Count; i++)
            {
                var queue = queues[i];
                result.Add(queue.Dequeue());
                if (queue.Count == 0)
                {
                    queues.RemoveAt(i);
                    i--;
                }
            }
        }

        return result;
    }

    private static string WatchKey(WatchJob job) => $"{job.Event.ProjectId}\0{job.WatchPath}";

    private async Task RunGuardedAsync(WatchJob job, Func<WatchJob, CancellationToken, Task> runJob,
        CancellationToken cancellationToken)
    {
        try
        {
            await runJob(job, cancellationToken);
        }
        finally
        {
            _digests.Release();
        }
    }
}
