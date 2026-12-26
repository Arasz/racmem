using System.Collections.Concurrent;
using AiRaccoon.Core.Ingestion;
using AiRaccoon.Core.Watch;
using AiRaccoon.Infrastructure.Watch;
using Microsoft.Extensions.Logging.Abstractions;
using Shouldly;
using Xunit;

namespace AiRaccoon.Tests.Unit.Watch;

/// <summary>The bounded take of a tick, the immediate next tick, and HasPendingDigests (ADR-0174 amendment).</summary>
[Trait(TestCategories.Category, TestCategories.Unit)]
[Trait(TestCategories.Speed, TestCategories.Fast)]
public sealed class WatchPipelineDigestLimitTests : IDisposable
{
    private const string Project = "acme";
    private static readonly TimeSpan Patience = TimeSpan.FromSeconds(20);

    private readonly TempDir _dir = TempDir.New("pipeline-digest-limit");
    private readonly ScriptedExecutor _executor = new();
    private readonly WatchTestStack _stack = new();

    public void Dispose() => _dir.Dispose();

    [Fact]
    public async Task AQuietEdit_StartsWithinTwoBatchesOfAFlood()
    {
        var ct = TestContext.Current.CancellationToken;
        var pipeline = Pipeline();
        var flood = Watch(pipeline, "a");
        var quiet = Watch(pipeline, "b");
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        _executor.Behaviour = _ => release.Task;
        Enqueue(pipeline, flood, 4000);

        using var cts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        var run = pipeline.RunAsync(cts.Token);
        await AdvanceUntilAsync(() => !_executor.Calls.IsEmpty, ct);
        var quietFile = Path.Combine(quiet, "quiet.md");
        pipeline.Enqueue(new WatchEvent(Project, quietFile, WatchEventKind.Changed));
        release.SetResult();
        // The clock stands still from here: every further batch must start without a tick interval.
        await WaitUntilAsync(() => _executor.Calls.Count == 4001, ct);
        await cts.CancelAsync();
        await run;

        _executor.Calls.ToList().IndexOf(quietFile).ShouldBeLessThan(2 * 64);
        _executor.Calls.Distinct().Count().ShouldBe(4001);
    }

    [Fact]
    public async Task AWatchAddedInsideAnother_TakesThePathsThatStillWait()
    {
        var ct = TestContext.Current.CancellationToken;
        var pipeline = Pipeline();
        var outer = Watch(pipeline, "a");
        _executor.Outcome = new WatchDigestOutcome(null, ClaimLost: true);
        pipeline.Enqueue(new WatchEvent(Project, Path.Combine(outer, "inner", "f.md"), WatchEventKind.Changed));
        await pipeline.TickOnceAsync(ct);
        // The lost claim waits one interval: this tick looks the path up and leaves it.
        await pipeline.TickOnceAsync(ct);

        var inner = Watch(pipeline, Path.Combine("a", "inner"));
        _stack.Time.Advance(WatchPipeline.TickInterval);
        await pipeline.TickOnceAsync(ct);

        _executor.Watches.ToList().ShouldBe([outer, inner]);
    }

    [Fact]
    public async Task AnOlderPath_IsNotPassedByNewerPathsOfItsWatch()
    {
        var ct = TestContext.Current.CancellationToken;
        var pipeline = Pipeline();
        var watch = Watch(pipeline, "a");
        Enqueue(pipeline, watch, 200);

        await pipeline.TickOnceAsync(ct);
        Enqueue(pipeline, watch, 64, "new");
        for (var i = 0; i < 3; i++)
        {
            await pipeline.TickOnceAsync(ct);
        }

        // 4 ticks take 256 of the 264 paths: every older one is among them.
        _executor.Calls.Count(p => !Path.GetFileName(p).StartsWith("new")).ShouldBe(200);
    }

    [Fact]
    public async Task MoreWatchesThanABatch_TheOnesLeftOutGoFirstNextTick()
    {
        var ct = TestContext.Current.CancellationToken;
        var pipeline = Pipeline();
        var watches = Enumerable.Range(0, 70).Select(i => Watch(pipeline, $"w{i:D2}")).ToArray();
        foreach (var watch in watches)
        {
            Enqueue(pipeline, watch, 2);
        }

        await pipeline.TickOnceAsync(ct);
        await pipeline.TickOnceAsync(ct);

        _executor.Calls.Count.ShouldBe(128);
        _executor.Calls.Select(Path.GetDirectoryName).Distinct().Count().ShouldBe(70);
    }

    [Fact]
    public async Task EveryPathInBackoff_DoesNotSpin()
    {
        var ct = TestContext.Current.CancellationToken;
        var policy = new CountingPolicy(_stack.RetryPolicy);
        var pipeline = Pipeline(policy);
        var watch = Watch(pipeline, "a");
        policy.RecordFailure(Project, IngestPath.Normalize(watch), _stack.Time.GetUtcNow().AddHours(1));
        Enqueue(pipeline, watch, 100);

        using var cts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        var run = pipeline.RunAsync(cts.Token);
        await AdvanceUntilAsync(() => policy.Asked >= 100, ct);
        await Task.Delay(TimeSpan.FromMilliseconds(300), ct);
        var asked = policy.Asked;
        await Task.Delay(TimeSpan.FromMilliseconds(300), ct);
        await cts.CancelAsync();
        await run;

        policy.Asked.ShouldBe(asked, "with the clock still, a tick that launched nothing does not start the next");
        _executor.Calls.ShouldBeEmpty();
    }

    [Fact]
    public async Task EveryClaimLost_WaitsForTheClock()
    {
        var ct = TestContext.Current.CancellationToken;
        var pipeline = Pipeline();
        var watch = Watch(pipeline, "a");
        _executor.Outcome = new WatchDigestOutcome(null, ClaimLost: true);
        Enqueue(pipeline, watch, 70);

        using var cts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        var run = pipeline.RunAsync(cts.Token);
        // Exactly one interval: a second one would end the wait of the lost claims.
        _stack.Time.Advance(WatchPipeline.TickInterval);
        await WaitUntilAsync(() => _executor.Calls.Count >= 70, ct);
        await Task.Delay(TimeSpan.FromMilliseconds(300), ct);
        await cts.CancelAsync();
        await run;

        _executor.Calls.Count.ShouldBe(70, "each path was offered once; the retry waits for the clock");
    }

    [Fact]
    public async Task HasPendingDigests_CountsQueuedPendingAndRunning()
    {
        var ct = TestContext.Current.CancellationToken;
        var pipeline = Pipeline();
        var watch = Watch(pipeline, "a");
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        _executor.Behaviour = _ => release.Task;
        pipeline.HasPendingDigests.ShouldBeFalse();

        Enqueue(pipeline, watch, 1);
        pipeline.HasPendingDigests.ShouldBeTrue("an event queued on the channel");

        var tick = pipeline.TickOnceAsync(ct);
        await WaitUntilAsync(() => !_executor.Calls.IsEmpty, ct);
        pipeline.HasPendingDigests.ShouldBeTrue("a running digest");
        release.SetResult();
        await tick;
        pipeline.HasPendingDigests.ShouldBeFalse();

        _stack.RetryPolicy.RecordFailure(Project, IngestPath.Normalize(watch), _stack.Time.GetUtcNow().AddHours(1));
        Enqueue(pipeline, watch, 1);
        await pipeline.TickOnceAsync(ct);
        pipeline.HasPendingDigests.ShouldBeTrue("a pending path in backoff");
    }

    [Fact]
    public async Task ALimitLookupThatFails_KeepsThePaths()
    {
        var ct = TestContext.Current.CancellationToken;
        var pipeline = Pipeline();
        var watch = Watch(pipeline, "a");
        _stack.Memory.SettingReadErrors[WatchConfigKeys.ConcurrencyGlobal] = new InvalidOperationException("bank unavailable");
        Enqueue(pipeline, watch, 3);

        await Should.ThrowAsync<InvalidOperationException>(() => pipeline.TickOnceAsync(ct));
        _stack.Memory.SettingReadErrors.Clear();
        await pipeline.TickOnceAsync(ct);

        _executor.Calls.Count.ShouldBe(3);
    }

    [Fact]
    public async Task AnEditedWaitingPath_KeepsItsPlace()
    {
        var ct = TestContext.Current.CancellationToken;
        var pipeline = Pipeline();
        var watch = Watch(pipeline, "a");
        Enqueue(pipeline, watch, 200);
        await pipeline.TickOnceAsync(ct);
        var oldest = Path.Combine(watch, "f0064.md");
        pipeline.Enqueue(new WatchEvent(Project, oldest, WatchEventKind.Changed));

        await pipeline.TickOnceAsync(ct);

        _executor.Calls.ShouldContain(oldest);
    }

    private WatchPipeline Pipeline(IWatchRetryPolicy? retryPolicy = null) => new(new WatchScheduler(), _executor,
        retryPolicy ?? _stack.RetryPolicy, _stack.ScanGuard, _stack.Memory, _stack.Time,
        NullLogger<WatchPipeline>.Instance);

    private string Watch(WatchPipeline pipeline, string name)
    {
        var path = Path.Combine(_dir.Path, name);
        Directory.CreateDirectory(path);
        pipeline.RegisterWatch(Project, path);
        return IngestPath.Normalize(path);
    }

    private static void Enqueue(WatchPipeline pipeline, string watch, int count, string prefix = "f")
    {
        for (var i = 0; i < count; i++)
        {
            pipeline.Enqueue(new WatchEvent(Project, Path.Combine(watch, $"{prefix}{i:D4}.md"), WatchEventKind.Changed));
        }
    }

    private async Task AdvanceUntilAsync(Func<bool> done, CancellationToken ct)
    {
        var started = TimeProvider.System.GetTimestamp();
        while (!done())
        {
            TimeProvider.System.GetElapsedTime(started).ShouldBeLessThan(Patience);
            _stack.Time.Advance(WatchPipeline.TickInterval);
            await Task.Delay(TimeSpan.FromMilliseconds(10), ct);
        }
    }

    private static async Task WaitUntilAsync(Func<bool> done, CancellationToken ct)
    {
        var started = TimeProvider.System.GetTimestamp();
        while (!done())
        {
            TimeProvider.System.GetElapsedTime(started).ShouldBeLessThan(Patience);
            await Task.Delay(TimeSpan.FromMilliseconds(10), ct);
        }
    }

    /// <summary>Records each digested path; touches no disk and no store.</summary>
    private sealed class ScriptedExecutor : IWatchDigestExecutor
    {
        public ConcurrentQueue<string> Calls { get; } = new();

        public ConcurrentQueue<string> Watches { get; } = new();

        public Func<string, Task> Behaviour { get; set; } = _ => Task.CompletedTask;

        public WatchDigestOutcome Outcome { get; set; }

        public async Task<WatchDigestOutcome> DigestAsync(string projectId, string watchPath, string filePath,
            WatchEventKind kind, string? oldPath, CancellationToken cancellationToken = default)
        {
            Watches.Enqueue(watchPath);
            Calls.Enqueue(filePath);
            await Behaviour(filePath);
            return Outcome;
        }

        public Task<bool> WasSetAsideAsync(string projectId, string filePath,
            CancellationToken cancellationToken = default) => Task.FromResult(false);

        public Task<bool> SetAsideAsync(string projectId, string filePath, DigestAttempt attempt,
            CancellationToken cancellationToken = default) => Task.FromResult(false);
    }

    private sealed class CountingPolicy(IWatchRetryPolicy inner) : IWatchRetryPolicy
    {
        private int _asked;

        public int Asked => Volatile.Read(ref _asked);

        public bool ShouldAttempt(string projectId, string watchPath, DateTimeOffset now)
        {
            Interlocked.Increment(ref _asked);
            return inner.ShouldAttempt(projectId, watchPath, now);
        }

        public bool IsStopped(string projectId, string watchPath) => inner.IsStopped(projectId, watchPath);

        public WatchState RecordFailure(string projectId, string watchPath, DateTimeOffset now) =>
            inner.RecordFailure(projectId, watchPath, now);

        public void RecordSuccess(string projectId, string watchPath) => inner.RecordSuccess(projectId, watchPath);

        public void Forget(string projectId, string watchPath) => inner.Forget(projectId, watchPath);
    }
}
