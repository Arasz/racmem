using AiRaccoon.Core.Ingestion;
using AiRaccoon.Core.Watch;
using AiRaccoon.Infrastructure.Watch;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Logging.Testing;
using Shouldly;
using Xunit;

namespace AiRaccoon.Tests.Unit.Watch;

/// <summary>
///     ADR-0174 amendment: a busy bank is transient, so the digest goes back to pending with a growing wait
///     and leaves the watch's state and its five-failure stop untouched.
/// </summary>
[Trait(TestCategories.Category, TestCategories.Unit)]
[Trait(TestCategories.Speed, TestCategories.Fast)]
public sealed class WatchPipelineBusyRetryTests : IDisposable
{
    private const string Project = "acme";
    private const int DigestFailedEventId = 304;

    private readonly TempDir _dir = TempDir.New("pipeline-busy-retry");
    private readonly WatchTestStack _stack = new();
    private readonly FakeLogCollector _logs = new();

    public void Dispose() => _dir.Dispose();

    [Fact]
    public async Task ALongLock_IsRequeued_AndTheFileIsIndexed()
    {
        var ct = TestContext.Current.CancellationToken;
        var file = await WriteAsync("busy.md");
        var recorder = new RecordingWatchRetryPolicy(_stack.RetryPolicy);
        var executor = new BusyExecutor(_stack.Executor, busyCalls: 5);
        var pipeline = Pipeline(executor, recorder);

        await TickAsync(pipeline, file, ct);
        executor.DigestCalls.ShouldBe(1, "a busy digest makes one attempt and gives its slot back");
        for (var i = 0; i < 5; i++)
        {
            await TickOnlyAsync(pipeline, ct);
        }

        executor.DigestCalls.ShouldBe(6);
        _stack.Memory.Ingested.ShouldHaveSingleItem();
        recorder.Failures.ShouldBe(0, "a lock is not a fault, so the retry counter is untouched");
        executor.SetAsideCalls.ShouldBe(0, "a lock never sets a file aside");
        executor.WasSetAsideCalls.ShouldBe(0);
        _logs.GetSnapshot().ShouldNotContain(r => r.Id.Id == DigestFailedEventId, "a busy bank is no failed digest");
        pipeline.GetStatuses(Project).Single().State.ShouldBe(WatchState.Healthy);
    }

    [Fact]
    public async Task ABusyPath_WaitsTwiceAsLongEachTime_UpToSixtySeconds()
    {
        var ct = TestContext.Current.CancellationToken;
        var file = await WriteAsync("busy.md");
        var executor = new BusyExecutor(_stack.Executor, busyCalls: int.MaxValue);
        var pipeline = Pipeline(executor, _stack.RetryPolicy);
        await TickAsync(pipeline, file, ct);

        var calls = 1;
        foreach (var seconds in new[] { 1, 2, 4, 8, 16, 32, 60, 60 })
        {
            _stack.Time.Advance(TimeSpan.FromSeconds(seconds) - TimeSpan.FromMilliseconds(1));
            await pipeline.TickOnceAsync(ct);
            executor.DigestCalls.ShouldBe(calls, $"the wait is {seconds} s");
            _stack.Time.Advance(TimeSpan.FromMilliseconds(1));
            await pipeline.TickOnceAsync(ct);
            executor.DigestCalls.ShouldBe(++calls, $"the wait is {seconds} s");
        }
    }

    [Fact]
    public async Task ANewerEvent_KeepsTheBusyWait()
    {
        var ct = TestContext.Current.CancellationToken;
        var file = await WriteAsync("busy.md");
        var executor = new BusyExecutor(_stack.Executor, busyCalls: int.MaxValue);
        var pipeline = Pipeline(executor, _stack.RetryPolicy);
        await TickAsync(pipeline, file, ct);

        pipeline.Enqueue(new WatchEvent(Project, file, WatchEventKind.Changed));
        await pipeline.TickOnceAsync(ct);

        executor.DigestCalls.ShouldBe(1);
    }

    [Fact]
    public async Task ASuccess_StartsTheNextBusyWaitAtOneSecond()
    {
        var ct = TestContext.Current.CancellationToken;
        var file = await WriteAsync("busy.md");
        var executor = new BusyExecutor(_stack.Executor, busyCalls: 2);
        var pipeline = Pipeline(executor, _stack.RetryPolicy);
        await TickAsync(pipeline, file, ct);
        await TickOnlyAsync(pipeline, ct);
        await TickOnlyAsync(pipeline, ct);

        executor.BusyAgain(1);
        await TickAsync(pipeline, file, ct);
        _stack.Time.Advance(TimeSpan.FromSeconds(1));
        await pipeline.TickOnceAsync(ct);

        executor.DigestCalls.ShouldBe(5);
    }

    /// <summary>
    ///     A lost claim leaves the path scheduled. Dispatch removes the pending entry before it runs the
    ///     job, so a bare return would drop this edit: the mirror would keep the older version until the
    ///     file changed again.
    /// </summary>
    [Fact]
    public async Task Digest_ThatLosesTheClaim_ComesBackOnTheNextTickAndThenSettles()
    {
        var ct = TestContext.Current.CancellationToken;
        var file = await WriteAsync("claimed.md");
        var recorder = new RecordingWatchRetryPolicy(_stack.RetryPolicy);
        var executor = new LosingClaimExecutor(_stack.Executor, losingCalls: 1);
        var pipeline = Pipeline(executor, recorder);

        await TickAsync(pipeline, file, ct);
        _stack.Memory.Ingested.ShouldBeEmpty("the loser reads nothing, so nothing is ingested yet");

        // No new event: only a requeued path can be dispatched on the next tick.
        await TickOnlyAsync(pipeline, ct);

        executor.DigestCalls.ShouldBe(2, "the path was offered again on the next tick");
        _stack.Memory.Ingested.ShouldNotBeEmpty("and the second attempt ingested it");
        recorder.Failures.ShouldBe(0, "contention is not a fault");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task TheBusyWait_StartsAgain_AfterAFailureOrARemovedWatch(bool removed)
    {
        var ct = TestContext.Current.CancellationToken;
        var file = await WriteAsync("busy.md");
        var executor = new BusyExecutor(_stack.Executor, busyCalls: 2);
        var pipeline = Pipeline(executor, _stack.RetryPolicy);
        await TickAsync(pipeline, file, ct);
        await TickOnlyAsync(pipeline, ct);
        if (removed)
        {
            pipeline.UnregisterWatch(Project, _dir.Path);
            pipeline.RegisterWatch(Project, _dir.Path);
        }
        else
        {
            executor.FailNext = true;
            await TickOnlyAsync(pipeline, ct);
        }

        executor.BusyAgain(1);
        await TickAsync(pipeline, file, ct);
        var calls = executor.DigestCalls;
        _stack.Time.Advance(TimeSpan.FromSeconds(1));
        await pipeline.TickOnceAsync(ct);

        executor.DigestCalls.ShouldBe(calls + 1, "the next busy wait is 1 s again");
    }

    /// <summary>A rename is two marks, so a retry of its destination never replays the source's removal.</summary>
    [Fact]
    public async Task Rename_ThatLosesTheClaimRepeatedly_DeletesItsSourceOnlyOnce()
    {
        var ct = TestContext.Current.CancellationToken;
        var from = _dir.File("renamed-from.md");
        var to = await WriteAsync("renamed-to.md");
        var recorder = new RecordingWatchRetryPolicy(_stack.RetryPolicy);
        var executor = new LosingClaimExecutor(_stack.Executor, losingCalls: 2, onlyPath: IngestPath.Normalize(to));
        var pipeline = Pipeline(executor, recorder);

        pipeline.Enqueue(new WatchEvent(Project, to, WatchEventKind.Renamed, from));
        await TickOnlyAsync(pipeline, ct);
        await File.WriteAllTextAsync(from, "recreated", ct);
        await TickOnlyAsync(pipeline, ct);
        await TickOnlyAsync(pipeline, ct);

        _stack.Memory.DeletedPaths.Count(d => d.Path == IngestPath.Normalize(from)).ShouldBe(1,
            "the source cleanup ran once; a replay would have deleted the recreated file's rows");
        _stack.Memory.Ingested.ShouldContain(i => i.Path == IngestPath.Normalize(to), "and the destination finally landed");
        recorder.Failures.ShouldBe(0, "contention is still not a fault");
    }

    /// <summary>A case-only rename stays one event; its removal ran before the claim was lost.</summary>
    [Fact]
    public async Task CaseRename_ThatLosesTheClaim_IsRetriedWithoutItsSource()
    {
        Assert.SkipUnless(!OperatingSystem.IsLinux(), "a case-only rename is one event only where the OS ignores case");
        var ct = TestContext.Current.CancellationToken;
        var from = _dir.File("case.md");
        var to = await WriteAsync("Case.md");
        var executor = new LosingClaimExecutor(_stack.Executor, losingCalls: 1);
        var pipeline = Pipeline(executor, _stack.RetryPolicy);

        pipeline.Enqueue(new WatchEvent(Project, to, WatchEventKind.Renamed, from));
        await TickOnlyAsync(pipeline, ct);
        await TickOnlyAsync(pipeline, ct);

        executor.SourcesSeen.ShouldBe([IngestPath.Normalize(from), null]);
    }

    private WatchPipeline Pipeline(IWatchDigestExecutor executor, IWatchRetryPolicy retryPolicy)
    {
        var pipeline = new WatchPipeline(new WatchScheduler(), executor, retryPolicy, _stack.ScanGuard,
            _stack.Memory, _stack.Time, new FakeLogger<WatchPipeline>(_logs));
        pipeline.RegisterWatch(Project, _dir.Path);
        return pipeline;
    }

    /// <summary>Advance past the tick interval, then run one tick — the retry itself waits for nothing.</summary>
    private async Task TickAsync(WatchPipeline pipeline, string file, CancellationToken ct)
    {
        pipeline.Enqueue(new WatchEvent(Project, file, WatchEventKind.Changed));
        _stack.Time.Advance(TimeSpan.FromMinutes(1));
        await pipeline.TickOnceAsync(ct).WaitAsync(TimeSpan.FromSeconds(10), ct);
    }

    /// <summary>Runs a tick with no new event, so only a path the pipeline still holds can be dispatched.</summary>
    private async Task TickOnlyAsync(WatchPipeline pipeline, CancellationToken ct)
    {
        _stack.Time.Advance(TimeSpan.FromMinutes(1));
        await pipeline.TickOnceAsync(ct).WaitAsync(TimeSpan.FromSeconds(10), ct);
    }

    private async Task<string> WriteAsync(string name)
    {
        var file = _dir.File(name);
        await File.WriteAllTextAsync(file, "v1", TestContext.Current.CancellationToken);
        return file;
    }

    /// <summary>The real executor behind a busy window; only the first <c>busyCalls</c> digests lose the lock.</summary>
    private sealed class BusyExecutor(IWatchDigestExecutor inner, int busyCalls) : IWatchDigestExecutor
    {
        private int _busyThrough = busyCalls;
        private int _digestCalls;

        public int DigestCalls => Volatile.Read(ref _digestCalls);

        public void BusyAgain(int calls) => _busyThrough = DigestCalls + calls;

        /// <summary>The next digest fails for a reason other than a busy bank.</summary>
        public bool FailNext { get; set; }

        public int SetAsideCalls { get; private set; }

        public int WasSetAsideCalls { get; private set; }

        public Task<WatchDigestOutcome> DigestAsync(string projectId, string watchPath, string filePath,
            WatchEventKind kind, string? oldPath, CancellationToken cancellationToken = default)
        {
            if (Interlocked.Increment(ref _digestCalls) <= _busyThrough)
            {
                throw new SqliteException("database is locked", 5);
            }

            if (FailNext)
            {
                FailNext = false;
                throw new InvalidOperationException("poison");
            }

            return inner.DigestAsync(projectId, watchPath, filePath, kind, oldPath, cancellationToken);
        }

        public Task<bool> WasSetAsideAsync(string projectId, string filePath,
            CancellationToken cancellationToken = default)
        {
            WasSetAsideCalls++;
            return inner.WasSetAsideAsync(projectId, filePath, cancellationToken);
        }

        public Task<bool> SetAsideAsync(string projectId, string filePath, DigestAttempt attempt,
            CancellationToken cancellationToken = default)
        {
            SetAsideCalls++;
            return inner.SetAsideAsync(projectId, filePath, attempt, cancellationToken);
        }
    }

    /// <summary>Loses the digest claim for the first N calls (of one path, if given), then delegates.</summary>
    private sealed class LosingClaimExecutor(IWatchDigestExecutor inner, int losingCalls, string? onlyPath = null)
        : IWatchDigestExecutor
    {
        private int _digestCalls;

        public int DigestCalls => Volatile.Read(ref _digestCalls);

        public List<string?> SourcesSeen { get; } = [];

        public Task<WatchDigestOutcome> DigestAsync(string projectId, string watchPath, string filePath,
            WatchEventKind kind, string? oldPath, CancellationToken cancellationToken = default)
        {
            SourcesSeen.Add(oldPath);
            return (onlyPath is null || filePath == onlyPath) && Interlocked.Increment(ref _digestCalls) <= losingCalls
                ? Task.FromResult(new WatchDigestOutcome(null, ClaimLost: true))
                : inner.DigestAsync(projectId, watchPath, filePath, kind, oldPath, cancellationToken);
        }

        public Task<bool> WasSetAsideAsync(string projectId, string filePath,
            CancellationToken cancellationToken = default) =>
            inner.WasSetAsideAsync(projectId, filePath, cancellationToken);

        public Task<bool> SetAsideAsync(string projectId, string filePath, DigestAttempt attempt,
            CancellationToken cancellationToken = default) =>
            inner.SetAsideAsync(projectId, filePath, attempt, cancellationToken);
    }

    /// <summary>Counts the failure path so a transient lock shows up as an untouched watch.</summary>
    private sealed class RecordingWatchRetryPolicy(IWatchRetryPolicy inner) : IWatchRetryPolicy
    {
        public int Failures { get; private set; }

        public bool ShouldAttempt(string projectId, string watchPath, DateTimeOffset now) =>
            inner.ShouldAttempt(projectId, watchPath, now);

        public bool IsStopped(string projectId, string watchPath) => inner.IsStopped(projectId, watchPath);

        public WatchState RecordFailure(string projectId, string watchPath, DateTimeOffset now)
        {
            Failures++;
            return inner.RecordFailure(projectId, watchPath, now);
        }

        public void RecordSuccess(string projectId, string watchPath) => inner.RecordSuccess(projectId, watchPath);

        public void Forget(string projectId, string watchPath) => inner.Forget(projectId, watchPath);
    }
}
