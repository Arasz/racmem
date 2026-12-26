using AiRaccoon.Core.Ingestion;
using AiRaccoon.Core.Watch;
using AiRaccoon.Infrastructure.Watch;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Logging.Abstractions;
using Shouldly;
using Xunit;

namespace AiRaccoon.Tests.Unit.Watch;

/// <summary>A folded rename is two marks, old path and new path; a case-only rename stays one event.</summary>
[Trait(TestCategories.Category, TestCategories.Unit)]
[Trait(TestCategories.Speed, TestCategories.Fast)]
public sealed class WatchPipelineRenameTests : IDisposable
{
    private const string Project = "acme";
    private static readonly TimeSpan Patience = TimeSpan.FromSeconds(10);

    private readonly TempDir _dir = TempDir.New("pipeline-rename");
    private readonly WatchTestStack _stack = new();

    public void Dispose() => _dir.Dispose();

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ARenameThenAnEdit_StillRemovesTheOldPath(bool oldPathDigestsFirst)
    {
        var ct = TestContext.Current.CancellationToken;
        var oldFile = _dir.File("a.md");
        var newFile = _dir.File("b.md");
        await File.WriteAllTextAsync(newFile, "edited", ct);
        var executor = new OrderedExecutor(_stack.Executor, IngestPath.Normalize(oldPathDigestsFirst ? oldFile : newFile));
        var pipeline = Pipeline(executor);

        pipeline.Enqueue(new WatchEvent(Project, newFile, WatchEventKind.Renamed, oldFile));
        pipeline.Enqueue(new WatchEvent(Project, newFile, WatchEventKind.Changed));
        await pipeline.TickOnceAsync(ct).WaitAsync(Patience, ct);

        _stack.Memory.DeletedPaths.ShouldContain((Project, IngestPath.Normalize(oldFile)));
        _stack.Memory.Ingested.ShouldHaveSingleItem().Content.ShouldBe("edited");
    }

    [Fact]
    public async Task ADirectoryRename_RemovesTheOldDirectory()
    {
        var ct = TestContext.Current.CancellationToken;
        var oldDir = Path.Combine(_dir.Path, "old");
        var newDir = Path.Combine(_dir.Path, "new");
        Directory.CreateDirectory(newDir);
        var pipeline = Pipeline(_stack.Executor);

        pipeline.Enqueue(new WatchEvent(Project, newDir, WatchEventKind.Renamed, oldDir));
        await pipeline.TickOnceAsync(ct).WaitAsync(Patience, ct);

        _stack.Memory.DeletedPaths.ShouldBe([(Project, IngestPath.Normalize(oldDir))]);
        pipeline.GetStatuses(Project).Single().State.ShouldBe(WatchState.Healthy);
        pipeline.HasPendingDigests.ShouldBeFalse();
    }

    [Fact]
    public async Task AMovedAwayDirectory_MadeAgain_KeepsItsSkippedFilesListed()
    {
        var ct = TestContext.Current.CancellationToken;
        var oldDir = IngestPath.Normalize(Path.Combine(_dir.Path, "old"));
        Directory.CreateDirectory(oldDir);
        var skipped = Path.Combine(oldDir, "data.bin");
        await File.WriteAllBytesAsync(skipped, [0, 1, 2, 0], ct);
        var pipeline = Pipeline(_stack.Executor);
        pipeline.Enqueue(new WatchEvent(Project, skipped, WatchEventKind.Created));
        await pipeline.TickOnceAsync(ct);
        pipeline.GetStatuses(Project).Single().SkippedCount.ShouldBe(1);

        pipeline.Enqueue(new WatchEvent(Project, Path.Combine(_dir.Path, "new"), WatchEventKind.Renamed, oldDir));
        await pipeline.TickOnceAsync(ct);

        pipeline.GetStatuses(Project).Single().Skipped.Select(f => f.Path).ShouldBe([skipped]);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ACaseRename_KeepsItsOldSpellingThroughAMerge(bool renamedAgain)
    {
        SkipWhereCaseDistinguishesPaths();
        var ct = TestContext.Current.CancellationToken;
        var lower = IngestPath.Normalize(_dir.File("foo.md"));
        var mixed = IngestPath.Normalize(_dir.File("Foo.md"));
        var upper = IngestPath.Normalize(_dir.File("FOO.md"));
        var executor = new OrderedExecutor(_stack.Executor, null);
        var pipeline = Pipeline(executor);

        pipeline.Enqueue(new WatchEvent(Project, mixed, WatchEventKind.Renamed, lower));
        pipeline.Enqueue(renamedAgain
            ? new WatchEvent(Project, upper, WatchEventKind.Renamed, mixed)
            : new WatchEvent(Project, lower, WatchEventKind.Changed));
        await pipeline.TickOnceAsync(ct).WaitAsync(Patience, ct);

        var digest = executor.Digests.ShouldHaveSingleItem();
        digest.Path.ShouldBe(renamedAgain ? upper : mixed);
        digest.OldPath.ShouldBe(lower);
    }

    [Fact]
    public async Task ABusyCaseRename_KeepsItsOldPath_AndANewerChange()
    {
        SkipWhereCaseDistinguishesPaths();
        var ct = TestContext.Current.CancellationToken;
        var lower = IngestPath.Normalize(_dir.File("foo.md"));
        var mixed = IngestPath.Normalize(_dir.File("Foo.md"));
        var executor = new OrderedExecutor(_stack.Executor, null) { BusyCalls = 1 };
        var pipeline = Pipeline(executor);

        pipeline.Enqueue(new WatchEvent(Project, mixed, WatchEventKind.Renamed, lower));
        await pipeline.TickOnceAsync(ct).WaitAsync(Patience, ct);
        pipeline.Enqueue(new WatchEvent(Project, mixed, WatchEventKind.Changed));
        _stack.Time.Advance(TimeSpan.FromMinutes(1));
        await pipeline.TickOnceAsync(ct).WaitAsync(Patience, ct);

        executor.Digests.Select(d => d.OldPath).ShouldBe([lower, lower]);
    }

    /// <summary>The requeue of a running digest lands after a newer event was folded: the newer one stays.</summary>
    [Fact]
    public async Task ARequeue_DoesNotReplaceANewerPendingEvent()
    {
        SkipWhereCaseDistinguishesPaths();
        var ct = TestContext.Current.CancellationToken;
        var lower = IngestPath.Normalize(_dir.File("foo.md"));
        var mixed = IngestPath.Normalize(_dir.File("Foo.md"));
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var executor = new OrderedExecutor(_stack.Executor, null) { BusyCalls = 1, Hold = release.Task };
        var pipeline = Pipeline(executor);
        var watch = IngestPath.Normalize(_dir.Path);

        pipeline.Enqueue(new WatchEvent(Project, lower, WatchEventKind.Changed));
        var running = pipeline.TickOnceAsync(ct);
        _stack.RetryPolicy.RecordFailure(Project, watch, _stack.Time.GetUtcNow());
        pipeline.Enqueue(new WatchEvent(Project, mixed, WatchEventKind.Renamed, lower));
        await pipeline.TickOnceAsync(ct).WaitAsync(Patience, ct);
        release.SetResult();
        await running.WaitAsync(Patience, ct);
        _stack.RetryPolicy.RecordSuccess(Project, watch);
        _stack.Time.Advance(TimeSpan.FromMinutes(1));
        await pipeline.TickOnceAsync(ct).WaitAsync(Patience, ct);

        executor.Digests.Last().OldPath.ShouldBe(lower, "the case rename is newer than the digest that lost the lock");
    }

    private static void SkipWhereCaseDistinguishesPaths() => Assert.SkipUnless(
        !OperatingSystem.IsLinux(), "a case-only rename is one event only where the OS ignores case");

    private WatchPipeline Pipeline(IWatchDigestExecutor executor)
    {
        var pipeline = new WatchPipeline(new WatchScheduler(), executor, _stack.RetryPolicy, _stack.ScanGuard,
            _stack.Memory, _stack.Time, NullLogger<WatchPipeline>.Instance);
        pipeline.RegisterWatch(Project, _dir.Path);
        return pipeline;
    }

    /// <summary>Records each digest; holds every path but <c>first</c> until that one finished.</summary>
    private sealed class OrderedExecutor(IWatchDigestExecutor inner, string? first) : IWatchDigestExecutor
    {
        private readonly TaskCompletionSource _firstDone = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private int _calls;

        public List<(string Path, string? OldPath)> Digests { get; } = [];

        public int BusyCalls { get; init; }

        /// <summary>Holds the first digest until this completes.</summary>
        public Task Hold { get; init; } = Task.CompletedTask;

        public async Task<WatchDigestOutcome> DigestAsync(string projectId, string watchPath, string filePath,
            WatchEventKind kind, string? oldPath, CancellationToken cancellationToken = default)
        {
            lock (Digests)
            {
                Digests.Add((filePath, oldPath));
            }

            var call = Interlocked.Increment(ref _calls);
            if (call == 1)
            {
                await Hold;
            }

            if (call <= BusyCalls)
            {
                throw new SqliteException("database is locked", 5);
            }

            if (first is not null && filePath != first)
            {
                await _firstDone.Task.WaitAsync(cancellationToken);
            }

            var outcome = await inner.DigestAsync(projectId, watchPath, filePath, kind, oldPath, cancellationToken);
            if (filePath == first)
            {
                _firstDone.TrySetResult();
            }

            return outcome;
        }

        public Task<bool> WasSetAsideAsync(string projectId, string filePath,
            CancellationToken cancellationToken = default) =>
            inner.WasSetAsideAsync(projectId, filePath, cancellationToken);

        public Task<bool> SetAsideAsync(string projectId, string filePath, DigestAttempt attempt,
            CancellationToken cancellationToken = default) =>
            inner.SetAsideAsync(projectId, filePath, attempt, cancellationToken);
    }
}
