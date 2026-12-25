using AiRaccoon.Core.Chunking;
using AiRaccoon.Core.Ingestion;
using AiRaccoon.Core.Memory;
using AiRaccoon.Core.Projects;
using AiRaccoon.Infrastructure.Ingestion;
using AiRaccoon.Infrastructure.Sqlite;
using AiRaccoon.Tests.TestHelpers;
using Dapper;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Time.Testing;
using Shouldly;
using SQLitePCL;
using Xunit;
using xRetry.v3;

namespace AiRaccoon.Tests.Integration.Ingestion;

/// <summary>A file's chunks are written after chunking, in bounded transactions.</summary>
[Trait(TestCategories.Category, TestCategories.Integration)]
[Trait(TestCategories.Speed, TestCategories.Fast)]
public sealed class FileInsertTransactionTests : IDisposable
{
    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(10);
    private readonly string _dataRoot = TestData.CreateTempRoot("airaccoon-insert-tx");
    private readonly SqliteConnectionFactory _factory;
    private readonly FakeTimeProvider _time = new(new DateTimeOffset(2026, 1, 15, 12, 0, 0, TimeSpan.Zero));

    public FileInsertTransactionTests()
    {
        var options = TestData.CreateInfrastructureOptions(_dataRoot);
        _factory = new SqliteConnectionFactory(options, NullKeyProvider.Resolver(options));
    }

    public void Dispose() => TestData.DeleteTempRoot(_dataRoot);

    [RetryTheory]
    [InlineData("acme", 50, 1)]
    [InlineData("acme", 450, 3)]
    [InlineData(SharedProjectScope.Id, 450, 1)]
    public async Task AMemoryFile_IsInsertedInBoundedCommits(string projectId, int chunks, int expectedCommits)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var connection = await OpenScopedAsync(ct);
        var file = await WriteFileAsync("notes.md", ct);
        using var commits = new InsertCommitCounter(connection);

        await MemoryIngestor(new StubChunker(Texts(chunks))).IngestFileAsync(connection, projectId, file, null, ct);

        (await CountAsync(connection, "entries")).ShouldBe(chunks);
        commits.Count.ShouldBe(expectedCommits);
    }

    [RetryTheory]
    [InlineData(50, 1)]
    [InlineData(450, 3)]
    public async Task ACodeFile_IsInsertedInBoundedCommits(int chunks, int expectedCommits)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var connection = await OpenScopedAsync(ct);
        var file = await WriteFileAsync("Program.cs", ct);
        using var commits = new InsertCommitCounter(connection);

        await CodeIngestor(new StubChunker(Texts(chunks))).IngestFileAsync(connection, "acme", file, ct);

        (await CountAsync(connection, "code_entries")).ShouldBe(chunks);
        commits.Count.ShouldBe(expectedCommits);
    }

    [RetryTheory]
    [InlineData("acme", "notes.md")]
    [InlineData(SharedProjectScope.Id, "notes.md")]
    [InlineData("acme", "Program.cs")]
    public async Task WhileTheChunkerRuns_AnotherConnectionCanWrite(string projectId, string fileName)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var connection = await OpenScopedAsync(ct);
        await using var probe = await _factory.OpenBankAsync(ct);
        await probe.ExecuteAsync("PRAGMA busy_timeout = 200");
        var file = await WriteFileAsync(fileName, ct);
        using var release = new ManualResetEventSlim();
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var chunker = new StubChunker(Texts(1), () =>
        {
            entered.TrySetResult();
            release.Wait(Limit, ct);
        });

        var ingest = Task.Run(async () =>
        {
            if (fileName.EndsWith(".cs", StringComparison.Ordinal))
            {
                await CodeIngestor(chunker).IngestFileAsync(connection, projectId, file, ct);
            }
            else
            {
                await MemoryIngestor(chunker).IngestFileAsync(connection, projectId, file, null, ct);
            }
        }, ct);
        await entered.Task.WaitAsync(Limit, ct);

        try
        {
            await probe.ExecuteAsync("BEGIN IMMEDIATE");
            await probe.ExecuteAsync("COMMIT");
        }
        finally
        {
            release.Set();
            await ingest.WaitAsync(Limit, ct);
        }
    }

    [RetryFact]
    public async Task ASharedOwnershipConflictOnALateChunk_LeavesNoRowOfTheFile()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var connection = await OpenScopedAsync(ct);
        var file = await WriteFileAsync("notes.md", ct);
        var texts = Texts(450);
        await MemoryIngestor(new StubChunker([texts[300]]))
            .IngestFileAsync(connection, SharedProjectScope.Id, file, null, ct);
        await connection.ExecuteAsync("UPDATE entries SET project_id = 'other'");

        var ex = await Should.ThrowAsync<ArgumentException>(() => MemoryIngestor(new StubChunker(texts))
            .IngestFileAsync(connection, SharedProjectScope.Id, file, null, ct));

        ex.Message.ShouldContain("shared-project-conflict");
        (await CountAsync(connection, "entries")).ShouldBe(1, "only the other owner's row may remain");
    }

    private async Task<SqliteConnection> OpenScopedAsync(CancellationToken cancellationToken)
    {
        var connection = await _factory.OpenBankAsync(cancellationToken);
        await connection.ExecuteAsync("INSERT INTO settings (key, value) VALUES (@key, @value)",
            new { key = IngestScopeKeys.ScopeGlobal, value = IngestScopeKeys.Serialize([_dataRoot]) });
        return connection;
    }

    private async Task<string> WriteFileAsync(string name, CancellationToken cancellationToken)
    {
        var path = Path.Combine(_dataRoot, name);
        await File.WriteAllTextAsync(path, "content the stub chunker ignores", cancellationToken);
        return path;
    }

    private FileIngestor MemoryIngestor(IChunker chunker) =>
        new(new FileTypeMatcher([new StubHandler(chunker)]), new SqliteMemorySourceStore(_factory), _time,
            TestData.CreateEmbeddingService(), NullIgnoreRulesProvider.Instance, NullCodeFileTypeMatcher.Instance,
            NullCodeIngestor.Instance, NullWatchStore.Instance, NullEmbedDrainPump.Instance, new IndexableFileWalk(),
            TestData.SharedScope, new EntryKindClassifier());

    private CodeIngestor CodeIngestor(ICodeChunker chunker) => new(new CodeFileTypeMatcher(), chunker, _time);

    private static string[] Texts(int count) => Enumerable.Range(0, count).Select(i => $"chunk number {i}").ToArray();

    private static Task<int> CountAsync(SqliteConnection connection, string table) =>
        connection.ExecuteScalarAsync<int>($"SELECT count(*) FROM {table}");

    private sealed class StubChunker(IReadOnlyList<string> texts, Action? onChunk = null) : IChunker, ICodeChunker
    {
        public IReadOnlyList<string> Chunk(string text, int maxTokens, int overlayTokens = 0, TokenCount? countTokens = null)
        {
            onChunk?.Invoke();
            return texts;
        }

        IReadOnlyList<CodeChunk> ICodeChunker.Chunk(string text)
        {
            onChunk?.Invoke();
            return texts.Select((chunk, i) => new CodeChunk(chunk, i + 1, i + 1)).ToList();
        }
    }

    private sealed class StubHandler(IChunker chunker) : IFileTypeHandler
    {
        public string Name => "Stub";

        public IReadOnlySet<string> Extensions { get; } = new HashSet<string> { ".md" };

        public IChunker Chunker { get; } = chunker;
    }

    /// <summary>Counts the commits on one connection that inserted a chunk row.</summary>
    private sealed class InsertCommitCounter : IDisposable
    {
        private readonly sqlite3 _handle;
        private bool _inserted;

        public InsertCommitCounter(SqliteConnection connection)
        {
            _handle = connection.Handle!;
            raw.sqlite3_update_hook(_handle, (object _, int type, utf8z _, utf8z table, long _) =>
            {
                if (type == raw.SQLITE_INSERT && table.utf8_to_string() is "entries" or "code_entries")
                {
                    _inserted = true;
                }
            }, null);
            raw.sqlite3_commit_hook(_handle, _ =>
            {
                if (_inserted)
                {
                    Count++;
                    _inserted = false;
                }

                return 0;
            }, null);
        }

        public int Count { get; private set; }

        public void Dispose()
        {
            raw.sqlite3_update_hook(_handle, (delegate_update?)null, null);
            raw.sqlite3_commit_hook(_handle, null, null);
        }
    }
}
