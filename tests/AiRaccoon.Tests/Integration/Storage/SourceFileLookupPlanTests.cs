using AiRaccoon.Tests.TestHelpers;
using AiRaccoon.Core.Setup;
using AiRaccoon.Infrastructure.Maintenance;
using AiRaccoon.Infrastructure.Options;
using AiRaccoon.Infrastructure.Sqlite;
using Dapper;
using Shouldly;
using Xunit;
using xRetry.v3;

namespace AiRaccoon.Tests.Integration.Storage;

/// <summary>
///     Every digest and every memory write looks up the rows of one source file. That lookup must seek,
///     because a scan of an encrypted bank decrypts every page it reads.
/// </summary>
[Trait(TestCategories.Category, TestCategories.Integration)]
[Trait(TestCategories.Speed, TestCategories.Slow)]
public sealed class SourceFileLookupPlanTests : IDisposable
{
    private const string SeedRows = """
        WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 2000)
        INSERT INTO entries (hash, path, value, source_file, scope, project_id, created_at, updated_at)
        SELECT 'h' || i, '/repo/' || (i / 10), 'body ' || i,
               CASE WHEN i % 4 = 0 THEN NULL ELSE '/repo/' || (i / 10) END, 'project', 'acme', 1, 1 FROM n;
        """;

    private readonly string _dataRoot = TestData.CreateTempRoot("airaccoon-source-file-plan-tests");
    private readonly SqliteConnectionFactory _factory;

    public SourceFileLookupPlanTests()
    {
        var options = new InfrastructureOptions { DataRoot = _dataRoot, Rid = "osx-arm64", Scope = InstallScope.User };
        _factory = new SqliteConnectionFactory(options, NullKeyProvider.Resolver(options));
    }

    public void Dispose() => TestData.DeleteTempRoot(_dataRoot);

    [RetryTheory]
    [InlineData(nameof(MemorySql.SelectCitingRows))]
    [InlineData(nameof(MemorySql.RecomputeChunkColumnsForContext))]
    public async Task SourceFileLookup_SeeksTheSourceFileIndex(string statement)
    {
        var ct = TestContext.Current.CancellationToken;
        var sql = (string)typeof(MemorySql).GetField(statement)!.GetValue(null)!;
        await using (var seed = await _factory.OpenBankAsync(ct))
        {
            await seed.ExecuteAsync(new CommandDefinition(SeedRows, cancellationToken: ct));
            await VacuumJobs.Ungated().RunAsync(seed, ct);
        }

        await using var connection = await _factory.OpenBankAsync(ct);
        var plan = (await connection.QueryAsync<(long Id, long Parent, long NotUsed, string Detail)>(
                new CommandDefinition($"EXPLAIN QUERY PLAN {sql}",
                    new
                    {
                        path = "/repo/7", sourceFile = "/repo/7", ctx = "project:acme",
                        workspace_id = (string?)null, scope = "project", project_id = "acme", context_label = (string?)null
                    },
                    cancellationToken: ct)))
            .Select(r => r.Detail).ToList();

        plan.ShouldContain(
            d => d.StartsWith("SEARCH ", StringComparison.Ordinal)
                 && d.Contains("idx_entries_source_file (source_file=?", StringComparison.Ordinal),
            string.Join(" | ", plan));
        plan.ShouldNotContain(d => d == "SCAN entries", string.Join(" | ", plan));
    }

    [RetryFact]
    public async Task EnsureAsync_OnACurrentBankStampedByAnOlderSchema_AddsTheSourceFileIndex()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var connection = await _factory.OpenBankAsync(ct);
        await connection.ExecuteAsync(new CommandDefinition(
            "DROP INDEX idx_entries_source_file; PRAGMA application_id = 1", cancellationToken: ct));

        await MemorySchema.EnsureAsync(connection, ct);

        (await connection.ExecuteScalarAsync<long>(new CommandDefinition(
                "SELECT count(*) FROM sqlite_master WHERE type = 'index' AND name = 'idx_entries_source_file'",
                cancellationToken: ct)))
            .ShouldBe(1);
    }
}
