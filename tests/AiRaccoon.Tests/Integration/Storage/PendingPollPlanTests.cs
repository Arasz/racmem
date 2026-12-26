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
///     The 15 s maintenance poll asks whether a row waits for an embedding. It runs on idle servers,
///     so it must seek the embed_state index even after ANALYZE has seen only embedded rows.
/// </summary>
[Trait(TestCategories.Category, TestCategories.Integration)]
[Trait(TestCategories.Speed, TestCategories.Slow)]
public sealed class PendingPollPlanTests : IDisposable
{
    private const string SeedEmbeddedRows = """
        WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 2000)
        INSERT INTO entries (hash, path, value, scope, project_id, created_at, updated_at, embed_state)
        SELECT 'h' || i, '/repo/' || i, 'body ' || i, 'project', 'acme', 1, 1, 'embedded' FROM n;

        WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 2000)
        INSERT INTO code_entries (hash, path, value, source_file, line_start, line_end, project_id, created_at, updated_at, embed_state)
        SELECT 'c' || i, '/repo/' || i, 'body ' || i, '/repo/' || i, 1, 2, 'acme', 1, 1, 'embedded' FROM n;
        """;

    private readonly string _dataRoot = TestData.CreateTempRoot("airaccoon-pending-poll-tests");
    private readonly SqliteConnectionFactory _factory;

    public PendingPollPlanTests()
    {
        var options = new InfrastructureOptions { DataRoot = _dataRoot, Rid = "osx-arm64", Scope = InstallScope.User };
        _factory = new SqliteConnectionFactory(options, NullKeyProvider.Resolver(options));
    }

    public void Dispose() => TestData.DeleteTempRoot(_dataRoot);

    [RetryTheory]
    [InlineData(nameof(MemorySql.HasPendingEmbed), "idx_entries_embed_state")]
    [InlineData(nameof(MemorySql.HasPendingCodeEmbed), "idx_code_entries_embed_state")]
    public async Task PendingPoll_OnAnAnalyzedBankWithNothingPending_SeeksTheEmbedStateIndex(string statement, string index)
    {
        var ct = TestContext.Current.CancellationToken;
        var sql = (string)typeof(MemorySql).GetField(statement)!.GetValue(null)!;
        await using (var seed = await _factory.OpenBankAsync(ct))
        {
            await seed.ExecuteAsync(new CommandDefinition(SeedEmbeddedRows, cancellationToken: ct));
            await VacuumJobs.Ungated().RunAsync(seed, ct);
        }

        await using var connection = await _factory.OpenBankAsync(ct);
        var plan = (await connection.QueryAsync<(long Id, long Parent, long NotUsed, string Detail)>(
                new CommandDefinition($"EXPLAIN QUERY PLAN {sql}", cancellationToken: ct)))
            .Select(r => r.Detail).ToList();

        plan.ShouldContain(d => d.Contains(index, StringComparison.Ordinal), string.Join(" | ", plan));
    }

    [RetryTheory]
    [InlineData(nameof(MemorySql.SelectAllPendingForEmbed))]
    [InlineData(nameof(MemorySql.SelectAllPendingCodeForEmbed))]
    [InlineData(nameof(MemorySql.SelectPendingForEmbedAfterProject))]
    [InlineData(nameof(MemorySql.SelectPendingCodeForEmbedAfterProject))]
    public async Task PendingSelect_OnAnAnalyzedBank_NeitherScansNorSorts(string statement)
    {
        var ct = TestContext.Current.CancellationToken;
        var sql = (string)typeof(MemorySql).GetField(statement)!.GetValue(null)!;
        await using (var seed = await _factory.OpenBankAsync(ct))
        {
            await seed.ExecuteAsync(new CommandDefinition(SeedEmbeddedRows, cancellationToken: ct));
            await VacuumJobs.Ungated().RunAsync(seed, ct);
        }

        await using var connection = await _factory.OpenBankAsync(ct);
        var plan = (await connection.QueryAsync<(long Id, long Parent, long NotUsed, string Detail)>(
                new CommandDefinition($"EXPLAIN QUERY PLAN {sql}", new { limit = 128, after = "acme" },
                    cancellationToken: ct)))
            .Select(r => r.Detail).ToList();

        plan.ShouldNotContain(d => d.Contains("SCAN", StringComparison.Ordinal)
            || d.Contains("TEMP B-TREE", StringComparison.Ordinal), string.Join(" | ", plan));
    }
}
