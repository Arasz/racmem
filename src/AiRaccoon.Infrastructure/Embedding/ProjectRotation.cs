using AiRaccoon.Infrastructure.Sqlite;
using Dapper;
using Microsoft.Data.Sqlite;

namespace AiRaccoon.Infrastructure.Embedding;

/// <summary>A pending row the drain can rotate by project.</summary>
internal interface IPendingRow
{
    long Id { get; }

    string? ProjectId { get; }
}

/// <summary>
///     Takes pending rows project by project: each batch starts after the last project of the batch before,
///     and wraps to the start when it is short, so a short batch still means nothing is left. One lane reads it.
/// </summary>
internal sealed class ProjectRotation(string afterSql, string allSql)
{
    private string _after = "";

    public async Task<List<TRow>> SelectAsync<TRow>(SqliteConnection connection, int limit,
        CancellationToken cancellationToken) where TRow : IPendingRow
    {
        var rows = (await connection.QueryAsync<TRow>(Sql.Def(afterSql, new { after = _after, limit },
            cancellationToken))).ToList();
        if (rows.Count < limit)
        {
            var taken = rows.Select(row => row.Id).ToHashSet();
            var wrapped = await connection.QueryAsync<TRow>(Sql.Def(allSql, new { limit }, cancellationToken));
            rows.AddRange(wrapped.Where(row => !taken.Contains(row.Id)).Take(limit - rows.Count));
        }

        if (rows.Count > 0)
        {
            _after = rows[^1].ProjectId ?? "";
        }

        return rows;
    }
}
