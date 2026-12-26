using AiRaccoon.Infrastructure.Embedding;
using AiRaccoon.Infrastructure.Sqlite;
using Dapper;
using Microsoft.Data.Sqlite;

namespace AiRaccoon.Infrastructure.Maintenance;

/// <inheritdoc />
public sealed class BankBacklog(IEntryEmbedder entries, ICodeEmbedder code, Func<bool> hasPendingDigests) : IBankBacklog
{
    public async ValueTask<bool> ExistsAsync(SqliteConnection connection, CancellationToken cancellationToken)
    {
        if (hasPendingDigests())
        {
            return true;
        }

        // Without an engine a corpus keeps its pending rows for ever, so they are not a backlog.
        var settings = await entries.ReadSettingsAsync(connection, cancellationToken);
        if (!string.IsNullOrWhiteSpace(settings.Provider)
            && await connection.ExecuteScalarAsync<bool>(new CommandDefinition(
                MemorySql.HasPendingEmbed, cancellationToken: cancellationToken)))
        {
            return true;
        }

        return await code.HasPendingWorkAsync(connection, cancellationToken);
    }
}
