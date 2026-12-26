using Microsoft.Data.Sqlite;

namespace AiRaccoon.Infrastructure.Maintenance;

/// <summary>Whether background work is waiting that a VACUUM would delay.</summary>
public interface IBankBacklog
{
    /// <summary>True when a digest is pending, or a corpus that has an engine has a row it can still embed.</summary>
    ValueTask<bool> ExistsAsync(SqliteConnection connection, CancellationToken cancellationToken);
}
