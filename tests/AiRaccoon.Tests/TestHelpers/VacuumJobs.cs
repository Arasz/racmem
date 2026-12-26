using AiRaccoon.Infrastructure.Maintenance;
using Microsoft.Data.Sqlite;

namespace AiRaccoon.Tests.TestHelpers;

/// <summary>A vacuum job for tests that are about what a VACUUM does, not about when it is due.</summary>
public static class VacuumJobs
{
    public static VacuumJob Ungated() => new(TimeProvider.System, new NoBacklog());

    public sealed class NoBacklog : IBankBacklog
    {
        public ValueTask<bool> ExistsAsync(SqliteConnection connection, CancellationToken cancellationToken) =>
            ValueTask.FromResult(false);
    }
}
