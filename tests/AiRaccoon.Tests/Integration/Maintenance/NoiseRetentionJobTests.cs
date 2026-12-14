using AiRaccoon.Core.Memory;
using AiRaccoon.Core.Memory.Filtering;
using AiRaccoon.Infrastructure.Maintenance;
using AiRaccoon.Infrastructure.Sqlite;
using AiRaccoon.Tests.Unit.Observability;
using Microsoft.Extensions.Logging.Testing;
using Microsoft.Extensions.Time.Testing;
using Shouldly;
using xRetry.v3;
using Xunit;

namespace AiRaccoon.Tests.Integration.Maintenance;

/// <summary>
///     Criterion 2 (this task): the maintenance pass purges noise_entries past their retention
///     setting and leaves newer rows — the ADR-0029 TTL that was promised and never built.
/// </summary>
[Trait(TestCategories.Category, TestCategories.Integration)]
[Trait(TestCategories.Speed, TestCategories.Fast)]
public sealed class NoiseRetentionJobTests : IDisposable
{
    private static readonly DateTimeOffset FixedNow = new(2026, 8, 7, 12, 0, 0, TimeSpan.Zero);

    private readonly string _dataRoot = TestData.CreateTempRoot("bank-maintenance-noise-purge");
    private readonly SqliteConnectionFactory _factory;
    private readonly FakeTimeProvider _time;
    private readonly FakeLogger<NoiseRetentionJob> _logger;
    private readonly INoiseEntryStore _noiseEntryStore;
    private readonly NoiseRetentionJob _job;

    public NoiseRetentionJobTests()
    {
        var options = TestData.CreateInfrastructureOptions(_dataRoot);
        _factory = new SqliteConnectionFactory(options, NullKeyProvider.Resolver(options));
        _time = new FakeTimeProvider(FixedNow);
        _logger = new FakeLogger<NoiseRetentionJob>();
        _noiseEntryStore = new SqliteNoiseEntryStore(_factory);
        _job = new NoiseRetentionJob(_noiseEntryStore, _time, _logger);
    }

    public void Dispose()
    {
        Directory.Delete(_dataRoot, true);
    }

    [RetryFact]
    public async Task Run_PurgesExpiredNoiseEntries_LeavesNewerRowsUntouched()
    {
        var now = FixedNow.ToUnixTimeSeconds();
        await _noiseEntryStore.RecordAsync(new MemoryWriteRequest("proj-1", "expired noise"), "policy-a",
            expiresAtUnixSeconds: now - 1, nowUnixSeconds: now - 100, TestContext.Current.CancellationToken);
        await _noiseEntryStore.RecordAsync(new MemoryWriteRequest("proj-1", "fresh noise"), "policy-a",
            expiresAtUnixSeconds: now + 100_000, nowUnixSeconds: now, TestContext.Current.CancellationToken);

        await RunJobAsync(_job);

        var remaining = await _noiseEntryStore.ListRecentAsync(10, TestContext.Current.CancellationToken);
        remaining.Count.ShouldBe(1);
        remaining[0].RequestContent.ShouldBe("fresh noise");
    }

    [RetryFact]
    public async Task Run_NothingExpired_LeavesEverythingUntouched()
    {
        var now = FixedNow.ToUnixTimeSeconds();
        await _noiseEntryStore.RecordAsync(new MemoryWriteRequest("proj-1", "fresh noise"), "policy-a",
            expiresAtUnixSeconds: now + 100_000, nowUnixSeconds: now, TestContext.Current.CancellationToken);

        await RunJobAsync(_job);

        var remaining = await _noiseEntryStore.ListRecentAsync(10, TestContext.Current.CancellationToken);
        remaining.Count.ShouldBe(1);
    }

    /// <summary>A purge failure must not abort the checkpoint/vacuum pass — same silent-failure discipline as the pending-embed retry sweep.</summary>
    [RetryFact]
    public async Task Run_PurgeThrows_IsLogged_AndTheJobSucceeds()
    {
        var job = new NoiseRetentionJob(new ThrowingNoiseEntryStore(), _time, _logger);

        await Should.NotThrowAsync(() => RunJobAsync(job));

        _logger.Collector.GetSnapshot().ShouldContain(r => r.Id.Id == 521);
    }

    private async Task RunJobAsync(NoiseRetentionJob job)
    {
        await using var connection = await _factory.OpenBankAsync(TestContext.Current.CancellationToken);
        await job.RunAsync(connection, TestContext.Current.CancellationToken);
    }

    private sealed class ThrowingNoiseEntryStore : INoiseEntryStore
    {
        public Task RecordAsync(MemoryWriteRequest request, string policyName, long expiresAtUnixSeconds,
            long nowUnixSeconds, CancellationToken cancellationToken = default) => Task.CompletedTask;

        public Task<NoiseEntrySummary> SummarizeAsync(CancellationToken cancellationToken = default) =>
            Task.FromResult(new NoiseEntrySummary(0, new Dictionary<string, int>()));

        public Task<IReadOnlyList<NoiseEntry>> ListRecentAsync(int limit, CancellationToken cancellationToken = default) =>
            Task.FromResult<IReadOnlyList<NoiseEntry>>([]);

        public Task<int> PurgeExpiredAsync(long nowUnixSeconds, CancellationToken cancellationToken = default) =>
            throw new InvalidOperationException("purge boom");
    }
}
