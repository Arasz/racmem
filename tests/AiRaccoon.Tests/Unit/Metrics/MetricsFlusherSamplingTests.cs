using AiRaccoon.Tests.TestHelpers;
using AiRaccoon.Core.Metrics;
using AiRaccoon.Core.Observability;
using AiRaccoon.Infrastructure.Metrics;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Time.Testing;
using Shouldly;
using Xunit;

namespace AiRaccoon.Tests.Unit.Metrics;

/// <summary>The flush loop samples the process once per tick and saves the samples with the buffered rows.</summary>
[Trait(TestCategories.Category, TestCategories.Unit)]
[Trait(TestCategories.Speed, TestCategories.Fast)]
public sealed class MetricsFlusherSamplingTests
{
    private static readonly DateTimeOffset Now = new(2026, 1, 15, 12, 0, 0, TimeSpan.Zero);

    [Fact]
    public async Task ExecuteAsync_OnEachTick_SavesOneSampleSet()
    {
        var ct = TestContext.Current.CancellationToken;
        var time = new FakeTimeProvider(Now);
        var store = new RecordingStore();
        var flusher = new MetricsFlusher(new MeasurementBuffer(100), store, new InMemorySettings(), time,
            TestTelemetry.None, NullLogger<MetricsFlusher>.Instance, new OneSample());
        await flusher.StartAsync(ct);
        await flusher.TimerArmed.WaitAsync(1, ct);

        for (var tick = 1; tick <= 2; tick++)
        {
            time.Advance(TimeSpan.FromSeconds(30));
            await flusher.Flushes.WaitAsync(tick, ct);
        }

        store.Saved.Count(m => m.Name == "dotnet.test.sample").ShouldBe(2);
        await flusher.StopAsync(ct);
    }

    [Theory]
    [InlineData(false, 0)]
    [InlineData(true, 1)]
    public async Task ExecuteAsync_RecordsWorkOnItsSpan_OnlyWhenATickHoldsMoreThanSamples(bool realRow, int spansWithWork)
    {
        var ct = TestContext.Current.CancellationToken;
        var time = new FakeTimeProvider(Now);
        var buffer = new MeasurementBuffer(100);
        var telemetry = new WorkCountingTelemetry();
        var store = new RecordingStore();
        var flusher = new MetricsFlusher(buffer, store, new InMemorySettings(), time, telemetry,
            NullLogger<MetricsFlusher>.Instance, new OneSample());
        await flusher.StartAsync(ct);
        await flusher.TimerArmed.WaitAsync(1, ct);
        if (realRow)
        {
            buffer.TryEnqueue(new Measurement("test.real", MeasurementKind.Gauge, 1, "count", Now));
        }

        time.Advance(TimeSpan.FromSeconds(30));
        await flusher.Flushes.WaitAsync(1, ct);

        telemetry.WorkNoted.ShouldBe(spansWithWork);
        store.Saved.Any(m => m.Name.StartsWith("metrics.", StringComparison.Ordinal)).ShouldBe(realRow);
        await flusher.StopAsync(ct);
    }

    private sealed class WorkCountingTelemetry : IOperationTelemetry, IOperationScope
    {
        public int WorkNoted { get; private set; }

        public IOperationScope Begin(string operation) => this;

        public void Tag(string key, string value) { }

        public void NoteWork() => WorkNoted++;

        public void RecordRows(long rows) { }

        public void Succeeded() { }

        public void Failed(Exception exception) { }

        public void PartiallyFailed(int failureCount) { }

        public void Dispose() { }
    }

    private sealed class OneSample : IRuntimeSampler
    {
        public IReadOnlyList<Measurement> Sample() =>
            [new Measurement("dotnet.test.sample", MeasurementKind.Gauge, 1, "count", Now)];
    }

    private sealed class RecordingStore : IMetricsStore
    {
        public List<Measurement> Saved { get; } = [];

        public Task<MetricsSaveResult> SaveBatchAsync(IReadOnlyList<Measurement> measurements,
            CancellationToken cancellationToken = default)
        {
            Saved.AddRange(measurements);
            return Task.FromResult(new MetricsSaveResult(measurements.Count, measurements.Count, null));
        }
    }
}
