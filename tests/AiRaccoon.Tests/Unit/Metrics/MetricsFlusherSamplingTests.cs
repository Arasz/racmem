using AiRaccoon.Tests.TestHelpers;
using AiRaccoon.Core.Memory;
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
    private static readonly TimeSpan Deadline = TimeSpan.FromSeconds(10);
    private static readonly DateTimeOffset Now = new(2026, 1, 15, 12, 0, 0, TimeSpan.Zero);

    [Fact]
    public async Task ExecuteAsync_SamplesOnTheFirstTick_ThenOnceEveryFiveMinutes()
    {
        var ct = TestContext.Current.CancellationToken;
        var time = new FakeTimeProvider(Now);
        var sampler = new TimedSample(time);
        var flusher = new MetricsFlusher(new MeasurementBuffer(100), new RecordingStore(), new InMemorySettings(), time,
            TestTelemetry.None, NullLogger<MetricsFlusher>.Instance, sampler);
        await flusher.StartAsync(ct);
        await flusher.TimerArmed.WaitAsync(1, ct).WaitAsync(Deadline, ct);

        for (var tick = 1; sampler.At.Count < 2 && tick <= 30; tick++)
        {
            await TickAsync(time, flusher, tick, ct);
        }

        sampler.At.Count.ShouldBe(2);
        (sampler.At[1] - sampler.At[0]).ShouldBeInRange(TimeSpan.FromMinutes(5), TimeSpan.FromMinutes(6));
        await flusher.StopAsync(ct);
    }

    /// <summary>The loop re-arms its timer after it signals, so one advance can be lost.</summary>
    private static async Task TickAsync(FakeTimeProvider time, MetricsFlusher flusher, long flush, CancellationToken ct)
    {
        for (var attempt = 0; attempt < 20; attempt++)
        {
            time.Advance(TimeSpan.FromSeconds(30));
            if (await flusher.Flushes.WaitAsync(flush, TimeSpan.FromMilliseconds(500), ct))
            {
                return;
            }
        }

        throw new TimeoutException($"flush {flush} never happened");
    }

    private sealed class TimedSample(FakeTimeProvider time) : IRuntimeSampler
    {
        public List<DateTimeOffset> At { get; } = [];

        public IReadOnlyList<Measurement> Sample()
        {
            At.Add(time.GetUtcNow());
            return [];
        }
    }

    [Fact]
    public async Task ExecuteAsync_WhenTheSampleThrows_StillSavesBufferedRows_AndKeepsFlushing()
    {
        var ct = TestContext.Current.CancellationToken;
        var time = new FakeTimeProvider(Now);
        var buffer = new MeasurementBuffer(100);
        var store = new RecordingStore();
        var flusher = new MetricsFlusher(buffer, store, new InMemorySettings(), time, TestTelemetry.None,
            NullLogger<MetricsFlusher>.Instance, new ThrowingSample());
        await flusher.StartAsync(ct);
        await flusher.TimerArmed.WaitAsync(1, ct).WaitAsync(Deadline, ct);
        buffer.TryEnqueue(new Measurement("test.real", MeasurementKind.Gauge, 1, "count", Now));

        for (var tick = 1; tick <= 2; tick++)
        {
            await TickAsync(time, flusher, tick, ct);
        }

        store.Saved.Count(m => m.Name == "test.real").ShouldBe(1);
        flusher.ExecuteTask!.IsCompleted.ShouldBeFalse();
        await flusher.StopAsync(ct);
    }

    [Fact]
    public async Task ExecuteAsync_WhenSampleRowsAreDropped_RecordsTheLossCounter()
    {
        var ct = TestContext.Current.CancellationToken;
        var time = new FakeTimeProvider(Now);
        var store = new RecordingStore();
        var settings = new InMemorySettings();
        await settings.SetSettingAsync(MetricsConfigKeys.BufferCapacityGlobal, "1", ct);
        var flusher = new MetricsFlusher(new MeasurementBuffer(1), store, settings, time,
            TestTelemetry.None, NullLogger<MetricsFlusher>.Instance, new TwoSamples());
        await flusher.StartAsync(ct);
        await flusher.TimerArmed.WaitAsync(1, ct).WaitAsync(Deadline, ct);

        await TickAsync(time, flusher, 1, ct);

        store.Saved.Where(m => m.Name == "metrics.dropped").ShouldHaveSingleItem().Value.ShouldBe(1);
        await flusher.StopAsync(ct);
    }

    private sealed class TwoSamples : IRuntimeSampler
    {
        public IReadOnlyList<Measurement> Sample() =>
        [
            new Measurement("dotnet.test.first", MeasurementKind.Gauge, 1, "count", Now),
            new Measurement("dotnet.test.second", MeasurementKind.Gauge, 1, "count", Now)
        ];
    }

    private sealed class ThrowingSample : IRuntimeSampler
    {
        public IReadOnlyList<Measurement> Sample() => throw new InvalidOperationException("no sample");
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
        await flusher.TimerArmed.WaitAsync(1, ct).WaitAsync(Deadline, ct);
        if (realRow)
        {
            buffer.TryEnqueue(new Measurement("test.real", MeasurementKind.Gauge, 1, "count", Now));
        }

        await TickAsync(time, flusher, 1, ct);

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
