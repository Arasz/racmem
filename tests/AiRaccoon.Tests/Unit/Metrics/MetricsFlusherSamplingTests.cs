using AiRaccoon.Infrastructure.Execution;
using AiRaccoon.Core.EventPump;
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

/// <summary>A flush turn samples the process and saves the samples with the buffered rows.</summary>
[Trait(TestCategories.Category, TestCategories.Unit)]
[Trait(TestCategories.Speed, TestCategories.Fast)]
public sealed class MetricsFlusherSamplingTests
{
    private static readonly TimeSpan Deadline = TimeSpan.FromSeconds(10);
    private static readonly DateTimeOffset Now = new(2026, 1, 15, 12, 0, 0, TimeSpan.Zero);

    [Fact]
    public async Task ATurn_SamplesOnTheFirstTick_ThenOnceEveryFiveMinutes()
    {
        var ct = TestContext.Current.CancellationToken;
        var time = new FakeTimeProvider(Now);
        var sampler = new TimedSample(time);
        var pump = new EventPump<MetricsFlushRequest>(new PumpTopic(1, 1, true));
        var flusher = new MetricsFlusher(new MeasurementBuffer(100), new RecordingStore(), new InMemorySettings(), time,
            TestTelemetry.None, pump,
            NullLogger<MetricsFlusher>.Instance, sampler);
        var topic = flusher.CreateTopic();

        for (var tick = 1; sampler.At.Count < 2 && tick <= 30; tick++)
        {
            await TickAsync(time, topic, pump, ct);
        }

        sampler.At.Count.ShouldBe(2);
        (sampler.At[1] - sampler.At[0]).ShouldBeInRange(TimeSpan.FromMinutes(5), TimeSpan.FromMinutes(6));
    }

    private static async Task TickAsync(FakeTimeProvider time, ILaneTopic topic,
        EventPump<MetricsFlushRequest> pump, CancellationToken ct)
    {
        time.Advance(TimeSpan.FromSeconds(30));
        pump.TryEnqueue(new MetricsFlushRequest());
        await topic.RunOneAsync(ct);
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
    public async Task ATurn_WhenTheSampleThrows_StillSavesBufferedRows()
    {
        var ct = TestContext.Current.CancellationToken;
        var time = new FakeTimeProvider(Now);
        var buffer = new MeasurementBuffer(100);
        var store = new RecordingStore();
        var pump = new EventPump<MetricsFlushRequest>(new PumpTopic(1, 1, true));
        var flusher = new MetricsFlusher(buffer, store, new InMemorySettings(), time, TestTelemetry.None,
            pump,
            NullLogger<MetricsFlusher>.Instance, new ThrowingSample());
        var topic = flusher.CreateTopic();
        buffer.TryEnqueue(new Measurement("test.real", MeasurementKind.Gauge, 1, "count", Now));

        for (var tick = 1; tick <= 2; tick++)
        {
            await TickAsync(time, topic, pump, ct);
        }

        store.Saved.Count(m => m.Name == "test.real").ShouldBe(1);
    }

    [Fact]
    public async Task ATurn_WhenSampleRowsAreDropped_RecordsTheLossCounter()
    {
        var ct = TestContext.Current.CancellationToken;
        var time = new FakeTimeProvider(Now);
        var store = new RecordingStore();
        var settings = new InMemorySettings();
        await settings.SetSettingAsync(MetricsConfigKeys.BufferCapacityGlobal, "1", ct);
        var pump = new EventPump<MetricsFlushRequest>(new PumpTopic(1, 1, true));
        var flusher = new MetricsFlusher(new MeasurementBuffer(1), store, settings, time,
            TestTelemetry.None, pump,
            NullLogger<MetricsFlusher>.Instance, new TwoSamples());
        var topic = flusher.CreateTopic();

        await TickAsync(time, topic, pump, ct);

        store.Saved.Where(m => m.Name == "metrics.dropped").ShouldHaveSingleItem().Value.ShouldBe(1);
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
    public async Task ATurn_RecordsWorkOnItsSpan_OnlyWhenATickHoldsMoreThanSamples(bool realRow, int spansWithWork)
    {
        var ct = TestContext.Current.CancellationToken;
        var time = new FakeTimeProvider(Now);
        var buffer = new MeasurementBuffer(100);
        var telemetry = new WorkCountingTelemetry();
        var store = new RecordingStore();
        var pump = new EventPump<MetricsFlushRequest>(new PumpTopic(1, 1, true));
        var flusher = new MetricsFlusher(buffer, store, new InMemorySettings(), time, telemetry,
            pump,
            NullLogger<MetricsFlusher>.Instance, new OneSample());
        var topic = flusher.CreateTopic();
        if (realRow)
        {
            buffer.TryEnqueue(new Measurement("test.real", MeasurementKind.Gauge, 1, "count", Now));
        }

        await TickAsync(time, topic, pump, ct);

        telemetry.WorkNoted.ShouldBe(spansWithWork);
        store.Saved.Any(m => m.Name.StartsWith("metrics.", StringComparison.Ordinal)).ShouldBe(realRow);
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
