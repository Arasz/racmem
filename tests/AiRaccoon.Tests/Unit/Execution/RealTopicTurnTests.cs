using System.Diagnostics;
using AiRaccoon.Core.EventPump;
using AiRaccoon.Core.Memory;
using AiRaccoon.Core.Metrics;
using AiRaccoon.Infrastructure.Degradation;
using AiRaccoon.Infrastructure.Embedding;
using AiRaccoon.Infrastructure.Execution;
using AiRaccoon.Infrastructure.Extraction;
using AiRaccoon.Infrastructure.Sqlite;
using AiRaccoon.Tests.TestHelpers;
using AiRaccoon.Tests.Unit.Observability;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Testing;
using Microsoft.Extensions.Time.Testing;
using NSubstitute;
using Shouldly;
using Xunit;

namespace AiRaccoon.Tests.Unit.Execution;

/// <summary>
///     The production topics (sweep, extraction, embed drain), built through <c>CreateTopic()</c>:
///     a turn runs on the lane's token, a shutdown is not a failure, and each turn reports its lag.
/// </summary>
[Trait(TestCategories.Category, TestCategories.Unit)]
[Trait(TestCategories.Speed, TestCategories.Fast)]
public sealed class RealTopicTurnTests : IDisposable
{
    public const string Sweep = "sweep";
    public const string Extraction = "extraction";
    public const string Embed = "embed.drain";

    private static readonly TimeSpan Patience = TimeSpan.FromSeconds(10);

    private readonly string _dataRoot = TestData.CreateTempRoot("real-topic-turn");
    private readonly FakeTimeProvider _time = new(new DateTimeOffset(2026, 1, 15, 12, 0, 0, TimeSpan.Zero));
    private readonly FakeLogger<RealTopicTurnTests> _log = new();
    private readonly RecordingMeasurementRecorder _measurements = new();

    public void Dispose() => TestData.DeleteTempRoot(_dataRoot);

    [Theory]
    [InlineData(Sweep, SweepTask.OperationName)]
    [InlineData(Extraction, ExtractionTask.OperationName)]
    [InlineData(Embed, EmbedDrainTurn.OperationName)]
    public async Task ATurnCancelledByShutdown_EndsCancelled_WithNoWarningAndNoFailedSpan(string topicName,
        string operation)
    {
        var ct = TestContext.Current.CancellationToken;
        using var probe = new BackgroundTelemetryProbe(operation);
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(ct);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var topic = CreateTopic(topicName, probe, async token =>
        {
            entered.TrySetResult();
            await Task.Delay(Timeout.InfiniteTimeSpan, token);
            return null;
        });

        var run = topic.RunOneAsync(stop.Token);
        await entered.Task.WaitAsync(Patience, ct);
        await stop.CancelAsync();

        // A handler that drops the token leaves the turn waiting, and this ends as a TimeoutException.
        await Should.ThrowAsync<OperationCanceledException>(() => run.WaitAsync(Patience, ct));
        run.IsCanceled.ShouldBeTrue();
        _log.Collector.GetSnapshot().Where(r => r.Level >= LogLevel.Warning).ShouldBeEmpty();
        probe.Spans.ShouldNotContain(span => span.Status == ActivityStatusCode.Error);
        probe.Durations.ShouldNotContain(d => Equals(d.Tags["result"], "error"));
    }

    [Fact]
    public async Task AnEmbedPassCancelledByItsOwnCode_WhileTheLaneRuns_IsAFailedPass()
    {
        var ct = TestContext.Current.CancellationToken;
        using var probe = new BackgroundTelemetryProbe(EmbedDrainTurn.OperationName);
        var topic = CreateTopic(Embed, probe, _ => throw new OperationCanceledException("not the lane's token"));

        (await topic.RunOneAsync(ct).WaitAsync(Patience, ct)).ShouldBeTrue();

        probe.Spans.ShouldHaveSingleItem().Status.ShouldBe(ActivityStatusCode.Error);
        _log.Collector.GetSnapshot().ShouldContain(r => r.Id.Id == 1005);
    }

    private Action _requeue = static () => { };

    // Each turn takes just under the topic's expected duration, so a shorter expectation shows as 544.
    [Theory]
    [InlineData(Sweep, 59, "scheduler.sweep.lag")]
    [InlineData(Extraction, 299, "scheduler.extraction.lag")]
    [InlineData(Embed, 599, "scheduler.embed.drain.lag")]
    public async Task ATurnWithinItsExpectedTime_ReportsItsLagOnce_AndNoOverrun(string topicName, int seconds,
        string metric)
    {
        var ct = TestContext.Current.CancellationToken;
        using var probe = new BackgroundTelemetryProbe(topicName);
        var advanced = false;
        var topic = CreateTopic(topicName, probe, _ =>
        {
            if (!advanced)
            {
                advanced = true;
                _time.Advance(TimeSpan.FromSeconds(seconds));
                // A request that waits behind the turn is what makes the lag change.
                _requeue();
            }

            return Task.FromResult<string?>(null);
        });

        (await topic.RunOneAsync(ct).WaitAsync(Patience, ct)).ShouldBeTrue();

        advanced.ShouldBeTrue();
        _measurements.Recorded.Select(m => m.Name).Where(n => n.EndsWith(".lag", StringComparison.Ordinal))
            .ShouldBe([metric]);
        _log.Collector.GetSnapshot().ShouldNotContain(r => r.Id.Id == 544);
    }

    /// <summary>The production topic, one request queued, with every settings read going to <paramref name="read" />.</summary>
    private ILaneTopic CreateTopic(string topicName, BackgroundTelemetryProbe probe,
        Func<CancellationToken, Task<string?>> read)
    {
        var store = new HookStore(read);
        switch (topicName)
        {
            case Sweep:
            {
                var pump = TestData.NewRequestPump<SweepRequest>();
                pump.TryEnqueue(new SweepRequest());
                _requeue = () => pump.TryEnqueue(new SweepRequest());
                return new SweepTask(store, new SweepService(store, _time), pump, _time, _measurements,
                    probe.Telemetry, Logger<SweepTask>()).CreateTopic();
            }

            case Extraction:
            {
                var pump = TestData.NewRequestPump<ExtractionRequest>();
                pump.TryEnqueue(new ExtractionRequest());
                _requeue = () => pump.TryEnqueue(new ExtractionRequest());
                var queue = new FakePromotionQueue();
                var runner = new SharedExtractionRunner(store, new SharedExtractionService(), queue, _time);
                return new ExtractionTask(store, runner, queue, pump, _time, _measurements, probe.Telemetry,
                    Logger<ExtractionTask>()).CreateTopic();
            }

            default:
            {
                var pump = TestData.NewEmbedDrainPump();
                pump.TryEnqueue(new EmbedDrainRequest(EmbedCorpus.Code));
                var options = TestData.CreateInfrastructureOptions(_dataRoot);
                var factory = new SqliteConnectionFactory(options, NullKeyProvider.Resolver(options));
                var embedder = TestData.CreateEntryEmbedder(TestData.CreateEmbeddingService(),
                    Substitute.For<IModelMigrationLease>(), _time, new VecDimensionReconciler());
                return new EmbedDrainTurn(pump, factory, embedder, new FakeCodeEmbedder(), store,
                    new EmbedDrainReporter(_measurements, _time), _time, probe.Telemetry,
                    Logger<EmbedDrainTurn>()).CreateTopic();
            }
        }
    }

    // One collector for the turn and its topic: both log to the logger the task was given.
    private Forwarding<T> Logger<T>() => new(_log);

    private sealed class Forwarding<T>(ILogger inner) : ILogger<T>
    {
        public IDisposable? BeginScope<TState>(TState state)
            where TState : notnull => inner.BeginScope(state);

        public bool IsEnabled(LogLevel logLevel) => inner.IsEnabled(logLevel);

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception,
            Func<TState, Exception?, string> formatter) =>
            inner.Log(logLevel, eventId, state, exception, formatter);
    }

    private sealed class HookStore(Func<CancellationToken, Task<string?>> read) : FakeMemoryStore
    {
        public override Task<string?> GetSettingAsync(string key, CancellationToken cancellationToken = default) =>
            read(cancellationToken);

        public override Task<IReadOnlyList<string>> GetProjectIdsAsync(CancellationToken cancellationToken = default) =>
            Task.FromResult<IReadOnlyList<string>>([]);
    }
}
