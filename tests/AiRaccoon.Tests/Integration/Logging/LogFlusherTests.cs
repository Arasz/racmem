using AiRaccoon.Infrastructure.Metrics;
using AiRaccoon.Infrastructure.Execution;
using AiRaccoon.Core.Metrics;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.DependencyInjection;
using AiRaccoon.Core.EventPump;
using System.Text;
using AiRaccoon.Core.Memory;
using AiRaccoon.Core.Observability;
using AiRaccoon.Infrastructure.Logging;
using AiRaccoon.Tests.TestHelpers;
using AiRaccoon.Tests.Unit.Observability;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Logging.Testing;
using Microsoft.Extensions.Time.Testing;
using Shouldly;
using Xunit;
using xRetry.v3;
using LogEntry = AiRaccoon.Core.Observability.LogEntry;

namespace AiRaccoon.Tests.Integration.Logging;

/// <summary>
///     Tests availability checks, pass limits, failure reporting, shutdown counts, and the periodic loop.
/// </summary>
[Trait(TestCategories.Category, TestCategories.Integration)]
[Trait(TestCategories.Speed, TestCategories.Fast)]
public sealed class LogFlusherTests
{
    private static readonly DateTimeOffset FixedNow = new(2026, 12, 5, 0, 0, 0, TimeSpan.Zero);

    /// <summary>
    ///     Room for the thread pool to run the pass's continuation after the injected clock fires, not a
    ///     wall-clock budget: the pass's own bound is <see cref="LogFlusher.PassDeadline" /> on fake time,
    ///     and this allowance is eight times shorter than that deadline.
    /// </summary>
    private static readonly TimeSpan CompletionAllowance = TimeSpan.FromSeconds(1);

    private static LogEntry AnEntry(string message = "boom") => new(FixedNow, "Error", 0, "Test.Category", message);

    private static LogFlusher CreateFlusher(
        ILogBuffer buffer,
        ILogStore store,
        ISettingsStore? settings = null,
        FakeTimeProvider? time = null,
        IOperationTelemetry? telemetry = null,
        AiRaccoon.Core.Metrics.IMeasurementRecorder? recorder = null,
        TextWriter? standardError = null,
        LogLevelFloor? minimumLevel = null,
        IEventPump<LogFlushRequest>? pump = null) =>
        new(buffer, store, settings ?? new InMemorySettings(),
            minimumLevel ?? new LogLevelFloor(), time ?? new FakeTimeProvider(FixedNow),
            telemetry ?? TestTelemetry.None, recorder ?? NoOpMeasurementRecorder.Instance,
            pump ?? NewPump(), NullLogger<LogFlusher>.Instance)
        {
            StandardError = standardError ?? TextWriter.Null
        };

    private static EventPump<LogFlushRequest> NewPump() => new(new PumpTopic(1, 1, true));

    private static LogBuffer BufferWith(int entries)
    {
        var buffer = new LogBuffer(LogConfigKeys.MaxBufferCapacity);
        for (var i = 0; i < entries; i++)
        {
            buffer.TryEnqueue(AnEntry($"failure {i}")).ShouldBeTrue();
        }

        return buffer;
    }

    [RetryFact]
    public async Task PreOpenEntries_LandOnTheFirstSuccessfulFlush()
    {
        var buffer = BufferWith(3);
        var store = new ScriptedLogStore { UnavailableTimes = 2 };
        var flusher = CreateFlusher(buffer, store);

        await flusher.FlushOnceAsync(TestContext.Current.CancellationToken);
        store.BatchSaveCalls.ShouldBe(0,
            "the first pass must not reach the store at all — draining against a closed bank is what loses the entries");

        await flusher.FlushOnceAsync(TestContext.Current.CancellationToken);
        store.BatchSaveCalls.ShouldBe(0);

        await flusher.FlushOnceAsync(TestContext.Current.CancellationToken);

        store.FailedAvailabilityCalls.ShouldBe(2, "two passes found the bank closed");
        store.AvailabilityCalls.ShouldBe(3);
        store.BatchSaveCalls.ShouldBe(1);
        store.Saved.Count.ShouldBe(3,
            "the three startup failures logged while the bank was closed landed on the first successful flush");
        store.Saved.ShouldAllBe(e => e.SnapshotId == ScriptedLogStore.SnapshotId);
        buffer.EnqueuedCount.ShouldBe(3, "nothing was ever re-queued behind the failures");
    }

    [RetryFact]
    public async Task StoreFailure_IsSwallowedAndCountedEverywhere()
    {
        var buffer = BufferWith(3);
        var store = new ScriptedLogStore { FailSaves = true };
        var recorder = new RecordingMeasurementRecorder();
        var stderr = new StringWriter();
        var flusher = CreateFlusher(buffer, store, recorder: recorder, standardError: stderr);

        await Should.NotThrowAsync(() => flusher.FlushOnceAsync(TestContext.Current.CancellationToken));

        store.BatchSaveCalls.ShouldBe(1, "one attempt per pass: a store failure is not retried");
        recorder.Recorded.ShouldHaveSingleItem("the loss is recorded in the measurement buffer, not through the store");
        recorder.Recorded[0].Name.ShouldBe(LogConfigKeys.DroppedMetricName);
        recorder.Recorded[0].Value.ShouldBe(3);
        recorder.Recorded[0].ProjectId.ShouldBe(MetricsConfigKeys.SelfMetricsProjectId,
            "a bank-wide loss belongs to the self-metrics sentinel, not a project");
        stderr.ToString().ShouldContain("3");

        // A second storm: the count is cumulative, so every drop is counted, not just the first.
        buffer.TryEnqueue(AnEntry("later 1")).ShouldBeTrue();
        buffer.TryEnqueue(AnEntry("later 2")).ShouldBeTrue();

        await Should.NotThrowAsync(() => flusher.FlushOnceAsync(TestContext.Current.CancellationToken));

        recorder.Recorded.Count.ShouldBe(2);
        recorder.Recorded[1].Value.ShouldBe(5, "3 + 2: the counter only ever grows");
        buffer.EnqueuedCount.ShouldBe(5,
            "nothing is re-queued — a re-queue into a full pump is how a sink becomes a leak");
        buffer.DrainUpTo(int.MaxValue).ShouldBeEmpty("the failed batches were consumed and counted, not put back");
    }

    [RetryFact]
    public async Task APassPastItsExpectedTime_IsNotCancelled()
    {
        using var cancel = new CancellationTokenSource();
        var buffer = BufferWith(4);
        var store = new ScriptedLogStore { HangSaves = true };
        var time = new FakeTimeProvider(FixedNow);
        var flusher = CreateFlusher(buffer, store, time: time);

        var pass = flusher.FlushOnceAsync(cancel.Token);
        time.Advance(LogFlusher.PassDeadline * 2);

        store.SaveToken.IsCancellationRequested.ShouldBeFalse("an overrun is reported by the topic, not cancelled");
        await cancel.CancelAsync();
        await pass.WaitAsync(CompletionAllowance, TestContext.Current.CancellationToken);
    }

    [RetryFact]
    public async Task AFlushTurn_TakesAtMost2000Rows_AndRequestsAFollowUp()
    {
        var ct = TestContext.Current.CancellationToken;
        var pump = NewPump();
        var store = new ScriptedLogStore();
        var buffer = BufferWith(LogConfigKeys.PassRowCap * 2 + 1);
        var topic = CreateFlusher(buffer, store, pump: pump).CreateTopic();
        pump.TryEnqueue(new LogFlushRequest());

        (await topic.RunOneAsync(ct)).ShouldBeTrue();
        store.Saved.Count.ShouldBe(LogConfigKeys.PassRowCap);
        (await topic.RunOneAsync(ct)).ShouldBeTrue("a full batch left rows waiting");
        (await topic.RunOneAsync(ct)).ShouldBeTrue("a full batch left one row waiting");
        store.Saved.Count.ShouldBe(LogConfigKeys.PassRowCap * 2 + 1);
        (await topic.RunOneAsync(ct)).ShouldBeFalse("a partial batch emptied the buffer");
    }

    [RetryFact]
    public async Task AFlushTurn_RecordsNoMeasurement_SoAnIdleServerWritesNoMetrics()
    {
        var ct = TestContext.Current.CancellationToken;
        var pump = NewPump();
        var recorder = new RecordingMeasurementRecorder();
        var topic = CreateFlusher(BufferWith(1), new ScriptedLogStore(), recorder: recorder, pump: pump).CreateTopic();
        pump.TryEnqueue(new LogFlushRequest());

        (await topic.RunOneAsync(ct)).ShouldBeTrue();

        recorder.Recorded.ShouldBeEmpty("a lag row per turn would make the metrics flush commit on every tick");
    }

    [RetryFact]
    public async Task AFlushTurnWhoseSaveFailed_RequestsNoFollowUp()
    {
        var ct = TestContext.Current.CancellationToken;
        var pump = NewPump();
        var topic = CreateFlusher(BufferWith(LogConfigKeys.PassRowCap + 1),
            new ScriptedLogStore { FailSaves = true }, pump: pump).CreateTopic();
        pump.TryEnqueue(new LogFlushRequest());

        (await topic.RunOneAsync(ct)).ShouldBeTrue();

        (await topic.RunOneAsync(ct)).ShouldBeFalse("a failing store must not be retried in a busy loop");
    }

    [RetryFact]
    public async Task ADefaultBuffer_HoldsABurstOf10000_AndTheTurnsStoreItOnce()
    {
        var ct = TestContext.Current.CancellationToken;
        var pump = NewPump();
        var store = new ScriptedLogStore();
        var buffer = new LogBuffer(LogConfigKeys.DefaultBufferCapacity);
        for (var i = 0; i < 10_000; i++)
        {
            buffer.TryEnqueue(AnEntry($"burst {i}"));
        }

        var topic = CreateFlusher(buffer, store, pump: pump).CreateTopic();
        pump.TryEnqueue(new LogFlushRequest());
        while (await topic.RunOneAsync(ct))
        {
        }

        buffer.DroppedCount.ShouldBe(0);
        store.Saved.Select(e => e.Message).Distinct().Count().ShouldBe(10_000);
        store.Saved.Count.ShouldBe(10_000);
    }

    [RetryFact]
    public async Task TheTrigger_RequestsAFlush_AtTheConfiguredInterval()
    {
        using var cancel = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        var pump = NewPump();
        var time = new FakeTimeProvider(FixedNow);
        var settings = new InMemorySettings();
        settings.Values[LogConfigKeys.FlushIntervalSecondsGlobal] = "30";
        var run = CreateFlusher(BufferWith(1), new ScriptedLogStore(), settings: settings, time: time, pump: pump)
            .CreateTrigger().RunAsync(cancel.Token);

        time.Advance(TimeSpan.FromSeconds(29));
        pump.DrainUpTo(1).ShouldBeEmpty();
        time.Advance(TimeSpan.FromSeconds(1));
        await pump.WaitForItemAsync(cancel.Token).WaitAsync(TimeSpan.FromSeconds(10), cancel.Token);

        pump.DrainUpTo(1).Count.ShouldBe(1);
        await cancel.CancelAsync();
        await Should.ThrowAsync<OperationCanceledException>(() => run);
    }

    [RetryFact]
    public async Task TheFinalFlush_WaitsForTheActivePassToReleaseTheSink()
    {
        var ct = TestContext.Current.CancellationToken;
        using var cancelPass = new CancellationTokenSource();
        var buffer = BufferWith(1);
        var store = new ScriptedLogStore { HangSaves = true };
        var flusher = CreateFlusher(buffer, store);
        var pass = flusher.FlushOnceAsync(cancelPass.Token);
        buffer.TryEnqueue(AnEntry("logged during shutdown"));

        var final = flusher.FlushAtShutdownAsync(ct);

        final.IsCompleted.ShouldBeFalse();
        store.BatchSaveCalls.ShouldBe(1, "two writers must not share the sink");
        store.HangSaves = false;
        await cancelPass.CancelAsync();
        await pass.WaitAsync(CompletionAllowance, ct);
        await final.WaitAsync(CompletionAllowance, ct);
        store.Saved.ShouldContain(e => e.Message == "logged during shutdown");
    }

    [RetryFact]
    public async Task ASinkStillOwnedAtTheShutdownTimeout_IsReported_AndQueuedRowsAreCounted()
    {
        var ct = TestContext.Current.CancellationToken;
        using var cancelPass = new CancellationTokenSource();
        var buffer = BufferWith(1);
        var recorder = new RecordingMeasurementRecorder();
        var time = new FakeTimeProvider(FixedNow);
        var logger = new FakeLogger<LogFlusher>();
        var flusher = new LogFlusher(buffer, new ScriptedLogStore { HangSaves = true }, new InMemorySettings(),
                new LogLevelFloor(), time, TestTelemetry.None, recorder, NewPump(), logger)
            { StandardError = TextWriter.Null };
        var pass = flusher.FlushOnceAsync(cancelPass.Token);
        buffer.TryEnqueue(AnEntry("never written"));

        var final = flusher.FlushAtShutdownAsync(ct);
        time.Advance(LogFlusher.ShutdownFlushTimeout + TimeSpan.FromSeconds(1));
        await final.WaitAsync(CompletionAllowance, ct);

        logger.Collector.GetSnapshot().Count(r => r.Id.Id == 992).ShouldBe(1);
        recorder.Recorded.ShouldHaveSingleItem().Value.ShouldBe(1);
        await cancelPass.CancelAsync();
        await pass.WaitAsync(CompletionAllowance, ct);
    }

    [RetryFact]
    public async Task ApplyBufferCapacity_UsesTheConfiguredSetting()
    {
        var settings = new InMemorySettings();
        settings.Values[LogConfigKeys.BufferCapacityGlobal] = "2";
        var buffer = new LogBuffer(LogConfigKeys.DefaultBufferCapacity);
        var flusher = CreateFlusher(buffer, new ScriptedLogStore(), settings: settings);

        await flusher.ApplyBufferCapacitySafeAsync(TestContext.Current.CancellationToken);

        buffer.Capacity.ShouldBe(2);
    }

    [RetryFact]
    public async Task ALogWrittenWhileAnotherServiceStops_IsStillStored()
    {
        var ct = TestContext.Current.CancellationToken;
        var buffer = new LogBuffer(LogConfigKeys.DefaultBufferCapacity);
        var store = new ScriptedLogStore();
        var builder = Host.CreateApplicationBuilder(new HostApplicationBuilderSettings { DisableDefaults = true });
        // Registered first, so it stops after the flusher does.
        builder.Services.AddSingleton<IHostedService>(new LogsWhenStopped(buffer));
        builder.Services.AddSingleton<IHostedService>(new FlushLifecycleService(CreateFlusher(buffer, store),
            new MetricsFlusher(new MeasurementBuffer(10), new NoMetricsStore(), new InMemorySettings(),
                TimeProvider.System, TestTelemetry.None, new EventPump<MetricsFlushRequest>(new PumpTopic(1, 1, true)),
                NullLogger<MetricsFlusher>.Instance), TestTelemetry.None));
        using var host = builder.Build();
        await host.StartAsync(ct);

        await host.StopAsync(ct);

        store.Saved.ShouldContain(e => e.Message == "stopping");
    }

    private sealed class RememberingMetricsStore : IMetricsStore
    {
        public List<Measurement> Saved { get; } = [];

        public Task<MetricsSaveResult> SaveBatchAsync(IReadOnlyList<Measurement> measurements,
            CancellationToken cancellationToken = default)
        {
            Saved.AddRange(measurements);
            return Task.FromResult(new MetricsSaveResult(measurements.Count, measurements.Count, null));
        }
    }

    [RetryFact]
    public async Task TheShutdownLogLoss_IsWrittenByTheShutdownMetricsFlush()
    {
        var ct = TestContext.Current.CancellationToken;
        var measurements = new MeasurementBuffer(10);
        var store = new RememberingMetricsStore();
        var lifecycle = new FlushLifecycleService(
            CreateFlusher(BufferWith(3), new ScriptedLogStore { UnavailableTimes = int.MaxValue },
                recorder: new MetricsRecorder(measurements, NullLogger<MetricsRecorder>.Instance)),
            new MetricsFlusher(measurements, store, new InMemorySettings(), TimeProvider.System, TestTelemetry.None,
                new EventPump<MetricsFlushRequest>(new PumpTopic(1, 1, true)), NullLogger<MetricsFlusher>.Instance),
            TestTelemetry.None);

        await lifecycle.StoppedAsync(ct);

        store.Saved.ShouldContain(m => m.Name == LogConfigKeys.DroppedMetricName && m.Value == 3);
    }

    private sealed class NoMetricsStore : IMetricsStore
    {
        public Task<MetricsSaveResult> SaveBatchAsync(IReadOnlyList<Measurement> measurements,
            CancellationToken cancellationToken = default) =>
            Task.FromResult(new MetricsSaveResult(measurements.Count, measurements.Count, null));
    }

    private sealed class LogsWhenStopped(ILogBuffer buffer) : IHostedService
    {
        public Task StartAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public Task StopAsync(CancellationToken cancellationToken)
        {
            buffer.TryEnqueue(AnEntry("stopping"));
            return Task.CompletedTask;
        }
    }

    [RetryFact]
    public async Task FinalFlush_MidFlush_CountsWhatItAbandoned()
    {
        var buffer = BufferWith(4);
        var store = new ScriptedLogStore { HangSaves = true };
        var recorder = new RecordingMeasurementRecorder();
        var stderr = new StringWriter();
        var time = new FakeTimeProvider(FixedNow);
        var flusher = CreateFlusher(buffer, store, time: time, recorder: recorder, standardError: stderr);

        var stop = flusher.FlushAtShutdownAsync(CancellationToken.None);
        time.Advance(LogFlusher.ShutdownFlushTimeout + TimeSpan.FromSeconds(1));
        await stop.WaitAsync(TestContext.Current.CancellationToken);

        store.BatchSaveCalls.ShouldBe(1, "the shutdown flush is bounded, so it never hangs past its timeout");
        recorder.Recorded.ShouldHaveSingleItem();
        recorder.Recorded[0].Name.ShouldBe(LogConfigKeys.DroppedMetricName);
        recorder.Recorded[0].Value.ShouldBe(4,
            "four rows were drained and left unwritten by shutdown — silent loss is what this test exists to stop");
        stderr.ToString().ShouldContain("4");
    }

    /// <summary>
    ///     A save that fails on a later chunk leaves the earlier chunks committed. Counting the whole
    ///     batch as dropped inflates the loss by every row the bank already holds — the same defect
    ///     <c>MetricsSaveResult</c> exists to prevent on the metrics side.
    /// </summary>
    [RetryFact]
    public async Task StoreFailureOnALaterChunk_CountsOnlyTheUnwrittenRemainder()
    {
        var buffer = BufferWith(3);
        var store = new ScriptedLogStore { CommitsBeforeFailure = 2 };
        var recorder = new RecordingMeasurementRecorder();
        var stderr = new StringWriter();
        var flusher = CreateFlusher(buffer, store, recorder: recorder, standardError: stderr);

        await flusher.FlushOnceAsync(TestContext.Current.CancellationToken);

        recorder.Recorded.ShouldHaveSingleItem();
        recorder.Recorded[0].Name.ShouldBe(LogConfigKeys.DroppedMetricName);
        recorder.Recorded[0].Value.ShouldBe(1,
            "two of the three rows committed, so only the remainder is a loss");
        stderr.ToString().ShouldContain("1");
    }

    /// <summary>
    ///     The accounting seam ADR-0168 decision 1 depends on: a store that reports a failure after its
    ///     own retries makes the flusher drop exactly the unwritten remainder, never the drained batch.
    ///     The retry itself lives in <c>SqliteLogStore</c>, so it is proven by <c>BusyRetryTests</c> and
    ///     <c>SqliteLogStoreBusyRetryTests</c>; this test guards the count, which no change here may
    ///     widen.
    /// </summary>
    [RetryFact]
    public async Task StoreFailureOnTheOnlyChunkOfAFullBatch_CountsOnlyTheRowsTheRetryCouldNotWrite()
    {
        var buffer = BufferWith(500);
        var store = new ScriptedLogStore { CommitsBeforeFailure = 200 };
        var recorder = new RecordingMeasurementRecorder();
        var stderr = new StringWriter();
        var flusher = CreateFlusher(buffer, store, recorder: recorder, standardError: stderr);

        await flusher.FlushOnceAsync(TestContext.Current.CancellationToken);

        recorder.Recorded.ShouldHaveSingleItem();
        recorder.Recorded[0].Name.ShouldBe(LogConfigKeys.DroppedMetricName);
        recorder.Recorded[0].Value.ShouldBe(300,
            "200 of the 500 rows committed, so exactly the 300 the exhausted retry could not write are a loss");
        stderr.ToString().ShouldContain("300");
    }

    /// <summary>
    ///     Counts queued entries that remain when the final flush cannot reach the store.
    /// </summary>
    [RetryFact]
    public async Task FinalFlush_StoreUnavailable_CountsWhatStayedQueued()
    {
        var buffer = BufferWith(4);
        var store = new ScriptedLogStore { UnavailableTimes = int.MaxValue };
        var recorder = new RecordingMeasurementRecorder();
        var stderr = new StringWriter();
        var flusher = CreateFlusher(buffer, store, recorder: recorder, standardError: stderr);

        await flusher.FlushAtShutdownAsync(TestContext.Current.CancellationToken);

        store.BatchSaveCalls.ShouldBe(0, "an unavailable store is never drained into");
        buffer.QueuedCount.ShouldBe(4, "the final pass left the entries in the pump");
        recorder.Recorded.ShouldHaveSingleItem("the entries the process died with are a loss, and it is recorded");
        recorder.Recorded[0].Name.ShouldBe(LogConfigKeys.DroppedMetricName);
        recorder.Recorded[0].Value.ShouldBe(4);
        stderr.ToString().ShouldContain("4", customMessage: "the stderr line names how many were abandoned");
    }

    /// <summary>
    ///     Keeps a write failure or a stderr failure from escaping the flush pass.
    /// </summary>
    [RetryFact]
    public async Task APassWhoseStandardErrorThrows_DoesNotEscapeThePass()
    {
        var buffer = BufferWith(2);
        var store = new ScriptedLogStore { FailSaves = true };
        var flusher = CreateFlusher(buffer, store, standardError: new BrokenPipeWriter());

        await Should.NotThrowAsync(() => flusher.FlushOnceAsync(TestContext.Current.CancellationToken));

        store.BatchSaveCalls.ShouldBe(1, "the store was still tried exactly once and the loss still counted");
    }

    [RetryFact]
    public async Task Pass_NotesWorkOnlyWhenItDrained()
    {
        using var probe = new BackgroundTelemetryProbe(LogFlusher.OperationName);
        var buffer = BufferWith(1);
        var flusher = CreateFlusher(buffer, new ScriptedLogStore(), telemetry: probe.Telemetry);

        await flusher.FlushOnceAsync(TestContext.Current.CancellationToken);

        probe.Spans.ShouldHaveSingleItem("a pass that drained rows is worth reading");

        await flusher.FlushOnceAsync(TestContext.Current.CancellationToken);

        probe.Spans.ShouldHaveSingleItem("an empty pass records its measurements but stays quiet on purpose");
        probe.Passes.Count.ShouldBe(2);
    }

    [RetryFact]
    public async Task MinimumLevel_IsReadEveryPass_SoTheBankSinkCanChangeWithoutARestart()
    {
        var settings = new InMemorySettings();
        settings.Values[LogConfigKeys.MinimumLevelGlobal] = "Error";
        var floor = new LogLevelFloor();
        var flusher = CreateFlusher(new LogBuffer(LogConfigKeys.MaxBufferCapacity), new ScriptedLogStore(),
            settings: settings, minimumLevel: floor);

        await flusher.FlushOnceAsync(TestContext.Current.CancellationToken);
        floor.Level.ShouldBe(LogLevel.Error);

        settings.Values[LogConfigKeys.MinimumLevelGlobal] = "Critical";

        await flusher.FlushOnceAsync(TestContext.Current.CancellationToken);
        floor.Level.ShouldBe(LogLevel.Critical, "the next pass picks the new floor up without a restart");
    }

    [RetryFact]
    public async Task MinimumLevel_UnreadableSetting_FallsBackToWarningAndLogs986()
    {
        var floor = new LogLevelFloor { Level = LogLevel.Error };
        var logger = new FakeLogger<LogFlusher>();
        var flusher = new LogFlusher(new LogBuffer(LogConfigKeys.MaxBufferCapacity), new ScriptedLogStore(),
                new ThrowingSettings(), floor, new FakeTimeProvider(FixedNow), TestTelemetry.None,
                NoOpMeasurementRecorder.Instance, NewPump(), logger)
            { StandardError = TextWriter.Null };

        await flusher.FlushOnceAsync(TestContext.Current.CancellationToken);

        floor.Level.ShouldBe(LogLevel.Warning, "an unreadable floor is Warning — the sink's documented default");
        logger.Collector.GetSnapshot().Count(r => r.Id.Id == 986).ShouldBe(1);
    }

    [RetryFact]
    public async Task PumpRefusals_AreRecordedAsDropped_EvenWhenEveryWriteSucceeds()
    {
        var ct = TestContext.Current.CancellationToken;
        var buffer = new LogBuffer(2);
        var recorder = new RecordingMeasurementRecorder();
        var flusher = CreateFlusher(buffer, new ScriptedLogStore(), recorder: recorder);

        Overfill(3);
        await flusher.FlushOnceAsync(ct);
        await flusher.FlushOnceAsync(ct);

        var first = recorder.Recorded.ShouldHaveSingleItem("a pass with no new refusal records nothing");
        first.Name.ShouldBe(LogConfigKeys.DroppedMetricName);
        first.Value.ShouldBe(1);

        Overfill(4);
        await flusher.FlushOnceAsync(ct);

        recorder.Recorded.Count.ShouldBe(2);
        recorder.Recorded[1].Value.ShouldBe(3, "the counter is the total since start, not the last pass's share");

        void Overfill(int entries)
        {
            for (var i = 0; i < entries; i++)
            {
                buffer.TryEnqueue(AnEntry());
            }
        }
    }

    [RetryFact]
    public async Task ARefusalArrivingWhileAPassReports_IsRecordedByTheNextPass()
    {
        var ct = TestContext.Current.CancellationToken;
        var recorder = new RecordingMeasurementRecorder();
        var flusher = CreateFlusher(new RefusingWhileReadBuffer(), new ScriptedLogStore(), recorder: recorder);

        await flusher.FlushOnceAsync(ct);
        await flusher.FlushOnceAsync(ct);

        recorder.Recorded.Select(measurement => measurement.Value).ShouldBe([1, 2]);
    }

    [RetryFact]
    public async Task FinalFlush_MoreQueuedThanOnePassTakes_WritesThemAll()
    {
        var store = new ScriptedLogStore();
        var flusher = CreateFlusher(BufferWith(LogConfigKeys.PassRowCap + 48), store);

        await flusher.FlushAtShutdownAsync(TestContext.Current.CancellationToken);

        store.Saved.Count.ShouldBe(LogConfigKeys.PassRowCap + 48);
    }

    [RetryFact]
    public async Task AnOlderRefusalReportFinishingAfterTheShutdownCount_DoesNotReportTheNewerRefusalsAgain()
    {
        var ct = TestContext.Current.CancellationToken;
        var buffer = new LogBuffer(1);
        var recorder = new RecordingMeasurementRecorder();
        var stderr = new OverlappingReportWriter();
        var flusher = CreateFlusher(buffer, new ScriptedLogStore(), recorder: recorder, standardError: stderr);
        stderr.DuringFirstLine = () =>
        {
            buffer.TryEnqueue(AnEntry());
            buffer.TryEnqueue(AnEntry());
            // The shutdown flush giving up on a held sink is the one report that overlaps a pass.
            flusher.FlushAtShutdownAsync(new CancellationToken(true)).GetAwaiter().GetResult();
        };
        buffer.TryEnqueue(AnEntry());
        buffer.TryEnqueue(AnEntry());

        await flusher.FlushOnceAsync(ct);
        await flusher.FlushOnceAsync(ct);

        recorder.Recorded.Count.ShouldBe(2, "the pass and the shutdown count record once each; the last pass finds nothing new");
    }

    /// <summary>Runs a second report while the first is still writing its line.</summary>
    private sealed class OverlappingReportWriter : TextWriter
    {
        public Action? DuringFirstLine { get; set; }

        public override Encoding Encoding => Encoding.UTF8;

        public override void WriteLine(string? value)
        {
            var during = DuringFirstLine;
            DuringFirstLine = null;
            during?.Invoke();
        }
    }

    /// <summary>A second entry is refused right after the first read of the count, as a busy producer would.</summary>
    private sealed class RefusingWhileReadBuffer : ILogBuffer
    {
        private int _reads;

        public int Capacity => 1;
        public long EnqueuedCount => 0;
        public long DroppedCount => ++_reads == 1 ? 1 : 2;
        public long QueuedCount => 0;
        public bool TryEnqueue(LogEntry entry) => false;
        public IReadOnlyList<LogEntry> DrainUpTo(int budget) => [];

        public void ApplyCapacity(int capacity)
        {
        }
    }

    /// <summary>
    ///     The store the flusher has to survive: closed for the first N passes (as at startup), or
    ///     failing every save, or hanging inside one save the way a bank holding the write lock does.
    /// </summary>
    private sealed class ScriptedLogStore : ILogStore
    {
        public const long SnapshotId = 7;

        private int _unavailableLeft;

        public int UnavailableTimes
        {
            get => _unavailableLeft;
            init => _unavailableLeft = value;
        }

        public bool FailSaves { get; set; }

        public bool HangSaves { get; set; }

        public CancellationToken SaveToken { get; private set; }

        public int AvailabilityCalls { get; private set; }

        public int FailedAvailabilityCalls { get; private set; }

        public int BatchSaveCalls { get; private set; }

        public List<LogEntry> Saved { get; } = [];

        public Task<bool> IsAvailableAsync(CancellationToken cancellationToken = default)
        {
            AvailabilityCalls++;
            if (_unavailableLeft-- > 0)
            {
                FailedAvailabilityCalls++;
                throw new InvalidOperationException("bank is closed");
            }

            return Task.FromResult(true);
        }

        public Task<long> GetOrCreateSnapshotAsync(CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();
            return Task.FromResult(SnapshotId);
        }

        /// <summary>When set, this many rows commit before the save fails — a failure on a later chunk.</summary>
        public int? CommitsBeforeFailure { get; init; }

        public async Task<LogSaveResult> SaveBatchAsync(IReadOnlyList<LogEntry> entries,
            CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();
            BatchSaveCalls++;
            SaveToken = cancellationToken;
            if (HangSaves)
            {
                await Task.Delay(Timeout.InfiniteTimeSpan, cancellationToken);
                return new LogSaveResult(0, null);
            }

            if (FailSaves)
            {
                throw new InvalidOperationException("writer boom");
            }

            if (CommitsBeforeFailure is { } committed)
            {
                Saved.AddRange(entries.Take(committed));
                return new LogSaveResult(committed, new InvalidOperationException("chunk boom"));
            }

            Saved.AddRange(entries);
            return new LogSaveResult(entries.Count, null);
        }
    }

    /// <summary>
    ///     A stderr whose reader is gone: the write throws <see cref="IOException" />, the way a closed
    ///     or broken pipe does in a real process.
    /// </summary>
    private sealed class BrokenPipeWriter : TextWriter
    {
        public override Encoding Encoding => Encoding.UTF8;

        public override void Write(string? value) => throw new IOException("broken pipe");
    }

    private sealed class ThrowingSettings : ISettingsStore
    {
        public Task<string?> GetSettingAsync(string key, CancellationToken cancellationToken = default) =>
            throw new InvalidOperationException("settings boom");

        public Task SetSettingAsync(string key, string value, CancellationToken cancellationToken = default) =>
            throw new InvalidOperationException("settings boom");

        public Task<IReadOnlyDictionary<string, string>> GetSettingsByPrefixAsync(string prefix,
            CancellationToken cancellationToken = default) =>
            throw new InvalidOperationException("settings boom");

        public Task DeleteSettingAsync(string key, CancellationToken cancellationToken = default) =>
            throw new InvalidOperationException("settings boom");
    }
}
