using AiRaccoon.Core.Memory;
using AiRaccoon.Core.Metrics;
using AiRaccoon.Infrastructure.Metrics;
using Microsoft.Extensions.Time.Testing;
using Shouldly;
using Xunit;

namespace AiRaccoon.Tests.Unit.Metrics;

/// <summary>The process metrics the server persists, read from the built-in System.Runtime meter.</summary>
[Trait(TestCategories.Category, TestCategories.Unit)]
[Trait(TestCategories.Speed, TestCategories.Fast)]
public sealed class RuntimeMetricsSamplerTests
{
    private static readonly DateTimeOffset Now = new(2026, 1, 15, 12, 0, 0, TimeSpan.Zero);

    [Fact]
    public void Sample_ReportsCpuMemoryGcAndThreadPool_UnderTheSelfMetricsProject()
    {
        using var sampler = new RuntimeMetricsSampler(new FakeTimeProvider(Now), new FakeIoCounters(null));

        var samples = sampler.Sample();

        samples.Select(s => s.Name).ShouldBe(
            [
                "dotnet.process.cpu.time", "dotnet.process.memory.working_set", "dotnet.gc.heap.total_allocated",
                "dotnet.gc.pause.time", "dotnet.thread_pool.queue.length"
            ], ignoreOrder: true);
        samples.ShouldAllBe(s => s.ProjectId == MetricsConfigKeys.SelfMetricsProjectId
                                 && s.Kind == MeasurementKind.Gauge && s.RecordedAt == Now);
        Value(samples, "dotnet.process.memory.working_set").ShouldBeGreaterThan(1_000_000);
    }

    [Fact]
    public void Sample_CpuTime_AddsUserAndSystemTime()
    {
        using var sampler = new RuntimeMetricsSampler(new FakeTimeProvider(Now), new FakeIoCounters(null));
        var before = Environment.CpuUsage;

        var cpu = Value(sampler.Sample(), "dotnet.process.cpu.time");

        // Either mode alone is smaller than the total both had before the sample.
        before.UserTime.ShouldBeGreaterThan(TimeSpan.Zero);
        before.PrivilegedTime.ShouldBeGreaterThan(TimeSpan.Zero);
        cpu.ShouldBeGreaterThanOrEqualTo(before.TotalTime.TotalSeconds);
    }

    [Fact]
    public void Sample_WithProcessIoCounters_ReportsReadsAndWrites()
    {
        using var sampler = new RuntimeMetricsSampler(new FakeTimeProvider(Now),
            new FakeIoCounters(new ProcessIo(ReadOperations: 3, ReadBytes: 4096, WriteOperations: 1, WriteBytes: 512)));

        var samples = sampler.Sample();

        Value(samples, "process.io.read_operations").ShouldBe(3);
        Value(samples, "process.io.read_bytes").ShouldBe(4096);
        Value(samples, "process.io.write_operations").ShouldBe(1);
        Value(samples, "process.io.write_bytes").ShouldBe(512);
    }

    [Fact]
    public void Sample_Twice_DoesNotAddTheFirstReadingToTheSecond()
    {
        using var sampler = new RuntimeMetricsSampler(new FakeTimeProvider(Now), new FakeIoCounters(null));
        sampler.Sample();

        var cpu = Value(sampler.Sample(), "dotnet.process.cpu.time");

        cpu.ShouldBeLessThanOrEqualTo(Environment.CpuUsage.TotalTime.TotalSeconds);
    }

    [Fact]
    public void Sample_KeepsTheUnitOfEachInstrument()
    {
        using var sampler = new RuntimeMetricsSampler(new FakeTimeProvider(Now), new FakeIoCounters(null));

        var samples = sampler.Sample();

        samples.Single(s => s.Name == "dotnet.process.cpu.time").Unit.ShouldBe("s");
        samples.Single(s => s.Name == "dotnet.process.memory.working_set").Unit.ShouldBe("By");
    }

    [Fact]
    public void ProcessIoCounters_AreReadOnlyOnWindows()
    {
        var io = new ProcessIoCounters().Read();

        if (OperatingSystem.IsWindows())
        {
            io.ShouldNotBeNull().ReadBytes.ShouldBeGreaterThan(0UL);
        }
        else
        {
            io.ShouldBeNull();
        }
    }

    [Fact]
    public void EverySampledName_IsFoundByThePerformanceReport()
    {
        using var sampler = new RuntimeMetricsSampler(new FakeTimeProvider(Now),
            new FakeIoCounters(new ProcessIo(1, 1, 1, 1)));

        sampler.Sample().ShouldAllBe(s =>
            MetricsConfigKeys.InternalSeriesPrefixes.Any(prefix => s.Name.StartsWith(prefix, StringComparison.Ordinal)));
    }

    private static double Value(IReadOnlyList<Measurement> samples, string name) =>
        samples.Single(s => s.Name == name).Value;

    private sealed class FakeIoCounters(ProcessIo? io) : IProcessIoCounters
    {
        public ProcessIo? Read() => io;
    }
}
