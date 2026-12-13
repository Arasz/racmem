using System.Diagnostics.Metrics;
using AiRaccoon.Core.Memory;
using AiRaccoon.Core.Metrics;

namespace AiRaccoon.Infrastructure.Metrics;

/// <summary>
///     Reads CPU time, memory, GC and thread-pool figures from the built-in System.Runtime meter,
///     plus process I/O. Counters are totals since process start.
/// </summary>
public sealed class RuntimeMetricsSampler : IRuntimeSampler, IDisposable
{
    private static readonly HashSet<string> Wanted =
    [
        "dotnet.process.cpu.time", "dotnet.process.memory.working_set", "dotnet.gc.heap.total_allocated",
        "dotnet.gc.pause.time", "dotnet.thread_pool.queue.length"
    ];

    private readonly Lock _gate = new();
    private readonly Dictionary<string, (double Value, string Unit)> _readings = [];
    private readonly IProcessIoCounters _ioCounters;
    private readonly MeterListener _listener = new();
    private readonly TimeProvider _timeProvider;

    public RuntimeMetricsSampler(TimeProvider timeProvider, IProcessIoCounters ioCounters)
    {
        _timeProvider = timeProvider;
        _ioCounters = ioCounters;
        _listener.InstrumentPublished = (instrument, listener) =>
        {
            if (instrument.Meter.Name == "System.Runtime" && Wanted.Contains(instrument.Name))
            {
                listener.EnableMeasurementEvents(instrument);
            }
        };
        _listener.SetMeasurementEventCallback<long>((instrument, value, _, _) => Add(instrument, value));
        _listener.SetMeasurementEventCallback<double>((instrument, value, _, _) => Add(instrument, value));
        _listener.Start();
    }

    public static bool IsSample(string name) =>
        name.StartsWith(MetricsConfigKeys.RuntimeMetricPrefix, StringComparison.Ordinal)
        || name.StartsWith(MetricsConfigKeys.ProcessIoMetricPrefix, StringComparison.Ordinal);

    public IReadOnlyList<Measurement> Sample()
    {
        lock (_gate)
        {
            _readings.Clear();
            _listener.RecordObservableInstruments();
            if (_ioCounters.Read() is { } io)
            {
                _readings["process.io.read_operations"] = (io.ReadOperations, "{operation}");
                _readings["process.io.read_bytes"] = (io.ReadBytes, "By");
                _readings["process.io.write_operations"] = (io.WriteOperations, "{operation}");
                _readings["process.io.write_bytes"] = (io.WriteBytes, "By");
            }

            var now = _timeProvider.GetUtcNow();
            return
            [
                .. _readings.Select(r => new Measurement(r.Key, MeasurementKind.Gauge, r.Value.Value, r.Value.Unit, now,
                    MetricsConfigKeys.SelfMetricsProjectId))
            ];
        }
    }

    public void Dispose() => _listener.Dispose();

    /// <summary>One instrument can report several tagged values (CPU mode), which add up.</summary>
    private void Add(Instrument instrument, double value)
    {
        _readings.TryGetValue(instrument.Name, out var reading);
        _readings[instrument.Name] = (reading.Value + value, instrument.Unit ?? "");
    }
}
