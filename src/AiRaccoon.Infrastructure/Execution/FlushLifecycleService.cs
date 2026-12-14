using AiRaccoon.Core.Observability;
using AiRaccoon.Infrastructure.Logging;
using AiRaccoon.Infrastructure.Metrics;
using Microsoft.Extensions.Hosting;

namespace AiRaccoon.Infrastructure.Execution;

/// <summary>
///     Applies the two buffer sizes before any service starts, and writes what is left after every service
///     stopped: logs first, because that flush still records measurements.
/// </summary>
public sealed class FlushLifecycleService(LogFlusher logs, MetricsFlusher metrics, IOperationTelemetry telemetry)
    : IHostedLifecycleService
{
    internal const string OperationName = "flush.shutdown";

    public async Task StartingAsync(CancellationToken cancellationToken)
    {
        await logs.ApplyBufferCapacitySafeAsync(cancellationToken);
        await metrics.ApplyBufferCapacitySafeAsync(cancellationToken);
    }

    public Task StartAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    public Task StartedAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    public Task StoppingAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    public async Task StoppedAsync(CancellationToken cancellationToken)
    {
        using var scope = telemetry.Begin(OperationName);
        scope.NoteWork();
        await logs.FlushAtShutdownAsync(cancellationToken);
        await metrics.FlushAtShutdownAsync(cancellationToken);
        scope.Succeeded();
    }
}
