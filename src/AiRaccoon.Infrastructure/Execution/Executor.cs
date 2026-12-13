using AiRaccoon.Core.Observability;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace AiRaccoon.Infrastructure.Execution;

/// <summary>Runs both lanes and every cadence trigger side by side, so at most two turns run at once.</summary>
public sealed partial class Executor(
    ExecutorLanes lanes,
    IEnumerable<ICadenceTrigger> triggers,
    IOperationTelemetry telemetry,
    ILogger<Executor> logger)
    : BackgroundService
{
    internal const string OperationName = "executor.part";

    protected override Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var parts = new[] { lanes.Embedding, lanes.Other }
            .Where(topics => topics.Count > 0)
            .Select(topics => (Func<CancellationToken, Task>)new Lane(topics).RunAsync)
            .Concat(triggers.Select(trigger => (Func<CancellationToken, Task>)trigger.RunAsync));
        return Task.WhenAll(parts.Select(part => RunPartAsync(part, stoppingToken)));
    }

    private async Task RunPartAsync(Func<CancellationToken, Task> part, CancellationToken stoppingToken)
    {
        // Each part gets its own thread: a turn that does not yield must not hold up the others.
        await Task.Yield();
        try
        {
            await part(stoppingToken);
        }
        catch (Exception ex) when (!stoppingToken.IsCancellationRequested)
        {
            using var scope = telemetry.Begin(OperationName);
            scope.NoteWork();
            scope.Failed(ex);
            Log.PartStopped(logger, ex);
        }
    }

    private static partial class Log
    {
        [LoggerMessage(EventId = 546, Level = LogLevel.Error,
            Message = "A background lane or trigger stopped unexpectedly")]
        public static partial void PartStopped(ILogger logger, Exception exception);
    }
}
