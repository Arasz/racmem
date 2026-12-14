using AiRaccoon.Core.Observability;
using AiRaccoon.Infrastructure.Sqlite;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace AiRaccoon.Infrastructure.Maintenance;

/// <summary>
///     Checkpoints the WAL once at start and once at shutdown (ADR-0010). The periodic checkpoint and
///     the retention purges are maintenance jobs on the executor.
/// </summary>
public sealed partial class BankMaintenanceHostedService(
    ISqliteConnectionFactory factory,
    WalCheckpointJob checkpoint,
    IOperationTelemetry telemetry,
    ILogger<BankMaintenanceHostedService> logger)
    : IHostedService
{
    /// <summary>Span name and `operation` tag of one checkpoint pass.</summary>
    internal const string OperationName = "bank.maintenance";

    /// <summary>Completed after the startup checkpoint; test seam.</summary>
    internal TickSignal Ticks { get; } = new();

    public async Task StartAsync(CancellationToken cancellationToken)
    {
        // A failure logs and must not abort startup.
        try
        {
            await RunOnceAsync(cancellationToken);
        }
        catch (Exception ex) when (!cancellationToken.IsCancellationRequested)
        {
            Log.StartupCheckpointFailed(logger, ex);
        }
        finally
        {
            Ticks.Increment();
        }
    }

    public async Task StopAsync(CancellationToken cancellationToken)
    {
        try
        {
            await CheckpointAsync(cancellationToken);
        }
        catch (Exception ex)
        {
            Log.ShutdownCheckpointFailed(logger, ex);
        }
    }

    /// <summary>The startup checkpoint pass. Test seam.</summary>
    internal async Task RunOnceAsync(CancellationToken cancellationToken) => await telemetry.RunPassAsync(
        OperationName, async (pass, token) =>
        {
            // The checkpoint runs on every pass, so every pass earns its span.
            pass.NoteWork();
            await CheckpointAsync(token);
        }, cancellationToken);

    private async Task CheckpointAsync(CancellationToken cancellationToken)
    {
        await using var connection = await factory.OpenBankAsync(cancellationToken);
        await checkpoint.RunAsync(connection, cancellationToken);
    }

    private static partial class Log
    {
        [LoggerMessage(EventId = 513, Level = LogLevel.Error, Message = "Startup checkpoint failed")]
        public static partial void StartupCheckpointFailed(ILogger logger, Exception exception);

        [LoggerMessage(EventId = 515, Level = LogLevel.Warning, Message = "Shutdown checkpoint failed")]
        public static partial void ShutdownCheckpointFailed(ILogger logger, Exception exception);
    }
}
