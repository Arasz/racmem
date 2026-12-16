using Dapper;
using AiRaccoon.Core.EventPump;
using AiRaccoon.Core.Memory;
using AiRaccoon.Core.Observability;
using AiRaccoon.Infrastructure.Maintenance;
using AiRaccoon.Infrastructure.Execution;
using AiRaccoon.Infrastructure.Sqlite;
using Microsoft.Extensions.Logging;

namespace AiRaccoon.Infrastructure.Embedding;

/// <summary>
///     The embed topic's only consumer, run on lane 1, so the ONNX inference pool has one background caller.
///     A turn drains one batch of one corpus; <c>embed_state = 'pending'</c> is the record, not the queue.
/// </summary>
public sealed class EmbedDrainTurn(
    IEventPump<EmbedDrainRequest> pump,
    ISqliteConnectionFactory factory,
    IEntryEmbedder entryEmbedder,
    ICodeEmbedder codeEmbedder,
    ISettingsStore settings,
    EmbedDrainReporter reporter,
    TimeProvider timeProvider,
    IOperationTelemetry telemetry,
    ILogger<EmbedDrainTurn> logger)
    : ILaneTurn
{
    /// <summary>The topic's fixed channel bound — see <see cref="PumpTopic.Ceiling" />. Item space is 2 (<see cref="EmbedCorpus" />); 8 is slack, not a queue.</summary>
    internal const int PumpCeiling = 8;

    /// <summary>The topic's starting effective cap — see <see cref="PumpTopic.Capacity" />. No setting adjusts this; it is not the pacing lever (rows-per-run is).</summary>
    internal const int PumpCapacity = 8;

    internal const string OperationName = "embed.drain";


    /// <summary>The most recently warned-about invalid raw value, or null once a valid one is seen — this pass runs every drain, so warning on every pass for a persistent bad value would never stop (review finding 2, #517).</summary>
    private string? _lastWarnedRowsPerRun;

    // Rows still to embed since the topic went from idle to busy; null while it is idle.
    private long? _owed;

    /// <summary>Counts each finished turn; test seam.</summary>
    internal TickSignal Drains { get; } = new();

    // The turn records the rows figure as this topic's lag, so the topic records none.
    public ILaneTopic CreateTopic() => new LaneTopic<EmbedDrainRequest>(OperationName, pump, RunAsync,
        TimeSpan.FromMinutes(10), timeProvider, null, logger);

    /// <summary>Drains one batch of the request's corpus; a failure is logged, not thrown.</summary>
    public async Task RunAsync(EmbedDrainRequest request, CancellationToken cancellationToken)
    {
        try
        {
            _owed ??= await CountWaitingAsync(cancellationToken);
            var drained = await DrainOnceAsync(request, cancellationToken);
            _owed = Math.Max(0, _owed.Value - drained);
        }
        catch (Exception ex) when (!cancellationToken.IsCancellationRequested)
        {
            reporter.PassFailed(logger, request.Corpus, ex);
        }
        finally
        {
            ReportLag();
            Drains.Increment();
        }
    }

    private void ReportLag()
    {
        if (pump.QueuedCount == 0)
        {
            _owed = null;
        }

        reporter.DrainLag(OperationName, _owed ?? 0);
    }

    private async Task<long> CountWaitingAsync(CancellationToken cancellationToken)
    {
        await using var connection = await factory.OpenBankAsync(cancellationToken);
        return await connection.ExecuteScalarAsync<long>(
            new CommandDefinition(MemorySql.CountDrainableEmbed, cancellationToken: cancellationToken));
    }

    /// <summary>One drain pass for one request: open a connection, drain up to the configured rows-per-run for its corpus. Test seam.</summary>
    internal async Task<int> DrainOnceAsync(EmbedDrainRequest request, CancellationToken cancellationToken)
    {
        reporter.PassStarted(logger, request.Corpus);
        using var pass = telemetry.Begin(OperationName);
        var startedAt = timeProvider.GetTimestamp();
        try
        {
            var raw = await settings.GetSettingAsync(BankMaintenanceConfigKeys.EmbedRowsPerRunGlobal, cancellationToken);
            var rowsPerRun = ResolveRowsPerRun(raw);
            await using var connection = await factory.OpenBankAsync(cancellationToken);
            var batch = request.Corpus == EmbedCorpus.Code
                ? await codeEmbedder.EmbedPendingBatchAsync(connection, rowsPerRun, cancellationToken)
                : await entryEmbedder.EmbedPendingBatchAsync(connection, rowsPerRun, cancellationToken);

            var drained = batch.Embedded;
            if (drained > 0)
            {
                pass.NoteWork();
            }

            // A full batch was read, so rows may wait behind it even when some of this one failed.
            // Failed rows stop being selected after their third attempt, so this ends.
            if (batch.Selected >= rowsPerRun && !pump.TryEnqueue(request))
            {
                // Already queued (coalesced) or, in principle, capacity-dropped — either way the
                // 15s poll still recovers it off the durable outbox, but this is worth seeing.
                reporter.SelfReSignalNotQueued(logger, request.Corpus);
            }

            // RecordRows MUST run before Succeeded() (#548 review, B1): Succeeded() claims the
            // scope's one measurement immediately, so a rows value set after it lands on an
            // already-spent scope and the OTLP histogram never receives it.
            pass.RecordRows(drained);
            pass.Succeeded();
            reporter.PassFinished(logger, request.Corpus, drained, timeProvider.GetElapsedTime(startedAt));
            return drained;
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            pass.Failed(ex);
            throw;
        }
    }

    /// <summary>Unset defaults to 128; a present-but-invalid value (unparseable, non-positive, or outside the 64..4096 range) also falls back, warning once per DISTINCT bad value — not every pass. Test seam.</summary>
    internal int ResolveRowsPerRun(string? raw)
    {
        if (!BankMaintenanceConfigKeys.TryParseEmbedRowsPerRun(raw, out var rows))
        {
            if (raw != _lastWarnedRowsPerRun)
            {
                reporter.InvalidRowsPerRunSetting(logger, raw!, BankMaintenanceConfigKeys.MinEmbedRowsPerRun, BankMaintenanceConfigKeys.MaxEmbedRowsPerRun);
                _lastWarnedRowsPerRun = raw;
            }
        }
        else
        {
            _lastWarnedRowsPerRun = null; // a value that goes bad again after being fixed warns again
        }

        return rows;
    }
}
