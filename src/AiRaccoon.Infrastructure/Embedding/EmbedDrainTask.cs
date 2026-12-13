using Dapper;
using AiRaccoon.Core.EventPump;
using AiRaccoon.Core.Memory;
using AiRaccoon.Core.Observability;
using AiRaccoon.Infrastructure.Maintenance;
using AiRaccoon.Infrastructure.Scheduling;
using AiRaccoon.Infrastructure.Sqlite;
using Microsoft.Extensions.Logging;

namespace AiRaccoon.Infrastructure.Embedding;

/// <summary>
///     The embed topic's only consumer, run by the background scheduler when a producer signals the pump,
///     so the ONNX inference pool has one caller. Each pass drains up to
///     <see cref="BankMaintenanceConfigKeys.EmbedRowsPerRunGlobal" /> rows of one corpus. The pump is a
///     wake-up, not the record: <c>embed_state = 'pending'</c> is (ADR-0076).
/// </summary>
public sealed class EmbedDrainTask(
    IEventPump<EmbedDrainRequest> pump,
    ISqliteConnectionFactory factory,
    IEntryEmbedder entryEmbedder,
    ICodeEmbedder codeEmbedder,
    ISettingsStore settings,
    EmbedDrainReporter reporter,
    TimeProvider timeProvider,
    IOperationTelemetry telemetry,
    ILogger<EmbedDrainTask> logger)
    : ISignalledTask
{
    /// <summary>The topic's fixed channel bound — see <see cref="PumpTopic.Ceiling" />. Item space is 2 (<see cref="EmbedCorpus" />); 8 is slack, not a queue.</summary>
    internal const int PumpCeiling = 8;

    /// <summary>The topic's starting effective cap — see <see cref="PumpTopic.Capacity" />. No setting adjusts this; it is not the pacing lever (rows-per-run is).</summary>
    internal const int PumpCapacity = 8;

    internal const string OperationName = "embed.drain";


    /// <summary>The most recently warned-about invalid raw value, or null once a valid one is seen — this pass runs every drain, so warning on every pass for a persistent bad value would never stop (review finding 2, #517).</summary>
    private string? _lastWarnedRowsPerRun;

    /// <summary>
    ///     Completed after each drain pass (success, failure, or a signal that raced to an
    ///     empty pump); test seam.
    /// </summary>
    internal TickSignal Drains { get; } = new();

    public string Name => OperationName;

    public int Order => 2;

    public TimeSpan ExpectedDuration => TimeSpan.FromMinutes(10);

    /// <summary>A signal runs the drain; the interval is only a backstop, and the maintenance poll signals too.</summary>
    public ValueTask<TimeSpan> ReadIntervalAsync(CancellationToken cancellationToken) => new(TimeSpan.FromHours(1));

    public Task WaitForWorkAsync(CancellationToken cancellationToken) => pump.WaitForItemAsync(cancellationToken);

    /// <summary>
    ///     Takes one queued request and drains it, then returns the rows of both corpora still to embed. A pass
    ///     that used its whole row budget also signals its corpus again.
    /// </summary>
    public async Task<long> RunAsync(CancellationToken cancellationToken)
    {
        // Taking the request releases its coalesce key, so a signal during the drain queues a new pass.
        var taken = pump.DrainUpTo(1);
        if (taken.Count == 0)
        {
            return await CountWaitingAsync(cancellationToken);
        }

        try
        {
            await DrainOnceAsync(taken[0], cancellationToken);
        }
        catch (Exception ex) when (!cancellationToken.IsCancellationRequested)
        {
            reporter.PassFailed(logger, taken[0].Corpus, ex);
        }
        finally
        {
            Drains.Increment();
        }

        return await CountWaitingAsync(cancellationToken);
    }

    private async Task<long> CountWaitingAsync(CancellationToken cancellationToken)
    {
        await using var connection = await factory.OpenBankAsync(cancellationToken);
        return await connection.ExecuteScalarAsync<long>(
            new CommandDefinition(MemorySql.CountDrainableEmbed, cancellationToken: cancellationToken));
    }

    /// <summary>One drain pass for one request: open a connection, drain up to the configured rows-per-run for its corpus. Test seam.</summary>
    internal async Task DrainOnceAsync(EmbedDrainRequest request, CancellationToken cancellationToken)
    {
        reporter.PassStarted(logger, request.Corpus);
        using var pass = telemetry.Begin(OperationName);
        var startedAt = timeProvider.GetTimestamp();
        try
        {
            var raw = await settings.GetSettingAsync(BankMaintenanceConfigKeys.EmbedRowsPerRunGlobal, cancellationToken);
            var rowsPerRun = ResolveRowsPerRun(raw);
            await using var connection = await factory.OpenBankAsync(cancellationToken);
            var drained = request.Corpus == EmbedCorpus.Code
                ? await codeEmbedder.EmbedPendingBatchAsync(connection, rowsPerRun, cancellationToken)
                : await entryEmbedder.EmbedPendingBatchAsync(connection, rowsPerRun, cancellationToken);

            if (drained > 0)
            {
                pass.NoteWork();
            }

            // A full row budget means the backlog may not be empty — EmbedPendingBatchAsync counts
            // only rows whose UPDATE landed, so this is real progress and cannot spin once the
            // corpus is actually exhausted. Re-signal instead of waiting out the 15s poll (WP1).
            if (drained >= rowsPerRun && !pump.TryEnqueue(request))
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
