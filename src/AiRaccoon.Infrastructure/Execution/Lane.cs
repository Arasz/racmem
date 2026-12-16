namespace AiRaccoon.Infrastructure.Execution;

/// <summary>Visits its topics in declared order and runs one request per visit, one turn at a time.</summary>
public sealed class Lane(IReadOnlyList<ILaneTopic> topics, LaneAdmission? admission = null)
{
    private readonly LaneAdmission _admission = admission ?? new LaneAdmission();

    public async Task RunAsync(CancellationToken cancellationToken)
    {
        while (!cancellationToken.IsCancellationRequested)
        {
            var ran = false;
            foreach (var topic in topics)
            {
                cancellationToken.ThrowIfCancellationRequested();
                // Entered before the topic drains, so a request stays queued while admission is closed.
                await _admission.EnterTurnAsync(cancellationToken);
                try
                {
                    _admission.MarkTurn(true);
                    ran |= await topic.RunOneAsync(cancellationToken);
                }
                finally
                {
                    _admission.MarkTurn(false);
                    _admission.ExitTurn();
                }
            }

            if (!ran)
            {
                await WaitForAnyAsync(cancellationToken);
            }
        }
    }

    private async Task WaitForAnyAsync(CancellationToken cancellationToken)
    {
        // Cancelled when the wait ends, so the waits that lost do not pile up.
        using var wait = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        var waits = topics.Select(topic => topic.WaitForRequestAsync(wait.Token)).ToList();
        await Task.WhenAny(waits);
        await wait.CancelAsync();
    }
}
