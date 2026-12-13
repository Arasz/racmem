namespace AiRaccoon.Infrastructure.Execution;

/// <summary>Visits its topics in declared order and runs one request per visit, one turn at a time.</summary>
public sealed class Lane(IReadOnlyList<ILaneTopic> topics)
{
    public async Task RunAsync(CancellationToken cancellationToken)
    {
        while (!cancellationToken.IsCancellationRequested)
        {
            var ran = false;
            foreach (var topic in topics)
            {
                cancellationToken.ThrowIfCancellationRequested();
                ran |= await topic.RunOneAsync(cancellationToken);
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
