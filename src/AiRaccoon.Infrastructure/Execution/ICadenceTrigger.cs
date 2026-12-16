namespace AiRaccoon.Infrastructure.Execution;

/// <summary>Sends a request on its own cadence until cancelled.</summary>
public interface ICadenceTrigger
{
    Task RunAsync(CancellationToken cancellationToken);
}
