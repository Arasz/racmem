namespace AiRaccoon.Infrastructure.Scheduling;

/// <summary>A task that also runs as soon as work arrives, ahead of its interval.</summary>
public interface ISignalledTask : IBackgroundTask
{
    /// <summary>Completes when work waits. A turn must take what completed it, or it runs again at once.</summary>
    Task WaitForWorkAsync(CancellationToken cancellationToken);
}
