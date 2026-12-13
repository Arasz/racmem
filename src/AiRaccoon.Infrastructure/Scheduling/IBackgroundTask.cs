namespace AiRaccoon.Infrastructure.Scheduling;

/// <summary>One piece of periodic work that <see cref="BackgroundScheduler" /> runs in turn with the others.</summary>
public interface IBackgroundTask
{
    string Name { get; }

    /// <summary>Tasks due at the same time run from the lowest value up.</summary>
    int Order { get; }

    /// <summary>A turn longer than this is logged; it is never cancelled.</summary>
    TimeSpan ExpectedDuration { get; }

    /// <summary>The time from the end of one turn to the next. A throw keeps the last one; under 1 s is raised to 1 s.</summary>
    ValueTask<TimeSpan> ReadIntervalAsync(CancellationToken cancellationToken);

    /// <summary>Does one turn and returns the number of units still waiting.</summary>
    Task<long> RunAsync(CancellationToken cancellationToken);
}
