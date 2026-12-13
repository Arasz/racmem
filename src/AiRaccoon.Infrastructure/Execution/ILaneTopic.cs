namespace AiRaccoon.Infrastructure.Execution;

/// <summary>One request type on a lane: waits for a request and runs one turn for it.</summary>
public interface ILaneTopic
{
    Type RequestType { get; }

    Task WaitForRequestAsync(CancellationToken cancellationToken);

    /// <summary>Runs one pending request; false when none was pending.</summary>
    Task<bool> RunOneAsync(CancellationToken cancellationToken);
}
