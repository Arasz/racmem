using AiRaccoon.Core.Metrics;

namespace AiRaccoon.Infrastructure.Metrics;

/// <summary>Reads the server process's current resource use as measurement rows.</summary>
public interface IRuntimeSampler
{
    IReadOnlyList<Measurement> Sample();
}
