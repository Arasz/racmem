namespace AiRaccoon.Infrastructure.Execution;

/// <summary>The topics of both lanes, each in the order its lane visits them.</summary>
public sealed record ExecutorLanes(
    IReadOnlyList<ILaneTopic> Embedding,
    IReadOnlyList<ILaneTopic> Other,
    LaneAdmission? Admission = null);
