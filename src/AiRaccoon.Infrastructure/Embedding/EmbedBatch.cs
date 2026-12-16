namespace AiRaccoon.Infrastructure.Embedding;

/// <summary>What one batch read from the pending rows, and how many of them it embedded.</summary>
public readonly record struct EmbedBatch(int Selected, int Embedded);
