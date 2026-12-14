namespace AiRaccoon.Infrastructure.Execution;

/// <summary>Background work that runs on a lane: it builds the topic that feeds it.</summary>
public interface ILaneTurn
{
    ILaneTopic CreateTopic();
}
