namespace AiRaccoon.Infrastructure.Metrics;

/// <summary>The process's I/O totals since start, or null where the OS offers none.</summary>
public interface IProcessIoCounters
{
    ProcessIo? Read();
}

public readonly record struct ProcessIo(ulong ReadOperations, ulong ReadBytes, ulong WriteOperations, ulong WriteBytes);
