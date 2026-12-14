using AiRaccoon.Core.Observability;
using AiRaccoon.Infrastructure.Maintenance;

namespace AiRaccoon.Tests.TestHelpers;

/// <summary>Counts the finished scopes of one operation, so a test can wait for a background turn to end.</summary>
internal sealed class TurnTelemetry(string operation) : IOperationTelemetry
{
    public TickSignal Turns { get; } = new();

    public IOperationScope Begin(string name) => name == operation ? new Scope(Turns) : TestTelemetry.None.Begin(name);

    private sealed class Scope(TickSignal turns) : IOperationScope
    {
        public void Tag(string key, string value) { }

        public void NoteWork() { }

        public void RecordRows(long rows) { }

        public void Succeeded() { }

        public void Failed(Exception exception) { }

        public void PartiallyFailed(int failureCount) { }

        public void Dispose() => turns.Increment();
    }
}
