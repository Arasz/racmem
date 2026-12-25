using AiRaccoon.Core.Observability;

namespace AiRaccoon.Infrastructure.Execution;

/// <summary>What a pass reads once: its projects, and the state every project shares.</summary>
internal sealed record PassPlan<TState>(IReadOnlyList<string> Projects, TState State);

/// <summary>
///     One pass over the projects, handled one project per turn and reported as one telemetry operation.
///     <paramref name="open" /> returns null when there is nothing to do; <paramref name="runProject" />
///     handles its own failures and returns how many it counted. One lane runs it.
/// </summary>
internal sealed class PerProjectPass<TState>(
    IOperationTelemetry telemetry,
    string operation,
    Func<IOperationScope, CancellationToken, Task<PassPlan<TState>?>> open,
    Func<string, TState, CancellationToken, Task<int>> runProject,
    Action<IOperationScope, int, TState> completed) : IDisposable
    where TState : class
{
    private IOperationScope? _scope;
    private PassPlan<TState>? _plan;
    private int _next;
    private int _failures;

    /// <summary>True while a pass has projects left.</summary>
    public bool HasMore => _plan is not null;

    /// <summary>Handles the next project, opening a pass first. A turn that throws ends the pass.</summary>
    public async Task RunTurnAsync(CancellationToken cancellationToken)
    {
        _scope ??= telemetry.Begin(operation);
        try
        {
            _plan ??= await open(_scope, cancellationToken);
            if (_plan is not null)
            {
                // Advanced before the work, so a project that throws is not tried again in this pass.
                var projectId = _plan.Projects[_next++];
                _failures += await runProject(projectId, _plan.State, cancellationToken);
                if (_next < _plan.Projects.Count)
                {
                    return;
                }

                completed(_scope, _plan.Projects.Count, _plan.State);
            }

            if (_failures > 0)
            {
                _scope.PartiallyFailed(_failures);
            }
            else
            {
                _scope.Succeeded();
            }

            Close();
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            Close(); // shutdown cut the pass short: abandoned, not failed
            throw;
        }
        catch (Exception ex)
        {
            _scope.Failed(ex);
            Close();
            throw;
        }
    }

    /// <summary>One whole pass, turn after turn.</summary>
    public async Task RunAllAsync(CancellationToken cancellationToken)
    {
        do
        {
            await RunTurnAsync(cancellationToken);
        } while (HasMore);
    }

    /// <summary>Closes an open pass as abandoned.</summary>
    public void Dispose() => Close();

    private void Close()
    {
        _scope?.Dispose();
        _scope = null;
        _plan = null;
        _next = 0;
        _failures = 0;
    }
}
