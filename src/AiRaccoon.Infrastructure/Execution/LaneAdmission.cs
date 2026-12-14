namespace AiRaccoon.Infrastructure.Execution;

/// <summary>Lets one closer at a time keep a lane between turns: close waits for the running turn, open lets turns start.</summary>
public sealed class LaneAdmission
{
    private readonly Lock _gate = new();
    private readonly AsyncLocal<bool> _inTurn = new();
    private int _activeTurns;
    private TaskCompletionSource? _drained;

    // Set exactly while admission is closed.
    private TaskCompletionSource? _reopened;

    public async Task EnterTurnAsync(CancellationToken cancellationToken)
    {
        while (true)
        {
            Task reopened;
            lock (_gate)
            {
                if (_reopened is null)
                {
                    _activeTurns++;
                    return;
                }

                reopened = _reopened.Task;
            }

            await reopened.WaitAsync(cancellationToken);
        }
    }

    public void ExitTurn()
    {
        lock (_gate)
        {
            if (--_activeTurns == 0)
            {
                _drained?.TrySetResult();
            }
        }
    }

    /// <summary>Whether a close is pending or in force; test seam.</summary>
    internal bool IsClosed
    {
        get
        {
            lock (_gate)
            {
                return _reopened is not null;
            }
        }
    }

    /// <summary>Marks the caller's flow as inside an admitted turn, which may not close the lane.</summary>
    internal void MarkTurn(bool inTurn) => _inTurn.Value = inTurn;

    /// <summary>Stops new turns at once, then waits for the running ones. Call <see cref="Open" /> even if this throws.</summary>
    public async Task CloseAsync(CancellationToken cancellationToken)
    {
        ThrowIfInTurn();
        Task drained;
        lock (_gate)
        {
            _reopened ??= Signal();
            if (_activeTurns == 0)
            {
                return;
            }

            _drained ??= Signal();
            drained = _drained.Task;
        }

        await drained.WaitAsync(cancellationToken);
    }

    /// <summary>Runs <paramref name="work" /> while closed and reopens however it ends.</summary>
    public async Task RunClosedAsync(Func<Task> work, CancellationToken cancellationToken)
    {
        // Before the try: a refused caller must not reopen a lane someone else closed.
        ThrowIfInTurn();
        try
        {
            await CloseAsync(cancellationToken);
            await work();
        }
        finally
        {
            Open();
        }
    }

    public void Open()
    {
        lock (_gate)
        {
            _reopened?.TrySetResult();
            _reopened = null;
            _drained = null;
        }
    }

    private void ThrowIfInTurn()
    {
        if (_inTurn.Value)
        {
            throw new InvalidOperationException("A turn on this lane cannot close it: it would wait for itself.");
        }
    }

    private static TaskCompletionSource Signal() => new(TaskCreationOptions.RunContinuationsAsynchronously);
}
