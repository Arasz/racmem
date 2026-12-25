namespace AiRaccoon.Infrastructure.Execution;

/// <summary>Lets one closer at a time keep a lane between turns: close waits for the running turn, open lets turns start.</summary>
public sealed class LaneAdmission
{
    private readonly Lock _gate = new();
    private readonly AsyncLocal<bool> _inTurn = new();
    private int _activeTurns;
    private TaskCompletionSource<bool>? _drained;
    private bool _longTurn;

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
                _longTurn = false;
                _drained?.TrySetResult(true);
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

    /// <summary>
    ///     The running turn will take long: a closer that waits, or arrives before the turn ends, is deferred
    ///     instead of waiting. Without a running turn this does nothing.
    /// </summary>
    public void MarkLongTurn()
    {
        lock (_gate)
        {
            if (_activeTurns == 0)
            {
                return;
            }

            _longTurn = true;
            if (_drained is { } waiting && waiting.TrySetResult(false))
            {
                Reopen();
            }
        }
    }

    /// <summary>False, with admission left open, when a long turn runs.</summary>
    public async Task<bool> CloseAsync(CancellationToken cancellationToken)
    {
        ThrowIfInTurn();
        Task<bool> drained;
        lock (_gate)
        {
            if (_longTurn)
            {
                return false;
            }

            _reopened ??= Signal();
            if (_activeTurns == 0)
            {
                return true;
            }

            _drained ??= new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            drained = _drained.Task;
        }

        return await drained.WaitAsync(cancellationToken);
    }

    /// <summary>Runs <paramref name="work" /> with admission closed; false when it was deferred and did not run.</summary>
    public async Task<bool> RunClosedAsync(Func<Task> work, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(work);
        ThrowIfInTurn();
        var deferred = false;
        try
        {
            if (!await CloseAsync(cancellationToken))
            {
                deferred = true;
                return false;
            }

            await work();
            return true;
        }
        finally
        {
            if (!deferred)
            {
                Open();
            }
        }
    }

    public void Open()
    {
        lock (_gate)
        {
            Reopen();
        }
    }

    private void Reopen()
    {
        _reopened?.TrySetResult();
        _reopened = null;
        _drained = null;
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
