using System.Collections.Concurrent;

namespace MessageDispatching;

/// <summary>How a single-producer dispatcher worker waits for its next ready key.</summary>
public enum SingleProducerWaitStrategy
{
    /// <summary>Block immediately when the ready queue is empty (default).</summary>
    Blocking = 0,

    /// <summary>Briefly spin with exponential backoff before blocking. May increase CPU use and tail latency.</summary>
    Adaptive = 1
}

/// <summary>
/// Fixed workers process each key in FIFO order. All writes for equal keys must
/// be serialized by the caller, without overlap or reentrancy. Switching producer
/// threads requires synchronized handoff. Different keys may be written concurrently.
/// </summary>
/// <remarks>
/// Keys stay registered for the dispatcher lifetime. Queues are unbounded and
/// sustained overload can exhaust memory. A blocking handler stalls its entire worker.
/// </remarks>
public sealed class SingleProducerKeyedDispatcher<TKey, TMessage> : IAsyncDisposable
    where TKey : notnull
{
    private sealed class KeyState(Worker owner)
    {
        internal readonly Worker Owner = owner;
        internal readonly SegmentedSpscQueue<TMessage> Messages = new(256);
        internal long Credits;
    }

    // Keep the activating key instance across turns, even for equal aliases.
    private readonly record struct Turn(KeyState State, TKey Key);

    // Each fixed worker owns one slot. Its totals remain available after drain.
    private sealed class Counters
    {
        internal long Completed;
        // Upper half counts busy workers, lower half counts queued turns.
        internal long Turns;
    }

    private sealed class Worker(Counters counters, bool adaptive)
    {
        internal readonly Counters Counts = counters;
        // One reader, many publishers (including the reader returning a turn).
        // Checking both predicates under the publisher's lock prevents lost wakeups.
        private readonly Queue<Turn> _ready = new();
        private bool _finished;

        internal void Schedule(Turn turn)
        {
            lock (_ready)
            {
                _ready.Enqueue(turn);
                if (_ready.Count == 1)
                    Monitor.Pulse(_ready);
            }
        }

        internal bool TryTake(out Turn turn)
        {
            if (adaptive)
            {
                // The low word is only a hint. Always recheck work and shutdown
                // under the publisher's lock before sleeping, even after a spin.
                for (int delay = 1; delay <= 256 && (int)Volatile.Read(ref Counts.Turns) == 0; delay <<= 1)
                    Thread.SpinWait(delay);
            }

            lock (_ready)
            {
                while (!_ready.TryDequeue(out turn))
                {
                    if (_finished)
                        return false;
                    Monitor.Wait(_ready);
                }
                return true;
            }
        }

        internal void Finish()
        {
            lock (_ready)
            {
                _finished = true;
                Monitor.Pulse(_ready);
            }
        }
    }

    private readonly object _lifetime = new();
    private readonly CancellationTokenSource _stop = new();
    private ConcurrentDictionary<TKey, KeyState> _states = new();
    private readonly object _registration = new();
    private readonly Worker[] _workers;
    private readonly Counters[] _counts;
    private readonly int _batchSize;
    private Task? _drain;
    private Task? _dispose;

    // Sign bit closes admission. Low bits count lifetime reservations less
    // rollbacks, including temporary GetWriter reservations. Consumers never
    // write this word. Pending = admitted - sum(completed).
    private const long Closed = long.MinValue;
    private sealed class Admission
    {
        internal long Value = Closed;
    }

    private readonly Admission _admission = new();
    private int _closing;
    private int _finished;
    private int _keyCount;
    private int _workerCount;
    private const long Busy = 1L << 32;

    /// <summary>The fixed wait policy for all workers in this dispatcher.</summary>
    public SingleProducerWaitStrategy WaitStrategy { get; }

    /// <summary>Create a dispatcher whose idle workers block immediately.</summary>
    public SingleProducerKeyedDispatcher(DispatcherOptions? options = null)
        : this(options, SingleProducerWaitStrategy.Blocking)
    {
    }

    /// <summary>Create a dispatcher with an explicit worker wait policy.</summary>
    /// <param name="options">Dispatcher settings, or null for defaults.</param>
    /// <param name="waitStrategy">Adaptive trades bounded spinning for fewer sleeps between bursts.</param>
    public SingleProducerKeyedDispatcher(DispatcherOptions? options, SingleProducerWaitStrategy waitStrategy)
    {
        if (waitStrategy is not (SingleProducerWaitStrategy.Blocking or SingleProducerWaitStrategy.Adaptive))
            throw new ArgumentOutOfRangeException(nameof(waitStrategy));
        WaitStrategy = waitStrategy;
        options ??= new DispatcherOptions();
        options.Validate();
        if (options.IsDynamicScalingEnabled)
            throw new NotSupportedException("SingleProducerKeyedDispatcher requires fixed parallelism. Set MaxParallelism to zero or Parallelism.");

        _batchSize = options.KeyBatchSize;
        _workers = new Worker[options.Parallelism];
        _counts = new Counters[_workers.Length];
        for (int i = 0; i < _workers.Length; i++)
        {
            _counts[i] = new Counters();
            _workers[i] = new Worker(_counts[i], waitStrategy == SingleProducerWaitStrategy.Adaptive);
        }
    }

    public void Start(IKeyedMessageHandler<TKey, TMessage> handler)
    {
        ArgumentNullException.ThrowIfNull(handler);
        lock (_lifetime)
        {
            ObjectDisposedException.ThrowIf(_dispose is not null, this);
            if (_drain is not null)
                throw new InvalidOperationException("The dispatcher has already started or completed.");

            var tasks = new List<Task>(_workers.Length);
            try
            {
                foreach (var worker in _workers)
                    tasks.Add(Task.Factory.StartNew(() => Run(worker, handler), CancellationToken.None,
                        TaskCreationOptions.LongRunning, TaskScheduler.Default));
            }
            catch
            {
                _workerCount = tasks.Count;
                _drain = Task.WhenAll(tasks);
                FinishWorkers();
                throw;
            }
            _workerCount = tasks.Count;
            _drain = Task.WhenAll(tasks);
            Volatile.Write(ref _admission.Value, 0);
        }
    }

    /// <summary>
    /// Register a nonempty set of distinct keys once before Start.
    /// Rates are positive relative message frequencies.
    /// Larger rates go first (input order breaks ties), each to the least loaded
    /// worker (lowest index breaks ties). Later keys use ordinary round robin.
    /// </summary>
    public void RegisterWeightedKeys(IEnumerable<(TKey Key, int Rate)> plan)
    {
        ArgumentNullException.ThrowIfNull(plan);
        // Enumerate and run user-defined key equality outside dispatcher locks.
        var states = new ConcurrentDictionary<TKey, KeyState>();
        var loads = new long[_workers.Length];
        foreach (var (key, rate) in plan.OrderByDescending(entry => entry.Rate))
        {
            ArgumentNullException.ThrowIfNull(key);
            if (rate <= 0)
                throw new ArgumentOutOfRangeException(nameof(plan), "Rates must be positive.");
            int owner = 0;
            for (int i = 1; i < loads.Length; i++)
                if (loads[i] < loads[owner]) owner = i;
            if (!states.TryAdd(key, new KeyState(_workers[owner])))
                throw new ArgumentException("Duplicate key.", nameof(plan));
            loads[owner] += rate;
        }

        int count = states.Count;
        if (count == 0)
            throw new ArgumentException("At least one key is required.", nameof(plan));

        lock (_lifetime)
        {
            if (_drain is not null || _keyCount != 0)
                throw new InvalidOperationException("Register a single plan before Start.");
            // Start holds this same lock and releases admission only after setup.
            // Reserve acquires admission before any producer can read _states.
            _states = states;
            Volatile.Write(ref _keyCount, count);
        }
    }

    /// <summary>
    /// Register a stable key while accepting messages. Cache the returned writer
    /// to skip subsequent key lookups. Binding does not reserve future writes.
    /// </summary>
    public Writer GetWriter(TKey key)
    {
        Reserve(default);
        try
        {
            return new Writer(this, key);
        }
        finally
        {
            Rollback();
        }
    }

    /// <summary>
    /// All writers and direct calls for equal keys share one queue. Serialize
    /// them together, including across producer thread handoffs.
    /// </summary>
    public sealed class Writer
    {
        private readonly SingleProducerKeyedDispatcher<TKey, TMessage> _dispatcher;
        private readonly TKey _key;
        private readonly KeyState _state;

        internal Writer(SingleProducerKeyedDispatcher<TKey, TMessage> dispatcher, TKey key)
        {
            _dispatcher = dispatcher;
            _key = key;
            _state = dispatcher.GetOrCreateState(key);
        }

        public void Enqueue(TMessage message, CancellationToken cancellationToken = default) =>
            _dispatcher.EnqueueCore(_state, _key, message, cancellationToken);
    }

    public void Enqueue(TKey key, TMessage message, CancellationToken cancellationToken = default) =>
        EnqueueCore(null, key, message, cancellationToken);

    private void EnqueueCore(KeyState? state, TKey key, TMessage message, CancellationToken cancellationToken)
    {
        Reserve(cancellationToken);
        try
        {
            Publish(state ?? GetOrCreateState(key), key, message);
        }
        catch
        {
            Rollback();
            throw;
        }
    }

    private void Reserve(CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        long admitted = Volatile.Read(ref _admission.Value);
        while (admitted is >= 0 and < long.MaxValue)
        {
            long observed = Interlocked.CompareExchange(ref _admission.Value, admitted + 1, admitted);
            if (observed == admitted)
                return;
            admitted = observed;
        }
        if (admitted == long.MaxValue)
            throw new OverflowException("Dispatcher reservation limit reached.");
        throw new InvalidOperationException("The dispatcher is not accepting new messages.");
    }

    private KeyState GetOrCreateState(TKey key)
    {
        if (_states.TryGetValue(key, out var state))
            return state;

        lock (_registration)
        {
            if (_states.TryGetValue(key, out state))
                return state;
            state = new KeyState(_workers[_keyCount % _workers.Length]);
            if (!_states.TryAdd(key, state))
                throw new InvalidOperationException("Key registration failed.");
            Interlocked.Increment(ref _keyCount);
            return state;
        }
    }

    private void Publish(KeyState state, TKey key, TMessage message)
    {
        state.Messages.Enqueue(message);
        // Credits cover both waiting and in-flight messages. Only the transition
        // from idle creates a turn. The worker either sees this credit at the
        // batch boundary or has already released the key for a new activation.
        if (Interlocked.Increment(ref state.Credits) == 1)
        {
            Interlocked.Increment(ref state.Owner.Counts.Turns);
            state.Owner.Schedule(new Turn(state, key));
        }
    }

    private void Run(Worker worker, IKeyedMessageHandler<TKey, TMessage> handler)
    {
        try
        {
            while (worker.TryTake(out var turn))
            {
                Interlocked.Add(ref worker.Counts.Turns, Busy - 1);
                ProcessTurn(worker.Counts, turn, handler);
            }
        }
        finally
        {
            Interlocked.Decrement(ref _workerCount);
        }
    }

    private void ProcessTurn(Counters counts, Turn turn, IKeyedMessageHandler<TKey, TMessage> handler)
    {
        var state = turn.State;
        int count = (int)Math.Min(_batchSize, Volatile.Read(ref state.Credits));
        for (int i = 0; i < count; i++)
        {
            if (!state.Messages.TryDequeue(out var message))
                throw new InvalidOperationException("A published message is missing.");
            try
            {
                handler.Handle(turn.Key, message, _stop.Token);
            }
            catch (Exception error)
            {
                try
                {
                    handler.HandleError(turn.Key, message, error, _stop.Token);
                }
                catch (Exception)
                {
                    // Reporting failures must not strand this key or other keys.
                }
            }
            // Single consumer per slot. Publish each attempt before the next callback.
            if (i + 1 < count)
                Volatile.Write(ref counts.Completed, counts.Completed + 1);
        }

        // Hold the last reservation until the turn has retired or been returned.
        if (Interlocked.Add(ref state.Credits, -count) == 0)
        {
            Interlocked.Add(ref counts.Turns, -Busy);
        }
        else
        {
            Interlocked.Add(ref counts.Turns, 1 - Busy);
            state.Owner.Schedule(turn);
        }
        // Full fence before checking admission, paired with Complete's Exchange.
        // Either close sees this final increment or we see close and recheck.
        Interlocked.Increment(ref counts.Completed);
        if (Volatile.Read(ref _closing) != 0)
            TryFinish();
    }

    private void Rollback()
    {
        if (Interlocked.Decrement(ref _admission.Value) < 0)
            TryFinish();
    }

    private long Completed()
    {
        long total = 0;
        foreach (var slot in _counts)
            total += Volatile.Read(ref slot.Completed);
        return total;
    }

    private void TryFinish()
    {
        // Once closed, admitted can only decrease and completed can only
        // increase. Concurrent scans can miss zero but cannot invent it.
        long admitted = Volatile.Read(ref _admission.Value) & long.MaxValue;
        if (admitted == Completed() && Interlocked.Exchange(ref _finished, 1) == 0)
            FinishWorkers();
    }

    private void FinishWorkers()
    {
        foreach (var worker in _workers)
            worker.Finish();
    }

    /// <summary>Stop admission. Already admitted writes and handler attempts drain normally.</summary>
    public void Complete()
    {
        lock (_lifetime)
        {
            _drain ??= Task.CompletedTask;
            if (Interlocked.Or(ref _admission.Value, Closed) >= 0)
            {
                // Workers only need the close notification, never the producer
                // count on an open dispatcher. Publish before scanning slots.
                Interlocked.Exchange(ref _closing, 1);
                TryFinish();
            }
        }
    }

    /// <summary>Stop admission and wait for worker exit. Cancellation only cancels the wait.</summary>
    public ValueTask CompleteAsync(CancellationToken cancellationToken = default)
    {
        Complete();
        return new ValueTask(_drain!.WaitAsync(cancellationToken));
    }

    /// <summary>
    /// Close admission and signal cancellation to handlers. Every admitted message
    /// still receives an attempt, including queued messages with the canceled token.
    /// Waits for all workers, so handlers must return for disposal to finish.
    /// </summary>
    public ValueTask DisposeAsync()
    {
        lock (_lifetime)
        {
            Complete();
            return new ValueTask(_dispose ??= DisposeCoreAsync());
        }
    }

    private async Task DisposeCoreAsync()
    {
        try
        {
            await Task.WhenAll(_stop.CancelAsync(), _drain!).ConfigureAwait(false);
        }
        finally
        {
            _stop.Dispose();
        }
    }

    /// <summary>Live counters sampled independently. Completed counts attempts including errors.</summary>
    public KeyedDispatcherStats GetStats()
    {
        // Sample attempts first so concurrent publication cannot make pending negative.
        long completed = Completed();
        long admitted = Volatile.Read(ref _admission.Value);
        long pending = (admitted & long.MaxValue) - completed;
        long turns = 0;
        foreach (var slot in _counts)
            turns += Volatile.Read(ref slot.Turns);
        int busy = (int)(turns >> 32);
        int ready = (int)turns;
        int workers = Volatile.Read(ref _workerCount);
        return new KeyedDispatcherStats(pending, completed,
            Volatile.Read(ref _keyCount), workers, admitted < 0 && pending == 0 ? 0 : _workers.Length,
            busy, ready, 0, 0, workers > 0 && busy >= workers && ready > 0, 0, 0, admitted >= 0)
        {
            ActiveKeyCount = busy + ready,
            CapacityLimit = _workers.Length
        };
    }
}
