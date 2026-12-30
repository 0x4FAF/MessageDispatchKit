using System.Collections.Frozen;
using System.Diagnostics;
using System.Threading.Channels;

namespace MessageDispatching;

/// <summary>
/// Serializes callbacks for equal keys while sharing workers across keys.
/// Serialize all writes for equal keys across direct calls and bound writers.
/// Changing producers requires a synchronized handoff. Different keys can
/// be written concurrently. Each activation retains its initiating instance
/// until drained. Keys are registered permanently and backlog is unbounded.
/// </summary>
public sealed class KeyedOrderedDispatcher<TKey, TMessage> : IAsyncDisposable
    where TKey : notnull
{
    private sealed class KeyState
    {
        internal readonly SegmentedSpscQueue<TMessage> Messages = new(256);
        internal TKey ActivationKey = default!;
        internal long Credits; // Published messages, including the current batch.
        internal long ReadyTimestamp;
    }

    // Published as copy-on-write frozen snapshots: hot-path reads are lock-free once a key exists,
    // while the rare first enqueue for a new key takes the lock and publishes a rebuilt map.
    private readonly object _statesLock = new();
    private FrozenDictionary<TKey, KeyState> _states = FrozenDictionary<TKey, KeyState>.Empty;
    private readonly Channel<KeyState> _readyKeys;
    private readonly DispatcherOptions _options;
    private readonly Action<DispatcherScaleChange>? _scaleObserver;
    private readonly CancellationTokenSource _stopCts = new();
    private readonly CancellationTokenSource _scaleCts = new();
    private readonly object _lifetimeLock = new();
    private readonly object _workersLock = new();
    private readonly List<WorkerRegistration> _workers = new();
    private readonly LoadMatchingScalingPolicy? _scalingPolicy;
    private readonly DispatcherLoadMonitor? _loadMonitor;
    private Task? _scaleController;

    // Close admission atomically with respect to in-flight writes and registrations.
    private const long Closed = long.MinValue;
    private long _admission = Closed;
    private long PendingMessages => Volatile.Read(ref _admission) & long.MaxValue;
    private bool Accepting => Volatile.Read(ref _admission) >= 0;
    private long _completedMessages;
    private long _scaleUpCount;
    private long _scaleDownCount;
    private int _workerCount;
    private int _desiredWorkerCount;
    private int _busyWorkers;
    private int _readyKeyCount;
    private int _activeKeyCount;
    private double _averageBusyWorkers;
    private double _readyKeyWaitMilliseconds;
    private double _processCpuUtilization;
    private int _capacityLimit;
    private double _throughput;
    private double _smoothedThroughput;
    private IKeyedMessageHandler<TKey, TMessage>? _handler;
    private bool _started;
    private bool _completed;
    private bool _disposed;

    public KeyedOrderedDispatcher(DispatcherOptions? options = null)
    {
        _options = options ?? new DispatcherOptions();
        _options.Validate();
        _scaleObserver = _options.ScaleObserver;
        _scalingPolicy = _options.IsDynamicScalingEnabled
            ? new LoadMatchingScalingPolicy(_options)
            : null;
        _capacityLimit = _scalingPolicy?.CapacityLimit ?? _options.Parallelism;
        _loadMonitor = _options.IsDynamicScalingEnabled ? new DispatcherLoadMonitor() : null;

        // At most one ready entry per active key. Messages stay in the per-key FIFO.
        _readyKeys = Channel.CreateUnbounded<KeyState>(
            new UnboundedChannelOptions
            {
                SingleReader = false,
                SingleWriter = false,
                AllowSynchronousContinuations = false
            });
    }

    public void Start(IKeyedMessageHandler<TKey, TMessage> handler)
    {
        ArgumentNullException.ThrowIfNull(handler);

        lock (_lifetimeLock)
        {
            if (_disposed)
            {
                throw new ObjectDisposedException(nameof(KeyedOrderedDispatcher<TKey, TMessage>));
            }

            if (_completed)
            {
                throw new InvalidOperationException("The dispatcher has already been completed.");
            }

            if (_started)
            {
                throw new InvalidOperationException("The dispatcher has already been started.");
            }

            Volatile.Write(ref _handler, handler);
            _started = true;
            Volatile.Write(ref _admission, 0);
            Volatile.Write(ref _desiredWorkerCount, _options.Parallelism);
            _loadMonitor?.Start();

            lock (_workersLock)
            {
                for (var i = 0; i < _options.Parallelism; i++)
                {
                    StartWorkerCore();
                }
            }

            if (_options.IsDynamicScalingEnabled)
            {
                _scaleController = ScaleControllerLoopAsync(_scaleCts.Token);
            }
        }
    }

    public KeyedDispatcherStats GetStats()
    {
        var workerCount = Volatile.Read(ref _workerCount);
        var busyWorkers = Volatile.Read(ref _busyWorkers);
        var readyKeyCount = Volatile.Read(ref _readyKeyCount);

        return new KeyedDispatcherStats(
            PendingMessages,
            Interlocked.Read(ref _completedMessages),
            Volatile.Read(ref _states).Count,
            workerCount,
            Volatile.Read(ref _desiredWorkerCount),
            busyWorkers,
            readyKeyCount,
            Volatile.Read(ref _throughput),
            Volatile.Read(ref _smoothedThroughput),
            IsSaturated(workerCount, busyWorkers, readyKeyCount),
            Interlocked.Read(ref _scaleUpCount),
            Interlocked.Read(ref _scaleDownCount),
            Accepting && !Volatile.Read(ref _disposed))
        {
            ActiveKeyCount = Volatile.Read(ref _activeKeyCount),
            AverageBusyWorkers = Volatile.Read(ref _averageBusyWorkers),
            ReadyKeyWaitMilliseconds = Volatile.Read(ref _readyKeyWaitMilliseconds),
            CapacityLimit = Volatile.Read(ref _capacityLimit),
            ProcessCpuUtilization = Volatile.Read(ref _processCpuUtilization)
        };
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
            ReleaseReservation();
        }
    }

    /// <summary>
    /// Shares the single producer queue with all direct calls and other writers
    /// for equal keys. Serialize these calls together, including across threads.
    /// </summary>
    public sealed class Writer
    {
        private readonly KeyedOrderedDispatcher<TKey, TMessage> _dispatcher;
        private readonly TKey _key;
        private readonly KeyState _state;

        internal Writer(KeyedOrderedDispatcher<TKey, TMessage> dispatcher, TKey key)
        {
            _dispatcher = dispatcher;
            _key = key;
            _state = dispatcher.GetOrCreateState(key);
        }

        /// <summary>Serialize with every other write for an equal key, including direct calls.</summary>
        public void Enqueue(TMessage message, CancellationToken cancellationToken = default) =>
            _dispatcher.EnqueueCore(_state, _key, message, cancellationToken);
    }

    /// <summary>
    /// Enqueue from the sole current producer for this key. Do not overlap with
    /// another write for an equal key, including calls through a bound writer.
    /// </summary>
    public void Enqueue(TKey key, TMessage message, CancellationToken cancellationToken = default) =>
        EnqueueCore(null, key, message, cancellationToken);

    private void EnqueueCore(KeyState? state, TKey key, TMessage message, CancellationToken cancellationToken)
    {
        Reserve(cancellationToken);
        try
        {
            cancellationToken.ThrowIfCancellationRequested();
            state ??= GetOrCreateState(key);
            state.Messages.Enqueue(message);
        }
        catch
        {
            ReleaseReservation();
            throw;
        }

        // A zero-to-one transition acquires ownership from the last consumer.
        // Credits cover the current batch until all callbacks have returned.
        if (Interlocked.Increment(ref state.Credits) == 1)
        {
            // No consumer can claim this state until we publish it.
            state.ActivationKey = key;
            Interlocked.Increment(ref _activeKeyCount);
            ScheduleKey(state);
        }
    }

    private void Reserve(CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        long admitted = Volatile.Read(ref _admission);
        while (admitted is >= 0 and < long.MaxValue)
        {
            long observed = Interlocked.CompareExchange(ref _admission, admitted + 1, admitted);
            if (observed == admitted)
                return;
            admitted = observed;
        }
        if (admitted == long.MaxValue)
            throw new OverflowException("Dispatcher reservation limit reached.");
        throw new InvalidOperationException("The dispatcher is not accepting new messages.");
    }

    public void Complete()
    {
        var shouldCompleteWorkQueue = false;

        lock (_lifetimeLock)
        {
            if (_disposed)
            {
                return;
            }

            _completed = true;
            shouldCompleteWorkQueue = Interlocked.Or(ref _admission, Closed) == 0;
        }

        if (shouldCompleteWorkQueue)
        {
            FinishGracefulDrain();
        }
    }

    public async ValueTask CompleteAsync(CancellationToken cancellationToken = default)
    {
        Complete();
        await WaitForScaleControllerAsync(cancellationToken).ConfigureAwait(false);
        await Task.WhenAll(GetWorkerSnapshot()).WaitAsync(cancellationToken).ConfigureAwait(false);
    }

    public async ValueTask DisposeAsync()
    {
        lock (_lifetimeLock)
        {
            if (_disposed)
            {
                return;
            }

            _completed = true;
            Volatile.Write(ref _disposed, true);
            Interlocked.Or(ref _admission, Closed);

            lock (_workersLock)
            {
                Volatile.Write(ref _desiredWorkerCount, 0);
            }
        }

        _readyKeys.Writer.TryComplete();
        _scaleCts.Cancel();
        _stopCts.Cancel();

        try
        {
            await WaitForScaleControllerAsync(default).ConfigureAwait(false);
            await Task.WhenAll(GetWorkerSnapshot()).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
        }
        finally
        {
            _stopCts.Dispose();
            _scaleCts.Dispose();
            _loadMonitor?.Dispose();
        }
    }

    private async Task ScaleControllerLoopAsync(CancellationToken cancellationToken)
    {
        try
        {
            using var timer = new PeriodicTimer(_options.DynamicScaling.SampleInterval);

            while (await timer.WaitForNextTickAsync(cancellationToken).ConfigureAwait(false))
            {
                if (IsTerminalDrain())
                {
                    return;
                }

                SampleScale();
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
        }
    }

    private void SampleScale()
    {
        List<WorkerRegistration>? retirements = null;
        var previousWorkerCount = 0;
        var currentWorkerCount = 0;
        var scalingPolicy = _scalingPolicy ??
            throw new InvalidOperationException("Dynamic scaling is not enabled.");

        lock (_workersLock)
        {
            PruneCompletedWorkersCore();

            if (IsTerminalDrain())
            {
                Volatile.Write(ref _desiredWorkerCount, 0);
                return;
            }

            var snapshot = _loadMonitor!.Sample(_workers,
                Volatile.Read(ref _workerCount),
                Volatile.Read(ref _desiredWorkerCount),
                Volatile.Read(ref _activeKeyCount),
                Volatile.Read(ref _readyKeyCount),
                Interlocked.Read(ref _completedMessages),
                _readyKeys.Reader.TryPeek(out var oldest) ? Volatile.Read(ref oldest.ReadyTimestamp) : null);
            var result = scalingPolicy.Observe(snapshot);

            Volatile.Write(ref _averageBusyWorkers, scalingPolicy.AverageBusyWorkers);
            Volatile.Write(ref _readyKeyWaitMilliseconds, snapshot.QueueWait.TotalMilliseconds);
            Volatile.Write(ref _processCpuUtilization, snapshot.CpuUtilization);
            Volatile.Write(ref _capacityLimit, scalingPolicy.CapacityLimit);

            PublishScalingResult(result);
            Volatile.Write(ref _desiredWorkerCount, result.DesiredWorkerCount);

            var workerCount = Volatile.Read(ref _workerCount);
            if (workerCount < result.DesiredWorkerCount)
            {
                previousWorkerCount = workerCount;
                while (Volatile.Read(ref _workerCount) < result.DesiredWorkerCount)
                {
                    StartWorkerCore();
                }

                currentWorkerCount = Volatile.Read(ref _workerCount);
                Interlocked.Add(ref _scaleUpCount, currentWorkerCount - previousWorkerCount);
            }
            else if (workerCount > result.DesiredWorkerCount)
            {
                retirements = RequestWaitingRetirementsCore();
            }
        }

        CancelRetirements(retirements);

        if (currentWorkerCount > previousWorkerCount && !Volatile.Read(ref _disposed))
        {
            NotifyScaleCompleted(previousWorkerCount, currentWorkerCount);
        }
    }

    private void PublishScalingResult(ScalingResult result)
    {
        Volatile.Write(ref _throughput, result.Throughput);
        Volatile.Write(ref _smoothedThroughput, result.SmoothedThroughput);
    }

    private async Task WorkerLoopAsync(
        WorkerRegistration registration,
        CancellationToken cancellationToken)
    {
        using var waitCts = CancellationTokenSource.CreateLinkedTokenSource(
            cancellationToken,
            registration.RetirementCts.Token);

        try
        {
            while (true)
            {
                if (TryClaimRetirement(registration))
                {
                    return;
                }

                while (_readyKeys.Reader.TryRead(out var state))
                {
                    Interlocked.Decrement(ref _readyKeyCount);
                    Interlocked.Increment(ref _busyWorkers);
                    if (_scalingPolicy is not null)
                    {
                        registration.BeginProcessing();
                    }
                    var shouldReschedule = false;

                    try
                    {
                        shouldReschedule = ProcessKey(state, cancellationToken);
                    }
                    finally
                    {
                        if (_scalingPolicy is not null)
                        {
                            registration.EndProcessing();
                        }
                        Interlocked.Decrement(ref _busyWorkers);
                    }

                    if (shouldReschedule)
                    {
                        ScheduleKey(state);
                    }

                    if (TryClaimRetirement(registration))
                    {
                        return;
                    }
                }

                if (TryClaimRetirement(registration))
                {
                    return;
                }

                SetWorkerWaiting(registration, true);
                try
                {
                    if (!await _readyKeys.Reader.WaitToReadAsync(waitCts.Token).ConfigureAwait(false))
                    {
                        return;
                    }
                }
                finally
                {
                    SetWorkerWaiting(registration, false);
                }
            }
        }
        catch (OperationCanceledException) when (
            cancellationToken.IsCancellationRequested ||
            registration.RetirementCts.IsCancellationRequested)
        {
        }
        finally
        {
            var dynamicRetirement = Volatile.Read(ref registration.RetirementRequested);
            int previousWorkerCount;
            int currentWorkerCount;

            lock (_workersLock)
            {
                previousWorkerCount = Volatile.Read(ref _workerCount);
                currentWorkerCount = Interlocked.Decrement(ref _workerCount);
            }

            if (dynamicRetirement && !IsTerminalDrain())
            {
                Interlocked.Increment(ref _scaleDownCount);
                NotifyScaleCompleted(previousWorkerCount, currentWorkerCount);
            }
        }
    }

    private bool TryClaimRetirement(WorkerRegistration registration)
    {
        if (Volatile.Read(ref registration.RetirementRequested))
        {
            return true;
        }

        if (IsTerminalDrain())
        {
            return false;
        }

        if (Volatile.Read(ref _workerCount) <= Volatile.Read(ref _desiredWorkerCount))
        {
            return false;
        }

        lock (_workersLock)
        {
            if (registration.RetirementRequested)
            {
                return true;
            }

            var requestedRetirements = CountRequestedRetirementsCore();
            if (Volatile.Read(ref _workerCount) - requestedRetirements <=
                Volatile.Read(ref _desiredWorkerCount))
            {
                return false;
            }

            Volatile.Write(ref registration.RetirementRequested, true);
            return true;
        }
    }

    private List<WorkerRegistration>? RequestWaitingRetirementsCore()
    {
        if (IsTerminalDrain())
        {
            return null;
        }

        var remaining = Volatile.Read(ref _workerCount) -
            CountRequestedRetirementsCore() -
            Volatile.Read(ref _desiredWorkerCount);
        if (remaining <= 0)
        {
            return null;
        }

        List<WorkerRegistration>? retirements = null;
        foreach (var worker in _workers)
        {
            if (remaining == 0)
            {
                break;
            }

            if (!worker.IsWaiting || worker.RetirementRequested || worker.WorkerTask.IsCompleted)
            {
                continue;
            }

            Volatile.Write(ref worker.RetirementRequested, true);
            (retirements ??= []).Add(worker);
            remaining--;
        }

        return retirements;
    }

    private int CountRequestedRetirementsCore()
    {
        var count = 0;
        foreach (var worker in _workers)
        {
            if (worker.RetirementRequested && !worker.WorkerTask.IsCompleted)
            {
                count++;
            }
        }

        return count;
    }

    private static void CancelRetirements(List<WorkerRegistration>? retirements)
    {
        if (retirements is null)
        {
            return;
        }

        foreach (var retirement in retirements)
        {
            try
            {
                retirement.RetirementCts.Cancel();
            }
            catch (ObjectDisposedException)
            {
                // The worker already observed the retirement request and was pruned.
            }
        }
    }

    private void SetWorkerWaiting(WorkerRegistration registration, bool isWaiting)
    {
        lock (_workersLock)
        {
            registration.IsWaiting = isWaiting;
        }
    }

    private bool ProcessKey(KeyState state, CancellationToken cancellationToken)
    {
        var key = state.ActivationKey;
        int count = (int)Math.Min(Volatile.Read(ref state.Credits), _options.KeyBatchSize);
        bool reschedule = false;
        for (int i = 0; i < count; i++)
        {
            if (!state.Messages.TryDequeue(out var message))
                throw new InvalidOperationException("A published message is missing.");

            try
            {
                var handler = Volatile.Read(ref _handler) ??
                    throw new InvalidOperationException("The dispatcher has not been started.");
                handler.Handle(key, message, cancellationToken);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex)
            {
                TryReportError(key, message, ex, cancellationToken);
            }
            finally
            {
                Interlocked.Increment(ref _completedMessages);
                if (i + 1 == count)
                {
                    // Zero hands the cursor to the next producer. Do not clear
                    // ActivationKey afterwards: it may already be replaced.
                    // Otherwise publish the cursor via the ready channel.
                    reschedule = Interlocked.Add(ref state.Credits, -count) != 0;
                    if (!reschedule)
                        Interlocked.Decrement(ref _activeKeyCount);
                }
                ReleaseReservation();
            }
        }

        return reschedule;
    }

    private KeyState GetOrCreateState(TKey key)
    {
        var snapshot = Volatile.Read(ref _states);
        if (snapshot.TryGetValue(key, out var state))
        {
            return state;
        }

        lock (_statesLock)
        {
            snapshot = _states;
            if (snapshot.TryGetValue(key, out state))
            {
                return state;
            }

            state = new KeyState();

            var updated = new Dictionary<TKey, KeyState>(snapshot.Count + 1)
            {
                [key] = state
            };

            foreach (var pair in snapshot)
            {
                updated.Add(pair.Key, pair.Value);
            }

            Volatile.Write(ref _states, updated.ToFrozenDictionary());
            return state;
        }
    }

    private void ScheduleKey(KeyState state)
    {
        Interlocked.Increment(ref _readyKeyCount);

        if (_scalingPolicy is not null)
            Volatile.Write(ref state.ReadyTimestamp, Stopwatch.GetTimestamp());

        // Only forced disposal can close the channel with outstanding credits.
        if (!_readyKeys.Writer.TryWrite(state))
        {
            Interlocked.Decrement(ref _readyKeyCount);
        }
    }

    private void NotifyScaleCompleted(int previousWorkerCount, int currentWorkerCount)
    {
        if (_scaleObserver is null)
        {
            return;
        }

        try
        {
            var change = new DispatcherScaleChange(
                previousWorkerCount,
                currentWorkerCount,
                GetScalingStats());
            _scaleObserver(change);
        }
        catch
        {
            // Scale observation must not affect dispatcher state or processing.
        }
    }

    private DispatcherScalingStats GetScalingStats()
    {
        var workerCount = Volatile.Read(ref _workerCount);
        var busyWorkers = Volatile.Read(ref _busyWorkers);
        var readyKeyCount = Volatile.Read(ref _readyKeyCount);

        return new DispatcherScalingStats(
            PendingMessages,
            Interlocked.Read(ref _completedMessages),
            workerCount,
            Volatile.Read(ref _desiredWorkerCount),
            busyWorkers,
            readyKeyCount,
            Volatile.Read(ref _throughput),
            Volatile.Read(ref _smoothedThroughput),
            IsSaturated(workerCount, busyWorkers, readyKeyCount),
            Interlocked.Read(ref _scaleUpCount),
            Interlocked.Read(ref _scaleDownCount),
            Accepting && !Volatile.Read(ref _disposed))
        {
            AverageBusyWorkers = Volatile.Read(ref _averageBusyWorkers),
            QueueWaitMilliseconds = Volatile.Read(ref _readyKeyWaitMilliseconds),
            CapacityLimit = Volatile.Read(ref _capacityLimit),
            ProcessCpuUtilization = Volatile.Read(ref _processCpuUtilization)
        };
    }

    private int StartWorkerCore()
    {
        PruneCompletedWorkersCore();

        var registration = new WorkerRegistration();
        var workerCount = Interlocked.Increment(ref _workerCount);
        // Task.Run, not a direct call: an async method runs synchronously until its first real
        // await, and the worker loop starts by draining the ready queue. Called directly from
        // the scale controller it would execute handlers on the timer thread while holding
        // _workersLock, blocking scaling decisions and CompleteAsync/DisposeAsync.
        registration.WorkerTask = Task.Run(
            () => WorkerLoopAsync(registration, _stopCts.Token));
        _workers.Add(registration);
        return workerCount;
    }

    private Task[] GetWorkerSnapshot()
    {
        lock (_workersLock)
        {
            PruneCompletedWorkersCore();
            return _workers.Select(worker => worker.WorkerTask).ToArray();
        }
    }

    private void PruneCompletedWorkersCore()
    {
        for (var i = _workers.Count - 1; i >= 0; i--)
        {
            var worker = _workers[i];
            if (worker.WorkerTask.IsCompleted)
            {
                _loadMonitor?.Retire(worker);
                worker.Dispose();
                _workers.RemoveAt(i);
            }
        }
    }

    private async Task WaitForScaleControllerAsync(CancellationToken cancellationToken)
    {
        if (_scaleController is not null)
        {
            await _scaleController.WaitAsync(cancellationToken).ConfigureAwait(false);
        }
    }

    private void ReleaseReservation()
    {
        if (Interlocked.Decrement(ref _admission) == Closed)
            FinishGracefulDrain();
    }

    private void FinishGracefulDrain()
    {
        lock (_lifetimeLock)
        {
            if (_disposed)
                return;
            lock (_workersLock)
            {
                Volatile.Write(ref _desiredWorkerCount, 0);
            }
            _scaleCts.Cancel();
            _readyKeys.Writer.TryComplete();
        }
    }

    private bool IsTerminalDrain() =>
        Volatile.Read(ref _disposed) || Volatile.Read(ref _admission) == Closed;

    private static bool IsSaturated(int workerCount, int busyWorkers, long readyWorkItemCount)
    {
        return workerCount > 0 && busyWorkers >= workerCount && readyWorkItemCount > 0;
    }

    private void TryReportError(
        TKey key,
        TMessage message,
        Exception exception,
        CancellationToken cancellationToken)
    {
        try
        {
            var handler = Volatile.Read(ref _handler) ??
                throw new InvalidOperationException("The dispatcher has not been started.");
            handler.HandleError(key, message, exception, cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch
        {
            // The dispatcher keeps processing; logging failures belong in the supplied error handler.
        }
    }
}
