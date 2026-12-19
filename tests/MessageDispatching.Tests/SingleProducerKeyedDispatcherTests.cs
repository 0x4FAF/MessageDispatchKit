using Xunit;
using Dispatcher = MessageDispatching.SingleProducerKeyedDispatcher<int, int>;

namespace MessageDispatching.Tests;

public sealed class SingleProducerKeyedDispatcherTests
{
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(15);

    private sealed class Handler(
        Action<int, int, CancellationToken> handle,
        Action<int, Exception>? report = null) : IKeyedMessageHandler<int, int>
    {
        public void Handle(int key, int message, CancellationToken token) => handle(key, message, token);
        public void HandleError(int key, int message, Exception error, CancellationToken token) =>
            report?.Invoke(message, error);
    }

    [Fact]
    public async Task LifecycleAndFixedOptions()
    {
        Assert.Throws<ArgumentOutOfRangeException>(() => new Dispatcher(new() { KeyBatchSize = 0 }));
        var handler = new Handler((_, _, _) => { });
        await using var unused = new Dispatcher();
        Assert.Equal(SingleProducerWaitStrategy.Blocking, unused.WaitStrategy);
        Assert.Equal("waitStrategy", Assert.Throws<ArgumentOutOfRangeException>(
            () => new Dispatcher(null, (SingleProducerWaitStrategy)2)).ParamName);
        unused.Complete();
        Assert.Throws<InvalidOperationException>(() => unused.Start(handler));
        await using var d = new Dispatcher(new() { Parallelism = 2, MaxParallelism = 2, ScaleObserver = _ => throw new Exception() });
        Assert.Throws<InvalidOperationException>(() => d.Enqueue(1, 0));
        Assert.Throws<ArgumentNullException>(() => d.Start(null!));
        d.Start(handler);
        Assert.Throws<InvalidOperationException>(() => d.Start(handler));
        Assert.Throws<OperationCanceledException>(() => d.Enqueue(1, 0, new(true)));
        Assert.True(d.GetStats() is { Accepting: true, WorkerCount: 2, DesiredWorkerCount: 2,
            CapacityLimit: 2, KeyCount: 0, PendingMessages: 0 });
        await d.DisposeAsync().AsTask().WaitAsync(Timeout);
        Assert.Throws<ObjectDisposedException>(() => d.Start(handler));
        Assert.Throws<InvalidOperationException>(() => d.Enqueue(2, 1));
    }

    [Theory]
    [InlineData(1)]
    [InlineData(7)]
    [InlineData(32)]
    [InlineData(513)]
    public async Task BacklogRotatesAtBatchBoundaryAndWaitCancellationDoesNotAbortDrain(int batch)
    {
        await using var d = new Dispatcher(new() { Parallelism = 1, KeyBatchSize = batch });
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var gate = new ManualResetEventSlim();
        var order = new List<int>();
        var errors = new List<int>();
        d.Start(new Handler((key, message, token) =>
        {
            order.Add(message);
            if (message == -1)
            {
                entered.SetResult();
                gate.Wait(Timeout, token);
            }
            if (message == 0)
                throw new InvalidOperationException();
            if (message == 1)
                throw new OperationCanceledException();
        }, (message, _) =>
        {
            errors.Add(message);
            throw new Exception();
        }));
        d.Enqueue(0, -1);
        try
        {
            await entered.Task.WaitAsync(Timeout);
            for (int i = 0; i < 1024; i++)
                d.Enqueue(1, i);
            d.Enqueue(2, -2);
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => d.CompleteAsync(new(true)).AsTask());
            Assert.True(d.GetStats() is { PendingMessages: 1026, CompletedMessages: 0, BusyWorkers: 1,
                ReadyKeyCount: 2, ActiveKeyCount: 3, KeyCount: 3, IsSaturated: true, Accepting: false });
        }
        finally
        {
            gate.Set();
        }
        await d.CompleteAsync().AsTask().WaitAsync(Timeout);
        var expected = Enumerable.Range(0, 1024).Prepend(-1).ToList();
        expected.Insert(batch + 1, -2);
        Assert.Equal(expected, order);
        Assert.Equal(new[] { 0, 1 }, errors);
        AssertDrained(d.GetStats(), 1026);
    }

    [Fact]
    public async Task HandlerSeesEachPreviousAttemptIncludingFailuresWithinItsBatch()
    {
        await using var d = new Dispatcher(new() { Parallelism = 1, KeyBatchSize = 8 });
        var snapshots = new List<KeyedDispatcherStats>();
        var finished = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        d.Start(new Handler((key, message, _) =>
        {
            if (key == 0)
            {
                // Preload one full turn before the worker can take it.
                for (int i = 0; i < 8; i++)
                    d.Enqueue(1, i);
                return;
            }
            snapshots.Add(d.GetStats());
            if (message == 3)
                throw new InvalidOperationException();
            if (message == 7)
                finished.SetResult();
        }));
        d.Enqueue(0, 0);
        await finished.Task.WaitAsync(Timeout);
        await d.CompleteAsync().AsTask().WaitAsync(Timeout);
        Assert.Equal(8, snapshots.Count);
        for (int i = 0; i < snapshots.Count; i++)
        {
            Assert.Equal(i + 1, snapshots[i].CompletedMessages);
            Assert.Equal(8 - i, snapshots[i].PendingMessages);
            Assert.True(snapshots[i] is { BusyWorkers: 1, ActiveKeyCount: 1, ReadyKeyCount: 0 });
        }
        AssertDrained(d.GetStats(), 9);
    }

    [Fact]
    public async Task CloseSeesProgressInsideTwoConcurrentBatches()
    {
        await using var d = new Dispatcher(new() { Parallelism = 2, KeyBatchSize = 8 });
        using var paused = new CountdownEvent(2);
        using var resume = new ManualResetEventSlim();
        int errors = 0;
        d.Start(new Handler((key, message, _) =>
        {
            if (message == -1)
            {
                // The seed owns this worker until the whole next turn is queued.
                var writer = d.GetWriter(key + 2);
                for (int i = 0; i < 8; i++)
                    writer.Enqueue(i);
            }
            if (message == 1)
                throw new ArgumentException();
            if (message == 3)
            {
                paused.Signal();
                if (!resume.Wait(Timeout)) throw new TimeoutException();
            }
        }, (_, _) => Interlocked.Increment(ref errors)));
        // Fix the round-robin assignment before the workers can register keys.
        for (int key = 0; key < 4; key++)
            d.GetWriter(key);
        d.Enqueue(0, -1);
        d.Enqueue(1, -1);
        Task drain;
        try
        {
            await TestWait.UntilAsync(() => paused.IsSet);
            drain = d.CompleteAsync().AsTask();
            Assert.False(drain.IsCompleted);
            Assert.Equal(2, Volatile.Read(ref errors));
            Assert.True(d.GetStats() is { CompletedMessages: 8, PendingMessages: 10,
                BusyWorkers: 2, ActiveKeyCount: 2, ReadyKeyCount: 0, Accepting: false });
        }
        finally
        {
            resume.Set();
        }
        await drain.WaitAsync(Timeout);
        Assert.Equal(2, errors);
        AssertDrained(d.GetStats(), 18);
    }

    [Fact]
    public async Task ActiveDisposeCancelsHandlerAndStillAttemptsBacklogExactlyOnce()
    {
        var d = new Dispatcher(new() { Parallelism = 1 });
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var release = new ManualResetEventSlim();
        var attempts = new List<int>();
        int cancellations = 0;
        d.Start(new Handler((_, message, token) =>
        {
            attempts.Add(message);
            if (message == 0)
            {
                entered.SetResult();
                token.WaitHandle.WaitOne(Timeout);
                release.Wait(Timeout);
            }
            token.ThrowIfCancellationRequested();
        }, (_, ex) => cancellations += ex is OperationCanceledException ? 1 : 0));
        for (int i = 0; i < 600; i++)
            d.Enqueue(1, i);
        await entered.Task.WaitAsync(Timeout);
        var first = d.DisposeAsync().AsTask();
        var second = d.DisposeAsync().AsTask();
        try
        {
            Assert.False(first.IsCompleted);
            Assert.False(second.IsCompleted);
            Assert.Throws<InvalidOperationException>(() => d.Enqueue(2, 0));
        }
        finally
        {
            release.Set();
        }
        await Task.WhenAll(first, second, d.CompleteAsync().AsTask()).WaitAsync(Timeout);
        Assert.Equal(Enumerable.Range(0, 600), attempts);
        Assert.Equal(600, cancellations);
        AssertDrained(d.GetStats(), 600);
    }

    private sealed class AliasHandler(Action<string, int> handle) : IKeyedMessageHandler<string, int>
    {
        public void Handle(string key, int message, CancellationToken token) => handle(key, message);
    }

    [Theory]
    [InlineData(SingleProducerWaitStrategy.Blocking)]
    [InlineData(SingleProducerWaitStrategy.Adaptive)]
    public async Task RotationKeepsActivatingAliasUntilIdle(SingleProducerWaitStrategy strategy)
    {
        await using var d = new SingleProducerKeyedDispatcher<string, int>(
            new() { Parallelism = 1, KeyBatchSize = 1 }, strategy);
        var active = new string('x', 2);
        var alias = new string('x', 2);
        var seen = new List<(string Key, int Message, KeyedDispatcherStats Stats)>();
        using var gate = new ManualResetEventSlim();
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        d.Start(new AliasHandler((key, message) =>
        {
            seen.Add((key, message, d.GetStats()));
            if (message == 0)
            {
                entered.SetResult();
                gate.Wait(Timeout);
            }
        }));
        var writer = d.GetWriter(alias);
        d.Enqueue(active, 0);
        try
        {
            await entered.Task.WaitAsync(Timeout);
            writer.Enqueue(1);
            d.Enqueue(alias, 2);
            d.Enqueue("cold", -1);
            d.Enqueue("cold", -2);
        }
        finally
        {
            gate.Set();
        }
        await TestWait.UntilAsync(() => d.GetStats().PendingMessages == 0);
        writer.Enqueue(3);
        await d.CompleteAsync().AsTask().WaitAsync(Timeout);
        Assert.Equal(new[] { 0, -1, 1, -2, 2, 3 }, seen.Select(x => x.Message));
        Assert.Equal(new[] { 0, 1, 1, 1, 0, 0 }, seen.Select(x => x.Stats.ReadyKeyCount));
        for (int i = 0; i < seen.Count; i++)
        {
            var (key, message, stats) = seen[i];
            Assert.Same(message < 0 ? "cold" : message == 3 ? alias : active, key);
            Assert.Equal(i, stats.CompletedMessages);
            Assert.Equal(1, stats.BusyWorkers);
            Assert.Equal(1 + stats.ReadyKeyCount, stats.ActiveKeyCount);
        }
        AssertDrained(d.GetStats(), 6);
    }

    private sealed class Key(Action? lookup = null)
    {
        public override int GetHashCode()
        {
            lookup?.Invoke();
            return 1;
        }

        public override bool Equals(object? obj) => obj is Key;
    }

    private sealed class Probe : IKeyedMessageHandler<Key, int>
    {
        public readonly List<Key> Keys = [];
        public void Handle(Key key, int message, CancellationToken token) => Keys.Add(key);
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(true, true)]
    public async Task CloseWaitsForAdmittedLookupOrRollback(bool fail, bool bind)
    {
        await using var d = new SingleProducerKeyedDispatcher<Key, int>(new() { Parallelism = 2 });
        var probe = new Probe();
        d.Start(probe);
        d.Enqueue(new Key(), 0);
        await TestWait.UntilAsync(() => d.GetStats().PendingMessages == 0);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var gate = new ManualResetEventSlim();
        var alias = new Key(() =>
        {
            entered.TrySetResult();
            if (!gate.Wait(Timeout)) throw new TimeoutException();
            if (fail) throw new ArgumentException();
        });
        var writer = Task.Run(() =>
        {
            if (bind)
                d.GetWriter(alias);
            else
                d.Enqueue(alias, 1);
        });
        Task drains;
        try
        {
            await entered.Task.WaitAsync(Timeout);
            drains = Task.WhenAll(d.CompleteAsync().AsTask(), d.CompleteAsync().AsTask());
            Assert.False(drains.IsCompleted);
            Assert.Throws<InvalidOperationException>(() => d.Enqueue(new Key(), 2));
            Assert.Throws<InvalidOperationException>(() => d.GetWriter(alias));
            Assert.True(d.GetStats() is { PendingMessages: 1, CompletedMessages: 1, Accepting: false });
        }
        finally
        {
            gate.Set();
        }
        if (fail)
            await Assert.ThrowsAsync<ArgumentException>(() => writer.WaitAsync(Timeout));
        else
            await writer.WaitAsync(Timeout);
        await drains.WaitAsync(Timeout);
        Assert.Equal(1, d.GetStats().KeyCount);
        if (!fail && !bind) Assert.Same(alias, probe.Keys.Last());
        AssertDrained(d.GetStats(), fail || bind ? 1 : 2);
    }

    [Fact]
    public async Task SeparateWorkersRunConcurrentlyAndRetainOwnershipAcrossIdleTurns()
    {
        await using var d = new Dispatcher(new() { Parallelism = 2 });
        using var gate = new ManualResetEventSlim();
        var threads = new int[2];
        int failures = 0;
        d.Start(new Handler((key, message, _) =>
        {
            if (message == 0)
            {
                threads[key] = Environment.CurrentManagedThreadId;
                if (!gate.Wait(Timeout)) Interlocked.Increment(ref failures);
            }
            else if (threads[key] != Environment.CurrentManagedThreadId)
                Interlocked.Increment(ref failures);
        }));
        d.Enqueue(0, 0);
        d.Enqueue(1, 0);
        try
        {
            await TestWait.UntilAsync(() => d.GetStats().BusyWorkers == 2);
        }
        finally
        {
            gate.Set();
        }
        for (int i = 1; i <= 500; i++)
        {
            await TestWait.UntilAsync(() => d.GetStats().PendingMessages == 0, pollInterval: TimeSpan.FromMilliseconds(1));
            d.Enqueue(0, i);
            d.Enqueue(1, i);
        }
        await d.CompleteAsync().AsTask().WaitAsync(Timeout);
        Assert.NotEqual(threads[0], threads[1]);
        Assert.Equal(0, failures);
        AssertDrained(d.GetStats(), 1002);
    }

    [Theory]
    [InlineData(false, SingleProducerWaitStrategy.Blocking)]
    [InlineData(true, SingleProducerWaitStrategy.Blocking)]
    [InlineData(false, SingleProducerWaitStrategy.Adaptive)]
    [InlineData(true, SingleProducerWaitStrategy.Adaptive)]
    public async Task DisjointProducersRegisterAndDrainInOrder(bool raceClose, SingleProducerWaitStrategy strategy)
    {
        const int producers = 8, keys = 128;
        await using var d = new Dispatcher(new() { Parallelism = 4, KeyBatchSize = 3 }, strategy);
        Assert.Equal(strategy, d.WaitStrategy);
        int[] sent = new int[keys], next = new int[keys], active = new int[keys];
        int errors = 0;
        d.Start(new Handler((key, value, _) =>
        {
            if (Interlocked.Increment(ref active[key]) != 1 || next[key]++ != value)
                Interlocked.Increment(ref errors);
            Interlocked.Decrement(ref active[key]);
        }));
        using var start = new Barrier(producers);
        var writers = Enumerable.Range(0, producers).Select(p => Task.Factory.StartNew(() =>
        {
            if (!start.SignalAndWait(Timeout)) throw new TimeoutException();
            for (int i = 0; i < 4096; i++)
            for (int k = p; k < keys; k += producers)
            {
                try { d.Enqueue(k, i); }
                catch (InvalidOperationException) when (raceClose && !d.GetStats().Accepting) { return; }
                sent[k]++;
            }
        }, CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default)).ToArray();
        if (raceClose)
        {
            await TestWait.UntilAsync(() => d.GetStats().CompletedMessages >= 1000);
            d.Complete();
        }
        await Task.WhenAll(writers).WaitAsync(Timeout);
        await d.CompleteAsync().AsTask().WaitAsync(Timeout);
        Assert.Equal(0, errors);
        Assert.Equal(sent, next);
        Assert.Equal(sent.Count(n => n > 0), d.GetStats().KeyCount);
        AssertDrained(d.GetStats(), sent.Sum());
    }

    [Theory]
    [InlineData(SingleProducerWaitStrategy.Blocking)]
    [InlineData(SingleProducerWaitStrategy.Adaptive)]
    public async Task SameWorkerConcurrentActivationsDrainBeforeNextWave(SingleProducerWaitStrategy strategy)
    {
        const int producers = 4, keys = 64, waves = 1024;
        var d = new Dispatcher(new() { Parallelism = 1, KeyBatchSize = 1 }, strategy);
        var next = new int[keys];
        int failures = 0;
        d.Start(new Handler((key, sequence, _) =>
        {
            if (next[key]++ != sequence) failures++;
        }));
        for (int k = 0; k < keys; k++) d.GetWriter(k);
        using var barrier = new Barrier(producers, _ =>
        {
            // No subsequent publish or close can rescue a missed wake.
            if (!SpinWait.SpinUntil(() => d.GetStats().PendingMessages == 0, TimeSpan.FromSeconds(3)))
                throw new TimeoutException(d.GetStats().ToString());
        });
        var tasks = Enumerable.Range(0, producers).Select(p => Task.Factory.StartNew(() =>
        {
            for (int wave = 0; wave < waves; wave++)
            {
                for (int k = p; k < keys; k += producers) d.Enqueue(k, wave);
                if (!barrier.SignalAndWait(Timeout)) throw new TimeoutException();
            }
        }, CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default)).ToArray();
        try
        {
            await Task.WhenAll(tasks).WaitAsync(Timeout);
            await d.CompleteAsync().AsTask().WaitAsync(Timeout);
            AssertDrained(d.GetStats(), keys * waves);
            Assert.Equal(0, failures);
            Assert.All(next, n => Assert.Equal(waves, n));
        }
        finally
        {
            await d.DisposeAsync().AsTask().WaitAsync(Timeout);
        }
    }

    [Theory]
    [InlineData(SingleProducerWaitStrategy.Blocking)]
    [InlineData(SingleProducerWaitStrategy.Adaptive)]
    public async Task ColdKeysAcrossWordsRunBeforeHotKeyRepeatsDuringClose(SingleProducerWaitStrategy strategy)
    {
        await using var d = new Dispatcher(new() { Parallelism = 1, KeyBatchSize = 1 }, strategy);
        using var gate = new ManualResetEventSlim();
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var order = new List<int>();
        d.Start(new Handler((key, sequence, _) =>
        {
            order.Add(key);
            if (key == 0 && sequence == 0)
            {
                entered.SetResult();
                gate.Wait(Timeout);
            }
        }));
        d.Enqueue(0, 0);
        try
        {
            await entered.Task.WaitAsync(Timeout);
            for (int k = 1; k <= 129; k++) d.GetWriter(k);
            for (int i = 1; i <= 1024; i++) d.Enqueue(0, i);
            foreach (int k in new[] { 63, 64, 129 }) d.Enqueue(k, 0);
            d.Complete();
        }
        finally
        {
            gate.Set();
        }
        await d.CompleteAsync().AsTask().WaitAsync(Timeout);
        Assert.Equal(new[] { 63, 64, 129 }, order.Take(5).Where(k => k != 0).Order());
        Assert.Equal(1025, order.Count(k => k == 0));
        AssertDrained(d.GetStats(), 1028);
    }

    [Theory]
    [InlineData(SingleProducerWaitStrategy.Blocking)]
    [InlineData(SingleProducerWaitStrategy.Adaptive)]
    public async Task CloseAsWorkerReturnsToIdle(SingleProducerWaitStrategy strategy)
    {
        for (int i = 0; i < 32; i++)
        {
            var d = new Dispatcher(new() { Parallelism = 2 }, strategy);
            try
            {
                d.Start(new Handler((_, _, _) => { }));
                d.Enqueue(0, i);
                // Race the last worker's return to TryTake while its peer is idle.
                Assert.True(SpinWait.SpinUntil(() => d.GetStats().CompletedMessages == 1, Timeout));
                await d.CompleteAsync().AsTask().WaitAsync(Timeout);
                AssertDrained(d.GetStats(), 1);
            }
            finally
            {
                await d.DisposeAsync().AsTask().WaitAsync(Timeout);
            }
        }
    }

    private static void AssertDrained(KeyedDispatcherStats stats, long attempts)
    {
        Assert.Equal(attempts, stats.CompletedMessages);
        Assert.True(stats is { PendingMessages: 0, ReadyKeyCount: 0, ActiveKeyCount: 0,
            BusyWorkers: 0, WorkerCount: 0, DesiredWorkerCount: 0, Accepting: false });
    }
}
