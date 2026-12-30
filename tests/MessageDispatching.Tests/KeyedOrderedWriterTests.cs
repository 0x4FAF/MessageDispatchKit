using System.Collections.Concurrent;
using Xunit;

namespace MessageDispatching.Tests;

public sealed class KeyedOrderedWriterTests
{
    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(15);

    private sealed class Handler<T>(Action<T, int, CancellationToken> run,
        Action<T, int>? report = null) : IKeyedMessageHandler<T, int>
    {
        public int Errors;
        public void Handle(T key, int id, CancellationToken token) => run(key, id, token);

        public void HandleError(T key, int id, Exception exception, CancellationToken token)
        {
            Interlocked.Increment(ref Errors);
            report?.Invoke(key, id);
        }
    }

    [Fact]
    public async Task ConcurrentRegistrationPreservesBindingsDuringGrowthAndRetirement()
    {
        const int keys = 8, count = 100;
        int[] next = new int[keys], active = new int[keys];
        var changes = new ConcurrentQueue<DispatcherScaleChange>();
        await using var d = new KeyedOrderedDispatcher<int, int>(new()
        {
            Parallelism = 1, MaxParallelism = 4, KeyBatchSize = 3,
            ScaleObserver = changes.Enqueue,
            DynamicScaling = new()
            {
                SampleInterval = TimeSpan.FromMilliseconds(20),
                ResourceParallelismLimit = 4,
                UtilizationWindow = TimeSpan.FromMilliseconds(40),
                ScaleUpInterval = TimeSpan.FromMilliseconds(20),
                ScaleDownIdleDuration = TimeSpan.FromMilliseconds(40)
            }
        });
        var handler = new Handler<int>((k, id, _) =>
        {
            if (Interlocked.Increment(ref active[k]) != 1 || next[k]++ != id)
                throw new InvalidOperationException("Concurrent callback or FIFO violation");
            Thread.Sleep(2);
            Interlocked.Decrement(ref active[k]);
        });
        d.Start(handler);
        var original = d.GetWriter(0);
        var start = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var producers = Enumerable.Range(0, keys).Select(async k =>
        {
            await start.Task;
            var writer = k == 0 ? original : d.GetWriter(k);
            for (int i = 0; i < count; i++)
            {
                if (i % 2 == 0) writer.Enqueue(i);
                else d.Enqueue(k, i);
                if (i % 10 == 0)
                {
                    // Concurrent registration of the same cold keys is safe.
                    // Each hot key still has exactly one producer.
                    d.GetWriter(keys + i);
                    d.GetWriter(keys + count + k * count + i);
                    await Task.Yield();
                }
            }
        }).ToArray();
        start.SetResult();
        await Task.WhenAll(producers).WaitAsync(Limit);
        await TestWait.UntilAsync(() => d.GetStats() is
            { PendingMessages: 0, WorkerCount: 1, ScaleUpCount: > 0, ScaleDownCount: > 0 }, Limit);
        original.Enqueue(count);
        await d.CompleteAsync().AsTask().WaitAsync(Limit);

        Assert.Contains(changes, change => change.IsScaleUp);
        Assert.Contains(changes, change => !change.IsScaleUp);
        Assert.Equal(0, handler.Errors);
        Assert.Equal(count + 1, next[0]);
        Assert.All(next.Skip(1), n => Assert.Equal(count, n));
        Assert.True(d.GetStats() is { KeyCount: 98, CompletedMessages: 801, PendingMessages: 0,
            ReadyKeyCount: 0, ActiveKeyCount: 0, WorkerCount: 0, DesiredWorkerCount: 0 });
    }

    private sealed class HashProbe(Action onHash)
    {
        public override int GetHashCode()
        {
            onHash();
            return 7;
        }
    }

    [Fact]
    public async Task BoundWritesRequeuesAndConsumptionDoNotHashTheKey()
    {
        int hashes = 0;
        var key = new HashProbe(() => Interlocked.Increment(ref hashes));
        var log = new List<int>();
        await using var d = new KeyedOrderedDispatcher<HashProbe, int>(
            new() { Parallelism = 3, KeyBatchSize = 7 });
        Assert.Throws<InvalidOperationException>(() => d.GetWriter(key));
        d.Start(new Handler<HashProbe>((_, id, _) => log.Add(id)));
        Assert.Throws<ArgumentNullException>(() => d.GetWriter(null!));
        var writer = d.GetWriter(key);
        int initial = Volatile.Read(ref hashes);
        Assert.True(initial > 0);
        Assert.Throws<OperationCanceledException>(() => writer.Enqueue(-1, new(true)));
        for (int i = 0; i < 4096; i++) writer.Enqueue(i);
        await d.CompleteAsync().AsTask().WaitAsync(Limit);
        Assert.Equal(initial, hashes);
        Assert.Equal(Enumerable.Range(0, 4096), log);
        Assert.True(d.GetStats() is { KeyCount: 1, CompletedMessages: 4096, PendingMessages: 0 });
    }

    private sealed record Alias(int Id);

    [Fact]
    public async Task EqualKeysKeepActivationInstanceAcrossBatchesErrorsAndProducerHandoff()
    {
        using var release = new ManualResetEventSlim();
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var handled = new List<(Alias Key, int Id)>();
        var reported = new List<(Alias Key, int Id)>();
        var handler = new Handler<Alias>((key, id, _) =>
        {
            handled.Add((key, id));
            if (id == 0)
            {
                entered.SetResult();
                release.Wait(Limit);
            }
            throw new InvalidOperationException();
        }, (key, id) =>
        {
            reported.Add((key, id));
            throw new InvalidOperationException("Reporting failed");
        });
        await using var d = new KeyedOrderedDispatcher<Alias, int>(
            new() { Parallelism = 4, KeyBatchSize = 5 });
        d.Start(handler);
        var registered = new Alias(1);
        var first = new Alias(1);
        var last = new Alias(1);
        var writer = d.GetWriter(registered);
        var other = d.GetWriter(last);
        Assert.True(d.GetStats() is { KeyCount: 1, ActiveKeyCount: 0, PendingMessages: 0 });
        d.Enqueue(first, 0);
        try
        {
            await entered.Task.WaitAsync(Limit);
            // Await each owner before handing the same queue to the next.
            await Task.Run(() =>
            {
                for (int i = 1; i < 500; i++) writer.Enqueue(i);
            });
            for (int i = 500; i < 1000; i++)
                if (i % 2 == 0) other.Enqueue(i);
                else d.Enqueue(new Alias(1), i);
        }
        finally { release.Set(); }

        await TestWait.UntilAsync(() => d.GetStats().PendingMessages == 0, Limit);
        writer.Enqueue(1000);
        await TestWait.UntilAsync(() => d.GetStats().PendingMessages == 0, Limit);
        other.Enqueue(1001);
        await d.CompleteAsync().AsTask().WaitAsync(Limit);
        Assert.Equal(1002, handler.Errors);
        foreach (var log in new[] { handled, reported })
        {
            Assert.Equal(Enumerable.Range(0, 1002), log.Select(e => e.Id));
            for (int i = 0; i < log.Count; i++)
                Assert.Same(i < 1000 ? first : i == 1000 ? registered : last, log[i].Key);
        }
        Assert.True(d.GetStats() is { KeyCount: 1, PendingMessages: 0, CompletedMessages: 1002 });
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task CloseWaitsForInFlightRegistrationOrRollback(bool bind, bool fail)
    {
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var release = new ManualResetEventSlim();
        var paused = new HashProbe(() =>
        {
            entered.TrySetResult();
            release.Wait(Limit);
            if (fail) throw new ArgumentException();
        });
        int attempts = 0;
        await using var d = new KeyedOrderedDispatcher<HashProbe, int>(new() { Parallelism = 2 });
        d.Start(new Handler<HashProbe>((_, _, _) => Interlocked.Increment(ref attempts)));
        var known = new HashProbe(() => { });
        var writer = d.GetWriter(known);
        var producer = Task.Run(() =>
        {
            if (bind) d.GetWriter(paused);
            else d.Enqueue(paused, 1);
        });
        await entered.Task.WaitAsync(Limit);
        var drain = d.CompleteAsync().AsTask();
        try
        {
            Assert.False(drain.IsCompleted);
            Assert.Throws<InvalidOperationException>(() => writer.Enqueue(2));
            Assert.Throws<InvalidOperationException>(() => d.Enqueue(known, 3));
            Assert.Throws<InvalidOperationException>(() => d.GetWriter(known));
        }
        finally { release.Set(); }
        if (fail) await Assert.ThrowsAsync<ArgumentException>(() => producer);
        else await producer;
        await drain.WaitAsync(Limit);
        Assert.Equal(bind || fail ? 0 : 1, attempts);
        Assert.Equal(attempts, d.GetStats().CompletedMessages);
        Assert.True(d.GetStats() is { PendingMessages: 0, WorkerCount: 0, Accepting: false });
    }

    [Fact]
    public async Task LastCreditRacingNextWriteNeedsNoFurtherWakeup()
    {
        using var timeout = new CancellationTokenSource(Limit);
        using var ack = new SemaphoreSlim(0);
        int next = 0;
        var handler = new Handler<int>((_, id, _) =>
        {
            if (Interlocked.Increment(ref next) != id + 1)
                throw new InvalidOperationException("Duplicate or out of order");
            ack.Release();
        });
        await using var d = new KeyedOrderedDispatcher<int, int>(
            new() { Parallelism = 4, KeyBatchSize = 1 });
        d.Start(handler);
        var writer = d.GetWriter(0);
        for (int id = 0; id < 5000; id++)
        {
            if (id % 2 == 0) writer.Enqueue(id);
            else d.Enqueue(0, id);
            await ack.WaitAsync(timeout.Token);
        }
        await d.CompleteAsync(timeout.Token);
        Assert.Equal(0, handler.Errors);
        Assert.True(d.GetStats() is { CompletedMessages: 5000, KeyCount: 1,
            ActiveKeyCount: 0, PendingMessages: 0, ReadyKeyCount: 0, WorkerCount: 0 });
    }

    [Fact]
    public async Task CanceledDrainWaitLeavesHandlerRunningUntilForcedDisposal()
    {
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        bool canceled = false;
        var handler = new Handler<int>((_, _, token) =>
        {
            entered.SetResult();
            canceled = token.WaitHandle.WaitOne(Limit);
            token.ThrowIfCancellationRequested();
        });
        await using var d = new KeyedOrderedDispatcher<int, int>(new() { Parallelism = 1 });
        d.Start(handler);
        var writer = d.GetWriter(1);
        writer.Enqueue(1);
        await entered.Task.WaitAsync(Limit);
        await Assert.ThrowsAnyAsync<OperationCanceledException>(
            () => d.CompleteAsync(new(true)).AsTask());
        Assert.False(canceled);
        await d.DisposeAsync().AsTask().WaitAsync(Limit);
        Assert.True(canceled);
        Assert.Equal(0, handler.Errors);
        Assert.Throws<InvalidOperationException>(() => writer.Enqueue(2));
        Assert.True(d.GetStats() is { WorkerCount: 0, CompletedMessages: 1, PendingMessages: 0 });
    }
}
