using Xunit;
using Dispatcher = MessageDispatching.SingleProducerKeyedDispatcher<int, int>;

namespace MessageDispatching.Tests;

public sealed class SingleProducerFixedTests
{
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(15);

    private sealed class Handler(Action<int, int, CancellationToken> run) : IKeyedMessageHandler<int, int>
    {
        public void Handle(int key, int message, CancellationToken token) => run(key, message, token);
        public void HandleError(int key, int message, Exception error, CancellationToken token) =>
            Interlocked.Increment(ref Errors);
        public int Errors;
    }

    [Theory]
    [InlineData(SingleProducerWaitStrategy.Blocking)]
    [InlineData(SingleProducerWaitStrategy.Adaptive)]
    public async Task WeightedPlacementIsStableAndLaterKeysResumeRoundRobin(SingleProducerWaitStrategy wait)
    {
        var owners = new int[6];
        var next = new int[6];
        var active = new int[6];
        var handler = new Handler((key, value, _) =>
        {
            int thread = Environment.CurrentManagedThreadId;
            if (Interlocked.Increment(ref active[key]) != 1 || next[key]++ != value ||
                (owners[key] != 0 && owners[key] != thread)) throw new Exception();
            owners[key] = thread;
            Interlocked.Decrement(ref active[key]);
        });
        await using var d = new Dispatcher(new() { Parallelism = 2, KeyBatchSize = 3 }, wait);
        d.RegisterWeightedKeys([(0, 1), (1, int.MaxValue), (2, int.MaxValue - 3), (3, 3), (4, 1)]);
        d.Start(handler);
        var writers = Enumerable.Range(0, 6).Select(d.GetWriter).ToArray();
        for (int i = 0; i < 1000; i++)
            for (int k = 0; k < writers.Length; k++)
                if (i % 2 == 0) writers[k].Enqueue(i);
                else d.Enqueue(k, i);
        await d.CompleteAsync().AsTask().WaitAsync(Timeout);
        Assert.Equal(0, handler.Errors);
        Assert.All(next, n => Assert.Equal(1000, n));
        Assert.NotEqual(owners[1], owners[2]);
        Assert.Equal(new[] { owners[1], owners[1], owners[2], owners[2], owners[2], owners[2] }, owners);
        Assert.True(d.GetStats() is { KeyCount: 6, CompletedMessages: 6000, PendingMessages: 0 });
    }

    [Fact]
    public async Task InvalidOrConflictingPlanCannotPublishAnyKeys()
    {
        await using var d = new Dispatcher(new() { Parallelism = 1 });
        Assert.Throws<ArgumentNullException>(() => d.RegisterWeightedKeys(null!));
        Assert.Throws<ArgumentException>(() => d.RegisterWeightedKeys([]));
        Assert.Throws<ArgumentException>(() => d.RegisterWeightedKeys([(1, 3), (1, 2)]));
        foreach (int rate in new[] { 0, -1 })
            Assert.Throws<ArgumentOutOfRangeException>(() => d.RegisterWeightedKeys([(1, 3), (2, rate)]));
        Assert.Equal(0, d.GetStats().KeyCount);
        d.Start(new Handler((_, _, _) => { }));
        var writer = d.GetWriter(1);
        Assert.Throws<InvalidOperationException>(() => d.RegisterWeightedKeys([(2, 5), (1, 1)]));
        Assert.Throws<InvalidOperationException>(() => d.RegisterWeightedKeys([(2, 5)]));
        writer.Enqueue(0);
        await d.CompleteAsync().AsTask().WaitAsync(Timeout);
        Assert.True(d.GetStats() is { KeyCount: 1, CompletedMessages: 1, PendingMessages: 0 });
    }

    [Fact]
    public async Task ConcurrentPlansPublishExactlyOneCompleteSet()
    {
        await using var d = new Dispatcher(new() { Parallelism = 2 });
        using var gate = new ManualResetEventSlim();
        Task<bool> Register(int first, int count) => Task.Run(() =>
        {
            if (!gate.Wait(Timeout)) throw new TimeoutException();
            try
            {
                d.RegisterWeightedKeys(Enumerable.Range(first, count).Select(k => (k, 1)));
                return true;
            }
            catch (InvalidOperationException) { return false; }
        });
        var a = Register(0, 32);
        var b = Register(100, 64);
        gate.Set();
        var won = await Task.WhenAll(a, b).WaitAsync(Timeout);
        Assert.NotEqual(won[0], won[1]);
        int count = won[0] ? 32 : 64;
        Assert.Equal(count, d.GetStats().KeyCount);
        d.Start(new Handler((_, _, _) => { }));
        Parallel.For(won[0] ? 0 : 100, won[0] ? 32 : 164, k =>
        {
            d.GetWriter(k).Enqueue(0);
            d.Enqueue(k, 1);
        });
        await d.CompleteAsync().AsTask().WaitAsync(Timeout);
        Assert.Equal(count, d.GetStats().KeyCount);
        Assert.Equal(2 * count, d.GetStats().CompletedMessages);
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    public async Task LifecycleChangeDuringEnumerationRejectsWholePlan(bool start, bool dispose)
    {
        await using var d = new Dispatcher(new() { Parallelism = 2 });
        using var entered = new ManualResetEventSlim();
        using var release = new ManualResetEventSlim();
        IEnumerable<(int, int)> Plan()
        {
            yield return (0, 2);
            entered.Set();
            if (!release.Wait(Timeout)) throw new TimeoutException();
            yield return (1, 1);
        }
        var register = Task.Run(() => d.RegisterWeightedKeys(Plan()));
        try
        {
            Assert.True(entered.Wait(Timeout));
            if (start)
            {
                d.Start(new Handler((_, _, _) => { }));
                d.GetWriter(0).Enqueue(0);
                d.Enqueue(0, 1);
            }
            else
                await (dispose ? d.DisposeAsync() : d.CompleteAsync()).AsTask().WaitAsync(Timeout);
        }
        finally { release.Set(); }
        await Assert.ThrowsAsync<InvalidOperationException>(() => register.WaitAsync(Timeout));
        await d.CompleteAsync().AsTask().WaitAsync(Timeout);
        Assert.Equal(start ? 1 : 0, d.GetStats().KeyCount);
        Assert.Equal(start ? 2 : 0, d.GetStats().CompletedMessages);
        Assert.True(d.GetStats() is { PendingMessages: 0, WorkerCount: 0 });
    }

    [Theory]
    [InlineData(SingleProducerWaitStrategy.Blocking)]
    [InlineData(SingleProducerWaitStrategy.Adaptive)]
    public async Task WeightDoesNotExtendBatchEvenAfterHandlerError(SingleProducerWaitStrategy wait)
    {
        using var entered = new ManualResetEventSlim();
        using var release = new ManualResetEventSlim();
        var order = new List<int>();
        var handler = new Handler((_, value, _) =>
        {
            order.Add(value);
            if (value == -1)
            {
                entered.Set();
                if (!release.Wait(Timeout)) throw new TimeoutException();
            }
            if (value == 0) throw new InvalidOperationException();
        });
        await using var d = new Dispatcher(new() { Parallelism = 1, KeyBatchSize = 2 }, wait);
        d.RegisterWeightedKeys([(1, 1), (0, 100), (2, 1)]);
        Assert.Throws<InvalidOperationException>(() => d.RegisterWeightedKeys([(2, 1)]));
        d.Start(handler);
        d.Enqueue(2, -1);
        try
        {
            Assert.True(entered.Wait(Timeout));
            d.Enqueue(0, 0);
            d.Enqueue(0, 1);
            d.Enqueue(0, 2);
            d.Enqueue(1, 3);
            d.Complete();
        }
        finally { release.Set(); }
        await d.CompleteAsync().AsTask().WaitAsync(Timeout);
        Assert.Equal(1, handler.Errors);
        Assert.Equal(new[] { -1, 0, 1, 3, 2 }, order);
        Assert.True(d.GetStats() is { CompletedMessages: 5, PendingMessages: 0 });
    }

    [Theory]
    [InlineData(SingleProducerWaitStrategy.Blocking)]
    [InlineData(SingleProducerWaitStrategy.Adaptive)]
    public void RejectsScalingAtConstruction(SingleProducerWaitStrategy mode)
    {
        var options = new DispatcherOptions { Parallelism = 2, MaxParallelism = 3 };
        Assert.Contains("MaxParallelism", Assert.Throws<NotSupportedException>(
            () => new Dispatcher(options, mode)).Message);
    }

    [Theory]
    [InlineData(SingleProducerWaitStrategy.Blocking, 0, false)]
    [InlineData(SingleProducerWaitStrategy.Adaptive, 2, false)]
    [InlineData(SingleProducerWaitStrategy.Blocking, 0, true)]
    [InlineData(SingleProducerWaitStrategy.Blocking, 2, true)]
    [InlineData(SingleProducerWaitStrategy.Adaptive, 0, true)]
    [InlineData(SingleProducerWaitStrategy.Adaptive, 2, true)]
    public async Task FixedBacklogSurvivesConcurrentCloseAndCancellation(
        SingleProducerWaitStrategy mode, int maximum, bool dispose)
    {
        using var entered = new CountdownEvent(2);
        using var release = new ManualResetEventSlim();
        using var canceled = new ManualResetEventSlim();
        int observed = 0, attempts = 0, canceledAttempts = 0;
        await using var d = new Dispatcher(new()
        {
            Parallelism = 2, MaxParallelism = maximum, KeyBatchSize = 1,
            ScaleObserver = _ => Interlocked.Increment(ref observed)
        }, mode);
        var handler = new Handler((key, value, token) =>
        {
            if (value == 0)
            {
                using var registration = token.Register(canceled.Set);
                entered.Signal();
                if (!release.Wait(Timeout)) throw new TimeoutException();
            }
            if (token.IsCancellationRequested) Interlocked.Increment(ref canceledAttempts);
            Interlocked.Increment(ref attempts);
        });
        d.Start(handler);
        Task close, other;
        try
        {
            for (int key = 0; key < 16; key++)
                d.GetWriter(key).Enqueue(key < 2 ? 0 : 1);
            Assert.True(entered.Wait(Timeout));
            await Assert.ThrowsAnyAsync<OperationCanceledException>(
                () => d.CompleteAsync(new CancellationToken(true)).AsTask());
            Assert.False(canceled.IsSet);
            Assert.True(d.GetStats() is { Accepting: false, WorkerCount: 2, BusyWorkers: 2,
                ReadyKeyCount: 14, ActiveKeyCount: 16, CapacityLimit: 2, PendingMessages: 16 });
            close = Task.Run(async () => await d.CompleteAsync());
            other = dispose ? d.DisposeAsync().AsTask() : d.CompleteAsync().AsTask();
            if (dispose) Assert.True(canceled.Wait(Timeout));
            Assert.False(other.IsCompleted);
        }
        finally
        {
            release.Set();
        }
        await Task.WhenAll(close, other).WaitAsync(Timeout);
        Assert.Equal(0, handler.Errors);
        Assert.Equal(16, attempts);
        Assert.Equal(dispose ? 16 : 0, canceledAttempts);
        Assert.Equal(0, observed);
        Assert.True(d.GetStats() is { WorkerCount: 0, DesiredWorkerCount: 0, CapacityLimit: 2,
            ScaleUpCount: 0, ScaleDownCount: 0, CompletedMessages: 16, PendingMessages: 0 });
    }
}
