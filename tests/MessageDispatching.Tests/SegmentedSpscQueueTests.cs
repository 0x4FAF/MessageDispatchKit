using System.Reflection;
using System.Runtime.CompilerServices;
using Xunit;

namespace MessageDispatching.Tests;

// Keep forced collections and sustained spinning away from timing-sensitive tests.
[CollectionDefinition(nameof(SegmentedSpscQueueTests), DisableParallelization = true)]
public sealed class SegmentedSpscCollection { }

[Collection(nameof(SegmentedSpscQueueTests))]
public sealed class SegmentedSpscQueueTests
{
    [Fact]
    public void RejectsEmptySegments() =>
        Assert.Throws<ArgumentOutOfRangeException>(() => new SegmentedSpscQueue<int>(0));

    [Theory]
    [InlineData(1)]
    [InlineData(7)]
    public void WrapsRollsOverAndDrainsRepeatedly(int capacity)
    {
        var queue = new SegmentedSpscQueue<int?>(capacity);
        for (int pass = 0; pass < 100; pass++)
        {
            Assert.False(queue.TryDequeue(out _));
            queue.Enqueue(null);
            Assert.True(queue.TryDequeue(out var value));
            Assert.Null(value);
            for (int i = 0; i < 101; i++)
                queue.Enqueue(i);
            for (int i = 0; i < 101; i++)
            {
                Assert.True(queue.TryDequeue(out value));
                Assert.Equal(i, value);
            }
            Assert.False(queue.TryDequeue(out _));
        }
    }

    [Fact]
    public void LiveQueueReleasesRetiredSegmentsAndLastPayload()
    {
        var queue = new SegmentedSpscQueue<object>(1);
        var references = FillAndDrain(queue);
        GC.Collect(GC.MaxGeneration, GCCollectionMode.Forced, blocking: true);
        Assert.All(references, weak => Assert.False(weak.IsAlive));
        GC.KeepAlive(queue);
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static List<WeakReference> FillAndDrain(SegmentedSpscQueue<object> queue)
    {
        var tail = queue.GetType().GetField("_tail", BindingFlags.Instance | BindingFlags.NonPublic)!;
        var references = new List<WeakReference>();
        for (int i = 0; i < 64; i++)
        {
            var payload = new object();
            queue.Enqueue(payload);
            references.Add(new WeakReference(payload));
            if (i < 63)
                references.Add(new WeakReference(tail.GetValue(queue)));
        }
        for (int i = 0; i < 64; i++)
            Assert.True(queue.TryDequeue(out _));
        return references;
    }

    [Theory]
    [InlineData(1)]
    [InlineData(31)]
    public async Task SlowConsumerReceivesEveryFrameAcrossBursts(int capacity)
    {
        const int count = 1_000_000;
        var queue = new SegmentedSpscQueue<(long Id, long Check)>(capacity);
        using var stop = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var token = stop.Token;
        int consumed = 0, published = 0;
        var producer = Task.Factory.StartNew(() =>
        {
            for (int i = 1; i <= count; i++)
            {
                // Bound test memory and repeatedly race an empty queue.
                if ((i - 1) % 8192 == 0)
                    while (Volatile.Read(ref consumed) != i - 1)
                        token.ThrowIfCancellationRequested();
                queue.Enqueue((i, ~(long)i));
                if (i == 4096)
                    Volatile.Write(ref published, i);
            }
        }, token, TaskCreationOptions.LongRunning, TaskScheduler.Default);

        try
        {
            while (Volatile.Read(ref published) == 0)
                token.ThrowIfCancellationRequested();
            for (int i = 1; i <= count; i++)
            {
                (long Id, long Check) frame;
                while (!queue.TryDequeue(out frame))
                    token.ThrowIfCancellationRequested();
                if (frame.Id != i || frame.Check != ~(long)i)
                    Assert.Fail($"Expected {i}, got {frame}");
                if (i % 1024 == 0)
                    Thread.Yield();
                if (i % 8192 == 0)
                    Volatile.Write(ref consumed, i);
            }
            await producer.WaitAsync(token);
            Assert.False(queue.TryDequeue(out _));
        }
        finally
        {
            stop.Cancel();
        }
    }
}
