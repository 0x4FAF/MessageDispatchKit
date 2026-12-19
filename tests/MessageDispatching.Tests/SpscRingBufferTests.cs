using System.Runtime.CompilerServices;
using Xunit;

namespace MessageDispatching.Tests;

public sealed class SpscRingBufferTests
{
    [Theory]
    [InlineData(-1)]
    [InlineData(0)]
    [InlineData(int.MaxValue)]
    public void RejectsInvalidCapacity(int capacity) =>
        Assert.Throws<ArgumentOutOfRangeException>(() => new SpscRingBuffer<int>(capacity));

    [Theory]
    [InlineData(1)]
    [InlineData(3)]
    [InlineData(16)]
    public void FullRejectsWithoutOverwritingAndWrapsInOrder(int capacity)
    {
        var ring = new SpscRingBuffer<int>(capacity);
        Assert.False(ring.TryDequeue(out var empty));
        Assert.Equal(0, empty);
        for (int i = 0; i < capacity; i++)
            Assert.True(ring.TryEnqueue(i));

        for (int i = 0; i < 1000; i++)
        {
            Assert.False(ring.TryEnqueue(-1));
            Assert.True(ring.TryDequeue(out int actual));
            Assert.Equal(i, actual);
            Assert.True(ring.TryEnqueue(i + capacity));
        }

        for (int i = 0; i < capacity; i++)
        {
            Assert.True(ring.TryDequeue(out int actual));
            Assert.Equal(1000 + i, actual);
        }
        Assert.False(ring.TryDequeue(out _));
    }

    [Fact]
    public void NullIsAnItem()
    {
        var ring = new SpscRingBuffer<string?>(1);
        Assert.True(ring.TryEnqueue(null));
        Assert.True(ring.TryDequeue(out var item));
        Assert.Null(item);
        Assert.False(ring.TryDequeue(out _));
    }

    [Fact]
    public void DrainedSlotsReleaseDirectAndEmbeddedReferencesBeforeReuse()
    {
        var direct = new SpscRingBuffer<object>(1);
        var embedded = new SpscRingBuffer<Frame>(1);
        var weak = EnqueueAndDrain(direct, embedded);
        GC.Collect(GC.MaxGeneration, GCCollectionMode.Forced, blocking: true);
        Assert.False(weak.IsAlive);
        GC.KeepAlive(direct);
        GC.KeepAlive(embedded);
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static WeakReference EnqueueAndDrain(SpscRingBuffer<object> direct, SpscRingBuffer<Frame> embedded)
    {
        var payload = new Payload(42);
        Assert.True(direct.TryEnqueue(payload));
        Assert.True(embedded.TryEnqueue(new Frame(42, ~42, payload)));
        Assert.True(direct.TryDequeue(out var value));
        Assert.Same(payload, value);
        Assert.True(embedded.TryDequeue(out var frame));
        Assert.Same(payload, frame.Payload);
        return new WeakReference(payload);
    }

    private sealed class Payload(long sequence)
    {
        public long Sequence = sequence;
    }

    private readonly record struct Frame(long Sequence, long Complement, Payload Payload);

    [Theory]
    [InlineData(1)]
    [InlineData(127)]
    public async Task PublishesCompleteFramesAndReclaimsSlotsUnderContention(int capacity)
    {
        const int count = 1_000_000;
        var ring = new SpscRingBuffer<Frame>(capacity);
        using var stop = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var token = stop.Token;
        var producer = Task.Factory.StartNew(() =>
        {
            for (long i = 1; i <= count; i++)
            {
                var frame = new Frame(i, ~i, new Payload(i));
                while (!ring.TryEnqueue(frame))
                {
                    token.ThrowIfCancellationRequested();
                    Thread.SpinWait(1);
                }
            }
        }, token, TaskCreationOptions.LongRunning, TaskScheduler.Default);

        try
        {
            for (long i = 1; i <= count; i++)
            {
                Frame frame;
                while (!ring.TryDequeue(out frame))
                {
                    token.ThrowIfCancellationRequested();
                    Thread.SpinWait(1);
                }
                if (frame.Sequence != i || frame.Complement != ~i || frame.Payload?.Sequence != i)
                    Assert.Fail($"Incomplete or out-of-order frame at {i}: {frame}");
            }
            await producer.WaitAsync(token);
            Assert.False(ring.TryDequeue(out _));
        }
        finally
        {
            stop.Cancel();
        }
    }
}
