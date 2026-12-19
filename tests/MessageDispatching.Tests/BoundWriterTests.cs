using System.Collections.Concurrent;
using TwoStage;
using Xunit;

namespace MessageDispatching.Tests;

public sealed class BoundWriterTests
{
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(10);

    private sealed class Recorder(Action<int> record) : IKeyedMessageHandler<string, int>
    {
        public void Handle(string key, int message, CancellationToken token) => record(message);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task EqualKeysShareBacklogAdmissionAndDrain(bool dispose)
    {
        await using var dispatcher = new SingleProducerKeyedDispatcher<string, int>(
            new() { Parallelism = 2, KeyBatchSize = 7 });
        Assert.Throws<InvalidOperationException>(() => dispatcher.GetWriter("a"));
        using var gate = new ManualResetEventSlim();
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var seen = new ConcurrentQueue<int>();
        dispatcher.Start(new Recorder(i =>
        {
            if (i == 0)
            {
                entered.SetResult();
                if (!gate.Wait(Timeout))
                    return;
            }
            seen.Enqueue(i);
        }));
        Assert.Throws<ArgumentNullException>(() => dispatcher.GetWriter(null!));
        var first = dispatcher.GetWriter("a");
        var second = dispatcher.GetWriter(new string('a', 1));
        Assert.True(dispatcher.GetStats() is { KeyCount: 1, PendingMessages: 0, CompletedMessages: 0 });
        Assert.Throws<OperationCanceledException>(() => first.Enqueue(-1, new(true)));
        first.Enqueue(0);
        Task drain;
        try
        {
            await entered.Task.WaitAsync(Timeout);
            for (int i = 1; i < 4096; i++)
            {
                if (i % 3 == 0)
                    dispatcher.Enqueue("a", i);
                else
                    (i % 3 == 1 ? first : second).Enqueue(i);
            }
            drain = (dispose ? dispatcher.DisposeAsync() : dispatcher.CompleteAsync()).AsTask();
            Assert.False(drain.IsCompleted);
            Assert.True(dispatcher.GetStats() is { PendingMessages: 4096, KeyCount: 1, ActiveKeyCount: 1 });
            Assert.Throws<InvalidOperationException>(() => first.Enqueue(-1));
            Assert.Throws<InvalidOperationException>(() => dispatcher.Enqueue("a", -1));
            Assert.Throws<InvalidOperationException>(() => dispatcher.GetWriter("b"));
        }
        finally
        {
            gate.Set();
        }
        await drain.WaitAsync(Timeout);
        Assert.Throws<InvalidOperationException>(() => second.Enqueue(-1));
        Assert.Throws<InvalidOperationException>(() => dispatcher.GetWriter("a"));
        Assert.Equal(Enumerable.Range(0, 4096), seen);
        Assert.True(dispatcher.GetStats() is { PendingMessages: 0, CompletedMessages: 4096, KeyCount: 1 });
    }

    [Fact]
    public async Task TwoSocketsUnpackConcurrentlyAndDrainSparseGroupsInOrder()
    {
        SocketKey[] sockets = [new(3), new(97)];
        TypeEnum[] types = [TypeEnum.Snapshot, TypeEnum.Trade, (TypeEnum)(-1), TypeEnum.Delta,
            TypeEnum.Trade, (TypeEnum)42, TypeEnum.Delta];
        var frames = Enumerable.Range(0, 4096).Select(i => new Frame(types[i % types.Length], i)).ToArray();
        var input = (from frame in frames from socket in sockets select (socket, frame.Pack())).ToArray();
        var received = new ConcurrentQueue<(SocketKey Socket, TypeEnum Group, Frame Frame)>();
        using var unpacking = new CountdownEvent(2);
        using var release = new ManualResetEventSlim();
        using var parallel = new Barrier(2);
        var run = Pipeline.RunAsync(input, (_, packet) =>
        {
            var frame = Frame.Unpack(packet);
            if (frame.Sequence == 0)
            {
                unpacking.Signal();
                if (!release.Wait(Timeout))
                    throw new TimeoutException();
            }
            return frame;
        }, (key, frame) =>
        {
            if (key.Socket == sockets[0] && frame.Sequence < 2 && !parallel.SignalAndWait(Timeout))
                throw new TimeoutException();
            received.Enqueue((key.Socket, key.Group, frame));
        });
        try
        {
            // Both producers must still be able to forward after upstream admission closes.
            Assert.True(unpacking.Wait(Timeout));
            Assert.False(run.IsCompleted);
        }
        finally
        {
            release.Set();
        }
        var unknown = await run.WaitAsync(Timeout);
        Assert.Equal(input.Length, received.Count + unknown.Length);
        foreach (var socket in sockets)
        {
            var local = received.Where(x => x.Socket == socket);
            Assert.Equal(frames.Where(f => f.Type is TypeEnum.Snapshot or TypeEnum.Delta),
                local.Where(x => x.Group == TypeEnum.Snapshot).Select(x => x.Frame));
            Assert.Equal(frames.Where(f => f.Type == TypeEnum.Trade),
                local.Where(x => x.Group == TypeEnum.Trade).Select(x => x.Frame));
            Assert.Equal(frames.Where(f => !Enum.IsDefined(f.Type)),
                unknown.Where(x => x.Socket == socket).Select(x => x.Frame));
        }
    }
}
