using System.Runtime.CompilerServices;
using Xunit;

namespace MessageDispatching.Tests;

[Collection(nameof(SegmentedSpscQueueTests))]
public sealed class SpscBatchLifetimeTests
{
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(15);
    private readonly record struct Frame(int Id, object Payload);

    private sealed class Handler : IKeyedMessageHandler<int, Frame>
    {
        internal readonly TaskCompletionSource Entered = new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal readonly TaskCompletionSource Paused = new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal readonly ManualResetEventSlim StartBatch = new();
        internal readonly ManualResetEventSlim Resume = new();
        internal int Next = -1;
        internal Exception? Error;

        public void Handle(int key, Frame frame, CancellationToken token)
        {
            if (frame.Id != Next++ || frame.Payload is null)
                throw new InvalidOperationException($"Invalid frame {frame.Id}");
            if (frame.Id == -1)
            {
                Entered.SetResult();
                if (!StartBatch.Wait(Timeout, token))
                    throw new TimeoutException();
            }
            if (frame.Id == 1030)
            {
                Paused.SetResult();
                if (!Resume.Wait(Timeout, token))
                    throw new TimeoutException();
            }
        }

        public void HandleError(int key, Frame frame, Exception error, CancellationToken token) =>
            Error ??= error;
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static WeakReference[] Fill(SingleProducerKeyedDispatcher<int, Frame>.Writer writer)
    {
        var references = new WeakReference[2051];
        for (int i = 0; i < references.Length; i++)
        {
            var payload = new object();
            references[i] = new(payload);
            writer.Enqueue(new(i, payload));
        }
        return references;
    }

    [Fact]
    public async Task ClearsProcessedReferencesBeforeTurnEndsAndKeepsQueuedFramesAlive()
    {
        await using var dispatcher = new SingleProducerKeyedDispatcher<int, Frame>(
            new() { Parallelism = 1, KeyBatchSize = 1031 });
        var handler = new Handler();
        using var start = handler.StartBatch;
        using var resume = handler.Resume;
        dispatcher.Start(handler);
        dispatcher.Enqueue(0, new(-1, new()));
        WeakReference[] references;
        try
        {
            await handler.Entered.Task.WaitAsync(Timeout);
            references = Fill(dispatcher.GetWriter(1));
            start.Set();
            await handler.Paused.Task.WaitAsync(Timeout);
            dispatcher.Complete();
            Assert.True(dispatcher.GetStats() is { CompletedMessages: 1031, PendingMessages: 1021 });
            GC.Collect(GC.MaxGeneration, GCCollectionMode.Forced, blocking: true);
            Assert.All(references[..1030], weak => Assert.False(weak.IsAlive));
            Assert.All(references[1031..], weak => Assert.True(weak.IsAlive));
        }
        finally
        {
            start.Set();
            resume.Set();
        }
        await dispatcher.CompleteAsync().AsTask().WaitAsync(Timeout);
        Assert.Null(handler.Error);
        Assert.Equal(2051, handler.Next);
        GC.Collect(GC.MaxGeneration, GCCollectionMode.Forced, blocking: true);
        Assert.All(references, weak => Assert.False(weak.IsAlive));
        GC.KeepAlive(dispatcher);
    }
}
