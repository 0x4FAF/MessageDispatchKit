using System.Collections.Concurrent;
using MessageDispatching;
using Downstream = MessageDispatching.SingleProducerKeyedDispatcher<
    (TwoStage.SocketKey Socket, TwoStage.TypeEnum Group), TwoStage.Frame>;

namespace TwoStage;

internal readonly record struct SocketKey(int Id);
internal enum TypeEnum { Snapshot = 2, Delta = 700, Trade = 100_000 }
internal readonly record struct Frame(TypeEnum Type, int Sequence)
{
    public long Pack() => ((long)Type << 32) | (uint)Sequence;
    public static Frame Unpack(long packet) => new((TypeEnum)(packet >> 32), (int)packet);
}

internal static class Pipeline
{
    public static async Task<(SocketKey Socket, Frame Frame)[]> RunAsync(
        IReadOnlyList<(SocketKey Socket, long Packet)> input,
        Func<SocketKey, long, Frame> unpack,
        Action<(SocketKey Socket, TypeEnum Group), Frame> process)
    {
        var errors = new ConcurrentQueue<Exception>();
        var unknown = new ConcurrentQueue<(SocketKey, Frame)>();
        await using var downstream = new Downstream(new() { Parallelism = 2 });
        downstream.Start(new Handler<(SocketKey, TypeEnum), Frame>(process, errors));

        // Bind in pairs so each socket's independent groups have different owners.
        var routes = new Dictionary<SocketKey, Routes>();
        foreach (var socket in input.Select(item => item.Socket).Distinct())
            routes.Add(socket, new Routes(downstream.GetWriter((socket, TypeEnum.Snapshot)),
                downstream.GetWriter((socket, TypeEnum.Trade))));

        await using var upstream = new SingleProducerKeyedDispatcher<SocketKey, long>(new() { Parallelism = 2 });
        upstream.Start(new Handler<SocketKey, long>((socket, packet) =>
        {
            var frame = unpack(socket, packet);
            var route = routes[socket];
            // Snapshot and Delta share state. Preserve the original type in the payload.
            switch (frame.Type)
            {
                case TypeEnum.Snapshot:
                case TypeEnum.Delta:
                    route.Book.Enqueue(frame);
                    break;
                case TypeEnum.Trade:
                    route.Trades.Enqueue(frame);
                    break;
                default:
                    unknown.Enqueue((socket, frame));
                    break;
            }
        }, errors));

        try
        {
            foreach (var (socket, packet) in input)
                upstream.Enqueue(socket, packet);
        }
        finally
        {
            await upstream.CompleteAsync();
            await downstream.CompleteAsync();
        }
        if (!errors.IsEmpty)
            throw new AggregateException(errors);
        return unknown.ToArray();
    }

    private sealed record Routes(Downstream.Writer Book, Downstream.Writer Trades);

    private sealed class Handler<TKey, T>(Action<TKey, T> handle, ConcurrentQueue<Exception> errors)
        : IKeyedMessageHandler<TKey, T>
    {
        public void Handle(TKey key, T frame, CancellationToken token) => handle(key, frame);
        public void HandleError(TKey key, T frame, Exception error, CancellationToken token) =>
            errors.Enqueue(error);
    }
}
