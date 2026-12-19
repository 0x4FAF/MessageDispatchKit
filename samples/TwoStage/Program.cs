using TwoStage;

var input = new List<(SocketKey, long)>();
foreach (var socket in new[] { new SocketKey(1), new SocketKey(2) })
{
    TypeEnum[] types = [TypeEnum.Snapshot, TypeEnum.Trade, TypeEnum.Delta, (TypeEnum)42, TypeEnum.Trade];
    for (int i = 0; i < types.Length; i++)
        input.Add((socket, new Frame(types[i], i).Pack()));
}

// Demo only. Rendezvous prove overlap without relying on timestamps or sleeps.
using var sockets = new Barrier(2);
using var groups = new Barrier(2);
var unknown = await Pipeline.RunAsync(input, (socket, packet) =>
{
    var frame = Frame.Unpack(packet);
    if (frame.Sequence == 0)
        Meet(sockets, $"unpack socket {socket.Id}");
    return frame;
}, (key, frame) =>
{
    if (key.Socket.Id == 1 && frame.Sequence < 2)
        Meet(groups, $"process socket 1 {key.Group}");
    Console.WriteLine($"socket {key.Socket.Id} group {key.Group} received {frame.Type} #{frame.Sequence}");
});
foreach (var (socket, frame) in unknown)
    Console.WriteLine($"socket {socket.Id} unknown type {frame.Type} #{frame.Sequence}");

static void Meet(Barrier barrier, string operation)
{
    Console.WriteLine($"worker {Environment.CurrentManagedThreadId} entered {operation}");
    if (!barrier.SignalAndWait(TimeSpan.FromSeconds(10)))
        throw new TimeoutException(operation);
}
