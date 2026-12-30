using System.Collections.Concurrent;
using System.Diagnostics;
using MessageDispatching;

var handler = new SampleHandler();

await using var dispatcher = new KeyedOrderedDispatcher<string, MessageEnvelope>(
    new DispatcherOptions
    {
        Parallelism = 1,
        MaxParallelism = 4,
        KeyBatchSize = 2,
        DynamicScaling = new DynamicScalingOptions
        {
            SampleInterval = TimeSpan.FromMilliseconds(50),
            CapacityGainTolerance = 0,
            ThroughputSmoothingFactor = 1,
            ScaleUpInterval = TimeSpan.FromMilliseconds(100),
            ScaleDownIdleDuration = TimeSpan.FromMilliseconds(250)
        },
        ScaleObserver = static change =>
            Console.WriteLine(
                $"keyed scale {(change.IsScaleUp ? "up" : "down")}: " +
                $"{change.PreviousWorkerCount} -> {change.CurrentWorkerCount}, " +
                $"desired={change.Stats.DesiredWorkerCount}, " +
                $"pending={change.Stats.PendingMessages}, ready={change.Stats.ReadyWorkItemCount}")
    });

dispatcher.Start(handler);

// One producer loop owns all writes, including direct calls for equal keys.
var hotA = dispatcher.GetWriter("hot-a");

for (var i = 1; i <= 12; i++)
{
    hotA.Enqueue(new MessageEnvelope(i, 100));
    dispatcher.Enqueue("hot-b", new MessageEnvelope(i, 100));
    dispatcher.Enqueue("cold-c", new MessageEnvelope(i, 40));
}

var peakWorkers = dispatcher.GetStats().WorkerCount;
var startTimestamp = Stopwatch.GetTimestamp();

while (true)
{
    await Task.Delay(25);

    var stats = dispatcher.GetStats();
    peakWorkers = Math.Max(peakWorkers, stats.WorkerCount);

    if (stats.PendingMessages == 0 &&
        stats.WorkerCount == 1 &&
        stats.DesiredWorkerCount == 1)
    {
        break;
    }

    if (Stopwatch.GetElapsedTime(startTimestamp) > TimeSpan.FromSeconds(5))
    {
        throw new TimeoutException(
            $"Timed out waiting for scale down. Pending={stats.PendingMessages}, Workers={stats.WorkerCount}");
    }
}

var finalStats = dispatcher.GetStats();
Console.WriteLine($"max concurrency observed: {handler.MaxConcurrency}");
Console.WriteLine($"peak workers observed: {peakWorkers}");
Console.WriteLine($"workers after scale down: {finalStats.WorkerCount}");
Console.WriteLine(
    $"throughput={finalStats.Throughput:F1}, smoothed={finalStats.SmoothedThroughput:F1}, " +
    $"average busy={finalStats.AverageBusyWorkers:F2}, " +
    $"capacity={finalStats.CapacityLimit}");

await dispatcher.CompleteAsync();

await NoKeySample.RunAsync();

public readonly record struct MessageEnvelope(int Sequence, int WorkMs);

public sealed class SampleHandler : IKeyedMessageHandler<string, MessageEnvelope>
{
    private readonly ConcurrentDictionary<string, int> _lastSequenceByKey = new();
    private int _currentConcurrency;
    private int _maxConcurrency;

    public int MaxConcurrency => Volatile.Read(ref _maxConcurrency);

    public void Handle(string key, MessageEnvelope message, CancellationToken cancellationToken)
    {
        var running = Interlocked.Increment(ref _currentConcurrency);
        RecordMaxConcurrency(running);

        try
        {
            Thread.Sleep(message.WorkMs);

            _lastSequenceByKey.AddOrUpdate(
                key,
                message.Sequence,
                (_, previous) =>
                {
                    if (message.Sequence != previous + 1)
                    {
                        throw new InvalidOperationException(
                            $"Out of order for key {key}: previous={previous}, current={message.Sequence}");
                    }

                    return message.Sequence;
                });

            Console.WriteLine($"handled key={key}, seq={message.Sequence}");
        }
        finally
        {
            Interlocked.Decrement(ref _currentConcurrency);
        }
    }

    private void RecordMaxConcurrency(int value)
    {
        while (true)
        {
            var snapshot = Volatile.Read(ref _maxConcurrency);
            if (value <= snapshot)
            {
                return;
            }

            if (Interlocked.CompareExchange(ref _maxConcurrency, value, snapshot) == snapshot)
            {
                return;
            }
        }
    }

    public void HandleError(string key, MessageEnvelope message, Exception exception, CancellationToken cancellationToken)
    {
        Console.Error.WriteLine($"failed key={key}, seq={message.Sequence}: {exception.Message}");
    }
}
