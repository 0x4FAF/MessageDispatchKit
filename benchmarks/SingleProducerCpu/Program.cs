using System.Diagnostics;
using System.Runtime.CompilerServices;
using System.Text.Json;
using MessageDispatching;
using static System.Diagnostics.Stopwatch;

if (args.Length == 0)
{
    // Median time for a known number of dependent integer steps.
    var samples = new double[7];
    ulong sum = 0;
    for (int s = -1; s < samples.Length; s++)
    {
        long start = GetTimestamp();
        for (int i = 0; i < 8192; i++) sum += Cpu.Compute(i, 1024);
        if (s >= 0) samples[s] = GetElapsedTime(start).TotalMicroseconds;
    }
    GC.KeepAlive(sum);
    Array.Sort(samples);
    Console.WriteLine(Math.Max(1, (int)Math.Round(8192 * 1024 / samples[3])));
    return;
}

using var process = Process.GetCurrentProcess();
var timeout = TimeSpan.FromSeconds(15);
foreach (var (us, count) in new[] { (1, 115200), (10, 11520), (100, 1920) })
foreach (bool skew in new[] { false, true })
{
    int steps = int.Parse(args[0]) * us;
    int[] keys = Enumerable.Range(0, count).Select(i => !skew ? i % 64 :
        i % 4 == 3 ? 4 + i / 4 % 60 : (i - i / 4) % 4).ToArray();
    var oracle = new Cpu(steps, null);
    for (int i = 0; i < count; i++) oracle.Handle(keys[i], i, default);

    int round = int.Parse(args[1]);
    foreach (string layout in skew ? new[] { "collide", "inaccurate" } : new[] { "uniform" })
    {
        var order = Enumerable.Range(0, 64).ToArray();
        if (layout == "collide")
            for (int i = 1; i < 4; i++) (order[i], order[4*i]) = (order[4*i], order[i]);
        int Rate(int k) => layout switch
        {
            "collide" when k < 4 => 45,
            "inaccurate" when k is >= 4 and <= 6 => 45,
            _ => 1
        };
        var plan = order.Select(k => (k, Rate(k))).ToArray();
        foreach (var wait in new[] { SingleProducerWaitStrategy.Blocking, SingleProducerWaitStrategy.Adaptive })
        foreach (bool latency in new[] { false, true })
        foreach (bool weighted in new[] { round % 2 == 0, round % 2 != 0 })
        {
            // Independent closed-form placement for the three input patterns.
            var owner = new int[64];
            int cold = 0;
            foreach (int k in order)
                owner[k] = !weighted ? cold++ % 4 : layout switch
                {
                    "collide" => k < 4 ? k : cold++ % 4,
                    "inaccurate" => k is >= 4 and <= 6 ? k - 4 :
                        cold++ < 45 ? 3 : (cold - 46) % 4,
                    _ => k % 4
                };

            long[]? ticks = latency ? new long[count] : null;
            var cpu = new Cpu(steps, ticks);
            var dispatcher = new SingleProducerKeyedDispatcher<int, int>(
                new DispatcherOptions { Parallelism = 4 }, wait);
            if (weighted) dispatcher.RegisterWeightedKeys(plan);
            dispatcher.Start(cpu);
            foreach (int key in order) dispatcher.GetWriter(key);
            for (int key = 0; key < 64; key++) dispatcher.Enqueue(key, -1);
            long warm = GetTimestamp();
            while (dispatcher.GetStats() is not { CompletedMessages: 64, ActiveKeyCount: 0 })
            {
                if (GetElapsedTime(warm) > timeout) throw new TimeoutException();
                Thread.Sleep(1);
            }

            var before = process.TotalProcessorTime;
            long allocated = GC.GetTotalAllocatedBytes(true);
            long start = GetTimestamp();
            for (int i = 0; i < count; i++)
            {
                if (ticks != null) ticks[i] = GetTimestamp();
                dispatcher.Enqueue(keys[i], i);
            }
            double enqueueMs = GetElapsedTime(start).TotalMilliseconds;
            dispatcher.CompleteAsync().AsTask().WaitAsync(timeout).GetAwaiter().GetResult();
            double completeMs = GetElapsedTime(start).TotalMilliseconds;
            long bytes = GC.GetTotalAllocatedBytes(true) - allocated;
            double cpuMs = (process.TotalProcessorTime - before).TotalMilliseconds;
            if (dispatcher.GetStats() is not { KeyCount: 64, PendingMessages: 0, ActiveKeyCount: 0 }
                || dispatcher.GetStats().CompletedMessages != count + 64) throw new Exception("Drain");
            dispatcher.DisposeAsync().AsTask().GetAwaiter().GetResult();
            var workers = cpu.Verify(oracle, owner);
            if (ticks != null) Array.Sort(ticks);
            double? P(int p) => ticks == null ? null :
                ticks[(count * p + 99) / 100 - 1] * 1e6 / Frequency;
            Console.WriteLine(JsonSerializer.Serialize(new {
                round, us, steps, count, layout, mode = wait.ToString(), latency, weighted,
                enqueueMs, completeMs, cpuMs, bytes, workers, checksum = cpu.Checksum,
                p50Us = P(50), p95Us = P(95), p99Us = P(99)
            }));
        }
    }
}
sealed class Cpu(int steps, long[]? ticks) : IKeyedMessageHandler<int, int>
{
    // Space independent keys apart to avoid contention in the checker.
    private readonly (int Thread, int Count, ulong Hash)[] state = new (int, int, ulong)[64 * 8];
    private volatile bool failed;
    public ulong Checksum => state.Aggregate(0UL, (sum, x) => sum + x.Hash);

    [MethodImpl(MethodImplOptions.NoInlining)]
    public static ulong Compute(int id, int iterations)
    {
        ulong x = (uint)id + 1UL;
        for (int i = 0; i < iterations; i++)
            x = (x ^ (x >> 29)) * 0x9e3779b97f4a7c15UL;
        return x;
    }

    public void Handle(int key, int id, CancellationToken token)
    {
        if (ticks != null && id >= 0) ticks[id] = GetTimestamp() - ticks[id];
        ulong value = Compute(id, steps);
        if (id < 0) return;
        ref var s = ref state[key * 8];
        int thread = Environment.CurrentManagedThreadId;
        if (s.Count != 0 && thread != s.Thread) failed = true;
        s = (thread, s.Count + 1, s.Hash * 31 + value);
    }

    public void HandleError(int key, int id, Exception error, CancellationToken token) => failed = true;

    public int[] Verify(Cpu oracle, int[] owner)
    {
        var threads = new int[4];
        var counts = new int[4];
        for (int k = 0; k < 64; k++)
        {
            var s = state[k * 8];
            var expected = oracle.state[k * 8];
            ref int thread = ref threads[owner[k]];
            if (failed || s.Count != expected.Count || s.Hash != expected.Hash ||
                (thread != 0 && thread != s.Thread)) throw new Exception($"Mismatch at key {k}");
            thread = s.Thread;
            counts[owner[k]] += s.Count;
        }
        if (threads.Distinct().Count() != 4) throw new Exception("Worker mismatch");
        return counts;
    }
}
