# SingleProducerKeyedDispatcher 的 Key 分配与等待策略

每个 Key 由一个固定的 Worker 按 FIFO 顺序处理。不同 Key 可以并发写入。对同一个 Key，调用方必须串行执行所有写入，包括直接调用 `Enqueue` 和通过任意绑定的 Writer 写入。写入不能重叠或重入，切换生产者线程时需要同步交接。

## 在 Start 前按预计消息频率分配 Key

默认按 Key 首次注册的顺序轮流分配 Worker。如果多个热点 Key 可能落在同一个 Worker 上，且相对消息频率可预测，可以在 **调用 `Start` 之前** 调用一次 `RegisterWeightedKeys`。下面的例子把两个行情流分到不同 Worker，再用成交流补齐负载。

```csharp
using MessageDispatching;

static async Task DispatchAsync(
    IKeyedMessageHandler<(int Socket, string Type), byte[]> handler, byte[] payload)
{
    await using var dispatcher = new SingleProducerKeyedDispatcher<(int Socket, string Type), byte[]>(
        new DispatcherOptions { Parallelism = 2 }, SingleProducerWaitStrategy.Blocking);

    dispatcher.RegisterWeightedKeys([
        ((1, "quote"), 90), ((1, "trade"), 10),
        ((2, "quote"), 80), ((2, "trade"), 20)
    ]);
    dispatcher.Start(handler);
    var quotes = dispatcher.GetWriter((1, "quote"));
    quotes.Enqueue(payload);
    await dispatcher.CompleteAsync();
}
```

计划至少要包含一个 Key，Key 不能为 `null` 或重复。`Rate` 是正整数，表示相对消息频率。调度器按频率从高到低分配，频率相同则保留输入顺序。每次选择累计权重最小的 Worker，权重相同时选编号最小的。例中两个 Worker 分别承担 90 + 10 和 80 + 20。计划外的新 Key 从已注册数量对并行度取余的位置继续轮询。

权重只决定归属，不改变处理优先级或批长。运行中不会迁移 Key，流量变化、估计偏差或单条消息处理耗时差异都可能使分配效果变差。需要跨消息类型保序时，应把这些类型归到同一个 Key。

## 等待策略

默认使用阻塞等待。只有创建实例时显式传入 `SingleProducerWaitStrategy.Adaptive` 才会启用自适应等待。所有 Worker 共用该策略，实例的只读属性 `WaitStrategy` 可用于核实配置。

```csharp
using MessageDispatching;

var options = new DispatcherOptions { Parallelism = 4, KeyBatchSize = 32 };

// 默认 Blocking。也可显式传入 SingleProducerWaitStrategy.Blocking。
await using var standard = new SingleProducerKeyedDispatcher<int, int>(options);

// 需要短暂自旋时选用这个构造方式。
await using var adaptive = new SingleProducerKeyedDispatcher<int, int>(
    options, waitStrategy: SingleProducerWaitStrategy.Adaptive);
```

* **Blocking** 适合消息稀疏、CPU 预算紧张或对尾延迟敏感的场景。没有就绪 Key 时，Worker 在锁内检查关闭状态后直接等待通知。
* **Adaptive** 适合有空余 CPU、多个 Worker 频繁遇到短暂空档且看重吞吐的场景。就绪计数为零时最多调用九次 `Thread.SpinWait`，参数从 1 翻倍到 256。发现就绪提示会提前结束自旋。随后仍持锁检查队列和关闭状态，持续空闲时阻塞。自旋次数有上限，实际时长取决于处理器和运行时。

两种构造方式都接受 `null` 作为默认 `DispatcherOptions`。未知策略抛出 `ArgumentOutOfRangeException`。策略仅影响这个实例，不修改共享选项或 `KeyedOrderedDispatcher`。同一个 Key 的写入仍须串行，批长、FIFO、关闭和排空语义不变。

自适应等待可能增加突发流量期间的 CPU 消耗和 P99 延迟，单 Worker 吞吐也可能下降。启用前建议用实际负载对照默认策略。[CPU 配对基准](../benchmarks/SingleProducerCpu/README.md) 可在两种等待策略下分别比较轮询和加权分配。

## 固定并行度

两种等待策略都固定使用 `Parallelism` 个 Worker。共享选项中的 `MaxParallelism` 可为 0 或等于 `Parallelism`。设置更大的值会在构造时抛出 `NotSupportedException`。共享选项仍正常校验，调度器不采样、不调用 `ScaleObserver`，扩缩计数始终为 0。需要 [Load Matching](load-matching-scaling.md) 时可使用 `KeyedOrderedDispatcher`。

Key 一经注册就保留到实例释放。单个热点 Key 无法分摊，阻塞回调会拖慢同一 Worker 上的其他 Key。队列无界，持续过载可能耗尽内存。

`CompleteAsync` 停止接收并等待排空，取消等待不会取消处理。`DisposeAsync` 会通知处理程序取消，已接受的消息仍会逐条尝试处理。回调必须返回，释放才能完成。

[两级示例](../samples/TwoStage/Program.cs) 中，上游按连接解包，再同步写入下游。[流水线实现](../samples/TwoStage/Pipeline.cs) 先排空上游，再关闭下游，确保上游最后一次写入时下游仍能接收消息。
