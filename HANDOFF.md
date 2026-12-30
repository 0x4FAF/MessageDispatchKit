# Message Dispatcher 交接文档

## 背景

该仓库提供两个同步处理型消息调度组件：

- `KeyedOrderedDispatcher<TKey, TMessage>`：同一个 key 严格顺序执行，不同 key 可并行。
- `MessageDispatcher<TInput, TOutput>`：无 key 的并行转换与订阅发布，不提供消息间顺序保证。

典型 workload 是解压、protobuf / MessagePack 反序列化和少量 CPU 处理。两个 dispatcher 共用目标利用率、队列等待和资源预算驱动的负载匹配控制器。

## 代码结构

```text
src/MessageDispatching/
  DispatcherOptions.cs
  DynamicScalingOptions.cs
  DispatcherStats.cs
  KeyedDispatcherStats.cs
  DispatcherScalingStats.cs
  DispatcherScaleChange.cs
  LoadMatchingScalingPolicy.cs
  DispatcherLoadMonitor.cs
  WorkerRegistration.cs
  KeyedOrderedDispatcher.cs
  SegmentedSpscQueue.cs
  SpscRingBuffer.cs
  MessageDispatcher.cs

samples/DispatcherSample/
  Program.cs
  NoKeySample.cs

tests/MessageDispatching.Tests/
  DispatcherOptionsTests.cs
  LoadMatchingScalingPolicyTests.cs
  KeyedOrderedDispatcherTests.cs
  KeyedOrderedWriterTests.cs
  MessageDispatcherTests.cs

benchmarks/MessageDispatching.ScalingBenchmarks/
  MessageDispatching.ScalingBenchmarks.csproj
  Program.cs
```

## KeyedOrderedDispatcher

### 调度模型

**调用方必须串行写入同一个等值 Key。** 这项约束覆盖直接 `Enqueue`、所有绑定的 Writer 和相等但不同的 Key 实例。写入不能重叠或重入。不同 Key 可以并发写入。更换生产者线程时必须同步交接，例如先 await 前一位生产者完成，再开始下一位。已有多路输入写同一 Key 的调用方须在上游汇合或自行同步。调度器没有同 Key 写锁，也不会检测违规写入。

每个 Key 使用一条分段 SPSC 队列。写入消息后原子增加 `Credits`，仅从 0 变为 1 时记录激活实例，并把 `KeyState` 直接写入共享就绪 Channel。worker 每轮按轮首额度和 `KeyBatchSize` 的较小值逐条处理。额度包含正在处理的消息，批末统一扣除。有积压就把状态送回队尾，归零则由下次写入重新激活。一个 Key 可在批间更换 worker，回调保持串行。

已注册 Key 通过 `FrozenDictionary` 快照无锁查找。未命中时在注册锁内复查、复制映射并原子发布新快照，已有 `KeyState` 引用保持不变。绑定 Writer 和消费端均跳过重复查表。首次注册成本随 Key 数量增长，状态常驻，适合稳定、可控的 Key 集合。请保持键的哈希和相等性稳定，避免把持续增长的请求 ID 当作 Key。

### 顺序语义

同 Key 消息按串行入队顺序调用 handler。每次激活期间，`Handle` 和 `HandleError` 收到触发本次激活的 Key 实例。队列排空后，下一次写入决定新的实例。仅调用 `GetWriter` 不会激活 Key。

不保证不同 key 的全局顺序，也不保证 handler 自己启动的 fire-and-forget 副作用顺序。需要顺序语义的操作必须在同步 handler 返回前完成。

### 基础用法

```csharp
public sealed class UserEventHandler : IKeyedMessageHandler<long, UserEvent>
{
    public void Handle(long userId, UserEvent message, CancellationToken ct)
        => userService.Handle(message, ct);

    public void HandleError(long userId, UserEvent message, Exception ex, CancellationToken ct)
        => deadLetterQueue.Write(userId, message, ex, ct);
}

await using var dispatcher = new KeyedOrderedDispatcher<long, UserEvent>(
    new DispatcherOptions
    {
        Parallelism = 4,
        MaxParallelism = 16,
        KeyBatchSize = 32
    });

dispatcher.Start(new UserEventHandler());
var writer = dispatcher.GetWriter(userId);
writer.Enqueue(firstEvent, ct);
dispatcher.Enqueue(userId, secondEvent, ct);
writer.Enqueue(thirdEvent, ct);
await dispatcher.CompleteAsync(ct);
```

`GetWriter` 在 Start 后、停止接收前调用，可预注册或晚注册。绑定会计入 `KeyCount`，不会增加完成消息数。绑定不预留后续写入资格，每次写入仍检查取消和关闭状态。完整可运行示例见 [DispatcherSample](samples/DispatcherSample/Program.cs)。

## MessageDispatcher

所有输入进入一个全局 unbounded channel。worker 同步调用 `IMessageTransformer<TInput,TOutput>.Transform`，然后依次同步发布给当前订阅者快照。

```csharp
await using var dispatcher = new MessageDispatcher<ReadOnlyMemory<byte>, BroadcastEvent>(
    new DispatcherOptions
    {
        Parallelism = 4,
        MaxParallelism = 16
    });

using var subscription = dispatcher.Subscribe(new BroadcastEventSubscriber());
dispatcher.Start(new BroadcastEventParser());
dispatcher.Enqueue(payload, ct);
await dispatcher.CompleteAsync(ct);
```

当 `EffectiveMaxParallelism == 1` 时，使用专用 MPSC 单 consumer 路径，不启动 scaling controller。

普通 dispatcher 的吞吐量包含 transformer 和同步 subscriber fan-out 的总耗时，因为它们共同占用 worker。

## 动态扩缩容

两个 dispatcher 都使用 `LoadMatchingScalingPolicy`。算法、配置、API 迁移和指标见
[负载匹配扩缩容](docs/load-matching-scaling.md)。
历史新旧版本实测及复现脚本见 [对比程序](benchmarks/MessageDispatching.LoadComparison/README.md)。
旧吞吐 probe 状态机已删除，对照版本直接从 git 提交构建。

- `MaxParallelism == 0` 或等于 `Parallelism`：固定并行度。
- `MaxParallelism > Parallelism`：启用动态调整；`Parallelism` 是启动数量及缩容下限。
- 基础需求为 `ceil(平均 busy workers / TargetUtilization)`。
- 就绪工作等待超过 `TargetQueueWait` 时增加需求，目标受独立工作量及资源预算限制。
- keyed 的独立工作量是去重活跃 key 数；普通 dispatcher 的每条消息都能独立执行。
- 扩容按 `ScaleUpInterval` 分步进行，CPU 压力达到阈值时暂停增员。
- 部分负载持续达到 `ScaleDownIdleDuration` 后也可以缩容，不要求所有 worker 空闲。
- 吞吐只作观测和辅助容量校准，不再执行逐次 probe。

`DispatcherLoadMonitor` 汇总 worker busy 时间、就绪等待和进程 CPU。
普通 dispatcher 的 busy 时间包含转换和同步 subscriber 投递。
正在执行的用户代码不会因缩容取消；keyed 在完整 batch 处理并重排后退休，
普通 worker 在完整消息处理之后退休。阻塞在 channel wait 的空闲 worker 通过独立 token 唤醒退休。

## Stats

### KeyedDispatcherStats

`KeyedOrderedDispatcher.GetStats()` 返回：

- `PendingMessages` / `CompletedMessages`
- `KeyCount` / `ReadyKeyCount`
- `WorkerCount` / `DesiredWorkerCount` / `BusyWorkers`
- `Throughput` / `SmoothedThroughput` / `IsSaturated`
- `ScaleUpCount` / `ScaleDownCount`
- `Accepting`
- `ActiveKeyCount` / `AverageBusyWorkers` / `ReadyKeyWaitMilliseconds`
- `CapacityLimit` / `ProcessCpuUtilization`

### DispatcherStats

`MessageDispatcher.GetStats()` 使用 `QueuedMessageCount` 替代 keyed 专属字段，
提供 `AverageBusyWorkers`、`QueueWaitMilliseconds`、`CapacityLimit` 和 `ProcessCpuUtilization`。

stats 是线程安全计数器的 best-effort 快照，不保证所有字段来自同一个原子瞬间。

## ScaleObserver

`ScaleObserver` 只报告实际 worker count 变化：

- 动态 worker 已创建：报告 scale up。
- 缩容建议先降低 desired，实际 worker 在安全边界退出后才报告 scale down。
- 初始 worker 和关闭时的 worker 退出保持静默。

```csharp
ScaleObserver = change =>
    logger.LogInformation(
        "Dispatcher scaled {Previous} -> {Current}, desired={Desired}, ready={Ready}",
        change.PreviousWorkerCount,
        change.CurrentWorkerCount,
        change.Stats.DesiredWorkerCount,
        change.Stats.ReadyWorkItemCount)
```

`DispatcherScaleChange.Stats` 是公共 `DispatcherScalingStats`，其中 `ReadyWorkItemCount` 对两个 dispatcher 使用各自正确的 ready 单位。observer 异常会被吞掉，不影响处理和 worker 生命周期。

## 入队、背压与生命周期

两个 dispatcher 的 `Enqueue` 都同步且无背压。Keyed 消息积压在每个 Key 的分段队列中，普通消息积压在无界 Channel 中。高峰积压由内存承接，需要限流时应在 dispatcher 外实现。

正常关闭：

```csharp
dispatcher.Complete();
await dispatcher.CompleteAsync(ct);
```

`Complete()` 停止接收新消息，但 accepted backlog 排空前 controller 仍可扩容。pending 归零后 desired 设为零、停止 controller、完成 channel，worker 正常退出。

Keyed 调度器会等待已获准的入队或绑定完成，失败时回滚预留。因此 `PendingMessages` 的实时快照可能短暂包含注册中的预留。取消 `CompleteAsync(ct)` 只取消本次等待，之后仍可再次等待排空。

强制释放：

```csharp
await dispatcher.DisposeAsync();
```

会停止接收并取消 worker，适用于服务停止或异常退出。需要完整处理积压时，请先等待 `CompleteAsync` 成功完成。

## 错误处理

handler/transformer 异常会调用各自的 `HandleError`。subscriber 异常调用 subscriber 的 `HandleError`，且不会阻止继续投递给其他 subscriber。错误处理自身的非取消异常会被 dispatcher 吞掉。

当前不自动重试。业务层应自行决定重试、死信和幂等策略。

## Benchmark

`benchmarks/MessageDispatching.ScalingBenchmarks` 是无第三方依赖的 Release 控制台观测工具，覆盖：

- CPU-bound homogeneous
- 1KB / 10KB / 100KB / 1MB heterogeneous
- 1000 keys
- single hot key
- 4 hot keys / max 32 workers
- low-to-high burst
- ordinary dispatcher homogeneous

处理逻辑使用实际 buffer CPU work，不用 `Thread.Sleep` 模拟吞吐。输出 CSV-friendly time series，包括 actual/desired/busy workers、pending/completed、ready count、raw/smoothed throughput、saturation、平均占用、队列等待、容量上限和进程 CPU。

最优 worker 数依赖 CPU 拓扑、运行时、功耗状态和宿主负载，因此 benchmark 只断言顺序和上限等正确性，不硬编码吞吐峰值对应的 worker 数。

## 验证

```powershell
dotnet build .\src\MessageDispatching\MessageDispatching.csproj
dotnet test .\tests\MessageDispatching.Tests\MessageDispatching.Tests.csproj
dotnet run --project .\samples\DispatcherSample\DispatcherSample.csproj
dotnet run --project .\benchmarks\MessageDispatching.ScalingBenchmarks\MessageDispatching.ScalingBenchmarks.csproj
```

并发退休、controller cancellation、Complete/Enqueue 竞态和 observer 时序需要通过重复运行完整测试套件验证。
