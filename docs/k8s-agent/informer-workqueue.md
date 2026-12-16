---
title: client-go 控制器与异常诊断设计
description: K8s Agent 第 4 篇：基于 client-go Informer 与 Workqueue 的事件驱动控制器实现、数据全链路内部机制拆解，以及 Kind 集群真实控制面抖动与异常排障复盘
---

# client-go 控制器与异常诊断设计

> [!NOTE]
> 本文为 **K8s Agent 专题** 第 4 篇，记录 `k8s-diag-agent` 第一阶段（MVP）控制器骨架的设计、核心源码走读，以及在本地 Kind 集群上的真实异常观测与排障复盘。

## 1. 为什么先做一个常驻的轻量级控制器？

在日常排查 Kubernetes 集群故障时，人工通常要反复执行一套固定动作：`kubectl get pods` 找异常 Pod → `kubectl describe pod` 看调度条件和 Events → `kubectl logs --previous` 翻崩溃前的现场日志；而传统的指标监控（如 Prometheus 告警）往往在几分钟后才报告“副本数低于预期”或“容器重启次数增加”，缺少容器退出的直接原因上下文。

`k8s-diag-agent` 的目标是把这套被动、手工的巡检链路做成常驻集群的自动化诊断 Agent。**第一阶段（MVP）** 先聚焦打通最核心的底层事件驱动骨架：

- 基于 `k8s.io/client-go`（`v0.32.13`）监听指定命名空间下的 Pod 实时变更；
- 通过 `SharedInformer` + `TypedRateLimitingQueue` + 多 Worker 协程并发消费；
- 从本地 `Indexer` 缓存读取最新 Pod 状态，完成多维度的异常原因判定并输出结构化 `slog` 告警；
- 在收到退出信号时实现队列关闭与在途任务的优雅收尾。

---

## 2. 总体架构与数据全链路内部机制

### 2.1 组件协作总览

整个控制器的核心运行链路分为三层：**状态同步与分发层（SharedIndexInformer）**、**并发调度层（Workqueue）** 和 **消费诊断层（Worker Pool）**。

![k8s-diag-agent 总体控制流与组件协作架构](/images/diag-agent-overview.svg)

### 2.2 展开内部细节：数据全链路拆解

为了把事件流转与内存数据结构彻底讲透，下面把 `client-go` 内部关键组件（`Reflector`、`DeltaFIFO`、`HandleDeltas`、`Indexer`、`Workqueue`）的真实结构展开如下：

![k8s-diag-agent 数据全链路与 client-go 内部机制拆解](/images/diag-agent-dataflow.svg)

结合源码来看，链路中有四个容易被理解模糊的关键内部机制：

1. **`Reflector` 的 List-Watch 与断流回退**：
   - 控制器启动时，`Reflector` 先向 API Server 发起一次 `List(ResourceVersion="0")` 拉取命名空间内的全量 Pod 快照并记录当前 `ResourceVersion`（简称 `RV`）；
   - 随后携带该 `RV` 建立 HTTP 长连接 `Watch`，持续接收 `Added`、`Modified`、`Deleted` 等增量事件；
   - 一旦长连接因控制面重启、`410 Expired` 等原因中断，Watch 会先退避重试；若无法从原 `RV` 续传，则回退重新发起全量 `List`，并通过 `DeltaFIFO.Replace` 刷新本地缓存。

2. **`DeltaFIFO` 为什么同时包含 `queue` 和 `items` 字典？**：
   - `queue []string` 维护待消费的 Key 顺序（保证 FIFO 消费顺序，元素形如 `"cloudtask-dev/postgres-0"`）；
   - `items map[string]Deltas` 则是每个 Key 对应的增量变更切片（`[{Type: Added, Object: 快照1}, {Type: Updated, Object: 快照2}, ...]`）。
   - 如果同一个 Pod 在被消费前连续发生了多次变更，这些变化会按顺序追加进同一个 Key 的 `Deltas` 切片里，既保留了状态演进过程（如创建快照与删除前快照），又不会让 `queue` 里塞满重复的 Key。

3. **先写 `Indexer`、再通知 `EventHandler`（而不是 Indexer 通知 Handler）**：
   - 实际驱动流转的是 `SharedIndexInformer.HandleDeltas`：它不断从 `DeltaFIFO` 中 `Pop` 出一个 Key 的 `Deltas`，**先更新本地缓存 `Indexer`（底层为 `ThreadSafeStore`）**，然后才通过 `processor.distribute` 把事件投递到各监听器的缓冲通道中。
   - 注册在 `EventHandler` 中的 `AddFunc` / `UpdateFunc` 会在 `processorListener` 内串行执行。因此 `k8s-diag-agent` 在回调里只做极轻量的 Key 提取与入队并**立刻返回**，绝不在回调中执行诊断逻辑或网络 I/O，避免拖慢整个 Informer 的事件分发。

4. **`Workqueue` 的三集合去重与双层限速**：
   - 底层 `workqueue.Typed[string]` 维护了三个核心结构：`queue`（FIFO 待取队列）、`dirty`（所有待处理 Key 集合）与 `processing`（Worker 正在处理中的 Key 集合）。
   - **合并去重**：短时间内同一 Pod 触发多次 `Update`，只要它已经在 `dirty` 中，`Add(key)` 就会直接去重合并；
   - **并发互斥与不丢最新状态**：当 Worker 通过 `Get()` 取出一个 `key` 时，它会从 `dirty` 移入 `processing`；如果处理过程中该 Pod 又发生了新变更，新的 `Add(key)` 会把 `key` 重新放进 `dirty`（但此时不会立刻放进 `queue`，防止两个 Worker 并发处理同一个 Pod）；直到当前 Worker 调用 `Done(key)` 将其移出 `processing`，队列检查到它仍在 `dirty` 中，才会再次 `Push` 回 `queue` 触发下一轮诊断。
   - **双层限速**：`DefaultTypedControllerRateLimiter` 同时组合了单 Key 指数退避（初始 `5ms`、按 `2^failures` 递增、上限 `1000s`）和全局令牌桶（`10 QPS`、突发容量 `100`）。

### 2.3 并发时序推演：多 Worker 空闲时，同一 Pod 连续变更会并发吗？

> [!TIP]
> **经典控制器面试题**：假设控制器启动了 3 个 Worker，发生如下时序：
> 1. Pod `A` 发生变化，执行 `queue.Add(A)`；
> 2. Worker 1 调用 `queue.Get()` 取出 `A`，开始诊断；
> 3. Worker 1 尚未处理结束，Pod `A` 又连续发生了 3 次变化，触发 3 次 `queue.Add(A)`；
> 4. 此时 Worker 2 和 Worker 3 都处于空闲状态。
>
> **请问**：Worker 2 或 Worker 3 会不会拿到 `A` 并与 Worker 1 同时处理？这 3 次更新最终会怎样处理？请结合 `queue`、`dirty`、`processing` 三个内部结构以及 `Done(A)` 解释完整执行时序。

#### 结论先行

1. **Worker 2 和 Worker 3 绝对不会与 Worker 1 同时处理 `A`**。`workqueue` 严格保证**同一时刻同一个 Key 最多只能在一个 Worker 中执行**。
2. **Worker 1 处理期间的 3 次 `Add(A)` 会被去重合并为 1 次待处理标记**，在 Worker 1 调用 `Done(A)` 后仅触发**新一轮 1 次**补充诊断；新的 Worker 会从 `Indexer` 直接读取 3 次变更落地后的最新 Pod 状态，既不丢状态，也不会把 3 次变更拆成 3 次重复诊断。

#### 完整状态机模拟过程

`client-go/util/workqueue` 内部的核心规则只有三条：
- `Add(item)`：若 `item` 已在 `dirty` 中直接返回；否则加入 `dirty`。接着检查若 `item` 在 `processing` 中也直接返回（**不进 `queue`**）；只有都不在时才追加进 `queue` 并 `cond.Signal()` 唤醒一个空闲 Worker。
- `Get()`：从 `queue` 头部弹出 `item`，将其**移入 `processing` 并从 `dirty` 删除**（队列为空时通过 `cond.Wait()` 阻塞等待）。
- `Done(item)`：将 `item` **移出 `processing`**；随后检查若 `item` 此时仍在 `dirty` 中，则把它重新追加进 `queue` 并 `cond.Signal()` 唤醒一个空闲 Worker。

按时间顺序推演三个结构的变化过程如下：

| 阶段 | 触发事件 / 调用 | `queue`（待取 FIFO） | `dirty`（待处理集合） | `processing`（处理中集合） | Worker 状态与内部动作说明 |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **T0** | 初始状态 | `[]` | `{}` | `{}` | Worker 1 / 2 / 3 均阻塞在 `Get()` 的 `cond.Wait()` 上 |
| **T1** | Pod `A` 变更 → `Add(A)` | `[A]` | `{A}` | `{}` | `A` 不在 `dirty` 也不在 `processing`，写入 `dirty` 和 `queue`，`Signal()` 唤醒一个 Worker（假设为 Worker 1） |
| **T2** | Worker 1 调用 `Get()` | `[]` | `{}` | `{A}` | 弹出 `A`，移入 `processing` 并从 `dirty` 删除；Worker 1 开始 `syncPod(A)`，Worker 2 / 3 继续阻塞等待 |
| **T3-1** | 第 1 次更新 → `Add(A)` | `[]` | `{A}` | `{A}` | `A` 不在 `dirty`，加入 `dirty`；但检查到 `A` 在 `processing` 中，**直接返回，不进 `queue`、不唤醒 Worker** |
| **T3-2** | 第 2 次更新 → `Add(A)` | `[]` | `{A}` | `{A}` | 命中 `dirty.has(A) == true`，**直接返回**（被 `dirty` 去重合并） |
| **T3-3** | 第 3 次更新 → `Add(A)` | `[]` | `{A}` | `{A}` | 再次命中 `dirty.has(A) == true`，**直接返回**（继续合并） |
| **T4** | 检查空闲 Worker | `[]` | `{A}` | `{A}` | `queue` 为空且无新信号，空闲的 Worker 2 / 3 **继续阻塞，不可能拿到 `A`** |
| **T5** | Worker 1 完成 → `Done(A)` | `[A]` | `{A}` | `{}` | 先从 `processing` 移除 `A`；发现 `A` 仍在 `dirty` 中，将其重新压回 `queue` 并 `Signal()` 唤醒空闲的 Worker 2（或 3） |
| **T6** | Worker 2 调用 `Get()` | `[]` | `{}` | `{A}` | 弹出 `A` 移入 `processing`、清空 `dirty`；Worker 2 从 `Indexer` 读到 3 次变更后的最新快照，只跑 **1 轮**诊断 |
| **T7** | Worker 2 完成 → `Done(A)` | `[]` | `{}` | `{}` | `A` 移出 `processing`，检查 `dirty` 为空，本轮状态彻底收敛 |

> [!NOTE]
> **一个常见追问**：如果 T5 时 `Signal()` 唤醒了 Worker 2，那么由 Worker 2 接手新一轮诊断；如果当时所有其他 Worker 也都在忙（没有空闲 Worker 在 `Wait`），而 Worker 1 `Done(A)` 后马上进入下一次循环调用 `Get()`，它自己也会把重新入队的 `A` 取走处理。但无论哪种调度顺序，**同一时间永远只有一个 Worker 在处理 `A`**，且 **Worker 1 未完成期间发生的任意多次 `Add(A)` 都会被合并成一次滞后重查**。

---

## 3. 核心源码走读与工程取舍

### 3.1 命名空间作用域与缓存同步等待

在 `controller.go` 中，控制器使用 `NewSharedInformerFactoryWithOptions` 配合 `informers.WithNamespace(namespace)` 将监听范围限定到目标命名空间，并在启动 Worker 前调用 `cache.WaitForCacheSync`：

```go
factory := informers.NewSharedInformerFactoryWithOptions(
	client,
	0,
	informers.WithNamespace(namespace),
)

informer := factory.Core().V1().Pods().Informer()
registration, err := informer.AddEventHandler(
	cache.ResourceEventHandlerFuncs{
		AddFunc: c.enqueue,
		UpdateFunc: func(oldObj, newObj interface{}) {
			c.enqueue(newObj)
		},
	},
)

factory.Start(ctx.Done())
defer factory.Shutdown()

if !cache.WaitForCacheSync(ctx.Done(), informer.HasSynced, registration.HasSynced) {
	if ctx.Err() != nil {
		return nil
	}
	return fmt.Errorf("informer cache sync failed")
}
```

这里有两个关键细节：
- **`WaitForCacheSync` 必须同时等 `informer.HasSynced` 和 `registration.HasSynced`**：保证全量 `List` 不仅已经写入 `Indexer`，而且初期的合成 `Add` 事件也已经分发到处理器，避免 Worker 先起跑却读不到缓存。
- **不注册 `DeleteFunc`**：Pod 被删除时无需产生新的异常告警，Worker 在 `syncPod` 中查本地缓存发现 `!exists` 时直接返回 `nil` 跳过即可。

### 3.2 只入队 Key、消费时查最新缓存

`enqueue` 只把资源转成 `"namespace/name"` 字符串投入队列，`processNextItem` 与 `syncPod` 再根据 `key` 从 `Indexer` 读取对象：

```go
func (c *Controller) enqueue(obj interface{}) {
	key, err := cache.MetaNamespaceKeyFunc(obj)
	if err != nil {
		slog.Error("generate pod key failed", "error", err)
		return
	}
	c.queue.Add(key)
}

func (c *Controller) processNextItem(ctx context.Context, workerID int) bool {
	key, shutdown := c.queue.Get()
	if shutdown {
		return false
	}
	defer c.queue.Done(key)

	if ctx.Err() != nil {
		c.queue.Forget(key)
		return false
	}

	if err := c.syncPod(ctx, key, workerID); err != nil {
		if ctx.Err() != nil {
			c.queue.Forget(key)
			return false
		}
		slog.Error("process pod failed",
			"key", key,
			"retries", c.queue.NumRequeues(key),
			"error", err,
		)
		c.queue.AddRateLimited(key)
		return true
	}

	c.queue.Forget(key)
	return true
}
```

**为什么不在队列里直接存 `*corev1.Pod` 对象？**
- 如果队列里塞完整 Pod 对象，当 Pod 状态快速演变时，Worker 消费到的可能是几秒前的旧快照，既占内存又容易误报；
- 只传 `key` 并从 `c.indexer.GetByKey(key)` 现取最新状态，既能让 `workqueue` 按 Key 天然去重合并，也能保证诊断看到的始终是当前最新快照。
- 成功处理后调用 `c.queue.Forget(key)` 清空该 Key 的退避计数；若 `syncPod` 返回错误，则通过 `c.queue.AddRateLimited(key)` 按指数退避重新安排重试。

### 3.3 信号捕获与优雅退出链路

入口 `main.go` 使用 `signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)` 创建可取消的根 `ctx`。当收到退出信号时，`runController` 按固定顺序收尾：

```go
<-ctx.Done()
slog.Info("shutdown signal received")

c.queue.ShutDown()
wg.Wait()
```

`c.queue.ShutDown()` 会唤醒所有阻塞在 `c.queue.Get()` 上的 Worker（返回 `shutdown = true`）并使其跳出循环；随后 `wg.Wait()` 阻塞等待所有 Worker 的在途任务执行完毕并递减计数器后，主协程才安全退出（并触发 `defer factory.Shutdown()`）。

### 3.4 五级 `abnormalReason` Pod 异常判定链

`controller.go` 中的 `abnormalReason(pod)` 按如下优先级检查 Pod 状态，命中第一条异常即返回原因字符串：

1. **前置过滤**：跳过正在删除中（`pod.DeletionTimestamp != nil`）和已成功结束（`pod.Status.Phase == corev1.PodSucceeded`，如正常的 Job）的 Pod；
2. **容器等待状态（`Waiting`）**：同时遍历 `InitContainerStatuses` 与 `ContainerStatuses`，识别 `CrashLoopBackOff`、`ImagePullBackOff`、`ErrImagePull`、`CreateContainerConfigError`、`CreateContainerError`、`RunContainerError`、`InvalidImageName`；
3. **当前终止状态（`State.Terminated`）**：优先识别 `OOMKilled`，否则只要 `ExitCode != 0` 就格式化输出 `<container>: <Reason> (exit=<code>)`；
4. **上一次终止状态（`LastTerminationState.Terminated`）**：如果容器上一次因 `OOMKilled` 终止且当前 `!status.Ready`，立即报告 `OOMKilled`（防止容器被 kubelet 拉起进入下一轮启动时把刚发生的 OOM 现场掩盖掉）；
5. **调度与 Pod 阶段兜底**：检查 `Conditions` 中是否存在 `PodScheduled=False` 且 `Reason="Unschedulable"`；最后兜底 `pod.Status.Phase == corev1.PodFailed`。

---

## 4. Kind 真实集群实测与“惊险排障”复盘

在本地搭建的双节点 Kind 集群（`kind-cloudtask-dev`，Kubernetes `v1.37.0`，运行在 WSL2 Docker 环境中）上编译并运行 Agent 监听 `cloudtask-dev` 命名空间：

```powershell
.\k8s-diag-agent.exe -context kind-cloudtask-dev -namespace cloudtask-dev -workers 3
```

实际运行过程中，Agent 连续捕获到了一段非常典型的真实故障现场：

```text
time=2026-12-15T20:31:32.303+08:00 level=INFO msg="informer cache synced" cached_pods=10
time=2026-12-15T20:31:32.303+08:00 level=WARN msg="abnormal pod detected" worker=2 key=cloudtask-dev/cloudtask-api-67c5bddb9b-598l7 ... phase=Running reason="cloudtask-api: Unknown (exit=255)"
time=2026-12-15T20:31:32.304+08:00 level=WARN msg="abnormal pod detected" worker=3 key=cloudtask-dev/postgres-0 ... phase=Running reason="postgres: Unknown (exit=255)"
time=2026-12-15T20:31:32.304+08:00 level=WARN msg="abnormal pod detected" worker=2 key=cloudtask-dev/redis-5fbc9ff589-dz4z7 ... phase=Running reason="redis: Unknown (exit=255)"
...
time=2026-12-15T20:32:15.119+08:00 level=WARN msg="abnormal pod detected" worker=2 key=cloudtask-dev/cloudtask-api-67c5bddb9b-598l7 ... reason="cloudtask-api: Error (exit=1)"
time=2026-12-15T20:32:26.951+08:00 level=WARN msg="abnormal pod detected" worker=3 key=cloudtask-dev/cloudtask-api-67c5bddb9b-598l7 ... reason="cloudtask-api: CrashLoopBackOff"
...
time=2026-12-15T20:33:27.923+08:00 level=WARN msg="abnormal pod detected" worker=1 key=cloudtask-dev/cloudtask-migrate-v1-rqm85 ... phase=Failed reason="migrate: Error (exit=3)"
...
E1215 20:38:03.833011   31892 reflector.go:166] "Unhandled Error" err="pkg/mod/k8s.io/client-go@v0.32.13/tools/cache/reflector.go:251: Failed to watch *v1.Pod: pods is forbidden: User \"kubernetes-admin\" cannot watch resource \"pods\" in API group \"\" in the namespace \"cloudtask-dev\" - error from a previous attempt: EOF" logger="UnhandledError"
time=2026-12-15T20:38:04.885+08:00 level=WARN msg="abnormal pod detected" worker=2 key=cloudtask-dev/cloudtask-api-67c5bddb9b-598l7 ... reason="cloudtask-api: CrashLoopBackOff"
time=2026-12-15T20:38:04.885+08:00 level=WARN msg="abnormal pod detected" worker=2 key=cloudtask-dev/cloudtask-migrate-v1-wjx4w ... phase=Failed reason="migrate: Error (exit=3)"
```

把集群底层日志、容器生命周期和 `client-go` 源码逐秒对齐后，这段输出精准暴露了三个极具工程参考价值的底层机制：

### 4.1 节点重启引发的 `Unknown (exit=255)` 与数据库 `fsync` 级联雪崩

1. 运行 Agent 前几分钟，Kind 两个节点容器刚刚整体重启过（非优雅停机），导致节点上原本运行的容器全部残留下 `Unknown (exit=255)` 状态并触发 `SandboxChanged` 重建沙箱。
2. 节点重启后，宿主机/容器磁盘 I/O 压力骤增。`postgres-0` 触发数据目录崩溃恢复，日志显示 `syncing data directory (fsync)` 耗时超过 **180 秒**，超过了自身 `startupProbe` 的容忍上限（`failureThreshold=30 × periodSeconds=5s = 150s`），被 kubelet 强杀（`exit=137`）多次重启。
3. 3 个 `cloudtask-api` 副本启动后连 PostgreSQL（`10.96.204.70:5432`）均遇到 `connect: connection refused`，立即以 `exit=1` 退出并进入 `CrashLoopBackOff`；而 `k8s-diag-agent` 完整追踪到了从 `Unknown (exit=255)` → `Error (exit=1)` → `CrashLoopBackOff` 的全部状态跃迁。等到约 20 分钟后 `postgres-0` 完成 `fsync` 恢复、`cloudtask-api` 连库就绪，再次启动 Agent 时所有业务 Pod 的告警自然清零。

### 4.2 为什么超级管理员 `kubernetes-admin` 也会在 Watch 时收到 `403 forbidden` + `EOF`？

这是日志里最反直觉的一行报错。排查控制面与客户端证书后发现原因非常精妙：

1. **为什么有 `- error from a previous attempt: EOF`**：受慢磁盘拖累，`etcd` 单次读取耗时飙升到 `1s~2.4s`，导致 `kube-apiserver` 在 `20:37:38`（UTC `12:37:38`）因 `PostStartHook "rbac/bootstrap-roles"` 超时崩溃退出，Agent 正在保持的 Watch 长连接被切断，收到 `EOF`。
2. **为什么紧接着 `20:38:03` 重连时报 `User "kubernetes-admin" ... is forbidden`**：在较新版本的 kubeadm（本集群为 Kubernetes `v1.37.0`）中，kubeconfig 客户端证书的 Subject 为 `O=kubeadm:cluster-admins, CN=kubernetes-admin`，**不再使用早期硬编码绕过 RBAC 的 `system:masters` 组**，而是依赖存储在 etcd 中的 `ClusterRoleBinding`（`kubeadm:cluster-admins` → `cluster-admin`）来授权。`20:37:58` 新拉起的 `kube-apiserver` 在 `20:38:03` 刚打开 `6443` 端口时，内部 RBAC 缓存还未从慢 etcd 同步完毕，因此在这短暂的启动窗口期内对 `kubernetes-admin` 返回了 `403 Forbidden`。
3. **1 秒后自动恢复**：在 `client-go` 的 `reflector.go` 中，`isWatchErrorRetriable` 仅对 `connection refused` 和 `429` 做原地 Watch 重试，遇到 `403` 会通过 `DefaultWatchErrorHandler` 打印上述 `UnhandledError` 并跳出当前 `watch` 循环；紧接着外层 `wait.BackoffUntil` 退避约 1 秒后重新进入 `ListAndWatch`。到 `20:38:04` 时 apiserver RBAC 已就绪，重新 `List` 成功。

### 4.3 为什么历史 `Failed` Pod 会在 `20:33:27` 和 `20:38:04` 两次集中刷屏？

`cloudtask-migrate-v1-*` 是 9 天前因数据库已存在 `tasks` 表（`relation "tasks" already exists`，退出码 `3`）而失败的旧迁移 Job Pod（新迁移 `cloudtask-migrate-v2-tf9pm` 已成功 `Completed`，被 `abnormalReason` 跳过，因此 `cached_pods=10` 启动时只报了 9 个）。

但奇怪的是，在控制器的 `resyncPeriod` 设为 `0` 且这 4 个 `Failed` Pod 从未发生任何变更的情况下，它们却在 `20:33:27`（另一次 apiserver 重启后）和 `20:38:04` 又被全部打印了一遍。结合 `shared_informer.go` 源码可以定位原因：

- `SharedIndexInformer` 为每个新注册的 `processorListener` 初始设置了 `isSyncing = true`（且因 `resyncPeriod=0` 不会触发周期重算）；
- 每次 `kube-apiserver` 重启导致 Watch 断流、Reflector 回退执行全量 `List + DeltaFIFO.Replace` 时，`HandleDeltas` 会对缓存中的既有对象触发 `Sync` 型的 `Update` 分发，于是 `UpdateFunc` 被重新调用；
- 由于第 1 阶段的 `UpdateFunc` 没有校验 `ResourceVersion` 变化，且控制器尚未记录已告警的状态指纹，因此每次全量同步都会将所有现存异常 Pod 再告警一次。

---

## 5. 第 1 阶段边界与下一阶段演进计划

基于上述实测复盘，第 1 阶段已经验证了 Informer 事件同步、Workqueue 并发调度与优雅退出的可靠性，同时也明确暴露出需要进一步补齐的演进点：

- [ ] **告警去重与恢复感知**：在 `UpdateFunc` 中过滤 `oldObj` 与 `newObj` 具有相同 `ResourceVersion` 的 Sync 重复事件，并在 `Controller` 中按 `uid` 缓存最近一次已上报的 `reason`，同一持续性故障仅告警一次，Pod 恢复正常时输出恢复通知。
- [ ] **诊断上下文自动采集**：检测到异常 Pod 后，异步拉取关联的 `Events`（按时间窗口和 `involvedObject.uid` 过滤）以及异常容器日志（含 `previous: true` 及行数/字节截断保护），聚合为完整的排障上下文。
- [ ] **多资源串联与分析输出**：向上关联 `ReplicaSet` / `Deployment` / `Job` 与所在 `Node` 条件（如磁盘/内存压力），并支持结构化诊断报告导出或接入 Webhook / LLM 诊断引擎。
