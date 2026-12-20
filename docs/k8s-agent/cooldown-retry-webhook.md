---
title: 故障归类、冷却去重、指数退避重试与 Webhook 闭环
description: K8s Agent 第 7 篇：基于 fault 指纹与状态归一化防跳变去重，拆解 DeleteFunc 墓碑对象清理与串行化竞态防护、2m 冷却与有上限指数退避重试、可选 JSON Webhook、Day 4 离线冒烟测试及 Kind + qwen4-max 实测复盘
---

# 故障归类、冷却去重、指数退避重试与 Webhook 闭环

> [!NOTE]
> 本文为 **K8s Agent 专题** 第 7 篇，对应 `k8s-diag-agent` 第四阶段（`feat/cooldown-retry` 分支，PR #3）的实现。文章拆解了 `controller.go`、`llm.go` 和新增的 `day4_smoke_test.go`，并完整复盘了在本地 `kind-cloudtask-dev` 集群对接阿里云百炼 `qwen4-max` 的真实联调日志与踩坑细节。

## 1. 承接第 6 篇：从“能跑通”到“控成本、抗抖动、可通知”

在[第 6 篇](/k8s-agent/openai-tool-calling)的 Kind 实测末尾，我们亲眼暴露出了四个工程问题：

1. **同一故障反复触发大模型**：`diag-day3` 在短短 14 秒内因状态在 `Error (exit=3)` 与 `CrashLoopBackOff` 之间来回切换，连续触发了 4 次诊断调用；
2. **上游失败只能放弃**：第 6 篇中 `c.diagnose` 报错后直接 `return nil`，因为旧版 `workqueue` 未限制最大重试次数，不敢开启重试；
3. **缺少删除监听与状态生命周期**：一旦引入内存去重表，若不处理 Pod 删除及 Watch 断联重连时的墓碑对象，状态表会持续残留；
4. **结果只打印在 stdout**：缺少对外推送告警结论的解耦出口。

第四阶段的目标，就是把这四块短板一次性补齐，并配套一条不依赖集群和真实 Token 的离线冒烟测试。

---

## 2. 第四阶段总体闭环与状态机

先看改造后的完整数据流与状态切换路径：

![k8s-diag-agent 第四阶段：故障归类、冷却去重、指数退避重试与 Webhook 闭环](/images/diag-agent-cooldown-retry.svg)

`c.states`（`sync.Map`）中每个 `key`（`namespace/name`）记录一份 `faultState{fault, mode, until}`，其中 `mode` 刻意拆成三种状态：

| `mode` | 进入条件 | 持续时间 | 是否主动再入队 | 限速器计数 | 到期后行为 |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **`"cooldown"`** | 诊断成功（或采集完成） | `2m0s` | 否（被动等新事件） | 已 `Forget` 清零 | 重置计数，开启新周期 |
| **`"retry"`** | 诊断失败且 `retries < 3` | `2s → 4s → 8s` | **是**（`AddAfter`） | 保留累计（`1→2→3`） | 保留计数，继续重试 |
| **`"exhausted"`** | 诊断失败且 `retries >= 3` | `2m0s` | 否（被动等新事件） | 已 `Forget` 清零 | 重置计数，开启新周期 |

> [!TIP]
> **区分两个术语**：重试期间 `2s → 4s → 8s` 的等待叫**指数退避（backoff）**，用于抗短暂抖动；成功或重试耗尽后的 `2m0s` 静默期叫**冷却（cooldown）**，前者省 Token 降噪，后者做小型熔断保护上游。虽然 `"cooldown"` 和 `"exhausted"` 共用 `finishFault`，但保留不同的 `mode` 能让 `diagnosis skipped` 日志一眼区分“已经诊断好了”和“模型连挂被迫歇着”。

---

## 3. 故障归类与故障指纹：防止状态跳变穿透去重

在 Kubernetes 中，**底层根因与某一瞬间的 Pod 状态并非一一对应**。以 `abnormalReason(pod)` 为例，同一故障会周期性在多个状态间横跳：

- **镜像拉取失败**：`ErrImagePull` ↔ `ImagePullBackOff`
- **进程启动即崩溃**：`Terminated (exit!=0)` ↔ `CrashLoopBackOff`
- **内存超限**：`State.Terminated(OOMKilled)` ↔ `CrashLoopBackOff`（此时需回看 `LastTerminationState.Terminated.Reason`）↔ `LastTerminationState(OOMKilled && !Ready)`

如果去重只用 `uid + reason`，状态一跳变就会被误判成“新故障”。因此本次把 `abnormalReason` 的返回值升级为 `(reason, container, group string)`：

```go
case "CrashLoopBackOff":
	last := status.LastTerminationState.Terminated
	if last != nil && last.Reason == "OOMKilled" {
		return status.Name + ": OOMKilled", status.Name, "OOMKilled"
	} else {
		return status.Name + ": " + waiting.Reason, status.Name, "ContainerCrash"
	}
case "ImagePullBackOff", "ErrImagePull":
	return status.Name + ": " + waiting.Reason, status.Name, "ImagePull"
case "CreateContainerConfigError",
	"CreateContainerError",
	"RunContainerError",
	"InvalidImageName":
	return status.Name + ": " + waiting.Reason, status.Name, waiting.Reason
```

同时用匿名嵌入结构体定义故障指纹：

```go
type fault struct {
	uid       types.UID
	container string
	group     string
}

type faultState struct {
	fault           // 这个 key 最近处理的故障指纹
	mode  string    // cooldown / retry / exhausted
	until time.Time // 冷却或退避结束时间
}
```

### 工程权衡：为什么只合并这三组？
- `ImagePull` 和 `OOMKilled` 的归类非常确定；其余如 `CreateContainerConfigError`、`Unschedulable`、`PodFailed` 状态相对稳定，各自独立成组即可。
- `CrashLoopBackOff` 与非零退出码合并为 `"ContainerCrash"` 是**务实的工程折中**：如果某容器在 2 分钟内先因连不上 DB（`exit=1`）崩溃，修复后又因缺环境变量（`exit=2`）崩溃，第二次会被冷却跳过。但相比因状态跳变持续烧 Token，配合 2 分钟短冷却期是更合理的平衡。

---

## 4. 删除监听、墓碑对象与并发串行化

为了在 Pod 删除时回收 `c.states` 与限速器计数，本次补上了 `DeleteFunc: c.enqueue`，并将 `enqueue` 中的 Key 提取函数替换为：

```go
func (c *Controller) enqueue(obj interface{}) {
	key, err := cache.DeletionHandlingMetaNamespaceKeyFunc(obj)
	if err != nil {
		slog.Error("generate pod key failed", "error", err)
		return
	}
	c.queue.Add(key)
}
```

### 4.1 为什么要换用 `DeletionHandlingMetaNamespaceKeyFunc`？

在 `client-go` 中，正常 Watch 在线删除时 `DeleteFunc` 收到的是删除前最后一刻的 `*corev1.Pod`。但如果 **Watch 断联期间 Pod 发生变更并被删除**，重连后重新 `List` 时，`DeltaFIFO.Replace()` 会对比新 `List` 与本地缓存，发现消失的 `key` 后只能取出断联前的旧快照，包装成墓碑对象 `cache.DeletedFinalStateUnknown{Key, Obj}` 传递给 `DeleteFunc`。

- 原来的 `MetaNamespaceKeyFunc` 只认 `ExplicitKey` 或实现了 `metav1.Object`（带有 `ObjectMeta`）的对象；直接传入 `DeletedFinalStateUnknown` 会触发 `object has no meta` 报错，导致删除事件被直接丢弃、状态永久残留。
- `DeletionHandlingMetaNamespaceKeyFunc` 会先判断是否为 `DeletedFinalStateUnknown`，命中后**直接返回 `d.Key`**（比解包 `d.Obj` 更稳妥，因为极端情况下 `d.Obj` 可能为 `nil`，而 `d.Key` 始终有值）。

> [!NOTE]
> `cache.DeletedFinalStateUnknown` **只会出现在 `DeleteFunc` 回调的参数里**，不会存进 `Indexer`。从 `c.indexer.GetByKey(key)` 读取已删除的 Pod 时，返回的直接是 `exists == false`。

### 4.2 常见易混点：怎么识别墓碑对象？需要旧对象 `d.Obj` 吗？

初学 `client-go` 时很容易把“墓碑对象”和 `exists == false` 混在一起，这里拆成三个具体问题一次理清：

1. **怎么判断一个对象是不是墓碑对象？**  
   “墓碑对象（Tombstone）”就是 `cache.DeletedFinalStateUnknown` 的俗称。`client-go` 在 Watch 断联重连、重新全量 `List` 时对「旧缓存 `key`」和「新 `List` `key`」做差集，发现消失的对象后才专门构造这个类型传给 `DeleteFunc`。  
   因此你的代码里不用自己写判断逻辑——`DeletionHandlingMetaNamespaceKeyFunc` 内部直接用 Go 的**值类型断言**（注意不带 `*`）识别它：
   ```go
   func DeletionHandlingMetaNamespaceKeyFunc(obj interface{}) (string, error) {
   	if d, ok := obj.(DeletedFinalStateUnknown); ok {
   		return d.Key, nil
   	}
   	return MetaNamespaceKeyFunc(obj)
   }
   ```
   当 `ok == true` 时，`obj` 盒子里的真实类型就是 `DeletedFinalStateUnknown`（墓碑对象），直接取 `d.Key`。

2. **`exists == false` 就代表收到了墓碑对象吗？**  
   **不是。** 这是两个不同阶段的概念：`enqueue(obj)` 只负责提取 `key` 入队，并不查 `Indexer`；`exists == false` 是后面 Worker 在 `syncPod` 中调用 `c.indexer.GetByKey(key)` 才得到的查询结果。

   | `enqueue(obj)` 的入参来源 | `enqueue` 怎么提取 `key` | 之后 Worker 在 `syncPod` 查 `Indexer` |
   | :--- | :--- | :--- |
   | 正常在线删除：`*corev1.Pod` | 走 `MetaNamespaceKeyFunc` 读 `Namespace/Name` | `exists == false` → `clearState(key)` |
   | 断联重连删除：**墓碑对象** `DeletedFinalStateUnknown` | 断言命中，直接读 `d.Key` | `exists == false` → `clearState(key)` |
   | 更新事件排队期间 Pod 刚好被删：`*corev1.Pod` | 走 `MetaNamespaceKeyFunc` 读 `Namespace/Name` | `exists == false` → `clearState(key)` |

   简单记：**墓碑对象是入口问题**（保证 `enqueue` 不报错丢事件），**`exists == false` 是出口问题**（保证缓存没了就统一清理状态）。

3. **需要解包里面的旧对象 `d.Obj` 吗？**  
   **在本项目里不需要。** `c.states` 表的键和 `c.queue.Forget(key)` 的参数都是字符串 `key`（`namespace/name`），只要知道“谁被删了”，直接读 `d.Key` 最简单也最安全。  
   只有当删除回调必须读取 Pod 具体字段时——比如去重表改用 `pod.UID` 当键，或者要读取 `PodIP` / `Annotations` 去清理负载均衡、云盘等外部资源——才需要解包 `d.Obj`（并且必须防范 `d.Obj` 可能过时或为 `nil`）。

### 4.3 为什么 Pod 都删了，`DeleteFunc` 还要把 `key` 入队？

假设 Worker 1 正在为 `default/web-1` 跑 `c.diagnose`（耗时 10 秒），第 3 秒时用户执行了 `kubectl delete pod web-1`：
- **错误做法（回调里直接删 `states`）**：第 3 秒删了个空（诊断还没结束、还没写入），第 10 秒 Worker 诊断完成又执行 `c.states.Store("default/web-1", ...)`，导致**已删除 Pod 的记录被重新写回表里、永远残留**。
- **正确做法（统一 `c.enqueue(obj)`）**：利用 `workqueue` 对同一个 `key` 的串行化机制，第 3 秒的删除事件只会把 `key` 标为 `dirty`；等第 10 秒 Worker 写完并执行 `defer c.queue.Done(key)` 后，`key` 会立刻重新入队，命中 `!exists` 后调用 `c.clearState(key)` 一次性清理干净。

---

## 5. 本地状态表与 2 分钟冷却期

在 `syncPod` 中，过滤与冷却门禁按如下顺序执行：

1. **删除清理**：`!exists` 或 `pod.DeletionTimestamp != nil` 时直接 `c.clearState(key)` 并返回（同时调用 `c.queue.Forget(key)` 与 `c.states.LoadAndDelete(key)`）。
2. **同名重建隔离**：加载 `previous` 后若发现 `previous.uid != pod.UID`（如 `StatefulSet` 重建同名 Pod），立刻 `c.clearState(key)` 并重置 `previous`，绝不让新实例继承旧实例的冷却或重试记录。
3. **无异常不急着清未到期状态**：
   ```go
   reason, container, group := abnormalReason(pod)
   if reason == "" {
   	// 冷却或退避未结束时暂不清理（防止短暂恢复又崩穿透）；到期后再回收。
   	if previous.mode != "" && !now.Before(previous.until) {
   		c.clearState(key)
   	}
   	return
   }
   ```
4. **命中冷却/退避直接跳过**：若 `previous.fault == current && now.Before(previous.until)`，记录 `diagnosis skipped`（包含 `mode` 与 `remaining`）后直接返回。
5. **从完成时间起算冷却**：`finishFault` 在采集或诊断**完成之后**才记录 `until = time.Now().Add(cooldownPeriod)`，避免单次最长 `45s` 的诊断耗时吃掉冷却窗口。

> [!TIP]
> **关于 Trade-off 的准确认识**：`states` 每条记录仅百余字节，配合删除与到期清理，**内存开销其实极小**。真正的工程代价在于：**略微降低了冷却期内同类别新故障的灵敏度**，以及**单机内存状态重启即清空**（若将来多副本高可用部署，需配合 Leader Election 或外置状态存储）。

---

## 6. 有上限的指数退避重试

旧版 `processNextItem` 在 `syncPod` 返回 `nil` 后会自动调 `c.queue.Forget(key)`。如果现在 `retryFault` 刚刚把失败计数加 `1`，回到 `processNextItem` 就被 `Forget` 清零，重试上限就会彻底失效。

因此本次重构把状态迁移权全部收归 `syncPod`，`processNextItem` 精简为只管取任务、标记完成和感知退出信号：

```go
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

	c.syncPod(ctx, key, workerID)
	return ctx.Err() == nil
}
```

### 6.1 限速器拆解：`When` + `AddAfter`
控制器显式创建 `NewTypedItemExponentialFailureRateLimiter[string](2*time.Second, 8*time.Second)` 并同时保存 `c.limiter` 与 `c.queue`（**同一个实例**）：

```go
delay := c.limiter.When(key)

c.states.Store(key, faultState{
	fault: current,
	mode:  "retry",
	until: time.Now().Add(delay),
})

// 等价于展开 AddRateLimited 内部的两步（When + AddAfter）
c.queue.AddAfter(key, delay)
```

在 `client-go` 源码中，`AddRateLimited` 本身就是 `AddAfter(item, rateLimiter.When(item))`。手动拆开是为了只调用一次 `When(key)` 就拿到精确的 `delay` 写入 `states.until`，确保退避等待期内到达的新 Update 事件也能被 `now.Before(previous.until)` 拦截；同时当前 Worker 立刻通过 `Done(key)` 释放，**不会原地 `sleep` 阻塞其他 Pod**。

### 6.2 两个容易踩坑的关键守卫
1. **重置计数的条件**：
   ```go
   // 只有新故障或之前不是重试模式（即冷却结束），才重置计数。
   if previous.fault != current || previous.mode != "retry" {
   	c.queue.Forget(key)
   	c.states.Delete(key)
   }
   ```
   若无条件 `Forget`，重试定时器到期进来就会清零计数，变成无限重试。
2. **区分“进程退出”与“单次诊断超时”**：
   `diagnose` 内部有独立的 `45s` 子 `context`。单次超时时父 `ctx.Err()` 仍为 `nil`，应走 `retryFault`；只有收到 `SIGINT`/`SIGTERM` 导致父 `ctx.Err() != nil` 时，才调用 `c.queue.Forget(key)` 清理计数并退出 Worker（符合 `workqueue` 契约，避免未来复用时残留脏计数）。

### 6.3 面试深挖：退避时序下的 `until`、`Done()` 与 `Forget()`

把 `Workqueue` 去重、延迟队列、限速器计数和业务防抖串在一起看，可以借助下面这个典型时序彻底理清：

| 时间 | 事件 / 执行动作 | `NumRequeues(A)` |
| :--- | :--- | :--- |
| `0s` | Worker 1 诊断 Pod A，模型返回 `503`，`limiter.When(A)` 安排 `2s` 后重试 | `1` |
| `0.5s` | Pod A 状态更新，Informer `UpdateFunc` 调用普通 `queue.Add(A)` 立即入队 | `1` |
| `0.6s` | Worker 2 通过 `Get()` 取出 Pod A，命中 `now < until`，跳过诊断并执行 `Done(A)` | `1` |
| `2s` | 原先安排的延迟重试到达，执行第二次诊断，模型再次返回 `503` | `1` |
| `2s` 后 | 第二次诊断失败，按指数退避安排 **`4s`** 后重试 | `2` |

#### 1. 已经有了限速队列，为什么还要维护 `faultState.until`？

**因为 `AddAfter()` 只能控制自己安排的延迟投递，无法阻止其他路径调用普通的 `queue.Add()`。**

控制器里同时存在**两条独立的任务入队路径**：

![两条独立入队路径汇入普通工作队列：Add 立即入队 vs AddAfter 延迟入队](/images/diag-agent-dual-enqueue.jpg)

如果没有 `faultState.until`，Worker 2 在 `0.6s` 拿到普通 `Add(A)` 投递的任务时，就会立刻再次请求大模型，直接绕过原本设计的 `2s` 退避。两个组件的职责可以用一句话概括：

> **`AddAfter` 决定什么时候再次投递任务，`faultState.until` 决定什么时候允许真正执行诊断。**

#### 2. `0.6s` 跳过诊断后，为什么必须执行 `Done(A)`？

假设 Worker 2 在 `0.6s` 直接 `return`，却忘了执行 `Done(A)`：

- **此时内部状态**：`queue` 为空、`dirty` 为空，但 **`processing` 集合里还躺着 `A`**。
- **到了第 `2s`**：延迟队列到期执行 `Add(A)`。由于 `A` 仍在 `processing` 中，`Workqueue` 只会把 `A` 记入 `dirty`，**不会放入普通队列**：

| 数据结构 | `0.6s` 漏调 `Done(A)` 后 | `2s` 延迟重试到达后 |
| :--- | :--- | :--- |
| `queue` | 空 | 空 |
| `dirty` | 空 | `A` |
| `processing` | `A` | `A` |

而 Worker 2 早已退出本次处理，再也没有人负责调用对应的 `Done(A)`。最终结果是 **`A` 在当前控制器进程内永久卡死**，后续即使 Pod A 再更新一万次也无法被消费。这就是为什么必须在 `Get()` 成功后立刻写下：

```go
defer c.queue.Done(key)
```

#### 3. 为什么绝对不能在 `0.6s` 执行 `Forget(A)`？

限速器的失败计数只能在**诊断成功**、**达到最大重试次数（进入 `exhausted`）**或**对象删除 / 更换新故障 / 进程退出**时清零。

如果在 `0.6s` 跳过任务时误调用了 `Forget(A)`，`NumRequeues(A)` 会从 `1` 被归零；到了 `2s` 第二次失败时，`delay` 会退回最初的 `2s` 而不是指数递增到 `4s`。**长期运行下，只要 Pod 更新频繁且模型持续报错，每次重试都会被不断清零，导致永远无法触达 `maxRetries`，退化成无限重试并持续高频打爆上游大模型。**

---

## 7. 可选通用 JSON Webhook：诊断与通知解耦

第四阶段新增了环境变量 `DIAG_WEBHOOK_URL`，并在 `newController` 启动期做校验（留空则关闭）：
- **与 `OPENAI_BASE_URL` 校验的一处刻意差异**：这里**允许 `RawQuery`**，因为钉钉/飞书/企业微信等常见 Webhook 地址本身就带 `?access_token=...` 查询参数。
- **排空响应体复用长连接**：`defer resp.Body.Close()` 前执行 `_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))`，让 Go 的 `http.Transport` 能够正常复用连接。
- **载荷补充 `group` 字段**：发送通用 JSON（`namespace`、`pod`、`uid`、`container`、`group`、`reason`、`root_cause`、`evidence`、`next_check`、`timestamp`），方便下游按故障类别聚合。
- **失败绝不触发诊断重试**：`sendWebhook` 在 `c.finishFault(key, current, "cooldown")` **之后**调用，且失败仅记录 `slog.Error`——大模型诊断已经成功，绝不能因为通知接口抖动而重跑诊断、重复烧 Token。

---

## 8. 离线冒烟测试（`day4_smoke_test.go`）

为了在不依赖真实集群、不花模型额度的情况下快速回归主链路，新增了 `TestDay4Smoke`：
- 用 `httptest.NewServer` 模拟大模型（前 4 次返回 `503`，第 5 次返回 `pod_summary` 工具调用，第 6 次返回最终 JSON），配合 `atomic.Int32` 统计请求次数；
- 用纯内存 `cache.NewIndexer` 代替 Informer，通过手动调用 `c.processNextItem(ctx, 1)` 做到“一步一断言”；
- 用 `context.AfterFunc(ctx, c.queue.ShutDown)` 作为 30 秒防卡死保险丝。

单次运行约 14 秒（`2s + 4s + 8s` 原生延迟队列等待），一次覆盖 7 个场景：
1. 首次失败调度 `retry=1`（`requests=1, NumRequeues=1`）；
2. 退避期立即 `enqueue` 不绕过等待、不清零计数；
3. 跑满 3 次重试（累计 4 次 HTTP 请求），耗尽后计数归零；
4. `exhausted` 冷却期内拦截新更新；
5. 同名重建（`uid-001` → `uid-002`）立即跑通完整 Tool Calling 闭环并进入 `cooldown`；
6. `Error (exit=3)` 切换为 `CrashLoopBackOff` 仍被 `group=ContainerCrash` 拦住；
7. 投递 `DeletedFinalStateUnknown` 墓碑对象后，`c.states` 记录被彻底清理。

*(注：`go vet ./...`、`go build -o k8s-diag-agent.exe .` 与 `go test -v -run TestDay4Smoke ./...` 均可离线验证。)*

---

## 9. 真实集群联调与踩坑复盘（`kind-cloudtask-dev` + `qwen4-max`）

### 9.1 模型切换与 `llm.go` 兼容调整

本阶段真实联调先后切换了几个模型端点，顺手踩了不少真实世界的坑：
- **Gemini 项目免费层受限（`HTTP 403`）**：原项目提示需升级 Billing 结算才能调用；反而意外在真实集群里提前验通了 `2s → 4s → 8s` 多 Worker 接力重试与 `exhausted` 冷却。
- **GitHub Models 已下线**：`models.github.ai` 于 2026 年 7 月 30 日正式停用，返回非 JSON 文本导致 `decode chat response: invalid character 'O' looking for beginning of value`；ChatGPT Plus 订阅则与 OpenAI API 平台计费独立。
- **最终接入阿里云百炼 `qwen4-max`**：`qwen4-max` 默认开启深度思考模式，而百炼文档明确规定思考模式下**不支持 `tool_choice: "required"`**（会返回 `400`），且当前 `message` 结构体未保存 `reasoning_content`。因此在 `llm.go` 的请求体中补充了一行：
  ```go
  payload := map[string]any{
  	"model":           l.model,
  	"messages":        history,
  	"enable_thinking": false,
  }
  ```

### 9.2 `qwen4-max` + 本地 Webhook 全链路实测日志

在本机 `127.0.0.1:18080` 起一个 Python 轻量 HTTP 服务接收 Webhook，在 `kind-cloudtask-dev` 部署 `diag-crash-test`（`busybox:1.36`，输出 `boom` 后 `exit 3`），捕获到以下真实日志（已脱敏）：

```text
time=2026-12-19T21:03:12.096+08:00 level=INFO msg="tool calling enabled" model=qwen4-max timeout=45s
time=2026-12-19T21:03:12.096+08:00 level=INFO msg="diagnosis policy" cooldown=2m0s max_retries=3 retry_base=2s retry_max=8s webhook_enabled=true

# —— 1. 首轮诊断：qwen4-max 偶发返回 Markdown 代码围栏，真实触发自动重试 ——
time=2026-12-19T21:04:19.190+08:00 level=WARN msg="abnormal pod detected" worker=1 key=cloudtask-dev/diag-crash-test uid=880dd136-32f3-4703-a28f-f04d3e4c1a33 phase=Running reason="diag-crash-test: Error (exit=3)" container=diag-crash-test group=ContainerCrash
time=2026-12-19T21:04:40.616+08:00 level=WARN msg="diagnosis retry scheduled" ... retry=1 delay=2s error="decode diagnosis: invalid character '`' looking for beginning of value"
time=2026-12-19T21:04:40.618+08:00 level=INFO msg="diagnosis skipped" worker=1 ... mode=retry remaining=2s

# —— 2. 2s 后 worker=2 接手重试成功：pod_logs 超时时诚实输出“根因未确认” + Webhook 投递 ——
time=2026-12-19T21:04:42.617+08:00 level=WARN msg="abnormal pod detected" worker=2 ... group=ContainerCrash
time=2026-12-19T21:04:49.290+08:00 level=INFO msg="tool result" ... round=1 tool=pod_logs ok=false bytes=142
time=2026-12-19T21:05:08.727+08:00 level=INFO msg="diagnosis complete" worker=2 ... root_cause="根因未确认。容器 diag-crash-test（busybox:1.36）反复以 exitCode=3 退出并进入 CrashLoopBackOff，但三次日志请求均因 API Server context deadline exceeded 失败..." cooldown=2m0s
time=2026-12-19T21:05:08.729+08:00 level=INFO msg="webhook delivered" key=cloudtask-dev/diag-crash-test

# —— 3. 2m 冷却期内：Error ↔ CrashLoopBackOff 连续跳变 5 次全部被拦住 ——
time=2026-12-19T21:05:08.729+08:00 level=INFO msg="diagnosis skipped" worker=2 ... reason="diag-crash-test: Error (exit=3)" mode=cooldown remaining=1m59.998s
time=2026-12-19T21:05:16.680+08:00 level=INFO msg="diagnosis skipped" worker=1 ... reason="diag-crash-test: CrashLoopBackOff" mode=cooldown remaining=1m52.047s
time=2026-12-19T21:05:32.010+08:00 level=INFO msg="diagnosis skipped" worker=2 ... reason="diag-crash-test: Error (exit=3)" mode=cooldown remaining=1m36.718s
time=2026-12-19T21:06:06.451+08:00 level=INFO msg="diagnosis skipped" worker=1 ... reason="diag-crash-test: CrashLoopBackOff" mode=cooldown remaining=1m2.277s
time=2026-12-19T21:06:07.331+08:00 level=INFO msg="diagnosis skipped" worker=2 ... reason="diag-crash-test: Error (exit=3)" mode=cooldown remaining=1m1.396s

# —— 4. 2m 冷却到期后开启第 2 轮：pod_logs 成功拿到 'boom'，再次推送 Webhook ——
time=2026-12-19T21:07:18.249+08:00 level=WARN msg="abnormal pod detected" worker=1 ... reason="diag-crash-test: CrashLoopBackOff" group=ContainerCrash
time=2026-12-19T21:07:21.400+08:00 level=INFO msg="tool result" ... round=1 tool=pod_logs ok=true bytes=36
time=2026-12-19T21:07:31.274+08:00 level=INFO msg="diagnosis complete" worker=1 ... root_cause="容器 diag-crash-test 反复以退出码 3（reason=Error）终止，进入 CrashLoopBackOff。上一实例日志仅输出 'boom' 后即退出..." cooldown=2m0s
time=2026-12-19T21:07:31.276+08:00 level=INFO msg="webhook delivered" key=cloudtask-dev/diag-crash-test
```

### 9.3 联调中意外捕获的一个真实边界现象

> [!WARNING]
> 在前面测试 `models.github.ai` 连续失败时，`20:15:33.038`（恰好是第 3 次重试 `8s` 到期的那一毫秒），`diag-crash-test` 刚好处于容器重启间隙的短暂 `Running` 状态（`abnormalReason` 返回 `""`）。此时 `!now.Before(previous.until)` 成立，触发了 `clearState(key)` 并顺手清掉了累计的 3 次重试计数，导致 1 秒后再次崩溃时重开了一轮 `1 + 3` 次尝试。后续可以考虑为 `retry` 到期时的短暂恢复增加一个宽限期再清理。

---

## 10. 当前边界与下一步计划

第四阶段已经把单实例控制器的可靠性、防抖与通知闭环完整跑通，后续还有几项清晰的演进方向：

- [ ] **剥离模型 Markdown 代码围栏与响应体诊断日志**：在 `llm.go` 解析 `diagnosis` JSON 前兼容去掉首尾 ```` ```json ... ``` ````，并在 `decode chat response` 错误里附带截断后的响应体原文（`clipText`），提升排查效率。
- [ ] **区分可重试与不可重试错误**：目前 `HTTP 403`（权限/计费错误）仍会重试满 `1 + 3` 次，后续可只对超时、网络错误、`429` 和 `5xx` 触发指数退避，确定性错误（`400/401/403/404`）直接进入 `exhausted` 冷却。
- [ ] **拆分成功冷却与耗尽熔断时长**：如成功冷却设为 `5m~15m`，重试耗尽熔断设为 `1m~2m`，并处理 `retry` 到期恰好撞上短暂恢复的边界。
- [ ] **多副本与可观测性增强**：引入 `Leader Election`（或外置状态存储）、`enable_thinking` 环境变量开关（解耦不同兼容服务商），以及同步更新项目 `README.md` 与 `pod_logs` 超时调优。
