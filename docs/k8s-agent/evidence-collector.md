---
title: 诊断现场采集：Pod Summary、Events 与末尾 Logs
description: K8s Agent 第 5 篇：将异常检测控制器升级为自动化取证流水线，拆解 podSummary 缓存提取、podEvents 按 UID 分页与内存保护、podLogs 16KB 滑动窗口保尾截头设计，以及 Kind 集群 CrashLoopBackOff 实测日志复盘
---

# 诊断现场采集：Pod Summary、Events 与末尾 Logs

> [!NOTE]
> 本文为 **K8s Agent 专题** 第 5 篇，对应 `k8s-diag-agent` 第二阶段（`feat/evidence-collector` 分支）的实现。文章拆解了 `controller.go` 改造与新增的 `collector.go` 现场证据采集模块，并结合本地 Kind 集群实测的 `CrashLoopBackOff` 日志完成一次完整的排障复盘。

## 1. 承接第 4 篇：为什么只告警 `abnormalReason` 还不够？

在[第 4 篇](/k8s-agent/informer-workqueue)中，我们完成了基于 `Informer + Workqueue + Worker Pool` 的异常检测控制器 MVP，能够在 Pod 出现问题时快速打印一行告警：

```text
level=WARN msg="abnormal pod detected" worker=1 key=cloudtask-dev/diag-day2 ... reason="diag-day2: Error (exit=3)"
```

但在真实排障时，只知道“哪个 Pod 出了什么表面状态”依然远远不够。人工拿到告警后，通常还是得立刻敲三类命令收集上下文：
1. `kubectl get pod -o yaml` / `kubectl describe pod`：看 Pod 基本信息、Conditions、镜像配置、资源 Limit 以及容器的 `state` 与 `lastState`；
2. `kubectl get events --field-selector involvedObject.uid=...`：看调度、拉镜像、健康检查、BackOff 等事件时间线；
3. `kubectl logs --tail=100 --timestamps`（必要时加 `--previous`）：看应用进程崩溃前的标准输出与报错堆栈。

第二阶段的目标，就是把这三类人工取证动作沉淀为 `collector.go` 中的自动化证据采集流水线。为了把故障容器定位交给采集器，`controller.go` 只做了两处精简而关键的改造：
- 在 `Controller` 结构体中注入 `client kubernetes.Interface`，供按需查询 API Server 使用；
- 将 `abnormalReason(pod)` 的返回值从 `string` 扩展为 `(reason, container string)`——容器级异常（`Waiting`、`Terminated`、`LastTerminationState`）会带出具体故障容器名，而 `Unschedulable`、`PodFailed` 等 Pod 级异常则返回空容器名 `""`，随后在 `syncPod` 中触发 `c.collectEvidence(ctx, pod, container)`。

---

## 2. 总体设计：本地缓存 + 按需请求的采集流水线

在采集手段的选择上，并非所有数据都适合做成常驻 Informer Watch：

![k8s-diag-agent 第二阶段：Pod 异常诊断证据采集流水线](/images/diag-agent-collector.svg)

这套流水线做了两层关键取舍：
1. **本地缓存与按需查询分离**：`podSummary` 只从本地 `Indexer` 缓存中的 `*corev1.Pod` 抽取状态，**不产生任何 API 请求**；而数量多、体积大的 `Events` 与 `Logs` 不建全量 Watch 缓存，只在确认 Pod 异常时才通过 `Clientset` 按需实时拉取，并统一套上 `collectTimeout = 5s` 超时控制。
2. **串行弱依赖编排（`collectEvidence`）**：
   - 先打印 `podSummary(pod)`（纯内存提取，最快最稳）；
   - 再调用 `c.podEvents(ctx, pod)`，即便 API Server 查询超时或失败，也只记录一条 `slog.Warn` 而**不中断后续日志采集**；
   - 若 `container == ""`（Pod 级调度/阶段异常，没有具体容器）或 `ctx.Err() != nil`（外部已取消），直接提前返回；
   - 否则先通过 `c.collectContainerLogs(ctx, pod, container, false)` 采集当前容器日志；最后遍历容器状态，**仅当 `status.RestartCount > 0 || status.LastTerminationState.Terminated != nil` 时**，才补充拉取 `previous=true` 的上一次容器日志，避免对从未重启过的容器发无效请求。

```go
// collectEvidence 串行采集三个工具的结果。
// 单项采集失败不会阻止其他证据的获取。
func (c *Controller) collectEvidence(
	ctx context.Context,
	pod *corev1.Pod,
	container string,
) {
	key := pod.Namespace + "/" + pod.Name

	slog.Info("pod summary",
		"key", key,
		"content", podSummary(pod),
	)

	events, err := c.podEvents(ctx, pod)
	if err != nil {
		slog.Warn("collect events failed", "key", key, "error", err)
	} else {
		slog.Info("pod events", "key", key, "content", events)
	}

	// 调度失败等 Pod 级异常可能没有明确的故障容器。
	if container == "" || ctx.Err() != nil {
		return
	}

	c.collectContainerLogs(ctx, pod, container, false)

	statusGroups := [][]corev1.ContainerStatus{
		pod.Status.InitContainerStatuses,
		pod.Status.ContainerStatuses,
	}
	for _, statuses := range statusGroups {
		for _, status := range statuses {
			if status.Name == container {
				if ctx.Err() == nil &&
					(status.RestartCount > 0 ||
						status.LastTerminationState.Terminated != nil) {
					c.collectContainerLogs(ctx, pod, container, true)
				}
				return
			}
		}
	}
}
```

---

## 3. `podSummary`：为什么 `Spec` 和 `Status` 都要读？

`podSummary(pod)` 从缓存的 Pod 对象中提取四段信息：`Pod 基本元数据`（`Namespace/Name`、`UID`、`ResourceVersion`、`Phase`、`NodeName`、`PodIP`、`Reason`、`Message`）、`Pod Conditions`、`Spec 容器定义` 以及 `Status 容器运行态`。

这里有两个容易被忽略的设计点：

### 3.1 `Spec` 描述期望状态，`Status` 描述实际运行状态

- **为什么不能只看 `Status` 而忽略 `Spec`？**
  `pod.Spec` 在 Pod 提交给 API Server 时就已经确定；而 `pod.Status.ContainerStatuses` 只有等调度成功、Kubelet 尝试创建容器后才会填充。如果 Pod 卡在 `Pending`（如节点资源不足、PVC 未绑定），`Status` 里可能压根没有容器记录；此时从 `pod.Spec` 依然能拿到容器声明的 `Image` 和 `Resources.Limits.Memory()`，方便判断是不是镜像 Tag 写错或内存配额申请过大。
- **为什么在 `Status` 中既看 `State` 又看 `LastTerminationState`？**
  在 YAML 中对应 `state` 与 `lastState`（Go 结构体字段名为 `LastTerminationState`，带 `json:"lastState,omitempty"` 标签）。对于频繁重启的容器，很多时候观测到的 `state` 要么是刚拉起瞬间的 `Running`，要么是 `Waiting (CrashLoopBackOff)`——根本看不出为什么崩溃；真正记录 `OOMKilled (exitCode=137)` 或 `Error (exitCode=1)` 的关键死因，就保留在 `LastTerminationState` 里。

### 3.2 用二维切片统一遍历，用 `describeContainerState` 规范输出

因为 `pod.Spec.InitContainers` 和 `pod.Spec.Containers` 类型同为 `[]corev1.Container`，`pod.Status.InitContainerStatuses` 和 `pod.Status.ContainerStatuses` 类型同为 `[]corev1.ContainerStatus`，代码分别把它们组合成二维切片 `specGroups` 和 `statusGroups`，用一套双层循环就能同时覆盖 Init 容器与常规业务容器，避免重复逻辑。

其中 `describeContainerState` 将 `corev1.ContainerState` 三个互斥指针（`Waiting`、`Running`、`Terminated`）规范化为单行文本（当三者全为空——例如容器从未终止过的 `LastTerminationState` 时返回 `"Unknown"`）：

```go
func describeContainerState(state corev1.ContainerState) string {
	switch {
	case state.Waiting != nil:
		return fmt.Sprintf("Waiting reason=%s message=%s",
			state.Waiting.Reason, state.Waiting.Message)
	case state.Running != nil:
		return fmt.Sprintf("Running startedAt=%s",
			state.Running.StartedAt.Time.Format(time.RFC3339))
	case state.Terminated != nil:
		return fmt.Sprintf("Terminated reason=%s exitCode=%d signal=%d message=%s",
			state.Terminated.Reason, state.Terminated.ExitCode,
			state.Terminated.Signal, state.Terminated.Message)
	default:
		return "Unknown"
	}
}
```

最后 `podSummary` 通过 `clipText(b.String(), maxSummaryBytes)` 将总输出限制在 `4KB` 以内。

---

## 4. `podEvents`：按 UID 精准分页与多版本时间兼容

### 4.1 为什么用 `involvedObject.uid` 而不是 `involvedObject.name`？

平时手动排障常用 `kubectl describe pod <name>` 或 `--field-selector involvedObject.name=<name>`，但代码里却专门选了 **`involvedObject.uid`**：

```go
selector := fields.Set{
	"involvedObject.kind": "Pod",
	"involvedObject.uid":  string(pod.UID),
}.AsSelector().String()
```

原因在于 **Kubernetes 的 Event 默认会保留 1 小时**：对于 `StatefulSet`（如 `postgres-0`）或固定命名的 Pod，旧实例删除重建后新旧 Pod 拥有完全相同的 `Name`。如果用 `involvedObject.name` 查询，旧 Pod 死前的报错 Event 会混入新 Pod 的诊断上下文里造成误判；而用 `pod.UID` 配合 `Events(pod.Namespace)` 限定命名空间，就能 100% 锁定当前这一个 Pod 生命周期实例（`kubectl describe pod` 底层同样也是取到 `pod.UID` 后再去关联 Events）。

### 4.2 分页剪枝 + `clear(...)` 释放底层数组内存

API Server 的 `List` 接口不保证返回 Event 的时间顺序。为了防止事件风暴时一次性拉回几千条事件撑爆内存，`podEvents` 设置了 `Limit: 100` 配合 `result.Continue` 游标分页读取，并在**每拉完一页后立刻排序并截断**：

```go
total += len(result.Items)
recent = append(recent, result.Items...)

sort.SliceStable(recent, func(i, j int) bool {
	return eventTime(recent[i]).After(eventTime(recent[j]))
})

if len(recent) > maxEvents {
	clear(recent[maxEvents:])
	recent = recent[:maxEvents]
}
```

这里有一个很细致的 Go 内存管理技巧：**缩容切片 `recent = recent[:maxEvents]` 之前先调用 `clear(recent[maxEvents:])`**。否则底层数组下标 `maxEvents` 之后的位置依然持有被淘汰 `corev1.Event` 结构体中的字符串与指针引用，在切片释放前无法被 GC 回收；加上 `clear` 将尾部元素置为零值，即使遇到上千条事件也只会占用常驻的 10~110 个元素的内存空间，同时 `total` 仍准确记录了事件总数（输出 `showing 10 of N events`）。

### 4.3 `eventTime` 与 `count` 的新旧字段兼容

Kubernetes 中 `corev1.Event` 同时承载了传统 `core/v1` Event 与新版 `events.k8s.io/v1` 映射过来的字段：
- **时间提取（`eventTime`）**：如果只读 `event.LastTimestamp`，遇到新版组件产生的 Event 会拿到零值 `0001-01-01`，导致新事件排序时被排到最后丢掉。因此 `eventTime` 按优先级依次回退：`event.Series.LastObservedTime`（系列事件最新观测时间）→ `event.LastTimestamp` → `event.EventTime` → `event.CreationTimestamp`（API 对象创建时间兜底）。
- **发生次数**：若 `event.Series != nil` 则优先取 `event.Series.Count`，否则取 `event.Count`，最小兜底为 `1`。

---

## 5. `podLogs`：16KB 滑动窗口“保尾截头”与 UTF-8 安全

`podLogs(ctx, pod, container, previous)` 底层调用 `c.client.CoreV1().Pods(pod.Namespace).GetLogs(pod.Name, &corev1.PodLogOptions{...})`，在 API 语义上对应：

```bash
kubectl logs <pod-name> -c <container-name> -n <namespace> --tail=100 --timestamps [--previous]
```

### 5.1 为什么不用 `PodLogOptions.LimitBytes`？

哪怕限制了 `TailLines = 100`，如果业务应用单行打印超长 JSON 或异常堆栈，100 行日志依然可能达到几 MB。很多人会想到直接设置 `PodLogOptions.LimitBytes`，但 **API Server 的 `LimitBytes` 是从流头部保留前 N 字节（丢掉末尾）**——而排查崩溃故障时，真正关键的报错往往恰恰在日志的**最后几行**！

因此 `podLogs` 没有使用 `LimitBytes`，而是在客户端使用 `4096` 字节固定缓冲区循环读取响应流，配合 `maxLogBytes`（`16KB`）实现了一个**只保留末尾字节的滑动窗口**：

```go
chunk := make([]byte, 4096)
tail := make([]byte, 0, maxLogBytes+len(chunk))
truncated := false

for {
	n, readErr := stream.Read(chunk)
	if n > 0 {
		tail = append(tail, chunk[:n]...)
		if extra := len(tail) - maxLogBytes; extra > 0 {
			copy(tail, tail[extra:])
			tail = tail[:maxLogBytes]
			truncated = true
		}
	}
	if readErr == io.EOF {
		break
	}
	if readErr != nil {
		return "", fmt.Errorf("read container logs: %w", readErr)
	}
}
```

如果发生过裁剪，函数会在开头贴上 `"[earlier logs truncated]\n"`（并对应前移 `len(marker)` 保证总长度仍不越界），最后通过 `strings.ToValidUTF8(string(tail), "?")` 清理残缺字节——因为按字节偏移截断时，恰好有可能把一个多字节 UTF-8 中文字符从中间劈开，`ToValidUTF8` 能保证最终文本可安全序列化与传输。

### 5.2 两类裁剪策略的对称对比

把三个采集器放在一起看，裁剪方向正好体现了数据特点的差异：

| 采集器 | 容量上限 | 裁剪函数/机制 | 保留方向 | 原因 |
| :--- | :--- | :--- | :--- | :--- |
| `podSummary` | `4KB` | `clipText` | **保头截尾** | 头部 Pod 元数据、Conditions、Spec 摘要最重要 |
| `podEvents` | `4KB`（最多 10 条） | `sort.SliceStable` + `clipText` | **保头截尾**（已按时间倒序） | 排序后头部就是最新事件 |
| `podLogs` | `16KB`（先限定末尾 100 行） | 4KB 读缓冲 + `copy` 滑动窗口 | **保尾截头** | 崩溃前最后的日志堆栈位于流末尾 |

---

## 6. Kind 集群实战演练与日志深度复盘

编译完成并启动监听 `cloudtask-dev` 命名空间：

```powershell
.\k8s-diag-agent.exe -context kind-cloudtask-dev -namespace cloudtask-dev -workers 3
```

随后创建一个故意打印数据库连接失败并立即以退出码 `3` 退出的测试 Pod，观察 `kubectl get pod -w` 的状态演进：

```powershell
kubectl run diag-day2 `
    -n cloudtask-dev `
    --image=busybox:1.36 `
    --restart=Always `
    --command -- sh -c 'echo DAY2_APPLICATION_STARTING; echo DAY2_DATABASE_CONNECTION_FAILED; exit 3'

kubectl get pod diag-day2 -n cloudtask-dev -w
```

终端观察到的 Pod 状态跃迁如下：

```text
NAME        READY   STATUS              RESTARTS      AGE
diag-day2   0/1     ContainerCreating   0             4s
diag-day2   1/1     Running             0             13s
diag-day2   0/1     Error               0             13s
diag-day2   1/1     Running             1 (1s ago)    14s
diag-day2   0/1     Error               1 (1s ago)    14s
diag-day2   0/1     CrashLoopBackOff    1 (1s ago)    15s
diag-day2   1/1     Running             2 (11s ago)   25s
diag-day2   0/1     Error               2 (12s ago)   26s
diag-day2   0/1     CrashLoopBackOff    2 (27s ago)   52s
diag-day2   1/1     Running             3 (27s ago)   52s
diag-day2   0/1     Error               3 (28s ago)   53s
```

在 40 秒内，`k8s-diag-agent` 连续捕获了 6 轮状态变更，下面精选最典型的**第 1 轮（初次失败）**、**第 2 轮（第 1 次重启后失败）**与**第 3 轮（进入 `CrashLoopBackOff`）**对照查看：

```text
# —— 第 1 轮：16:47:55.799（Worker 1，restartCount=0） ——
time=2026-12-16T16:47:55.799+08:00 level=WARN msg="abnormal pod detected" worker=1 key=cloudtask-dev/diag-day2 uid=4df78e58-8ff5-4f62-bb8b-8b90e5fe22a2 phase=Running reason="diag-day2: Error (exit=3)" container=diag-day2
time=2026-12-16T16:47:55.799+08:00 level=INFO msg="pod summary" key=cloudtask-dev/diag-day2 content="...container=diag-day2 image=busybox:1.36 memoryLimit=0\ncontainer=diag-day2 ready=false restartCount=0\n  current: Terminated reason=Error exitCode=3 signal=0 message=\n  previous: Unknown\n"
time=2026-12-16T16:47:55.809+08:00 level=INFO msg="pod events" key=cloudtask-dev/diag-day2 content="showing 6 of 6 events\n2026-12-16T08:47:55Z type=Normal reason=Created count=1 ...\n2026-12-16T08:47:55Z type=Normal reason=Started count=1 ...\n..."
time=2026-12-16T16:47:55.836+08:00 level=INFO msg="pod logs" key=cloudtask-dev/diag-day2 container=diag-day2 previous=false content="2026-12-16T08:47:55.120900388Z DAY2_APPLICATION_STARTING\n2026-12-16T08:47:55.121409616Z DAY2_DATABASE_CONNECTION_FAILED\n"

# —— 第 2 轮：16:47:56.799（Worker 2，restartCount=1，处于 Error 瞬间） ——
time=2026-12-16T16:47:56.799+08:00 level=WARN msg="abnormal pod detected" worker=2 key=cloudtask-dev/diag-day2 ... reason="diag-day2: Error (exit=3)" container=diag-day2
time=2026-12-16T16:47:56.805+08:00 level=INFO msg="pod events" key=cloudtask-dev/diag-day2 content="showing 7 of 7 events\n2026-12-16T08:47:56Z type=Normal reason=Created count=2 ...\n2026-12-16T08:47:56Z type=Normal reason=Started count=2 ...\n2026-12-16T08:47:56Z type=Warning reason=BackOff count=1 ...\n..."
time=2026-12-16T16:47:56.814+08:00 level=INFO msg="pod logs" key=cloudtask-dev/diag-day2 container=diag-day2 previous=false content="2026-12-16T08:47:56.163943391Z DAY2_APPLICATION_STARTING\n2026-12-16T08:47:56.164283610Z DAY2_DATABASE_CONNECTION_FAILED\n"
time=2026-12-16T16:47:56.823+08:00 level=INFO msg="pod logs" key=cloudtask-dev/diag-day2 container=diag-day2 previous=true content="unable to retrieve container logs for containerd://7025576ff691508b802ac906442224765f8582b08b4d0e96fa0ede2209cad899"

# —— 第 3 轮：16:47:57.810（Worker 1，restartCount=1，进入 CrashLoopBackOff） ——
time=2026-12-16T16:47:57.810+08:00 level=WARN msg="abnormal pod detected" worker=1 key=cloudtask-dev/diag-day2 ... reason="diag-day2: CrashLoopBackOff" container=diag-day2
time=2026-12-16T16:47:57.810+08:00 level=INFO msg="pod summary" key=cloudtask-dev/diag-day2 content="...container=diag-day2 ready=false restartCount=1\n  current: Waiting reason=CrashLoopBackOff message=back-off 10s restarting failed container=diag-day2 ...\n  previous: Terminated reason=Error exitCode=3 signal=0 message=\n"
time=2026-12-16T16:47:57.818+08:00 level=INFO msg="pod logs" key=cloudtask-dev/diag-day2 container=diag-day2 previous=false content="2026-12-16T08:47:56.163943391Z DAY2_APPLICATION_STARTING\n2026-12-16T08:47:56.164283610Z DAY2_DATABASE_CONNECTION_FAILED\n"
time=2026-12-16T16:47:57.822+08:00 level=INFO msg="pod logs" key=cloudtask-dev/diag-day2 container=diag-day2 previous=true content="2026-12-16T08:47:56.163943391Z DAY2_APPLICATION_STARTING\n2026-12-16T08:47:56.164283610Z DAY2_DATABASE_CONNECTION_FAILED\n"
```

把这 6 轮完整日志串联对照，能直接验证出四个非常有价值的运行细节：

1. **外层与内层日志的时区差**：`slog` 输出的 `time=` 是本地东八区（`+08:00`），而 `pod events` 和 `pod logs` 的内容时间被格式化为了 UTC（`Z`）——所以 `16:47:55` 精确对应事件与日志中的 `08:47:55Z`。
2. **Kubelet 的指数退避节奏**：第 1 次失败（`16:47:55`）后，第 2 次在 1 秒后立即重启（`16:47:56`）；连续失败后进入第 3 轮 `CrashLoopBackOff`（`message=back-off 10s`），约 10 秒后拉起第 3 次（`16:48:08` 报 `restartCount=2`）；再次进入 `CrashLoopBackOff` 时退避窗口翻倍成 `back-off 20s`（`16:48:34`），`16:48:35` 触发第 4 次退出（`restartCount=3`）。
3. **为什么 `Error` 瞬间 `previous=true` 取不到日志，而 1 秒后 `CrashLoopBackOff` 时却又取到了？**
   - 第 2 轮处于 `Error`（`current: Terminated`）瞬间：第 2 个容器实例刚死掉，占着当前容器的位置，`previous=false` 查到的正是这第 2 个实例（`08:47:56.163Z`）；而 `previous=true` 指向的是更早的第 1 个旧 `containerd://702557...` 实例，此时旧容器/日志已被清理轮转，kubelet 在响应流中返回了 `unable to retrieve container logs`。
   - 1 秒后第 3 轮进入 `CrashLoopBackOff`（`current: Waiting`）：还没有新的第 3 个容器创建出来，此时 kubelet 对当前容器和上一个容器的日志查询都会落回最新死掉的那个实例，因此 `previous=false` 与 `previous=true` 打出了相同的 `08:47:56.163Z` 日志。
4. **多 Worker 并发下同一 Pod 的顺序保证**：第 1、3、5 轮由 `worker=1` 处理，第 2、4、6 轮由 `worker=2` 处理，但 `pod summary` 中的 `resourceVersion` 严格按 `469169 → 469175 → 469178 → 469202 → 469242 → 469250` 单调递增，印证了 `workqueue` 对同一个 Key 在并发下的互斥串行调度。

---

## 7. 当前边界与下一步计划

第二阶段已经把“发现异常 → 自动取证”的闭环打通，日志中已经具备了诊断一个故障 Pod 所需的全部核心线索（镜像配置、退出码 `exitCode=3`、事件序列 `BackOff` 以及关键业务日志 `DAY2_DATABASE_CONNECTION_FAILED`）。下一阶段可以顺着以下方向继续演进：

- [ ] **状态指纹去重与恢复通知**：目前每次 `ResourceVersion` 变化（如 `Error` 与 `CrashLoopBackOff` 之间反复切换，或 `BackOff` 事件数增加）都会重新跑一遍完整采集；后续可以在 `Controller` 中按 `uid` 缓存状态指纹，避免同一持续性故障高频重复拉取 Logs/Events。
- [ ] **证据对象化与 LLM 诊断接入**：将 `podSummary`、`podEvents`、`podLogs` 的输出从纯 `slog` 日志升级为结构化的 `Evidence` 上下文对象，交给大模型或规则引擎自动输出根因分析与修复建议。
