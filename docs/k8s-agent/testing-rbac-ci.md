---
title: 自动化测试、集群内认证、最小 RBAC 与容器化 CI 闭环
description: K8s Agent 第 8 篇：拆解 delayingQueue 早期唤醒吞重试 Bug 修复、controller_test/llm_test 确定性测试与 testing/synctest、InClusterConfig 认证与最小只读 RBAC 独立鉴权原理、多阶段 scratch 镜像、GitHub Actions CI 及本地 WSL2 网络踩坑复盘
---

# 自动化测试、集群内认证、最小 RBAC 与容器化 CI 闭环

> [!NOTE]
> 本文为 **K8s Agent 专题** 第 8 篇，对应 `k8s-diag-agent` 第五阶段（`feat/testing-cloud-native` 分支，提交 `49d67d7`）。文章围绕“可测试、可认证、最小授权、可容器化交付”四个工程目标展开，拆解 `controller.go`、`controller_test.go`、`llm_test.go`、`main.go`、`deploy/agent.yaml`、`Dockerfile` 和 `.github/workflows/ci.yaml`，并如实记录本阶段的排障过程与**尚未完成的真实集群部署验证**。

## 1. 承接第 7 篇：从“本地跑通”走向“云原生工程交付”

前四阶段已经在本地 `kind-cloudtask-dev` 集群跑通了完整的事件监听、证据采集、Tool Calling 推理、故障去重、指数退避重试与 Webhook 通知，但距离真正的云原生工程交付还差四块拼图：

1. **核心状态机缺少确定性单测**：第 7 篇只有一条依赖真实等待 `2s + 4s + 8s` 的离线冒烟测试（`TestDay4Smoke`），还漏掉了隐藏在 `client-go` 延迟队列里的并发去重竞态；
2. **仅支持外部 `kubeconfig`**：程序跑在集群内部 Pod 里时，需要通过 `ServiceAccount` 自动认证，而不是把 `kubeconfig` 塞进容器；
3. **缺少最小只读 RBAC 与安全部署清单**：没有声明 `ServiceAccount`、`Role`、`RoleBinding` 和加固后的 `Deployment`；
4. **缺少容器镜像与 CI 门禁**：依赖手工 `go build`，没有多阶段精简镜像，也没有覆盖竞态检测、依赖校验和非 root 镜像检查的流水线。

---

## 2. 第五阶段全景图

![k8s-diag-agent 第五阶段：自动化测试、容器化 CI 与集群内 RBAC 交付](/images/diag-agent-cloud-native.svg)

---

## 3. 隐藏竞态 Bug 修复：`delayingQueue` 按 Key 去重吞掉新重试

在审查 `controller.go` 的重试路径时，发现了一个极隐蔽但真实存在的时序 Bug：**同一个 `namespace/name` Key 的两次延迟重试会相互吞掉。**

### 3.1 为什么会发生？（对照 `client-go@v0.32.13` 源码）

项目中队列的类型是 `workqueue.TypedRateLimitingInterface[string]`，Key 由 `DeletionHandlingMetaNamespaceKeyFunc` 生成（仅含 `namespace/name`，**不含 UID**）。与此同时，`clearState` 里调用的 `c.queue.Forget(key)` 只清零限速器（`limiter`）的失败计数，**并不会取消已经躺在 `delayingQueue` 等待堆中的旧 `AddAfter` 任务**。

查看 `k8s.io/client-go@v0.32.13/util/workqueue/delaying_queue.go` 中的 `insert()`（第 346–360 行）：

```go
func insert[T comparable](q *waitForPriorityQueue[T], knownEntries map[T]*waitFor[T], entry *waitFor[T]) {
	existing, exists := knownEntries[entry.data]
	if exists {
		if existing.readyAt.After(entry.readyAt) {
			existing.readyAt = entry.readyAt
			heap.Fix(q, existing.index)
		}
		return // 新任务的到期时间更晚时，直接丢弃！
	}

	heap.Push(q, entry)
	knownEntries[entry.data] = entry
}
```

**规则很直接：`waitingEntryByData` 按 Key 去重，只保留更早的 `readyAt`，更晚的新任务会被静默丢弃。**

### 3.2 复现时序

| 时间 | 事件 | 结果 |
| :--- | :--- | :--- |
| `0s` | 旧 Pod A（`uid-1`）遗留了一条 `1s` 后到期的延迟任务 | `delayingQueue` 持有 `readyAt = 1s` |
| `0s` | 同名新 Pod A（`uid-2`）出现，触发 `clearState(key)` 后立即诊断失败，`retryFault` 算出 `delay = 2s` | `states.until = 2s`；`AddAfter(key, 2s)` 因 `1s < 2s` **被丢弃** |
| `1s` | 旧延迟任务到期唤醒 Worker | `syncPod` 读到 `uid-2` 尚在退避期（`now < 2s`），打印 `diagnosis skipped` 后直接 `return` |
| `2s` | 新 Pod A 预期重试 | **永远不会触发**（且 `resyncPeriod` 为 `0`，无定时全量 Resync） |

> [!TIP]
> 不只是同名重建，**同一个 Pod** 只要出现“故障指纹变化触发 `Forget` → 立即再次失败安排 `2s` 重试 → 恰逢旧任务还剩 `< 2s`”，同样会命中这个竞态。`TestDay4Smoke` 没发现它，是因为测试里先耗尽了 `uid-001` 的 3 次重试清空了延迟堆，才引入 `uid-002` 并让它直接成功。

### 3.3 最小修复：提前唤醒时按剩余时间补排

在 `controller.go` 的 `syncPod` 中，把 `current := fault{...}` 上移到 `if reason == ""` 之前，并在 `if reason == ""` 前补上：

```go
reason, container, group := abnormalReason(pod)
current := fault{
	uid:       pod.UID,
	container: container,
	group:     group,
}

// 提前唤醒时补回剩余退避时间，不增加失败次数。
if previous.mode == "retry" && now.Before(previous.until) &&
	(reason == "" || previous.fault == current) {
	c.queue.AddAfter(key, time.Until(previous.until))
}
```

这里有四个关键设计点：

1. **为什么只在 `previous.mode == "retry"` 时补排？** `"cooldown"` 与 `"exhausted"` 到期后本来就不应自动重诊断，只需被动等待新事件。
2. **为什么条件里包含 `reason == ""`？** 若 Pod 在退避期内短暂恢复健康（`reason == ""`），`syncPod` 会刻意保留未到期的 `previous` 状态防穿透；加上 `reason == ""` 能确保 `T0 + 2s` 的任务不被吞掉，到点时若依然健康，就能顺畅走到 `clearState(key)` 清理残留状态与计数。
3. **为什么不调 `c.limiter.When(key)`？** 提前唤醒不是一次诊断失败，直接 `AddAfter(key, time.Until(previous.until))` 只补排定时，**绝不增加 `NumRequeues(key)`**。
4. **顺带提升可观测性**：在 `abnormal pod detected` 日志中增加 `"attempt", c.queue.NumRequeues(key)+1`，直观区分第 1 次诊断还是第 `2~4` 次重试尝试。

---

## 4. 离线确定性自动化测试

本阶段新增 `controller_test.go`（360 行）和 `llm_test.go`（258 行），与原有的 `day4_smoke_test.go` 组成完整的离线测试集：

| 测试文件 | 测试函数 | 核心验证点 |
| :--- | :--- | :--- |
| `controller_test.go` | `TestAbnormalReason` | 覆盖 10 组容器状态（正常、退出码 `0`/非零、`CrashLoopBackOff`、`OOMKilled` 退避保留、`ErrImagePull`/`ImagePullBackOff`、`CreateContainerConfigError`、`ContainerCreating`） |
| `controller_test.go` | `TestPodLevelFailure` | 覆盖 `Unschedulable`、`PodFailed`、`PodSucceeded`、带 `DeletionTimestamp` 正在删除、普通 `Pending` |
| `controller_test.go` | `TestCooldown` | 用 `fake.NewSimpleClientset` 断言 6 种门禁分支（冷却期内、过期、同名重建 UID 变更、故障组变更、`retry` 等待、`exhausted`），并检查实际发出的 `ListAction` 是否精确携带 `involvedObject.uid` 与 `involvedObject.kind` 字段选择器 |
| `controller_test.go` | `TestRetryEarlyWakeup` | **用 Go 1.25 `testing/synctest` 虚拟时钟**零耗时精确复现“旧 `1s` 任务 + 新故障 `2s` 重试”，断言 `1s` 提前唤醒时不发 API 请求、`NumRequeues` 仍为 `1`，且 `2s` 时新重试未丢失、准时执行现场采集 |
| `llm_test.go` | `TestToolLoop` | 用 `httptest.NewServer` 覆盖 5 个分支（完整闭环、畸形 JSON、缺少 `evidence`、重复 `tool_call_id`、超出 `maxToolRounds`），并在 `verifyToolHistory` 中校验 `tool_choice: "required"`、Gemini `extra_content`（`thought_signature`）完整透传以及非法的工具参数错误回传 |
| `day4_smoke_test.go` | `TestDay4Smoke` | 原生 `workqueue` 端到端冒烟（`2s → 4s → 8s` 耗尽、冷却、UID 重建、墓碑对象清理） |

> [!TIP]
> **`testing/synctest` 的价值**：如果用真实 `time.Sleep` 测试 `delayingQueue` 的毫秒级竞态，测试不仅慢而且容易在 CI 高负载下偶发抖动（flaky）。放进 `synctest.Test` 后，整个时钟被隔离并可控推进，配合 `synctest.Wait()` 可以确定性地验证“1s 唤醒 → 跳过且计数不变 → 再推进 1s → 重试准时出队”。

实测运行本阶段新增的全部单测（`TestAbnormalReason`、`TestPodLevelFailure`、`TestCooldown`、`TestRetryEarlyWakeup`、`TestToolLoop`）均在毫秒级通过（整包执行仅 `2.600s`），其中 `TestRetryEarlyWakeup` 的真实虚拟时钟日志非常直观：

```text
=== RUN   TestRetryEarlyWakeup
2000/01/01 08:00:00 WARN diagnosis retry scheduled ... retry=1 delay=2s error="HTTP 503"
2000/01/01 08:00:01 INFO diagnosis skipped ... mode=retry remaining=1s
2000/01/01 08:00:02 WARN abnormal pod detected ... attempt=2
2000/01/01 08:00:02 INFO pod summary ...
2000/01/01 08:00:02 INFO pod events ...
--- PASS: TestRetryEarlyWakeup (0.00s)
```

---

## 5. 双模式连接配置：`InClusterConfig` 与 `Clientset` / `Informer`

### 5.1 显式开关 + 互斥校验（Fail Fast）

在 `main.go` 中新增 `-in-cluster` 布尔参数（默认 `false`，保持本地开发兼容），并在解析参数后立刻做互斥校验：

```go
inCluster := flag.Bool(
	"in-cluster", false, "use service account credentials",
)
// ...
if *inCluster && (*kubeconfig != "" || *kubeContext != "") {
	slog.Error("in-cluster cannot be combined with kubeconfig or context")
	os.Exit(1)
}

var config *rest.Config
var err error

if *inCluster {
	config, err = rest.InClusterConfig()
} else {
	loadingRules := clientcmd.NewDefaultClientConfigLoadingRules()
	loadingRules.ExplicitPath = *kubeconfig
	config, err = clientcmd.NewNonInteractiveDeferredLoadingClientConfig(
		loadingRules,
		&clientcmd.ConfigOverrides{CurrentContext: *kubeContext},
	).ClientConfig()
}
```

- **为什么用显式 `-in-cluster` 而不是“失败自动回退”？** 学习与生产环境中，明确指定模式能防止误连错误集群；同时传 `-in-cluster` 与 `-kubeconfig`/`-context` 直接报错退出，把配置矛盾暴露在启动第一秒。
- **为什么提前声明 `var config *rest.Config`？** Go 中 `if` 块内的 `:=` 会把变量限制在局部作用域，导致传给 `kubernetes.NewForConfig(config)` 时不可见；两个分支都返回同一个 `*rest.Config` 类型，所以下游代码一行都不用改。
- **错误文案与启动日志同步更新**：错误提示从 `"load kubeconfig failed"` 改为 `"load kubernetes config failed"`，启动日志增加 `"in_cluster", *inCluster`。

### 5.2 理清 `Clientset`、`Informer` 与 `InClusterConfig` 的关系

- **`rest.InClusterConfig()`** 只负责在 Pod 内读取 Kubernetes 自动注入的三样东西：环境变量 `KUBERNETES_SERVICE_HOST`/`KUBERNETES_SERVICE_PORT`、`/var/run/secrets/kubernetes.io/serviceaccount/token`（以 `BearerTokenFile` 配置，Token 轮转时自动重读）、以及集群 CA 证书 `/var/run/secrets/kubernetes.io/serviceaccount/ca.crt`。
- **`Clientset`**（`kubernetes.NewForConfig(config)`）是无状态的强类型 HTTP 客户端集合，在本项目里承担两个角色：
  1. **作为 `Informer` 底座**：通过 `informers.NewSharedInformerFactoryWithOptions(client, 0, ...)` 注入给 `SharedIndexInformer`，底层 `Reflector` 调用 `client.CoreV1().Pods(ns)` 完成 `List` 与 `Watch`；
  2. **给 Worker 直接发实时请求**：例如 `collector.go` 中的 `podEvents`、`podLogs` 与 UID 复核。

---

## 6. 最小只读 RBAC 与 `deploy/agent.yaml` 四对象拆解

`deploy/agent.yaml` 全部部署在 `cloudtask-dev` 命名空间，包含 4 个协同对象：

```text
Deployment (托管 Pod)
   └── serviceAccountName ──► ServiceAccount (我是谁 / Token 挂载)
                                    ▲
                                    │ subjects
                              RoleBinding (授权桥梁)
                                    │ roleRef
                                    ▼
                                  Role (能做什么 / 最小只读规则)
```

- **`ServiceAccount`**：创建专属账号 `k8s-diag-agent`（不混用 `default`），显式设置 `automountServiceAccountToken: true`。
- **`Role`**：仅授予程序实际调用的 3 条只读规则（全部在 core API 组 `""`）：
  ```yaml
  rules:
    - apiGroups: [""]
      resources: ["pods"]
      verbs: ["get", "list", "watch"]
    - apiGroups: [""]
      resources: ["pods/log"]
      verbs: ["get"]
    - apiGroups: [""]
      resources: ["events"]
      verbs: ["list"]
  ```
- **`RoleBinding`**：把 `Role/k8s-diag-agent` 绑定给 `ServiceAccount/k8s-diag-agent`。缺了它，Pod 连上 API Server 后一律 `403 Forbidden`。
- **`Deployment`**：无需另写裸 `kind: Pod`，`spec.template` 本身就是 Pod 模板。关键配置包括：
  - `replicas: 1` + `strategy.type: Recreate`：当前无 Leader Election，避免升级期间两个实例并发重复诊断；
  - `terminationGracePeriodSeconds: 60`：配合 `main.go` 的 `signal.NotifyContext` 给在途诊断留足优雅退出窗口；
  - `args: ["-in-cluster=true", "-namespace=$(POD_NAMESPACE)", "-workers=3"]`：通过 Downward API（`fieldRef: metadata.namespace`）动态注入当前命名空间；
  - `envFrom.secretRef`（`k8s-diag-agent-llm`，`optional: true`）：通过 Secret 注入 `DIAG_MODEL`、`OPENAI_BASE_URL`、`OPENAI_API_KEY`（绝不写进 Git）；`optional: true` 保证未创建 Secret 时仍能启动并退回仅采集证据模式；
  - `resources`：`requests: 50m/64Mi`，`limits: 500m/256Mi`；
  - **双层安全上下文**：Pod 级 `runAsNonRoot: true`、`65532:65532`、`seccompProfile: RuntimeDefault`；容器级 `allowPrivilegeEscalation: false`、`readOnlyRootFilesystem: true`、`capabilities.drop: ["ALL"]`（符合 K8s `restricted` 安全基线）。

### 6.1 面试高频题：日志流读到了 `EOF`，为什么 `podLogs()` 却返回 `403 Forbidden`？

假设有人把 `Role` 中 `pods` 的 `verbs` 从 `["get", "list", "watch"]` 改为 `["list", "watch"]`（保留 `pods/log: ["get"]`），启动后会出现：
- `informer cache synced`、`pod_summary ok=true`、`pod_events ok=true` 全部正常；
- `pod_logs` 的日志流明明已经读到 `io.EOF`，函数最终却返回 `403 Forbidden`！

对照 `collector.go` 中的真实调用顺序就能一眼定位：

| 步骤 | 真实操作 | 所需 RBAC 权限 | 删掉 `pods: get` 后 |
| :--- | :--- | :--- | :--- |
| Informer 同步 | `Reflector` 执行 `List` / `Watch` | `pods`: `list`, `watch` | 正常 |
| `podSummary` | 只读本地 `Indexer` 内存缓存，**不发请求** | 无 | 正常 |
| `podEvents` | `Events(ns).List(...)` | `events`: `list` | 正常 |
| `podLogs` 前半段 | `Pods(ns).GetLogs(...).Stream(ctx)`（`GET .../pods/<name>/log`） | **`pods/log`: `get`**（子资源独立鉴权） | 正常读到 `EOF` |
| `podLogs` 收尾校验 | `Pods(ns).Get(ctx, pod.Name, ...)`（`GET .../pods/<name>`） | **`pods`: `get`**（主资源独立鉴权） | **`403 Forbidden`**（`verify pod identity`） |

**核心考点**：在 K8s RBAC 中，主资源 `pods` 和子资源 `pods/log` 是独立鉴权的——拥有 `pods/log` 的 `get` 不会连带授予 `pods` 的 `get`。而这里之所以不改用 Informer 缓存复核 UID，是因为缓存异步最终一致，同名重建的 Watch 事件可能尚未到达，必须直接 `Get()` API Server 才能确保日志不与旧 Pod 证据串台。

排查时可用 impersonation 命令直接自查：

```bash
kubectl auth can-i get pods -n cloudtask-dev \
  --as=system:serviceaccount:cloudtask-dev:k8s-diag-agent
```

---

## 7. 多阶段 `scratch` 镜像构建（`Dockerfile` + `.dockerignore`）

`Dockerfile` 采用经典的 3 阶段构建：

1. **`source`（`golang:1.26-bookworm`）**：
   - 使用 `ARG GOPROXY=https://proxy.golang.org,direct` + `ENV GOPROXY=$GOPROXY`：GitHub Actions（海外）不传参直接走官方源，国内本地构建时传 `--build-arg GOPROXY=https://goproxy.cn,direct` 覆盖，**同一份 `Dockerfile` 无需来回改动**；
   - 先 `COPY go.mod go.sum ./` + `RUN go mod download`，再 `COPY *.go ./`，最大化复用依赖下载层缓存。
2. **`builder`（`FROM source AS builder`）**：
   - `CGO_ENABLED=0`：纯静态链接，**这是能放进 `FROM scratch` 的前提**；
   - `GOOS=linux -mod=readonly -trimpath -ldflags="-s -w"`：禁止构建期改动 `go.mod`、抹除绝对路径、裁剪符号表和调试信息减小体积。
3. **最终运行镜像（`FROM scratch`）**：
   - 空镜像，没有 shell 与包管理器，体积最小、攻击面最小；
   - 仅拷入 `/k8s-diag-agent` 和 `/etc/ssl/certs/ca-certificates.crt`（**外部 HTTPS 调用大模型或 Webhook 必需**，否则会报 `x509: certificate signed by unknown authority`）；
   - `USER 65532:65532`（`scratch` 无 `/etc/passwd`，必须写数字 UID/GID，与 `deploy/agent.yaml` 对齐）；
   - `ENTRYPOINT ["/k8s-diag-agent"]`（exec 数组形式让程序成为 PID 1，正确接收 K8s 的 `SIGTERM` 信号触发优雅停机）。

配合 `.dockerignore` 白名单，防止把本机 `k8s-diag-agent.exe`、图片等无关文件发进 Docker 构建上下文：

```text
*
!go.mod
!go.sum
!*.go
!Dockerfile
```

*(注：`COPY *.go ./` 目前适用于单层根目录结构；未来拆分 `internal/` 或 `pkg/` 子目录时需同步更新。)*

---

## 8. GitHub Actions CI 流水线（`.github/workflows/ci.yaml`）

在 `push` 和 `pull_request`（目标分支 `main`，含 `opened`、`synchronize`、`reopened`）时触发，顶部遵循最小权限 `permissions: contents: read` 并设 `timeout-minutes: 20`。关键步骤依次为：

1. **准备环境**：`actions/checkout@v6` + `actions/setup-go@v6`（`go-version: "1.25.x"`，`cache: true`）；
2. **依赖校验**：`go mod download` → `go mod verify` → `go mod tidy -diff`（只对比报错，不改写文件）；
3. **格式与静态检查**：`gofmt -l .` 非空则 `exit 1` → `go vet ./...`；
4. **并发测试**：`go test -race -count=1 -v ./...`（开启数据竞态检测器，禁用缓存强制重跑）；
5. **构建与镜像安全门禁**：`go build -trimpath -o /tmp/k8s-diag-agent .` → `docker build -t k8s-diag-agent:ci .` → 断言镜像默认运行用户严格等于 `65532:65532`，防止将来误删非 root 配置：

   ```bash
   user=$(docker image inspect k8s-diag-agent:ci --format '{{.Config.User}}')
   test "$user" = "65532:65532"
   ```

---

## 9. 本阶段踩坑与排障复盘

1. **Docker 构建报 `proxy.golang.org: connection refused`**：
   宿主机 `go env GOPROXY` 已配置 `https://goproxy.cn,direct`，但宿主机 `go env` 不会自动传入 Docker 构建容器。通过引入 `ARG GOPROXY=https://proxy.golang.org,direct` + `ENV GOPROXY=$GOPROXY` 兼顾本地与海外 CI。
2. **写死 `goproxy.cn` 后在 Docker Desktop (WSL2) 报 `TLS handshake timeout`**：
   对照实测证实**不是镜像站故障**——Windows 宿主机请求同一个 URL 返回 `200 OK` 仅耗时 `0.174s`，而容器内等待 `85s` 握手超时，同时 Docker Desktop 后端读取 1KB 文件都耗时数秒、`docker system df` 卡超 30s。这通常是 WSL2 虚拟网络（如 VPN/TUN 代理与 MTU 冲突）或 Docker Desktop 后端状态异常所致。相比之下，GitHub Actions `ubuntu-latest` Runner 首次无缓存运行也在机房高速直连下快速通过了依赖下载。
3. **本机 `gofmt -l .` 提示旧文件，但云端 CI 直接通过**：
   本机 `gofmt -l .` 报出了 `collector.go`、`day4_smoke_test.go` 和 `llm.go`，但通过 `gofmt -d` 与 `git ls-files --eol` 核对后发现：Git 索引中存的已经是 LF（`i/lf`），只是 Windows 工作区检出为 CRLF（`w/crlf`），因此 Ubuntu Runner 上 `Check formatting` 顺利通过。
4. **审查 diff 时顺手拦截的小细节**：
   - `main.go` 初版重构残留了被 `else` 分支遮蔽的外层 `loadingRules`，且错误日志还保留着 `"load kubeconfig failed"`；已清理并改为 `"load kubernetes config failed"`。
   - 推送命令前修正了 workflow 文件名（仓库实际为 `.github/workflows/ci.yaml` 而非 `.yml`）和 job ID（`test_and-build` → `test-and-build`）。
   - `controller.go` 补排注释中留有一处小错别字（`不会` 应为 `补回`），不影响运行，后续顺手修订。

---

## 10. 当前验证状态与下一步计划

> [!WARNING]
> **当前进度如实记录**：本阶段尚未把 `k8s-diag-agent` 部署到真实 `kind-cloudtask-dev` 集群（`cloudtask-dev` 中目前仅运行着 `cloudtask-api`、`redis` 等业务负载，`auth can-i` 针对 `system:serviceaccount:cloudtask-dev:k8s-diag-agent` 目前全部为 `no`）。

### 已完成验证
- 本机 `-in-cluster` 参数互斥校验与无集群环境变量时的失败分支已验证；
- `go vet ./...`、`go build`、`TestDay4Smoke` 及新增的全部 5 组离线单测（`TestAbnormalReason`、`TestPodLevelFailure`、`TestCooldown`、`TestRetryEarlyWakeup`、`TestToolLoop`）均已在本机实测通过；
- 分支 `feat/testing-cloud-native`（提交 `49d67d7`）已推送到 GitHub 并触发 `Test and Build` CI（截图记录时已完成 `Checkout`、`Set up Go`、`Download/Verify/Tidy`、`Check formatting` 并进入 `Run go vet`）。

### 下一步待办
- [ ] **排查本机 Docker Desktop (WSL2) 网络与性能**：重启 WSL2 / 检查代理 TUN 与 MTU 后，执行 `docker build --build-arg GOPROXY=https://goproxy.cn,direct -t k8s-diag-agent:day5 .`；
- [ ] **在真实 `kind-cloudtask-dev` 集群验证 `InClusterConfig` 与最小 RBAC**：`kind load docker-image` → `kubectl apply -f deploy/agent.yaml` → 用 `kubectl auth can-i` 验证 5 项正向权限为 `yes` 且 `delete pods` 为 `no` → 查看日志确认 `in_cluster=true`、`informer cache synced`、`pod_logs ok=true`；
- [ ] **创建运行时 Secret（不入 Git）**：通过 `kubectl -n cloudtask-dev create secret generic k8s-diag-agent-llm` 注入 `DIAG_MODEL` / `OPENAI_BASE_URL` / `OPENAI_API_KEY`，验证集群内完整 LLM 诊断链路；
- [ ] **细节对齐**：按需把 `Dockerfile` 构建镜像从 `golang:1.26-bookworm` 与 CI 的 `1.25.x` 保持一致、顺手修正 `controller.go` 注释错别字，并规划 `Leader Election`、可观测性指标与 `enable_thinking` 配置开关。
