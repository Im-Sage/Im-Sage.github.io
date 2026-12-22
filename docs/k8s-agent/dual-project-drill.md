---
title: 双项目联动演练：CloudTask 隔离故障注入与集群内全链路闭环
description: K8s Agent 第 9 篇：接续第 8 篇完成 kind-cloudtask-dev 真实集群验收，复盘 Windows 排除端口段无损恢复、最小只读 RBAC 实测、batch/v1 Job 隔离故障注入、401 排坑与 qwen4-max 两轮 Tool Calling 闭环，以及基于真实日志的 Informer / DeltaFIFO / Workqueue / Cooldown 综合面试验收
---

# 双项目联动演练：CloudTask 隔离故障注入与集群内全链路闭环

> [!NOTE]
> 本文为 **K8s Agent 专题** 第 9 篇，接续第 8 篇文末的待办清单，完整记录 `k8s-diag-agent:day5` 在真实 `kind-cloudtask-dev` 集群中的首次部署、与 `CloudTask` 业务负载同命名空间联动演练、以及基于 `qwen4-max`（DashScope OpenAI 兼容接口）跑通端到端根因诊断的全过程。文中所有状态、权限检查与时间线均取自本机集群实测输出。

## 1. 本阶段目标与全景架构

第 8 篇已经完成了离线确定性测试、`-in-cluster` 双模式认证、最小只读 RBAC 清单与 `scratch` 多阶段镜像，只差在真实集群里完成“最后一公里”验收。本阶段把两个项目真正拉到同一个 `cloudtask-dev` 命名空间里联动：

- **业务侧（CloudTask）**：原有 `cloudtask-api × 3`、`postgres-0`、`redis` 全程保持 `Running` 不受影响；
- **演练侧（隔离 Job）**：克隆 `cloudtask-api` 模板，通过 `env` 覆盖注入随机非法值 `PG_MAX_CONNS`，独立标签避免导流；
- **诊断侧（k8s-diag-agent）**：集群内 `-in-cluster=true` 运行，最小只读 RBAC + `k8s-diag-agent-llm` Secret 注入 `qwen4-max`，自动完成监听 → 取证 → 推理 → 冷却去重 → 清理。

![双项目联动演练：kind-cloudtask-dev ↔ k8s-diag-agent ↔ qwen4-max 全链路](/images/diag-agent-dual-project.svg)

---

## 2. 集群入口故障：Windows 排除端口段吞掉 `57369` 映射

启动 Docker Desktop 后，首先撞上了一个经典的 Windows + `kind` 故障：`docker port cloudtask-dev-control-plane` 输出为空，`kubectl` 报 `127.0.0.1:57369` 拒绝连接。

### 2.1 现场排查：`HostConfig` 与 `NetworkSettings` 的差异

对比 `docker inspect cloudtask-dev-control-plane` 两个关键字段：

- **`HostConfig.PortBindings`（期望配置）**：仍然记录着 `127.0.0.1:57369 -> 6443/tcp`；
- **`NetworkSettings.Ports`（实际生效）**：却是 `"6443/tcp": []`（端口映射为空），但容器本身 `State.Status = running`（内部 IP `172.18.0.3`）。

进一步执行 `netsh interface ipv4 show excludedportrange protocol=tcp` 找到根因：

```text
Start Port    End Port
----------    --------
     50000       50059     *
     57307       57406
     57407       57506
```

`57369` 恰好落进了 Windows/Hyper-V 重启后重新分配的 **`57307–57406`** 排除端口段，导致 Docker Desktop 启动容器时没能把宿主端口绑定起来。

> [!TIP]
> **转发层是谁？** 运行时转发宿主机 `127.0.0.1:<port>` 到容器 `172.18.0.3:6443` 的是 **Docker Desktop 的端口转发层**，而不是所谓的 “kind 转发器”。`kind` 只在创建集群时请求 Docker 绑定端口并写入 `kubeconfig`。集群**内部**组件（`kubelet`、`k8s-diag-agent` Pod）走 `kubernetes.default.svc` / Docker `kind` 网络直连 `6443`，完全不受宿主机端口映射失效的影响。

### 2.2 无损恢复：`alpine/socat` 低位端口代理

经 `docker exec cloudtask-dev-control-plane kubectl get nodes` 确认集群内部完全健康后，采用零重建、保留现有全部 Pod/Secret/镜像的无损方案：

```powershell
# 1. 在 kind 网络内起轻量转发容器，避开 50000+ 动态排除端口段
docker run -d --name kind-apiserver-proxy --network kind --restart unless-stopped `
    -p 127.0.0.1:16443:16443 alpine/socat `
    tcp-listen:16443,fork,reuseaddr tcp-connect:cloudtask-dev-control-plane:6443

# 2. 更新 kubeconfig 端口（host 仍是 127.0.0.1，TLS 证书校验不受影响）
kubectl config set-cluster kind-cloudtask-dev --server=https://127.0.0.1:16443
```

切换后 `cloudtask-dev-control-plane` 与 `cloudtask-dev-worker` 立刻恢复 `Ready`（`v1.37.0`）。该代理常驻占用极小，开发结束无需还原；只需注意平时不要手滑跑 `kind export kubeconfig` 把端口覆写回 `57369`。

---

## 3. 镜像导入、Secret 配置与最小只读 RBAC 验收

### 3.1 镜像导入节点 `containerd`

```powershell
kind load docker-image k8s-diag-agent:day5 --name cloudtask-dev
```

由于 `control-plane` 与 `worker` 是两个独立的 Docker 容器、各自维护本地 `containerd` 镜像缓存，`kind load` 默认会向**两个节点**都导入镜像（以后想省时间可加 `--nodes cloudtask-dev-worker`，因为普通 Pod 不会调度到带 `NoSchedule` 污点的控制面）。导入后以节点内 `crictl images` 为准核验：

```powershell
docker exec cloudtask-dev-worker crictl images | Select-String k8s-diag-agent
```

### 3.2 部署与最小权限验收

先创建 `k8s-diag-agent-llm` Secret（仅注入运行时，绝不写入 Git；`OPENAI_BASE_URL` 填到 `/v1`，`llm.go` 会自动拼接 `/chat/completions`）：

- `DIAG_MODEL`: `qwen4-max`
- `OPENAI_BASE_URL`: `https://dashscope.aliyuncs.com/compatible-mode/v1`
- `OPENAI_API_KEY`: 有效的 DashScope `sk-` 密钥

部署 `deploy/agent.yaml` 后，用 `kubectl auth can-i --as=$sa` 实测权限边界。这里容易产生一个疑问：**“SA 不是已经注入到 Pod 里了吗，为什么还要传 `--as=$sa`？”**

- **Pod 内运行时**：确实已自动挂载 `/var/run/secrets/kubernetes.io/serviceaccount/token`，进程无需 `--as`；
- **宿主机验收时**：本地 `kubectl` 用的是管理员证书，不加 `--as` 永远测出来是管理员权限（全 `yes`）。加上 `--as=system:serviceaccount:cloudtask-dev:k8s-diag-agent`（K8s 固定规则 `system:serviceaccount:<ns>:<sa-name>`），才能在宿主机上按 Agent 真实身份做鉴权预演。

本集群实测输出如下（5 项正向权限全 `yes`，3 项越权操作全 `no`）：

| 检查命令（均带 `--as=system:serviceaccount:cloudtask-dev:k8s-diag-agent`） | 实测结果 | 对应用途 |
| :--- | :--- | :--- |
| `list pods` / `watch pods` | **`yes`** | `SharedInformer` 初始化同步与持续监听 |
| `get pods` | **`yes`** | `podLogs` 收尾时的 UID 身份复核（主资源独立鉴权） |
| `get pods --subresource=log` | **`yes`** | `pod_logs` 读取故障容器当前或上一次日志 |
| `list events` | **`yes`** | `pod_events` 按 UID 查询关联事件 |
| `delete pods` / `create pods` / `get secrets` | **`no`** | 验证最小只读边界，无法越权修改资源或读取密钥 |

---

## 4. 隔离故障演练设计：克隆 `cloudtask-api` 注入随机错误

为了既贴近真实业务容器、又绝不影响线上 3 个 `cloudtask-api` Pod，本阶段用 PowerShell 读取现有 Deployment 模板后派生一次性 `batch/v1 Job`：

1. **随机唯一标识（防冲突 + 防伪核验）**：
   ```powershell
   $runID    = [guid]::NewGuid().ToString("N").Substring(0, 8)
   $jobName  = "cloudtask-api-day6-$runID"
   $badValue = "invalid-" + ([guid]::NewGuid().ToString("N").Substring(0, 8))
   ```
   `$badValue` 每次不同——只要 Agent 报告里精确命中这串随机值，就能 100% 实锤它读到了现场日志而非猜出来的。
2. **为什么在 `env` 覆盖 `PG_MAX_CONNS`，而不是改 `envFrom`？**
   - `envFrom` 只支持整块引用 ConfigMap/Secret，不支持单条字面量覆盖；若改动原 ConfigMap/Secret 会直接污染线上业务 Pod；
   - Kubernetes 规定 **`env` 优先级高于 `envFrom`**，所以过滤掉 `$app.env` 里旧的 `PG_MAX_CONNS` 后追加新项即可无损覆盖。
3. **演练 `Job` 的隔离与防失控参数**：
   - `restartPolicy: "OnFailure"`：失败后原地重启容器，便于稳定复现 `Error` / `CrashLoopBackOff` 与 `previous=true` 日志；
   - `automountServiceAccountToken: false`、`terminationGracePeriodSeconds: 5`；
   - `backoffLimit: 20`、`activeDeadlineSeconds: 240`、`ttlSecondsAfterFinished: 120`（自动终止并回收）；
   - 标签改为 `app: cloudtask-api-day6`、`drill: $jobName`，与 `cloudtask-api` Service 选择器彻底错开，并继承 `securityContext` 与 `imagePullSecrets`。

---

## 5. 排坑复盘：轮询“没反应”与 HTTP 401 `invalid_api_key`

首次提交演练 Job（`cloudtask-api-day6-ffed7ad9`）后，等待脚本安静地空转了 100 秒没任何输出。直接拉取 `k8s-diag-agent` 日志后，发现控制器其实工作完全正常，只是调用模型全部返回了 **401**：

```text
round 1: chat HTTP 401: {"error":{"message":"Invalid API-key provided...","code":"invalid_api_key"}}
```

Agent 按设计依次完成了：`attempt=1` → 退避重试（`2s` / `4s` / `8s`）→ `diagnosis retries exhausted` → `cooldown=2m0s` → Job 超时清理后 `fault state cleared`。

### 定位与修复

在不打印密钥明文的前提下，只检查 Secret 的格式元数据，立刻定位根因：

```text
DIAG_MODEL      : qwen4-max
OPENAI_BASE_URL : https://dashscope.aliyuncs.com/compatible-mode/v1
KeyLen          : 53
StartsWithSk    : False
```

宿主机原有环境变量中的 Key 长度 53 位且**不是 `sk-` 开头**（并非有效的 DashScope Key），而 `llm.go` 读取的是 `OPENAI_API_KEY`（不是 `DASHSCOPE_API_KEY`）。

修复时避开了几个小坑：

1. Windows PowerShell 5.1 下 `Read-Host -AsSecureString` 屏蔽 `Ctrl+V`，改用 `Get-Clipboard -Raw` 读取剪贴板，校验 `StartsWithSk=True`、`Length=35`、`HasQuotes=False`、`HasNewline=False`（全程不回显、不进命令历史）；
2. 原创建脚本含 `if (-not $existingSecret)` 不会覆盖旧 Secret，改用 `--dry-run=client -o yaml | kubectl @k apply -f -` 幂等覆盖；
3. `envFrom` 只在 Pod 启动时注入，更新 Secret 后必须执行 `kubectl @k rollout restart deployment/k8s-diag-agent` 才生效；
4. 轮询等待脚本加上进度点 `.`，并同时判断 `diagnosis complete` 与 `diagnosis retries exhausted`，避免失败时盲等满超时。

---

## 6. 集群内全链路实测结果（`qwen4-max`）

### 6.1 启动状态（`in_cluster=true`）

```text
time=2026-12-22T03:44:13.353Z level=INFO msg="controller starting" namespace=cloudtask-dev workers=3 in_cluster=true
time=2026-12-22T03:44:13.353Z level=INFO msg="tool calling enabled" model=qwen4-max timeout=45s
time=2026-12-22T03:44:13.354Z level=INFO msg="diagnosis policy" cooldown=2m0s max_retries=3 retry_base=2s retry_max=8s webhook_enabled=false
time=2026-12-22T03:44:13.454Z level=INFO msg="informer cache synced" cached_pods=7
```

### 6.2 完整诊断生命周期时间线

提交演练 Job `cloudtask-api-day6-27f91c5d`（注入随机非法值 **`invalid-37b94cfa`**），生成 Pod `cloudtask-api-day6-27f91c5d-95z5x`（`uid=ecb6ea91-2a18-4551-9ceb-cc10b743216e`）：

| 时间（UTC） | Worker | 关键日志与行为 |
| :--- | :--- | :--- |
| `03:45:25.291Z` | `worker=1` | `abnormal pod detected`，`reason="cloudtask-api: Error (exit=1)"`，`group=ContainerCrash`，`attempt=1` |
| `03:45:26.969Z`–`27.041Z` | `worker=1` | **Round 1**：并发调用 `pod_summary`（816 B）、`pod_events`（736 B）、`pod_logs`（115 B，`previous=true` 返回 `previous: Unknown`） |
| `03:45:28.330Z` | `worker=1` | **Round 2**：模型自主改用 `previous=false` 重查 `pod_logs`（253 B），拿到当前实例报错日志 |
| `03:45:33.721Z` | `worker=1` | **`diagnosis complete`（总耗时 8.43s）**：精准命中 `PG_MAX_CONNS = "invalid-37b94cfa"` 与 `strconv.ParseInt ... invalid syntax`，排除 OOM/镜像问题 |
| `03:45:33.721Z`–`46:48.481Z` | `1` / `3` | 冷却期（`2m0s`）内连续拦截 **7 次** `Error (exit=1)` / `CrashLoopBackOff` 抖动，全部 `mode=cooldown` 跳过 |
| `03:48:13.072Z` | — | 冷却过期后触发 `fault state cleared` |
| `03:48:13.638Z`–`48:22.763Z` | `worker=3` | **第 2 次诊断（9.13s）**：`previous=true`（252 B）与当前日志一致；识别出 `restartCount=5`、`BackOff count=20`，并正确将 `Startup probe failed` 判定为进程未启动的连带现象 |
| `03:48:43.814Z` | — | 演练结束后再次 `fault state cleared`，清理内存状态 |

业务隔离验收：`cloudtask-api` 三个原有 Pod（`598l7`、`jxhgb`、`mzvlt`）、`postgres-0`、`redis` 均保持 `1/1 Running`（`AGE` 未重置），演练全程零影响。

---

## 7. 大模型怎么精确报出 `PG_MAX_CONNS = "invalid-37b94cfa"`？

大模型本身**连不上集群、也看不到 Pod 的 `env` 配置**。它能一字不差报出随机值，靠的是多轮 Tool Calling 的文本往返（对照 `llm.go`）：

1. 初始工单只给了摘要：`pod=... phase=Running container=cloudtask-api reason="cloudtask-api: Error (exit=1)"`；
2. Round 1 强制 `tool_choice: "required"`，模型发起 `pod_summary`、`pod_events`、`pod_logs(previous=true)`，Go 的 `runTool` 用 Pod 挂载的只读 SA 访问 K8s API，但本次 `previous=true` 未取到日志；
3. Round 2 模型自主补查 `pod_logs(previous=false)`，Go 调用 `c.podLogs` 拉回 253 B 日志原文，其中就包含 `strconv.ParseInt: parsing "invalid-37b94cfa": invalid syntax`；
4. 这段日志作为 `Role: "tool"` 消息追加进对话历史 `history` 回传给 `qwen4-max`，模型据此总结出最终 JSON。

真正触碰 K8s API Server 的始终只有受最小只读 RBAC 约束的 Go 进程，大模型全程只收发文本。

---

## 8. 综合面试验收：从三条真实日志串通控制器全链路

把本阶段刚刚跑出的三条真实日志放在一起，正好可以作为前六天知识点的综合验收题：

```text
03:45:25.291Z  abnormal pod detected   worker=1  reason="cloudtask-api: Error (exit=1)"
03:45:33.721Z  diagnosis complete      worker=1  cooldown=2m0s
03:45:33.721Z  diagnosis skipped       worker=1  reason="cloudtask-api: CrashLoopBackOff"  remaining=2m0s
```

**面试提问**：为什么 Worker 1 在执行长达 `8.43s` 的大模型诊断期间，Informer 依然能感知 Pod 的状态变化？为什么另外两个空闲 Worker 没有同时诊断这个 Pod？又为什么第一次诊断刚刚完成，Worker 1 就立刻拿到了最新状态并成功跳过第二次诊断？

### 8.1 问题一：Informer 为什么不被 Worker 阻塞？（顺带纠偏：谁更新 `Indexer`？）

**常见误区**：以为是“启动了 3 个 Worker，一个忙时另外两个空闲 Worker 会继续检测变化”。

**纠正**：空闲 Worker 实际上正阻塞在 `key, shutdown := c.queue.Get()` 上，**根本不负责监听 K8s 资源变化**。即使整个进程只启动 **1 个 Worker** 且它正在等待大模型响应，Informer 依然能正常接收 Pod 变化——因为在 `runController()` 中，`factory.Start(ctx.Done())` 启动的 Informer 体系与后面启动的 Worker 运行在**完全独立的 Goroutine** 里。

![Informer 内部协程与业务 Worker 协程解耦](/images/diag-agent-informer-vs-workers.png)

*（图中以 Gemini 为例，本次实测接入的是 `qwen4-max`。）*

| 组件 | 职责 |
| :--- | :--- |
| `Reflector` | 持续对 API Server 发起 `List-Watch`，接收事件写入 `DeltaFIFO` |
| `DeltaFIFO` | **暂存**资源变化 Delta（本身不直接更新 `Indexer` 缓存） |
| `SharedInformer`（内部 `processLoop`） | 从 `DeltaFIFO` `Pop` 出变化，调用 `HandleDeltas` / `processDeltas` **更新 `Indexer` 并分发事件** |
| `UpdateFunc` | 提取 `namespace/name` Key 并调用 `queue.Add(key)` 入队 |
| `Worker` | 阻塞在 `queue.Get()` 消费任务，执行诊断等耗时业务逻辑 |

**另一个高频细节：到底是谁更新 `Indexer`？**  
不是 `DeltaFIFO` 直接更新缓存，而是 Informer 内部的资源处理逻辑。核对项目实际使用的 `k8s.io/client-go@v0.32.13/tools/cache/controller.go`（`processDeltas`，第 555–558 行）：

```go
if err := clientState.Update(obj); err != nil {
    return err
}
handler.OnUpdate(old, obj)
```

`clientState` 就是 `SharedInformer` 传入的 `Indexer`——**先更新缓存，再触发 `UpdateFunc` 事件回调**。如果 3 个 Worker 全部被大模型请求占满，`Reflector`、`Indexer` 和 `UpdateFunc` 依然会照常推进，任务只会在 `Workqueue` 里暂存/去重等待消费。

![API Server Watch 到 Workqueue 入队全链路](/images/diag-agent-deltafifo-to-queue.png)

### 8.2 问题二：为什么另外两个空闲 Worker 没有同时诊断这个 Pod？

依靠 `Workqueue` 内部维护的三个结构实现**同 Key 串行**与**多次更新合并**（假设故障 Pod 的 Key 为 `A`，下面以“诊断期间发生多次更新”示意）：

| 执行时刻 | `queue`（FIFO 切片） | `dirty`（去重集合） | `processing`（处理中集合） |
| :--- | :--- | :--- | :--- |
| 首次 `Add(A)` | `A` | `A` | 空 |
| Worker 1 `Get()` | 空 | 空 | `A` |
| Worker 1 等待模型，Pod 首次变化 | 空 | `A` | `A` |
| 诊断期间 Pod 再次变化（任意多次） | 空 | `A`（去重合并） | `A` |
| Worker 1 调 `Forget(A)` | 空 | `A` | `A` |
| Worker 1 调 `Done(A)` | `A` | `A` | 空 |
| 任意空闲 Worker 再次 `Get()` | 空 | 空 | `A` |
| 命中冷却，再次 `Done(A)` | 空 | 空 | 空 |

这里有两个极易混淆的方法职责：

- **`c.queue.Forget(key)`**：只清零限速器（`limiter`）里的失败计数，**不负责把 Key 移出 `processing`**；
- **`defer c.queue.Done(key)`**：才负责把 Key 移出 `processing`；若此时发现它仍在 `dirty` 中，就重新追加进 `queue` 队尾。

### 8.3 问题三：为什么刚诊断完就立刻 `diagnosis skipped`？（纠正两个误区）

![Worker1 诊断完成、Done 重入队与冷却跳过时序图](/images/diag-agent-cooldown-sequence.jpg)

*（图中以 Gemini 为例，本次实测接入的是 `qwen4-max`。）*

结合 `controller.go` 中 `syncPod()` 与 `finishFault()` 的真实代码顺序，这里有三个必须讲准的细节：

1. **重新入队后没有 Worker 绑定关系**：`Done(A)` 把 `A` 放回 `queue` 后，任何空闲 Worker 都可能 `Get()` 到它；日志中恰好又是 `worker=1` 只是调度巧合。
2. **区分“Key”与“Pod 对象”**：不能说“此时 `dirty` 中就是最新任务”——**`dirty` 里只存需要再次处理的 Key（不含对象内容），最新 Pod 对象保存在 `Indexer` 中**；而且 Worker 调用 `Get()` 拿到 `A` 时，`A` 已经被移出 `dirty`。假设诊断期间 Pod 从 `v1` 更新到 `v11`：

   | 操作 | `queue` | `dirty` | `processing` | `Indexer` |
   | :--- | :--- | :--- | :--- | :--- |
   | Worker 开始诊断 | 空 | 空 | `A` | `Pod v1` |
   | 第 1 次更新 | 空 | `A` | `A` | `Pod v2` |
   | 第 10 次更新 | 空 | `A` | `A` | `Pod v11` |
   | Worker 执行 `Done(A)` | `A` | `A` | 空 | `Pod v11` |
   | Worker 再次 `Get()` | 空 | 空 | `A` | `Pod v11` |
   | 调 `Indexer.GetByKey(A)` | 空 | 空 | `A` | **`Pod v11`** |
   | 命中冷却，执行 `Done(A)` | 空 | 空 | 空 | `Pod v11` |

3. **冷却期不阻塞读缓存，到期也不会自动重诊断**：
   - `syncPod()` 的真实顺序是：① `c.indexer.GetByKey(key)` 读最新缓存 → ② `abnormalReason(pod)` 判断最新状态（已变为 `CrashLoopBackOff`）→ ③ 对比 `previous.fault == current && now.Before(previous.until)`，命中冷却则打印 `diagnosis skipped` 并直接 `return`。因此**第 8.43s 就已经读到了最新状态**，冷却只拦截后续大模型调用（这也解释了两条日志为何落在同一毫秒 `03:45:33.721Z`）。
   - `finishFault()` 只记录 `until: time.Now().Add(cooldownPeriod)`，**没有**创建 2 分钟后的定时任务，且 `Informer` 的 `resyncPeriod` 为 `0`：

   | 机制 | 是否主动安排未来任务 |
   | :--- | :--- |
   | `cooldown` | 否（到期只是“恢复诊断资格”，需等下一次异常事件触发） |
   | `retry` | 是（通过 `c.queue.AddAfter(key, delay)`） |
   | `exhausted` | 否 |

   | 冷却相关场景 | 是否执行诊断 |
   | :--- | :--- |
   | 冷却期间收到相同故障更新 | 否 |
   | 冷却结束，但没有任何新事件 | 否 |
   | 冷却结束后再次收到异常更新 | 是 |
   | 冷却期间出现新的故障类别（`group` 变化） | 是 |
   | 冷却期间同名 Pod 重建（`UID` 变化）并发生异常 | 是 |

### 8.4 面试高分浓缩版回答

> Informer 和业务 Worker 运行在独立的 Goroutine 中。即使唯一的 Worker 正在等待大模型响应，`Reflector` 仍会持续接收 Watch 事件并写入 `DeltaFIFO`；Informer 内部的 `processLoop` 消费这些变化，通过 `processDeltas` **先更新 `Indexer` 缓存**，再触发 `UpdateFunc` 将 Pod Key 加入 `Workqueue`。
>
> 由于该 Key 正处于 `processing` 中，期间的多次更新只会在 `dirty` 中保留一份待处理标记，不会再次进入 `queue`，因此其他空闲 Worker 不会并发诊断同一个 Pod。Worker 完成诊断、写入冷却记录后，通过 `Done(key)` 发现 `dirty` 中仍有该 Key，于是将其重新放入 `queue`。
>
> 下一次 `Get()` 获取该 Key 后，Worker 立即调用 `Indexer.GetByKey(key)` 读取最新的 Pod 对象，判断仍属同一故障且处于 `2m0s` 冷却期内，于是输出 `diagnosis skipped` 跳过大模型诊断。

牢记三个机制的解耦分工（**`Workqueue` 告诉 Worker“哪个资源需要处理”，`Indexer` 告诉 Worker“它当前是什么状态”**）：

| 机制 | 控制什么 |
| :--- | :--- |
| `Informer` | 资源状态的持续同步与本地缓存更新 |
| `Workqueue` | 业务任务的调度、去重与同 Key 串行 |
| `Cooldown` | 同一故障的重复诊断频率 |

---

## 9. 暴露出的可改进点与后续规划

这次真实联动也暴露出两个值得继续打磨的细节（均已从实测 `next_check` 字段中直接观察到）：

1. **`next_check` 误猜工作负载类型**：模型在输出中写了 `kubectl get deploy cloudtask-api-day6`，但实际演练对象是 `batch/v1 Job`。后续可以在 `pod_summary` 中补充 `ownerReferences`（`kind/name`），减少模型对上层控制器的猜测。
2. **建议命令的安全性提示**：模型两次都在 `next_check` 中建议了 `kubectl get secret ... -o yaml`（生产环境会回显 Base64 编码的明文凭证）。后续可在 `systemPrompt` 中明确约束“检查 Secret 时只建议查看键名或 `describe`，禁止输出 Secret 内容”。

### 后续待办

- [ ] 为 `pod_summary` 增加 `ownerReferences` 信息，并收紧 `systemPrompt` 中对 Secret 读取命令的建议约束；
- [ ] 增加其他故障演练场景验收（如 `OOMKilled`、`ImagePullBackOff`、`Unschedulable`）与 Webhook 告警联调；
- [ ] 长期重建 `cloudtask-dev` 时显式固定低位 `networking.apiServerPort`（如 `16443`），彻底替代 `kind-apiserver-proxy`；
- [ ] 收尾第 8 篇遗留项：`Dockerfile` 与 CI Go 版本对齐、`controller.go` 注释错别字、`enable_thinking` 参数可配置化、`Leader Election` 与指标暴露。
