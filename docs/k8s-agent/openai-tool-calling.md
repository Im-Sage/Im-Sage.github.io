---
title: 原生 HTTP Tool Calling 闭环：让诊断 Agent 自主取证与推理
description: K8s Agent 第 6 篇：零第三方 SDK 基于 net/http 实现原生 OpenAI Chat Completions Tool Calling 闭环，拆解四重协议校验、runTool 参数防线、podLogs UID 复核，以及接入 Gemini 3.5 的 thought_signature 排坑与 Kind 实测复盘
---

# 原生 HTTP Tool Calling 闭环：让诊断 Agent 自主取证与推理

> [!NOTE]
> 本文为 **K8s Agent 专题** 第 6 篇，对应 `k8s-diag-agent` 第三阶段（`feat/openai-tool-calling` 分支）的实现。文章拆解了新增的 `llm.go` 以及 `controller.go`、`collector.go` 的联动改造，并复盘了在本地 Kind 集群对接 Gemini OpenAI 兼容端点完成多轮自动取证与诊断输出的真实过程。

## 1. 承接第 5 篇：从“全量日志打印”升级为“按需取证闭环”

在[第 5 篇](/k8s-agent/evidence-collector)中，`collector.go` 已经能替运维人员自动采集 `podSummary`、`podEvents` 与 `podLogs`。但当时 `collectEvidence` 采取的是**固定串行全量输出**：不管什么故障，都先把摘要、事件、当前日志和上一次日志全部拉一遍并直接打印到控制台。

如果要把这些现场数据交给大模型做根因分析，直接把“第 5 篇的采集结果一股脑塞进单轮 Prompt”会带来三个明显问题：
1. **无效上下文与 Token 浪费**：比如 `Unschedulable` 调度失败根本没有容器运行日志，而某些非重启型容器不需要拉 `previous=true`；
2. **缺乏动态决策与兜底能力**：当首选日志没拿到线索（例如刚切换容器状态）或某项工具返回错误时，单轮请求无法让模型决定是否换个参数继续补查；
3. **缺少结构化约束与事实门禁**：我们希望最终得到的不是一段随意发挥的自然语言，而是包含**中文根因**、**真实证据来源**和**下一步只读建议**的严格 JSON。

第三阶段的核心，就是把 `podSummary`、`podEvents`、`podLogs` 包装成大模型可按需调用的 **3 个只读工具**，通过**原生 OpenAI Chat Completions HTTP 协议**跑通“模型点菜 → 本地取证 → 回传上下文 → 模型收敛结论”的多轮闭环。

---

## 2. 总体闭环设计与双模式降级

在代码接入上，第三阶段没有强绑定大模型——如果未启用 LLM，控制器依然可以无缝退回到第二阶段的纯取证模式：

![k8s-diag-agent 第三阶段：原生 OpenAI HTTP Tool Calling 诊断闭环](/images/diag-agent-tool-loop.svg)

整条链路在 `controller.go` 中只做了两处自然衔接：
1. **`runController` 启动期加载配置**：在启动 `SharedInformerFactory` 之前先调用 `loadLLM()`。若 `DIAG_MODEL` 环境变量为空，返回 `(nil, nil)` 并打印降级日志，完全沿用第 5 篇的 `collectEvidence`；若 `DIAG_MODEL` 非空但 `OPENAI_BASE_URL` 非法，则在监听集群前立即快速失败（Fail-Fast）。
2. **`syncPod` 按模式分流与容错**：
   - `c.llm == nil`：调用 `c.collectEvidence(ctx, pod, container)`；
   - `c.llm != nil`：调用 `c.diagnose(ctx, pod, container, reason)`。若非外部上下文取消（`ctx.Err() == nil`）的模型侧失败（如上游接口 `503`），记录 `slog.Error` 后**返回 `nil`**，避免在当前未配置 `MaxRequeues` 的 `workqueue` 上无限延迟重试拖垮队列。

---

## 3. 原生 OpenAI HTTP 协议封装（`llm.go`）

本项目只调用一个外部模型接口（`POST .../chat/completions`），因此没有引入重型第三方 OpenAI SDK 或额外的 HTTP 客户端库，而是直接采用 Go 标准库 `net/http` + `encoding/json` 实现，保持 `go.mod` 零多余依赖且对超时、内存上限和协议细节拥有完全控制权。

*(注：标准库 `net/http` 在这里做的是主动向外发请求的 HTTP Client，与 Gin 这类用于监听端口接收请求的 Web Server 框架职责完全相反。)*

### 3.1 `loadLLM`：环境变量校验与兼容端点拼接

`loadLLM` 从环境变量读取三个配置项：
- `DIAG_MODEL`：使用的模型名（留空则关闭大模型诊断）；
- `OPENAI_BASE_URL`：校验必须是 `http` 或 `https`、存在 `Host`、且不含 Query / Fragment / UserInfo，随后去掉末尾斜杠并固定拼接 `/chat/completions`；
- `OPENAI_API_KEY`：鉴权密钥（允许为空，仅在非空时设置 `Authorization: Bearer ...` 请求头，方便对接本地无鉴权推理网关）。

### 3.2 `chat`：单轮请求构造、限额读取与四重协议校验

`(l *llmClient) chat(ctx context.Context, history []message, round int) (message, error)` 负责执行**单轮**非流式 HTTP 请求并返回这一轮的 `assistant` 消息，核心机制分为三部分：

1. **按轮次控制工具权限（`maxToolRounds = 3`）**：
   - 第 `1~3` 轮：请求体注入 `tools`（声明 `pod_summary`、`pod_events`、`pod_logs` 三个 JSON Schema）；且在 `round == 1` 时强制设置 `"tool_choice": "required"`，避免模型不取证直接凭空瞎猜；
   - 第 `4` 轮（`round > maxToolRounds`）：请求体**不再附带 `"tools"`**，从协议上切断工具调用入口，迫使模型基于前几轮拿到的全部事实直接输出最终 JSON。

2. **防内存打爆的响应读取（`maxResponseBytes = 256 << 10`）**：
   ```go
   // 多读取一个字节，用于判断响应是否超出上限。
   body, err := io.ReadAll(
   	io.LimitReader(resp.Body, maxResponseBytes+1),
   )
   if err != nil {
   	return message{}, fmt.Errorf("read chat response: %w", err)
   }
   if resp.StatusCode != http.StatusOK {
   	return message{}, fmt.Errorf("chat HTTP %d: %s", resp.StatusCode, clipText(string(body), 512))
   }
   if len(body) > maxResponseBytes {
   	return message{}, fmt.Errorf("chat response exceeds %d bytes", maxResponseBytes)
   }
   ```
   使用 `io.LimitReader(..., maxResponseBytes+1)` 是经典的流式大小截断保护：既不会把异常大包全量读进内存，又能通过“是否多读出了第 `256KB + 1` 个字节”精准判定超限；非 `200` 状态码则截断前 512 字节报错方便排障。

3. **响应外壳与协议一致性的四重校验**：
   反序列化时仅声明业务所需的 `Choices[0].Message` 与 `Choices[0].Finish`（Go 的 `json.Unmarshal` 会自动忽略 `id`、`usage` 等多余字段），接着依次检验：
   - `len(result.Choices) > 0` 且 `Message.Role == "assistant"`；
   - `choice.Finish` 只能是 `"stop"` 或 `"tool_calls"`（拒绝因 `length` 输出截断或风控拦截导致的残缺内容）；
   - `(choice.Finish == "tool_calls") == (len(choice.Message.Calls) > 0)`，确保结束原因与工具调用数组状态严格一致。

> [!TIP]
> **理解协议的两层边界**：`choices`、`message`、`role`、`finish_reason`、`tool_calls` 属于 **OpenAI HTTP API 服务端组装的固定外壳**，结构确定可预测；真正由大模型自由生成、不可控的是 **`message.Content` 字符串** 和 **`toolCall.Function.Arguments` 字符串**——因此这两部分必须在使用前做严格解析与内容校验。

---

## 4. 本地工具调度防线与 `podLogs` 身份复核

### 4.1 `runTool`：不信任模型的任何输入

模型返回的 `call.Function.Arguments` 只是字符串（例如 `"{}"` 或 `"{\"previous\":true}"`）。`runTool` 在分发前设置了两层防线：

```go
var args map[string]json.RawMessage

if err := json.Unmarshal([]byte(call.Function.Arguments), &args); err != nil || args == nil {
	return "", fmt.Errorf("arguments must be a JSON object")
}
```

- **为什么同时写 `err != nil || args == nil`？**  
  如果模型返回 `"null"`，Go 的 `json.Unmarshal([]byte("null"), &args)` 不会报错（`err == nil`），而是保持 `args == nil`；而合法空对象 `"{}"` 会分配出非 `nil` 的空 map。加上 `args == nil` 才能准确拒绝 `"null"`。
- **为什么 value 用 `json.RawMessage` + `*bool` 校验 `previous`？**  
  `json.RawMessage`（底层 `[]byte`）会把参数值的原始 JSON 片段原封不动截下来（区分 `true` 与 `"true"`）。在 `pod_logs` 分支中使用 `var previous *bool` 并校验 `len(args) == 1`、`json.Unmarshal(...) == nil` 且 `previous != nil`，从而同时拦截缺失 `previous`、多余未知参数、`"previous": null` 和 `"previous": "true"` 等异常传参。
- **作用域权限彻底隔离**：  
  在 `toolSchema` 中刻意不暴露 `namespace`、`pod`、`container` 参数——目标 `pod` 与 `container` 永远由当前 Worker 传入 `runTool` 锁定。即便Pod 日志里被恶意写入提示词注入文本，模型也无法越权去查询其他命名空间或其他 Pod 的敏感日志。

### 4.2 `collector.go` 联动升级：`podLogs` 增加 Pod UID 复核

在第 5 篇我们提到过：`podEvents` 可以通过 `involvedObject.uid` 精准锁定当前 Pod 实例。但 Kubernetes 的日志接口 `Pods(pod.Namespace).GetLogs(pod.Name, ...)` **协议上只支持按 `namespace + pod.Name` 查询，不支持传 `UID`**。

一旦遇到 `StatefulSet` 这类固定名字的 Pod 在诊断中途被删除并重建同名新 Pod，按 `pod.Name` 拉回来的日志其实是**新 Pod 的日志**，而 `podSummary` 与 `podEvents` 还是**旧 Pod 的快照**——把两代不同实例的证据拼在一起喂给大模型极易误导根因判定。

因此本次在 `collector.go` 的 `podLogs` 读完日志流后、`return` 之前新增了一次身份复核：

```go
// 日志接口按 Pod 名称查询，读取后复核资源身份。
current, err := c.client.CoreV1().
	Pods(pod.Namespace).
	Get(ctx, pod.Name, metav1.GetOptions{})
if err != nil {
	return "", fmt.Errorf("verify pod identity: %w", err)
}

if current.UID != pod.UID {
	return "", fmt.Errorf("pod UID changed during log collection")
}
```

只要原 Pod 已被删掉（`Get` 失败）或已被同名新 Pod 顶替（`current.UID != pod.UID`），宁可报错丢弃这批日志，也不让跨代数据污染模型推理。

---

## 5. `diagnose` 多轮闭环调度细节

`(c *Controller) diagnose` 为每次诊断创建独立的作用域与上下文：

1. **双层超时控制**：`ctx, cancel := context.WithTimeout(parent, diagnosisTimeout)` 配合 `defer cancel()`，既保证单次诊断总耗时不超过 `45s`，又能在进程收到 `SIGINT`/`SIGTERM` 取消 `parent` 时立刻中断正在等待的 HTTP 请求与 K8s 查询。
2. **4 种消息角色与独立 `history`**：
   - 初始化时放入 `system`（规则与 JSON 输出格式约束）和 `user`（`pod=... uid=... phase=... container=... reason=...` 初始故障工单）；
   - 后续每轮先把模型返回的 `reply`（`role="assistant"`，含 `Calls`）原样 `append` 进 `history`；
   - 再遍历 `reply.Calls`（单轮最多允许 `maxCallsPerRound = 4` 次调用），执行 `runTool` 后手动构造 `message{Role: "tool", CallID: call.ID, Content: output}` 追加回 `history`。
3. **`seen[call.ID]` 协议唯一性防护**：使用 `seen := make(map[string]bool)` 记录本场诊断出现过的所有 `call.ID`，一旦发现 `call.Type != "function"`、`call.ID == ""` 或同一 ID 重复出现，立即终止报错，防止 `tool_call_id` 撞车。
4. **工具失败降级喂回模型 + 成功取证门禁**：如果某次 `runTool` 失败，不直接打断整场诊断，而是把 `"tool error: " + clipText(err.Error(), 512)` 作为工具输出回传给模型，让模型如实知道某项取证失败；只有当 `runTool` 成功时才执行 `successes++`。最终模型停止调用工具时，必须先满足 `successes > 0`，再解析并校验 `diagnosis` 的 `RootCause`、`Evidence`（至少一条非空事实）、`NextCheck` 均非空白。

---

## 6. Gemini API 联调踩坑与 Kind 实测复盘

测试环境依旧使用本地 `kind-cloudtask-dev` 集群，并通过 Google AI Studio 提供的 Gemini OpenAI 兼容端点接入：

```powershell
$env:OPENAI_BASE_URL = "https://generativelanguage.googleapis.com/v1beta/openai"
$env:OPENAI_API_KEY  = "<GEMINI_API_KEY>"
$env:DIAG_MODEL      = "gemini-3.5-flash-lite"
```

### 6.1 联调过程中踩到的两个真实兼容坑

1. **模型版本下线（`HTTP 404`）**：最初按常规经验填了 `gemini-2.5-flash`，第 1 轮直接返回 `404 NOT_FOUND`，提示该模型已不再向新用户开放并建议切换为 `gemini-3.5-flash-lite`。更新 `$env:DIAG_MODEL` 后第 1 轮立刻顺利连通。
2. **第 1 轮成功、第 2 轮突然报 `HTTP 400: missing a thought_signature`**：
   切换到 `gemini-3.5-flash-lite` 后，第 1 轮模型正常并发请求了 `pod_summary`、`pod_events`、`pod_logs`（且全部返回 `ok=true`），但第 2 轮把 `history` 发回给 Gemini 时却报错：
   ```text
   round 2: chat HTTP 400: Function call is missing a thought_signature in functionCall parts.
   ```
   **原因定位**：Gemini 3+ 系列推理模型在返回 `tool_calls` 时，会在每个 `tool_call`（以及部分场景的消息体）上附带扩展字段 `"extra_content": {"google": {"thought_signature": "..."}}` 来维持跨轮思考签名；而我们最初的 `toolCall` 和 `message` 结构体未声明该字段，导致 `json.Unmarshal` 时静默丢弃了它，下一轮回传 `reply` 时触发了服务端签名校验失败。  
   **修复方式**：在 `toolCall` 与 `message` 中分别补上一行零副作用透传字段：
   ```go
   ExtraContent json.RawMessage `json:"extra_content,omitempty"`
   ```
   对接 Gemini 时完整保留并原样回传 `extra_content`；对接标准 OpenAI / DeepSeek 等不含该字段的接口时值为 `nil`，`omitempty` 会自动省略，完全保持兼容。

### 6.2 Kind 集群实测与全链路日志复盘

重新编译后启动 `.\k8s-diag-agent.exe -context kind-cloudtask-dev -namespace cloudtask-dev -workers 3`，随后创建一个模拟数据库连接拒绝并退出码为 `3` 的崩溃 Pod `diag-day3`：

```powershell
kubectl run diag-day3 `
    --context kind-cloudtask-dev `
    -n cloudtask-dev `
    --image=busybox:1.36 `
    --restart=Always `
    --command -- sh -c 'echo Starting application; echo ERROR: PostgreSQL connection refused at 10.96.10.20:5432; echo FATAL: Database initialization failed; exit 3'
```

实测捕获到的完整日志如下（节选关键阶段）：

```text
time=2026-12-17T16:02:58.754+08:00 level=INFO msg="tool calling enabled" model=gemini-3.5-flash-lite timeout=45s
time=2026-12-17T16:02:58.854+08:00 level=INFO msg="informer cache synced" cached_pods=6

# —— 1. 首次触发刚好遇到上游 503，优雅降级不卡队列 ——
time=2026-12-17T16:03:12.510+08:00 level=WARN msg="abnormal pod detected" worker=1 key=cloudtask-dev/diag-day3 uid=613fa064-0171-4152-800f-de7c5ed6234a phase=Running reason="diag-day3: Error (exit=3)" container=diag-day3
time=2026-12-17T16:03:13.887+08:00 level=ERROR msg="diagnosis failed" worker=1 key=cloudtask-dev/diag-day3 uid=613fa064-0171-4152-800f-de7c5ed6234a error="round 1: chat HTTP 503: [{\n  \"error\": {\n    \"code\": 503,\n    \"message\": \"This model is currently experiencing high demand...\",\n    \"status\": \"UNAVAILABLE\"\n  }\n}\n]"

# —— 2. 紧接着第 2 次事件到达，完整跑通 3 工具取证并精准定位根因 ——
time=2026-12-17T16:03:13.887+08:00 level=WARN msg="abnormal pod detected" worker=1 key=cloudtask-dev/diag-day3 uid=613fa064-0171-4152-800f-de7c5ed6234a phase=Running reason="diag-day3: Error (exit=3)" container=diag-day3
time=2026-12-17T16:03:14.726+08:00 level=INFO msg="tool result" key=cloudtask-dev/diag-day3 round=1 tool=pod_summary call_id=call_14897753547982448876 ok=true bytes=787
time=2026-12-17T16:03:14.781+08:00 level=INFO msg="tool result" key=cloudtask-dev/diag-day3 round=1 tool=pod_logs call_id=call_14897753547982448185 ok=true bytes=209
time=2026-12-17T16:03:14.785+08:00 level=INFO msg="tool result" key=cloudtask-dev/diag-day3 round=1 tool=pod_events call_id=call_14897753547982447494 ok=true bytes=655
time=2026-12-17T16:03:16.241+08:00 level=INFO msg="diagnosis complete" worker=1 key=cloudtask-dev/diag-day3 uid=613fa064-0171-4152-800f-de7c5ed6234a root_cause="应用程序无法连接到 PostgreSQL 数据库（地址 10.96.10.20:5432），导致初始化失败并以退出码 3 终止。" evidence="[pod_summary 显示容器退出码为 3，重启次数为 1 pod_logs (previous=true) 显示日志：ERROR: PostgreSQL connection refused at 10.96.10.20:5432 和 FATAL: Database initialization failed]" next_check="检查集群中对应 PostgreSQL 服务的运行状态、Endpoints 以及网络策略或 DNS 配置。"

# —— 3. 进入 CrashLoopBackOff 后再次验证（含 previous=true 取证） ——
time=2026-12-17T16:03:16.241+08:00 level=WARN msg="abnormal pod detected" worker=1 key=cloudtask-dev/diag-day3 ... reason="diag-day3: CrashLoopBackOff" container=diag-day3
time=2026-12-17T16:03:16.857+08:00 level=INFO msg="tool result" key=cloudtask-dev/diag-day3 round=1 tool=pod_summary ... ok=true bytes=891
time=2026-12-17T16:03:16.863+08:00 level=INFO msg="tool result" key=cloudtask-dev/diag-day3 round=1 tool=pod_events ... ok=true bytes=655
time=2026-12-17T16:03:16.869+08:00 level=INFO msg="tool result" key=cloudtask-dev/diag-day3 round=1 tool=pod_logs ... ok=true bytes=209
time=2026-12-17T16:03:18.170+08:00 level=INFO msg="diagnosis complete" worker=1 key=cloudtask-dev/diag-day3 ... root_cause="容器启动失败，因为无法连接到 PostgreSQL 数据库（地址 10.96.10.20:5432），触发退出码 3 并导致 CrashLoopBackOff" ...

# —— 4. 日志不可用时严格触发反幻觉：如实输出“根因未确认” ——
time=2026-12-17T16:03:26.535+08:00 level=WARN msg="abnormal pod detected" worker=2 key=cloudtask-dev/diag-day3 ... reason="diag-day3: Error (exit=3)" container=diag-day3
time=2026-12-17T16:03:27.363+08:00 level=INFO msg="tool result" key=cloudtask-dev/diag-day3 round=1 tool=pod_summary ... ok=true bytes=787
time=2026-12-17T16:03:27.367+08:00 level=INFO msg="tool result" key=cloudtask-dev/diag-day3 round=1 tool=pod_events ... ok=true bytes=655
time=2026-12-17T16:03:27.373+08:00 level=INFO msg="tool result" key=cloudtask-dev/diag-day3 round=1 tool=pod_logs ... ok=true bytes=115
time=2026-12-17T16:03:28.734+08:00 level=INFO msg="diagnosis complete" worker=2 key=cloudtask-dev/diag-day3 ... root_cause=根因未确认 evidence="[pod_summary 显示容器 diag-day3 退出码为 3，重启次数为 2，当前状态为 Terminated (Error) pod_events 显示容器反复启动失败并触发 BackOff pod_logs 提示无法获取上一个终止实例的容器日志]" next_check="检查 Pod 的详细定义或镜像入口命令配置，确认退出码 3 的业务含义。"

# —— 5. Ctrl+C 优雅退出 ——
time=2026-12-17T16:03:33.393+08:00 level=INFO msg="shutdown signal received"
time=2026-12-17T16:03:33.393+08:00 level=INFO msg="worker stopped" worker=2
time=2026-12-17T16:03:33.393+08:00 level=INFO msg="worker stopped" worker=1
time=2026-12-17T16:03:33.393+08:00 level=INFO msg="worker stopped" worker=3
time=2026-12-17T16:03:33.393+08:00 level=INFO msg="controller stopped"
```

这次实测一次验证了四个核心设计：
1. **端到端闭环可用**：两轮完成取证与中文结构化输出，准确命中 `PostgreSQL 10.96.10.20:5432` 连接拒绝与 `exitCode=3`；
2. **上游高可用容错**：在 `16:03:13` 遇到接口 `503` 时没有崩溃也没有堵死队列，下一个事件立即恢复正常；
3. **Anti-Hallucination（反幻觉）生效**：在 `16:03:27` 这轮中，容器正处于状态切换瞬间，`pod_logs` 仅拿回 `115` 字节（提示无法获取上一个终止实例日志，而不是 `209` 字节日志正文），模型严格遵守了 `systemPrompt`，没有编造数据库结论，而是如实输出 `root_cause=根因未确认`；
4. **重复触发暴露出的下一个演进需求**：短短 14 秒内同一个 Pod（`diag-day3`）因状态在 `Error (exit=3)` 与 `CrashLoopBackOff` 间来回跳变触发了 4 次诊断调用——这正是下一阶段需要补齐的诊断冷却/防抖重点。

---

## 7. 当前边界与下一步计划

第三阶段已经跑通了零第三方 SDK 的原生 HTTP Tool Calling 诊断闭环，接下来可以围绕稳定性与工程可用性继续演进：

- [ ] **按 `pod.UID` 增加诊断冷却与状态指纹去重**：避免处于 `CrashLoopBackOff` 的 Pod 在短时间内因状态反复切换连续调用大模型，既节省 Token 也降低上游限流（503/429）概率。
- [ ] **增强模型输出容错（Markdown 围栏剥离 / JSON Mode）**：在解析 `reply.Content` 前兼容剥离模型偶尔附加的 ```` ```json ... ``` ```` 代码围栏，并视模型兼容性在终轮按需补充 `response_format`。
- [ ] **完善跨资源取证工具与 `README.md` 同步**：如在 `pod_logs(previous=true)` 拿到“无法获取日志”提示时引导补查 `previous=false`，补充 `Service`/`Endpoints` 或 `Node` 只读查询工具，以及更新项目文档与环境变量配置说明。
