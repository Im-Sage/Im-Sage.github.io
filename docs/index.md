---
layout: home

hero:
  name: "Sage's Tech Notes"
  text: "Go 后端与云原生工程实践"
  tagline: 聚焦高并发缓存治理、PostgreSQL 调优、Kubernetes 工程化与控制器开发复盘
  actions:
    - theme: brand
      text: CloudTask 项目复盘
      link: /cloudtask/cache-and-concurrency
    - theme: alt
      text: K8s Agent 专题
      link: /k8s-agent/informer-workqueue

features:
  - title: 缓存一致性、singleflight 与限流容灾
    details: CloudTask 第 1 篇：高并发读写链路下的缓存更新策略、防击穿合并与多级限流降级实践。
    link: /cloudtask/cache-and-concurrency
    linkText: 阅读第 1 篇
  - title: 多副本布隆隐患与 PG 锁/索引排查
    details: CloudTask 第 2 篇：分布式多副本场景下布隆过滤器状态漂移分析，以及 PostgreSQL 锁冲突与索引优化复盘。
    link: /cloudtask/bloom-and-postgres
    linkText: 阅读第 2 篇
  - title: K8s 部署、安全基线与 CI/CD 闭环
    details: CloudTask 第 3 篇：从容器镜像瘦身、Pod 安全上下文到自动化构建部署的云原生交付闭环。
    link: /cloudtask/k8s-and-cicd
    linkText: 阅读第 3 篇
  - title: client-go 控制器与异常诊断设计
    details: K8s Agent 第 4 篇：基于 Informer 与 Workqueue 的事件驱动架构、内部全链路拆解及 Kind 集群实测排障复盘。
    link: /k8s-agent/informer-workqueue
    linkText: 阅读第 4 篇
  - title: 诊断现场采集：Pod Summary、Events 与末尾 Logs
    details: K8s Agent 第 5 篇：拆解 podSummary 缓存提取、podEvents 按 UID 分页与内存保护、podLogs 16KB 滑动窗口及实测日志复盘。
    link: /k8s-agent/evidence-collector
    linkText: 阅读第 5 篇
  - title: 原生 HTTP Tool Calling 闭环：自主取证与推理
    details: K8s Agent 第 6 篇：零第三方 SDK 实现 OpenAI 协议多轮工具调用闭环、防越权参数校验、podLogs UID 复核，以及 Gemini 3.5 实测与 thought_signature 排坑复盘。
    link: /k8s-agent/openai-tool-calling
    linkText: 阅读第 6 篇
  - title: 故障归类、冷却去重、指数退避重试与 Webhook 闭环
    details: K8s Agent 第 7 篇：基于 fault 指纹归一化防跳变去重、DeleteFunc 墓碑清理与串行化防护、2m 冷却与有上限指数退避重试、Webhook 解耦通知，以及 Day 4 冒烟测试与 qwen4-max 实测复盘。
    link: /k8s-agent/cooldown-retry-webhook
    linkText: 阅读第 7 篇
  - title: 自动化测试、集群内认证、最小 RBAC 与容器化 CI 闭环
    details: K8s Agent 第 8 篇：修复 delayingQueue 早期唤醒吞重试竞态、补齐 controller/llm 离线测试（含 testing/synctest）、支持 InClusterConfig 与最小只读 RBAC，完成 scratch 多阶段镜像、GitHub Actions CI 及部署排坑复盘。
    link: /k8s-agent/testing-rbac-ci
    linkText: 阅读第 8 篇
  - title: 双项目联动演练：CloudTask 隔离故障注入与集群内全链路闭环
    details: K8s Agent 第 9 篇：排查 Windows 排除端口段并无损恢复 kind 访问、实测最小只读 RBAC 边界，完成 batch/v1 Job 隔离故障注入、401 排坑与 qwen4-max 两轮 Tool Calling 闭环，并附基于真实日志的 Informer/DeltaFIFO/Workqueue/Cooldown 综合面试验收。
    link: /k8s-agent/dual-project-drill
    linkText: 阅读第 9 篇
---
