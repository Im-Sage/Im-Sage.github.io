---
title: K8s 部署、安全基线与 CI/CD 闭环
description: CloudTask 第 3 篇：Kubernetes 生产部署配置、容器安全基线加固与 GitOps / CI/CD 自动化闭环
---

# K8s 部署、安全基线与 CI/CD 闭环

> [!NOTE]
> 本文为 **CloudTask 项目复盘** 系列第 3 篇，总结从镜像构建、Kubernetes 部署编排到安全基线与自动化交付闭环的工程实践。

## 1. 容器镜像优化与构建规范

- 多阶段构建（Multi-stage Build）：编译环境与运行环境分离，`CGO_ENABLED=0` 静态编译 Go 二进制。
- 基础镜像选型（`distroless` / `alpine`），减小攻击面与镜像体积。
- `.dockerignore` 与构建缓存优化，加速流水线构建。

## 2. Kubernetes 部署与高可用配置

### 2.1 探针与优雅停机

- `startupProbe`、`readinessProbe`、`livenessProbe` 职责拆分与参数调优。
- 优雅停机链路：`SIGTERM` 信号处理、`preStop` Hook 配合 Endpoint 摘除窗口，确保在途请求与数据库/Redis 连接平滑释放。

### 2.2 资源配额与弹性伸缩

- `requests` / `limits` 设定依据与 Go `GOMAXPROCS` 感知（如 `automaxprocs`）。
- 拓扑分布与反亲和性、PDB（PodDisruptionBudget）与 HPA 策略。

## 3. 容器与集群安全基线

- **非 root 运行**：`runAsNonRoot: true`、`runAsUser`、只读根文件系统 `readOnlyRootFilesystem: true`。
- **最小权限原则**：`allowPrivilegeEscalation: false`、`capabilities.drop: ["ALL"]`。
- **敏感信息与网络隔离**：Secret 管理、RBAC 最小权限绑定、NetworkPolicy 限制东西向流量。

## 4. CI/CD 自动化闭环

<!-- 配图可放入 docs/public/images/，例如：![CI/CD 交付流水线](/images/cicd-pipeline.png) -->

- **CI 阶段**：代码 Lint（`golangci-lint`）、单元测试、漏洞扫描、镜像构建与多 tag 推送。
- **CD 阶段**：Manifest / Helm 校验、滚动更新策略、失败自动回滚与状态通知。

## 5. 总结

- 云原生环境下可观测性、可靠性与安全基线的落地清单。
