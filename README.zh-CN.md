<p align="center">
  <a href="https://samuelsupe.github.io/AgentCD/zh/"><img src="docs/assets/agentcd.png" width="100%" alt="AgentCD — 让 AI Agent 在 Kubernetes 上持续交付"></a>
</p>

<p align="center">
  <a href="https://samuelsupe.github.io/AgentCD/zh/#demo"><strong>体验交互演示</strong></a> ·
  <a href="docs/zh/quickstart.md">快速上手</a> ·
  <a href="https://samuelsupe.github.io/AgentCD/zh/docs/">中文文档</a> ·
  <a href="https://github.com/SamuelSupe/AgentCD/releases/tag/v1.2.2">下载 v1.2.2</a> ·
  <a href="README.md">English</a>
</p>

**AgentCD** 是为外部 AI Agent 构建的 Kubernetes 持续交付控制面，使用 Go 开发，同时支持无状态应用、人类把关的有状态工作负载（`StatefulSet`、Operator `CustomResource`、`DaemonSet`）以及基于不可变 OCI 制品的 `ManifestBundle` 基础设施清单。Agent 可以发现集群、预览变更、逐步放量，并在断线后接着处理同一次发布。

业务是否达标，由你的 Agent 查询独立观测平台后判断。AgentCD 负责复核权限、执行已确认的计划、检查 Kubernetes 资源并记录结果。控制面无需模型密钥、观测平台查询凭据或独立数据库。

> **流量切到 25% 时，Agent 失联了怎么办？** 门禁保留原来的截止时间，其他获授权的 Agent 可以接管。到期后，控制器按策略暂停或回退。[试一次门禁超时 →](https://samuelsupe.github.io/AgentCD/zh/?scenario=timeout#demo)

## 完成第一次发布

在 Linux 中准备 Git、Go 1.27.5 或更高版本、Docker、Kind、kubectl、GNU Make、Bash、OpenSSL、curl、jq 和 Python 3.9 或更高版本。macOS 上可在 OrbStack 的 Linux 虚拟机内运行。有现成集群时，可直接按[安装指南](docs/zh/operations.md)选择 AMD64 或 ARM64 发行包。

```bash
git clone --branch v1.2.2 --depth 1 https://github.com/SamuelSupe/AgentCD.git
cd AgentCD
make demo-agent
```

在同一个 Linux 终端执行输出中的 `source …/env.sh` 命令，然后查看示例应用和首次发布计划。

```bash
agentctl identity get
agentctl app list
agentctl app inspect shop/catalog --view summary
agentctl artifact list shop/catalog
agentctl release plan shop/catalog --release-version v1
```

以上命令停在预览阶段。按 **[首次发布教程](docs/zh/quickstart.md)** 提交确认过的计划摘要，从外部验证示例服务，并检查版本是否转正。请保留 `make demo-agent` 打印的集群清理命令。

## 把交付任务交给 Agent

通过标准输入输出启动 `agentctl mcp`，或使用 [CLI 技能](skills/agentcd-cli/SKILL.md)和 [HTTP 接口](docs/zh/api.md#http-调用)。[MCP 技能](skills/agentcd-mcp/SKILL.md)说明了如何找回结果不明的请求，以及如何根据服务端返回的可用动作继续发布。

> 将 shop/catalog 发布到 v2。每次放量时，在我们的观测平台对比候选版和稳定版。订单受理率至少要达到 98%，确认不达标就回退。最后报告实际稳定版本和证据引用。

默认 MCP 会话提供 **15 个工具**。启用全部 36 个角色扩展后，共有 **51 个工具**，支持应用接管、重新确认基线、确认模板变更、制品登记、审批、协作、运维、诊断、修复和 ManifestBundle 交付。执行变更前，服务端还会复核权限。

| 步骤 | 工具 | 要核对的内容 |
| --- | --- | --- |
| 发现 | `identity_get` · `app_list` | 集群、调用身份和可见应用 |
| 检查 | `app_inspect` · `artifact_list` | 现场资源、稳定基线、可用版本和漂移 |
| 规划 | `release_plan` | 变更、门禁、审批要求和回退范围 |
| 执行 | `release_submit` · `operation_submit` | 确认过的发布摘要，或单项操作的授权 |
| 决策 | `run_context` · `run_decide` · `run_control` | 门禁、截止时间、证据、控制权和剩余步骤 |
| 确认或恢复 | `release_history` · `release_rollback` · `request_get` | 实际生效版本、恢复状态和原始请求 |
| 跨会话续办 | `agent_inbox` · `inbox_ack` | 待处理事项和每个应用的事件进度 |

```bash
agentctl skill get mcp
agentctl schema run_decide
agentctl schema --all
agentctl openapi
```

## 发布中有哪些保护

- **已有应用**。按[现场基线接管](docs/zh/onboarding.md)，无需重启 Pod——支持多端口与已有 `LoadBalancer` 蓝绿入口、`externalTrafficPolicy: Local` 节点覆盖校验以及 Sidecar 容器保留。可以从 CI 登记绑定摘要的制品，也可轮询 OCI 仓库。
- **紧急更新后**。逐个独立核实后端实际运行的版本，再用 [`app_rebaseline`](docs/zh/onboarding.md#重新确认已接管应用的基线) 确认新基线，无需重启 Pod 或切换流量。旧基线保留在审计记录中，不能直接回退。
- **外部变更模板后**。用 [`app_reconcile_template`](docs/zh/onboarding.md#确认已接管应用的模板变更) 记录新增的 HTTP 启动探针、[经摘要审核的 exec 启动探针](docs/zh/onboarding.md#审核-exec-启动探针)或只读遥测 Secret 挂载。可保留当前版本，也可同时确认一致的制品版本变更。
- **每次流量切换与生命周期钩子**。蓝绿切换和灰度阶段都要求显式决策，流量到达 100% 后仍要确认。支持基于管理员审批 Kubernetes Job 的[发布生命周期钩子](docs/zh/applications.md#发布生命周期钩子)（`preDeploy`、`postDeploy`、`prePromote`、`postPromote`、`postRollback`），具备锚定切流截止时间、fail-closed 判定和防循环回退验证。查看 [v1 → v2 → v3 → 回退 v2 → v4](docs/zh/applications.md) 的连续发布过程。
- **跨会话执行与多通道通知**。[交接任务](docs/zh/autonomy.md)保留原截止时间。Agent 可以按请求 ID 找回结果，消费持久化事件，通过声明式 [`NotificationPolicy`](docs/zh/maintenance.md#通知策略与飞书投递) 向飞书、Slack、钉钉、企业微信及通用 HTTPS Webhook 扇出通知（共用 SSRF 防护），并查看[漂移修复预览](docs/zh/maintenance.md)。
- **人类把关的有状态交付与基础设施清单包**。采用[零写权 AI 副驾 + 人类持最终钥匙](docs/zh/stateful.md)模式，支持 `StatefulSet` 分区灰度（`strategy: partition`）、Operator 托管 `CustomResource` 白名单 SSA（`strategy: operator`）、`DaemonSet` `OnDelete` 分波升级（`strategy: wave`）、Day-2 运维 Job 提案以及不可变 OCI `ManifestBundle` 交付——硬性禁止读写明文 `v1/Secret`、GVK `"*"` 通配和删除 PVC/PV/Namespace/CRD，并提供双面板 `agentctl review` 与只读 `agentctl discover`。
- **恢复边界**。[回退](docs/zh/workflows.md#回退)恢复单 Service 或多 Service 受管 Kubernetes 资源。数据库迁移等外部效果需要单独核验，必要时执行补偿。

一次发布可以同时返回 `deliveryOutcome=Restored`、`resourceVerification=Passed`、`businessVerdict=Failed`。这表示 Agent 判定候选版业务不达标，平台已经成功恢复并核验原有资源。业务是否恢复仍需 Agent 从外部确认。

## 构建与验证

| 命令 | 用途 |
| --- | --- |
| `make build` / `make image` | 构建 `agentcd` 和 `agentctl`，或本地控制器镜像 |
| `make verify` | 检查格式、模块、vet，执行单元测试和竞态检测 |
| `make e2e` | 在两个隔离的 Kind 集群验证发布与恢复 |
| `make e2e-hooks` | 在 Kind 集群验证预览入口、钩子证据丢失及回退 |
| `make e2e-rebaseline` | 在 Kind 集群验证紧急更新后的基线确认，覆盖主容器独用和双容器共享版本两种情况 |
| `make e2e-reconcile-template` | 在 Kind 验证模板审批、流量保持、漂移检测及后续发布和回退 |
| `make e2e-exec-startup` | 在 Kind 验证 exec 探针摘要、审批边界及后续发布 |
| `make e2e-stateful` | 在 Kind 验证 StatefulSet 人工审批、DaemonSet 分波发布与 Operator 资源更新 |
| `make e2e-bundle` | 使用本地仓库（`AGENTCD_REGISTRY_BIN`）验证 OCI 清单包应用、手动清理与回退 |
| `make e2e-argocd` | [与真实 Argo CD 双向交接](docs/zh/verification.md#真实-argo-cd-双向交接)，验证换主、回退和交还后的 Git 更新 |
| `make e2e-replacement` | 验证预授权环境、CI 模板变更、客户端恢复、HPA 和可选真实 KEDA |
| `make site-check` | 构建双语文档站，检查接口查询、链接和演示 |
| `make package-all` | 生成 Linux 发行包、源码、技能、静态站、接口契约和校验文件 |

**1.2.2** 在 1.2.1 基础上完成控制面生态泛化与第三轮正确性加固——抽离共享 SSRF/DNS 重绑定防护包（`internal/egress`），在 `feishu` 与增强版通用 `webhook` 之外内置 `slack`、`dingtalk` 与 `wecom` 通知通道，将 `TemplatePolicy` 泛化为通用 `readonlySecretMounts`（支持 `secret-items-digest`），扩展 Operator CR 多路径 `managedFields`（`versionPath` + `fields[]`），为 `agentctl discover` 新增 Flux 与 Helm 归属探测，沉淀厂商中立的 Feature Flags `FlagProvider` 契约骨架，并进一步加固 `ManifestBundle` 同包 Namespace/CRD `DeferredDryRun` 与准入漂移校验、StatefulSet `PVCIdentityDigest`、Operator CR 条件选择器、`idleSlot`/DaemonSet 可用性护栏以及通知与请求恢复路径（默认 15 个 / 共 51 个 MCP 工具、50 个 HTTP 操作、12 类 CRD）。

启用有状态工作负载、`ManifestBundle`、`spec.autoscaling`、`spec.idleSlot` 或 `spec.templateReconciliation` 前，请先[升级 12 类 CRD、RBAC、两个控制器副本和 CLI](docs/zh/operations.md#主备切换和维护)。详见[验收记录](docs/zh/verification.md)。

每个集群独立运行控制面，流量权重由你部署的 Gateway 实现执行。另见[架构](docs/zh/architecture.md)、[OTLP 导出](docs/zh/observability.md)和[恢复手册](docs/zh/resilience.md)。

## 许可证

[Apache License 2.0](LICENSE)
