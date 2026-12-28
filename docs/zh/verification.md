# AgentCD 1.1.0 验收记录

2026 年 12 月 28–29 日在 OrbStack 的 Linux ARM64 虚拟机内验证。工具版本为 Go 1.27.5、Kind 0.30.0、Kubernetes 与 kubectl 1.34.0、Node.js 20+、Python 3.13.7。Go 单元/竞态/属性测试、接口契约、双语文档站及多架构打包均在 v1.1.0 发布树上完整通过；多集群 Kind 端到端套件基线运行于 v1.0.0 核心引擎，并可通过下方命令完整复现。

## 验收范围

| 检查 | 结果 | 已核实的行为 |
| --- | --- | --- |
| Go、竞态与接口契约（v1.1.0） | 通过 | 整合后的 17 文件控制面通过格式、模块完整性、vet、单元与 `-race` 测试，以及双语文档站链接/搜索/契约校验（`make site-check`）。默认 15 个工具，全部 40 个工具和 39 个 HTTP 操作 |
| 安全、稳定性与形式化不变量（v1.1.0） | 通过 | 20 项安全、稳定性与不变量修复，由确定性属性测试套件覆盖 `SEC-01..06`、`STAB-01..06` 与形式化不变量 `CE-4..CE-11`（含独立 TokenReview 客户端限流隔离、单趟计划校验及 100 倍级热路径优化） |
| 多端口与 LoadBalancer 蓝绿接管（Issue #1） | 通过 | 单元、控制器与属性测试覆盖多端口 `ports` 与多 Service `services`、已有 `ClusterIP`/`LoadBalancer` 仅原地补丁选择器、Sidecar 保留、`externalTrafficPolicy: Local`（`requireOverlap`/`preserveNodes`/`anyNode`）及多 Service 逆序回退补偿 |
| 发布生命周期钩子（Issue #2） | 通过 | 单元、策略、执行器属性与控制器测试覆盖 `preDeploy`、`postDeploy`、`prePromote`、`postPromote`、`postRollback`、`JobTemplate.secretRefs`、fail-closed `/dev/termination-log` 解析（`Passed`/`Failed`/`Inconclusive`/`Timeout`，退出码 `75`）、锚定切流截止时间 `cutoverDL` 与零循环 `postRollback` |
| NotificationPolicy 与加签飞书投递（Issue #3） | 通过 | 单元、属性、传输与恢复测试覆盖 `exact`/`label`/`wildcard` 三级路由、`DeliveryApplication.spec.labels`、加签飞书自定义机器人（含 HTTP 200 非零 `code`/`StatusCode` 失败检测）、控制面 Secret 隔离与 `-notification-secrets-dir`、SSRF IP 校验、8 目的地并行扇出、`notification_preview`/`notification_status`/`notification_control` 及向下兼容 `management-v2` 的 `management-v3` 冷备份恢复 |
| 多架构发布打包（v1.1.0） | 通过 | `make package-all` 构建并完成 `linux/arm64` 与 `linux/amd64` 离线包及镜像、源码、技能、双语站点、OpenAPI 与工具契约的 SHA-256 校验 |
| 主流程（Kind E2E 基线） | 通过 | 两个隔离集群。灰度和蓝绿分别走完 v1 → v2 → v3 → 回退 v2 → v4，核对稳定版、配置和入口。v5 业务退化与 v6 HTTP 错误均在外部核实后回退到 v4 |
| 平台接入（Kind E2E 基线） | 通过 | 真实 OCI 仓库、CI 登记、已有应用接管与原选择器恢复。TLS 下的 OTLP/HTTP 和 OTLP/gRPC、Collector 中断和恢复 |
| 生命周期（Kind E2E 基线） | 通过 | 模拟年度轮换，仓库匹配 285 个标签，按测试策略保留 12 个、归档 273 个。另验同摘要重新激活、配置保护、事件顺序、漂移审批与自动修复 |
| 协作与审批（Kind E2E 基线） | 通过 | 双人评审、转交后旧票失效、无缓存工作节点回退、死信重投与迁移 |
| 外部副作用（Kind E2E 基线） | 通过 | 迁移中断后核实回执，任务只派发一次。恢复应用时保留已生效的数据库变更 |
| 节点故障（Kind E2E 基线） | 通过 | 冻结主副本所在工作节点，在另一节点完成原任务。约 12.8 秒完成选主，约 49.3 秒达到连续 10 次读取成功 |
| 运维与规模（Kind E2E 基线） | 通过 | 进程故障、通知、管理冷备份与 etcd 恢复。4 轮共 512 个不同门禁任务，最后待处理命令、待决门禁和未投递通知均为 0 |

在单独的演示集群中按[快速开始](quickstart.md)完成 v1 首发，并以 64 次真实入口请求对模拟 v5 进行抽样。外部客户端拒绝 v5，控制器恢复 v1。最终 `deliveryOutcome=Restored`、`businessVerdict=Failed`、`resourceVerification=Passed`。使用原请求 ID 查到相同运行。

## 复现步骤

先按[快速开始](quickstart.md)准备 Linux 工具，在源码根目录执行。安装支持 Draft 2020-12 的 Python `jsonschema`。将外部二进制路径换成实际绝对路径，`etcdutl` 应与 Kind 节点匹配。集群套件会创建并删除各自的一次性测试集群。涉及节点冻结和数据恢复的测试应在独立 Docker 环境中运行。

```bash
go mod tidy -diff
make verify
make site-check
make package-all
go vet -tags=integration ./...
go test -count=1 -shuffle=on -tags=integration -race -skip '^TestKind' ./...
AGENTCD_PROMETHEUS_BIN=/path/to/prometheus make e2e
export AGENTCD_REGISTRY_BIN=/path/to/registry
export AGENTCD_OTELCOL_BIN=/path/to/otelcol
make e2e-platform
make e2e-maintenance
make e2e-autonomy
make e2e-effects
make e2e-ha
AGENTCD_ETCDUTL_BIN=/path/to/etcdutl make e2e-ops
```

脚本输出当前执行的证据目录。按实际运行获取 `results.jsonl` 与日志。原始记录可能含环境标识和执行细节，请在受控位置保管。

## 如何解读结果

业务样本由演示服务模拟，入口和独立 Prometheus 实际运行。Agent 侧由自动化外部客户端发起查询和决策，本次未重新进行真实大模型自主发布评估。浏览器演示是本地模拟。节点切换时间和规模数据是特定环境下的一次观测，不能据此承诺生产容量或恢复时限。上线前请在目标集群验证 Gateway、私有仓库、身份、外部观测和备份恢复。
