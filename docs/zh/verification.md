# AgentCD 1.0.0 验收记录

2026 年 12 月 28 日在 OrbStack 的 Linux ARM64 虚拟机内验证。工具版本为 Go 1.27.5、Kind 0.30.0、Kubernetes 与 kubectl 1.34.0、Python 3.13.7。使用全新集群和本地镜像。下表记录这次执行的结果，便于复验。

## 验收范围

| 检查 | 结果 | 已核实的行为 |
| --- | --- | --- |
| Go 和接口契约 | 通过 | 格式、模块完整性、vet、单元及竞态测试、随机顺序的集成测试。默认 15 个工具，全部 37 个工具和 36 个 HTTP 操作 |
| 主流程 | 通过 | 两个隔离集群。灰度和蓝绿分别走完 v1 → v2 → v3 → 回退 v2 → v4，核对稳定版、配置和入口。v5 业务退化与 v6 HTTP 错误均在外部核实后回退到 v4 |
| 平台接入 | 通过 | 真实 OCI 仓库、CI 登记、已有应用接管与原选择器恢复。TLS 下的 OTLP/HTTP 和 OTLP/gRPC、Collector 中断和恢复 |
| 生命周期 | 通过 | 模拟年度轮换，仓库匹配 285 个标签，按测试策略保留 12 个、归档 273 个。另验同摘要重新激活、配置保护、事件顺序、漂移审批与自动修复 |
| 协作与审批 | 通过 | 双人评审、转交后旧票失效、无缓存工作节点回退、死信重投与迁移 |
| 外部副作用 | 通过 | 迁移中断后核实回执，任务只派发一次。恢复应用时保留已生效的数据库变更 |
| 节点故障 | 通过 | 冻结主副本所在工作节点，在另一节点完成原任务。约 12.8 秒完成选主，约 49.3 秒达到连续 10 次读取成功 |
| 运维与规模 | 通过 | 进程故障、通知、管理冷备份与 etcd 恢复。4 轮共 512 个不同门禁任务，最后待处理命令、待决门禁和未投递通知均为 0 |

在单独的演示集群中按[快速开始](quickstart.md)完成 v1 首发，并以 64 次真实入口请求对模拟 v5 进行抽样。外部客户端拒绝 v5，控制器恢复 v1。最终 `deliveryOutcome=Restored`、`businessVerdict=Failed`、`resourceVerification=Passed`。使用原请求 ID 查到相同运行。

## 复现步骤

先按[快速开始](quickstart.md)准备 Linux 工具，在源码根目录执行。安装支持 Draft 2020-12 的 Python `jsonschema`。将外部二进制路径换成实际绝对路径，`etcdutl` 应与 Kind 节点匹配。集群套件会创建并删除各自的一次性测试集群。涉及节点冻结和数据恢复的测试应在独立 Docker 环境中运行。

```bash
go mod tidy -diff
make verify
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
