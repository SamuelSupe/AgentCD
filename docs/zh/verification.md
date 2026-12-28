# AgentCD 1.1.1 验收记录

1.1.1 所含修复已通过稳定性回归。测试从 `v1.1.0`（`cc992d5`）开始，在原标签上复现了 MCP 收件箱返回 `503 INVALID_RESPONSE`、主进程暂停后两个副本未能及时恢复就绪等问题。随着修复完成，按影响范围分批复测。下表汇总了多个构建的结果，未用同一个发布二进制文件重跑全部场景。

## 验收范围

2026 年 12 月 29 日在 OrbStack 的 Linux ARM64 虚拟机内验证。工具版本为 Go 1.27.5、Kind 0.30.0、Kubernetes 与 kubectl 1.34.0、Node.js 20、Python 3.13.7。

| 检查 | 验证结果 |
| --- | --- |
| Go 与接口契约 | 模块、格式、vet、单元、属性和竞态检查通过。集成测试打乱顺序并启用竞态检测，与 Kind 测试分开执行。CLI 与 OpenAPI 核对了默认 15 个工具、全部 40 个工具和 39 个 HTTP 操作。 |
| 回归测试 | 确定性测试覆盖 `SEC-01..06`、`STAB-01..06` 和 `CE-4..CE-11`。另验 Sidecar 保留、`externalTrafficPolicy: Local`、多 Service 回退、全部五个钩子阶段及共享切流截止时间。 |
| 通知测试 | 覆盖精确、标签与通配符匹配，使用测试接收端核验飞书加签请求和 HTTP 200 下的业务错误。另验人工隔离后的单条重放，以及 `management-v3` 恢复对 `management-v2` 备份的兼容。 |
| 站点和打包 | 双语站点通过链接、搜索、契约检查和 14 项测试。Linux ARM64 与 AMD64 离线包、源码、技能、站点、OpenAPI 及两份工具契约共 8 项 SHA-256 校验通过。 |

## Kind 稳定性回归

| 场景 | 实测结果 |
| --- | --- |
| 1.1.0 → 1.1.1 滚动升级 | 单节点双副本集群完成主备切换，Deployment UID 不变。等待中的门禁保留了原任务 ID、步骤、截止时间、revision 和 epoch。决策前后重放原请求均命中同一任务，任务仅完成一次，新版 CLI 可读取完成事件。此次未测量升级期间的连续可用性。 |
| 发布与回退 | 双集群主流程产生 70 条验收记录，另有 23 项顶层 Kind 集成测试全部通过。灰度和蓝绿均完成 v1 → v2 → v3 → 回退 v2 → v4。外部客户端通过独立 Prometheus 核实模拟的 v5 业务退化和 v6 HTTP 错误，两次均恢复到 v4。 |
| 接管与连续发布 | 使用 `targetPort: web` 的已有 LoadBalancer 和 ClusterIP 切流时均保留 UID，Service 规格只改变选择器。回退恢复原选择器，再次发布可复用闲置槽。补充测试覆盖两个各含双端口的 Service，在 14 个检查点核对了 84 个 HTTP 响应。 |
| 发布钩子 | 首发和升级时，`postDeploy` 从预览入口读到候选版本。已完成钩子的 Pod 在判定记录前被删除，恢复时返回 `Inconclusive` 和 `INVALID_HOOK_OUTPUT`，阻止切流。切流后检查失败则恢复原版，只执行一次 `postRollback`。 |
| 收件箱与迁移 | MCP 可读取 `NotEvaluated` 完成事件。跨页确认事件后，未决的迁移仍可发现。恢复和应用回退后，SQLite 变更与回执均保留，迁移只派发一次。 |
| 通知恢复 | 补齐首次投递缺失的 Secret 后，按事件 ID 和核实过的路由指纹重放成功。另一个接收端只收到一次，未绑定路由的死信不能批量重放。 |
| 平台和维护 | 验证 OCI 同步、CI 登记、TLS 下的 OTLP/HTTP 和 OTLP/gRPC，以及 Collector 中断和恢复。保留策略在 285 个匹配的 OCI 标签中保留 12 个、归档 273 个。另验审批、自动修复漂移、转交后旧票失效及无缓存工作节点回退。 |
| 进程与节点故障 | 在 Job 执行中分别强杀、暂停和正常终止主进程，每次均沿用原 Job 完成。冻结主副本所在工作节点后，12.8 秒选出新主，47.7 秒时完成连续 10 次成功读取。原任务在节点仍冻结时完成。 |
| 备份与恢复 | 管理备份和 etcd 恢复覆盖 11 类记录。etcd 恢复保留对象 UID 和原决策截止时间，从开始恢复到完成验证耗时 32.6 秒。另一项历史恢复测试补回 3 条缺失记录，并成功重放原请求。 |
| 并发与积压 | 12 个客户端分 4 轮运行 512 个不同门禁任务。在 128 个门禁和 12 个发布等待决策时强制切主，原有决策步骤和截止时间均保留。最终核对 550 条运行记录和 1,094 条请求记录，待处理命令、待决门禁和未投递通知均为 0。 |
| 重放与读取一致性 | 重放 50 轮正式操作和 2 轮预热后，每条运行记录仍只有一步，工作负载代次未变。新版本首次巡检完成后，两个集群各用 8 个客户端对 5 个接口执行并发读取，分别采集的 1,200 和 480 个样本均与各自的完整基准响应一致。 |

另用模拟时钟执行 Go 集成测试，在 365 个模拟日内处理 3,650 个版本，重启控制器 15 次。

## 复现步骤

先按[快速开始](quickstart.md)准备 Linux 工具，安装支持 Draft 2020-12 的 Python `jsonschema`。在 `v1.1.1` 源码根目录执行，将外部二进制路径换成实际绝对路径，`etcdutl` 应与 Kind 节点匹配。集群套件会创建并删除各自的一次性测试集群。涉及节点冻结和数据恢复的测试应在独立 Docker 环境中运行。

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
make e2e-hooks
make e2e-ha
AGENTCD_ETCDUTL_BIN=/path/to/etcdutl make e2e-ops
```

各套件会输出证据目录。`results.jsonl` 与日志可能含环境标识和执行细节，请在受控位置保管。

补充复现重放和读取检查时，在新终端执行 `make demo-agent`，按输出提示加载 `env.sh`。在提交其他发布前执行下列命令，完成后按提示清理集群。复现第二组读取样本时，换用全新集群，将最后一条命令中的 `--rounds 30` 改为 `--rounds 12`。

```bash
python3 test/e2e/demo.py
python3 test/e2e/operation_benchmark.py --rounds 50
python3 test/e2e/session_size.py catalog
python3 test/e2e/session_size.py shipping
python3 test/e2e/read_benchmark.py --clients 8 --rounds 30
```

## 如何解读结果

HTTP 入口、独立 Prometheus 和本地 HTTPS 接收端实际运行，业务数据来自模拟服务，决策由自动化外部客户端提交。本轮未接入自主大模型、真实飞书或云厂商负载均衡数据面，也未进行生产环境长时间负载测试。HTTP 抽样无法证明切流瞬间零中断。上线前请在目标环境验证容量、恢复时间、Gateway、仓库、身份和外部观测。
