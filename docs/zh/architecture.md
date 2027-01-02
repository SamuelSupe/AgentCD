# 架构与执行边界

AgentCD 在每个集群运行一个 Go 控制面，默认两个副本。管理员登记应用、风险策略和可用的任务模板。外部 AI Agent 选择版本，自行查询观测平台并判断业务表现，按需要接管和交还。AgentCD 按计划执行和核实资源变更。Agent 断开后，未决门禁保持原流量配置，到期执行暂停或回退策略。

```text
外部 AI Agent
  ├── MCP stdio ── agentctl mcp ─┐
  ├── CLI ─────── agentctl ──────┼── HTTPS、TokenReview、按目标授权
  └── HTTP ──────────────────────┘               │
                                    Lease 主副本 / 备用转发
                                                 │
                   ┌─────────────────────────────┴───────────────────┐
            应用和版本 → 预览 → 发布或恢复                     独立操作
                   └─────────────────────────────┬───────────────────┘
                                        ReleaseTarget 条件写
                                                 │
            ┌───────────────────────────┬────────┴────────────┬─────────────────┐
        计划与执行记录               Kubernetes 执行器     应用事件日志      OTLP 导出
                                   ├── 资源与流量          ├── 收件箱
                                   └── 已登记 Job          └── HTTPS 投递
```

## 从请求追踪到执行

AgentCD 1.1.1 将全部生产控制面、CLI、MCP 服务与内置技能整合为 **17 个生产 Go 文件**，并引入编译态策略与通知路由缓存、单趟计划校验及 100 倍级热路径优化。

| 要检查的行为 | 代码入口 | 必须保持的约束 |
|---|---|---|
| 协议类型与契约 | [types.go](https://github.com/SamuelSupe/AgentCD/blob/v1.2.3/api/v1alpha1/types.go)、[stateful.go](https://github.com/SamuelSupe/AgentCD/blob/v1.2.3/api/v1alpha1/stateful.go)、[bundle.go](https://github.com/SamuelSupe/AgentCD/blob/v1.2.3/api/v1alpha1/bundle.go)、[flags.go](https://github.com/SamuelSupe/AgentCD/blob/v1.2.3/api/v1alpha1/flags.go)、[contract.go](https://github.com/SamuelSupe/AgentCD/blob/v1.2.3/internal/contract/contract.go) | MCP Schema、CLI 参数、HTTP 查询与 OpenAPI 共用唯一字段定义。路径参数不重复接受为查询条件。 |
| CLI、客户端、MCP 与技能 | [agentctl/main.go](https://github.com/SamuelSupe/AgentCD/blob/v1.2.3/cmd/agentctl/main.go)、[review.go](https://github.com/SamuelSupe/AgentCD/blob/v1.2.3/cmd/agentctl/review.go)、[discover.go](https://github.com/SamuelSupe/AgentCD/blob/v1.2.3/cmd/agentctl/discover.go)、[client.go](https://github.com/SamuelSupe/AgentCD/blob/v1.2.3/internal/client/client.go)、[skills.go](https://github.com/SamuelSupe/AgentCD/blob/v1.2.3/skills/skills.go) | 发送变更前先原子落盘请求 ID。双面板 `agentctl review` 剥离控制转义序列，`agentctl discover` 严格只读且不碰 Secret。 |
| 服务入口、HTTP 与选主 | [agentcd/main.go](https://github.com/SamuelSupe/AgentCD/blob/v1.2.3/cmd/agentcd/main.go)、[transport.go](https://github.com/SamuelSupe/AgentCD/blob/v1.2.3/internal/transport/transport.go)、[lease.go](https://github.com/SamuelSupe/AgentCD/blob/v1.2.3/internal/leadership/lease.go) | TokenReview 使用独立限流客户端（不消耗 Lease 护栏配额）。备用副本用相同叶证书单跳转发。 |
| 策略、计划与回退顺序 | [policy.go](https://github.com/SamuelSupe/AgentCD/blob/v1.2.3/internal/policy/policy.go)、[workflow.go](https://github.com/SamuelSupe/AgentCD/blob/v1.2.3/internal/workflow/workflow.go)、[stateful.go](https://github.com/SamuelSupe/AgentCD/blob/v1.2.3/internal/workflow/stateful.go)、[bundle.go](https://github.com/SamuelSupe/AgentCD/blob/v1.2.3/internal/workflow/bundle.go) | 提交与执行分别核权。蓝绿多端口、StatefulSet 分区、Operator CR、DaemonSet 分波与 ManifestBundle 计划静态校验，回退严格按依赖逆序执行。 |
| 控制器、门禁、调度与查询 | [controller.go](https://github.com/SamuelSupe/AgentCD/blob/v1.2.3/internal/controller/controller.go)、[human.go](https://github.com/SamuelSupe/AgentCD/blob/v1.2.3/internal/controller/human.go)、[stateful.go](https://github.com/SamuelSupe/AgentCD/blob/v1.2.3/internal/controller/stateful.go)、[bundle.go](https://github.com/SamuelSupe/AgentCD/blob/v1.2.3/internal/controller/bundle.go) | 先保存执行记录再派发；强制人类身份隔离（`requireHuman: true`）、`postPromote` 锚定切流截止时间、`postRollback` 防循环，并复核每个推荐动作。 |
| 资源核验、接管与 Job/钩子 | [kubernetes.go](https://github.com/SamuelSupe/AgentCD/blob/v1.2.3/internal/executor/kubernetes.go)、[stateful.go](https://github.com/SamuelSupe/AgentCD/blob/v1.2.3/internal/executor/stateful.go)、[operator.go](https://github.com/SamuelSupe/AgentCD/blob/v1.2.3/internal/executor/operator.go)、[daemonset.go](https://github.com/SamuelSupe/AgentCD/blob/v1.2.3/internal/executor/daemonset.go)、[bundle.go](https://github.com/SamuelSupe/AgentCD/blob/v1.2.3/internal/executor/bundle.go) | ClusterIP/LoadBalancer 原地补丁选择器、强制 HPA/KEDA 归属、对 Operator CR 与 OCI 清单包执行白名单 SSA 与原生就绪校验，并从 `/dev/termination-log` 做 fail-closed 钩子证据解析。 |
| 通知路由、IM 通道与 SSRF 防护 | [notification.go](https://github.com/SamuelSupe/AgentCD/blob/v1.2.3/internal/notification/notification.go)、[sinks.go](https://github.com/SamuelSupe/AgentCD/blob/v1.2.3/internal/notification/sinks.go)、[egress.go](https://github.com/SamuelSupe/AgentCD/blob/v1.2.3/internal/egress/egress.go) | `NotificationPolicy` 按 `exact` > `label` > `wildcard` 三级匹配，仅从控制面解析 Secret，经由共享 `internal/egress` 校验全部解析 IP 防 SSRF，支持飞书、Slack、钉钉、企业微信与自定义 HTTPS Webhook。 |
| 存储、仓库、遥测与备份恢复 | [store.go](https://github.com/SamuelSupe/AgentCD/blob/v1.2.3/internal/store/store.go)、[registry.go](https://github.com/SamuelSupe/AgentCD/blob/v1.2.3/internal/registry/registry.go)、[telemetry.go](https://github.com/SamuelSupe/AgentCD/blob/v1.2.3/internal/telemetry/telemetry.go)、[recovery.go](https://github.com/SamuelSupe/AgentCD/blob/v1.2.3/internal/recovery/recovery.go)、[provider.go](https://github.com/SamuelSupe/AgentCD/blob/v1.2.3/internal/flags/provider.go) | CRD 条件写、摘要校验的 OCI 镜像与清单包轮询、非阻塞 OTLP 导出、厂商中立 `FlagProvider` 边界，以及向下兼容旧版十一类 `management-v3` 与 `management-v2` 的十二类 `management-v3` 冷备份恢复。 |

1.1.2 引入了基线确认流程。[`api/v1alpha1`](https://github.com/SamuelSupe/AgentCD/blob/v1.2.3/api/v1alpha1/rebaseline.go) 定义预览和审计记录，[`internal/executor`](https://github.com/SamuelSupe/AgentCD/blob/v1.2.3/internal/executor/rebaseline.go) 只读核验原接管对象和就绪后端，[`internal/controller`](https://github.com/SamuelSupe/AgentCD/blob/v1.2.3/internal/controller/rebaseline.go) 在提交前按新基线复查健康、重读现场并核对审批。一次 `ReleaseTarget` 条件更新写入新版本、已核实的外部制品标识、巡检结果和前序发布链接。旧基线保留在审计记录中，不进入可回退的上一版本字段。详见[重新确认已接管应用的基线](onboarding.md#重新确认已接管应用的基线)。

从 1.1.3 起，[共享制品版本](onboarding.md#与初始化容器共享制品版本)的绑定随稳定版本一起保存。即使随后从应用声明中移除初始化容器名，巡检和回退切流前的检查仍会核验两个容器的版本。

[模板变更确认](onboarding.md#确认已接管应用的模板变更)在独立审批后沿用相同的条件提交机制。稳定版本记录公开配置、字段摘要和适用时的 Secret UID。巡检时以及切流、回退前，执行器对照绑定核验 Deployment 和所有提供服务的 Pod。对于 exec 探针，CLI 和控制器使用相同的默认值，按参数数组原始顺序和探针设置计算摘要。审计记录保留摘要，不含命令、参数或 Secret 内容。

1.2.0 新增[人类把关的有状态交付与 `ManifestBundle`](stateful.md)（`StatefulSet` 分区灰度、Operator `CustomResource` 白名单 SSA、`DaemonSet` `OnDelete` 分波、`forwardOnly`/`backwardCompatible` 数据兼容性契约、非约束性 AI 评估与双面板审阅），以及蓝绿 HPA/KEDA 共管、CI 审核 Pod 模板、托管版本变量和预授权环境，所有状态转换与排他绑定均沿用现有的 `ReleaseTarget` 与 `ResourceBinding` 条件写原语。1.2.1 在此基础上完成第二轮全代码库正确性与安全深度加固（覆盖控制器、执行器、策略、工作流、通知、镜像仓库、契约、CLI 与安装脚本共 54 项修复）。1.2.2 进一步泛化共享 SSRF 出站护栏（`internal/egress`）、IM 通知通道（`slack`/`dingtalk`/`wecom` 与增强版 `webhook`）、`TemplatePolicy` 通用 `readonlySecretMounts`、Operator CR 多路径 `managedFields`、Flux/Helm 归属探测及厂商中立 `FlagProvider` 边界，并补充第三轮准入、PVC 身份与恢复加固。1.2.3 完成第四与第五轮全代码库正确性、稳定性与安全性深度加固（63 项修复与 17 组回归测试），涵盖 StatefulSet ConfigMap 分区推进、`ManifestBundle` `DeferredDryRun`/`FieldsV1` 防护、清单包恢复退避/并发巡检/无全局锁压缩、人工紧急控制与委托态 `requireHuman` 闭环、Kubernetes 列表分页、HA 负缓存单飞、Registry Bearer 挑战/缓存限流与 `agentctl` 安全护栏。

[验证记录](verification.md)列出这些模块在发布、回退、安全与不变量属性测试及故障切换中的验收结果。

## 十二类自定义资源

资源组为 `agentcd.io/v1alpha1`。它们都在管理命名空间内，`spec.target.namespace` 或目标定义中的 `namespace` 才是实际部署位置。除管理员编辑的策略和应用声明外，服务创建后不改写资源规格。状态变更使用 Kubernetes `status` 子资源。

| 对象 | 记录 | 关键约束 |
|---|---|---|
| `DeliveryApplication` | 管理员登记的目标、`labels`、`workload`（`Deployment`/`StatefulSet`/`CustomResource`/`DaemonSet`）、部署槽/分区/波次、`autoscaling`、`idleSlot`、单/多端口与 `services`、生命周期 `hooks`、`dataCompatibility`、静态版本、制品来源模板、`rebaseline`、`templateReconciliation`、回退检查、巡检、审批和风控 | 名称固定为 `namespace.app`。AgentCD 只读，外部 Agent 无权修改声明 |
| `ManifestBundle` | 管理员登记的 Track B 清单包目标、OCI 仓库来源（`repository`、`tagPattern`）、`scope`（`namespaces`、显式 `allowedGVKs`）、`prunePolicy`、`waitReady`、`timeoutSeconds`、`healthChecks`、巡检与审批策略 | 名称固定为 `namespace.app`。硬性禁止 `v1/Secret`、GVK `"*"` 通配及受保护资源删除 |
| `ReleaseTarget` | 应用模式、稳定版本、上一版本、历史链头、恢复锁、目标当前任务、控制权、待补记的提交凭据、制品摘要、已确认的外部制品标识、接管意图、变更提案、巡检与回退检查结果、事件与死信页引用、投递及订阅游标 | 每次条件更新决定一次状态转换是否生效。特殊记录 `retention-cutoff` 保存全局请求截止线 |
| `ResourceBinding` | 资源种类、名称、所属应用、现 UID 或已退出的 UID | 资源名按命名空间、种类和名称计算，独立于应用。当前允许的种类与 API 组一一对应 |
| `WorkflowRun` | 运行快照、实际步骤、生命周期钩子证据、独立操作、变更前后值、交接和回退游标 | 当前任务以目标中的快照为准。切换任务前先同步历史任务 |
| `WorkflowRevision` | 某版计划、作者、任务和版本号 | 内容参与不可变资源名。只有 `ReleaseTarget` 中引用的版本才生效 |
| `ChangeRequest` | 主体、时间化请求 ID、规范化命令、摘要、有效期、处理结果 | 同一主体和请求 ID 只对应一个已受理命令。保留期与工作流历史分开 |
| `IncidentNotification` | Kubernetes Warning 的通知、回执、错误和下次重试时间 | 与原任务同名。失败独立重试，HTTPS 与飞书投递由应用事件日志及 `NotificationDelivery` 管理 |
| `DeliveryArchive` | 动态版本身份页、事件页、死信页或任务摘要 | 内容不可修改。密封页由目标状态引用后才可见，任务摘要经校验后才允许删除原始运行记录 |
| `ReleasePolicy` | 管理员允许的主体、目标、动作、具体参数范围及 Job 模板（含至多 2 个 `secretRefs`） | 服务只能读取，单个动作需有一条完整匹配的授权规则 |
| `NotificationPolicy` | 显式命名空间、`apps`/`excludeApps`、`matchLabels`、`kinds`、`eventTypes` 以及 1 至 8 个飞书或 HTTPS Webhook 目的地 | 管理员在 `agentcd` 命名空间声明；凭据隔离在控制面 Secret 或 `-notification-secrets-dir` 中 |
| `NotificationDelivery` | 每个 `(target, policy, destination)` 独立的普通/事故双通道游标、路由指纹、重试、死信、重放与迁移进度 | 目的地状态彼此隔离，单个通道受阻不影响其他目的地；规格不可变 |

## 应用事件、归档与巡检

应用的 `ReleaseTarget` 同时提交状态变化和事件序号。每满 64 条先写不可变页，再更新目标对页的引用。切主后从已提交的序号和投递回执继续处理。确认订阅、登记制品和通知通道处置各自生成独立审计任务，保持发布头、门禁和代次不变。声明式 `NotificationPolicy` 支持单目标最多 8 个目的地独立扇出（各具 `NotificationDelivery` 普通/事故双通道状态），拨号前校验全部 DNS 解析 IP 防御 SSRF，并把飞书 HTTP 200 非零 `code`/`StatusCode` 识别为失败重试。旧版 `agentcd-event-webhook` 继续并行兼容。Webhooks 与飞书请求均在调度锁外发送，投递后重读状态再确认进度。

回收按分页收集引用，删除前核实目标版本、声明、领导权、UID 和资源版本。启动时和定时任务都能继续处理已写摘要、原记录已删或依赖尚未清理的情况。历史摘要与事件页有各自的保留窗口。已归档制品的身份长期保存，避免重用旧版本名解释新内容。

巡检在准入锁外读取现场，目标变化时丢弃样本。修复先记录独立任务和授权的差异，每次修改前重验权限、领导权和稳定版本。只更新拥有的受管字段，先核实工作负载，再检查 Service 和路由，最后验证稳定版本。详见[运行策略](maintenance.md)。

全局收件箱按身份和目标读取已有事件流，各应用分别提交确认进度。慢消费者过期后需用包含缺口边界和当前交付事实的摘要确认。死信按应用分页，隔离、推进投递游标与发布页引用在同一次目标更新生效。重放只替换命中的死信页，沿用原事件 ID。失败留存，切主后重新读取进度。原路由变更必须显式批准迁移。连接、路由和回执边界见[投递处置](autonomy.md#webhook-失败与恢复)。

## 交付授权和回退可用性

管理员选择每个应用的审批要求和 UTC 窗口。提案绑定预览与发起人，投票独立记录，执行前重新核权并消费一次。运行中评审绑定具体门禁、计划、制品、控制代次和期限。认领和交接递增控制代次，保留原门禁时限。变更资格与紧急回退权限分别判断。

制品可用性检查在准入锁外完成。检查稳定版本的转正来源、实际可回退快照、版本化配置以及固定摘要的仓库清单和层，提交时核对应用状态与检查时效。定期检查只发布仍匹配当前稳定代次的结果。详见[Agent 协作](autonomy.md)。

## 制品、接管和遥测

OCI 查询在准入锁外执行。只有当前主副本会扫描管理员绑定的来源。合并时重新读取声明并核对来源摘要，条件写入目标的 `catalog`。注册版本展开后单独校验制品指纹。CI 写入复用请求回执，在目标的同一次状态提交中附带独立审计任务，再投影至 `WorkflowRun` 和 `ChangeRequest`。当前发布、门禁和控制代次保持不变。

已有应用接管先检查两个槽、资源所有权、就绪副本、已有 ClusterIP 或 `LoadBalancer` Service 选择器与多端口声明、EndpointSlice（含 `externalTrafficPolicy: Local` 节点覆盖）和可选的配置及路由。确认时重新计算预览摘要。控制器先在目标状态记录待占用资源，再保留名称，最后通过一次条件写入把意图替换为稳定基线及待投影回执。恢复时仅清理未提交意图下无 UID 的临时占用，已经提交的基线用原 UID 补齐绑定。原 Pod 模板（含 Sidecar 容器）不写入管理记录，首次创建新槽时从指纹匹配的现场重新读取模板；切换已有 Service 时仅原地更新选择器，不改写 `clusterIP`、`nodePort`、`loadBalancerClass` 或云厂商注解。

平台 OTLP 管道独立于发布证据、持久化审计和事故通知。每个实例独立缓冲、定时导出。控制面请求与异步操作通过 W3C 父上下文关联。只有已提交的状态变更进入生命周期统计。导出失败不参与发布准入和回退决策。

## 版本转正

更新 Deployment 遇到明确的版本冲突时，执行器重新读取现场。只有资源版本已推进，且 UID、代次、定义和操作标记一致、对象未在删除时，才会重新执行流量和可用性检查并条件写入。单次派发最多尝试三次。写入结果不明时只核对现场，不重复提交。

应用状态和当前任务在同一个 `ReleaseTarget.status` 内。`release_submit` 重算只读预览、检查权重、变更范围、恢复授权和版本代次，再用条件写提交新任务和历史链头。授权只允许查看当前主体匹配的声明和规则。后续写入再次确认声明摘要和调用方的权限。

发布固定旧版、候选版本、策略、生命周期钩子（`preDeploy`、`postDeploy`、`prePromote`、`postPromote`、`postRollback`）和资源基线。钩子以管理员批准的非直连检查 Job 运行，从 `/dev/termination-log` 做 fail-closed 证据解析（`Passed`、`Failed`、`Inconclusive`、`Timeout`，退出码 `75` 表示 `Inconclusive`）；`postPromote` 与 `review100` 共享锚定的切流截止时间，`postRollback` 仅在回退后执行一次且不触发递归循环。HTTPRoute 被接受、Service 后端就绪（含 `externalTrafficPolicy: Local` 覆盖校验）或流量权重配置完成都只表示 Kubernetes 状态。每个流量阶段和首次发布分别等待外部 Agent 的授权。控制器不查询外部观测，也不获取应用日志或诊断事件。

外部 Agent 通过 `run_context` 获取现场标识、就绪时间和决策期限。在自己的观测平台评估业务后，回传门禁位置、原因和外部引用。运行保存实际操作者、原始声明和引用。引用不会被取回。控制器重新校验权限、审批、资源归属、代次和路由，提交前再次检查期限。

决策期限持久化在等待步骤和 `release.protection`。改换持有者、暂停、重启均沿用原时刻。受控停留或决策超期，以及不可重试的执行失败，会记录 `release.incident` 并停止前进。等待在途写入有明确结果后按策略暂停或回退。自动回退重新核实权限。控制器离线时无法操作集群，恢复后按保存的绝对期限处置。

完成全部步骤和 100% 门禁后，控制器核验正式入口、绑定与 Kubernetes 稳定现场，将 `Promoted`、稳定版指针、历史结论和应用代次写入同一次目标状态提交。回退也要通过最终核验才能记录 `Restored`。结果区分 `resourceVerification`、`businessVerdict` 和 `recovery`。历史结论不会随之后的版本变化。完成后的业务监控与回退决策由外部承担。

## 协调器主备切换

安装器预建 `agentcd-leader` Lease。每个进程按 Pod IP、名称和随机任期 ID 竞选。只有胜者启动协调、恢复、巡检、保留策略清理和通知线程。经备用副本进入的请求使用与主副本相同的服务证书转发一跳，主副本按原令牌和原请求 ID 校验。主副本已失去租约时退出，旧进程不再承担转发。

续约客户端独立限流。新写入前检查本地最近一次续约以及 API Server 上的持有者。租约检查与目标资源修改分属两次 API 调用，已经发往集群的操作仍可能完成。并发冲突由资源版本、UID 和已持久化的操作记录处理。无法证明结果的写入仍进入 `Unknown`。[恢复手册](resilience.md)列出实测和限制。

## 提交和重启

1. 服务使用 Kubernetes TokenReview 验证受众，从返回的用户名确定主体。请求头中的业务编号与主体共同决定请求资源的名称。集群通过独立存储隔离。先查已有记录和读取权限，再判断新请求时间、参数和授权。
2. 创建请求，准备不可变计划版本。请求未提交时可由协调循环或重启恢复过程续办。涉及已有任务的修改必须通过计划版本和控制代次检查。
3. 用目标的 UID 和 `resourceVersion` 条件提交运行快照和同一请求的处理凭据。这一步决定控制权、计划或操作是否生效。服务再将结果同步到运行和请求资源。两份记录都确认后才清空目标上的凭据。若请求已为 `Applied` 但目标仍保留该请求的凭据，协调循环继续补记并清理。即使应用没有活动工作流，也无需重新提交命令或重启。
4. 执行器先准备目标、执行前快照和变更内容。写操作准备完成后复查策略，提交派发标志时再核对当前模式、持有者、代次及租约。控制器持久化步骤、轮次、尝试号、版本、授权版本、操作 ID 及派发标志，再调用 Kubernetes。在准备或落盘期间到期的未发送操作会停止派发。受管发布写操作还检查 UTC 变更窗口，独立操作检查委托和已有认领。不同资源可以并行。每个会写同一资源的操作与该资源的其他操作串行。
5. 若已写入派发标志但没有结果，恢复过程先核实原步骤。原生变更检查 `agentcd.io/operation` 标记、UID 和受管字段。Job 按确定名称、UID、标记、模板摘要和执行身份接续观察。无法证实结果时进入 `Unknown`。原始日志不会进入自定义资源。

`appliedRevision` 标识生效计划，变更命令用 `baseRevision` 绑定预期版本，`controlEpoch` 用于拒绝旧控制方的迟到请求，`resourceVersion` 用于拒绝过期的 Kubernetes 对象更新。请求 ID 用于重试同一次变更。外部 Agent 需要区分这四个值。相同 ID 的重放不会重新夺取控制权，它返回原请求所指任务的当前事实。

进程退出时已经发出的 Kubernetes 调用仍可能生效。写入意图已持久化且无法证明结果时，即使现场看似未变，也不会直接重复派发。只读操作可以重新观察。已登记 Job 在受理时固定模板摘要，派发前复核。恢复时使用原有 Job 与 Pod 证据，不能把更新后的模板当作原任务。接管和恢复必须等待阻塞操作处理完毕。

启动时和正常协调期间都会修补落后的 `WorkflowRun`，包括长时间等待外部决策的任务。对有可能重新核实的未决变更，启动时立即检查，运行期间每隔约 5 秒再次观察。观察结果只能更新同一任务中仍未决、证据未变化的操作。已确认的 Job 终态随检查点保存，Job 清理后仍能还原已确认的结果。缺少终态时保持未决。未确认外部业务效果的 Job 仍须单独提供回执。

管理资源通过 client-go 分页读取，保留原始 JSON，只解码当前操作需要的字段。请求清理只在复核单个待删对象时与调度互斥。列表仅保留请求页大小加一条的候选记录，仍需扫描匹配集合。进程内分别缓存不可变的计划版本和任务所属目标，每类最多 128 条。缓存淘汰后从 Kubernetes 重新读取。运行状态和权限不会跨请求复用。

## 交付检查点

提交目标状态时先更新稳定版本与恢复锁，记录已派发模板可能产生的外部影响，随后固定本次交付的最终结论。运行、历史和回执都使用这个检查点。重试失败的恢复会重新打开运行，清除上一次终态结论，再按新的终态落盘。

事件与目标状态同时提交，投影重试不会重复触发。`agent_inbox(view=pending)` 从运行、审批和巡检状态计算未决事项，`actionable` 按当前授权、持有者、交接和已投票状态筛选，再按处置优先级和期限排序。`inbox_ack` 只改变持久事件进度。`run_context` 按当前状态和游标等待，诊断角色可用 `run_watch` 查看增量。

## 调度与读取一致性

命令生效、操作完成、恢复探测和保护检查会唤醒对应目标。同一目标的多个通知可以合并。定时扫描仍检查所有活动目标和未决命令，负责处理超时、租约、退避和丢失的写入响应。未能确认派发结果时，由后续扫描接续核查，避免工作线程反复唤醒自己。

独立任务只剩外部决策时，控制器记录目标 UID、资源版本和最近的决策期限。等待目标较多时分页读取 Kubernetes 元数据，缺页或失败时单独读取。跳过目标前在锁内复核调度记录，身份或版本变化、期限到达时重新计算。托管发布、持续监测、控制权交接、回退和未决操作不会走这条简化路径。

应用列表先按权限选择本页声明。只有完整的元数据清单确认目标不存在时才直接显示未发布。部分清单、异常页以及已建立目标均回到按名读取。单应用查询、预览和发布仍独立检查现场。

进度轮询和协调操作共享 Kubernetes 请求预算。在令牌充足时直接读取。预算饱和时，任务详情、上下文和变化查询的底层请求先经过额外限速，再竞争同一个令牌桶。这样可避免大量客户端同时轮询，反过来拖慢审批和状态写入。所有读取仍要检查权限。

单次查询或校验可以复用同一份有序授权规则。新命令、提交、写入准备完成和后续派发各自重新检查。环境检查用同一次读取的对象展示现场、检查漂移并核对稳定版本。多个不同 Kubernetes 对象之间没有跨资源事务。实际执行、回退和转正仍独立读取现场。

清理已投影的命令回执不会推进任务游标。长轮询可以复用不可变的任务目标地址，每次唤醒仍重新读取目标并核对权限。切换任务时，读者在确认目标已换到新任务后重新读取旧任务的最终记录，防止将启动时的中间状态返回为归档结果。

## 控制权与任务进度

任务状态和控制模式分别返回。`WaitingDecision` 可以保持 `Managed`，托管发布的评审期限独立于接管租约。`Paused` 可能表示主动暂停、待确认结果、遇到冲突或已经交由外部 Agent 控制。暂停和接管不会关闭正在生效的发布保护。

```text
Managed ──申请接管──→ Draining ──旧操作已结束──→ Delegated
Managed ←──复核通过── Draining ←──明确交还───── Delegated
                          │
                   核对失败或委托租约到期
                          ↓
                       Suspended
```

接管和交还都先冻结新派发。进入 `Draining` 时保存交接方向、版本、接替主体、必要权限和恢复位置。交接完成前重新校验原申请使用的权限，包括替换现任接管者和请求取消的权限。等执行方终止并处理未知结果后再切换代次。交还还会重新检查计划授权、依赖、恢复位置和应用现场。明确接受交还后，原租约即失效。若过期先发生，迟到的续租或交还会被拒绝。没有有效持有者时，获准主体可以重新申请接管。

独立操作可以作为单步的新任务，也可以在接管期间写入同一任务。后者的编号包含主体和请求身份。即使两个先后接替的 Agent 选择相同请求 ID，它们的操作仍能分别查询。直接通过 kubectl 或其他平台修改资源的人员不受 AgentCD 内部调度锁约束，所以交还和回退都必须验证实际状态。

## 原生变更与恢复证据

- 单个原生动作只认领一个写对象，读取引用不会连带占用写入权。首次认领已有对象或待创建的名称时，先保留临时归属，核实写入后才确认 UID。派发前取消或明确拒绝时，按认领记录的 UID 和资源版本释放。启动时会核对无 UID 的临时记录，清理确认未使用的认领。发生歧义、确认过 UID 或回退后已有历史 UID 的归属会保留。没有自动跨应用转移。
- 回退保存和比较动作涉及的具体字段。无关标签或注解可以保留。恢复已存在对象时会重读对象并用当前资源版本提交，受管字段被第三方改变则停止。恢复工作负载之后才检查就绪状态，恢复路由前重读已恢复对象的受管字段和就绪状态。进程重启不会跳过这些检查。
- 删除本次创建的对象需要额外授权和完整创建响应的定义摘要。仅靠后来读到的对象无法确认原始定义。创建响应丢失时，即便操作标记与字段能证明创建成功，自动删除仍会被阻止。原生回退保留版本化 ConfigMap。启用独立的配置回收策略后，只有满足所有回收条件的配置才会被删除。
- 符合条件的已结束任务通过 `release_rollback` 按来源编号发起独立回退。源任务及计划不可改写。回退记录按操作保存游标，一项失败时保留已经完成的结果。模板 Job、数据库操作、异步业务请求不在原生回退范围内。
- 状态快照限 780 KiB。派发前为在途结果、每项可能生效的逆向变更和就绪检查预留空间，回退途中接管时，还会按回退游标和来源任务的快照为未完成项预留容量。超过预算报 `STATE_LIMIT`。单任务的控制事件保留最近 128 条。应用事件独立分页，至少保留最近 2048 条。操作历史、受管字段和回退证据不会为了腾挪空间而静默丢弃。

## 预览、证据与续办

`release_plan` 根据应用拓扑和制品生成首次发布、蓝绿或灰度计划，在内存中按执行顺序计算受管字段变化。`release_submit` 只确认版本和摘要，不能带入调用方定义的步骤。控制器在目标串行更新中再次预览，将对象 UID 和规格摘要保存到任务。首次写入核对基线，后续写入核对上次成功变更。跨对象读取没有事务隔离，因此切流还要检查当前代次、Pod、EndpointSlice 和路由配置。

关联字段 `externalTaskId` 由调度方传入，沿当前运行、后续请求、事件和历史传播。收件箱按集群和目标区分事件。命令去重仍使用经认证的主体与请求 ID，关联字段不能替代幂等键。门禁引用与外部报告的访问权限、保留期限和真实性由外部平台管理。

`ReleaseTarget.status` 提交时为任务及变化的操作、控制事件递增序号。等待者先订阅后重读，收到通知、超时或周期检查时重新校验读取权限。查询同一游标会返回变化操作的最新状态。任务归档也属于变化。已轮转的控制事件无法补齐时，需要重新读取上下文。

## 执行器边界

源码中的 `internal/executor.Driver` 是执行器接口。新增部署目标需实现下列能力，再接入目标标识、输入校验、策略、工具契约和服务装配。首版只提供 Kubernetes 实现。状态存储和身份仍依赖 Kubernetes。

| 方法 | 实现约定 |
|---|---|
| `Preview` | 可选的只读扩展。缺少时返回 `PREVIEW_UNSUPPORTED` |
| `Prepare` | 明确变更范围、获取执行前状态和必要认领，准备可恢复身份。此时不能修改业务对象 |
| `Execute` | 首次派发或核对已有操作。恢复模式只读核对可能已经提交的写入。长操作通过 `Checkpoint` 报告身份和取消状态 |
| `Observe` | 按目标和归属返回实际运行事实 |
| `VerifyGate`、`CheckStable` | 托管应用扩展。放行前核对原就绪代次和当前路由，转正或恢复前核对目标版本的资源现场 |
| `Stopped` | 验证独立运行实体是否已经停止，缺少证据时不能释放控制权 |
| `Verify` | 交还与显式确认时检查最新受管值及对象身份 |

每个集群同时运行一个主协调器，短状态转换在进程内串行，副作用由独立工作协程执行。增加备用副本不会线性提升写入吞吐。跨集群调度、日志持久化和数据库补偿由外部系统负责。数据库迁移可通过预先登记的任务模板执行，迁移结果需单独核验。百分比路由由部署方的 Gateway 控制器执行。
