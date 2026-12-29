# 应用管理、版本转正和风险控制

AgentCD 把稳定版、发布历史、保护期限和恢复状态保存在集群中。外部 Agent 可以只知道服务地址与自己的身份，从可见应用开始发现部署环境。每个发布任务只负责一个目标。应用声明由集群管理员管理，Agent 按权限提出版本、在外部核对业务、决策、接管或回退。

可为应用配置 [`spec.artifactPolicy` 和 `spec.approval`](autonomy.md)。通过 `rollback_readiness` 核查实际回退来源。受保护应用可要求变更证据、独立审批或双人审批。签发变更票据与评审运行中的业务门禁分别进行。下文不带票据的例子适用于默认策略。

## 登记与日常管理

1. 管理员在控制器命名空间中创建 `DeliveryApplication` 和 `ReleasePolicy`。声明名固定为业务命名空间加点号加应用名。参考[灰度示例](../../examples/applications/catalog.yaml)、[蓝绿示例](../../examples/applications/shipping.yaml)和[生命周期钩子示例](../../examples/applications/hooks.yaml)。业务命名空间及其授权和所需的 Gateway 由环境管理员提供。如需通过 [`NotificationPolicy`](maintenance.md#通知策略与飞书投递) 按标签路由通知，可设置可选的 `spec.labels`（最多 32 组键值）。
2. 每个应用有两个不同的 Deployment 和 track、一个正式 `service`（蓝绿模式也可用 `services` 与 `ports`、`localTrafficMode` 声明 1 至 8 个端口与多 Service）和一个 `previewService`。蓝绿切换正式 Service，灰度需要同命名空间的 Gateway 和专用 HTTPRoute。空环境使用首发。已有同名资源时，首发仍会阻止覆盖。按[接管流程](onboarding.md#接管步骤)核验并显式登记线上基线。单端口模式下 `servicePort` 可独立指定 Service 端口，缺省沿用容器的 `port`。
3. 可以用 `spec.artifactSource` [自动同步仓库或接受 CI 摘要](onboarding.md)，也可用 `spec.versions` 登记版本、镜像、副本和可选的不可变 ConfigMap 内容。集群校验名称必须与目标一致，并阻止原地改写目录中现有版本的制品。变更镜像、副本数或配置时用新版本名和新配置名添加制品。版本字符串只允许字母、数字、点、下划线和短横线，首字符为字母或数字，至多 63 个字符。示例使用本地标签，实际发布应固定镜像摘要。配置内容随计划保存，只允许非敏感数据。凭据使用 `spec.secret` 引用已有 Secret。
4. 给发布身份授予 `read`、`release`、`submit`、`decide`、各资源动作与恢复权限。`manage` 单独控制应用模式。一次资源动作必须落在一条完整授权规则内。支持的版本、权限、实时资源与风险约束共同决定本次计划能否执行。
5. 用声明更新静态版本、来源模板或风险约束。动态登记只改变目录，不会中止正在执行的发布或更新已选制品。已有稳定版时，变更部署槽、正式服务、预览服务、容器、端口、入口和 Secret 等拓扑字段会被阻止。更新运行中的应用声明可能中止当前发布，宜在应用空闲时操作。

应用的 `spec.retention` 控制动态版本、运行记录和归档的保留。`spec.patrol` 控制稳定版巡检。`app_inspect(view=permissions)` 提供生效策略与 `canSubscribe`。`app_repair(mode=preview)` 检查当前差异，`app_inspect(view=live)` 的 `lastInspection` 是上次后台巡检的记录。详见[长期运行与修复](maintenance.md)。

若已接管的应用在外部完成紧急更新，并已独立核实所有后端，可[重新确认基线](onboarding.md#重新确认已接管应用的基线)。历史记录中的 `Rebaselined` 表示已接受现场版本，`from` 保留旧基线用于审计，`rollbackAvailable=false` 表示不能直接回退到旧基线。

AgentCD 将[经审批的模板新增项](onboarding.md#确认已接管应用的模板变更)记录为 `TemplateReconciled`。制品版本可能相同，可按运行 ID 和 `generation` 区分前后基线。继承已确认的 exec 启动探针时，要针对候选镜像进行独立或双人审批。后续发布可回退到已确认的模板，前提是原槽位、探针和已绑定的 Secret 仍能通过核验。

`app_control` 支持 `active`、`suspended` 和 `archived`。暂停适用于维护窗口，归档用于停止后续发布并保留现场，二者都允许重新启用和查询历史，均禁止发起新的模板 Job。模式切换不会删除集群资源。对存在未结束任务的应用，先通过 `run_control` 管理当前任务。存在恢复锁时先处理恢复。可按以下方式归档，使用最新的 `appDigest` 和明确原因。

```bash
agentctl app inspect shop/catalog --view summary |
  jq '{target,appDigest,mode:"archived",reason:"该演示应用停止发布"}' |
  agentctl app control -f -
```

## 让外部 Agent 独立验收

在 Linux 终端运行 `make demo-agent`。脚本提供独立 Kind 集群、样例制品和受限身份。`shop/catalog` 使用 Gateway API 和 Traefik，`shop/shipping` 通过 Service 进行蓝绿切换。示例的标签、业务值和故障均为本地模拟。实际请求和外部观测平台需由演练方另行准备。

给 Agent [CLI Skill](../../skills/agentcd-cli/SKILL.md) 或 [MCP Skill](../../skills/agentcd-mcp/SKILL.md)、以目标应用为范围的身份，以及独立观测平台的访问权限。无需给 Agent 控制器管理凭据。可使用下面的演练任务。

> 在指定测试集群的 shop 中，分别将 catalog、shipping 从空应用发布到 v1、v2、v3，再回退 v2，最后发布 v4。每一步使用新预览，核查真实请求命中的版本和配置、错误、延迟、模拟订单接受率及采样覆盖。先核实数据归属再作决定。若无法验证，保持门禁或按授权回退，绝不据此声明成功。每次转正和恢复后核对稳定版。用运行 ID、外部引用和交付结果汇报，保留待处理事项。

## 从空应用发布

先检查 `identity_get` 和 `app_list`。在 `app_inspect` 里核实 `state.mode`、当前运行、`state.stable`、`state.previous`、候选槽、审批策略、风险上限和现场差异。`artifact_list` 提供版本及来源。若已有线上资源，应先检查接管方案。若有恢复任务，先通过 `run_context` 和 `agent_inbox` 续办。

在演示集群中执行脚本打印的 `source` 命令后，可用下面的命令预览首次发布。

```bash
umask 077
work=$(mktemp -d)
app=shop/catalog
agentctl identity get
agentctl app list
agentctl app inspect "$app"
agentctl artifact list "$app"
agentctl release plan "$app" --release-version v1 > "$work/plan.json"
jq '{allowed,findings,impacts,release,previewDigest}' "$work/plan.json"
```

在核实 `allowed`、可逆范围、配额、审批和变更内容后，提交同一份预览。

```bash
jq -e 'select(.allowed) | {target,releaseVersion:.release.candidate.version,previewDigest}' \
  "$work/plan.json" > "$work/release.json" &&
  agentctl release submit -f "$work/release.json" --external-task-id demo/catalog/1 > "$work/receipt.json" &&
  run=$(jq -er .runId "$work/receipt.json")
agentctl run context "$run" --until action --wait-seconds 30
```

## 门禁与转正

- 首发创建版本化配置、Deployment 和正式入口。Service 后端和必要的 HTTPRoute 就绪后进入 `review100`。此时没有可比较的稳定版。
- 灰度先准备候选 Deployment 和预览 Service，每个权重经 HTTPRoute 接受和后端核验后进入单独的 `reviewN`。示例按 25%、50%、100% 放量。100% 放行后，控制器归一化正式入口，等待后端和路由生效，再完成固定等待。
- 蓝绿先准备候选槽，切换正式 Service，后端就绪后进入 `review100`。这时真实用户可能已访问候选版本。放行后完成固定等待。
- 每次放行前，外部 Agent 按[渐进式发布](progressive-delivery.md)读取观测，带上原门禁位置、修订、控制代次、理由和证据引用。服务端再次核对资源、原就绪代次、路由、权限和审批。任一条件变化都可能使操作失效。
- 转正前再次检查现场。稳定指针、应用代次和发布终态一起提交。结束后业务监控归外部所有。平台巡检继续检查 Kubernetes 资源差异。历史回退从新的运行开始。

## 发布生命周期钩子

可在 `DeliveryApplication.spec.hooks` 配置最多五个阶段的生命周期钩子，自动执行管理员审批的 Kubernetes Job 模板。参见 [hooks.yaml](../../examples/applications/hooks.yaml)。钩子模板必须是非直连 `check` 类型且满足 `effect.type=none`、`verification=jobExit`、`requireEvidence=false`（否则 `release_plan` 报 `HOOK_TEMPLATE_INELIGIBLE`）；管理员可通过 `JobTemplate.secretRefs` 挂载至多 2 个业务命名空间 Secret。

| 阶段 | 触发时机 | 首发默认行为 | 失败策略（`onFailure` / `onInconclusive` / `onTimeout`） |
|---|---|---|---|
| `preDeploy` | 部署候选槽之前 | 默认跳过，可设 `runOnBootstrap: true` | 仅允许 `block`（在改动候选槽前中止） |
| `postDeploy` | 候选 Pod 与 `previewService` 就绪后、切流之前 | 默认跳过。设置 `runOnBootstrap: true` 后，首次发布会先创建预览 Service 并核验后端就绪。 | 仅允许 `block`（切流前触发失败处置） |
| `prePromote` | 切换正式流量前夕 | 始终跳过（禁止 `runOnBootstrap`） | 仅允许 `block` |
| `postPromote` | 正式流量切换之后、`review100` 之前/期间 | 默认跳过，可设 `runOnBootstrap: true` | `review`（默认）、`rollback` 或 `pause`；`timeoutSeconds` 必须严格小于 `risk.decisionTimeoutSeconds` |
| `postRollback` | 回退恢复 Service/路由后执行一次 | 始终跳过（禁止 `runOnBootstrap`） | 仅允许 `recoveryRequired`（防循环：绝不再触发新的回退） |

- **钩子判定**。控制器向钩子容器注入 `AGENTCD_RUN_ID`、`AGENTCD_HOOK_STAGE`、`AGENTCD_ATTEMPT_ID`、`AGENTCD_OUTPUT_PATH=/dev/termination-log`、`AGENTCD_EXIT_INCONCLUSIVE=75` 以及服务地址、端口和基线信息。Job 成功且脚本退出码为 `0` 时，空输出或合法的 `{"status":"passed"}` 表示通过。脚本即使以 `0` 退出，`{"status":"failed"}` 仍表示失败。用退出码 `75` 或 `{"status":"inconclusive"}` 表示无法下结论。输出超长、格式非法、包含敏感凭据特征或 `runId`、`stage`、`attemptId` 不匹配时不会通过。
- **Pod 清理后的恢复**。控制器会复用已持久化的钩子判定。若 Job 已完成，但在判定写入前脚本容器的终止状态已经丢失，则记录 `Inconclusive` 和错误码 `INVALID_HOOK_OUTPUT`。
- **锚定切流截止时间（`cutoverDL`）**。`postPromote` 与 `review100` 共享自正式切流完成起算的同一截止时间，耗时较长或失败的 `postPromote` 不会延长未确认流量的暴露窗口。
- **零循环 `postRollback`**。`postRollback` 失败、超时或结论不确定时进入 `RecoveryRequired`，绝不会触发递归回退；授权运维人员核实现场后可通过 `run_control(control=resolve)` 确认解除。
- **步骤上限**。灰度发布的阶段与启用的正向钩子总数须满足 32 步上限（`10 + 3 * len(percentages) + forwardHooks <= 32`）。每次钩子结束会记录 `release.hook_completed` 事件。

## v1 → v2 → v3 → 回退 v2 → v4

每版都重新执行发现、计划、提交和门禁决策。每次用 `run_context` 确认终态，并用 `release_history` 核实版本链。以下为示例预期。

| 操作 | 正式槽 | 稳定版 | 上一版 | 结果 |
|---|---|---|---|---|
| 首发 v1 | blue | v1 | 无 | Promoted |
| 发布 v2 | green | v2 | v1 | Promoted |
| 发布 v3 | blue | v3 | v2 | Promoted |
| 撤销 v3 | green | v2 | v3 | Restored |
| 发布 v4 | blue | v4 | v2 | Promoted |

撤销 v3 时，`sourceRunId` 必须指向当前稳定版的 v3 发布运行。下面假定 `v3run` 保存了这次发布的运行 ID，且已确认允许回退。

```bash
agentctl release rollback "$app" --source-run-id "$v3run" \
  --external-task-id demo/catalog/restore-v2 > "$work/restore.json"
restore=$(jq -er .runId "$work/restore.json")
agentctl run context "$restore" --until finished --wait-seconds 30
agentctl release history "$app"
agentctl app inspect "$app" --view live
```

等待超时可继续查询。核实 `deliveryOutcome=Restored`、`recovery=Succeeded` 和 `stableVersion=v2`，在外部平台复核实际业务后再提交 v4。回退保留已有的版本化不可变配置，重试时核对归属、UID 和内容摘要。回退不撤销数据库迁移或其他外部效果。见[已登记的任务模板](workflows.md#已登记的任务模板)。

## 执行保护和失联恢复

`spec.risk` 对变更本身设限。取值见[灰度示例](../../examples/applications/catalog.yaml)和[资源定义](../../deploy/crds.yaml)。

| 参数 | 语义 |
|---|---|
| `maxStepPercent` | 灰度相邻阶段的最大放量幅度，范围 1 至 100。蓝绿按一次 100% 切换配置 |
| `maxReplicas`、`maxScaleDelta` | 副本总量和变化幅度限制 |
| `maxChangedResources` | 单次计划可变更的资源数量上限 |
| `onBreach` | 执行失败等风险触发后选择 `pause` 或 `rollback` |
| `decisionTimeoutSeconds` | 每道决策门禁的等待秒数，范围 1 至 86400，未指定时为 300 |
| `onDecisionTimeout` | 决策或受控停留超时后选择 `pause` 或 `rollback`，省略时使用 `onBreach` |
| `spec.drainSeconds` | 应用顶层的固定排空等待，范围 1 至 240 秒。期间核对路由和端点，不统计活跃请求 |

控制器切主、暂停、接管、交还不会重置已开始的门禁时钟。已切流但尚未进入下一门禁的受控停留也有期限。到期或执行失败时先处理在途写入，再按策略暂停或恢复。没有可逆变更时暂停。熔断后的发布不能通过继续或交还绕过恢复。恢复失败会阻止新发布，先核实原因和受管现场再处理原任务。业务异常或观测中断需要外部 Agent 自行处置。它离线期间，AgentCD 不会根据业务变化主动调整流量。
