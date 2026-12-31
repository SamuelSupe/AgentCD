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

## 自助创建和回收

管理员可以在 `ReleasePolicy.spec.rules[].environments` 预授权应用模板。环境以业务命名空间和应用名标识。管理员预先准备业务命名空间和工作负载权限，并在控制器命名空间将可选 Role `agentcd-environments` 绑定给控制器的 ServiceAccount。接口只创建 `DeliveryApplication`，不会新建或删除 Namespace、ReleasePolicy 或 RBAC。以下规则只授权创建，发布仍需单独授予镜像和资源操作权限。

```yaml
# ReleasePolicy.spec.rules[]
subjects: ["system:serviceaccount:team:delivery"]
namespaces: [stage, production]
apps: [billing, checkout]
actions: [read, provision]
environments:
  - name: web
    application:
      target: {namespace: "${namespace}", app: "${app}"}
      strategy: blueGreen
      slots:
        - {deployment: "${app}-blue", track: blue}
        - {deployment: "${app}-green", track: green}
      service: "${app}"
      previewService: "${app}-preview"
      container: app
      port: 8080
      minReady: 2
      drainSeconds: 3
      versions: [{version: v1, image: "agentcd-orders:v1", replicas: 2}]
      risk: {onBreach: rollback, maxReplicas: 4, maxStepPercent: 100, maxChangedResources: 5, maxScaleDelta: 1}
```

```bash
agentctl app environment stage/billing --mode preview \
  --environment-action provision --environment-template web
agentctl app environment stage/billing --mode apply \
  --environment-action provision --environment-template web \
  --preview-digest "$REVIEWED_DIGEST" --reason "Create the approved billing environment"
```

命名空间和动作必须显式列出。只替换通过 DNS 标签校验的 `${namespace}` 和 `${app}`。同一主体、目标和模板必须唯一匹配一条授权创建的规则。预览通过 Kubernetes 服务端试运行核对权限和声明。检查目标、模板和 `previewDigest`，把本次摘要传给上例中的 `REVIEWED_DIGEST`。模板变更后须重新预览。

回收前先完成未决发布、恢复和审批，并由有 `manage` 权限的身份归档。给人工操作员显式授予 `read` 及所需动作。用相同的预览与执行流程，省略 `--environment-template`，先核对 `resources`。两项操作都移除声明和对应绑定，保留审计记录。

- `detach` 解除接管，保留工作负载和配置。
- `uninstall` 只删除有 AgentCD 创建凭据、绑定和 UID 一致、仍在授权资源清单内的 Deployment、Service、Ingress、HTTPRoute 和不可变 ConfigMap。删除配置还需在业务命名空间绑定 `agentcd-config-retention`。已有接管对象和缺少创建证明的旧绑定标记为 `retain`。存储卷、Secret 和外部扩缩容器不在删除范围内。共管应用需先处理扩缩容依赖或选择解除接管。

卸载 Deployment 时，在业务命名空间绑定只读角色 `agentcd-environment-inspection` 或授予同等列表权限。若现场 HPA 或 ScaledObject 仍指向待删除的 Deployment，卸载会被阻止。仍被其他工作负载引用的 ConfigMap 将保留，即使使用它的 Deployment 已缩到零副本。声明或绑定存在 finalizer、外部所有者或正在删除时，先完成原有清理流程。

Kubernetes 分对象执行删除。若中断，先用原请求 ID 查询进度。遇到现场变更时重新预览剩余差异，切勿按名称强删。

## 随制品发布受控 Pod 模板变更

对于 Deployment，在 `spec.versions` 中新增版本，并将 `spec.approval.mode` 设置为 `independent` 或 `dual`。可选的 `podTemplate` 作用于应用声明的主容器。新版本可以使用相同的镜像，只调整运行参数。

```yaml
- version: v3
  image: registry.example.com/shop:v3
  replicas: 2
  podTemplate:
    env: {LOG_LEVEL: info}
    resources:
      requests: {cpu: 100m, memory: 64Mi}
      limits: {cpu: 500m, memory: 256Mi}
    readinessProbe: {path: /ready, port: 8080, periodSeconds: 3}
    terminationGracePeriodSeconds: 20
```

CPU 和内存的请求量、上限须为正数。可配置最多 32 个非敏感字面量环境变量，以及使用已声明容器端口的 HTTP 启动、就绪或存活探针（`startupProbe`、`readinessProbe`、`livenessProbe`）。Pod 终止宽限期为 1 至 3600 秒。合并后的模板变更最多 4 KiB。禁止覆盖版本变量、`valueFrom` 引用和 exec 探针，禁止通过该字段声明命令、凭据、卷、挂载、边车或安全设置。

在 `release plan` 中检查候选步骤的变更和 `release.candidate.template`，审批前逐项核对提案里 `reviewedTemplate` 的生效配置及 `reviewedDigest`。后续版本按键继承省略的设置，即使只换镜像也须重新审批。控制器会对照当前服务槽位核验预期模板，并在切流前检查实际 Pod。回退时会恢复之前的稳定版本及复用槽位的原始设置，移除本次新增的键。接管已有应用时，先用不含 `podTemplate` 的原版本登记基线，再发布新版本。

### 由 CI 登记模板

为 Deployment 配置 `spec.artifactSource` 后，可通过 `POST /v1/artifacts`、MCP 的 `artifact_register` 或 CLI 提交上述受控 `podTemplate`。同一条匹配的 ReleasePolicy 规则须显式授予 `register`、`registerTemplate`，并允许该摘要镜像。调用方还需 `read`，应用审批模式须为 `independent` 或 `dual`。已有仅登记镜像的授权保持原行为。若希望由 CI 统一登记，镜像仓库仅检查可用性，请在 `sources.json` 中设置 `verifyOnly: true`，避免自动轮询抢先登记同一版本。

例如，上一版已经审批了 `LOG_LEVEL`、`readinessProbe` 和 CPU 配置，下一版可通过 JSON 明确移除这些设置。

```bash
agentctl artifact register shop/orders --release-version v4 \
  --image "registry.example.com/shop/orders@$IMAGE_DIGEST" --pod-template - <<'JSON'
{"env":{"REGION":"west"},"remove":{"env":["LOG_LEVEL"],"readinessProbe":true,"limits":["cpu"],"requests":["cpu"]}}
JSON
```

`IMAGE_DIGEST` 填完整的 `sha256:…` 摘要。通过 `artifact_list` 核对登记内容和 `artifactDigest`。即使镜像相同，模板变更也必须使用新版本。登记不会授予发布权限，发布审批仍需核对合并后生效的模板与删除项。

`remove` 可列出此前已审批的 `env`、`requests`、`limits` 键，也可将 `startupProbe`、`readinessProbe`、`livenessProbe` 或 `terminationGracePeriodSeconds` 设为 `true`。移除终止宽限期会恢复 Kubernetes 默认的 30 秒。移除资源请求时应同时移除相应上限，避免 Kubernetes 按上限补回请求。两个槽位在复用时分别执行删除，直到新版本显式重新设置。省略字段表示继承，不接受 JSON `null`。回退会恢复原值和环境变量顺序。

如果只设置 CPU 或内存上限，且两个槽位均没有相应的请求值，生效模板会包含按上限补写的请求值。审批时应同时核对两项。原先已有的请求值需显式设置后才纳入模板管理。

直接回退恢复当前稳定发布的上一版。要恢复更早的受控模板，可用历史 `run_context(view=full)` 中的 `run.release.candidate.template.podTemplate` 和已核实的镜像摘要，逐项对比当前生效模板。用 `remove` 显式移除后来新增的受管项，按新版本登记并重新审批发布。保留所需的历史记录、镜像和配置。历史数据缺失时先恢复证据，不能只用旧镜像推断配置。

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
| `maxReplicas`、`maxScaleDelta` | 副本总量和变化幅度限制。StatefulSet 和 Operator 管理的自定义资源未指定副本上限时，默认上限为 10000。StatefulSet 发布仍要求当前副本数与目标版本一致 |
| `maxChangedResources` | 单次计划可变更的不同资源数量上限。StatefulSet、Operator 管理的自定义资源和 DaemonSet 默认允许变更一个工作负载，如声明了版本化 ConfigMap 则额外计入一个。显式上限优先 |
| `onBreach` | 执行失败等风险触发后选择 `pause` 或 `rollback` |
| `decisionTimeoutSeconds` | 每道决策门禁的等待秒数，范围 1 至 86400，未指定时为 300 |
| `onDecisionTimeout` | 决策或受控停留超时后选择 `pause` 或 `rollback`，省略时使用 `onBreach` |
| `spec.drainSeconds` | 应用顶层的固定排空等待，范围 1 至 240 秒。期间核对路由和端点，不统计活跃请求 |

控制器切主、暂停、接管、交还不会重置已开始的门禁时钟。已切流但尚未进入下一门禁的受控停留也有期限。到期或执行失败时先处理在途写入，再按策略暂停或恢复。没有可逆变更时暂停。熔断后的发布不能通过继续或交还绕过恢复。恢复失败会阻止新发布，先核实原因和受管现场再处理原任务。业务异常或观测中断需要外部 Agent 自行处置。它离线期间，AgentCD 不会根据业务变化主动调整流量。

## 蓝绿发布与 HPA、KEDA 共管

切流前，AgentCD 按 Pod、ReplicaSet 和 Deployment 的 UID 核对后端归属。即使没有模板或版本固定规则，匹配 Service 标签的其他 Deployment 也会阻止切流。回退还会复核热备槽的实际镜像、配置、端口和就绪状态。遇到 `FOREIGN_BACKEND` 或 `RESOURCE_DRIFT` 时，先核实对象归属、消除错误匹配或恢复目标版本，再按运行上下文重试。不要直接改正式 Service 或扩缩容目标。

在接管或首次发布前，为两个槽位指定一个同命名空间的现有扩缩容资源。省略 `spec.autoscaling` 时仍按固定副本数管理。

```yaml
# DeliveryApplication.spec
strategy: blueGreen
autoscaling:
  kind: HorizontalPodAutoscaler
  name: orders-capacity
minReady: 2
```

KEDA 使用 `kind: ScaledObject` 和 ScaledObject 名称，生成的 HPA 继续由 KEDA 控制。支持 `autoscaling/v2` 和 `keda.sh/v1alpha1`。接管时扩缩容目标应为当前承载流量的 `apps/v1` Deployment，首次新建时应指向首个槽位。最小副本数须至少达到 `minReady`，最大副本数须在 `risk.maxReplicas` 以内。两个槽位都保留运行容量，省略 `idleSlot` 和 KEDA 的 `idleReplicaCount`。缩容至零与就绪下限不兼容。

用 RoleBinding 在应用命名空间绑定可选的 `agentcd-autoscaling` ClusterRole。若需进一步收窄权限，可让控制器列出 HPA 和 ScaledObject 以发现冲突，仅为指定的扩缩容资源授予 patch 和 get。使用 KEDA 时，还要允许读取其生成的 HPA。在 ReleasePolicy 的同一条规则中显式加入 `retargetAutoscaler` 动作，在 `resources.HorizontalPodAutoscaler` 或 `resources.ScaledObject` 下列出资源名称，在 `resources.Deployment` 下列出两个槽位。仅有通配动作不足以切换目标。`risk.maxChangedResources` 需计入新增的扩缩容资源。

AgentCD 用版本中的 `replicas` 初始化新建槽位。已有槽位保留实时副本数。复用槽位或切流前，AgentCD 会核对目标槽位实际副本数是否在 `minReady` 到 `risk.maxReplicas` 之间。若预览报 `REPLICA_LIMIT`，先将空闲槽位调整到允许范围，再重新预览。接管、巡检、回退允许范围内的副本数变化，仍核实就绪状态、资源身份、模板和端口。正式 Service 验证候选后端就绪后，发布步骤会校验 UID 与资源版本，只修改 `spec.scaleTargetRef.name` 和操作标记。预览列出切换前后的目标。KEDA 报告已生成 HPA 时，AgentCD 会核实其归属并等待目标一致。回退会重新校验原槽权限，先恢复扩缩容目标，再切回流量和清理候选。指标、触发器和阈值保留原值。若扩缩容资源丢失、被替换、与其他控制器冲突或意外指向其他目标，应先核实现场。避免另用 ManifestBundle 绑定同一资源。

蓝绿发布会核对实际后端 Pod 的主容器镜像和配置引用。接管时已有的共享 `envFrom` 引用随模板保留，核对的是引用本身，外部共享配置的内容仍由原管理者维护。旧记录若缺少继承凭据且已有额外引用，先核实来源再重新建立基线。暂停中的 Deployment 不能作为就绪后端。回退到接管槽时，在切换 HPA 或 Service 前先核验原选择器对应的实际 Pod、就绪状态和版本化 ConfigMap 的 UID 与内容。

通过发布门禁和切换 HPA 或 KEDA 前，AgentCD 会复核正式 Service 的类型、公开端口、目标端口及 `publishNotReadyAddresses`，并检查候选 Pod 和版本化配置。实际 Pod 的 `envFrom` 与模板不一致时，该组 Pod 不计入已确认版本。回退前也会核对目标槽和服务身份。若候选版本新建的 ConfigMap 需要保留，先恢复正式流量，再核对该配置。遇到同名替换会保留现场对象并报告漂移。

Deployment、StatefulSet 和 DaemonSet 的主容器必须在运行、已就绪，并有镜像名称和镜像 ID。若 Pod 或 Ready 条件上报了观测代数，它必须跟上当前代数。可比较的运行时镜像与计划冲突时不能晋级。多架构镜像的本地 ID 可能与清单摘要不同，单凭本地 ID 无法证明清单身份。巡检在缺少运行证据或版本化配置不符时会保留差异并省略无法确认的版本。

## StatefulSet 起始序号与自定义资源

关于 `StatefulSet`（`strategy: partition`）、Operator `CustomResource`（`strategy: operator`）、`DaemonSet`（`strategy: wave`）、`ManifestBundle` 以及 `agentctl review`/`discover` 的完整人工把关指南，详见[有状态交付与清单包](stateful.md)。

StatefulSet 分区发布核验已更新和仍应保留旧版本的两组 Pod。StatefulSet 和 DaemonSet 在审批和最终确认时按计划中的主容器名检查实际 Pod、就绪状态与修订。汇总计数与实际 Pod 不一致时不能确认稳定。Operator 应用通过 `managedFields.configPath` 管理声明的参数，不能在 `artifactSource` 中配置版本化 ConfigMap。

巡检会核对 StatefulSet 和 DaemonSet 所引用的版本化 ConfigMap 的 UID、不可变性和内容。Operator 接管和巡检会逐项比较当前版本在 `managedFields.configPath` 下声明的参数。其他参数仍由外部管理。配置证据不符时，即使镜像相同也不能据此确认版本。

每次推进分区或波次时都会复核之前的更新。DaemonSet 有可调度节点但金丝雀选择器没有命中任何节点时，先检查标签并调整选择器。StatefulSet、DaemonSet 和 Operator 有稳定基线且允许恢复时，新生成的回退步骤会等待旧版本重新就绪，再完成回退和后续清理。升级前已持久化的回退步骤仍按原顺序执行。

三副本 StatefulSet 设置 `spec.ordinals.start: 7` 时，`partitions: [2, 0]` 先更新 9 号 Pod，再更新 8 和 7 号 Pod。分区值表示暂不更新的副本数，Pod 和 PVC 名称使用实际序号。

为 Operator 应用生成计划前，先安装 CRD，等待 Kubernetes 提供所需版本。AgentCD 按 API 组、版本和类型（GVK）查询资源复数名和作用域。Operator 交付仅支持应用命名空间内的资源。

ManifestBundle 可包含集群级资源，须明确允许对应 GVK，并授予控制器所需权限。集群级资源应省略 `metadata.namespace`。命名空间级资源默认使用目标命名空间，且必须处于允许范围内。命名空间、类型和名称共同确定一条绑定。不同发布版本间可升级同组资源的 API 版本。两个对象不能共用一条绑定，即使它们属于不同 API 组。

首次发布时，可将 Namespace 或 CRD 与依赖它的对象放在同一个 ManifestBundle 中。如果 Kubernetes 因该命名空间尚不存在或尚未提供对应的自定义资源 API 而无法预演，预览会在依赖对象上标记 `deferredDryRun: true` 并给出警告。此时摘要只覆盖提交的清单。执行器等待 Namespace 激活或 CRD 建立后，先完成服务端预演，再写入依赖对象。若准入检查失败，先前已创建的 Namespace 或 CRD 会保留。权限拒绝仍会阻止发布。

使用 `bundle_inspect(view=live)` 查看每个受管对象的 `gvk`、`namespace`、UID 和清单摘要。空命名空间表示集群级资源。

## 退出 ManifestBundle 管理

先停止外部提交，等待活动任务和其他审批结束。在控制命名空间按需为控制器绑定可选 Role `agentcd-bundle-retirement`，为执行人显式授权对应动作、目标命名空间和 `resources.ManifestBundle` 中的应用名。通配动作不授予退出权限。两种动作都需人工身份执行，均会移除声明、绑定和活动目录，保留审计记录。

- `bundleDetach` 保留全部工作负载，适合交还其他控制器。
- `bundleUninstall` 还要求 `prunePolicy: manual`、`approval.requireHuman: true`、独立或双人审批以及对应的工作负载权限。仅删除经核实由 AgentCD 创建、仍在范围内且 UID 匹配的可删除对象。已接管、受保护和来源不明的对象保留。若所有权、终结器或身份冲突导致预览失败，先核实现场。不要把卸载用于绕过拒绝清理的策略。

用 `app_environment` 预览绑定，核对每项的 `retain`、`absent` 或 `delete`。绑定超过 64 条时，已完成删除且有退休凭据的历史绑定按 `retiredCount` 和 `retiredHead` 汇总，待删除的对象仍逐项列出。预览不写入归档。提交前重新核对集合，提交后按绑定 UID 和摘要分批释放。升级控制器前先应用新版 `deploy/crds.yaml`，使 DeliveryArchive 支持 `retired` 类型。

卸载由提案人发起同一摘要的审批，人工执行人再次预览后提交。收到响应前连接中断时，以原请求 ID 查回结果。若已部分删除且请求失败，先重新核实剩余清单。单个对象等待删除确认最长 90 秒。

退出操作已经提交但声明或绑定发生变化时，`agent_inbox(view=pending)` 会显示 `BUNDLE_RETIREMENT_PENDING`。该目标保留待处理回执，其他目标仍可继续执行。管理员应核实终结器、对象 UID 及原审批内容，处理阻塞后核对原请求的结果。重试只完成交还手续，不会再次删除工作负载。

## ManifestBundle 就绪检查与回退清理

启用 `waitReady` 时，接管预览和执行都会即时检查现场健康。若返回 `BUNDLE_UNHEALTHY`，等对象恢复后再预览。发布在等待就绪和清理后会复查对象身份、归属及受管内容。自定义条件不能覆盖 Job 的失败状态。Pod 的 `Ready` 条件若带有 `observedGeneration`，该值也必须跟上当前代数。集群仍提供 `v1beta1` 版本的 Gateway 或 HTTPRoute 时，使用与 `v1` 相同的就绪判定。

首次写入和恢复执行都会核对已预演的结果。准入控制器改写了审批过的内容时，运行会以 `RESOURCE_DRIFT` 暂停，保留旧资源和原稳定版本。核实现场后重新预览。新建预览会排除自动分配的 Service IP 和端口、Job 选择器标识以及 Pod 投射卷随机名称。用户指定的值仍参与比较。巡检会报告显式声明的 `metadata.finalizers` 缺失，忽略仅顺序不同的情况。

审批摘要按 GVK、命名空间和名称标识对象。清理前重新核对实时归属，新增控制器属主会阻止删除。Deployment 的自动修订号不会单独触发漂移。升级前已存的旧摘要若无法精确核对，应重新审查现场。部分写入后重发只继承同一绑定、同一对象 UID 的创建凭据。

普通发布未选择清理时，受管对象仍保留绑定。即使后续版本也不再声明这些对象，仍会在预览中列出可追溯的清理项。逐项检查 GVK、命名空间、名称、UID 和现场差异。切换同一资源的 API 版本不会把原对象列为待删。执行清理后再次核对所有目标的 UID，启用 `waitReady` 时还会再次检查就绪状态。提交后遇到同名新对象或现场内容变化时，停止执行并重新核对，不能沿用旧审批扩大写入范围。

`spec.waitReady` 默认关闭。启用后，所有已应用对象都要就绪，才会清理旧对象并更新稳定版本。`spec.timeoutSeconds` 限制一次应用、修复或回退的完整步骤，包括就绪等待和控制器重启后的剩余时间。默认 300 秒，可设为 1 至 86400 秒。超时后运行暂停，步骤返回 `TIMEOUT`。用 `run_context(view=full)` 查看步骤结果中的 `pending`，定位第一个未就绪对象。Kubernetes 已接受的写入可能仍然生效，恢复前先核对现场。

```yaml
waitReady: true
timeoutSeconds: 120
healthChecks:
  - gvk: {group: external-secrets.io, version: v1, kind: ExternalSecret}
    namespace: shop
    name: settings
    conditions:
      - {path: ".status.conditions[type=Ready].status", equals: "True"}
```

内置检查覆盖 Deployment、StatefulSet 和 DaemonSet 发布进度、Pod 就绪、PVC 绑定、Namespace 激活、LoadBalancer 入口、Job 完成、CRD 建立（`Established` 与 `NamesAccepted`）、Gateway `Programmed`、HTTPRoute/GRPCRoute 全部 `parentRefs` 的 `Accepted` 与 `ResolvedRefs`，以及 ExternalSecret/SecretStore/ClusterSecretStore 的 `Ready`。其他资源会核对实际 UID，存在 `Ready` 条件时还会检查其状态。自定义条件可对 `.status` 下的标量或按名称选取的条件做字符串等值检查。每个声明的对象必须同时属于当前版本清单和允许范围，所有条件都要满足，已上报的观测代数也必须跟上当前代数。预览中可查看检查条件和时限。

只有本次接管期间实际生效过且仍可核验运行记录与 OCI 摘要的版本能作为回退目标。新登记或历史不可核验的版本仍需走正常发布流程。即使没有传入预览摘要，回退也会核对现场身份。清理后会保留原绑定的身份记录直至显式交还或卸载。允许重建缺失对象，遇到同名新 UID 会停止。

`bundle_rollback` 默认保留多余对象。需要清理时，用曾生效的目标 `bundleVersion` 和 `mode=rollback` 调用 `bundle_plan`，核对 `diffs`、`pruneList`、UID 和提示，再用 `approval_request(mode=bundleRollback)` 申请该版本与该预览的审批。声明须配置手动清理及独立或双人审批，并要求人工身份。人工执行 `bundle_rollback` 时提交同一版本、`prune=true`、`previewDigest`、`approvalDigest` 和原因。正向预览不能授权回退清理。仅清理由本包创建、目标版本不含、清单和绑定与现场 UID 及内容均匹配的对象。接管对象、缺少创建记录的对象、PVC、PV、Namespace 和 CRD 均保留。

对已预览的变更，执行器会在认领或更新每个对象前检查其 UID 与变更前摘要。如果预览时不存在的同名对象已被其他控制器创建，运行会暂停并返回 `RESOURCE_DRIFT`。先检查现场归属，再重新预览。仅切换 HorizontalPodAutoscaler 等资源的 API 版本时，原对象不会进入删除清单。

持续无人值守纠偏仅适用于明确授权的低风险目标。Agent 按 [MCP Skill](../../skills/agentcd-mcp/SKILL.md) 逐次预览、执行和复验。巡检发现异常时发出 `bundle.drift` 事件，状态为 `Drifted`。启用 `waitReady` 后，即使清单一致，健康检查失败也会报告 `BUNDLE_UNHEALTHY`。预览受阻会报告对应错误码，无法完成观测则报告 `BUNDLE_OBSERVATION_FAILED`。遇到这些情况先排查原因，暂停自动写入。只有巡检成功、无差异且健康检查满足时才报告 `Resolved`。

巡检每 5 秒判断一次是否到达 `intervalSeconds` 约定的时间。单次观测耗尽 20 秒预算时，仍在任的主控制器记录观测失败。确认事件或重启客户端后，用 `agent_inbox(view=pending)` 找回未解决的漂移。有权限时，`view=actionable` 会提示执行 `bundle_repair` 预览。巡检确认恢复后，待办才会消失。
