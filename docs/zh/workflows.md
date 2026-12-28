# 发布执行与控制权

## 两种操作范围

`release_plan` 从已登记的应用、版本、策略和现场生成完整计划。`release_submit` 确认同一份预览。计划内部保留步骤依赖、独立分支并发、资源互斥、受限重试和门禁。已派发的操作具有稳定的操作 ID。调用方可以查看步骤，不能上传通用流程、修改执行中的计划或跳过步骤。若需要改版，先安全结束或恢复现有任务，再获取新预览。

`operation_submit` 每次只接受一个结构化 `action`。独立操作有自己的请求 ID 和结果。

| 范围 | 调用参数 | 执行约束 |
| --- | --- | --- |
| 应用空闲 | `target`、`action` | 建立单独任务，目标有在途任务时返回 `TARGET_BUSY` |
| 已接管的任务 | `runId`、`baseRevision`、`controlEpoch`、`action` | 追加一条人工操作记录，要等到 `Delegated` 且持有有效租约 |
| 托管应用 | 同上，按是否接管二选一 | 可按授权观察、核验。只有 `active` 应用可以运行已登记的任务模板。工作负载写入、流量切换走托管发布 |

完整动作结构见 `agentctl schema operation_submit`。未托管目标可以按策略执行[扩缩容示例](../../examples/shop/scale.json)。已有托管发布的 Agent 可在接管后提交只读检查。用当前 `run_context.actions` 中的参数替换示例 ID 和代次。

```json
{"runId":"run-example","baseRevision":1,"controlEpoch":2,"action":{"type":"endpoints","name":"catalog","minReady":1}}
```

## 已登记的任务模板

模板由管理员写入 `ReleasePolicy.spec.rules[].jobs`，同一条规则需要限定 `subjects`、`namespaces`、`apps` 并授权 `operation`、`job` 等所需动作。以下内容摘自[订单策略](../../examples/shop/access.yaml)。

```yaml
jobs:
- name: smoke-v1
  purpose: check
  image: docker.io/library/busybox@sha256:73aaf090f3d85aa34ee199857f03fa3a95c8ede2ffd4cc2cdb5b94e566b11662
  serviceAccount: orders-script
  interpreter: /bin/sh
  script: echo fixed-ok
```

Agent 只能选择获准模板名。`agentctl operation submit -f examples/shop/job-fixed.json` 使用的请求如下。

```json
{
  "target": {"namespace": "shop", "app": "orders"},
  "action": {"type": "job", "template": "smoke-v1"}
}
```

- 模板用途为 `check` 或 `migration`。镜像固定到 SHA-256 摘要，脚本、解释器、服务账户、可选 `secretRefs`（通过 `envFrom` 挂载至多 2 个业务命名空间 Secret）和结果核实规则由管理员指定。请求不能替换其中任何一项。
- [发布生命周期钩子](applications.md#发布生命周期钩子)（`preDeploy`、`postDeploy`、`prePromote`、`postPromote`、`postRollback`）复用上述模板，但要求更严格：必须是非直连 `check` 模板且 `effect.type=none`、`verification=jobExit`、`requireEvidence=false`。钩子向 `/dev/termination-log` 写入结构化 JSON，采用 fail-closed 判定（`Passed`/`Failed`/`Inconclusive`/`Timeout`，退出码 `75` 表示 `Inconclusive`）。
- 应用暂停或归档后，模板 Job 请求返回 `APP_INACTIVE`。受理时固定模板摘要，调度前复核当前授权及摘要。变更后的模板不会替换已受理的任务。已发出的任务按原 Job 身份、终态和 Pod 停止情况核实。
- 常规 Job 不挂载服务账户令牌。需要直接访问集群时，管理员须配置 `direct: true`、精确的 `boundTarget` 和最小 RBAC。示例[独立账户](../../examples/shop/direct-access.yaml)只允许读取指定 Deployment。令牌权限由 Kubernetes RBAC 决定。
- 迁移、直接访问和配置了 `requireEvidence` 的任务需要额外结果证据。用操作 ID 核实业务系统中的效果，保留可审计的外部引用。不可仅凭退出码重跑迁移。

### 声明外部副作用

管理员可给已登记模板添加以下字段。示例表示某次迁移会永久改变订单表结构。

```yaml
purpose: migration
effect:
  type: database
  reversibility: irreversible
  verification: externalReceipt
  instructions: "Check the migration ledger by AGENTCD_OPERATION_ID and verify the new schema."
```

| 字段 | 可选值和约束 |
| --- | --- |
| `type` | `none`、`database`、`external`、`cluster`。迁移默认 `database`，直接访问默认 `cluster`，普通检查默认 `none`。迁移与直接访问均不能声明 `none` |
| `reversibility` | 无副作用时使用 `notApplicable`。其他情况默认 `irreversible`，有单独补偿流程时可声明 `compensatable` |
| `verification` | 普通检查默认 `jobExit`。非空副作用、迁移、直接访问或指定 `requireEvidence` 时，强制使用 `externalReceipt` |
| `instructions` | 可选的核实说明，限单行 256 字节，不要写入凭据 |

`app_inspect(view=permissions)` 返回模板的有效声明。`release_plan.optionalTemplateRisks` 是可选模板的风险提示，发布不会自动运行这些模板。模板或既有风险变化后，旧预览不能用于提交。`run_context.attempts[].effect` 保存派发时的声明。

Job 停止后，`externalReceipt` 仍须用 `AGENTCD_OPERATION_ID` 在业务系统核验。授权方通过 `run_control` 的 `resolve` 提交 `Succeeded` 或 `Failed` 以及可审计的 `evidence` 引用。控制器保存引用，外部系统真实性由核验者负责。确认成功后，当前操作清除原有的待核实错误。确认失败时返回 `CONFIRMED_FAILED`。最初的待核实原因保留在原事件中。日志和退出码不能证明迁移已完成。

发布上下文通过 `release.rollbackLimits` 展示回退限制，独立操作上下文与精简回执使用顶层 `rollbackLimits`。该列表按类型和可逆性保留次数及最近一笔操作、模板、状态、回执标记，最多六组。结果未知或失败也可能有部分外部效果。完整凭据引用按对应运行的保留期保存。`rollback_readiness` 检查制品等恢复条件。`ManagedKubernetesOnly` 表示回退仅恢复托管资源，不撤销 SQL、外部 API 调用或模板直接执行的写入。即使 `Restored`，也需要按 `externalReviewRequired` 检查旧应用与新数据的兼容性。补偿需要另行授权。

## 接管、交还和失联

控制命令通过 `run_control`、`agentctl run control RUN -f command.json` 或 `POST /v1/runs/{runId}/control` 提交。先刷新 `run_context`，使用其中的 `actions[].arguments`。

| `control` | 额外参数与行为 |
|---|---|
| `takeover` | 可指定 `leaseSeconds`，默认 300，上限 86,400。先进入 `Draining`，确认旧操作终止后变成 `Delegated` 并增加代次。替代尚未过期的持有者需要 `replace` 权限 |
| `renew` | 当前持有者显式延长租约。查询任务和保持 MCP 连接都不会续约 |
| `handback` | 指定当前可恢复的 `resumeAt`。等待已发出的操作终止，复查权限、依赖和现场后交回 `Managed` |
| `pause` / `resume` | 暂停后进入 `Suspended`。恢复只能选择当前提供的 `resumeAt` |
| `cancel` | 停止继续调度。已经生效的变更不会自动撤销。托管回退期间不能取消 |
| `resolve` | 对 `Unknown` 提交 `operationId`、`resolution` 和 4 至 512 字符的 `evidence` 引用。结果为 `Succeeded` 或 `Failed` |

默认等待在途操作自然结束。请求 `cancelActive=true` 需要额外授权。停止 Job 时先收紧活跃期限，仍要核实终态和 Pod 停止。在途原生写入必须核对结果。等待 `blockingOperations` 清空并确认新的模式和代次后再提交下一条变更。

托管门禁使用 `run_control` 接管，原门禁与截止时间保留。交还时只选上下文给出的位置，例如仍待决的 `review25`。回退中的位置使用 `stepId=rollback` 和恢复游标加一。所有步骤完成后才可选择 `$end`。

```json
{"baseRevision":1,"controlEpoch":2,"control":"handback","resumeAt":{"stepId":"review25","iteration":1}}
```

断开连接不会终止托管发布。委托租约过期会停止新的独立操作，等待在途效果核实，之后暂停并清空持有者。授权主体可重新接管。处于 `Draining` 时检查未决操作，勿把接管请求的成功回执当成已取得控制权。`run_coordinate` 管理协作认领和转交，与执行租约分开。

### 处理未决操作

1. 查询 `run_context` 的 `blockingOperations` 和 `control`。处于 `Ready` 且未派发的托管步骤只是预留。按原位置交还时复用操作 ID、版本和原截止时间。委托或已有认领在写入派发记录期间到期，且执行方确认尚未发送时，独立操作会记录 `Cancelled / NOT_DISPATCHED`。交还前被冻结的未发送独立操作也会记录该结果。若进程在写入派发记录后退出，恢复时须先核实现场。
2. 有未决操作时，先核对实际对象或外部系统。持有者租约已过期且程序无法核实时，具有 `takeover` 和 `resolve` 权限的接替者可以申请接管。待核实期间更换该接替人还需 `replace`。此时只登记接替人，仍为 `Draining`，代次不会增加。旧持有者不能提交回执。没有其他未决操作后才会授予租约。
3. 在有 `resolve` 权限的前提下，由当前控制方或交接中的获准主体提交证据引用。Kubernetes 写入声明成功必须验证原操作标记、UID 和受管字段。声明已删除必须验证对象确已消失。确认从未发出的删除仅可报告 `Failed`，且原 UID 仍在、未开始删除。Job 没有可靠终态时不能用声明强行放行。
4. 查询新的代次、阻塞项与 `actions`。确认失败后可按原步骤、轮次恢复其失败处理，不能据此重发原写入。重试部分失败的回退需要明确发送新的回退命令。

## 回退

所有显式回退统一调用 `release_rollback`。按[回退参数组合](api.md#回退)选择当前任务、当前门禁或历史稳定版。回退失败时先处理冲突或缺失依赖，再使用最新的恢复动作继续未完成项。确认此前请求已失败后才为新的处置动作生成 ID。

```bash
agentctl release rollback shop/catalog --source-run-id "$stable_run"
```

回退按每项受管字段的执行前快照恢复，处理顺序为配置依赖、工作负载、就绪核对、HTTPRoute、Service（含多 Service 蓝绿选择器逆序补偿以及已有 `ClusterIP`/`LoadBalancer` 的接管前原选择器还原）和 Ingress，随后按需执行零循环的 `postRollback` 钩子。同一 UID 上连续修改的 HTTPRoute 合并回退到初始规则。带排空要求的路由恢复后先确认入口、`externalTrafficPolicy: Local` 覆盖和静默期，再继续清理。旧配置引用会恢复，新建的不可变 ConfigMap 保留。回退本次新建的 HTTPRoute、Ingress、Service 和 Deployment 需额外授权 `rollbackCreated`，按该顺序移除，并检查原 UID、定义摘要和删除前的资源版本。任何无法核实的变更都会保留证据。首次创建对象后被别人改动时不会直接删除。

恢复范围不包括 Secret 内容、数据库、Job 造成的外部变更或用户自行维护的其他字段。`run.rollback` 给出来源、顺序、游标和状态，`steps[].undoOf` 标识对应的受管操作。回退可能部分完成，外部 Agent 应先核对已恢复项和失败项，避免无条件重发整个计划。
