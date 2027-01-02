# Agent 收件箱、协作与交付保障

外部 Agent 通过收件箱续办交付。日常发布使用默认工具。独立评审、认领转交、订阅和投递管理分别启用 `approval`、`collaboration`、`operations` 角色。管理员按应用配置策略，服务端在执行前检查当前授权、预览、票据和业务门禁。

## 从未处理的事件开始

新会话优先用 `agent_inbox(view=actionable)` 查当前主体可处理的任务。按权限、当前控制权、邀约、独立评审资格和投票进度筛选。恢复与结果不明的操作优先，其次是干预和交接，再到门禁、审批和修复。MCP 在 `pending[]` 附加 `available`，按 `requiresRole` 选择扩展。`view=pending` 可查看包括他人待办在内的当前事项，`view=events` 用于消费持久事件。三者均需 `read` 和 `subscribe`。单应用待办不接受 `after`。不要确认待办或分页位置。

如果没有拿到请求 ID，`request_get(view=unresolved)` 按当前身份找活动请求，`request_get(view=recent)` 也能找到已结束的变更。两者只需目标读取权限，能在没有本机文件的环境工作。详见[响应丢失处理](api.md#响应丢失或本机记录缺失)。

```bash
agentctl identity get
agentctl agent inbox --view actionable
agentctl agent inbox --view pending
agentctl request get --view unresolved --namespace shop --app shipping
agentctl agent inbox --limit 20 --wait-seconds 20
agentctl app inspect shop/shipping --view diagnosis
agentctl approval get shop/shipping
agentctl rollback readiness shop/shipping
```

1. `agent_inbox` 从当前身份拥有 `read` 和 `subscribe` 的目标中选取有未确认事件的应用。默认不需要提前建订阅。带 `--subscription NAME` 时只读取该身份已在各应用登记的同名订阅，沿用原有过滤条件和确认进度。
2. 顶层 `next` 用于 `--after` 翻到下一批目标。默认每批 20 个应用，最多 100 个。仅首批支持长轮询，等待 1 至 30 秒。遍历完成后去掉 `after` 开始新一轮。并发写入期间各批的读取时间可能不同。
3. 每个 `items[]` 含独立的 `target`、`acknowledged`、`latestSequence`、`floor`、`events` 和 `cursor`。一次最多扫描 64 条，返回最多 8 条命中事件。即使过滤结果为空，游标也可能前进。按集群、目标和事件 ID 去重。遇到条目中的 `error` 时保留该目标进度，其他应用可继续处理。
4. 用 `app_inspect(view=diagnosis)` 核对稳定代次、执行方、控制代次、待决步骤、门禁期限、熔断、现场差异、恢复来源和审批。具备 `delivery` 时还能看到投递积压。忙碌时可能只有上次同代的 `lastReadiness`。读取失败、`Unknown` 和缺失字段都不能视为健康。以 `issues`、`actions` 和最新 `run_context` 为线索，写入前重查前提。
5. 在本地持久化这批事件的处理结果后，按应用执行 `agentctl inbox ack shop/shipping --cursor "$cursor"`。命名订阅要带同一个 `--subscription NAME`。只确认已处理过的连续区间。单应用指定 `after` 只用于历史重放，正常确认前需省略该参数重新读取。应用游标、顶层分页标记和 `run_context` 的游标各有用途，不能混用。

默认收件箱首次确认时创建 `_inbox` 检查点，与命名订阅共享每个目标 64 个的上限。停用该身份的默认消费进度可用 `agentctl event unsubscribe shop/shipping --subscription _inbox`。再次使用默认收件箱时会从未确认状态开始。多个进程共用身份和检查点时，应自行串行处理或使用不同的命名订阅。

### 跨过保留窗口

原确认位置早于保留窗口时，`agent_inbox` 会带回需要核对的快照。显式重放已过期的事件 ID 会返回 410 `EVENT_CURSOR_EXPIRED`。此时省略 `after`，使用相同目标和订阅读取当前待办。没有核对摘要时，`inbox_ack` 不能跨过缺口。

- 从 `agent_inbox` 获取对应目标的 `reconciliation`、`reconcileDigest` 和 `cursor`。原来使用命名订阅时必须传同名参数。`missed` 统计已过期的序号跨度，包含可能被过滤掉的事件。
- 比对目录摘要、最近登记、稳定状态、最后一次发布、当前任务、待决步骤、审批和已记录的巡检结果。再用 `artifact_list`、`release_history`、`app_inspect(view=diagnosis)` 和现场证据核实仍需开展的动作。记录无法恢复的历史，处理当前保留页。
- 以该页游标和原样摘要调用 `inbox_ack`。若缺口或快照已变化，重新读取并核实。`INBOX_INCOMPLETE`、`HISTORY_INCOMPLETE` 或归档缺页时先修复数据，不能跳读。摘要只证明确认针对同一份快照，无法重建过期事件。

```bash
agentctl agent inbox --subscription reviewer
# 完成上述核对后使用同一项返回的两个值
agentctl inbox ack shop/shipping --subscription reviewer \
  --cursor "$cursor" --reconcile-digest "$reconcile_digest"
```

## Webhook 失败与恢复

按[事件接收端配置](maintenance.md#webhook-投递)设置 `AGENTCD_EVENT_WEBHOOK=1`。管理员在 Secret 的 `destination.json` 设置 `maxAttempts`（默认 6，范围 1 到 32）和 `maxPendingSeconds`（默认 600，范围 5 到 86400）。后者从事件生成时间起算。仍匹配的老事件至少尝试一次，发送成功就正常确认。失败触及任一限制或路由不再可用时，系统将原事件、原路由摘要、尝试次数、最后错误和时间写入死信，再继续后续投递。隔离后重放可能晚于新事件到达。

```bash
agentctl webhook status shop/shipping --limit 30
agentctl webhook control shop/shipping -f change.json
agentctl webhook status shop/shipping
```

状态与变更都要求 `read` 和 `delivery`。查看 `pending`、`oldestSeconds`、`head`、`delivery`、`deadCount`、`items` 和新配置的 `route`。用 `--after "$next"` 继续读取死信，单页最多 100 条。以下三种操作都需要可审计的 `reason`。CLI 的目标可由位置参数提供，MCP 和 HTTP 正文用嵌套的 `target`。

| 操作 | 指定字段 | 适用条件 |
|---|---|---|
| `isolate` | `eventId` 取当前 `head.id` | 确认首条阻塞后手工隔离。首条已变时重新核对 |
| `replay` | `fromRoute` 和 `toRoute` 都等于当前 `route`，可指定 `eventId` | 原接收端恢复后重投一条或该路由现有的全部死信 |
| `migrate` | `fromRoute` 取原事件的 `hook`，`toRoute` 取不同的当前 `route`，不传 `eventId` | 管理员已更新接收端并重启后，显式迁移快照范围内匹配的待投递事件和死信 |

例如，仅向已核实的原路由重放一条死信。变量取自最新的 `webhook_status`，先检查 `items[].event.hook` 与当前 `route` 相等。

```bash
jq -n --arg id "$event_id" --arg route "$route" \
  '{mode:"replay",eventId:$id,fromRoute:$route,toRoute:$route,
    reason:"Receiver recovered. Verified durable deduplication."}' > change.json
agentctl webhook control shop/shipping -f change.json
```

命令的 `Applied` 表示恢复请求已记录。按返回的审计任务核实发起者和理由，再读 `migration`、`replay.done`、`delivered`、`failed`、`lastError` 和剩余积压。重放失败仍留在死信中。在线投递与批量重放交替进行。事件和事故 Webhook 由持久化队列统一重试。接收端已读完正文但返回响应头前断线时，本次尝试记录传输错误，后续按重试策略处理。接收端仍须按 `Idempotency-Key` 去重。迁移只重置匹配原路由的队首重试进度。若迁移仅涉及后续事件，当前队首保留失败次数、最后错误和下次重试时间。重放没有权限更改接收端白名单，也不会推进拉取订阅。配置失配时先由管理员修正 Secret，禁止在命令里传入地址或凭据。

隔离记录按 64 条封页，成功重投后删除对应条目。未处置死信会持续占用存储，应监控[投递指标](observability.md)并定期处理。切主、超时和人工隔离前已经在途的请求均可能造成重复送达。接收端应保留原事件 ID 的去重记录。同一事件 Webhook 为熔断和恢复失败保留独立工作线程、游标、重试与死信。`webhook_status`、`webhook_control` 都需在处置这类事件时传 `lane=incident`，普通事件默认 `lane=standard`。

### NotificationPolicy 诊断与分目标恢复

针对声明式 [`NotificationPolicy`](maintenance.md#通知策略与飞书投递) 目的地，使用 `operations` 角色下的三个工具：

```bash
agentctl notification preview shop/shipping --event-type release.completed
agentctl notification status shop/shipping --run-id "$run"
agentctl notification control shop/shipping -f notif-change.json
```

- `notification_preview`（仅需 `read`）对受管或独立目标做只读路由演练，返回匹配层级（`exact`、`label`、`wildcard`）、凭据可用状态（`ready`、`secret_unavailable`、`unconfigured`）、被排除策略与告警，绝不泄露凭据。
- `notification_status`（需 `read` + `delivery`）查看各目的地的游标、待投递数与死信，或传入 `--run-id` / `--event-id` 精确解释每个目的地的投递结果（`no_matching_policy`、`filtered`、`pending`、`delivered`、`failed`、`dead_lettered`、`unknown`）。死信历史过期或投递记录已回收时，仅凭游标无法证明成功的事件会显示 `unknown` 和 `reason=delivery_history_unavailable`。读取归档异常时返回错误。
- `notification_control`（需 `read` + `delivery`）按精确的 `fromRoute`、`toRoute` 路由指纹与 `reason`，仅对单个 `(target, policy, destination, lane)` 执行幂等 `isolate`、`replay` 或 `migrate`，不影响或重放同目标下的其他目的地。 迁移期间接收端再次变化时，受迁移约束的积压事件会按已确认的目标指纹隔离，重新确认后可重放。

最多同时匹配 8 个目的地。切换策略时，旧目的地的积压保留独立游标直到处理完毕。读取应用或清单包声明失败时，控制器返回错误并保留重试机会。

首次投递前若 Secret 不可用，自动隔离（`RouteUnavailable`）或手动隔离（`OperatorIsolated`）的死信都可能没有 `event.hook`。补齐 Secret 后，用 `notification_status` 核对该目的地当前的 `route`。选择 `mode=replay`，将 `fromRoute` 和 `toRoute` 都设为这个指纹，并指定确切的 `eventId`。批量重放和迁移会跳过尚未绑定路由的事件。单条重放失败时，死信会保留本次确认的指纹，供后续恢复使用。

## 验证可回退性

在受管应用的 `spec` 中配置制品策略。下例适用于镜像已全部固定为 `registry/repository@sha256:<64 位小写十六进制>` 的应用。静态声明、仓库轮询和 CI 登记均要满足该约束。确认版本库保留了稳定及回退所需的清单和层，并给节点配置拉取权限。

```yaml
spec:
  artifactPolicy:
    mode: enforce
    intervalSeconds: 300
```

- 省略策略时按需查询。`monitor` 额外周期检查并通知。`enforce` 还会在计划和提交时检查，未通过时阻止新的托管发布。接管、重新确认基线和修复分别核对各自所需镜像及现场约束。紧急回退仍可尝试。
- 周期为 5 到 86400 秒，默认 300。主副本对有稳定版、启用且空闲的应用独立检查，结果见 `app_inspect(view=live)` 的 `lastReadiness`。状态变化产生 `application.rollback_changed`。制品检查与现场巡检分别配置。
- 按[仓库配置](onboarding.md#管理员配置)启用 `AGENTCD_REGISTRY=1`。同一应用与仓库已有轮询来源时直接复用。仅需读取清单时，在 `agentcd-registry` 的 `sources.json` 合并以下来源，无需配置轮询间隔。一个目标可关联多个不同仓库，最多一个来源执行标签轮询。

```json
{
  "sources": [
    {
      "target": {"namespace": "shop", "app": "shipping"},
      "repository": "registry.example.com/shop/shipping",
      "verifyOnly": true
    }
  ]
}
```

```bash
agentctl rollback readiness shop/shipping --release-version v3
agentctl release plan shop/shipping --release-version v3
```

检查 `checks` 里的 `candidate`、`stable` 和 `rollback`。省略版本可单独核查线上状态。按摘要读取并校验清单与镜像索引中的镜像子清单，对配置和各层做 HEAD 可用性检查。最多处理一层索引、128 个描述符，每个镜像检查至多 1024 个不同的 blob。检查版本化 ConfigMap 的 UID、归属、不可变性与内容。候选配置显示 `CreateFromPlan` 表示可按计划创建。服务端提交检查有效期为 30 秒。现场核验和审批复核结束时仍需有效。收到 `ARTIFACT_CHECK_STALE` 时重新预览并核实可用性。应用或目录变化后也应重新预览。

`ready` 汇总本次所需制品和快照。`rollbackReady` 单独回答当前稳定版有没有可执行的历史回退路径。配置了 [`spec.idleSlot`](maintenance.md#保留策略) 时，另查 `rollbackMode`（`warm` 表示旧槽全量热备、`cold` 表示旧槽已缩容，回退时需先扩容并等待就绪）、`warmUntil` 与 `idleSlot` 状态。首发或没有前序版本时，前者可以为真，后者为假。系统从实际转正任务追溯前序及其原始快照。发生回退后应重新查询，不能根据目录排序推断回退目标。`TARGET_BUSY` 或 `RECOVERY_REQUIRED` 时先核对运行中任务。仓库检查无法保证将来的网络、节点凭据、调度和拉取结果，需另做冷节点恢复演练。

## 变更审批与业务门禁

在 `DeliveryApplication.spec` 设置以下策略。窗口按每天 UTC 计算，含开始、不含结束。支持跨午夜。两端必须同时填写、互不相等，`dual` 必须指定窗口。其他模式不设置窗口时全天允许。提案通过现场核验后开始计时，有效期默认 900 秒，可设为 30 至 86400 秒。核实投票权限期间提案过期会返回 `APPROVAL_STALE`。确认执行前若 UTC 窗口已经关闭，会返回 `WINDOW_CLOSED` 并保留未消费的提案。

```yaml
spec:
  approval:
    mode: dual
    ttlSeconds: 900
    startUTC: "22:00"
    endUTC: "02:00"
```

| 模式 | 托管发布、接管已有应用、重新确认基线、稳定版修复 | 托管发布等待决策时 |
|---|---|---|
| 缺省或 `autonomous` | 遵守原操作的预览、理由、授权与变更窗口 | 执行方判断业务证据 |
| `evidence` | 另需非空的 `reason` 和 `evidenceRefs` | 执行方按门禁逐次提交理由和外部引用 |
| `independent` | 带证据提案，另一个身份同意 | 每道门禁需要 1 个独立赞成票 |
| `dual` | 带证据提案，另外两个身份同意 | 每道门禁需要 2 个不同身份的独立赞成票 |

评审策略与接管归属、资源约束和操作授权同时生效。需要证据或独立审批时会阻止无人值守的自动修复。需由 Agent 修复时开启允许显式修复的巡检策略。变更窗口约束提交、继续决策以及后续正向写入。启用 `requireHuman: true` 时，独立与委托态（`runId != ""`）的变更类 `operation_submit` 同样执行审批、UTC 变更窗口（派发前复核）与 `evidence` 约束，只读 `observe` 与 `readOnly: true` 诊断 Job 不受限制。接近窗口结束时要预留外部验证、评审和切换时间。

### 分配权限

将下列规则合并到适用的 `ReleasePolicy.spec.rules`。两个受众令牌应分别由各自身份持有。审阅者可读取提案、任务和事件，并进行独立评审，无需发布或写工作负载的权限。

```yaml
- subjects:
    - system:serviceaccount:shop:reviewer-a
    - system:serviceaccount:shop:reviewer-b
  namespaces: [shop]
  apps: [shipping]
  actions: [read, subscribe, approve]
```

发起者需 `read`、`propose` 及原操作所需的完整权限。按需单独授予收件箱的 `subscribe`、投递处置的 `delivery`、协作的 `coordinate`。不要用同一身份模拟多名审阅者。调用 `app_inspect(view=permissions)`、`approval_get` 和 `run_context` 检查当前视角。服务端在应用命令时再次授权。

### 从预览到执行

1. 用 `release_plan`、`app_adopt(mode=preview)`、`app_rebaseline(mode=preview)`、`app_reconcile_template(mode=preview)` 或 `app_repair(mode=preview)` 检查实际变更，确认预览允许执行，保存精确的 `previewDigest`。准备可核实的证据引用，最多 8 条，每条 256 字节，整个数组序列化后最多 1024 字节。理由最多 512 字节。不要写入凭据。外部引用的业务含义由评审方核实。
2. 需要独立审批时用 `approval_request` 提案，`mode` 为 `release`、`adopt`、`rebaseline`、`reconcileTemplate` 或 `repair`。除 `repair` 外均须传 `releaseVersion`。每个应用同时只允许一张待审或已批准的提案。收到回执后用 `approval_get` 查看顶层 `status`、`required`、`windowOpen` 以及 `proposal` 中的发起人、变更资源、摘要、截止时间与已有投票。
3. 其他身份核对后用 `approval_review` 传入 `approvalDigest`、`reason` 与 `mode=approve` 或 `reject`。同一身份只能投一次，任一拒绝终止本提案。仅原发起者可用 `withdraw` 撤回待审或已批准的提案。
4. 原发起者在窗口内把同一个 `previewDigest` 与 `proposal.approvalDigest` 交给原操作。服务端校验目标、身份、操作、版本、现场预览、权限版本与有效期。启动后状态为 `Consumed`，`consumedBy` 指向执行任务。丢失回复时用原请求 ID 和原内容找回结果。发生拒绝、撤回、过期或现场变化后重新评估变更，不能用旧票批准新计划。

[重新确认已接管应用的基线](onboarding.md#重新确认已接管应用的基线)从预览开始就需要至少一条独立核验的证据引用，`autonomous` 模式也一样。需要独立审批时，评审者应将 `approval_get` 中的 `proposal.rebaseline` 与各后端的验收证据比对，核实版本变化、资源 UID、具体差异和无法回退的限制。确认时须保留获批的理由、证据引用及其原始顺序。

[模板变更确认](onboarding.md#确认已接管应用的模板变更)始终要求 `independent` 或 `dual` 审批。对照各后端变更前后的证据核实 `proposal.templateReconciliation`，检查新旧模板摘要、所有新增项、适用时的 Secret UID 和同步变化的版本变量。预览时提供 1 至 8 条不重复的 `sha256:` 引用，直到确认时都要保留原顺序。

审核 [exec 启动探针](onboarding.md#审核-exec-启动探针)时，独立计算已评审探针的摘要，与提案中的 `proposed.template.policy.execStartupProbe.digest` 核对。请勿将命令和参数写入审批意见。后续每次继承该探针的托管发布，都须针对候选镜像重新进行发布审批。

以下是提案方的 CLI 示例。已读取 `preview`，并核实 `evidence` 能定位到本次版本的验收记录。评审和提交分别执行，不能以收到提案回执代替审批结果。

```bash
jq -n --arg d "$preview" --arg evidence "$evidence" \
  '{mode:"release",releaseVersion:"v3",previewDigest:$d,
    reason:"Deploy the verified v3 artifact",evidenceRefs:[$evidence]}' > proposal.json
agentctl approval request shop/shipping -f proposal.json
agentctl approval get shop/shipping
```

独立评审者在自己的会话读取提案，核实证据后按判断提交意见。下例为同意。

```bash
agentctl approval get shop/shipping
jq -n --arg d "$approval" --arg r "$review_reason" \
  '{mode:"approve",approvalDigest:$d,reason:$r}' > vote.json
agentctl approval review shop/shipping -f vote.json
```

原发起者确认 `Approved`、`windowOpen` 及提案摘要均符合后再执行。

```bash
jq -n --arg d "$preview" \
  '{target:{namespace:"shop",app:"shipping"},releaseVersion:"v3",previewDigest:$d}' > release.json
agentctl release submit -f release.json --approval-digest "$approval"
```

### 复核当前门禁

`release.waiting_decision` 触发后读取 `agentctl run context "$run"`，核实 `reviews[]`、流量配置、候选制品、阶段就绪时间和截止时间。独立评审者不得是发起者或当前控制方。评审者在外部核验结果，利用建议动作中的 `baseRevision`、`controlEpoch`、`stepId`、`iteration` 和本门禁的 `approvalDigest`，另行提交 `mode`（`approve` 或 `reject`）、理由及自己的 `evidenceRefs`。

```bash
agentctl run context "$run"
agentctl run review "$run" -f gate-vote.json
```

门禁票从首次评审计算有效期，受原决策截止时间限制。更换持有者或变更控制代次后须按新摘要重新评审。达到票数后仍需控制方用理由、外部引用和 `decision=continue` 提交 `run_decide`。只有显式声明 `businessVerdict=Passed` 才记录业务通过。证据不足时在外部继续核实，必要时按授权回退。评审和续租均不延长门禁期限。

## 认领与交接

`run_coordinate` 用于任务安全停点，例如自动模式正在等待决策、已暂停或已委托且没有未决副作用的任务。委托模式下只有原持有者可先认领。接管执行中的任务仍按[工作流控制](workflows.md)处理。修复任务不能改派。

```bash
agentctl run context "$run"
jq -n --argjson rev "$revision" --argjson epoch "$epoch" \
  '{baseRevision:$rev,controlEpoch:$epoch,mode:"claim",
    leaseSeconds:120,reason:"Investigate current release evidence"}' > assignment.json
agentctl run coordinate "$run" -f assignment.json
```

所有动作要附最新 `baseRevision`、`controlEpoch` 和理由。成功后再读取上下文。认领或接受需要 `read`、`coordinate`、`control`、`takeover` 和剩余计划的权限。自动模式还需 `decide`，受管发布还需 `release`。同一次变更的独立审批人不能通过认领成为它的执行人。

| 动作 | 效果 |
|---|---|
| `claim`、`renew` | 认领或续租。租期默认 300 秒，允许 5 到 3600 秒，已有委托期限优先 |
| `offer` | 持有者指定完整的 `assignee` 身份。服务端检查接收资格。原持有者保留控制权 |
| `accept` | 受邀身份核实上下文并接受，可指定租期。服务端重新核权后交接 |
| `withdraw` | 原持有者撤销尚未接受的邀请 |
| `release` | 放弃认领，后续协作方要重新认领。交还自动执行使用原有的 `run_control` |

邀请、接受、续租和交还在权限复核结束时仍需满足原租约。收到 `ASSIGNMENT_CHANGED` 或 `CONTROL_CHANGED` 后，重新读取任务归属、控制代次和决策期限。租约过期不会自动批准发布。控制代次变化使旧写入失效。需要覆盖仍有效的他人认领时，受权接管者还需 `replace`。结果未知的副作用阻止普通认领，应由有处置权限的当前责任方先核实并 `resolve`。

## 紧急恢复

优先读 `app_inspect(view=diagnosis)`、`run_context` 和 `rollback_readiness`。核实当前控制方、已完成的写入、未知副作用、来源快照及线上后端。按[回退流程](applications.md)选择当前任务的回退或以历史任务为来源发起恢复。

回退独立检查原有的 `rollback`、必要时的 `rollbackCreated`、资源权限、当前控制权、归属和恢复前提。窗口关闭、未获正向批准或仓库检查失败均不会单独禁止尝试恢复。需要时先按授权接管，无法证明后端已就绪时保留当前服务，核实故障并恢复条件后再重试。最后检查执行结果、稳定代次、真实 Pod 镜像及业务证据。审计任务可追溯操作者、理由、时间和相关请求。

完整的隔离集群场景见[专项用例](https://github.com/SamuelSupe/AgentCD/blob/v1.2.3/test/e2e/autonomy.py)和[验收记录](verification.md)。
