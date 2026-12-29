# 外部 Agent 的渐进式发布

用 `release_plan` 预览，用 `release_submit` 确认。首次上线、蓝绿和灰度使用同一个接口。控制器只能确认资源改变到哪一步。外部 Agent 决定看什么、看多久以及能否继续，独立观测平台保留原始数据。

## 发布阶段

| 场景 | AgentCD 等到什么状态 | 外部 Agent 应核实什么 |
|---|---|---|
| 首发 | 候选就绪，正式 Service 后端可用，必要时 HTTPRoute 已接受 | 入口是否命中期望版本和配置，业务是否达到目标。此时没有稳定版基线 |
| 灰度 | 预览服务就绪，每个权重被入口接受后分别开放 `reviewN` | 分版本核查实际请求比例、覆盖度、响应和业务结果。配置权重无法证明实际分布 |
| 蓝绿 | 正式 Service 切换（支持单/多 Service 与已有 `LoadBalancer` 及 `externalTrafficPolicy: Local` 覆盖校验），目标后端可用，开放 `review100` | 确认各 Service 入口请求是否到达候选版本，并按外部保留的切换前基线对比 |
| 生命周期钩子 | 按声明运行 `preDeploy`、`postDeploy`、`prePromote`、`postPromote`（锚定切流截止时间）及零循环 `postRollback` Job | 查看钩子证据（`Passed`/`Failed`/`Inconclusive`/`Timeout`），但钩子通过不能替代外部业务核验 |
| 转正 | 100% 明确授权，正式路由和端点完成核验，固定等待结束，最终资源检查通过 | 查询真实流量和目标达成情况。固定等待结束不能证明活跃请求为零 |
| 恢复 | 回退受管资源（含多 Service 选择器逆序补偿），核对可用性、可选 `postRollback` 钩子和稳定指针 | 独立复查业务，核实数据库迁移等外部变更的实际结果 |

示例 `shop/catalog` 采用 25%、50%、100% 三道门禁。100% 通过后才把正式 Service 指向新槽，并把 HTTPRoute 后端从预览 Service 归一到正式 Service。`shop/shipping` 蓝绿只需要一次 100% 决策。蓝绿和首发在等待确认时，业务已有可能到达候选版本。

## 单次决策

先读取或等待当前状态。`run` 为本次发布回执中的 `runId`。示例假设已在 Linux 中创建权限受限的 `work` 临时目录。

```bash
agentctl run context "$run" --until action --wait-seconds 30 > "$work/context.json"
jq '{cluster,target,externalTaskId,stage,stageReadyAt,routeAcceptedAt,
     configuredTrafficPercent,decisionDeadline,release,control,actions,
     reviews,issues,finished,timedOut,outcome}' "$work/context.json"
```

1. 使用 `cluster`、`target.namespace`、`target.app`、`release.candidate` 和可选 `release.stable` 选择外部查询对象。核对制品摘要、Deployment 和槽位，避免把旧版本、其他集群或仅预览的请求混入样本。
2. 使用 `stageReadyAt` 之后的独立窗口。HTTPRoute 路径还会有 `routeAcceptedAt`，记录控制器确认路由就绪的时刻。若无法把业务请求可靠归属到实际版本，保持等待或执行允许的恢复动作。
3. 判断数据覆盖、时效、请求量、错误率、延迟和用户指定的目标。所有阈值及原始数据都由外部保留。把报告保存到外部系统，取得稳定、非敏感的引用 `ref`，准备简短事实说明 `reason`。
4. 再读上下文，对照原运行、阶段、制品、步骤迭代、控制代次、就绪时间和剩余时间。发生变化时重新核实。按当前 `actions` 选取一种动作。审批者还须[独立投票](autonomy.md#复核当前门禁)。

### 授权继续

以下示例同时声明业务通过。只有外部核验支持该声明时才能执行。只授权继续、未对业务作出结论时可省略 `businessVerdict`，保留理由与引用。没有声明时，AgentCD 不会推断业务通过。观测不足本身不能作为放量理由。

```bash
agentctl run context "$run" > "$work/current.json" &&
jq -e --slurpfile seen "$work/context.json" --arg reason "$reason" --arg ref "$ref" '
  def gate: {cluster,target,runId,appliedRevision,controlEpoch,stage,stageReadyAt,decisionDeadline};
  select(.stageReadyAt and (gate == ($seen[0] | gate))) |
  .actions[] | select(.tool=="run_decide" and (.choices | index("continue"))) |
  select(.arguments as $a | any($seen[0].actions[]; .arguments == $a)) |
  .arguments + {decision:"continue",businessVerdict:"Passed",reason:$reason,evidenceRefs:[$ref]}' \
  "$work/current.json" > "$work/decision.json" &&
  agentctl run decide "$run" -f "$work/decision.json"
```

`evidenceRefs` 可以是外部工单、报告或带内容摘要的对象标识。禁止在理由和引用中放入凭据、签名 URL 和敏感原文。AgentCD 存储这些声明用于审计，不请求、解析或验证它们表示的数据。授权身份对真实性负责。

### 拒绝并回退

若外部核验明确失败，使用门禁提供的 `release_rollback`。外部证据无法支持确定结论、但策略要求回退时，声明 `Inconclusive`。本例使用 `Failed`。

```bash
agentctl run context "$run" > "$work/current.json" &&
jq -e --slurpfile seen "$work/context.json" --arg reason "$reason" --arg ref "$ref" '
  def gate: {cluster,target,runId,appliedRevision,controlEpoch,stage,stageReadyAt,decisionDeadline};
  select(.stageReadyAt and (gate == ($seen[0] | gate))) |
  .actions[] | select(.tool=="release_rollback" and .arguments.stepId!=null) |
  select(.arguments as $a | any($seen[0].actions[]; .arguments == $a)) |
  .arguments + {businessVerdict:"Failed",reason:$reason,evidenceRefs:[$ref]}' \
  "$work/current.json" > "$work/recovery.json" &&
  agentctl release rollback -f "$work/recovery.json"
```

同一个运行进入恢复流程。检查 `outcome.deliveryOutcome`、`resourceVerification`、`recovery`、`stableVersion` 和 `businessVerdict`。`Completed` 可以表示完成回退。业务拒绝和资源恢复成功可以同时成立。

## 接管与恢复

- 暂不决策时在外部等待。可用 `run_context` 的 `until=change` 和已有游标等待其他操作者或超时动作，避免循环查询已满足的 `action` 条件。
- 使用 `run_control` 接管，等候 `control.mode=Delegated` 且持有者为本主体，再使用 `operation_submit` 核对受管资源或执行授权模板。交还时沿用返回的 `resumeAt`。先前门禁的截止时间不因接管、交还或切主而重置。
- 到期按 `onDecisionTimeout` 暂停或回退。无可逆变更时暂停。业务侧异常由外部 Agent 触发处置。Agent 离线时不会因为业务退化而提前熔断，也不会自动放行。
- 已转正的发布只能通过当前稳定版的来源运行回退。恢复失败先核实阻塞点，按当前动作接续。见[执行与控制权](workflows.md)和[跨会话恢复](api.md#响应丢失或本机记录缺失)。

## 独立观测演练

[1.1.1 验收](https://github.com/SamuelSupe/AgentCD/blob/v1.1.1/docs/zh/verification.md)使用位于控制器之外的 Prometheus。外部客户端向真实入口发出 HTTP 请求，解析演示服务返回的版本和配置，记录延迟、状态码和模拟订单接受率。查询范围为阶段就绪后的测试窗口。该演练中的时间、样本数和业务值只适用于隔离演示环境。更换观测平台无需更改控制器、发布策略或 CRD。
