# AgentCD 外部 Feature Flags 集成｜厂商中立契约与 `FlagProvider` 边界设计

**状态**　设计评审稿（已完成厂商中立契约类型 [api/v1alpha1/flags.go](../../api/v1alpha1/flags.go) 与极薄适配器接口 [internal/flags/provider.go](../../internal/flags/provider.go) 骨架；尚未接入控制器运行时）。首期 `guance` 适配器的外部三接口契约见[观测云三接口需求](guance-feature-flags-api-requirements.md)。

## 1. 架构原则与分层边界

在现有控制器中增加一种独立的 **Flag 变更任务**。每个任务只操作一个应用绑定的一个 Flag，复用现有任务存储、审批、控制权、门禁和审计。**核心约束是协议与实现分离**：

- **控制面与 CRD / API 保持厂商中立**：`DeliveryApplication` 绑定声明（`FlagBinding`）、对外入口（`flag_plan` / `flag_submit`）、运行状态（`FlagRecord`）与事件类型均不包含任何单一平台名称，通过 `provider` 字段选择已注册适配器，通过 `connectionRef` 引用控制面隔离的连接凭据。
- **极薄的 3 方法 `FlagProvider` 边界**：不引入重型多平台编排框架或新 CRD，控制面仅向外部平台依赖三个原子能力（定义见 [internal/flags/provider.go](../../internal/flags/provider.go)）：
  - `GetFlag(ctx, conn, ref) (FlagSnapshot, error)`：权威（非缓存）读取当前状态、开关、权重、`revision` 与 `etag`；
  - `ApplyAction(ctx, conn, req) (FlagOperationReceipt, error)`：携带 `requestId`、`expectedEtag` 与 `expiresAt` 的有界条件写；
  - `GetOperation(ctx, conn, ref, requestID) (FlagOperationReceipt, error)`：超时或切主后的权威回执查询。
- **首期适配器定位**：第一阶段只实现 `provider: guance` 适配器以对接观测云；后续接入 LaunchDarkly、Unleash、OpenFeature 或自研平台时，只需按上述 3 方法注册新的 `Provider` 实现，无需改动 CRD、审批、门禁或恢复状态机。

代码发布和功能发布分成两个任务。联合发布时，外部 Agent 先确认应用发布成功，再提交 Flag 任务。仅调整功能时直接执行第二步。两者分别记录结果，任何 Flag 操作都不修改 Kubernetes 工作负载、流量或应用版本历史。

| 参与方 | 负责的工作 |
| --- | --- |
| 外部 Flag 平台（首期：观测云） | 维护 Flag 和规则，执行分桶、发布、分发、历史恢复，提供操作回执 |
| `FlagProvider` 适配器 | 将厂商 HTTP/鉴权/字段映射为中立的 `FlagSnapshot` 与 `FlagOperationReceipt`，复用 `internal/egress` SSRF 防护 |
| AgentCD 控制面 | 校验授权和目标，冻结计划，串行执行变更，保存回执，处理冲突和恢复 |
| 外部 Agent 或操作员 | 核对版本兼容性，在独立观测平台验证实际命中和业务指标，按阶段决定继续、完成或恢复 |

沿用[现有观测边界](architecture.md)。控制器只通过 `FlagProvider` 访问管理接口，不查询业务指标，不接收业务流量。应用继续通过原有 SDK 求值。

## 2. 一期范围与取舍

管理员在现有应用声明中增加可选的厂商中立 `FlagBinding`（见 [api/v1alpha1/flags.go](../../api/v1alpha1/flags.go)）。每个绑定固定 `provider`、`connectionRef`、`scope`（如工作空间/项目）、`environment`、`flagKey`，以及允许调量的 `ruleId`、`targetVariant` 和 `allowedActions`。连接由管理员在控制面配置，凭据通过控制面 Secret 引用，禁止调用方传入任意站点或凭据。未配置绑定的应用保持现有行为。

- **渐进调量（`rollout`）**仅支持已开启的双变体规则。调用方提交绝对百分比序列（如 `10% → 30% → 100%`）。首期仅允许严格单向变化，拒绝重复、越界和不符合现有工作流步数预算的计划（由 `ValidateFlagRolloutStages` 校验）。
- **开启（`enable`）、关闭（`disable`）**各是独立的单动作任务。预览按 `offMode`（`fixed` / `sdkDefault`）区分固定关闭值和 SDK 调用方默认值，以及重新开启时沿用的权重。将某条规则调到 0% 不等于关闭整个 Flag。
- **影响范围**只展示已知规则和配置比例。关闭时仍读取保留的规则，开启和关闭作用于整个 Flag。预览不得将单条规则权重解释为全站曝光比例。已达到目标、绑定规则缺失或无法确认所需权重时，不提交相应变更。
- **恢复（`restore`）**仅允许使用 AgentCD 已记录的同一绑定基线。首期不提供任意历史版本选择、规则编辑、多 Flag 事务或后台定时扩量。

沿用同一应用的当前任务互斥机制。Flag 任务等待评审时也占用该应用的执行位置，不能并行部署。长周期灰度建议按观察周期拆成多个已完成的任务，每次重新预览，恢复范围也随之缩小。首期不解决多个应用共同管理一个 Flag 的排队问题，建议一个 Flag 只绑定一个写入方。

**紧急止损**由有权限的操作员直接在外部 Flag 平台控制台执行。AgentCD 的 `disable` 受审批和互斥约束，不保证抢占执行。外部变更在下一次现场核验或条件写入时被发现，任务停止推进，不得自动恢复并重新打开已关闭的 Flag。存在未决写入时仍需核对其终态。

## 3. AgentCD 对外入口（厂商中立）

建议只新增两个面向 Agent 的入口，与底层 `FlagProvider` 的 3 方法属于不同层次：

| 入口 | 行为 |
| --- | --- |
| `flag_plan`（新增） | 输入应用、绑定名、动作及调量序列或恢复来源任务。调用 `Provider.GetFlag` 读取线上状态，返回当前值、阶段、审批要求、影响范围、恢复基线和预览摘要 |
| `flag_submit`（新增） | 提交相同意图、预览摘要和调用方请求 ID。先识别重复请求，仅对新请求复核现场和消费审批 |
| `run_context`（扩展） | 展示当前阶段、最近核验的配置权重、版本、可选分发诊断、下一步动作、截止时间和恢复原因 |
| `run_decide`（扩展） | 沿用门禁位置、控制代次和任务修订校验，记录决策理由与观测引用。中间阶段通过后推进，末阶段通过后完成，拒绝则按第 5 节处理 |
| `run_control`（扩展） | 沿用暂停、恢复、取消、接管和人工核实入口，按第 5 节处理在途写入 |

现有 [release_plan 和 release_submit](api.md) 要求应用发布版本。独立入口可避免为纯调量伪造制品或改变应用回退语义。新入口复用提案审批机制，按动作核权。预览摘要绑定应用稳定版本及代次、绑定内容、线上 `revision` 和 `etag`、动作、完整阶段及策略。任一变化均要求重新预览。审批覆盖明确列出的阶段和失败恢复范围，不授权临时追加阶段。

提交时先校验身份和原回执读取权限，再按请求 ID 查重。同一请求返回原任务回执，即使线上版本已推进也不重复检查旧预览或消费审批。同 ID 不同意图或摘要则拒绝。只有新请求才复核执行权限、窗口、绑定、审批及权威现场，并原子登记任务和提交回执。响应丢失时复用 `request_get`。

## 4. 执行示例与首期 `guance` 适配器映射

一期采用同步提交。正常路径只调用 `GetFlag` 和 `ApplyAction`，`GetOperation` 用于响应丢失、切主恢复或可选异步兼容。每次写入均冻结 `expiresAt`，取本次执行时限与适用授权窗口的较早截止点。无审批窗口也须设置有限期限。恢复使用独立批准的期限。不能保证提交点校验时拒绝执行。

假设 `checkout` 已部署兼容版本，绑定 `provider: guance`，生产环境规则 `rule_001` 的 `enabled` 变体占 10%，计划为 `30% → 100%`：

| 步骤 | AgentCD 控制面行为 | `FlagProvider` 调用 | 首期 `guance` 适配器 HTTP 映射 |
| --- | --- | --- | --- |
| 预览与提交 | 两次读取并比对，冻结基线 R12 / v-108，确认审批条件 | `GetFlag` | `GET /flags/{key}/environments/{env}` |
| 调至 30% | 先持久化操作意图，再携带 `expectedEtag=v-108` 提交 `rollout` | `ApplyAction` | `POST /flags/{key}/environments/{env}/actions` |
| 确认结果 | 同步成功直接用 `VerifyReceipt` 核对；超时/异步按原 ID 查回执；成功后回读核对 R13 / v-109 | 仅未决时 `GetOperation`，成功后 `GetFlag` | `GET /operations/by-request/{requestId}` + `GET Flag` |
| 阶段评审 | 外部 Agent 提交实际命中、样本量及业务指标证据，通过前核验现场 | `GetFlag` | `GET /flags/{key}/environments/{env}` |
| 调至 100% | 复核控制权、期限和现场，使用 v-109、新请求 ID 和新期限调量，再次确认和评审 | `ApplyAction` + `GetFlag` | `POST actions` + `GET Flag` |
| 完成 | 末阶段通过前核验，保存核验时间、版本和令牌，释放应用执行位置 | `GetFlag`（可与决策核验合并） | `GET /flags/{key}/environments/{env}` |

若 30% 阶段被拒绝且已获恢复授权、现场未漂移，使用 **R12 作为恢复目标、v-109 作为写入条件**。恢复成功后即使版本重新显示 R12，也必须保存新的 `etag`。回读确认并由外部 Agent 验证业务恢复后才标记已恢复。整个过程不触发应用版本回滚。

提交前、每次写入后、接受评审通过时及任务完成或恢复完成前，均须权威读取最新配置，核对 `scope`、目标、`revision`、`etag`、开关及目标权重。读取失败时不得推进，配置不符时停止写入，禁止自动换用新令牌。

恢复只承诺恢复 Flag 配置。若引用分群独立变化且不更新 `etag`，`FlagProvider` 不能检测全部受众变化。评审应核验实际命中和业务效果，不能根据历史版本号断言用户集合已恢复。

## 5. 最小持久化与失败处理

沿用 `ReleaseTarget` 当前任务快照和 `WorkflowRun` 历史投影。为任务增加可选的 `FlagRecord`（见 [api/v1alpha1/flags.go](../../api/v1alpha1/flags.go)），只保留三类最小信息，不保存凭据或整份规则配置：

| 位置 | 最小信息 |
| --- | --- |
| 计划 | 绑定快照（含 `provider` 与 `connectionRef`）、应用稳定代次、基线 `revision` / `etag`、`restorableUntil`、初始开关与权重、批准的动作和阶段 |
| 每次外部写入 | 全局唯一 `requestId`、可原样重放的动作参数、`expectedEtag`、`expiresAt`、首次派发时间、中立操作状态、返回 `revision`/`etag` 与可选分发诊断 |
| 评审与恢复 | 当前阶段、原截止时间、操作者、证据引用、恢复来源和失败原因 |

AgentCD 提交请求 ID 用于去重整个任务；外部写入 `requestId` 用于去重单次 `ApplyAction`，每次新写入生成全局唯一 ID，恢复另用新 ID。先条件提交写入意图，再在锁外调用 `FlagProvider`，回写时通过 `flags.VerifyReceipt` 核对请求身份与目标，不匹配时禁止采用。终态由 `v1alpha1.IsTerminalFlagOpState` 判定（`Committed` / `Rejected` / `Expired` / `NoChange` 不可逆）。

| 情况 | 处理 |
| --- | --- |
| 请求超时、`Pending` 或 `Unknown` | 按原 ID 调用 `GetOperation`。仅在提交期限和幂等保证期内、仍有派发授权且权威证明未提交时才允许原样重发；结果未明时禁止下一次写入（包括恢复） |
| 确认未提交 | 无先前变更时结束失败；已有阶段生效时按下表处理。`NoChange` 不记为本任务已发布，先复核现场 |
| 人工修改、草稿冲突、回读不符 | 停止写入，保留证据，不使用新读到的令牌强行覆盖。存在未解决影响时进入 `RecoveryRequired` |
| 分发诊断或业务证据不足 | 分发字段可缺省，不能代替实际命中证据。明确分发失败时停止推进，按批准策略处置 |
| 恢复失败、无法验证、授权不足或未决操作超出恢复窗口 | 进入 `RecoveryRequired`，保留应用恢复锁，人工核对后按现有受权流程解除，不递归恢复 |
| 已完成后要求撤回 | 新建恢复计划，校验同一绑定、兼容应用版本及原任务最终 `etag`。若已有其他发布则拒绝直接撤回 |

**失败处置按动作区分：** 只有已确认本任务写入、现场 `etag` 仍匹配、恢复已获授权且未过期时，才允许自动恢复；否则保持现场并转人工核实。

| 动作 | 评审拒绝、超时或明确分发失败后的默认行为 |
| --- | --- |
| 扩量 | 满足上述条件时恢复任务基线 |
| 降量 | 默认保留当前比例；止损降量不得自动扩量，普通降量仅在预先明确批准时可恢复 |
| 开启 | 满足上述条件时恢复原关闭状态 |
| 关闭 | 保持关闭并转人工核实；重新开启须另行明确授权，不能通过自动恢复绕过 |
| 恢复 | 禁止递归恢复，核实当前配置和实际业务影响 |

### 暂停、取消、交接与人工解锁

- 暂停、取消与交接沿用[现有任务控制](workflows.md)，均不延长任何期限且不撤销已发出的外部请求。
- 扩展 `run_control(resolve)` 处理未决写入：权威 `404` 仅在满足 `flags.CanTreatNotFoundAsUncommitted(expiresAt, serverTime, retentionUntil)`（可信服务端时间已过 `expiresAt` 且仍在幂等/回执保证期内、受理与回执原子一致）时才可判定未提交；否则保留恢复锁，外部接管须提供可审计证据。

## 6. 联调前提与验收

任何 `FlagProvider` 适配器上线前均须验证：权威读取、原子发布与草稿隔离、提交点校验 `expectedEtag` 与 `expiresAt`、提交与回执原子一致，且通过 `internal/egress` 执行 SSRF 出站校验。首期 `guance` 适配器的详细接口与验收场景仍以[观测云三接口需求](guance-feature-flags-api-requirements.md)为准，完整测试矩阵覆盖无绑定回归、多阶段调量、切主恢复、冲突阻断、开关/降量止损不反向恢复以及 `404` 截止点边界证明。
