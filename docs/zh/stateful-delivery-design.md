# AgentCD 有状态服务交付与全面替代 Argo CD｜极简设计方案

**状态**　已在 AgentCD 1.2.0 实现。完整使用指南见[有状态交付与清单包](stateful.md)，配套迁移路径见[Argo CD 零停机迁移指南](argocd-migration.md)。

## 1. 目标与核心取舍

本方案解决两个目标：
1. **支持有状态服务（`StatefulSet`、Operator 托管数据库/中间件、以及二期 `DaemonSet`）的安全交付与日常运维**；
2. **补齐非工作负载基础设施清单的受控交付，使集群可以彻底卸载 Argo CD**。

设计必须同时守住三条底线：
- **有状态服务禁止 AI 全自动执行**：采用 **“AI 零写权副驾 + 人类持最终钥匙”**——AI 负责只读体检、起草提案、陪跑盯监控、收集证据与故障诊断；人类独占签批、放行、切主、回退与急停权。
- **不把 AgentCD 做成第二个 Argo CD**：控制面**不拉 Git、不内置 Helm/Kustomize 渲染器、不读业务明文 Secret、不自动 `selfHeal` 覆盖现场、永不静默删库**。
- **极简增量，最大化复用现有骨架**：在原有十一类 CRD 基础上，工作负载扩展**零新增 CRD**，基础设施清单仅新增 **1 类 `ManifestBundle`**（共[十二类 CRD](architecture.md#十二类自定义资源)）；状态条件写、审批、控制权、收件箱、飞书/Webhook 通知、归档与冷备份全部复用。

### 总体架构（双轨一体）

```text
                    外部 AI Agent（副驾：体检 / 起草 / 陪跑取证 / 故障诊断）
                    人类 DBA / SRE（掌舵：签批 / 逐阶段放行 / 切主 / 急停）
                                         │
                  ┌──────────────────────┴──────────────────────┐
                  ▼                                             ▼
    Track A：工作负载渐进式交付                      Track B：基础设施与配套清单
     （扩展 DeliveryApplication）                     （新增 ManifestBundle）
   ┌───────────────────────────────┐             ┌───────────────────────────────┐
   │ • Deployment: blueGreen/canary│             │ • 输入：CI 渲染后的不可变 OCI  │
   │   （现有，补 HPA 与受控模板）   │             │         清单包（@sha256:）    │
   │ • StatefulSet: partition      │             │ • 执行：Server-Side Apply     │
   │ • CustomResource: operator    │             │ • 护栏：GVK 白名单、禁明文     │
   │ • [二期] DaemonSet: wave      │             │   Secret、硬禁删 PVC/NS/CRD   │
   └───────────────────────────────┘             └───────────────────────────────┘
                  └──────────────────────┬──────────────────────┘
                                         ▼
           共享控制面：ReleaseTarget / WorkflowRun / ResourceBinding / Approval
                      ReleasePolicy / NotificationPolicy / DeliveryArchive
```

---

## 2. 简化评审：刻意砍掉的 7 项复杂度

为避免架构膨胀，评审阶段明确砍掉以下过度设计：

| 被砍掉的设想 | 简化后的原生做法 |
| --- | --- |
| 新增 `L0/L1/L2/L3` 自治枚举与 `humanGated`/`humanDual`/`humanOnly` 审批模式 | **沿用现有 `independent` / `dual`**，仅在 `ApprovalPolicy` 增加 1 个字段 `requireHuman: true`；L0（纯读）与 L1（起草+取证）直接由 `ReleasePolicy` 动作白名单自然表达 |
| 新建独立 IAM 系统识别人类身份 | 直接复用 Kubernetes `TokenReview` 的 `username` / `groups`，服务端配置人类前缀/组（并**硬排除 `system:serviceaccount:`**） |
| 新建独立的 `run_assess` 资源、命令和存储表 | 复用现有 `run_review` 增加 **`mode="assess"`**（仅需 `assess` 权限，写入 `GateReview.assessments`，不计票、不推进状态、不延长截止时间） |
| 为 `StatefulSet` 造 `primaryGuard` DSL 和 `requirePreSnapshot` 专用字段 | 备份校验直接复用现有 `preDeploy` 钩子；切主不造 DSL，由 AI 在门禁前起草预登记 `operation` 提案，经人类签批后执行 |
| 4 种 `RollbackScope` 和 3 种 `dataCompatibility` | 精简为 **2 态**：`forwardOnly`（有状态默认：永不自动回滚，异常即冻结）与 `backwardCompatible`（显式声明：允许受控反序回退） |
| 新增 `CronJob` 专用 `canaryJob` 发布策略 | `CronJob` 清单走 `ManifestBundle`，发版前试跑复用现有 `operation_submit` 的预登记 `JobTemplate` |
| 在控制面做 `dependsOnBundles` 跨应用编排引擎与自研 Web UI | 跨 Bundle/应用顺序由外部 AI Agent + 人类携带同一 `externalTaskId` 编排；人类交互复用飞书硬事实卡片 + `agentctl review` 交互命令 + 开放 OpenAPI |

---

## 3. 人机协同治理：AI 协助管理，人类握最终钥匙

### 3.1 人类身份硬隔离（堵住“AI 审批 AI”）

现有 `independent`/`dual` 仅校验 `Reviewer != Subject`（见 [approval_test.go](../../internal/controller/approval_test.go)）。在多 Agent 场景下，Agent A 提单、Agent B 审批会绕过独立复核。

- **服务端配置**：增加 `-human-groups` / `-human-prefixes` 启动参数，定义可信的人类 OIDC/SSO 主体匹配规则。
- **硬不变量**：以 `system:serviceaccount:` 开头的主体**永久判定为非人类**；当 `approval.requireHuman=true` 时，非人类调用 `approval_review(approve|reject)`、`run_review(approve|reject)`、或受控写动作，一律返回 `403 HUMAN_APPROVAL_REQUIRED`。
- **工作负载强制封顶**：校验 `DeliveryApplication` 时，凡 `workload.kind` 为 `StatefulSet` 或 `CustomResource`，**强制要求 `approval.mode` 为 `independent` 或 `dual`、`requireHuman: true` 且配置 UTC 维护窗口**；配置 `autonomous` 或 `evidence` 直接拒绝。

### 3.2 权限三权分立（AI 物理零写权）

面向有状态服务，在 `ReleasePolicy` 中将权限明确拆为三层：

| 权限层 | 典型动作 | 授予对象 | 能力边界 |
| --- | --- | --- | --- |
| **只读诊断层** | `read`、`subscribe`、`job`（仅限标记 `readOnly: true` 的诊断模板） | AI Agent（常驻） | 发现现场、查复制状态/分片/备份校验，**零集群写操作** |
| **协办起草层** | `propose`、`assess` | AI Agent（常驻） | 起草 `release`/`operation`/`repair`/`rebaseline` 提案；在等待门禁上提交 `run_review(mode="assess")` 诊断与 `evidenceRefs` |
| **决断执行层** | `approve`、`submit`、`decide`、`rollback`、`control`、`resolve` | 人类 DBA / SRE（`human`） | 签批、放行每阶段、触发运维动作、紧急冻结、回退与结果核销 |

### 3.3 消除人类“双击摩擦”：单步消费 AI 草案

现有实现要求 `Proposal.Subject == Submit.Subject`。当 AI Agent（零写权）起草提案时，须放宽一条精确规则：
- 若 `Proposal.Subject` 为非人类（AI 起草草案）且 `approval.requireHuman=true`：
  - **`independent`（1 人模式）**：具备执行权的**任意授权人类**可直接调用 `release_submit` / `operation_submit`（携带 `previewDigest` 与提案摘要），一步完成“审批 + 触发”，无需先投同意票再点一次提交；在运行期门禁上，AI 提交 `run_review(mode="assess")` 后，**1 名授权人类直接调用 `run_decide`** 即可推进当前阶段。
  - **`dual`（2 人模式）**：人类 A 投 `approve` 票，**另一名不同身份的人类 B** 消费提案并提交执行（门禁同理：人类 A `run_review(approve)` + 人类 B `run_decide`）。
- **每步单票**：每次 `run_decide` 与人类审批摘要严格绑定当前 `stepId`、`iteration`、`controlEpoch` 与对象 UID，**一张批准票只解锁当前一个阶段**，绝不一票通全关。

### 3.4 防 AI 幻觉：控制面硬事实与 AI 摘要物理隔离

审批视图（`approval_get`、`run_context`）、飞书卡片和 `agentctl review` 强制分区展示，防止人类盲信 AI 写的 `reason`：

- **控制面硬事实区（AI 无法篡改）**：目标集群与对象 UID、精确 `@sha256:` 与受管字段 diff、`dataCompatibility`（`forwardOnly` 高亮警示）、受影响分区/节点列表、前置钩子从 `/dev/termination-log` fail-closed 解析出的真实备份证据（如 `snapshotId`、`quorum`）、剩余维护窗口。
- **AI 协办建议区（显式标明“Agent 生成，请独立核对”）**：AI 提交的 `reason`、`assessments[].summary` 与外部观测引用 `evidenceRefs`。

### 3.5 超时与急停语义反转

- **有状态默认超时动作强制为 `pause`（安全冻结）**：人类查复制、看业务可能耗时 15–60 分钟；到期或维护窗口关闭时，控制面**绝不自动推进、绝不自动回滚**，保持已就绪分区与旧分区稳定运行，同时向飞书事故通道告警。
- **人类绝对急停权**：任何时刻授权人类执行 `run_control(pause)` 立即冻结后续派发，无需等待任何 Agent 交还租约。

### 3.6 Day-2 日常运维闭环（AI 协助管理的核心落点）

扩展现有 [`approval_request`](autonomy.md#从预览到执行)，在原有 5 种模式外新增 **`mode="operation"`**，统一承载管理员在 `ReleasePolicy` 中预登记的有状态运维模板（切主 `stepdown`、PVC 在线扩容、逐节点安全重启、按需快照备份、缩容前数据迁移）：

1. **AI 协助**：收到指标告警或人类自然语言指令后，AI 先运行 `readOnly` 诊断模板确认前提（例如查 StorageClass 支持扩容、查当前 Primary、查 Quorum 完整），起草 `approval_request(mode="operation")` 并附上观测证据。
2. **人类拍板**：核对控制面列出的目标资源、模板摘要与 `JobEffect`（含 `externalReceipt` 提示）后签批执行。
3. **控制面护航**：与发版共享 `ReleaseTarget` 互斥锁（绝不会在扩 PVC 或切主时撞上发版），持久化审计链（`proposedBy`、`assessedBy`、`approvedBy`、`decidedBy`）。

---

## 4. Track A：有状态工作负载发布设计

严格遵守 AgentCD 现有的 **`MaxSteps = 32` 与 `780 KiB` 状态快照预算**（见 [types.go](../../api/v1alpha1/types.go)）。旧版未声明 `spec.workload` 的 `DeliveryApplication` 默认等价于 `kind: Deployment`，100% 向后兼容。

### 4.1 数据兼容性契约（精简 2 态）

在 `DeliveryApplication.spec` 声明默认 `dataCompatibility`（单版本可覆写，有状态工作负载缺省 `forwardOnly`）：

| 取值 | 含义 | `rollbackScope` | 失败 / 超时 / 回退规则 |
| --- | --- | --- | --- |
| `forwardOnly`（默认） | 数据格式或元数据可能不可逆 | `FreezeOnlyDataIrreversible` | **禁止自动回退镜像**；失败或超时原地冻结；强制人工结合备份快照或前滚修补处置 |
| `backwardCompatible` | 明确与旧版磁盘格式双向兼容 | `InPlaceCompatibleOnly` | 超时仍默认冻结；允许人类显式触发 `release_rollback`，将镜像改回旧版并按反序分区滚动恢复 |

### 4.2 `StatefulSet`：序数分区灰度（`strategy: partition`）

利用 Kubernetes 原生 `updateStrategy.type: RollingUpdate` + `rollingUpdate.partition`，把阶段数控制在 2–6 个（与无状态 Canary 的 `percentages` 同构）。

```yaml
apiVersion: agentcd.io/v1alpha1
kind: DeliveryApplication
metadata:
  name: data.redis
  namespace: agentcd
spec:
  target: {namespace: data, app: redis}
  workload:
    kind: StatefulSet
    name: redis
    serviceName: redis-headless          # 校验与 StatefulSet.spec.serviceName 一致
  strategy: partition
  partitions: [4, 2, 0]                  # 5 副本 (0..4)：先单副本金丝雀 pod-4，再 2..3，最后 0..1
  container: redis
  dataCompatibility: forwardOnly
  approval:
    mode: independent
    requireHuman: true
    ttlSeconds: 1800
    startUTC: "01:00"
    endUTC: "05:00"
  hooks:
    preDeploy:     {template: redis-backup-quorum-check, timeoutSeconds: 180}
    postPartition: {template: redis-repl-lag-check, timeoutSeconds: 120, onFailure: pause}
    postPromote:   {template: redis-cluster-verify, timeoutSeconds: 120}
  risk:
    onBreach: pause
    onDecisionTimeout: pause
    decisionTimeoutSeconds: 1800
  artifactSource:
    repository: registry.example.org/data/redis
    tagPattern: "v[0-9]+\\.[0-9]+\\.[0-9]+"
    replicas: 5
```

**生成的 `Plan` DAG（3 个分区共约 15 步，远低于 32 步上限）**：
1. `preDeploy`：运行管理员预登记的备份时效与 Quorum 校验 Job（fail-closed 解析 `/dev/termination-log`，不通过直接阻断）。
2. `config`：若版本含不可变 ConfigMap，先创建。
3. `statefulPatch`：**同一条件写中将 `rollingUpdate.partition` 锁定为 `replicas`（`5`）并更新容器镜像/配置**——确保写模板瞬间 **0 个 Pod 重启**。
4. 对每个 `p` in `partitions`（`4` → `2` → `0`）：
   - `partition-p`：更新 `rollingUpdate.partition = p`。
   - `statefulReady-p`：校验 `ordinal >= p` 的 Pod 全部就绪且匹配新 `updateRevision`，同时校验 `ordinal < p` 的 Pod 仍保持旧 `currentRevision`（严防误波及未放量副本）。
   - `postPartition-p`（可选）：校验复制追平与集群健康。
   - `reviewPartition-p`（`decision` 门禁）：AI Agent 拉取独立观测指标提交 `run_review(mode="assess")`；若下一步即将触及当前 Primary，AI 可在此阶段先起草 `mode="operation"` 切主提案；人类核对后执行 `run_decide`。
5. `postPromote` → 终态核验 → `Promoted`。

**PVC 铁律与零停机接管**：
- `app_adopt` 核验 `StatefulSet` 全副本就绪、无冲突 `ownerReference`、`updateStrategy.type == RollingUpdate`，绑定 `StatefulSet` 与关联 `Service`，并把 PVC 列表记录为只读基线。
- 控制器与 RBAC **绝不授予 `persistentvolumeclaims` 删除权**，并禁止修改 `volumeClaimTemplates`。

### 4.3 Operator 托管中间件（`strategy: operator`）

针对 CloudNativePG、Strimzi、Percona、Redis Operator 等通过 CRD 管理的有状态中间件，不硬编码任何厂商逻辑，仅提供**受管字段白名单 + 状态收敛断言**：

```yaml
spec:
  workload:
    kind: CustomResource
    apiVersion: postgresql.cnpg.io/v1
    resourceKind: Cluster
    name: orders-pg
    managedFields:
      imagePath: .spec.imageName                 # 仅通过 SSA 认领显式列出的字段
      configPath: .spec.postgresql.parameters    # 可选
    readiness:
      imagePath: .status.image
      conditions:
        - {path: .status.phase, equals: "Cluster in healthy state"}
  strategy: operator
  dataCompatibility: forwardOnly
  approval: {mode: dual, requireHuman: true, ttlSeconds: 1800, startUTC: "01:00", endUTC: "05:00"}
```

- **执行流程**：`preDeploy`（备份与主从健康检查）→ `crPatch`（SSA 仅写入白名单字段，不触碰 Operator 自行维护的默认字段，彻底消灭 Argo CD 常见的假 `OutOfSync`）→ `crReady`（轮询 `.status` 收敛断言）→ `postPromote` → `review100`（AI 提交观测诊断，人类拍板转正）。

### 4.4 [二期] `DaemonSet`：节点分波滚动（`strategy: wave`）

面向日志/指标采集代理等节点级组件，采用 `updateStrategy.type: OnDelete` + **聚合波次步骤**：
- 管理员声明 2–5 个波次（如 `canary` 标签节点 → `20%` → `100%`，每波设 `maxUnavailable`）。
- 先更新 `DaemonSet` 模板（`OnDelete` 下 0 个 Pod 重启），随后每波 `daemonWave-i` 作为**单个执行步骤**限速删旧 revision Pod 并等新 Pod 就绪，状态只记录 `{targetNodes, upgraded, failedNodes(<=16)}`，不随百节点规模撑爆 32 步或 `780 KiB` 上限。
- 每波后进入 `reviewWave-i` 门禁，AI 评估采集丢包率与宿主机资源后交人类（或经授权的 `independent` 流程）放行。

---

## 5. Track B：`ManifestBundle`（彻底卸载 Argo CD 的最后拼图）

要真正下线 Argo CD，必须接管 `Namespace`、`ServiceAccount`、`Role`/`RoleBinding`、`PDB`、`HPA`、`NetworkPolicy`、`ExternalSecret`、`Gateway`、`CronJob` 等非工作负载清单。

### 5.1 不可变 OCI 清单包 + Server-Side Apply

1. **渲染留在 CI**：CI 运行 `helm template` / `kustomize build`，按标准依赖序输出静态 YAML 清单包，推送为 OCI Artifact（`repo@sha256:...`），再调用 `agentctl bundle register` 登记摘要。
2. **控制面零 Git、零插件**：复用 `internal/registry`（内置 Bearer Token 交换、受控重定向与 SSRF 校验）拉取并校验 `@sha256:` 摘要。
3. **单一聚合步 + 严格体积控制**：单个 `ManifestBundle` 限制最多 **64 个资源**（鼓励按业务域/命名空间拆分小包）；`WorkflowRun` 仅保存包摘要与逐资源 `{gvk, name, uid, beforeDigest, afterDigest, op}` 摘要，不把 YAML 正文塞进 `ReleaseTarget.status`。

### 5.2 `ManifestBundle` 声明与硬安全红线

```yaml
apiVersion: agentcd.io/v1alpha1
kind: ManifestBundle
metadata:
  name: shop.infra
  namespace: agentcd
spec:
  target: {namespace: shop, app: infra}
  source:
    repository: registry.example.org/platform/shop-infra
    tagPattern: "v[0-9]+\\.[0-9]+\\.[0-9]+"
  scope:
    namespaces: [shop]
    allowedGVKs:                                 # 强制显式白名单，禁止 "*"
      - {group: "", version: v1, kind: ServiceAccount}
      - {group: "", version: v1, kind: ConfigMap}
      - {group: policy, version: v1, kind: PodDisruptionBudget}
      - {group: autoscaling, version: v2, kind: HorizontalPodAutoscaler}
      - {group: networking.k8s.io, version: v1, kind: NetworkPolicy}
      - {group: batch, version: v1, kind: CronJob}
      - {group: external-secrets.io, version: v1beta1, kind: ExternalSecret}
  prunePolicy: manual                            # never | manual（必须经 preview 展示且人工审批）
  patrol: {mode: notify, intervalSeconds: 300}
  approval: {mode: independent, requireHuman: true, ttlSeconds: 1800}
```

**四条代码层硬红线（不可配置绕过）**：
1. **默认禁碰明文 `v1/Secret`**：凭据统一由 `ExternalSecret` / CSI Secrets Store 管理，保持控制器零业务密钥边界。
2. **永不删除数据与边界对象**：硬编码禁止对 `PersistentVolumeClaim`、`PersistentVolume`、`Namespace`、`CustomResourceDefinition` 执行删除。
3. **与 `DeliveryApplication` 共享 `ResourceBinding` 排他表**：若资源已由 `DeliveryApplication` 托管，`bundle_plan` 直接报 `OWNERSHIP_CONFLICT` 拒绝接管，彻底防止双控冲突。
4. **SSA 精准预览与回退**：`bundle_plan` 通过 Server-Side Apply `dryRun=All`（`fieldManager: agentcd.io/bundle:<name>`）算出逐对象真实 diff 与待清理列表并生成 `previewDigest`；回退时按上一个已转正 Bundle 的不可变 `@sha256:` 摘要反向执行 SSA（保留受保护资源）；迁移老集群时通过 `bundle_adopt` 零停机认领现网 UID。

---

## 6. 对外入口与代码改动最小集

### 6.1 接口增量（极度克制）

| 入口 | 变更类型 | 说明 |
| --- | --- | --- |
| `approval_request` | 扩展 | 新增 `mode="operation"`，支持 AI 起草有状态 Day-2 运维提案 |
| `run_review` | 扩展 | 新增 `mode="assess"`（受 `assess` 权限控制，写入非约束性 AI 诊断与证据引用） |
| `release_submit` / `operation_submit` / `run_decide` | 扩展 | 当提案由非人类起草且 `requireHuman=true` 时，允许授权人类直接消费/决断 |
| `bundle_register` / `bundle_plan` / `bundle_submit` / `bundle_adopt` / `bundle_repair` / `bundle_rollback` | 新增（MCP `bundle` 角色） | 复用 `agent_inbox`、`run_context`、`approval_get`、`notification_*` |
| `agentctl review list \| show \| decide` | 新增（纯客户端） | 面向人类 DBA/SRE 的终端快捷审阅命令，双栏高亮展示控制面硬事实与 AI 诊断 |

### 6.2 代码与 RBAC 影响范围

- **[api/v1alpha1/types.go](../../api/v1alpha1/types.go)**：扩展 `Application`（`Workload`、`Partitions`、`Waves`、`DataCompatibility`）、`ApprovalPolicy`（`RequireHuman`）、`GateReview`（`Assessments`），新增 `ManifestBundle` 类型。
- **[internal/workflow/workflow.go](../../internal/workflow/workflow.go)**：新增 `StatefulPartitionPlan`、`OperatorPlan`（及二期 `DaemonWavePlan`）与 `BundlePlan`；`RestoreOrder` 在 `forwardOnly` 下硬阻断自动回退。
- **[internal/executor/kubernetes.go](../../internal/executor/kubernetes.go)**：扩展 `resources` 映射与动作执行（`statefulPatch`、`statefulPartition`、`statefulReady`、`crPatch`、`crReady`、`bundleApply`），硬编码禁止删除 PVC/PV/NS/CRD。
- **[internal/policy/policy.go](../../internal/policy/policy.go)**：新增 `assess` 动作、`JobTemplate.readOnly` 标记、人类主体校验与受管 GVK 白名单检查。
- **[deploy/rbac.yaml](../../deploy/rbac.yaml)**：保持默认 `agentcd-application` 不膨胀；新增两个**按需绑定**的可选 ClusterRole——`agentcd-stateful`（含 `statefulsets` 与只读 `persistentvolumeclaims`，**无 PVC delete**）与 `agentcd-bundle`（排除 `secrets` 与数据/边界资源删除）。

---

## 7. 分期落地路线（按价值与风险排序）

| 阶段 | 范围 | 核心验收标准（Kind E2E + 属性测试） |
| --- | --- | --- |
| **P0：人机治理基座 + 迁移补齐** | ① `requireHuman` + 人类身份隔离（硬排除 SA）；② `run_review(mode="assess")` + 人类单步消费 AI 草案；③ `approval_request(mode="operation")` + `readOnly` 诊断模板；④ 无状态 HPA 兼容、受控模板演进与 `agentctl discover` | 验证“AI 审 AI”被拒、零写权 AI 可完成体检起草与取证、人类单步签批执行、Day-2 运维单与发布互斥 |
| **P1：`StatefulSet` 分区灰度** | `strategy: partition` + `postPartition` 钩子 + `forwardOnly`/`backwardCompatible` 契约 + 零停机 `app_adopt` + `agentctl review` 交互命令 | 3/5 副本 StatefulSet 按分区推进、门禁超时冻结不回滚、`forwardOnly` 拒绝破坏性回退、AI 协办切主提案 + 人类放行 `partition=0` |
| **P2：Operator 中间件 + `DaemonSet`** | ① `CustomResource` 白名单字段 SSA + 状态收敛断言（CloudNativePG / Strimzi 实测）；② `DaemonSet` `OnDelete` 聚合分波滚动 | CNPG 升级零假漂移（前置备份钩子 + AI 复制指标取证 + 人类双人签批）；多节点 DaemonSet 金丝雀波次滚回 |
| **P3：`ManifestBundle`，彻底下线 Argo CD** | `ManifestBundle` CRD + OCI 清单包拉取 + SSA 精准 diff + `ResourceBinding` 排他防冲突 + `bundle_adopt` 零停机接管 | 整集群无状态、有状态、中间件与基础设施全部由 AgentCD 承载，完成 Argo CD 零停机卸载 |
