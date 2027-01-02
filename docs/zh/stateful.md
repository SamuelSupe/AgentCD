# 有状态交付与清单包

1.2.0 在无状态 Deployment 之外，扩展支持人类把关的有状态工作负载（`StatefulSet`、Operator 托管 `CustomResource`、`DaemonSet`）以及基于不可变 OCI 制品的基础设施清单包（`ManifestBundle`），同时保持控制面原有的全部安全边界。

## 双轨交付模型

AgentCD 通过双轨模型将工作负载渐进式发布与静态基础设施清单解耦，共用同一套条件写状态机、审批票据、控制代次、收件箱、多通道通知与冷备份体系：

| 轨道 | CRD | 适用对象 | 执行策略 |
| --- | --- | --- | --- |
| Track A | `DeliveryApplication` | `Deployment`、`StatefulSet`、Operator `CustomResource`、`DaemonSet` | `blueGreen` / `canary`、`partition`、`operator`、`wave` |
| Track B | `ManifestBundle` | 打包为不可变 OCI 制品（`@sha256:`）的静态 Kubernetes 清单 | Server-Side Apply（`dryRun=All` 预览 + 可选人工确认清理） |

两条轨道共同守住四条硬边界：

- **不在控制面拉 Git 或做模板渲染**：Helm、Kustomize 或声明式清单均在 CI 阶段渲染完毕，以固定 `@sha256:` 摘要登记镜像或 OCI 清单包。
- **零明文业务 Secret**：`ManifestBundle` 与 `CustomResource` 均硬性禁止读写 `v1/Secret`。
- **不做无人值守的 `selfHeal`**：巡检只上报漂移与健康异常，除非在限定策略下显式授权低风险修复，绝不静默覆盖现场。
- **永不静默删存储与集群基础对象**：`PersistentVolumeClaim`、`PersistentVolume`、`Namespace` 与 `CustomResourceDefinition` 在全部清理、回退和卸载路径中均被硬性禁止删除。

省略 `spec.workload` 的存量 `DeliveryApplication` 默认等价于 `kind: Deployment`，与 1.1.x 完全兼容。

## 人机协同治理与 AI 副驾

有状态目标采用 **“AI 零写权副驾 + 人类持最终钥匙”** 协同模式：外部 AI Agent 负责只读巡检、诊断取证、起草提案并在门禁上附加指标评估；经验证的人类运维/DBA 独占审批、单阶段放行、回退与急停权。

### 人类身份硬隔离

在部署控制器时通过 `AGENTCD_HUMAN_PREFIXES`（`-human-prefixes`）与 `AGENTCD_HUMAN_GROUPS`（`-human-groups`）声明可信人类 OIDC/SSO 主体匹配规则（详见[安装与运维](operations.md)），并通过 `agentctl identity get` 查看 `isHuman` 与 `principalClass`。

- 任何以 `system:serviceaccount:` 开头的主体（含大小写与空白变体）、`system:anonymous`，以及归属于 `system:serviceaccounts` / `system:serviceaccounts:*` 组的调用方**永久判定为非人类**，不受服务端参数或上下文覆盖。
- 当 `approval.requireHuman: true` 时，非人类主体调用 `approval_review`、`run_review(approve|reject)` 或受控写操作一律返回 `403 HUMAN_APPROVAL_REQUIRED`。独立与委托态（`runId != ""`）的变更类 `operation_submit` 同样受目标/任务的审批策略约束（在 `independent`/`dual` 模式下拒绝未审批变更，在 `evidence`/时间窗策略下校验 UTC 窗口与证据，只读 `observe` 与 `readOnly: true` 诊断 Job 不受阻塞）；已认证人类发起紧急 `pause`/`cancel`/`rollback` 时不受目标声明异常阻断。
- `StatefulSet`、Operator `CustomResource` 与 `DaemonSet` 声明**强制要求** `approval.mode` 为 `independent` 或 `dual`、`approval.requireHuman: true` 并配置 UTC 维护窗口（`startUTC`、`endUTC`）；声明 `autonomous` 或 `evidence` 将在校验阶段直接拒绝。

### 三层权限与单步审批

在 `ReleasePolicy` 中建议将有状态目标权限按三层隔离：

| 权限层 | 典型动作 | 授予主体 | 能力边界 |
| --- | --- | --- | --- |
| 只读诊断层 | `read`、`subscribe`、`job:readOnly` | AI 副驾 | 巡检现场、运行 `readOnly: true` 诊断模板，零集群写权限 |
| 提案评估层 | `propose`、`assess` | AI 副驾 | 起草 `release`/`operation`/`bundle`/`repair`/`rebaseline` 提案，提交非约束性门禁评估 |
| 审批执行层 | `approve`、`submit`、`decide`、`rollback`、`control`、`resolve` 及资源写动作 | 人类 DBA / SRE | 审批提案、逐阶段放行、执行运维作业、急停与回退 |

为消除零写权 AI 起草提案后人类需要“先点审批再点提交”的双击摩擦，当 `requireHuman: true` 且提案由非人类起草时：

- **`independent`（单人模式）**：一名获授权人类核对提案后可直接调用 `release_submit` / `operation_submit` / `bundle_submit`（或在等待门禁上直接执行 `run_decide` / `agentctl review decide`），单步完成确认与执行。
- **`dual`（双人模式）**：人类 A 投批准票，另一名不同身份的人类 B 提交执行或放行门禁。
- **每步单票**：每次审批与决策严格绑定当前 `stepId`、`iteration`、`controlEpoch`、预览摘要与对象 UID，一次放行仅解锁当前一个分区或波次，绝不一票通全关。

### 非约束性评估与双面板审阅

AI Agent 可在开放门禁上通过 `run_review(mode="assess")` 提交非约束性评估（单门禁最多 4 条），附带 `recommendation`（`proceed`/`pause`/`rollback`/`investigate`）、`summary` 与 `evidenceRefs` 并触发 `run.assessed` 事件；评估**不计入审批票数、不推进状态、不延长截止时间**。

人类运维人员使用 `agentctl review` 审阅并决策：

```bash
agentctl review list
agentctl review show data/redis
agentctl review decide data/redis --continue \
  --reason "已核对副本延迟 < 2ms 且前置备份有效" \
  --evidence-refs "grafana/redis-lag-9" \
  --confirm data/redis
```

`agentctl review show` 强制分为两块物理隔离的面板，并对全部不可信文本剥离 ANSI 及 C0/C1 控制字符：

- **面板 1 — 控制面硬事实（Control-Plane Ground Truth）**：集群、目标、资源 UID、不可变 `@sha256:` 镜像或清单包摘要、`dataCompatibility`、受影响分区/波次、从 `/dev/termination-log` fail-closed 解析的钩子证据、维护窗口状态与剩余截止时间。
- **面板 2 — AI 副驾建议（AI Agent Assessment）**：明确标注为外部不可信建议的 `reason`、`assessments[].summary` 与 `evidenceRefs`，供人工独立核实。

当目标为 `ManifestBundle` 时，`agentctl review show` 会自动回退查询 `bundle_inspect`。

### 超时冻结与紧急急停

- 有状态目标默认 `risk.onBreach: pause`、`risk.onDecisionTimeout: pause`、`risk.decisionTimeoutSeconds: 1800`（30 分钟）。超时或维护窗口关闭时控制器原地冻结，既不自动放行也不自动回退，保持新旧 Pod 稳定运行并向事故通道告警。
- 任何获授权人类可随时执行 `agentctl review decide NAMESPACE/APP --freeze --reason "..."`（或 `run_control(control=pause)`）立即冻结在途发布并抢占 Agent 租约；在途写操作在当前控制代次内安全收敛后进入 `Suspended`。

## 数据兼容性与回退边界

在有状态 `DeliveryApplication.spec` 中声明 `dataCompatibility`（默认 `forwardOnly`）：

| 取值 | `rollbackScope` | 失败、超时与回退规则 |
| --- | --- | --- |
| `forwardOnly`（默认） | `FreezeOnlyDataIrreversible` | 禁止自动回退镜像与 `release_rollback`（返回 `409 FORWARD_ONLY_ROLLBACK`）；异常或超时原地冻结，由人类结合备份恢复或前滚修补处置。启用 `artifactPolicy.mode: enforce` 时，仍可正常规划后续前向版本，同时明确返回 `rollbackReady: false`。 |
| `backwardCompatible` | `InPlaceCompatibleOnly` | 超时仍默认冻结；获授权人类可显式触发 `release_rollback` 将镜像切回旧版并逆序恢复分区或波次，等待旧版本重新就绪后再完成回退。 |

## StatefulSet 分区灰度交付

使用 `workload.kind: StatefulSet` 与 `strategy: partition`，基于 Kubernetes 原生 `RollingUpdate` 的 `partition` 按逆序分批发布（2–6 个阶段）。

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
    serviceName: redis-headless
  strategy: partition
  partitions: [4, 2, 0]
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
    postPromote:   {template: redis-cluster-verify, timeoutSeconds: 120, onFailure: review}
  risk:
    onBreach: pause
    onDecisionTimeout: pause
    decisionTimeoutSeconds: 1800
  versions:
    - version: v7.2.5
      image: registry.example.org/data/redis@sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb
      replicas: 5
```

### 分区策略与生命周期钩子

1. **`statefulPatch`**：要求 `updateStrategy.type: RollingUpdate`，先将 `rollingUpdate.partition` 锁定为当前副本数（或更高）再更新目标容器镜像（及可选版本化 ConfigMap），此时不立即重启任何 Pod。
2. **逐分区推进**：每档按 `statefulPartition-N` → `statefulReady-N` → 可选 `hook_postPartition-N` → `reviewPartition-N` 执行，`partition` 严格单调递减至 `0`。
3. **`statefulReady` 核验**：校验 `observedGeneration`、`updateRevision`、已更新与暂留旧版两组 Pod 的运行时镜像与 `imageID`、配置 `spec.minReadySeconds > 0` 时的 `availableReplicas == replicas`，以及 PVC UID 未变。
4. **`hook_postPromote` 位置**：编排在最终 `reviewPartition-0` 人工门禁**之前**并共享锚定截止时间，确保 `onFailure: review` 时可靠停在终审门禁等待人工拍板，而不是静默转正。
5. **回退（`backwardCompatible`）**：恢复旧镜像与分区设置，等待旧版 Pod 重新就绪，并按需执行一次 `hook_postRollback`。

### 接管、起始序号与日常运维

接管时，AgentCD 只读查询当前序号对应的卷声明和工作负载引用的其他 PVC，将名称与 UID 的摘要随版本保存。Pod 正常重建可以继续，PVC 缺失、正在删除或同名重建时会阻止推进与回退写入，巡检将报告不可自动修复的 `pvcIdentity` 差异。先核实卷绑定和实际数据，再决定如何恢复。已缩容序号遗留的无关 PVC 不参与比较。

旧记录没有历史 UID。升级后首次为这类记录创建发布计划时，AgentCD 将现场身份纳入预览。经审批提交后，即使本次发布被撤回，稳定版本也会保留这一基准，后续巡检与历史回退继续核验。此前的替换无法追溯。升级前已经派发且没有摘要的发布仍沿用原有检查。

- **零停机接管**：通过 `agentctl app adopt data/redis --mode preview|apply` 绑定现有 StatefulSet UID，不重启 Pod、不修改 PVC。
- **自定义起始序号**：支持 `spec.ordinals.start`（例如起始序号为 7、3 副本、`partitions: [2, 0]` 时先升级 `redis-9`，再升级 `redis-8` 与 `redis-7`），详见[StatefulSet 起始序号与自定义资源](applications.md#statefulset-起始序号与自定义资源)。
- **Day-2 日常运维闭环**：管理员在 `ReleasePolicy` 中预登记运维 Job 模板（切主 `stepdown`、按需备份快照、PVC 在线扩容、安全重启等）。AI 副驾通过 `approval_request(mode="operation", operationTemplate="...")` 起草提案，人类核对目标与实时 `JobTemplate` 摘要（审批后篡改模板自动拒绝），执行期与发版共享 `ReleaseTarget` 互斥锁，避免运维与发版相撞。

## Operator 托管自定义资源交付

使用 `workload.kind: CustomResource` 与 `strategy: operator` 管理由 Operator 控制的数据库、缓存或服务自定义资源（如 CloudNativePG `Cluster`、RedisCluster 或 Knative `Service`），避免与 Operator 控制器发生字段争抢。

```yaml
apiVersion: agentcd.io/v1alpha1
kind: DeliveryApplication
metadata:
  name: data.pg-main
  namespace: agentcd
spec:
  target: {namespace: data, app: pg-main}
  workload:
    kind: CustomResource
    name: pg-main
    apiVersion: postgresql.cnpg.io/v1
    resourceKind: Cluster
    managedFields:
      imagePath: .spec.imageName
      configPath: .spec.postgresql.parameters
    readiness:
      imagePath: .status.image
      conditions:
        - path: .status.phase
          equals: "Cluster in healthy state"
  strategy: operator
  versions:
    - {version: v16.2, image: registry.example.org/data/postgres:16.2}
  dataCompatibility: forwardOnly
  approval:
    mode: dual
    requireHuman: true
    ttlSeconds: 1800
    startUTC: "01:00"
    endUTC: "05:00"
  risk:
    onBreach: pause
    onDecisionTimeout: pause
    decisionTimeoutSeconds: 1800
```

### 白名单 SSA 与就绪校验

- **严格 `.spec.*` 白名单与多路径字段**：`crPatch` 仅对声明的主路径（`imagePath` 或与之互斥的 `versionPath`，例如 Strimzi `Kafka` 的 `.spec.kafka.version`）、可选 `configPath`、至多 16 条受限 `fields[]`（`path` 与 `type: scalar|map`）及操作标记注解发起 Server-Side Apply（`application/apply-patch+yaml`、`force=true`，独立字段管理者 `agentcd.io/operator:<ns>.<app>`），保留 Operator 默认填充的同级键；遇到仅 `/status` 并发刷新引发的 `409 Conflict` 时仅在确认 UID、代次、标记与 `spec` 未变的前提下有界重试，回退原本缺失的字段时可干净移除。`artifactPolicy` 仅适用于 `imagePath`（在 `versionPath` 模式下校验拒绝，因 OCI 摘要核验需要镜像引用）。
- **禁建禁删**：`crPatch` 仅更新已存在的命名空间级 CR，创建或删除 CR 一律返回 `403 PROTECTED_RESOURCE`。
- **标量与代际新鲜度校验**：`crReady` 校验顶层 `status.observedGeneration`（存在时）、条件级 `observedGeneration`、标量 `readiness.imagePath` 及全部 `readiness.conditions`，拒绝 `nil` 或非标量节点。
- 条件可使用 `.status.health.status` 这样的嵌套字段，也可按类型选取 `.status.conditions[type=Ready].status` 或 `.status.conditions[type=example.org/Ready].status`。选中路径上每层已报告的 `observedGeneration` 都必须是整数，且不能落后于当前资源代次。选择器仅适用于只读条件。
- **同名 Kind 隔离**：与内置 Kind 同名的 CR（例如 `serving.knative.dev/v1` 的 `Service`）在接管、巡检与回退核验中均按 `CustomResource`（`crPatch`）处理，不会与核心 `v1/Service` 混淆。

## DaemonSet 分波交付

使用 `workload.kind: DaemonSet` 与 `strategy: wave` 面向节点级采集 Agent、日志组件与 CNI/CSI 插件实施可控爆炸半径的节点分波升级。

```yaml
apiVersion: agentcd.io/v1alpha1
kind: DeliveryApplication
metadata:
  name: ops.log-agent
  namespace: agentcd
spec:
  target: {namespace: ops, app: log-agent}
  workload:
    kind: DaemonSet
    name: log-agent
  strategy: wave
  container: agent
  waves:
    - name: canary
      nodeSelector: {agentcd.io/wave: canary}
      maxUnavailable: 1
    - name: fleet
      percent: 100
      maxUnavailable: 2
  versions:
    - {version: v2.0.0, image: registry.example.org/ops/log-agent:2.0.0}
  approval:
    mode: independent
    requireHuman: true
    ttlSeconds: 1800
    startUTC: "01:00"
    endUTC: "05:00"
  risk:
    onBreach: pause
    onDecisionTimeout: pause
    decisionTimeoutSeconds: 1800
```

### OnDelete 分波与全量回退

每一波都会结合 DaemonSet 的可用数、现场 Pod 和仍在进行的替换计算 `maxUnavailable`。若 `minReadySeconds` 大于零，Pod 必须持续 Ready 满指定时间才计入可用容量。错调度的 Pod 无法替代缺失节点。调度信息不一致时，AgentCD 暂停删除并等待收敛，等待仍受该步骤的截止时间限制。

- **强制 `OnDelete` 策略**：`daemonPatch` 要求 DaemonSet 为 `updateStrategy.type: OnDelete`，更新模板时绝不触发全集群并发重建。
- **可控节点 Pod 替换**：每步 `daemonWave-N` 按 `nodeSelector` 或 `percent` 选取目标节点，严格在 `maxUnavailable` 上限内删除旧版 Pod；遇到瞬时或 `409 Conflict` 删除冲突时将节点重新入队而非跳过，等待新 Pod 就绪且匹配 `deprecated.daemonset.template.generation`（同时校验 `numberMisscheduled == 0`）。
- **终审与全量回退**：`hook_postPromote` 位于最终 `reviewWave-N` 门禁之前。触发人工审批回退时，`InRestore` 自动忽略波次 `nodeSelector` 限制，确保全集群已升级节点均可完整回滚，并支持 `hook_postRollback`。

## ManifestBundle 基础设施清单包交付

Track B 新增 `ManifestBundle` CRD（`manifestbundles.agentcd.io`），用于交付非工作负载及配套基础设施清单（`ConfigMap`、`ServiceAccount`、`Role`、`RoleBinding`、`ClusterRole`、`ClusterRoleBinding`、`NetworkPolicy`、`PodDisruptionBudget`、`CronJob`、`Gateway`、`HTTPRoute`、`GRPCRoute`、`ReferenceGrant`、`ExternalSecret`、`SecretStore`、`CRD` 等）。

```yaml
apiVersion: agentcd.io/v1alpha1
kind: ManifestBundle
metadata:
  name: shop.infra
  namespace: agentcd
spec:
  target: {namespace: shop, app: infra}
  source:
    repository: registry.example.org/shop/infra-bundle
    tagPattern: "^v[0-9]+\\.[0-9]+\\.[0-9]+$"
  scope:
    namespaces: [shop]
    allowedGVKs:
      - {group: "", version: v1, kind: ConfigMap}
      - {group: networking.k8s.io, version: v1, kind: NetworkPolicy}
      - {group: external-secrets.io, version: v1, kind: SecretStore}
      - {group: external-secrets.io, version: v1, kind: ExternalSecret}
      - {group: batch, version: v1, kind: CronJob}
  prunePolicy: manual
  waitReady: true
  timeoutSeconds: 180
  approval:
    mode: independent
    requireHuman: true
    ttlSeconds: 1800
  patrol:
    mode: notify
    intervalSeconds: 300
```

### 不可变 OCI 清单包与分层顺序

1. **CI 渲染与登记**：在 CI 中完成 Helm/Kustomize/YAML 渲染并推送为 OCI 制品（支持 YAML、JSON、`.tar`、`.tar.gz`、`.tgz`），通过 `agentctl bundle register` 登记不可变 `@sha256:` 摘要。
2. **SSA `dryRun=All` 预览**：`agentctl bundle plan shop/infra --bundle-version v1.2.3` 只读校验命名空间范围、`allowedGVKs` 与 `ResourceBinding` 排他归属，不改动集群（支持同包内新增 Namespace/CRD 与依赖对象的延迟 dry-run 预览）。
3. **确定性分层应用与逆序清理**：`bundle_submit` 按固定依赖层级顺序应用——`Namespace`/`CRD`（启用 `waitReady` 且存在后续对象时先等待就绪并刷新 `RESTMapper`）→ RBAC（`ServiceAccount`/`Role`/`ClusterRole` → 绑定）→ `ConfigMap`/`SecretStore`/`ClusterSecretStore`/`StorageClass`/`Quota` → `ExternalSecret` → `Service`/`PDB`/`NetworkPolicy` → `Gateway`/`HTTPRoute`/`GRPCRoute`/`ReferenceGrant`/`Ingress` → 工作负载；手动清理严格按逆序执行。

### 就绪检查、手动清理与硬性禁区

- **内置就绪检查（`waitReady: true`）**：原生核验 `Deployment`、`StatefulSet`、`DaemonSet`、`Pod`、`PVC`、`Namespace`、`LoadBalancer Service`、`Job`（遇到 `Failed=True` 立即失败）、`CRD`（同时要求 `Established=True`、`NamesAccepted=True` 且 `Terminating!=True`）、`Gateway`（`Programmed=True`）、`HTTPRoute`/`GRPCRoute`（全部 `parentRefs` 的 `Accepted=True` 与 `ResolvedRefs=True`）、以及 `ExternalSecret`/`SecretStore`/`ClusterSecretStore`（当前代际 `Ready=True`），并支持补充自定义标量 `.status` `healthChecks`。
- **延迟 dry-run 与 Webhook 注入防护**：当同清单包创建新的 `Namespace` 或 `CustomResourceDefinition` 及依赖对象（`DeferredDryRun`）时，控制器在前提就绪后执行服务端 dry-run 并核验准入逻辑未篡改已声明值、未追加条目、未注入清单未声明的安全敏感字段（`initContainers`、`env`/`envFrom`、`hostNetwork`/`hostPID`/`hostIPC`、`securityContext` 提权、未审查注解或伪造 `kube-api-access-*` 投影卷），且通过解析 `FieldsV1` 拦截除纯 finalizer 外的外部字段管理者。
- **安全硬禁区**：永久禁止 `v1/Secret` 与 `"*"` GVK 通配（`403 UNSUPPORTED_RESOURCE`）；永久禁止删除 `PVC`/`PV`/`Namespace`/`CRD`（`403 PROTECTED_RESOURCE`）；若对象已由 `DeliveryApplication` 或其他清单包绑定则阻断返回 `409 OWNERSHIP_CONFLICT`。
- **最小权限与退出管理**：提交已审核清单包只需 `bundleApply`（无需 `bundlePlan`），显式回退只需 `bundleRollback`。回退清理与退出交还流程详见 [ManifestBundle 就绪检查与回退清理](applications.md#manifestbundle-就绪检查与回退清理) 与 [退出 ManifestBundle 管理](applications.md#退出-manifestbundle-管理)。

## 集群发现与 Argo CD 迁移交接

接管存量命名空间或从 Argo CD 零停机迁移前，先运行只读集群扫描（绝不读取任何 Secret）：

```bash
agentctl discover --namespace shop --output text --out-dir ./agentcd-drafts
```

`agentctl discover` 自动扫描 `Deployment`、`StatefulSet`、`DaemonSet`、`CronJob`、`Service`、`HPA`、`PVC`、`PDB` 与 `NetworkPolicy`，自动归一化 Docker Hub 短镜像名（`nginx:1.25` → `docker.io/library/nginx`），拒绝含通配符或控制字符的非法镜像引用（`INVALID_IMAGE_REF`），同时匹配 Deployment 与 DaemonSet 的关联 Service（含多端口与 `targetPort`），标注 Argo CD、Flux 与 Helm 归属追踪标记、可变镜像标签、`RollingUpdate` DaemonSet 或不支持的 Service 类型（输出绿/黄/红就绪评估），对终端草稿剥离控制转义序列，并通过 `os.OpenRoot` 安全写入 `DeliveryApplication`、`ReleasePolicy` 与 `ManifestBundle` YAML 草案（拒绝符号链接与路径穿越）。

关于非级联 Argo CD 交接、发布门禁换主、回退与安全交还，详见[真实 Argo CD 双向交接](verification.md#真实-argo-cd-双向交接)与 [Agent 接入契约](api.md)。
