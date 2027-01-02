# Argo CD 零停机迁移指南（AI Agent 驱动）

本指南面向正在使用 Argo CD 的团队，提供一条**不依赖兼容层、不改业务入口、不重启线上 Pod**的迁移路径，将无状态应用从“GitOps YAML 同步”直接升级为 **AI Agent 驱动的持续交付**。

AgentCD 不解析 Argo CD `Application` CRD，也不模拟 Git 轮询。迁移的本质是**一次性的所有权交接与交付范式切换**：把 Kubernetes 资源边界、权限复核、门禁时钟和精确回退交给 AgentCD 控制面，把环境探索、发布编排、独立业务观测与放量决策交给外部 AI Agent。

---

## 1. 心智映射（先对齐范式，再动集群）

从 Argo CD 迁到 AgentCD，最大的阻力不是命令差异，而是继续用 GitOps 思维去套 AgentCD。迁移前必须在团队内把以下三件事彻底定死。

### 1.1 四方职责边界

```text
管理员（一次性定边界）
  └─ 声明 DeliveryApplication、ReleasePolicy、NotificationPolicy 与命名空间 RBAC
         │
CI 流水线（只产不可变制品）
  └─ 构建推送镜像 ──▶ agentctl artifact register（绑定 @sha256: 摘要，不再改 GitOps 仓库）
         │
外部 AI Agent（交付大脑，MCP / CLI / HTTP）
  ├─ 接收事件或任务 ──▶ 发现现场 ──▶ 预览计划 ──▶ 提交发布
  ├─ 在每个流量门禁查独立观测平台（Prometheus / 观测云 / Datadog 等）
  └─ 提交基于证据的继续/回退决策；失联后由其他获授权 Agent 接管，到期自动熔断恢复
         │
AgentCD 控制面（安全护栏与执行器）
  └─ 复核权限、核对摘要与 UID、双槽克隆、原地切流、锚定门禁期限、记录审计与精确回退
```

- **控制面永远不拿模型密钥、不拿观测平台查询凭据、不建独立数据库**。
- **外部 AI Agent 永远不直接修改 `DeliveryApplication` 或 `ReleasePolicy`**，只能在管理员划定的策略、风险上限、审批和变更窗口内行动。

### 1.2 资产切分红线（哪些迁入 AgentCD，哪些不迁）

先盘点每个 Application 的资源、生成来源和实际写入者。为每个对象选择一条交付路径，避免重复接管。

| 资源类别 | 迁移去向 | 说明 |
| --- | --- | --- |
| 无状态 `Deployment`、`ClusterIP` / 已有 `LoadBalancer` `Service`、专用 `HTTPRoute`、版本化不可变 `ConfigMap` | **迁入 AgentCD** | 接受蓝绿/灰度发布、外部业务门禁、超时保护与逆序回退 |
| `Namespace`、`ServiceAccount`、`Role`/`RoleBinding`、`Secret`/`ExternalSecret`、`PDB`、`NetworkPolicy`、`Ingress`/`Gateway` 基座 | **留在静态基础设施管道，或非 Secret 清单交由 Track B `ManifestBundle`**（CI 渲染后推送不可变 OCI 制品） | 低频基础设施变更，不需要放量门禁与业务指标评审；明文 `v1/Secret` 仍由外部 Secret 管理体系处理 |
| `StatefulSet`、`DaemonSet` 和自定义资源 | 按工作负载逐项验证 | 使用[分区、分波或 Operator 路径](applications.md#statefulset-起始序号与自定义资源)。在独立集群验证卷身份和回退。普通静态资源可经 CI 渲染为受限的 OCI ManifestBundle，先建立 API 与授权范围 |
| Argo Rollouts（`Rollout` CRD） | **先转回原生 `Deployment` 再迁** | 双槽接管要求原生无状态 `Deployment`，不能直接接管第三方控制器拥有的子资源 |

### 1.3 Argo CD → AgentCD 心智对照表（写死）

| Argo CD 习惯 | AgentCD 原生模型 | 谁驱动 | 关键变化 |
| --- | --- | --- | --- |
| 改 GitOps 仓库里的镜像 tag / values 触发同步 | CI 构建后调用 `agentctl artifact register` 写入 `@sha256:` 摘要 | CI | 不再维护专供改镜像 tag 的配置仓库 Commit；制品目录与实际发布彻底解耦 |
| `Synced + Healthy` 等于发布成功 | `resourceVerification=Passed` 与 `businessVerdict=Passed` 严格分离 | AI Agent + 控制面 | Pod 就绪只代表 K8s 状态；业务是否达标必须由 AI Agent 查独立观测平台后显式裁决 |
| 人在 Web UI 盯监控、手动点 Sync / Rollback | AI Agent 通过 MCP / CLI 驱动 `release_plan` → `release_submit` → `run_context` → `run_decide` / `release_rollback` | AI Agent | 每次切流强制经过 `reviewN` / `review100` 门禁，附上可审计的 `reason` 与 `evidenceRefs` |
| `selfHeal: true` 自动强刷漂移 | `spec.patrol`（默认 `notify`，可升为 `approval` / `auto`） | 控制面 + AI Agent | 默认只报漂移事件不盲写现场；外部紧急更新走 [`app_rebaseline`](onboarding.md#重新确认已接管应用的基线)，模板增项走 [`app_reconcile_template`](onboarding.md#确认已接管应用的模板变更) |
| `PreSync` / `PostSync` 检查类 Hook | `DeliveryApplication.spec.hooks`（`preDeploy`、`postDeploy`、`prePromote`、`postPromote`、`postRollback`） | 控制面执行、AI Agent 审阅 | Fail-closed 结构化判定（`/dev/termination-log`）；`postPromote` 共享锚定切流截止时间，`postRollback` 零循环 |
| `PreSync` 数据库迁移 Job | `ReleasePolicy` 登记 `purpose: migration` 模板 + `operation_submit` | AI Agent + 外部核验 | 强制 `effect.verification=externalReceipt`，禁止仅凭退出码重跑；明确告知 K8s 回退不能撤销数据库变更 |
| 人离线或忘记回滚导致故障扩大 | 持久化 `decisionDeadline` + `onDecisionTimeout: rollback` + `agent_inbox` 跨会话接管 | 控制面兜底 + 接替 Agent | Agent 断线后门禁继续计时，其他获授权 Agent 可认领续办，到期按策略自动回退 |
| 单控制面 Hub-Spoke 管多集群 | 每集群独立控制面（唯一 `AGENTCD_CLUSTER_ID`） | 外部 AI Agent 编排 | 故障域按集群物理隔离；多集群发布顺序与状态汇总由外部 AI Agent 调度 |
| 在 Argo UI 查看通知与状态 | `NotificationPolicy`（飞书 / Slack / 钉钉 / 企业微信 / HTTPS Webhook）+ `agent_inbox` + `app_inspect` | 控制面推送 + AI Agent 查询 | 区分已核验转正（绿色）与独立操作（蓝色），每个目的地状态与死信独立隔离 |

### 1.4 迁移禁令（绝对不要这样用 AgentCD）

- **不要**为了凑合迁移把 GitOps 仓库重新接回业务 `Deployment` 做双控写入——并行写入方必然导致 `RESOURCE_DRIFT` 或切流震荡。
- **不要**在接管失败时删除线上 `Deployment` 或 `Service` 试图强行首发。
- **不要**把观测平台凭据、业务密钥或原始日志塞进 `DeliveryApplication`、`reason` 或 `evidenceRefs`。
- **不要**让 AI Agent 仅凭 Pod `Ready` 或缺失监控数据提交 `businessVerdict="Passed"`。

---

## 2. 蓝绿捷径：零改动现有入口的默认迁移路径

绝大多数 Argo CD 存量集群仍在使用 NGINX Ingress、云厂商 ALB Ingress 或现成的 `LoadBalancer` Service，尚未部署 Gateway API。**不要把“改造 Gateway API”作为迁移前置条件。**

迁移的默认第一跳写死为：**全部先用 `strategy: blueGreen` 原地接管现有 Service，入口层零改动。**

### 2.1 为什么蓝绿捷径可以做到零改动入口

```text
迁移前（Argo CD）:
  现有 Ingress / ALB / 云 LB ──▶ 现有 Service (selector: app=checkout) ──▶ 现有 Deployment (checkout)

接管瞬间（app_adopt）:
  现有 Ingress / ALB / 云 LB ──▶ 现有 Service（完全不变）                 ──▶ 现有 Deployment（不重启 Pod）

首次 AI Agent 蓝绿发布（v2）:
  1. AgentCD 复制现网 Pod 模板到 checkout-green（保留 Sidecar、探针、环境、资源限制）
  2. 新槽就绪并挂载到 previewService（checkout-preview），执行可选 postDeploy 钩子
  3. 仅原地 patch 现有 Service 的 spec.selector 指向新槽（保留 clusterIP、nodePort、LB IP 与云注解）
  4. 进入 review100 门禁：AI Agent 查观测平台核验真实业务 ──▶ 达标转正 / 异常逆序切回原选择器
```

这一路径在 AgentCD 1.2.3 中原生覆盖以下存量架构（有状态服务与静态基础设施清单包详见[有状态交付与清单包](stateful.md)）：
1. **单端口 Ingress + `ClusterIP` Service**：上层 NGINX/ALB Ingress 保持指向原 `Service` 名称与端口不变，AgentCD 只负责背后双槽与 Service selector 切换。支持数字或命名 `targetPort`，见 [shipping.yaml](../../examples/onboarding/shipping.yaml)。
2. **多端口 / 已有 `LoadBalancer` Service**：通过 `spec.ports`（1 至 8 个命名 TCP 端口）与 `spec.services`（1 至 8 个 Service）原地接管已有 `ClusterIP` 和 `LoadBalancer` Service（绝不新建 LB，不改 `nodePort` 与云厂商注解）；若启用了 `externalTrafficPolicy: Local`，切流前自动按 `localTrafficMode`（`requireOverlap` / `preserveNodes` / `anyNode`）校验节点覆盖，见[多端口与 LoadBalancer 蓝绿接管](onboarding.md#多端口与-loadbalancer-蓝绿接管)与 [rgnix.yaml](../../examples/onboarding/rgnix.yaml)。

> **什么时候再切灰度（`strategy: canary`）？** 等集群已具备 Gateway API v1、且核心应用已完成蓝绿迁移与 AI Agent 观测闭环后，再按需为重点应用切入专用 `HTTPRoute` 做 25% → 50% → 100% 百分比放量。

### 2.2 迁移前体检清单（绿 / 黄 / 红灯）

在动 Argo CD 之前，先对目标应用做一次只读体检，确认它满足 [接管校验条件](onboarding.md#支持范围与拒绝条件)：

| 灯色 | 现网特征 | 处置方式 |
| --- | --- | --- |
| **绿灯（首批直接迁）** | 原生无状态 `Deployment`（`matchLabels` 选择器、已就绪、未暂停、无 controller `ownerReference`）；无 `PVC`/`hostPath`；独占 `ClusterIP` 或已有 `LoadBalancer` Service（非 Headless、未开 `publishNotReadyAddresses`）；TCP 端口；无活跃 HPA 修改 `spec.replicas` | 直接按第 3 节零停机解绑并接管 |
| **黄灯（微调后再迁）** | ① 现网跑可变镜像标签（如 `:v1.4.2`）；② 绑定了 HPA 动态改 `spec.replicas`；③ 同一 Service 同时选中了其他 Deployment 的 Pod（会报 `FOREIGN_BACKEND`）；④ `Deployment.spec.selector` 使用了 `matchExpressions`；⑤ 同一个 Argo App 混管了基座资源与业务 Deployment | ① 旧标签先写进静态 `spec.versions` 接管，新版本切 `@sha256:`；② 配置 HPA 或 KEDA 动态副本管理，授权目标切换，并在实测切流和回退后再迁移；③ 拆分独占 Service；④ 改用 `matchLabels`；⑤ 按第 3.3 节“场景 B”剥离业务资源 |
| **红灯（留给原静态管道）** | `CronJob` 或需要挂载 `PVC`、`hostPath` 的双槽 Deployment；`NodePort` / `ExternalName` / 无选择器 Service；仍由 Argo `Rollout` CRD 托管 | 保留在基础设施管道，或先完成无状态化 / 切回原生 `Deployment` 再评估 |

---

## 3. 安全解绑与零停机接管（四阶段死规程）

整个迁移过程遵循唯一铁律：**任何时刻只能有一个控制面有权修改业务 Deployment 和 Service**。解绑由管理员按固定清单执行，现场核验、预览、接管与后续发布全部交由 AI Agent 驱动。

### 阶段 0：就绪 AgentCD 控制面与 AI Agent 身份（不碰 Argo CD）

1. 按[安装与运维](operations.md)在目标集群部署 AgentCD 控制面（指定唯一 `AGENTCD_CLUSTER_ID`），并在业务命名空间绑定 `agentcd-application` RoleBinding（默认不含 Secret 读权限）。
2. 在业务命名空间为 **CI、AI Agent、独立审批人（可选）** 分别创建独立的 ServiceAccount，并给 AI Agent 配置 [MCP Skill](../../skills/agentcd-mcp/SKILL.md) 或 [CLI Skill](../../skills/agentcd-cli/SKILL.md)。
   - 日常发布会话只启用默认 **15 个核心 MCP 工具**。
   - **迁移接管阶段**临时给迁移 Agent 开启 `onboarding,operations` 角色扩展：
     ```bash
     agentctl mcp --roles onboarding,operations
     ```
3. 在 `agentcd` 命名空间声明目标应用的 `DeliveryApplication` 与 `ReleasePolicy`。下面以从 Argo CD 迁出的 `shop/checkout` 为例（**保留原 Deployment 名 `checkout` 作为第一槽，不改名；把现网可变标签 `:v1.4.2` 固定为接管基线，新版本由 CI 注册 `@sha256:` 摘要**）：

```yaml
apiVersion: agentcd.io/v1alpha1
kind: DeliveryApplication
metadata:
  name: shop.checkout
  namespace: agentcd
spec:
  target: {namespace: shop, app: checkout}
  labels:
    migratedFrom: argocd
    tier: production
  strategy: blueGreen
  slots:
    - {deployment: checkout, track: blue}
    - {deployment: checkout-green, track: green}
  service: checkout
  previewService: checkout-preview
  container: app
  port: 8080
  servicePort: 80
  minReady: 2
  drainSeconds: 10
  patrol:
    mode: notify
    intervalSeconds: 60
    graceSeconds: 120
  risk:
    onBreach: rollback
    onDecisionTimeout: rollback
    decisionTimeoutSeconds: 300
    maxStepPercent: 100
    maxReplicas: 6
    maxScaleDelta: 2
    maxChangedResources: 5
  # 精确匹配线上当前 Deployment 的容器 image 与 replicas，用于零停机接管。
  versions:
    - version: v1.4.2
      image: "registry.example.org/shop/checkout:v1.4.2"
      replicas: 2
  # 迁移后的新版本由 CI 调用 artifact register 登记 @sha256: 摘要，无需重启控制器；
  # 过滤规则排除接管前的旧可变标签 v1.4.2，仅接纳 v1.5.0 及之后版本。
  artifactSource:
    repository: registry.example.org/shop/checkout
    tagPattern: "v1\\.[5-9]\\.[0-9]+|v1\\.[1-9][0-9]+\\.[0-9]+|v[2-9]\\.[0-9]+\\.[0-9]+"
    replicas: 2
---
apiVersion: agentcd.io/v1alpha1
kind: ReleasePolicy
metadata:
  name: shop-checkout
  namespace: agentcd
spec:
  rules:
    # 1) CI 身份：仅允许查看与登记不可变摘要，不能接管或发布
    - subjects: ["system:serviceaccount:shop:checkout-ci"]
      namespaces: [shop]
      apps: [checkout]
      actions: [read, register]
      images: ["registry.example.org/shop/checkout@sha256:*"]
    # 2) AI Agent 身份：允许接管、发布、门禁决策、接管控制权与精确回退
    - subjects: ["system:serviceaccount:shop:checkout-agent"]
      namespaces: [shop]
      apps: [checkout]
      actions: [read, subscribe, adopt, release, submit, operation, decide, control, pause, resume, takeover, handback, renew, cancel, cancelActive, resolve, rollback, rollbackCreated, deploy, image, scale, ready, observe, endpoints, drain, service, decision]
      resources:
        Deployment: [checkout, checkout-green]
        Service: [checkout, checkout-preview]
      images:
        - "registry.example.org/shop/checkout:v1.4.2"
        - "registry.example.org/shop/checkout@sha256:*"
      maxReplicas: 6
```

4. **让 AI Agent 先做只读预检**（此时 Argo CD 仍在运行，零写操作）：
   > **给 AI Agent 的预检指令**：请用 `identity_get`、`app_inspect(shop/checkout)` 和 `artifact_list(shop/checkout)` 检查目标权限、现网槽位候选（`adoptionCandidates`）与基线版本 `v1.4.2` 是否完全匹配。**只读检查，先不要提交 `app_adopt`。**

### 阶段 1：CI 先行接入 `artifact register`（双轨只写目录，零风险）

在现有 CI 构建流水线推送镜像后，追加一步不可变摘要登记（**优先使用 CI 登记而非仓库轮询，免去每迁一个应用就改 `agentcd-registry` Secret 并滚动重启控制器的摩擦**）：

```bash
# IMAGE_DIGEST 形如 sha256:64位小写十六进制，来自构建推送回执
agentctl artifact register shop/checkout \
  --release-version "$VERSION" \
  --image "registry.example.org/shop/checkout@$IMAGE_DIGEST"
```

在 CI 跑过一次构建后，确认 `agentctl artifact list shop/checkout` 能看到 `origin=ci` 的新版本。此时线上流量仍完全不受影响。

### 阶段 2：Argo CD 安全解绑（写死三条红线）

> **三条绝对红线**
> 1. **必须先关闭 `syncPolicy.automated`（`selfHeal` 与 `prune`）**，否则删清单会直接把线上删空，或 AgentCD 切流时被 Argo CD 刷回去。
> 2. **绝对禁止在未清空 `resources-finalizer.argocd.argoproj.io` 前执行 `kubectl delete application` 或默认 `argocd app delete`**（默认级联删除会直接销毁线上 Deployment 与 Service）。
> 3. **拆分混合型 Argo Application 时，严禁修改 Deployment 的 `spec.selector` 和 `spec.template.metadata.labels`**，只清理对象顶层 `metadata.annotations` / `metadata.labels` 的 Argo 追踪标记，确保零 Pod 重建、零断流。

先排除上游重新生成。若 Application 由 ApplicationSet、父应用或其他 Git 同步器管理，先冻结相应来源，确认不会重建或恢复自动同步。专用 ApplicationSet 可以在确认保留资源并核查每个子应用的 finalizer 后以 `--cascade=orphan` 解除父子关系。共享集合不要整组移除。参见 [Argo CD 官方的删除规则](https://argo-cd.readthedocs.io/en/stable/operator-manual/applicationset/Application-Deletion/)。

#### 场景 A：整应用退场（该 Argo Application 仅含待迁移应用，或基座资源已独立管理）

```bash
ARGO_NS=argocd
ARGO_APP=shop-checkout

# 1. 立即关闭自动同步（停用 selfHeal 与 prune）
kubectl -n "$ARGO_NS" patch application "$ARGO_APP" --type=merge \
  -p '{"spec":{"syncPolicy":{"automated":null}}}'

# 2. 核对自动同步已关闭，当前没有待执行或未结束的操作。
activity=$(kubectl -n "$ARGO_NS" get application "$ARGO_APP" -o jsonpath='{.spec.syncPolicy.automated}{.operation}') || exit 1
test -z "$activity" || exit 1

# 3. 有任何 finalizer 时停止。核实来源和保留策略，完成人工非级联解绑审查后再继续。
finalizers=$(kubectl -n "$ARGO_NS" get application "$ARGO_APP" -o jsonpath='{.metadata.finalizers[*]}') || exit 1
test -z "$finalizers" || { echo "Review finalizers $finalizers" >&2; exit 1; }

# 4. 仅在上游已停止、没有进行中的同步和级联删除时移除 Application。
kubectl -n "$ARGO_NS" delete application "$ARGO_APP" --wait || exit 1

# 5. 核实业务 Deployment 与 Service 均健在且 Pod 未重启
kubectl -n shop get deploy/checkout svc/checkout
kubectl -n shop get pods -l app=checkout
```

> 若选择 `argocd` CLI，在核实保留策略后使用 `argocd app delete "$ARGO_APP" --cascade=false`，不要重复执行两种删除命令。确认 Application 不再重建后，检查并移除对象顶层的 Argo CD 追踪标记。核对 UID、Pod 重启次数和业务响应，再开始接管。

交还 Argo CD 时，先确认 Git 中的配置与当前稳定版本一致。将服务切回要保留的后端，归档应用并预览解除接管或卸载。保留的 Service 仍选择待删除槽位时会返回 `SERVICE_ACTIVE`。清单包按[退出说明](applications.md#退出-manifestbundle-管理)分别处理。确认已释放绑定后再启用 Git 同步，检查新提交和实际纠偏效果。可用[双向交接验收](verification.md#真实-argo-cd-双向交接)复现。

#### 场景 B：混合应用拆绑（原 Argo Application 同时管着 RBAC/Secret/PDB 等基座与业务 Deployment/Service）

```bash
ARGO_NS=argocd
ARGO_APP=shop-umbrella
WORKLOAD_NS=shop

# 1. 必须先关闭 automated（停用 selfHeal 与 prune）
kubectl -n "$ARGO_NS" patch application "$ARGO_APP" --type=merge \
  -p '{"spec":{"syncPolicy":{"automated":null}}}'

# 2. 先给待迁出的 Deployment 与 Service 加上 Prune=false 保险注解（防止后续人工误点 Prune）
kubectl -n "$WORKLOAD_NS" annotate deploy/checkout svc/checkout \
  argocd.argoproj.io/sync-options=Prune=false --overwrite

# 3. 在 Git 仓库中将该 Deployment 与 Service 从原 Argo 图表/目录中移除（仅保留基座清单），
#    但此时绝不执行带 Prune 的 Sync。

# 4. 仅剥离对象顶层的 Argo CD 追踪标记（绝不碰 spec.selector 或 spec.template.metadata.labels！）
kubectl -n "$WORKLOAD_NS" annotate deploy/checkout svc/checkout \
  argocd.argoproj.io/tracking-id-
kubectl -n "$WORKLOAD_NS" label deploy/checkout svc/checkout \
  app.kubernetes.io/instance-

# 5. 强制硬刷新原 Argo Application，确认 deploy/checkout 与 svc/checkout 已从其资源树中彻底消失
argocd app get "$ARGO_APP" --hard-refresh
argocd app resources "$ARGO_APP" | grep -E 'Deployment.*checkout|Service.*checkout' \
  && echo "STOP: resource still tracked by Argo CD!" || echo "OK: detached cleanly"
```

> **为什么第 4 步零重启、零断流？** Argo CD 追踪资源读取的是 Deployment/Service 顶层 `metadata.annotations` 与 `metadata.labels`。删掉顶层 `app.kubernetes.io/instance` 不会改动 `spec.selector`，也不会改动 `spec.template.metadata.labels`，因此不会触发 ReplicaSet 滚动更新，也不会影响 Service 选中现网 Pod。

### 阶段 3：AI Agent 驱动的零停机原地接管（`app_adopt`）

确认 Argo CD 已彻底停止管控后，立刻把接管交给 AI Agent。接管动作**不重建 Pod、不改写 Deployment/Service/HTTPRoute、不切流**，仅绑定对象 UID 并记录资源指纹。

#### 方式 1：通过 MCP 交给 AI Agent 执行（推荐）

给已挂载 `agentcd-mcp`（开启 `--roles onboarding,operations`）的 AI Agent 下达任务：

> `shop/checkout` 已从 Argo CD 安全解绑。请先执行 `app_inspect(shop/checkout)` 核对线上基线，再调用 `app_adopt` 的 `mode="preview"` 校验 `v1.4.2`。确认 `allowed=true`、槽位为 `checkout`、无 `FOREIGN_BACKEND` 或 `OWNERSHIP_CONFLICT` 后，使用同一个 `previewDigest` 提交 `mode="apply"`，理由注明“Argo CD detached; verified live v1.4.2 baseline”。完成后核实 `stableVerified=true` 和 `release_history` 中的 `Adopted` 记录，并向我汇报资源 UID 与 `notification_preview` 结果。

#### 方式 2：CLI 等价流程

```bash
umask 077
work=$(mktemp -d)
agentctl app inspect shop/checkout
agentctl app adopt shop/checkout --mode preview --release-version v1.4.2 > "$work/preview.json"
jq '{allowed,stable,previewDigest}' "$work/preview.json"

jq -e 'select(.allowed) | {target,mode:"apply",releaseVersion:.stable.version,previewDigest,reason:"Argo CD detached; verified live v1.4.2 baseline"}' \
  "$work/preview.json" > "$work/adopt.json" &&
  agentctl app adopt -f "$work/adopt.json"

agentctl app inspect shop/checkout --view live
agentctl release history shop/checkout
```

若预览返回 `ADOPTION_CONFLICT`、`OWNERSHIP_CONFLICT`、`FOREIGN_BACKEND`、`ARTIFACT_MISMATCH` 或 `PREVIEW_STALE`，让 Agent 报告具体差异项并先核实原控制器与拓扑，**严禁删除旧对象强行重来**。

---

## 4. 迁移后的第一次 AI Agent 驱动发布

接管成功后，应用正式进入 AI Agent 持续交付闭环。建议先移除迁移 Agent 的 `onboarding` 角色，日常发布仅使用默认 **15 个核心 MCP 工具**（遵循最小权限原则）。

### 4.1 端到端交付闭环

1. **制品入库触发**：CI 推送镜像后调用 `agentctl artifact register` 登记 `v1.5.0`（`@sha256:...`）。AgentCD 发出 `artifact.registered` 事件，写入应用事件流并通过 [`NotificationPolicy`](maintenance.md#通知策略与飞书投递) 推送飞书卡片或 Webhook。
2. **AI Agent 接单与预览**：外部 AI Agent 通过 `agent_inbox(view="actionable")` 或用户对话指令唤醒，依次调用：
   - `identity_get` / `app_inspect(shop/checkout)` / `artifact_list(shop/checkout)`
   - `release_plan(shop/checkout, releaseVersion="v1.5.0")` —— 核实 `allowed`、`impacts`、`LOCAL_TRAFFIC_POLICY`（若涉及 `externalTrafficPolicy: Local`）、`notifications` 覆盖情况、生命周期 `hooks` 与审批要求。
3. **提交与双槽准备**：Agent 携带精确 `previewDigest` 和关联编号 `externalTaskId` 调用 `release_submit`。AgentCD 自动从已验证的原槽位克隆 Pod 模板到 `checkout-green`（完整保留 Sidecar、探针、资源限额与环境变量），仅替换受管容器镜像与标签，等待新槽就绪并挂载 `checkout-preview`。
4. **原地切流与门禁等待**：AgentCD 原地 patch 正式 Service `checkout` 的 `spec.selector`（Ingress / LB 保持不变），验证后端 EndpointSlice 就绪，执行可选 `postPromote` 钩子（共享锚定的切流截止时间），并停在 `review100` 门禁。
5. **AI Agent 独立业务裁决**：
   - Agent 用 `run_context(runId, until="action", waitSeconds=30)` 读取 `cluster`、`target`、`release.candidate`、`stageReadyAt` 与 `decisionDeadline`。
   - Agent 使用**自身独立的观测平台工具与凭据**查询 `stageReadyAt` 之后的真实请求窗口（错误率、P99 延迟、核心业务成功率）。
   - 刷新 `run_context` 确认控制代次、阶段和期限未变后：
     - **业务达标**：调用 `run_decide` 提交 `decision="continue"`、`businessVerdict="Passed"`、事实性 `reason` 与外部报告引用 `evidenceRefs` → 控制面完成排空与终态核验，写入 `Promoted`。
     - **业务异常或样本不足**：调用 `release_rollback`（携带当前等待步骤的 `stepId` 与 `iteration`），标注 `businessVerdict="Failed"` 或 `"Inconclusive"` → 控制面原地逆序切回原槽位与原选择器，记录 `deliveryOutcome=Restored` + `resourceVerification=Passed` + `businessVerdict=Failed`。

### 4.2 开箱即用的 AI Agent 首单发布指令模板

```text
将 shop/checkout 发布到 v1.5.0。
1. 先用 identity_get、agent_inbox(view="actionable") 和 app_inspect 检查当前集群、未决事项和稳定基线。
2. 调用 release_plan 核对变更范围、风险限制、通知覆盖和审批要求；确认 allowed=true 后用同一个 previewDigest 提交 release_submit。
3. 使用 run_context(until="action") 等待进入 review100 门禁，记录 stageReadyAt 和 decisionDeadline。
4. 在我们的观测平台中对比 v1.5.0（checkout-green）与切流前基线：要求至少采样 500 个请求、5xx 错误率 < 0.5%、P99 延迟 < 300ms、结账成功率 >= 99%。
5. 刷新 run_context 核对控制代次未变后：若全部达标，调用 run_decide 提交 continue、businessVerdict="Passed"、理由和观测报告引用；若不达标或无法可靠归属流量，立即调用 release_rollback 回退并记录实际原因。
6. 最终核实 release_history、stableVersion 和线上状态，按交付结果与业务结果分别汇报。
```

### 4.3 为什么比 Argo CD 人工盯盘更安全（失联与跨会话续办）

- **门禁期限不可被 Agent 拖延**：即使 AI Agent 进程崩溃、上下文超限或网络中断，切流时锚定的 `decisionDeadline` 持续在控制面计时，暂停或交接都不会重置。
- **跨会话接管不断档**：另一名获授权的值班 Agent 或新会话调用 `agent_inbox(view="actionable")` 即可发现待决门禁，按[认领与交接](autonomy.md#认领与交接)接管并继续决策；若请求回复丢失，通过 `request_get(view="unresolved")` 找回原请求结果，绝不盲目重发写入。
- **无人响应自动止损**：到达 `decisionDeadline` 仍未收到有效决策，AgentCD 控制器自动触发 `onDecisionTimeout: rollback`，无需半夜人工登录控制台。

---

## 5. 分阶段拉高治理等级与 Day-2 运维

不要在迁移第一天一次性打开所有最严约束。建议按三个阶段平滑演进：

| 阶段 | 推荐配置 | 目标 |
| --- | --- | --- |
| **Phase 1：试点与平替（第 1–2 周）** | 蓝绿捷径 + CI `artifact register` + `patrol.mode: notify` + `approval.mode: autonomous` + 飞书/Webhook [`NotificationPolicy`](maintenance.md#通知策略与飞书投递) | 选 2–3 个绿灯服务跑通零停机接管、AI Agent 发布与一键回退；初期可让 Agent 在对话中向人确认后再调 `run_decide` |
| **Phase 2：批量迁移与降本（第 3–6 周）** | 批量按绿灯清单切蓝绿 + 启用 [`spec.hooks`](applications.md#发布生命周期钩子) 替代 Argo Check Hook + 数据库迁移切 [`purpose: migration`](workflows.md#已登记的任务模板) + 开启 [`spec.idleSlot`](maintenance.md#保留策略) | 降低双槽常驻资源成本（转正后自动延迟缩容，回退时自动按 `cold` 契约扩容就绪再切流）；退掉旧 Argo CD Application |
| **Phase 3：高治理与灰度升级（长期形态）** | 打开 [`artifactPolicy.mode: enforce`](autonomy.md#验证可回退性) + [`approval.mode: independent` / `dual`](autonomy.md#变更审批与业务门禁) 与 UTC 变更窗口 + 重点应用引入 Gateway API `HTTPRoute` Canary | 实现强制不可变摘要、发布与评审双 Agent 分离、多阶段百分比灰度放量 |

### Day-2 常见变更如何处置

- **外部紧急热修后想保留现场版本**：逐个独立核实后端实际运行制品，由具备 `rebaseline` 权限的 Agent 执行 [`app_rebaseline`](onboarding.md#重新确认已接管应用的基线)（支持与初始化容器共享制品版本），不重启 Pod、不切流。
- **外部新增非拓扑字段、探针或只读不可变 Secret 挂载**：用 `agentctl template-digest` 离线计算 `reviewedDigest`、用 `agentctl secret-items-digest` 计算 `readonlySecretMounts[].itemsDigest`（旧版 exec 探针仍可用 `agentctl exec-probe-digest`），经独立/双人审批后执行 [`app_reconcile_template`](onboarding.md#确认已接管应用的模板变更)。
- **基础设施或非受管资源变更**（Secret、RBAC、PDB、Ingress 域名规则）：继续走原有静态基础设施管道，不经 AgentCD。
- **多集群迁移**：逐集群部署 AgentCD 并分配独立 `AGENTCD_CLUSTER_ID`（先 Staging 集群，再 Production 集群），由外部 AI Agent 按集群顺序逐个推进，单个集群控制面故障不会扩散到其他集群。

---

## 6. 迁移验收清单

在每批应用完成迁移并下线对应 Argo CD 配置前，逐项核对：

- [ ] **解绑安全**：目标 Argo `Application` 已确认 `spec.syncPolicy.automated == null`，且非级联移除（或混合应用中业务 `Deployment`/`Service` 已从 `argocd app resources` 彻底消失），线上 Pod 零重启。
- [ ] **入口无损**：现有 Ingress / ALB / `LoadBalancer` IP、`nodePort` 与云厂商注解无任何变化；若使用 `externalTrafficPolicy: Local`，已配置 `localTrafficMode`。
- [ ] **接管生效**：`agentctl app inspect NAMESPACE/APP --view live` 显示 `stableVerified=true`、`driftStatus=Healthy`，`release history` 存在 `Adopted` 记录。
- [ ] **CI 闭环**：CI 新构建已通过 `agentctl artifact register` 写入 `@sha256:` 摘要，`artifact list` 可见且不再提交 GitOps 镜像变更。
- [ ] **通知可达**：`agentctl notification preview NAMESPACE/APP` 命中预期飞书/Webhook 策略，无 `NO_NOTIFICATION_COVERAGE` 或凭据告警。
- [ ] **AI Agent 首单闭环**：外部 AI Agent 已通过 MCP/CLI 完成至少一次完整的 `release_plan` → `release_submit` → 独立观测核验 → `run_decide` 转正，并演练过一次 `release_rollback` 确认旧槽可精确恢复。
