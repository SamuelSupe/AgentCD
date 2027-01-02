# 安装与运维

1.2.3 支持全新安装和从 1.2.2、1.2.1、1.2.0、1.1.6、1.1.5、1.1.4、1.1.3、1.1.2、1.1.1、1.1.0 或 1.0.0 原地升级。不支持从预发布版本原地迁移。

## 使用哪份交付物

- 在 Linux 源码目录中运行以下命令。macOS 可通过 OrbStack 进入 Ubuntu。`make demo` 创建一个全新的本地 Kind 集群，完成订单服务首发并留下可用环境。`make e2e` 另建两个集群，执行验收后自动清理。两者都不借用当前 kubectl 上下文。
- [Linux 离线安装包](https://github.com/SamuelSupe/AgentCD/releases/tag/v1.2.3)内有 `bin/agentcd`、`bin/agentctl`、服务镜像、第三方许可声明 `THIRD_PARTY_NOTICES.txt`、清单、示例、文档、`skills/agentcd-cli`、`skills/agentcd-mcp`、`openapi.json`、`tools.json` 和 `tools-all.json`。它适合在已有 Linux Kubernetes 环境中安装 AgentCD。选择节点和客户端对应的架构。异构集群需要分别提供架构匹配的镜像，或在自有仓库组织多架构镜像。
- 独立英文 Skills 包含 `agentcd-cli` 和 `agentcd-mcp`。每个目录都有 `SKILL.md` 和 `agents/openai.yaml`。按需将整个目录放进 Agent 客户端的技能目录。使用时仍需 `agentctl` 或已连接的 AgentCD MCP。
- 源码包另含编译脚本、测试、Demo 环境和文档站源文件。离线服务包不提供 Kind 节点、Ingress 控制器、业务镜像或其余测试镜像。要从头运行完整演示，使用源码目录和 [README](../../README.zh-CN.md) 中的依赖。
- `make demo-agent` 提供空的 `shop/catalog` 和 `shop/shipping`。管理员可参考[应用声明](../../examples/applications/)登记目标。演示入口、可变镜像标签和模拟业务值仅供本地验收。

## 校验和加载

构建完整交付物需要 Node.js 20 及以上版本、npm 和 Python 3.9 及以上版本，用于生成并校验中英文站点。`make package-all` 在 `dist/` 中单独输出静态站点压缩包、带版本号的两套工具定义和 OpenAPI 文件。如果拿到了全部发行文件，可在同一目录运行 `sha256sum -c agentcd-1.2.3-SHA256SUMS`。只获取单个包时使用对应的 `.sha256` 文件。

以下为 Linux ARM64 离线包的示例。AMD64 主机把文件名中的 `arm64` 改为 `amd64`。外层校验文件应通过可信渠道取得，摘要校验用于发现损坏。进入解压目录后执行内层校验，`images/image.txt` 是镜像包内的准确标签。

```bash
bundle=agentcd-1.2.3-linux-arm64
sha256sum -c "$bundle.tar.gz.sha256"
tar -xzf "$bundle.tar.gz"
cd "$bundle"
sha256sum -c SHA256SUMS --quiet
export PATH="$PWD/bin:$PATH"
agentctl version
gzip -dc images/agentcd.tar.gz | docker load
export AGENTCD_IMAGE="$(cat images/image.txt)"
```

加载到构建机的 Docker 后还要让目标节点能取得镜像。对已有本地 Kind，可以用 `kind load docker-image "$AGENTCD_IMAGE" --name "$KIND_CLUSTER"`，其中 `KIND_CLUSTER` 是不含上下文前缀的名称。对自管仓库，管理员负责导入镜像、指定集群可拉取的完整引用及拉取凭据。`make image` 构建的默认本地标签是 `agentcd:1.2.3`，部署策略为 `IfNotPresent`。

## 安装到已有集群

使用有权限创建 CRD、RBAC、命名空间、工作负载和 TLS Secret 的安装身份。先确认当前上下文属于目标集群。安装身份还需能读取管理命名空间的 Lease、Pod 和 EndpointSlice。每个集群选择稳定、互不相同的 `AGENTCD_CLUSTER_ID`。服务默认使用 `agentcd` 命名空间和 `agentcd.agentcd.svc:443` 的 ClusterIP 服务。证书 SAN 必须同时包含 `agentcd.agentcd.svc` 和调用方实际访问的 DNS 名称或 IP。以下路径是占位示例。

```bash
kubectl config current-context
export AGENTCD_CLUSTER_ID=shop-staging
export AGENTCD_TLS_CERT=/etc/agentcd/tls.crt
export AGENTCD_TLS_KEY=/etc/agentcd/tls.key
bash deploy/install.sh
kubectl -n agentcd get deployment,service,pod
kubectl -n agentcd get releasetargets,workflowruns,resourcebindings
```

脚本先建立 [十二类 CRD](../../deploy/crds.yaml)，等待生效，应用 [服务身份与权限](../../deploy/rbac.yaml)，再安装 [双副本服务和中断预算](../../deploy/server.yaml)。若已有 `agentcd/agentcd-tls`，可同时省略两个 TLS 变量。同一批副本使用相同的叶证书，换证应按[证书轮换](resilience.md#证书轮换)安排停机。Demo 自动生成本地自签名证书，有效期 7 天，只用于隔离环境。

| 配置 | 默认值 | 用途 |
|---|---|---|
| `AGENTCD_IMAGE` | 安装时必填 | 节点可取得的服务镜像 |
| `AGENTCD_CLUSTER_ID` | 安装时必填 | 区分客户端记录和身份查询中的集群 |
| `AGENTCD_RETENTION` | `720h` | 新请求去重窗口，使用整数和 h、m 或 s |
| `AGENTCD_MAINTENANCE_INTERVAL` | `1h` | 历史与制品清理间隔，整数秒、分或小时，最少 5 秒 |
| `AGENTCD_EVENT_WEBHOOK` | `0` | 设为 `1` 时读取旧版 `agentcd-event-webhook` Secret 中的 `destination.json`。目标白名单必填。重试上限、隔离、重放和迁移见[投递处置](autonomy.md#webhook-失败与恢复) |
| `AGENTCD_NOTIFICATION_SECRETS` | `0` | 设为 `1` 时在控制面命名空间绑定可选的 `agentcd-notification-secrets` Role（仅 `agentcd` 命名空间内 `get` Secret），供 `NotificationPolicy` 动态解析凭据 |
| `AGENTCD_NOTIFICATION_SECRETS_DIR` | 空 | 传入 `-notification-secrets-dir`，通过 `os.OpenRoot` 从只读挂载目录解析通知凭据，无需授予 Kubernetes Secrets 读权限 |
| `AGENTCD_NOTIFICATION_ALLOWED_HOSTS` | 空 | 传入 `-notification-allowed-hosts`（逗号分隔的精确域名或 `.后缀`），在内置 SSRF 防护下允许私有 CA 飞书网关或约束 Webhook 出站域名 |
| `AGENTCD_HUMAN_PREFIXES` | 空 | 传入 `-human-prefixes`（逗号分隔的 TokenReview 用户名前缀，如 `oidc:`）识别可信人类操作员供 `approval.requireHuman: true` 使用；`system:serviceaccount:*` 永久排除 |
| `AGENTCD_HUMAN_GROUPS` | 空 | 传入 `-human-groups`（逗号分隔的 TokenReview 用户组，如 `sre-humans`）识别可信人类操作员；`system:serviceaccounts*` 组永久排除 |
| `AGENTCD_JOB_TTL` | `86400` | 模板 Job 结束后的保留秒数，0 关闭自动 TTL |
| `AGENTCD_REGISTRY` | `0` | 设为 `1` 时从 `agentcd-registry` Secret 读取 `sources.json`，供标签轮询和[回退制品检查](autonomy.md#验证可回退性)使用。`verifyOnly` 来源不扫描标签 |
| `agentcd-otel`、`agentcd-otel-tls` | 可选 | 分别提供标准 `OTEL_*` 环境变量与 `/otel-tls` 证书 |
| `-audience` | `agentcd` | 服务端 TokenReview 受众 |
| `-poll` | `500ms` | 活跃目标协调间隔，最小 50ms |
| `-namespace` | `agentcd` | 服务状态所在命名空间。更改时需同步调整清单和绑定 |

### 平台遥测和仓库来源

[可观测性配置](observability.md)说明如何接入 OTLP Collector，以及如何区分领导权、恢复、API Server 耗时和通知积压。[制品与接管](onboarding.md)包含仓库凭据、CI 和运维身份分离的示例。声明式 [`NotificationPolicy`](maintenance.md#通知策略与飞书投递) 参见 [production-feishu.yaml](../../examples/notifications/production-feishu.yaml)。静态 Secret 在控制器启动时加载；`NotificationPolicy` 凭据严格限定在 `agentcd` 控制面命名空间按需解析并缓存 30 秒（切勿在业务命名空间授予 AgentCD Secret 权限）。静态 Secret 变更后请滚动重启并重新核对 Lease 与接收端。重新安装时保留已启用的 OTLP、通知、[事件 Webhook](maintenance.md#webhook-投递) 和镜像仓库选项。普通事件和事故分别投递。

## 为一个应用授权

安装服务本身不会授予任何应用操作。由管理员逐个接入业务命名空间。按 [示例策略](../../examples/shop/access.yaml) 分别配置三层权限。

1. 在业务命名空间中，用 RoleBinding 将 `agentcd-application` 绑定到管理命名空间的 `agentcd` 服务身份。它可操作该命名空间内的受支持资源，并查询资源状态、Pod 和后端端点。其权限包括回退新建对象所需的删除权限。可按业务需要裁剪。这个角色没有读取 Secret 的权限。管理命名空间中的状态角色可按条件回收过期记录。版本化配置清理还需在业务命名空间单独绑定 `agentcd-config-retention`，详见[回收前提](maintenance.md#配置和资源绑定)。
2. 给外部 Agent 独立的 ServiceAccount。在管理命名空间写入 `ReleasePolicy`，匹配 TokenReview 得到的用户名、命名空间、应用、动作、资源名、镜像、Ingress 域名和副本上限。匹配规则按允许列表生效。没有匹配规则时拒绝。工作负载日志和诊断事件不在该角色的读取范围。多条规则可以同时授权，应检查是否存在覆盖更宽的规则。
3. 如需运行检查或迁移，为 Job 单独设立身份。在同一条规则的 `jobs` 中登记模板名、用途、固定摘要镜像、解释器、脚本与服务账户。外部 Agent 只能提交获准的模板名。生产策略应收窄到所需动作、模板和资源。

完整订单示例还需要可用的业务镜像、订单凭据 Secret 和入口控制器。`make demo` 会准备好这些前提。仅应用 `access.yaml` 可以验证客户端身份和策略，但不会部署订单应用。

```bash
kubectl apply -f examples/shop/access.yaml
umask 077
mkdir -p "$HOME/.agentcd"
export AGENTCD_TOKEN_FILE="$HOME/.agentcd/shop.token"
kubectl -n shop create token orders-agent --audience=agentcd --duration=2h > "$AGENTCD_TOKEN_FILE"
export AGENTCD_CA=/etc/agentcd/ca.crt
export AGENTCD_SERVER=https://agentcd.agentcd.svc
agentctl identity get
agentctl run list --namespace shop --app orders
```

上例服务名适用于能解析集群 DNS 的调用方。集群外可在另一个终端执行 `kubectl -n agentcd port-forward service/agentcd 8443:443`。证书覆盖 `localhost` 时将地址设为 `https://localhost:8443`。调用方信任对应的 CA。避免关闭证书验证。生产客户端宜挂载由平台自动轮换的受众令牌，或由有权的签发方刷新令牌文件。`agentctl` 每次请求都会重新读取。

### 为模板配置集群访问

普通模板不会挂载令牌。确有需要时由管理员配置 `direct: true`、精确匹配的 `boundTarget`、专用服务账户和最小权限。示例 [RBAC](../../examples/shop/direct-access.yaml) 只开放 `shop/orders` Deployment 的 `get`，[检查命令](../../examples/shop/direct-check.sh) 由管理员放入已登记模板。直接访问和迁移完成后仍需额外核实结果。

策略中的模板、应用参数、非敏感配置、请求 ID 和证据引用可能出现在自定义资源中。请用独立的 Secret 管理凭据，不要将令牌等敏感值写入这些字段、业务日志或任务输出。详见[已登记的任务模板](workflows.md#已登记的任务模板)。

## 主备切换和维护

默认 Deployment 使用两个副本，按 `RollingUpdate` 策略滚动更新。

- **从 1.2.2、1.2.1、1.2.0、1.1.6、1.1.5、1.1.4、1.1.3、1.1.2 或 1.1.1 升级**时，先加载 1.2.3 镜像并更新 `AGENTCD_IMAGE`。保留原集群 ID、管理命名空间和已启用的选项（启用人类把关的[有状态交付](stateful.md)时按需设置 `AGENTCD_HUMAN_PREFIXES` / `AGENTCD_HUMAN_GROUPS`），使用新版发行包重新运行 `bash deploy/install.sh`。脚本先应用十二类 CRD（含新增 `ManifestBundle`）和最新 RBAC，再滚动升级控制器。等两个副本都升级完成后，更新 `agentctl` 并重启 MCP 会话。`management-v3` 备份格式向下兼容旧版十一类 `management-v3` 与 `management-v2` 快照。
- **启用有状态交付、`ManifestBundle`、HPA/KEDA 或预授权环境**前，先应用 1.2.3 的 CRD 与 RBAC，按需绑定可选角色（`agentcd-autoscaling`、`agentcd-bundle-retirement` 或自定义收窄的清单包角色），并在配置 `approval.requireHuman: true` 前设置 `-human-prefixes` / `-human-groups`。详见[有状态交付与清单包](stateful.md)。
- **启用闲置槽位延迟缩容**前，先应用 1.1.6 及以上 CRD 并滚动升级两个控制器副本，再在 `DeliveryApplication` 中声明 `spec.idleSlot`。确保发布主体在两个 Deployment 槽位上均拥有 `scale` 与 `ready` 权限，以支持冷回退时先将旧槽扩容就绪再切流。
- **按需开放重新确认基线的权限**。在目标的 `ReleasePolicy` 中单独授予 `rebaseline`。已有授权和接管记录继续有效，无需重新接管。参阅[重新确认基线](onboarding.md#重新确认已接管应用的基线)。
- **[与初始化容器共享制品版本](onboarding.md#与初始化容器共享制品版本)**。1.1.2 的 CRD 不包含 `initContainer` 字段。升级到 1.1.3 或更高版本后，在 `DeliveryApplication.spec.rebaseline` 中同时指定 `versionEnv` 和 `initContainer`。重新读取应用声明，确认 Kubernetes 保留了初始化容器名，再预览基线变更。
- **使用[确认模板变更](onboarding.md#确认已接管应用的模板变更)** 时，先应用配套 CRD，再升级两个控制器副本和 CLI，重启 MCP 会话。1.1.3 不含 `spec.templateReconciliation`。回读应用声明确认字段已保留，并检查 `agentctl schema app_reconcile_template`。需要为原 Deployment 显式授予 `reconcileTemplate` 权限，已有授权不会自动开启此操作。控制器默认无权读取工作负载 Secret。需要遥测挂载时，只在工作负载命名空间授予[对指定 Secret 的 `get` 权限](onboarding.md#授予操作权限)。
- **使用 [exec 探针](onboarding.md#审核-exec-启动探针)** 时，先升级到 1.1.5。1.1.4 的 CRD 和程序不支持探针摘要。为新版控制器镜像使用新标签，预览前回读应用声明，确认 Kubernetes 保留了 `spec.templateReconciliation.execStartupProbe.digest`。无需为控制器授予 `pods/exec` 权限。
- **从 1.1.0 升级**时沿用以上步骤。若沿用了 checkout 钩子示例，需在对应规则的 `resources.Secret` 中列出 `checkout-hook-creds`。
- **从 1.0.0 升级**时先应用 1.2.3 的 CRD 和 RBAC，再滚动更新控制器。安装脚本按此顺序执行。恢复时仍可读取 `management-v2` 快照。
- `/healthz` 是进程存活检查。`/readyz` 还核对备用副本能否到达主副本。`/leaderz` 仅在当前主副本完成恢复后返回成功。检查 `kubectl -n agentcd get deployment,pod,lease` 和 `agentctl identity get`。滚动替换期间若未收到回执，先以原 ID 查询。外部 Agent 的接管租约和发布保护期限继续计时。
- `agentcd backup`、`verify-backup` 和 `restore` 用于同一集群的管理数据冷备份。不能恢复业务资源、密钥、RBAC 和外部副作用。全量备份由集群维护方负责。详见[备份、恢复及核对步骤](resilience.md#管理数据冷备份)。
- 请求记录在启动和每小时检查，清理前先持久化截止线。保留活动和结果未决的任务所需请求。历史工作流、计划版本、已送达的事故通知和可回收绑定按[保留策略](maintenance.md#保留策略)清理。版本化 ConfigMap 默认保留。监控 `retention status`、Kubernetes 存储和 [OTLP 指标](observability.md)。业务需要长时间保留日志时使用集群本身的日志方案。

### 生产应用检查

- 应用策略归管理员所有。按[制品与审批手册](autonomy.md)配置 `artifactPolicy`、`approval` 和独立身份。仅监测时可先用 `monitor` 检查历史版本。启用 `enforce` 前确保稳定及回退所需镜像已固定为摘要、仓库可读，且保留版本化配置。
- 针对投递失败，先查看 `events.policy.dead` / `events.policy.oldest` 和 `events.webhook.dead` / `events.webhook.oldest`，再用 `agentctl notification preview NAMESPACE/APP`、`agentctl notification status NAMESPACE/APP`（旧版 Webhook 用 `agentctl webhook status NAMESPACE/APP`）检查普通事件，加 `--lane incident` 检查事故。死信直到成功重投才移除，应给积压和存储设告警。接收端须按原 ID 去重。
- 变更窗口、审批或认领到期都不会暂停原有门禁和保护计时。紧急恢复要提前给值班身份授予对应的接管、资源与回退权限，并演练从无预拉镜像的工作节点恢复。

### 启用渐进式发布

为每个目标登记 `DeliveryApplication` 和相应的 `ReleasePolicy`。蓝绿使用正式 Service 和预览 Service。百分比灰度还要求 Gateway API v1、可编程 Gateway 和支持对应规则的控制器。按实际应用限定允许的 HTTPRoute、Service、Gateway、域名、权重和来源。首次发布和接管现有资源的流程分别见[应用管理](applications.md)和[已有应用接管](onboarding.md)。

在新环境中用 `agentctl app inspect NAMESPACE/APP` 核对发现结果，再以 `agentctl release plan NAMESPACE/APP --release-version VERSION` 查看变更。按[渐进式发布](progressive-delivery.md)为外部 Agent 准备独立的观测工具和最小读取权限。不要向控制器挂载观测查询凭据。可限制控制器的网络出口，保留集群 API、副本互转和所需的 OCI、Webhook、OTLP 出站连接。

## 熔断告警和处置

保护时间配置见[应用发布指南](applications.md#执行保护和失联恢复)。在配置 `onDecisionTimeout` 或 `onBreach` 为 `rollback` 前，为发布主体授予计划需要的恢复权限。也可选择 `pause`，并安排有权接管和回退的值班身份。保持节点时钟同步。处置还需要协调、在途写入确认、固定等待和恢复时间。

控制器持久化 `release.incident` 及对应的 `release.circuit_opened` 事件。`IncidentNotification.status.event` 记录 Kubernetes Warning 的独立回执。启用事件 Webhook 后，在事故通道检查熔断、恢复锁和恢复失败的投递进度。通知失败不会延迟处置。

```bash
kubectl -n agentcd get incidentnotifications
kubectl -n agentcd get incidentnotification "$run" -o jsonpath='{.status}'
kubectl -n agentcd get events --field-selector reason=ReleaseCircuitOpened --watch
agentctl run context "$run" | jq '{finished,runState,blockingOperations,issues,release,actions}'
agentctl run context "$run" --cursor "$cursor" --until action --wait-seconds 20
agentctl notification status shop/catalog --lane incident
agentctl webhook status shop/catalog --lane incident
```

`run` 取自事件关联的任务，`cursor` 沿用最近一次 `run_context` 或 `run_watch` 的结果。Webhook 查询使用实际目标并要求 `delivery` 权限。排障流程见[熔断通知](resilience.md#熔断通知)。

## 常见处理路径

| 现象 | 先检查 | 处置 |
|---|---|---|
| 首次请求超时 | `agentctl request get --view unresolved`、`--view recent` 或 `agentctl request local`，再按 ID 查询 | 等待恢复或以原 ID、原正文重试 |
| `DECISION_TIMEOUT` | `release.protection` 和 `release.incident.action` | 检查是否已在自动恢复。若按策略暂停，获授权后接管并核对现场、回退 |
| 外部观测不可用 | 核对外部平台、当前版本和 `decisionDeadline` | 在外部恢复查询或按授权回退。到期按配置执行，禁止以就绪状态代替业务判断 |
| 401 或 403 | 令牌有效期、受众、身份、ReleasePolicy、命名空间 RoleBinding | 分别核查 Agent 和执行身份，按需调整最小授权 |
| `Draining` 长时间不变 | `blockingOperations`、Job UID、Pod 状态、`cancelRequested` 和 `stopped` | 等待旧动作终止。租约失效且存在未知效果时按[未决操作说明](workflows.md)登记接替人并核实回执 |
| `RESOURCE_DRIFT` 或 `UID_CHANGED` | `agentctl target get`、实际对象与 `run.steps[].change` | 先查明人工改动、其他控制器或同名重建。确认归属后再接管处置 |
| `OWNERSHIP_CONFLICT` | `kubectl -n agentcd get resourcebindings` 及双方当前任务 | 不自动转移资源。管理员确认旧目标静止、对象身份和迁移方案后再处理 |
| 日志不可用 | Job、Pod 与日志轮转情况 | 使用留存的结构化结果、退出码和外部日志。结果未知时不要按失败重跑 |
| 回退失败 | `run.rollback.cursor` 和失败的 `undoOf` | 核对已恢复项、当前值和权限。当前任务仍是目标最新任务时，可处理冲突后用新请求 ID 继续回退 |

服务日志可用 `kubectl -n agentcd logs deploy/agentcd --tail=100` 查看。需要停止服务时，先处置活动任务和独立 Job，再缩容服务。停止服务不会停止 Kubernetes 已受理的 Job 或 Deployment。不要将删除 CRD 作为常规卸载或升级手段。清理一次性 Demo 时只使用 `make demo` 输出的专属 Kind 删除命令。
