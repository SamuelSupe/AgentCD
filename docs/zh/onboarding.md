# 制品自动接入与已有应用接管

制品登记只让一个版本可供选择。接管只记录当前线上基线。真正部署仍须经过 `release plan`、`release submit`、外部决策和资源核验。接管正在执行的任务使用 `run control`，与本页的应用归属登记分开。

若应用设置了 `artifactPolicy.mode=enforce`，还需校验固定摘要和仓库可用性。若配置 `approval`，接管前按[变更审批流程](autonomy.md#从预览到执行)核实所需的理由、证据、独立投票及窗口。接管提案选择 `mode=adopt` 并附带线上 `releaseVersion` 与本次预览摘要。

## 先选入口

| 当前情况 | 下一步 |
|---|---|
| 管理员已在 `versions` 声明版本 | `agentctl artifact list NAMESPACE/APP` 核对版本即可 |
| 仓库持续推送版本标签 | 配置 `artifactSource` 与控制器的仓库来源，主副本按间隔拉取并固定摘要 |
| CI 能提供构建产出的精确摘要 | 配置 `artifactSource`，由 CI 身份调用 `artifact register`。可单独使用，无需启用轮询 |
| 已有线上 Deployment 和 Service，尚无稳定版本记录 | 先发现资源和当前镜像，再执行 `app adopt --mode preview` 和 `app adopt --mode apply` |
| 已接管应用在外部完成了紧急升级，已独立核实新制品 | [重新确认已接管应用的基线](#重新确认已接管应用的基线) |
| 已接管的加载器应用每次发布需更新字面量版本变量（或共享 initContainer 制品版本） | [原生托管已声明的制品版本](#原生托管已声明的制品版本) |
| 已在外部新增启动探针、遥测挂载或受限非拓扑模板变更 | [确认已接管应用的模板变更](#确认已接管应用的模板变更) |
| 已有稳定版本、执行中的发布或恢复锁 | 先查当前应用与运行记录，不重复认领 |

## 管理员配置

为目标命名空间准备[工作负载访问权限](operations.md#为一个应用授权)、调用方身份。在 `agentcd` 命名空间声明 `DeliveryApplication` 与 `ReleasePolicy`。参考[单端口接管示例](../../examples/onboarding/shipping.yaml)。它把现有 `shop/shipping` Deployment 作为第一个槽，第二个槽预留 `shipping-green`。名称和原标签无需重命名为蓝绿格式。`port=8080` 对应容器，`servicePort=80` 对应 Service。省略 `servicePort` 时与容器端口相同。若线上是多端口工作负载并挂载多个 ClusterIP 或已有 `LoadBalancer` Service，参考[多端口 LoadBalancer 接管示例](../../examples/onboarding/rgnix.yaml)。

在这个单端口示例中，若声明的业务容器将 TCP 端口 8080 命名为 `web`，已有 Service 就可以使用 `targetPort: web`。切流时 AgentCD 会保留这个名称，并核对目标容器的端口映射。仅 Sidecar 存在同名端口无法通过核验。

示例需替换仓库、身份、拓扑、当前镜像和变更上限。它与演示应用同名，请单独使用。外部 Agent 应在独立观测平台确认现有版本和候选版本的流量归属。控制器只需应用资源权限，无需接入该平台。

```yaml
artifactSource:
  repository: registry.example.org/shop/shipping
  tagPattern: "v[0-9]+"
  replicas: 2
```

`repository` 包含明确的 Registry 主机和仓库路径，可在主机后写端口。`tagPattern` 是 Go 正则表达式，对完整标签匹配。版本名首位是字母或数字，只能含字母、数字、点、下划线和短横线，最多 63 个字符。静态版本与动态版本可以并用。有来源时可以省略 `versions`。如果原 Deployment 使用标签，建议把当前镜像引用精确声明为静态基线，并用过滤规则排除该旧标签。后台不会把已有 Deployment 的标签改成摘要。

按版本生成配置时，可在来源中同时加入以下字段。所有版本须使用相同的配置管理方式。每个展开后的 ConfigMap 名称必须唯一、符合 DNS 标签规则，并获准写入。`config` 仅放非敏感数据，凭证使用应用已有的 Secret 引用。

```yaml
configMap: shipping-{version}
config:
  APP_CONFIG: shipping-{version}
expectedConfig: shipping-{version}
```

`{version}` 会在配置名、配置值和预期配置标识中替换。静态声明最多 1024 个。动态登记单独按[保留策略](maintenance.md#保留策略)轮换，默认保留 256 个活跃版本。过滤规则或模板改变后，原登记可能短暂计入 `inactivePins`，清理时未被保护的条目进入归档。已归档的版本不会被轮询再次激活。需要重用时，先核对 `archive list --category pins`，再由 CI 显式登记原摘要，展开后的制品指纹也必须一致。

### 让主副本自动读取镜像仓库

把目标和仓库写入[来源文件](../../examples/onboarding/sources.json)。轮询仓库必须与应用声明完全一致。单文件支持 1 至 1024 条来源，同一目标及仓库组合只能出现一次。一个目标最多一条轮询来源，其余不同仓库可配置 `verifyOnly: true` 供[制品可用性检查](autonomy.md#验证可回退性)。轮询间隔为 5 至 86400 秒。同一目标的扫描不会重叠。主副本最多同时扫描 4 个目标，所有目标合计最多 4 个在途仓库请求。单轮预算 45 秒，前 40 秒用于读取来源、标签和清单，给登记操作预留 5 秒。单次仓库请求最多 8 秒。

控制器对原始清单字节计算 SHA-256，支持 OCI 镜像及索引、Docker v2 镜像及清单列表。首次核验成功且仓库返回的强 `ETag` 与该摘要完全一致时，后续访问同一标签会带上 [`If-None-Match`](https://www.rfc-editor.org/rfc/rfc9110.html#section-13.1.2)。轮到该批次时仍会向仓库确认标签。只有收到相符的 `304` 才复用已核验摘要，`200` 响应始终重新校验正文。没有合适的 `ETag` 就继续完整下载。校验信息只保存在主进程内存中，重启后重新核验。仓库接口见 [OCI Distribution 规范](https://github.com/opencontainers/distribution-spec/blob/main/spec.md)。

默认使用 HTTPS。私有仓库可在对应来源中填写 `username` 和 `password`，或单独填写 `bearerToken`。私有 CA 可将 `caFile` 设为 `/registry/ca.crt`，并将 CA 文件与 `sources.json` 放进同一个 Secret；若私有仓库需要同时信任系统根证书（例如重定向到公网对象存储），可再设 `useSystemRoots: true`。来源由管理员预先绑定，客户端不能传入任意仓库 URL。仅隔离测试可用 `plainHTTP: true`，此时不能配置凭证、CA 或 `useSystemRoots`。当仓库返回 `401` 与 `WWW-Authenticate: Bearer` 时（且未设置静态 `bearerToken`），控制器会自动向同源 `realm` 或管理员显式声明的 `authHosts`（精确域名或 `.后缀`）交换 pull-only 短期令牌并在内存中缓存去重。需要跟随对象存储/CDN 重定向（`301`/`302`/`303`/`307`/`308`）拉取清单或层时，由管理员在对应来源显式配置 `redirectHosts`（最多 3 跳，禁止 HTTPS 降级，跳转时自动剥离 `Authorization` 等认证头）。跨主机令牌交换与重定向连接均在拨号前执行 SSRF 出站 IP 校验，拦截回环、链路本地、云元数据及控制面地址。需要动态外部登录流程时，仍可由有权限的 CI 直接登记摘要。

```bash
# 在首次安装时创建命名空间，已有命名空间可直接使用。
kubectl create namespace agentcd --dry-run=client -o yaml | kubectl apply -f -
kubectl -n agentcd create secret generic agentcd-registry \
  --from-file=sources.json=examples/onboarding/sources.json \
  --dry-run=client -o yaml | kubectl apply --server-side -f -
# 保留当前集群的镜像、集群 ID、TLS 和其他已启用的开关。
AGENTCD_REGISTRY=1 bash deploy/install.sh
kubectl apply -f examples/onboarding/shipping.yaml
```

安装参数和 TLS 见[安装手册](operations.md)。Secret 内容变更需要滚动重启。每次安装保留 `AGENTCD_REGISTRY=1`。直接运行服务时可指定 `-registry-config=/registry/sources.json`。Registry 的只读凭据不授予节点拉取权限，私有镜像仍由业务命名空间的 ServiceAccount、imagePullSecrets 或节点凭据提供。

### 从 CI 登记

CI 需要 `read`、`register` 和镜像范围授权。`registry.example.org/shop/shipping@sha256:*` 仅匹配该精确仓库中的 SHA-256 摘要。应用发布人单独获得 `release`、工作负载和回退权限。登记权限不会授予发布或接管权限。后台轮询由管理员声明授权，后续发布仍检查调用方的 ReleasePolicy。

```bash
# IMAGE_DIGEST 来自已验证的构建结果，含 sha256: 前缀。
work=$(mktemp -d)
jq -n --arg version "$VERSION" --arg image "registry.example.org/shop/shipping@$IMAGE_DIGEST" \
  '{target:{namespace:"shop",app:"shipping"},releaseVersion:$version,image:$image}' \
  > "$work/artifact.json"
agentctl artifact register -f "$work/artifact.json"
agentctl artifact list shop/shipping
```

也可直接使用 `agentctl artifact register shop/shipping --release-version "$VERSION" --image "registry.example.org/shop/shipping@$IMAGE_DIGEST"`，两种方式选一种。这里的 `VERSION` 是应用制品版本。

CI 登记信任有登记权限的构建方提供的摘要，不下载该镜像，也不验证签名或产地。写入有独立的请求回执和已完成的审计任务。可在其他版本等待审批时登记，原任务的版本、控制代次和截止时间保持不变。收到相同版本且内容一致时可幂等成功。不同内容返回 `ARTIFACT_CONFLICT`。响应丢失先用 `request local` 和 `request get` 查原 ID，重试保留原请求体和 ID。

`artifact list` 按版本字符串排序，`next` 传给 `--after`。`origin` 为 `declaration`、`registry` 或 `ci`。`sync` 是当前主进程最近一次轮询的状态，切主后首轮完成前可能为空。检查 `matched`、`scanned`、`more`、`added`、`rejected`、`checkedAt` 和 `error`。`SOURCE_UNAVAILABLE` 先核对目标与仓库，`LIST_FAILED` 核对端点、认证和过滤范围，`MANIFEST_REJECTED` 检查清单与摘要，`REGISTRATION_REJECTED` 检查标签重指、模板冲突、应用模式及容量。单个标签失败不会覆盖原有登记或阻止同批其他合法版本入库。网络恢复后按下一轮重试。

仓库每轮最多列 50 页。累计至少 4096 个匹配标签且仍有下一页时分段，每轮最多核验 256 份清单。`matched` 是当前分段的匹配数，`scanned` 是这一轮已核验或已判定失败的数量。`more=true` 表示仍有标签或分页待处理。扫描位置保存在主进程内存，切主后可从头核验，已有相同指纹和归档记录不会产生重复登记事件。

`SYNC_TIMEOUT` 表示扫描未完成。此时 `matched` 是已列出的匹配标签数，`added` 可能大于零，未检查的标签不计为 `rejected`。同一主进程下一轮优先检查本轮中断的位置。失去主角色会取消本轮工作，持久化结果以重新查询的目录为准。反复超时时，先检查仓库延迟，再考虑收窄 `tagPattern`。

目录分页可复用已验证的摘要和排序结果。每次查询仍重新鉴权并读取应用和目标。应用声明、目标 UID 或资源版本变化都会使旧结果失效。重复同步只有在相同输入已通过校验、持久化状态未变且没有活动任务时才能直接返回。

## 接管步骤

1. 管理员声明现有资源名称、两个槽位、正式 Service、容器名、端口和版本来源。停止其他交付系统对这些资源的并行写入。应用需要处于 `active`，没有发布历史、活动任务或恢复锁。
2. 执行方需要 `read`、`adopt` 和对应资源、镜像、配置、网关及副本数的授权。`app inspect --view permissions` 的 `canAdoptPlan` 是初筛，`app adopt --mode preview` 会再次核对现场和资源授权。
3. 先查现场。`adoptionCandidates` 只列出有权查看的已声明槽位，包含容器镜像、UID、副本数、就绪状态和镜像与副本匹配的候选版本。`matchingVersions` 为空时先补登记，不能凭相近标签猜测。

```bash
agentctl app inspect shop/shipping
agentctl artifact list shop/shipping
work=$(mktemp -d)
agentctl app adopt shop/shipping --mode preview --release-version v1 > "$work/preview.json"
jq '{allowed,stable,previewDigest}' "$work/preview.json"
```

4. 核对槽位、镜像、配置、资源 UID 和指纹。若当前版本唯一，可以省略 `--release-version`。预览不会创建绑定。多个等价版本需指定准确的线上版本。已有独立的部署审批时，请另行确认接管范围。
5. 确认接管后使用该次预览摘要提交。成功记录 `release.result=Adopted`，不重建 Pod，不改写原 Deployment、Service 或 HTTPRoute，也不切流。

```bash
jq -e 'select(.allowed) | {target,mode:"apply",releaseVersion:.stable.version,previewDigest,reason:"Verified current shipping baseline"}' \
  "$work/preview.json" > "$work/adopt.json" &&
  agentctl app adopt -f "$work/adopt.json"
agentctl app inspect shop/shipping --view live
agentctl release history shop/shipping
```

若已经从同一次预览核实了版本与摘要，也可用 `agentctl app adopt shop/shipping --mode apply --release-version v1 --preview-digest "$DIGEST" --reason "$REASON"` 提交。文件和命令行参数中的目标必须一致。

6. 确认 `stableVerified=true`。若[与初始化容器共享制品版本](#与初始化容器共享制品版本)，可开启[原生托管制品版本发布](#原生托管已声明的制品版本)（`spec.rebaseline.managed: true`），或保持默认（`managed: false`）在外部同步更新两处版本并核验后重新确认基线。普通发布须为下一版本独立执行 `release plan` 和 `release submit`。首次创建另一槽时从已核实的原 Pod 模板复制探针、资源、环境以及 Sidecar 容器，仅更新声明的目标容器镜像、端口和受管配置引用，去掉会匹配原 Deployment 或正式 Service 的选择标签，再写入受管标签。若新标签仍与原选择器重叠，拒绝接管。切流与回退时，对已有 ClusterIP 和 `LoadBalancer` Service 仅原地更新 `spec.selector`，完整保留 `type`、`clusterIP`、`nodePort`、`loadBalancerClass`、`externalTrafficPolicy`、`allocateLoadBalancerNodePorts` 及云厂商注解。多 Service 蓝绿在回退时按逆序补偿已切换的每个 Service，并恢复接管前的原选择器。接管本身没有可逆的前一个发布。

### 多端口与 LoadBalancer 蓝绿接管

蓝绿应用可用 `spec.ports`（1 至 8 个命名 TCP 端口，含 `name`、`port`、`containerPort` 与可选 `targetPortName`）替代单个 `port`/`servicePort`，并用 `spec.services`（1 至 8 项，按端口名引用子集）替代单个 `service`。参见 [rgnix.yaml](../../examples/onboarding/rgnix.yaml)。

- **仅接管已有 LoadBalancer Service**。AgentCD 可接管带选择器的已有 `ClusterIP` 或 `LoadBalancer` Service（不接受 `NodePort`、`ExternalName`、Headless 或无选择器 Service），绝不会新建 `LoadBalancer`。若线上 `LoadBalancer` 端口与声明不一致，直接报 `RESOURCE_DRIFT` 而不会改写云端端口配置。
- **`externalTrafficPolicy: Local` 节点覆盖校验**。若被接管的 Service 启用了 `externalTrafficPolicy: Local`，`release_plan` 会输出 `LOCAL_TRAFFIC_POLICY` 提示，切流前核验候选槽就绪节点相对当前活跃槽节点的覆盖关系。可通过 `services[].localTrafficMode` 按 Service 配置策略：
  - `requireOverlap`（默认）：候选就绪 Pod 所在节点与当前活跃槽至少有 1 个重叠节点，否则报 `LOCAL_NODE_COVERAGE`。
  - `preserveNodes`：候选就绪 Pod 必须覆盖当前所有承接流量的节点。
  - `anyNode`：仅校验 `minReady` 本地端点就绪，不要求节点重叠。
- **多 Service 回退补偿**。切换后续 Service 失败，或门禁/钩子触发回退时，控制器把先前已切换的每个 Service 逆序还原到记录的选择器（含接管前原选择器），并核验端点和排空期后再结束恢复。

### 支持范围与拒绝条件

- 目标为无状态 Kubernetes Deployment，恰好一个已声明槽在运行，另一个槽与预览 Service 均不存在。要求完整就绪、未暂停、没有冲突归属。Deployment 选择器须使用 `matchLabels`。拒绝直接挂载 PVC 或 hostPath 的双槽复制。原 Pod 模板中的 Sidecar 容器在克隆到新槽时原样保留。
- 正式入口为带选择器、非 Headless、未开启 `publishNotReadyAddresses` 的 `ClusterIP` 或已有 `LoadBalancer` Service。灰度使用单个单端口 `ClusterIP` Service；蓝绿支持至多 8 个 TCP 端口（`spec.ports`）和至多 8 个 Service（`spec.services`），支持数字或命名 `targetPort`。按 UID 核验每个被选中的 Pod 到 ReplicaSet、Deployment 的归属，包括尚未就绪的 Pod，同时核验就绪 EndpointSlice 后端和端口。单个 ReplicaSet 时按名称过滤查询，滚动更新涉及多个 ReplicaSet 时统一核对。若有其他控制器或手工维护的 EndpointSlice 提供后端，返回 `FOREIGN_BACKEND`。共享后端、端口不匹配或其他控制器拥有的对象需先调整。
- 版本化 ConfigMap 需已存在、不可变且内容匹配。灰度策略需要已被网关接受、仅指向正式 Service 的独占 HTTPRoute。共享路由、额外路径和过滤器不自动接管。
- `PREVIEW_STALE` 要重新核对现场和摘要。`ADOPTION_CONFLICT`、`OWNERSHIP_CONFLICT`、`FOREIGN_BACKEND` 或 `RESOURCE_DRIFT` 先排查原所有者、控制器和拓扑，不要删除旧对象来强行首发。
- 接管提交前中断会清理未确认的占用并重新校验。提交后中断会从管理记录补齐原 UID 的绑定。新建同名对象不会继承原资源身份。接管现场没有跨 Kubernetes 对象的事务锁，接管后仍需校验稳定状态。

## 重新确认已接管应用的基线

当外部紧急升级已完成、所有后端都健康且你决定保留现场版本时，用 `app_rebaseline` 更新 AgentCD 的稳定版本和资源指纹。操作只写管理记录，不重建 Pod、不切流，也不改变 `notify` 巡检策略。首次接管仍用 `app_adopt`。若新增启动探针或只读遥测挂载，请参阅[确认模板变更](#确认已接管应用的模板变更)。若还有其他变更，请参阅[恢复已接管应用的模板](maintenance.md#恢复已接管应用的模板)。

[升级时](operations.md#主备切换和维护)，先应用新版 CRD，再升级控制器和 CLI。在对应目标的 `ReleasePolicy` 中单独授予执行者 `rebaseline`。还需要 `read`、`deploy`、`service`、`endpoints` 和相应的镜像、副本、配置与路由权限。仅有 `adopt` 或 `repair` 无法确认新基线。按需另授 `propose` 和独立评审权限。

### 核对现场和制品

1. 暂停其他写入方。当前稳定版本必须来自接管、重新确认基线或确认模板变更，应用须为 `active`，没有正在执行的发布、未决操作或恢复锁。新版本须已登记。只有原槽位可以运行，Deployment、Service 等对象须保留原 UID、绑定和选择器。每个正式 Service 都要指向相同的一组就绪 Pod。
2. 独立验证每个实际后端的制品。例如，若镜像仅负责下载程序，逐个核对运行中可执行文件的 SHA-256 与可信构建记录。将验收记录或摘要作为 `evidenceRefs` 提交，最多 8 条。AgentCD 核对 Kubernetes 现场并保存引用，不会下载证据或读取容器内的程序。不要填写密钥。
3. 控制器在内存中还原变更前的 Pod 模板，要求原资源指纹完全匹配。默认只接受主容器中一个明确的版本环境变量变化、切换到按摘要固定的镜像，或二者同时变化。仅换镜像时须唯一匹配版本。副本、探针、其他环境变量、配置或路由一并变化都会被拒绝。

默认按旧、新版本名定位唯一的字面量，例如 `BINARY_VERSION` 从 `v1` 变为 `v2`。也可用 `DeliveryApplication.spec.rebaseline.versionEnv` 明确指定变量名。若版本名与制品标识不同，在 `pins` 中声明两个版本的公开映射，值必须唯一，不接受 `valueFrom` 或含 `$` 的值。新制品要登记新版本。

### 与初始化容器共享制品版本

从 1.1.3 起，若初始化容器负责下载程序，主容器负责校验程序，可按名称指定初始化容器。下面的例子让 `fetch` 和主容器 `app` 共用 `ARTIFACT` 变量。只需核对主容器时省略 `initContainer`。

```yaml
spec:
  container: app
  rebaseline:
    initContainer: fetch
    versionEnv: ARTIFACT
    pins:
      v1: build-41
      v2: build-42
```

在版本目录中为 `v1` 和 `v2` 登记相同的主镜像和副本数。若在首次接管前声明初始化容器，接管时需明确指定当前版本（本例为 `--release-version v1`），AgentCD 会核验并记录绑定。已接管的应用也可在第一次确认共享版本前启用此配置。

确认 `v2` 时，原模板两处都必须是 `build-41`，现场两处都必须是 `build-42`。只允许这两处值变化，两个镜像均须保持不变。等外部滚动更新完成后，逐个检查就绪 Pod。

- 指定的初始化容器必须已执行完毕，退出码为 0。常驻的可重启 Sidecar 不能充当这个一次性初始化容器。建议用摘要固定加载镜像。若使用标签，所选 Pod 上初始化容器的运行时镜像 ID 必须非空且一致。
- 两个容器中分别有且仅有一个字面量 `ARTIFACT`。其他容器不能声明这个变量，即使其值保持不变。

审批前应核对 `proposed.initContainer=fetch`，并确认 `differences` 中两处变化的旧值和新值分别一致。

- `spec.template.spec.containers[app].env[ARTIFACT].value`
- `spec.template.spec.initContainers[fetch].env[ARTIFACT].value`

如果原模板两处制品版本不同，按同一个旧值还原后，指纹将无法匹配。请停止确认并[核对已接管的模板](maintenance.md#恢复已接管应用的模板)。仅修改主容器无法建立共享基线。

### 预览、审批与确认

将 `EVIDENCE` 设为本次独立验收记录的引用。预览只读，不传请求 ID。逐项核对版本、差异、资源 UID、后端数量及回退限制。每个 Service 最多展示 32 个 Pod UID，`liveDigest` 覆盖所有后端。

```bash
work=$(mktemp -d)
agentctl app inspect shop/shipping --view live
agentctl app rebaseline shop/shipping --mode preview --release-version v2 \
  --evidence-refs "$EVIDENCE" > "$work/preview.json"
jq '{previous,proposed,differences,backends,evidenceRefs,generation,liveDigest,rollbackAvailable,previewDigest}' "$work/preview.json"
jq -e 'select(.allowed) | {target,mode:"apply",releaseVersion:.proposed.version,
  previewDigest,evidenceRefs,reason:"Verified the v2 binary on all shipping backends"}' \
  "$work/preview.json" > "$work/apply.json"
```

若要求独立或双人[审批](autonomy.md#从预览到执行)，先执行下面的提案步骤。评审者在自己的会话核实证据并投票。原发起者确认 `Approved` 且变更窗口开放后，将 `proposal.approvalDigest` 写入 `apply.json` 的 `approvalDigest` 字段，保留原理由、版本、预览摘要和证据顺序。无需投票时跳过这一步。

```bash
jq '.mode="rebaseline"' "$work/apply.json" > "$work/proposal.json"
agentctl approval request -f "$work/proposal.json"
agentctl approval get shop/shipping
```

确认后检查回执和现场。若丢失响应，用原请求 ID 和原内容重试。授权、目标代数、Pod 身份或资源版本变化后需重新预览并按策略重新审批。拒绝或过期不会改写原基线。Kubernetes 没有跨对象事务，提交后仍应复查。

```bash
agentctl app rebaseline -f "$work/apply.json"
agentctl app inspect shop/shipping --view live
agentctl release history shop/shipping
```

成功时 `deliveryOutcome=Rebaselined`、`driftStatus=Healthy`、`stableVerified=true`。业务结果仍为 `NotEvaluated`。在 `run.release.rebaseline` 查完整预览，在历史记录中查 `from` 和前序发布。旧版本只留作审计，不能直接回退。即使后来修改或删除声明，巡检与回退仍按已记录的版本变量和初始化容器核对实际 Pod。原槽位再次漂移时，控制器会阻止切流回该槽位。

普通发布会沿用原 Pod 模板。为避免新版本误用旧制品，控制器按以下规则检查。

- **共享版本**。默认（`spec.rebaseline.managed: false`）下，已接管的应用只要声明或确认过共享绑定，即使更换主镜像，普通发布仍会沿用原初始化容器，因此返回 `EXTERNAL_PIN_REQUIRED`。可开启[原生托管制品版本发布](#原生托管已声明的制品版本)，或继续显式保留同一绑定，在外部同步更新两处版本，逐个核验后端后再重新确认基线。
- **仅主容器**。在 `managed: false` 下，确认过外部版本变量后，普通发布若复用已知的加载镜像、已核实的外部版本或 `pins` 明确列出的版本，会返回 `EXTERNAL_PIN_REQUIRED`。可改用包含目标程序的独立镜像，开启 `spec.rebaseline.managed: true`，或在外部完成变更并重新核验后再次确认基线。后续正常发布成功后，可从那次发布回退到本次确认的基线。

### 原生托管已声明的制品版本

在已接管的 `DeliveryApplication` 上设置 `spec.rebaseline.managed: true`，即可直接通过标准的 `release_plan` -> `release_submit` -> `run_decide` -> `release_rollback` 流程发布已声明的字面量版本变量，无需每个版本都在外部更新再执行 `app_rebaseline`。省略 `managed` 或设为 `false` 时，保持原有的 `EXTERNAL_PIN_REQUIRED` 行为。

#### 单容器托管制品版本

当主容器自身通过公开字面量环境变量选择运行程序或制品包时，仅声明 `versionEnv`（省略 `initContainer`）：

```yaml
spec:
  container: app
  rebaseline:
    managed: true
    versionEnv: ARTIFACT
    pins:
      v1: build-41
      v2: build-42
      v3: build-43
  versions:
    - {version: v1, image: "registry.example.org/shop/loader@sha256:...", replicas: 2}
    - {version: v2, image: "registry.example.org/shop/loader@sha256:...", replicas: 2}
    - {version: v3, image: "registry.example.org/shop/loader@sha256:...", replicas: 2}
```

#### 共享初始化容器加载器托管制品版本

当一次性初始化容器负责下载制品、主容器使用同一版本标识校验或执行时，同时声明 `initContainer`：

```yaml
spec:
  container: app
  rebaseline:
    managed: true
    initContainer: fetch
    versionEnv: ARTIFACT
    pins:
      v1: build-41
      v2: build-42
      v3: build-43
  versions:
    - {version: v1, image: "registry.example.org/shop/loader@sha256:...", replicas: 2}
    - {version: v2, image: "registry.example.org/shop/loader@sha256:...", replicas: 2}
    - {version: v3, image: "registry.example.org/shop/loader@sha256:...", replicas: 2}
```

省略 `pins` 时，直接以 `versions` 中的版本名作为字面量值。在 `managed: true` 下配置 `pins` 时，`versions` 中每个已声明版本都须映射到唯一、非空的公开字面量（不含 `$`、空白字符或控制字符）。

```bash
# 1. 接管线上 v1 基线（记录 versionEnv、versionPin 与可选 initContainer）。
work=$(mktemp -d)
agentctl app adopt shop/shipping --mode preview --release-version v1 > "$work/adopt-preview.json"
jq -e 'select(.allowed) | {target,mode:"apply",releaseVersion:.stable.version,previewDigest,reason:"Adopt v1 build-41"}' \
  "$work/adopt-preview.json" > "$work/adopt.json" &&
  agentctl app adopt -f "$work/adopt.json"

# 2. 规划 v2，核对 impacts 与审批提案中完整的变更前后制品版本对。
agentctl release plan shop/shipping --release-version v2 > "$work/plan-v2.json"
jq '{allowed,candidate:.release.candidate,deployImpact:(.impacts[] | select(.stepId=="candidate") | {effect,before,after})}' \
  "$work/plan-v2.json"

# 3. 提交发布，核验候选 Pod，在 review100 推进转正，必要时回退。
jq -e 'select(.allowed) | {target,releaseVersion:.release.candidate.version,previewDigest}' \
  "$work/plan-v2.json" > "$work/release-v2.json" &&
  agentctl release submit -f "$work/release-v2.json"
```

- **默认拒绝的 Deployment 原地变更。** 无论首次克隆接管槽位还是后续版本原地更新已有槽位（如 `v3`），AgentCD 仅修改主容器（及共享模式下 `initContainers[initContainer]`）中已声明的字面量 `env[versionEnv].value`。若变量缺失、重复或使用 `valueFrom`，或 `initContainer` 缺失/设置了 `restartPolicy: Always`，或任何其他容器、初始化容器、临时容器也声明了 `versionEnv`，一律以 `ARTIFACT_MISMATCH` 或 `AMBIGUOUS_VERSION` 拒绝。
- **切流前与巡检全量 Pod 核验。** 候选 `ready`、`endpoints`、切流检查（`routingPods`）、门禁复核（`VerifyGate`）、转正确认（`CheckStable`）、冷回退扩容（`idleSlot`）及持续巡检（`ObserveStable`）都会在每个提供服务的 Pod 上核验字面量制品版本；共享模式下还要求 `initContainer` 的 `terminated.exitCode == 0`，使用标签镜像时要求运行时 `imageID` 非空且一致。任一 Pod 不匹配或初始化失败都会阻止切流与转正并报告漂移，且绝不泄露非预期现场值。
- **治理约束与不可变性。** 审批策略（`Proposal` 绑定 `versionEnv`、`initContainer`、`previousVersionPin`、`versionPin` 与 `previewDigest`）、生命周期钩子以及 `execStartupProbe` 审核要求保持完整生效。已确认的绑定不得静默更改 `versionEnv` 或去掉 `initContainer`（`REBASELINE_CONFLICT`），已确认版本不得被重定义为其他制品版本（`ARTIFACT_CHANGED`），独立 `operation_submit` 严格拒绝传入 `versionEnv`、`versionPin` 和 `initContainer`。

## 确认已接管应用的模板变更

外部滚动更新完成后，可通过 `app_reconcile_template` 确认新增的 HTTP 或 [exec 启动探针](#审核-exec-启动探针)、只读遥测 Secret 挂载，或[通过 `reviewedDigest` 确认受限非拓扑 Deployment 变更](#使用-revieweddigest-审核受限非拓扑变更)（也可与遥测挂载组合使用）。确认只更新 AgentCD 的稳定记录与审计历史，保留 Deployment、Service、Pod 和流量现状。仅变更制品时用[重新确认基线](#重新确认已接管应用的基线)。其他变更按[模板恢复流程](maintenance.md#恢复已接管应用的模板)处理。

### 声明新增项

先升级 CRD、两个控制器副本和 CLI。应用须已接管且空闲，只有原槽位在用。暂停其他写入方，等所有后端就绪。以 [shop/shipping](../../examples/onboarding/shipping.yaml) 为例，将以下字段合并到已有的 `DeliveryApplication`。按现场已经生效的配置填写，可省略未新增的项。

```yaml
spec:
  approval: {mode: independent}
  templateReconciliation:
    startupProbe: {path: /health, port: 8080}
    telemetry:
      volumeName: telemetry
      secretName: shipping-telemetry
      mountPath: /etc/telemetry
```

- 主容器的 **HTTP 启动探针**用 `startupProbe` 声明，指定公开、规范的 HTTP GET 路径和已声明的数字容器端口。`initialDelaySeconds`、`timeoutSeconds`、`periodSeconds` 和 `failureThreshold` 分别默认为 0、1、10 和 3。不支持自定义请求头、主机或查询参数。对于 **exec 启动探针**，改用 `execStartupProbe`。若需确认**受限非拓扑变更**（如 `minReadySeconds`、`resources`、探针、非敏感字面量 `env` 或有界磁盘 `emptyDir` 临时卷），改用 `reviewedDigest`（与 `startupProbe`、`execStartupProbe` 互斥）。
- **只读不可变 Secret 挂载**推荐使用通用的 `spec.templateReconciliation.readonlySecretMounts`（1 至 4 组互不重叠的挂载，适用于 TLS 证书、只读配置或遥测代理；旧版单挂载 `telemetry` 仍作为别名向下兼容，不能与 `readonlySecretMounts` 同时设置）。每组挂载须引用工作负载所在命名空间中 `immutable: true` 的 Secret，卷须为非可选（省略 `optional` 或设为 `false`），默认权限 `0644` 且不设 `items`，也可显式声明[受限只读 `defaultMode` 与/或审核过的 `itemsDigest`](#审核遥测-secret-权限与条目投影)，并在 `reconcileTemplate` 规则的 `resources.Secret` 中明确列出全部 Secret 名。仅主容器可在精确非根路径只读挂载，不得重叠挂载路径、设置 `subPath`，或通过投射卷、其他容器和环境变量重复引用这些 Secret。只读 Secret 挂载绝不进入 `reviewedDigest`，且可与 `reviewedDigest` 组合声明。
- 探针和挂载中**至少有一项是新增的**。已确认的配置自动沿用，不能在这里替换或删除。保持镜像、配置、副本数、选择器、路由和其他字段不变。AgentCD 在内存中复制 Deployment，反向移除新增字段并还原制品版本变量。还原后的指纹必须与原记录一致。
- 只改模板时，**制品版本**填版本目录中的当前版本。如要同时确认字面量版本变量的变化，须按[制品核验步骤](#核对现场和制品)检查并另授 `rebaseline` 权限。[与初始化容器共享制品版本](#与初始化容器共享制品版本)时须保持原绑定，逐个核实后端的两处版本值。

### 审核 exec 启动探针

1.1.5 新增 `execStartupProbe`。请先[升级 CRD、控制器和 CLI](operations.md#主备切换和维护)。1.1.4 的模板确认流程只支持 HTTP 启动探针。请从可信清单中取出主容器的完整 `startupProbe` 对象进行审核。仅凭现场配置计算出的摘要无法证明变更已经获批。

以模拟探针为例，将以下内容保存为 `reviewed-probe.json`。文件只放 `startupProbe` 里面的对象。

```json
{"exec":{"command":["/app/check","ready"]},"periodSeconds":5,"failureThreshold":6}
```

运行 `agentctl exec-probe-digest -f reviewed-probe.json` 离线计算摘要，也可用 `-f -` 从标准输入读取 JSON。输入限单个对象，最大 2 MiB。数值字段须写成 JSON 整数，不能包含小数点或指数。命令输出一行 `sha256:` 加 64 位小写十六进制字符。按本例的计算结果，将以下字段合并到应用声明中，按需保留 `telemetry`。

```yaml
spec:
  templateReconciliation:
    execStartupProbe:
      digest: sha256:aca21cd7c514812d32f65218d9c92cf75f02fd5e7bb01d608845d74118f92f79
```

计算时完整保留参数数组的空格、顺序和边界。省略的 `initialDelaySeconds`、`timeoutSeconds`、`periodSeconds`、`successThreshold` 和 `failureThreshold` 分别按 0、1、10、1 和 3 计算。启动探针的 `successThreshold` 必须为 1。`terminationGracePeriodSeconds` 仅在显式设置时计入。CLI 和控制器将补齐默认值后的对象作为 Go 的 map 交给 `encoding/json.Marshal`，对生成的紧凑 JSON 计算 SHA-256，键按序排列，保留默认 HTML 转义。

预览时将 `proposed.template.policy.execStartupProbe.digest` 与离线结果核对。Deployment 和所有提供服务的 Pod 都须匹配，且每个主容器都须处于运行、就绪状态并报告 `started: true`。AgentCD 不执行探针命令，也无需 `pods/exec` 权限。请勿将命令或参数填入策略、请求、理由和证据引用。摘要匹配后仍须提供下文要求的独立证据。

确认后，即使只有一个提供服务的 Pod 探针不匹配，巡检也会报告漂移。此时即使镜像相同，巡检也不会推断现场版本。复用已有 Deployment 回退到旧镜像前，AgentCD 还会复核探针是否仍与审核过的摘要一致。

### 审核遥测 Secret 权限与条目投影

当 `spec.templateReconciliation.readonlySecretMounts` 中的任一项（或旧版 `spec.templateReconciliation.telemetry`）使用更严格的文件权限或通过 `items` 投影指定键时，可在该挂载项下声明 `defaultMode` 与/或 `itemsDigest`：

- **`defaultMode`**（可选整数）：仅允许属主可读、无执行位且无组/其他写位的受限只读权限——八进制 `0400`（256）、`0404`（260）、`0440`（288）、`0444`（292）、`0600`（384）、`0604`（388）、`0640`（416）或 `0644`（420）。省略时沿用原有 `0644` 要求；声明非 `0644` 权限时，Deployment 与每个提供服务的 Pod 均须显式设置完全一致的 `defaultMode`。
- **`itemsDigest`**（可选 `sha256:` 摘要）：绑定经审核的 `secret.items` 数组，同时确保 Secret 键名、挂载相对路径与文件内容绝不进入 `DeliveryApplication`、提案、预览、审计记录或日志。省略 `itemsDigest` 时，现场卷不得包含 `items`。

从可信清单中取出完整的 `items` 数组（支持 JSON 数组 `[...]` 或仅含 `items` 键的对象 `{"items":[...]}`），保存为 `reviewed-items.json`，并离线计算摘要：

```json
[{"key":"agent.yaml","path":"agent.yaml"},{"key":"tls.crt","path":"certs/tls.crt","mode":256}]
```

运行 `agentctl secret-items-digest -f reviewed-items.json`（或 `-f -` 从标准输入读取；旧别名 `agentctl telemetry-items-digest` 继续兼容）。输入上限 2 MiB，自动拒绝重复 JSON 键、浮点数、未知字段、`optional: true`、绝对路径或含 `..` 的路径穿越、重复或重叠的相对路径以及非受限单条目 `mode`。摘要按声明顺序对规范化数组生成紧凑、键有序的 JSON 并计算 SHA-256。将结果合并到 `DeliveryApplication`（`readonlySecretMounts` 支持 1 至 4 组挂载）：

```yaml
spec:
  templateReconciliation:
    readonlySecretMounts:
      - volumeName: telemetry
        secretName: shipping-telemetry
        mountPath: /etc/telemetry
        defaultMode: 288
        itemsDigest: sha256:3f27d6dec7355691df69a983c480d8a0e00ad651c8f9672f73dc3013a9b7614e
```

核验期间，AgentCD 要求 Deployment 与所有提供服务的 Pod 同时满足 `defaultMode` 与 `itemsDigest`，并检查每个被投影的键都存在于所读取的不可变 Secret 的 `data` 映射中，同时不记录任何键名或内容。

**为何仍严格拒绝 `optional: true`：**当 Secret 卷声明 `optional: true` 时，即使 Pod 启动时该 Secret 或某个投影键并不存在，kubelet 仍会允许容器启动；事后检查当前不可变 Secret 无法证明运行中的每个 Pod 在启动时确实挂载了审核过的文件。若外部变更使用了 `optional: true`，请先在外部更新 Deployment 移除 `optional: true`（或改为 `optional: false`），确认不可变 Secret 包含全部投影键并等待滚动更新替换全部提供服务的 Pod，然后再执行 `app reconcile-template` 的预览、审批与确认（若还涉及其他模板改动，请按[模板恢复流程](maintenance.md#恢复已接管应用的模板)处理）。

### 使用 reviewedDigest 审核受限非拓扑变更

当外部滚动更新或运维 Job 调整了受限的非拓扑 Deployment 字段（如 `minReadySeconds`、`resources`、探针、非敏感字面量环境变量或有界磁盘 `emptyDir` 临时卷）时，可使用 `spec.templateReconciliation.reviewedDigest` 原地确认变更，无需重新接管。

AgentCD 按默认拒绝原则将 Deployment `spec` 拆分为两份密码学摘要：

- **不可变核心摘要（`coreDigest`）：** 对下述五类受限字段之外的全部字段求哈希——包括 `selector`、`replicas`、`paused`、Pod 标签/注解、所有 Sidecar/initContainer/ephemeralContainer、主容器 `image`、`ports`、`command`、`args`、`envFrom`、`valueFrom` 环境变量、声明的 `versionEnv`、`securityContext`、`lifecycle`、`serviceAccountName`、宿主机命名空间以及全部 Secret/ConfigMap/PVC/hostPath/projected 卷。任何核心或未知字段变动都会改变 `coreDigest` 并被拒绝。
- **已审核非拓扑投影（`reviewedDigest`）：** 仅提取以下五类受限字段：
  1. `spec.minReadySeconds`（`0..600`，默认 `0`）以及可选的 `spec.template.spec.terminationGracePeriodSeconds`（`1..3600`，区分省略与显式设置）。
  2. 主容器 `resources`（仅允许 `requests` 与 `limits`，且为合法的非负 Kubernetes 数量字符串）。
  3. 主容器 `startupProbe`、`readinessProbe` 与 `livenessProbe`（`exec`、`httpGet`、`tcpSocket` 或 `grpc`；`startupProbe` 要求 `successThreshold: 1`，若 `startupProbe` 使用 `exec`，将记录 `hasExecStartupProbe: true`，后续托管发布仍强制要求 `independent` 或 `dual` 审批）。
  4. 主容器非敏感字面量 `env`（`valueFrom == nil` 且 `name != versionEnv`），按变量名规范化排序。重复变量名、凭据/密钥特征、执行劫持类变量（`LD_PRELOAD`、`LD_LIBRARY_PATH`、`PATH`、`AGENTCD_*`）及含 `$(...)` 变量展开的条目留在 `coreDigest` 或直接拒绝，字面量值绝不进入报错、预览、提案或日志。
  5. 有界磁盘 `emptyDir` 临时卷（`medium` 为空且显式声明 `sizeLimit` 满足 `> 0` 且 `<= 1Gi`），仅允许主容器在规范的非根 `mountPath` 挂载，禁止 `subPath`/`subPathExpr`，且不得与主容器上的任何其他挂载（含遥测挂载）路径重叠。无界 `emptyDir` 一律拒绝。

从可信 Deployment（或 `DeploymentSpec`）JSON 文件（上限 2 MiB）离线计算摘要：

```bash
agentctl template-digest -f reviewed-deployment.json --container app [--version-env ARTIFACT]
```

将输出的 `sha256:` 摘要写入 `DeliveryApplication`（与 `startupProbe`、`execStartupProbe` 互斥，可与 `telemetry` 组合）：

```yaml
spec:
  approval: {mode: independent}
  templateReconciliation:
    reviewedDigest: sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef
```

确认期间，AgentCD 在内存副本上反向还原已声明的制品版本变量及新增遥测挂载，同时强制校验 `coreDigest(prior) == adopted.coreDigest` 与 `reviewedDigest(live) == policy.reviewedDigest`，并核验每个提供服务的 Pod 与 Deployment 的 Pod 级审核投影一致（`hasExecStartupProbe` 为真时额外要求 `started: true`）。`reviewedDigest` 支持从旧版 `reviewedDigest` 原地更新，也支持从已确认的旧版 `startupProbe`/`execStartupProbe` 升级切换（替换旧探针字段并保留 `telemetry` 与 `hasExecStartupProbe` 审批约束）。存量 v1.1.6 接管应用在健康零漂移巡检时自动静默回填 `coreDigest`，无需重新接管；若回填前已发生漂移，则保持默认拒绝。

**发布规划漂移分诊与单次审批收敛：** 当已接管基线仅存在健康的非拓扑漂移（`coreDigest` 未变且全部后端就绪）时，`release plan` 返回结构化只读预览（`allowed: false`）并附带 `RECONCILABLE_TEMPLATE_DRIFT` 发现项，而核心/版本漂移仍保持强阻断（`RESOURCE_DRIFT`）。`app inspect --view diagnosis` 与 `agent inbox` 在已接管或不可自动修复漂移场景下不再推荐 `app_repair`，而是直接提示对应的 `onboarding` 动作（`app_reconcile_template` 或 `app_rebaseline`）。若已预先在 `spec.templateReconciliation.reviewedDigest` 声明与现场 Deployment 及所有提供服务的 Pod 完全匹配的摘要，且 `spec.approval.mode` 为 `independent` 或 `dual`，`release plan` 会输出 `BASELINE_TEMPLATE_CONVERGENCE`（含 `baselineTemplateTransition`），审批通过后的 `release submit` 将在同一次提交中原子收敛稳定基线并启动候选发布。

**独立 Job 风险提示与漂移分诊：** 当目标存在已接管基线且已授权的独立 Job 模板声明了 `direct: true` 或 `effect.type: cluster` 时，`app inspect --view permissions` 与 `operation submit` 回执会附带只读告警 `BASELINE_IMPACT_UNKNOWN`，提示控制面无法静态预测脚本改动、Job `Completed` 不会推进稳定基线，且任何模板改动都将触发需独立审批的漂移。若后续出现漂移，`app inspect --view diagnosis` 会只读计算 `coreDigest` 并分诊为 `RECONCILABLE_TEMPLATE_DRIFT`（可凭独立审批与如已核验 Job 回执摘要的 `sha256:` `evidenceRefs` 执行 `app reconcile-template`）或 `UNSUPPORTED_BASELINE_DRIFT`（涉及不可变核心/拓扑/安全或不支持字段，须在外部恢复模板）。

### 授予操作权限

保留操作人原有的 `read`、`deploy`、`service`、`endpoints` 及对应镜像、副本、配置和路由权限，在 `ReleasePolicy.spec.rules` 中追加以下规则。`reconcileTemplate` 所在规则必须明确列出当前 Deployment 和遥测 Secret 名称，通配符无法开启此能力。为[独立审批人](autonomy.md#从预览到执行)另授 `read` 和 `approve`，`independent` 需一人通过，`dual` 需两人通过。

```yaml
- subjects: ["system:serviceaccount:shop:shipping-agent"]
  namespaces: [shop]
  apps: [shipping]
  actions: [propose, reconcileTemplate]
  resources:
    Deployment: [shipping]
    Secret: [shipping-telemetry]
```

原基线没有遥测绑定且仅添加探针时，省略 Secret 授权及下面的 Kubernetes 对象。控制器默认无权读取工作负载的 Secret。需要遥测挂载时，在工作负载命名空间只授予对指定名称的 `get`。Kubernetes 会把完整 Secret 返回给控制器。AgentCD 核对身份与不可变属性，不记录其中的数据。首次确认时，若 Secret 的 `creationTimestamp` 晚于任一后端 Pod 的创建时间，则拒绝确认。同一秒的时间戳无法判断先后。后续核验仍需保留此权限。

```yaml
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata: {namespace: shop, name: shipping-telemetry-reader}
rules:
  - apiGroups: [""]
    resources: [secrets]
    resourceNames: [shipping-telemetry]
    verbs: [get]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata: {namespace: shop, name: shipping-telemetry-reader}
subjects:
  - {kind: ServiceAccount, namespace: agentcd, name: agentcd}
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: Role
  name: shipping-telemetry-reader
```

### 预览、审批与确认模板

保留变更前后的证据，独立核验**每个后端**的实际运行程序、启动健康和挂载内容。AgentCD 检查 Kubernetes 声明与 Secret 身份，仅凭 UID 无法证明进程读取了什么。报告保存在外部，将 `EVIDENCE` 设为报告的内容引用，格式为 `sha256:` 加 64 位小写十六进制字符。按评审顺序提供 1 至 8 条不重复的引用。AgentCD 记录引用，不下载报告。

```bash
work=$(mktemp -d)
agentctl app inspect shop/shipping --view live
agentctl app reconcile-template shop/shipping --mode preview --release-version v1 \
  --evidence-refs "$EVIDENCE" > "$work/preview.json"
jq '{previous,proposed,templateChange,differences,backends,liveDigest,evidenceRefs,rollbackAvailable}' \
  "$work/preview.json"
```

核对新旧模板摘要、具体字段路径、`proposed.template.secretUid`、Service 和 Pod 身份及就绪情况。本例应显示探针、卷和挂载三处变化。若同时更新共享制品版本，还应多两处版本差异。任何一处与报告不一致都应停止。

```bash
jq -e 'select(.allowed) | {target,mode:"reconcileTemplate",releaseVersion:.proposed.version,
  previewDigest,evidenceRefs,reason:"Verified startup and read-only telemetry on every backend"}' \
  "$work/preview.json" > "$work/proposal.json"
agentctl approval request -f "$work/proposal.json"
agentctl approval get shop/shipping
```

每位审批人对照报告核实 `proposal.templateReconciliation` 后[独立投票](autonomy.md#从预览到执行)。通过后由原提案人在审批窗口内提交，保留原版本、理由、证据顺序和预览摘要，附上审批摘要。

```bash
agentctl approval get shop/shipping > "$work/review.json"
jq -e --slurpfile reviewed "$work/review.json" '
  $reviewed[0] as $r | select($r.status == "Approved" and $r.windowOpen and
    $r.proposal.templateReconciliation.previewDigest == .previewDigest) |
  .mode = "apply" | .approvalDigest = $r.proposal.approvalDigest' \
  "$work/proposal.json" > "$work/apply.json" &&
  agentctl app reconcile-template -f "$work/apply.json"
agentctl app inspect shop/shipping --view live
agentctl release history shop/shipping
```

检查 `TemplateReconciled`、`stableVerified=true` 和健康的巡检结果。在 `run.release.templateReconciliation` 查看完整预览。即使制品版本不变，代次也会递增，历史仍链接前序发布。旧基线只供审计，不能直接回退。响应丢失时用原请求 ID 和原内容重试。若预览失效，复查现场，撤回待审或已通过的旧提案，重新预览和审批。

即使随后移除声明，巡检和切流检查仍会核验已确认的字段。同名重建 Secret 会改变 UID 并触发漂移。后续用符合条件的自包含镜像发布时，新槽位继承已确认的配置。候选槽和回退目标的 `deploy` 规则均须允许该遥测 Secret。已有槽位须预先具备相同配置。后续发布转正后可回退到本次确认的基线。[共享制品版本的限制](#与初始化容器共享制品版本)仍然适用。

后续每次托管发布若继承已确认的 exec 探针，都须在 `independent` 或 `dual` 模式下重新进行 `mode=release` 审批。关闭审批时，发布预览返回 `APPROVAL_REQUIRED`。同一路径在新镜像中可能指向不同的程序，审批人需同时核对 `proposal.execStartupProbeDigest` 和 `proposal.image`。回退沿用现有恢复授权，并核验目标槽位的绑定。

[API 契约](api.md)包含 HTTP、CLI 与 MCP 的等价调用。[平台可观测性](observability.md)列出同步、任务、熔断和回退相关指标。
