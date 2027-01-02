# AgentCD 验收记录

## 1.2.3 正确性、稳定性与安全性深度加固

1.2.3 在 1.2.2 基础上完成第四轮与第五轮全代码库正确性、稳定性与安全性深度审查与修复（共 63 项修复，清理历史死代码并新增 17 组回归测试集，覆盖控制器、执行器、策略、工作流、通知、镜像仓库、SSRF 出站、Feature Flags、HTTP 传输、契约与 CLI）：

- **有状态工作负载、Operator CR 与 ManifestBundle 加固**：`verifyStatefulAdvance` 从 `statefulPatch` 记录恢复补丁前 `envFrom` 以消除 StatefulSet 变更 ConfigMap 时的分区误判，同时保留 Pod 漂移拦截；`daemonPods` 过滤 `Failed`/`Succeeded` 终态 Pod；`ManifestBundle` `DeferredDryRun` 兼容真实集群默认字段（`omitempty` 空集合、Service 零值分配、`opAnnotation`、Job 自动标签与数值资源量）并严格拦截 Webhook 注入未声明安全敏感字段及伪造 `kube-api-access-*` 卷；`hasForeignDeferredManager` 改为解析 `FieldsV1` 仅允许纯 finalizer 控制器；`CheckRestore` 支持真实缺失前像的 Operator CR 回滚；禁止 `versionPath` 模式配置 `artifactPolicy`；并为 `podOwners`、`Observe` 与 `listStatefulPVCs` 补齐分页/直查保护。
- **控制器稳定性、并发与容错加固**：待处理 `ManifestBundle` `ChangeRequest` 遇 5xx/仓库不可达时不再导致 `Recover()` 启动崩溃循环或 `reconcile()` 饥饿（新增 15s 单请求超时与 1s–60s 指数退避）；`Compact()` 孤立 Revision 回收移除跨 RPC 的全局 `globalMu.Lock()`，并在 `Submit()` 获取锁后检测 `ctx.Err()` 避免幽灵 pending；`worker()` 遇 `STATE_LIMIT`/413/422 时裁剪载荷重试且对永久 4xx 退出防死循环；`PatrolBundle` 改为 `store.Walk` 后 4 并发带超时执行并独立维护应用/清单包计划时间；修复 `deliverPolicyEvent` 日志裁剪后的 `Ack` 回退、`recordTransitions` 同长度替换投票遗漏、`runActions` 与门禁校验对齐、`inboxWatch` 突发广播合并冷却，以及 HA 备节点负缓存单飞合并。
- **人工治理、出站防护、镜像仓库与 CLI 安全加固**：`enforceHumanCommand` 对已认证人类直通放行，确保目标声明异常时不阻塞人工紧急暂停/取消/回退；消除跨目标 `SourceRunID` 探测与 `targetApprovalPolicy` 删除 TOCTOU；补齐 `RequireHuman` 下独立 `Required()==0` 与委托态（`runId != ""`）变更类 `operation_submit` 的审批/时间窗/证据校验；加固模板 `readonlySecretMounts` 与执行劫持环境变量摘要校验；收紧 Registry Bearer Challenge 禁止自带 query 参数、限制 token 缓存与并发上限、设置 `MaxResponseHeaderBytes` 并清理 `VerifyOnly` 连接；加固通知通道密钥校验与共享 SSRF 校验；并为 `agentctl discover` 增加镜像合法性校验、终端草稿 ANSI/Bidi 净化与 `os.OpenRoot` 防符号链接写入，为 `agentctl review` 增加跨目标 `--run-id` 拦截。

在 OrbStack（Linux ARM64，Go 1.27.5）中完成了 `bash -n deploy/install.sh`、`make fmt`、`make check`、`go vet -tags=integration ./...`、全部 20 个 Go 包的 `go test -count=1 -race ./...`，以及 `make site-check` 和 `make package-all`（校验 15 个默认工具、51 个全量工具、50 个 HTTP 操作、12 类 CRD 及全部 14 个发行产物的 SHA-256 摘要）。

## 1.2.2 生态泛化与正确性加固

1.2.2 在保持 `v1alpha1` 向后兼容的前提下，将多处特化控制面设计泛化为更通用的生态能力，并同步完成面向有状态交付、`ManifestBundle` 准入与通知/请求恢复的第三轮正确性加固：

- **共享 SSRF 出站护栏与多通道通知**：将 SSRF / DNS 重绑定校验与域名模式匹配抽离至共享包 `internal/egress`（供 `internal/notification` 与 `internal/registry` 共同复用）；增强通用 `webhook`（支持来自 Secret 的自定义请求头、显式签名头/前缀/编码与 JSON 业务码断言）；在 `feishu` 之外新增内置 `slack`、`dingtalk`（HMAC-SHA256 时间戳签名）与 `wecom` 通知通道。
- **模板泛化、Operator 多字段、生态探测与 FlagProvider 边界**：将 `TemplatePolicy` 收敛为通用 `readonlySecretMounts`（1 至 4 组只读 Secret 挂载与 `reviewedDigest`，CLI 新增 `secret-items-digest`，兼容旧版 `telemetry`/`startupProbe`/`execStartupProbe`）；为 Operator CR `managedFields` 新增 `versionPath` 与受限 `fields[]`（仍严格限制在 `.spec.*` SSA 白名单内）；在 `agentctl discover` 中增加 Flux（`FLUX_TRACKING_DETECTED`）与 Helm（`HELM_MANAGED_DETECTED`）归属探测；沉淀厂商中立的 Feature Flags 契约（`api/v1alpha1/flags.go`）与 3 方法 `FlagProvider` 适配边界（`internal/flags`）。
- **ManifestBundle 准入与有状态/工作负载加固**：支持同包内 `Namespace`/CRD 与依赖对象的 `DeferredDryRun`（等待就绪后再执行服务端 dry-run）；首次写入及恢复写入若被准入逻辑篡改则以 `RESOURCE_DRIFT` 暂停，避免误清理或误晋级；创建预览归一化 Service 自动分配的 ClusterIP/NodePort 并检测声明的 `metadata.finalizers` 漂移；兼容 `v1beta1` Gateway/HTTPRoute 就绪核验与 Pod `Ready` `observedGeneration`；为 StatefulSet 按版本记录活跃序号的 `PVCIdentityDigest` 以识别 PVC 缺失或重建；支持 Operator CR 嵌套与条件选择器就绪路径（含 `example.org/Ready` 等带前缀类型）；在发布门禁与 HPA/KEDA 切换前复核正式 Service 字段与 Pod `envFrom` 一致性；强化 `idleSlot` 外部自动扩缩容 fail-closed 巡检与 DaemonSet 分波 `minReadySeconds`/误调度 Pod 计量。
- **通知与请求恢复加固**：`notification_status` 新增 `unknown`（`delivery_history_unavailable`）状态以显式区分死信历史过期场景（`UnverifiedThrough`）；策略轮换期间保留已退场目标的游标直至积压排空；应用或清单包声明的瞬时读失败不再误改事件路由；迁移期间接收端再次变更时隔离受影响事件；补强创建回执丢失与过期 pending 快照的请求恢复。

在 OrbStack（Linux ARM64，Go 1.27.5）中完成了 `bash -n deploy/install.sh`、`make fmt`、`make check`、`go vet -tags=integration ./...`、`make build`、全部 19 个 Go 包的 `go test -count=1 -race ./...`，以及 `make site-check` 和 `make package-all`（校验 15 个默认工具、51 个全量工具、50 个 HTTP 操作、12 类 CRD 及全部 14 个发行产物的 SHA-256 摘要）。

## 1.2.1 正确性与安全加固

1.2.1 在 1.2.0 基础上完成第二轮全代码库正确性与安全深度审计与修复（覆盖控制器、执行器、策略、工作流、通知、镜像仓库、契约、CLI 与安装脚本共 31 个生产文件、54 项修复，并新增 8 组 `round2_correctness_test.go` 回归测试集）：

- **策略、契约与安装脚本**：阻断独立 `operation_submit` 直接调用仅限内部计划使用的 `ExtendedActions`（`hpaTarget`、`daemonPatch`、`crPatch`、`statefulPatch`、`bundleApply` 等）；`CheckRestore` 优先按 `apiVersion` 校验与内置 Kind 同名的 Operator CR（如 Knative `Service`）；`IsHumanActor` 对上下文中的 `system:serviceaccounts*` 组实施硬否决；显式授予 `ManifestBundle` 动作且未限定 `resources.ManifestBundle` 的策略规则正确放行；`deploy/install.sh` 在切换目录前解析相对 `AGENTCD_TLS_CERT`/`AGENTCD_TLS_KEY` 路径并对 YAML 中的 `-notification-allowed-hosts` 加引号。
- **有状态交付、清单包与控制器状态机**：支持在原控制者失联时通过 `"replace"` 接管 `RecoveryRequired` 任务；修复生产活跃槽异常时冷回滚被误阻断的问题；加固闲置槽延迟缩容对温热窗口部分缩容与 `observedGeneration` 漂移的判定；将结果不确定的 `bundleApply` 写入标记为 `Unknown` 而非误判成功或清空绑定；支持同清单包内 CRD + CR 分层顺序安装并刷新 `RESTMapper`；`statefulPatch` 严格校验 `RollingUpdate` 策略而不静默改写 `OnDelete`；进一步收敛 `requireHuman` 与 `controlEpoch` 边界。
- **执行器、仓库与通知**：加固单端口 `EndpointSlice` 核验、终态 Pod 过滤、前台卸载等待、带显式标签的摘要镜像比对（`repo:tag@sha256:...`）及巡检/基线/回退全路径 `strictVersionPin` 一致性；OCI 清单包 YAML 解析实施体积/深度预算并拦截别名炸弹、重复键、`!!binary` 与 `!!timestamp`；Bearer 令牌交换立即驱逐被拒绝令牌；`NotificationPolicy` 投递消除并发事件写入导致的通知丢失与跨泳道重复投递，并在路由切换时保留 `PreviousRoute`。
- **CLI 工具**：修复 `agentctl review decide --freeze` 的 403 回退路径，并在 `agentctl discover` 中识别跨 Service 的重复 `targetPortName` 冲突。

在 OrbStack（Linux ARM64，Go 1.27.5）中完成了 `bash -n deploy/install.sh`、`make fmt`、`make check`、`go vet -tags=integration ./...`、`make build`、全部 17 个 Go 包的 `go test -count=1 -race ./...`，以及 `make site-check` 和 `make package-all`（校验 15 个默认工具、51 个全量工具、50 个 HTTP 操作、12 类 CRD 及全部 14 个发行产物的 SHA-256 摘要）。

## 1.2.0 有状态交付、清单包与正确性加固

1.2.0 新增[人类把关的有状态交付与 `ManifestBundle`](stateful.md)（`StatefulSet` 分区灰度、Operator `CustomResource` 白名单 SSA、`DaemonSet` `OnDelete` 分波、`forwardOnly`/`backwardCompatible` 数据兼容性契约、零写权 AI 评估、双面板 `agentctl review` 与只读 `agentctl discover`），同时支持蓝绿 HPA/KEDA 共管、CI 审核 Pod 模板、托管版本变量、预授权环境（`provision`/`detach`/`uninstall`）、非级联 Argo CD 双向交接，并完成覆盖全部 17 个 Go 包与部署清单的深度正确性审计与修复。

在 OrbStack（Linux ARM64，Go 1.27.5）中完成了格式检查、模块校验、`go vet ./...`、全部 17 个 Go 包的 `go test -count=1 ./...` 与 `-race` 竞态检测，以及 `make site-check` 和 `make package-all`（校验 15 个默认工具、51 个全量工具、50 个 HTTP 操作、12 类 CRD 及 Linux AMD64/ARM64 发行包 SHA-256 摘要）。1.2.0 新增回归测试覆盖：在途阻塞操作下人工急停不提前推进 `Epoch`、基于组的人类策略与审批后 `JobTemplate` 篡改拦截、`forwardOnly` 有状态应用在 `artifactPolicy.mode=enforce` 下的正常前滚、`directDecide` 保留原控制者、Knative `Service` CR 接管、`postPromote` 钩子位于终审门禁之前、Operator CR 的 `Observe`+`CheckStable` 与历史回滚校验、`Gateway`/`HTTPRoute`/`ExternalSecret`/`CRD` 清单包就绪检查、并发创建冲突清理空绑定、RFC 8288 分页与 `token68` 挑战解析、通知密钥 fail-closed 解析与 Warning 投递，以及 `agentctl review`/`discover` 边界修复。

## 真实 Argo CD 双向交接

在下述隔离环境中另准备 Git（含 `git http-backend`）、curl、sha256sum 和可编译 Go 竞态测试的 C 工具链。运行 `AGENTCD_REGISTRY_BIN=/path/to/registry make e2e-argocd`。测试使用 [Argo CD 官方安装清单](https://argo-cd.readthedocs.io/en/stable/getting_started/)，固定 v3.6.7 和文件摘要。可用 `AGENTCD_ARGO_MANIFEST` 指向对应的本地副本。需要可拉取或预加载该版本和 Redis 镜像。Dex 与通知控制器不参与验收。

测试在临时 Kind 集群建立只读 Git 服务、ApplicationSet、Application 和 OCI 仓库。验证 Git 同步、非级联交接、发布门禁换主、恢复原流量、保留及后续清理、人工卸载、交还后的新提交同步及自动纠偏。通过 Kubernetes Service 代理采样业务版本，记录失败次数。另在独立命名空间运行两轮竞态测试，覆盖 HPA 版本升级、审批后同名抢建、非标准资源复数和跨命名空间查询。这些定向测试以真实 API Server 为目标，使用测试制品，交接流程使用实际控制器和仓库。

## 有状态发布与清单包

在隔离的 Linux Docker 环境里准备 Kind、kubectl、Go、OpenSSL、Python 3 和 jsonschema。从源码目录运行以下命令，仓库程序使用本地 Distribution 可执行文件的绝对路径。

```bash
make e2e-stateful
AGENTCD_REGISTRY_BIN=/path/to/registry make e2e-bundle
make e2e-replacement
make e2e-rebaseline
```

前三组在一次性 Kind 集群中生成临时审阅者，通过 Kubernetes TokenReview 识别身份，不给该身份授予工作负载权限。请妥善保管证据目录。正常清理时会删除临时凭据和集群。

`e2e-replacement` 在两个预授权命名空间分别创建两个应用。强制终止 MCP 客户端后，使用空目录和服务端任务标识恢复，逐个核对门禁、Service 选择器、工作负载就绪、归档、过期预览、卸载、解除接管和重新创建。随后检查独立审批的 Pod 模板变更、复用旧槽、历史回退和 HPA 共管。默认用测试 ScaledObject CRD 和外部扩缩容操作检查 KEDA 契约。如需运行真实 KEDA，将 `AGENTCD_KEDA_DIR` 设为绝对目录，放入可信的 `keda-kind.yaml` 和每行一个预加载镜像标签的 `images`。联调使用 KEDA 2.18.3、本地镜像、cron 触发器及其生成的 HPA。

替代验收会加入与候选 Service 标签匹配的其他 Deployment，确认错误后端无法切入正式流量。固定副本和 HPA 两组都在回退前改变就绪热备的镜像，验证拒绝后的正式请求版本，恢复原镜像后重试。清单包验收覆盖未生效版本、过期的通用回退、清理后同名重建，以及确认漂移事件后重启控制器并由新客户端找回待办。

清单包验收还会检查健康超时阻止晋级和清理、审批回退只移除新增受管对象，以及限定策略下 MCP 客户端连续完成两轮事件驱动修复。设置 `AGENTCD_HELM_BIN` 为本地 Helm 的绝对路径，可追加 Helm 模板渲染、Kustomize 环境配置、OCI 登记与应用，核对最终配置和 UID。

发布验收在审批前替换同一归属下的运行中 Pod 镜像，分别验证蓝绿和多容器 StatefulSet 门禁拒绝混合版本，并在修正后继续原任务。回退验收还会同名重建接管槽的不可变配置，核实 HPA、Service 和实际响应仍指向健康版本。清单包测试验证 Deployment 正常修订后可以清理，审批后新增属主则停止清理。Go 回归另覆盖清理中断后的统计恢复、历史绑定分页释放、版本过期和归档后重登。

分区发布时核对 StatefulSet 的 Pod 身份、镜像和 PVC UID。执行器测试使用真实 DaemonSet 和测试 CRD，模拟 Operator 写入状态，详情见 `kind.log`。清单包测试通过本地 OCI 仓库验证应用、手动清理、PVC 保护、所有权冲突与回退。基线测试逐副本核验运行中的二进制，覆盖托管共享版本变量和旧槽缩容后的冷回退。

## 1.1.6 仓库令牌与重定向、闲置槽缩容与安全加固

1.1.6 新增 OCI 镜像仓库标准 `WWW-Authenticate: Bearer` 令牌交换与管理员显式声明的受控重定向（`authHosts`、`redirectHosts`、`useSystemRoots`，内置 SSRF 出站 IP 校验与跳转认证头剥离），新增转正后闲置槽位延迟缩容（`spec.idleSlot`）及 `warm`/`cold` 回退就绪契约与冷回退自动扩容就绪恢复，并包含控制器、通知、传输与策略层的安全加固。

在 OrbStack（Linux ARM64，Go 1.27.5）中完成了格式检查、模块校验、`go vet ./...`、`go vet -tags=integration ./...`、全部 17 个 Go 包的 `go test -count=1 ./...` 与 `-race` 竞态检测，以及 `make site-check` 和 `make package-all`（校验 15 个默认工具、42 个全量工具、41 个 HTTP 操作及 Linux AMD64/ARM64 发行包 SHA-256 摘要）。专项单元与安全测试覆盖 Bearer 挑战解析、令牌缓存/并发去重/提前失效刷新、越权 `scope` 与 HTTPS 降级拦截、重定向认证头剥离与清单 SHA-256 校验、SSRF/混合 DNS 拦截、闲置槽 `ScalingDown` 意图持久化崩溃恢复、`appDigest` 不变性、冷回退前置 `scaleStable`/`readyStable` 顺序以及扩容前镜像/模板漂移阻断。

## 1.1.5 经审核的 exec 启动探针

针对 [Issue #7](https://github.com/SamuelSupe/AgentCD/issues/7)，在临时 Kind 集群中验证 [exec 启动探针](onboarding.md#审核-exec-启动探针)。如需验证原地升级，先单独解压 1.1.4 Linux 发行包，并在本地加载旧控制器镜像。

```bash
make e2e-exec-startup IMAGE=agentcd:exec-check
old=/absolute/path/to/unpacked-agentcd-1.1.4
AGENTCD_OLD_ROOT="$old" AGENTCD_OLD_IMAGE="$(cat "$old/images/image.txt")" \
  make e2e-exec-startup IMAGE=agentcd:exec-check
```

在 `results.jsonl` 核对以下结果。

- 参数顺序或时序变更、单个就绪 Pod 的探针不一致、审批失效时均应拒绝。普通基线确认和只声明遥测挂载的模板确认都不能接纳新增探针。
- 在版本不变时单独确认探针，再用另一个应用验证共享制品版本和遥测挂载的组合。核对原 Deployment、Service 和 Pod 的 UID、流量抽样、前序发布和请求重放结果。
- 继承探针前须重新进行发布审批。验证发布转正和回退，并在移除声明后检查漂移。确认控制器日志和管理记录不含测试命令及参数，控制器无 `pods/exec` 权限。

在 OrbStack 的 Linux ARM64 虚拟机中，用 Kind 0.30.0 分别创建单节点 Kubernetes 1.34.0 集群，测试全新安装和从 1.1.4 原地升级。每个集群运行两个控制器副本，每个应用有两个提供服务的 Pod。两轮均在 v1 上单独确认探针，在 v2 上同时确认探针、共享制品版本和遥测挂载。确认前后 Deployment 与 Service 的规格和 UID、Pod 的 UID 均未改变，发布历史保留。全新安装抽样 22 次，升级抽样 21 次，均返回预期版本。

测试程序独立校验了运行中的二进制文件。控制器没有 `pods/exec` 权限。测试使用模拟探针和空的遥测 Secret。流量抽样无法覆盖两次请求之间的时段，也未验证云负载均衡或跨节点故障切换。

## 1.1.4 模板确认验收

使用 1.1.4 控制器、CLI 和 CRD，按[确认已接管应用的模板变更](onboarding.md#确认已接管应用的模板变更)操作。[Issue #6](https://github.com/SamuelSupe/AgentCD/issues/6) 的测试会创建临时 Kind 集群，运行两个控制器副本和每个应用的两个就绪 Pod。升级测试需要先单独解压 1.1.3 发行包，确保目录包含 `bin/agentctl` 和 `deploy/install.sh`，并在本地加载旧镜像。新镜像使用不同的标签。

```bash
make verify
make e2e-reconcile-template IMAGE=agentcd:template-check
AGENTCD_OLD_ROOT=/absolute/path/to/unpacked-agentcd-1.1.3 \
AGENTCD_OLD_IMAGE=agentcd:1.1.3 \
  make e2e-reconcile-template IMAGE=agentcd:template-check
make e2e-rebaseline IMAGE=agentcd:template-check
```

脚本会输出 `results.jsonl` 的位置。分别在全新安装和原地升级时核对以下行为。

- 普通基线确认接受单处或两处同步的制品版本变化，拒绝同时新增模板字段的四种组合。升级测试在 1.1.3 上运行这六种场景，再检查控制器升级后是否保留漂移报告、工作负载身份和原发布记录。
- 额外修改 Deployment、缺少授权、评审后 Pod 修订发生变化或替换证据时，原基线保持不变。全新安装还分别验证单独新增探针和单独新增挂载，确认控制器读取挂载引用的 Secret 需要按名授权。
- 分别在版本不变和同步更新共享版本时确认两项新增配置。核对字段清单、模板摘要、审批记录、前序发布、Deployment 与 Service 的规格和 UID、两个 Pod 的 UID 以及集群内 HTTP 响应。控制器切主后重放请求仍返回原任务。
- 发布 v3 前检查恢复权限，确认 v3 继承探针和挂载，回退后仍由原 v1 Pod 提供服务。删除声明后，同名 Secret 的 UID 变化仍须触发漂移。

实测环境为 OrbStack 的 Linux ARM64 虚拟机，使用 Kind 0.30.0 创建单节点 Kubernetes 1.34.0 集群。全新安装和原地升级各完成两次确认，Deployment、Service 和 Pod 的 UID 均保持不变。两轮分别抽样 18 次和 21 次 HTTP 请求，均返回预期版本。缺少恢复权限时，控制器在发布预览阶段就阻止了发布。

测试使用空的模拟 Secret，逐 Pod 校验运行中程序并对 Service 流量抽样。测试无法证明生产挂载的内容或抽样间隔内流量始终正常，也未覆盖云负载均衡和跨节点故障切换。

## 1.1.3 共享制品版本验收

针对 [Issue #5](https://github.com/SamuelSupe/AgentCD/issues/5)，在 OrbStack 的 Linux ARM64 虚拟机内，用 Kind 0.30.0 创建单节点 Kubernetes 1.34.0 集群，验证了[与初始化容器共享制品版本](onboarding.md#与初始化容器共享制品版本)。

- 初始化容器 `fetch` 将程序下载到共享卷，测试逐一核对两个就绪 Pod 中可执行文件的 SHA-256。两处变量从 `build-41` 同步更新到 `build-42` 后，预览列出两项差异。确认期间 Deployment 和 Service 的规格与 UID、两个 Pod 的 UID 均未改变，发布历史保留，集群内 HTTP 抽样均返回 v2。
- 仅更新一处变量、同步更新时额外增加只读挂载、提交过期预览，均保留原基线。确认后删除绑定，普通发布即便更换主镜像仍被阻止。
- 在单独的滚动升级演练中，1.1.2 允许只改主容器的预览，拒绝两处同步变化。将 CRD、控制器和 CLI 升级到 1.1.3 后，独立评审人批准了两项差异。控制器重启后重放请求返回原任务。删除配置后仍能检测到仅初始化容器发生的漂移，恢复声明后可再次确认共享版本。

执行器测试还覆盖个别 Pod 的镜像标签解析不一致、容器或变量缺失及重复、Service 或 HTTPRoute 回退切流前发生漂移。集群测试使用集群内流量，未覆盖云负载均衡或节点故障。

## 复现 1.1.3 验收

专项测试和平台回归会各自创建新集群。跨版本演练需另行准备一个已用 1.1.2 接管的应用，在外部同步更新两处制品版本，然后按[升级说明](operations.md#主备切换和维护)更新 AgentCD，声明初始化容器并[重新确认基线](onboarding.md#与初始化容器共享制品版本)。

在 `v1.1.3` 源码根目录运行以下检查。环境使用 Go 1.27.5、Node.js 20、Python 3、Docker、Kind 和 kubectl。按[快速开始](quickstart.md)准备工具和 Python `jsonschema`，将平台测试所需的仓库和采集器路径改为本机文件的绝对路径。

```bash
make verify
go test -count=1 -tags=integration -run '^TestLifecycleYear$' ./internal/controller
make e2e-rebaseline
AGENTCD_REGISTRY_BIN=/path/to/registry AGENTCD_OTELCOL_BIN=/path/to/otelcol make e2e-platform
make package-all
(cd dist && sha256sum -c agentcd-1.1.3-SHA256SUMS)
```

## 1.1.2 基线确认与回退

1.1.2 支持[重新确认已接管应用的基线](onboarding.md#重新确认已接管应用的基线)。针对 [Issue #4](https://github.com/SamuelSupe/AgentCD/issues/4)，在 OrbStack 的 Linux ARM64 虚拟机内，使用真实 Kubernetes 资源、实际下载的测试程序和 HTTP 流量验证了外部紧急更新后的处理流程。

在 Kind 0.30.0、Kubernetes 1.34.0 的单节点集群中运行了两个控制器副本和两个应用 Pod。测试程序用同一摘要的镜像下载不同版本的可执行文件，独立核对每个 Pod 的 `/proc/1/exe` 与本地构建产物的 SHA-256。以下结果来自同一次运行，详细断言见 `test/e2e/rebaseline.py`，运行时输出证据目录和 `results.jsonl`。

| 场景 | 实测结果 |
| --- | --- |
| 复现与确认 | 外部将变量从 v1 改为 v2，替换 Pod 后出现漂移。只读巡检拒绝修复，重复接管失败。经独立审批确认后，稳定版本变为 v2，巡检为 `Healthy`。确认期间 Deployment 和 Service 的 UID 与规格、Pod UID 均未改变，12 次 HTTP 抽样均返回 v2。 |
| 拒绝与重放 | 缺少权限、归属冲突、制品不符、外来 EndpointSlice、过期预览和替换证据均被拒绝，原基线不变。更换主控制器后，用原请求 ID 重放得到同一任务，变更请求内容被拒绝。 |
| 发布与回退 | 无法直接回退至 v1。普通发布拒绝复用加载镜像或显式依赖版本变量的制品。独立镜像 v3 晋升后，故意让原槽漂移，回退在切流前失败，v3 继续服务。恢复锁阻止重新确认。核实并恢复原槽后，同一次回退成功返回 v2。 |
| 再次确认 | 按显式映射将运行中的 v4 确认为 `hotfix-4`，历史链仍指向前一次回退记录。重定义已确认过的 v2 被拒绝。 |

专项测试使用集群内 HTTP 服务，未覆盖云负载均衡或跨节点故障。HTTP 抽样仅代表采样时刻。

## 1.1.2 升级验证

单独进行的滚动升级演练先用 1.1.1 控制器和 CLI 接管 v1。外部升级至 v2 后，再将 CRD 和两个控制器副本升级到 1.1.2。主副本发生切换，控制器 Deployment 的 UID、原发布记录和漂移报告均保留。授予专用权限前，新 CLI 收到 `FORBIDDEN`。授权后确认成功，原发布链保留，巡检结果为 `Healthy`。升级和确认期间，应用 Pod 和 Service 均未改变。

CLI 和 OpenAPI 校验覆盖 15 个默认工具、全部 41 个工具、82 份输入输出 Schema 和 40 个 HTTP 操作。若要复现上述跨版本演练，在已接管应用出现可核实的外部漂移后，按[升级说明](operations.md)更新控制器，再按[重新确认基线的步骤](onboarding.md#重新确认已接管应用的基线)核验并提交。

## 1.1.1 历史验收记录

以下记录仅适用于 1.1.1。

1.1.1 所含修复已通过稳定性回归。测试从 `v1.1.0`（`cc992d5`）开始，在原标签上复现了 MCP 收件箱返回 `503 INVALID_RESPONSE`、主进程暂停后两个副本未能及时恢复就绪等问题。随着修复完成，按影响范围分批复测。下表汇总了多个构建的结果，未用同一个发布二进制文件重跑全部场景。

### 验收范围

2026 年 12 月 29 日在 OrbStack 的 Linux ARM64 虚拟机内验证。工具版本为 Go 1.27.5、Kind 0.30.0、Kubernetes 与 kubectl 1.34.0、Node.js 20、Python 3.13.7。

| 检查 | 验证结果 |
| --- | --- |
| Go 与接口契约 | 模块、格式、vet、单元、属性和竞态检查通过。集成测试打乱顺序并启用竞态检测，与 Kind 测试分开执行。CLI 与 OpenAPI 核对了默认 15 个工具、全部 40 个工具和 39 个 HTTP 操作。 |
| 回归测试 | 确定性测试覆盖 `SEC-01..06`、`STAB-01..06` 和 `CE-4..CE-11`。另验 Sidecar 保留、`externalTrafficPolicy: Local`、多 Service 回退、全部五个钩子阶段及共享切流截止时间。 |
| 通知测试 | 覆盖精确、标签与通配符匹配，使用测试接收端核验飞书加签请求和 HTTP 200 下的业务错误。另验人工隔离后的单条重放，以及 `management-v3` 恢复对 `management-v2` 备份的兼容。 |
| 站点和打包 | 双语站点通过链接、搜索、契约检查和 14 项测试。Linux ARM64 与 AMD64 离线包、源码、技能、站点、OpenAPI 及两份工具契约共 8 项 SHA-256 校验通过。 |

### Kind 稳定性回归

| 场景 | 实测结果 |
| --- | --- |
| 1.1.0 → 1.1.1 滚动升级 | 单节点双副本集群完成主备切换，Deployment UID 不变。等待中的门禁保留了原任务 ID、步骤、截止时间、revision 和 epoch。决策前后重放原请求均命中同一任务，任务仅完成一次，新版 CLI 可读取完成事件。此次未测量升级期间的连续可用性。 |
| 发布与回退 | 双集群主流程产生 70 条验收记录，另有 23 项顶层 Kind 集成测试全部通过。灰度和蓝绿均完成 v1 → v2 → v3 → 回退 v2 → v4。外部客户端通过独立 Prometheus 核实模拟的 v5 业务退化和 v6 HTTP 错误，两次均恢复到 v4。 |
| 接管与连续发布 | 使用 `targetPort: web` 的已有 LoadBalancer 和 ClusterIP 切流时均保留 UID，Service 规格只改变选择器。回退恢复原选择器，再次发布可复用闲置槽。补充测试覆盖两个各含双端口的 Service，在 14 个检查点核对了 84 个 HTTP 响应。 |
| 发布钩子 | 首发和升级时，`postDeploy` 从预览入口读到候选版本。已完成钩子的 Pod 在判定记录前被删除，恢复时返回 `Inconclusive` 和 `INVALID_HOOK_OUTPUT`，阻止切流。切流后检查失败则恢复原版，只执行一次 `postRollback`。 |
| 收件箱与迁移 | MCP 可读取 `NotEvaluated` 完成事件。跨页确认事件后，未决的迁移仍可发现。恢复和应用回退后，SQLite 变更与回执均保留，迁移只派发一次。 |
| 通知恢复 | 补齐首次投递缺失的 Secret 后，按事件 ID 和核实过的路由指纹重放成功。另一个接收端只收到一次，未绑定路由的死信不能批量重放。 |
| 平台和维护 | 验证 OCI 同步、CI 登记、TLS 下的 OTLP/HTTP 和 OTLP/gRPC，以及 Collector 中断和恢复。保留策略在 285 个匹配的 OCI 标签中保留 12 个、归档 273 个。另验审批、自动修复漂移、转交后旧票失效及无缓存工作节点回退。 |
| 进程与节点故障 | 在 Job 执行中分别强杀、暂停和正常终止主进程，每次均沿用原 Job 完成。冻结主副本所在工作节点后，12.8 秒选出新主，47.7 秒时完成连续 10 次成功读取。原任务在节点仍冻结时完成。 |
| 备份与恢复 | 管理备份和 etcd 恢复覆盖 11 类记录。etcd 恢复保留对象 UID 和原决策截止时间，从开始恢复到完成验证耗时 32.6 秒。另一项历史恢复测试补回 3 条缺失记录，并成功重放原请求。 |
| 并发与积压 | 12 个客户端分 4 轮运行 512 个不同门禁任务。在 128 个门禁和 12 个发布等待决策时强制切主，原有决策步骤和截止时间均保留。最终核对 550 条运行记录和 1,094 条请求记录，待处理命令、待决门禁和未投递通知均为 0。 |
| 重放与读取一致性 | 重放 50 轮正式操作和 2 轮预热后，每条运行记录仍只有一步，工作负载代次未变。新版本首次巡检完成后，两个集群各用 8 个客户端对 5 个接口执行并发读取，分别采集的 1,200 和 480 个样本均与各自的完整基准响应一致。 |

另用模拟时钟执行 Go 集成测试，在 365 个模拟日内处理 3,650 个版本，重启控制器 15 次。

### 复现步骤

先按[快速开始](quickstart.md)准备 Linux 工具，安装支持 Draft 2020-12 的 Python `jsonschema`。在 `v1.1.1` 源码根目录执行，将外部二进制路径换成实际绝对路径，`etcdutl` 应与 Kind 节点匹配。集群套件会创建并删除各自的一次性测试集群。涉及节点冻结和数据恢复的测试应在独立 Docker 环境中运行。

```bash
go mod tidy -diff
make verify
make site-check
make package-all
go vet -tags=integration ./...
go test -count=1 -shuffle=on -tags=integration -race -skip '^TestKind' ./...
AGENTCD_PROMETHEUS_BIN=/path/to/prometheus make e2e
export AGENTCD_REGISTRY_BIN=/path/to/registry
export AGENTCD_OTELCOL_BIN=/path/to/otelcol
make e2e-platform
make e2e-maintenance
make e2e-autonomy
make e2e-effects
make e2e-hooks
make e2e-ha
AGENTCD_ETCDUTL_BIN=/path/to/etcdutl make e2e-ops
```

各套件会输出证据目录。`results.jsonl` 与日志可能含环境标识和执行细节，请在受控位置保管。

补充复现重放和读取检查时，在新终端执行 `make demo-agent`，按输出提示加载 `env.sh`。在提交其他发布前执行下列命令，完成后按提示清理集群。复现第二组读取样本时，换用全新集群，将最后一条命令中的 `--rounds 30` 改为 `--rounds 12`。

```bash
python3 test/e2e/demo.py
python3 test/e2e/operation_benchmark.py --rounds 50
python3 test/e2e/session_size.py catalog
python3 test/e2e/session_size.py shipping
python3 test/e2e/read_benchmark.py --clients 8 --rounds 30
```

### 如何解读结果

HTTP 入口、独立 Prometheus 和本地 HTTPS 接收端实际运行，业务数据来自模拟服务，决策由自动化外部客户端提交。本轮未接入自主大模型、真实飞书或云厂商负载均衡数据面，也未进行生产环境长时间负载测试。HTTP 抽样无法证明切流瞬间零中断。上线前请在目标环境验证容量、恢复时间、Gateway、仓库、身份和外部观测。
