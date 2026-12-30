# AgentCD 高可用与恢复手册

外部 Agent 始终访问同一个 HTTPS 地址。值班人员先判断故障属于控制器、通知通道还是持久化数据。普通主副本故障由备用副本接手。恢复备份会回到过去的管理状态，仅在确认数据丢失后使用。

| 现象 | 先检查 | 处理 |
|---|---|---|
| 请求超时、连接中断、`RECOVERING` | Service、Pod、Lease、身份查询 | 等待恢复并查原 ID，勿自动换 ID |
| 已记录熔断，尚未收到通知 | `release.incident`、`IncidentNotification.status.event`、`webhook_status(lane=incident)` | 先处置任务，分别核查 Warning 和事件投递回执 |
| 租约显示 `maintenance/…` | 最近一次恢复的摘要和错误 | 保持缩容，排除故障后用同一快照续作 |
| 目标历史缺失或状态与现场不符 | 管理资源、工作负载 UID、外部回执和备份时间 | 冻结提交，判定丢失范围，再选择管理备份或集群快照 |
| 只有某个应用的发布异常 | `run context` 的 `issues`、`actions`、门禁和恢复锁，另查外部业务系统 | 优先处置该应用，不要回退整个控制面 |

[平台遥测](observability.md)可辅助比对主备角色、恢复耗时、审批队列和通知积压。遥测数据不能用于恢复管理状态。Collector 故障不会修改发布门禁。恢复时核对 `agentcd-otel`、`agentcd-otel-tls`、`agentcd-registry` 和证据及通知 Secret。制品登记与接管基线随管理资源备份，仓库凭证和证书需由管理员单独保管。

## 主备切换

[部署清单](../../deploy/server.yaml)默认有两个副本、一个 Service、一个最小可用数为 1 的 PodDisruptionBudget。更新时最多额外启动一个 Pod。按版本和主机名设置拓扑分布约束，同一版本在可用主机间的副本数差不超过 1。只有一个符合条件的节点时允许同机运行，安装器会提示。新增第二台节点后要重新滚动部署并检查实际分布。要承受节点故障，需要把控制器实际分散到独立节点，并保证 Kubernetes API、集群存储、网络可用。中断预算主要约束自愿驱逐。

```bash
kubectl -n agentcd get deployment,pods,pdb -o wide
kubectl -n agentcd get lease agentcd-leader -o yaml
kubectl -n agentcd get endpointslices -l kubernetes.io/service-name=agentcd
kubectl -n agentcd logs -l app.kubernetes.io/name=agentcd --prefix --tail=50
agentctl identity get
```

Lease 持有者为 `PodIP/Pod名/任期ID`。租约时长 10 秒，续约截止时间 6 秒，重试周期 1 秒。正常退出会在请求和工作线程停止后有条件地释放租约。崩溃后需等待到期，随后新主恢复任务、核对已派发操作并处理请求保留期限。选举、恢复、探针和网络收敛都需要时间，10 秒不能视作恢复时限。服务离线期间无法观测和操作集群。恢复后按原绝对期限执行保护策略。

- `/healthz` 表示进程能应答。`/leaderz` 只有当选且完成恢复的副本返回 200。`/readyz` 还接受能通过 HTTPS 直接探测主副本的备用副本。排查主副本时对单个 Pod 检查 `/leaderz`，通过 Service 请求可能命中备用副本。
- 放通副本之间的 TCP 8443、到 Kubernetes API 以及到已启用的仓库、遥测接收端和通知接收端的连接。主副本用原调用方令牌执行身份和授权检查。备用副本只转发一跳，核对 `agentcd.agentcd.svc` 和当前服务的叶证书。
- 主副本所在节点失联时，Kubernetes 可能在新主当选后仍将部分连接发往故障节点。CLI 和 MCP 在原超时范围内对短暂的 GET 连接错误和 `RECOVERING` 最多重试 8 次。服务端从备用转主时会中止向旧主发出的转发。不要把某次身份查询成功视为所有网络路径已恢复。
- 观察故障恢复时，分别记录新主当选、原任务可读、入口连续可用和双副本再次就绪的时间。EndpointSlice 变化和节点转发表更新之间可能有延迟。失去任期的旧进程会退出，短时间内反复失效可能触发 kubelet 重启退避。此时要确认幸存副本健康，并监视冗余是否恢复。
- 提交前后的结果可能不同。查 `agentctl request local`、`agentctl request get "$id"` 和 `agentctl run context "$run"`。有回执时按原任务接续。控制器选举不会把外部 Agent 的控制权交给其他身份。未确认的外部写入要核对原操作 ID、UID 和外部回执。
- Lease 校验与业务写入之间没有跨资源事务。新主不能撤销已发往 Kubernetes 的旧请求。受管更新需要版本和身份检查，结果不明时保留未决操作。外部系统需用操作 ID 去重。

## 证书轮换

新证书的 SAN 必须包含 `agentcd.agentcd.svc` 和访问入口。副本间精确核对相同的叶证书。换证前确认客户端已信任新证书链，停止新发布并处理在途操作。按下方冷备份的缩容步骤停至零副本，准备好 `AGENTCD_TLS_CERT`、`AGENTCD_TLS_KEY`、镜像、集群 ID 及原有的仓库、遥测和事件通知配置，重新执行 `bash deploy/install.sh`。检查两副本、Lease 和实际入口。证书不同的 Pod 无法相互代理，直接做混合证书滚动更新可能停在就绪检查。

## 应用事件恢复

应用事件流支持对单个应用的长期订阅。`retention_status.events` 提供消费窗口和 Webhook 积压。切主后按最后一次确认继续，接收端按 `event.id` 去重。`EVENT_CURSOR_EXPIRED` 表示本地进度落在保留窗口之前，需要[核对缺口并带摘要确认](autonomy.md#跨过保留窗口)。若发生 `RouteUnavailable`，原事件保留在死信中。管理员检查接收端后，由具有 `delivery` 权限的操作方[重放或迁移](autonomy.md#webhook-失败与恢复)。事故和普通事件使用同一配置，各自保留处理进度。

冷备份使用 `agentcd.io/management-v3`（`verify-backup` 与 `restore` 同时向下兼容 v1.0.0 的 `agentcd.io/management-v2` 快照）。其中 `DeliveryArchive` 保存制品身份页、事件页、死信页和任务摘要，`ReleaseTarget` 保存引用、当前尾页、订阅确认、审批提案、控制代次和旧版 Webhook 进度，`NotificationPolicy` 与 `NotificationDelivery` 保存声明式通知策略及各飞书/Webhook 目的地的游标与死信。恢复后应重新读取审批期限、认领租期、未完成恢复及接收端配置。恢复到过去的快照可能再次投递已处理的事件。核对新旧接收端记录和集群现场，保留消费者的去重记录。仅恢复管理数据不会重建已经回收的业务 ConfigMap 或仓库镜像。

## 熔断通知

`run_context.release.incident` 是已记录的熔断事实。外部 Agent 无需等待通知送达即可核实恢复进度。事件流中，`release.circuit_opened` 表示熔断，`release.recovery_required` 表示发布需要继续恢复，`recovery.failed` 表示恢复过程遇到失败。三个事件都进入事故通道，也可以通过 `agent_inbox` 读取。订阅多种事件时，按 `runId` 关联同一次恢复，按事件 ID 去重。

推荐使用声明式 [`NotificationPolicy`](maintenance.md#通知策略与飞书投递) 将事故并行扇出至加签飞书机器人或 HTTPS Webhook（按目的地使用 `notification_status`、`notification_control` 排障）；旧版单接收端仍支持[应用事件 Webhook](maintenance.md#webhook-投递)（`AGENTCD_EVENT_WEBHOOK=1` 和 `agentcd-event-webhook` Secret）。若配置了 `eventTypes`，要显式包含期望接收的事故类型。接收端先按集群、目标和 `event.id` 去重并持久化，再返回 2xx。请求头 `Idempotency-Key` 等于 `event.id`。静态配置在启动时加载，更新 Secret 后需滚动重启。轮换 URL 或过滤器前，先核对两条通道的积压及路由指纹。

| 通道 | 消费范围 | 失败处置 |
| --- | --- | --- |
| `standard` | 匹配订阅的普通事件 | `notification_status`/`notification_control` 与 `webhook_status`/`webhook_control` 默认通道 |
| `incident` | 匹配的熔断、恢复锁和恢复失败事件 | 上述操作均传 `lane=incident` |

两条通道共用同一份事件和投递实现，各有工作线程、游标、重试、死信与迁移进度。普通事件阻塞或重放时，事故仍可送达。不同通道的到达顺序可能与事件序号不同。任何一次丢失确认都可能导致重复投递。处置步骤见[Webhook 失败与恢复](autonomy.md#webhook-失败与恢复)。

Kubernetes Warning 由独立的 `IncidentNotification` 记录管理。控制器为发生熔断的 `WorkflowRun` 创建同名通知，引用运行记录 UID。`status.event` 保存尝试次数、最近错误、下次重试时间和送达时间。新主任期检查并补齐未完成的通知。Kubernetes Event 自身有保留期，过期后不自动重建已经确认的通知。

```bash
kubectl -n agentcd get incidentnotifications \
  -o custom-columns='RUN:.metadata.name,PHASE:.status.phase,ERROR:.status.event.lastError'
kubectl -n agentcd get incidentnotification "$run" -o yaml
kubectl -n agentcd get events --field-selector reason=ReleaseCircuitOpened
agentctl notification status shop/catalog --lane incident
agentctl webhook status shop/catalog --lane incident
agentctl run context "$run"
```

## 管理数据冷备份

备份保留十二类管理资源的名称、规格和状态（`agentcd.io/management-v3` 包含 `ManifestBundle`、`NotificationPolicy` 与 `NotificationDelivery`，同时向下兼容恢复旧版十一类 `management-v3` 与 v1.0.0 的 `management-v2` 快照）。**文件为敏感明文**，可能含脚本、业务配置、策略和证据，应存入有访问控制和加密保护的备份位置。命令使用显式的管理员 kubeconfig，不能通过 Agent 的普通工具调用。管理员需能读取 Deployment、Pod、kube-system 命名空间、Lease 和十二类 CR，恢复时还要能更新 Lease、创建 CR 及写入 status。

先冻结新提交和管理员对声明、策略的修改，处理在途副作用。尽量选择无在途发布的窗口。缩容期间发布保护和通知暂停，编排中的绝对期限继续走。以下命令使用 Bash，先指定正确集群和新文件名。

```bash
set -euo pipefail
export KUBECONFIG=/secure/admin.kubeconfig
export AGENTCD_CLUSTER_ID=shop-staging
file=/secure/agentcd-$(date -u +%Y%m%dT%H%M%SZ).json
kubectl config current-context
kubectl -n agentcd scale deployment/agentcd --replicas=0
kubectl -n agentcd wait --for=delete pod -l app.kubernetes.io/name=agentcd --timeout=120s
agentcd backup --kubeconfig "$KUBECONFIG" --cluster-id "$AGENTCD_CLUSTER_ID" --file "$file"
agentcd verify-backup --file "$file"
```

工具先核对缩容、Pod、租约和集群身份，按两轮清单比对对象 UID 和版本，再以 0600 权限发布完整文件。目录所在文件系统需支持硬链接和同步。已有路径不会被覆盖。快照在内存中校验，需给管理端预留足够内存。单独保管输出的 `sha256` 和各类对象数量。摘要基于快照内容，不能替代可信来源或备份签名。只做备份时，成功后执行下方的恢复服务命令。

## 恢复管理数据

1. 暂停提交并先完成相同缩容检查。恢复仅支持原集群、原管理命名空间和相同集群 ID，需要原有安装清单、Lease 和业务资源。先对照工作负载、Job、外部回执及管理员变更确定可用的恢复点。
2. 从可信存储取回文件和独立保存的摘要。`verify-backup` 仅离线校验格式、摘要、集合及截止线，无法判断业务资源或外部效果是否与快照一致。确认可信摘要和输出一致后才执行恢复。
3. 已存在的对象必须一致，额外对象或冲突状态会阻止恢复。工具不删除记录。当前集群已有更新的有效状态时，应先调查差异，切勿通过清空生产资源强制通过。

```bash
agentcd verify-backup --file "$file"
# 将单独保管的可信摘要放入 EXPECTED_SHA256
agentcd restore --file "$file" --kubeconfig "$KUBECONFIG" \
  --cluster-id "$AGENTCD_CLUSTER_ID" --confirm-sha256 "$EXPECTED_SHA256"
```

工具先全量比对清单，发现额外或冲突记录就停止。写入前用 `maintenance/<摘要>` 锁住 Lease，只创建缺失对象。中断后不要手工清除锁。保持零副本，修复配额、存储或权限问题，再用相同文件和摘要重试。只有该快照的续作能凭本轮读到的 UID 和资源版本补齐空缺的 status。工具再次比对全部对象，通过后在同一次更新中记录恢复时间并解除锁。

恢复服务前，核对快照中尚待派发的任务，评估恢复后会自动继续的操作和可能立即到期的保护。业务资源或外部副作用与快照不一致时保持停机，先核实事实。

```bash
kubectl -n agentcd scale deployment/agentcd --replicas=2
kubectl -n agentcd rollout status deployment/agentcd --timeout=180s
kubectl -n agentcd get lease agentcd-leader
agentctl identity get
agentctl app list
agentctl request list
```

管理员随后通过授权的 Agent 身份核对稳定版本、恢复锁、待决操作和通知。恢复重建的管理对象可能有新 UID。重新读取应用并生成新预览，遇到声明或资源身份变化先处理不一致。该工具不会恢复或改写业务资源、Kubernetes Secret、RBAC、历史 Event、外部系统及其副作用。

## 恢复后的请求

恢复前已经收录的请求先按回执重放。缺少回执且时间不晚于恢复截止线的请求收到 HTTP 410。客户端时间允许快 5 分钟，因此在恢复后最初 5 分钟内，服务器还会为新请求提供 `requestIdTag`。CLI、MCP 自动生成新 ID 时已处理。自行组装 HTTP 请求时先读 `GET /v1/whoami`，在 UTC 时间和第一个连字符之后紧接此标记，再拼接唯一后缀。标记仅用于区分恢复前后的标识，不能用于认证。

判断旧请求时使用 ID 中的时间。即使五分钟已经过去，缺少回执且落在重叠区间的旧 ID 也不能冒充新命令。收到 `REQUEST_ID_EXPIRED` 后，按原目标核实运行历史、实际资源和外部交易。不能添加新标记或自行更换 ID 重发。

核实恢复管理端、集群节点和 Agent 的时钟已同步。ID 的时间精确到秒。即便带有新标记，时间戳仍须晚于恢复截止线。客户端时钟落后或在恢复同一秒内创建的 ID 可能收到 410。

## 集群恢复与复验

整个 Kubernetes 集群损坏时使用平台提供的控制面和业务数据备份。管理快照不能恢复 etcd、节点、外部数据库或持久卷。恢复到过去的 etcd 状态时，保持控制器停止并冻结外部提交。按平台流程处理版本回退、客户端缓存和业务数据一致性，核对真实现场。在启动控制器之前记录新的 UTC 恢复边界，避免把新快照里没有的旧请求当作新命令。

```bash
kubectl -n agentcd annotate lease agentcd-leader \
  "agentcd.io/restored-at=$(date -u +%Y-%m-%dT%H:%M:%SZ)" --overwrite
```

源码提供独立的节点故障和恢复演练。仅在 Linux 的专用 Docker 环境中执行。`make e2e-ha` 创建三节点 Kind 集群，检查副本实际分布，暂停并恢复主副本所在的工作节点，验证另一节点能独立处理原审批。`make e2e-ops` 自建临时 Kind 集群，强制停止控制器、临时收回事件权限、模拟接收端异常，并在该集群中删除和恢复管理数据。提供与测试节点匹配的 `AGENTCD_ETCDUTL_BIN` 时还会停止该节点内的控制面，替换 etcd 数据目录并校验恢复结果。该测试脚本只适用于自行创建的单节点 Kind 环境。

```bash
make e2e-ha
make e2e-ops
AGENTCD_ETCDUTL_BIN=/opt/etcd/etcdutl make e2e-ops
```

规模负载默认新增 256 个登记应用，实际部署其中 12 个，每轮并发保留 128 个普通审批，合计 4 轮，客户端并发为 12。分别使用 `AGENTCD_SCALE_APPS`、`AGENTCD_SCALE_RELEASES`、`AGENTCD_SCALE_GATES`、`AGENTCD_SCALE_ROUNDS`、`AGENTCD_SCALE_CLIENTS` 调整。积压清空后再执行一次冷备份，验证额外策略不会被覆盖，并补回一条工作流、一条请求回执和一条通知。详见[恢复验证](verification.md)。
