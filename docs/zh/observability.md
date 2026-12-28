# AgentCD 平台可观测性

`agentcd` 控制器通过 OpenTelemetry Go SDK 向 Collector 单向发送平台自身的指标、链路和结构化日志。两个副本各自上报，默认关闭。Collector 停机不改变熔断、审批或投递回执。业务观测由外部 Agent 用自己的凭据查询。控制器不读回遥测，不访问外部证据引用。见[外部决策流程](progressive-delivery.md)。

## 配置接收端

[Collector 示例](../../examples/observability/collector.yaml)同时监听 OTLP/gRPC 和 OTLP/HTTP。接收端需要在 `/tls` 挂载匹配服务 DNS 名的证书和私钥。示例用 `debug` 导出器验证连通性，生产环境请在三条 pipeline 中配置自己的存储端，并限制接收端访问范围。使用兼容的现有 Collector 时，可直接配置控制器。

```bash
otelcol validate --config=examples/observability/collector.yaml
```

## 配置控制器

部署清单从可选 Secret `agentcd-otel` 读取环境变量，将 `agentcd-otel-tls` 挂载到 `/otel-tls`。先按现场修改[环境文件](../../examples/observability/agentcd-otel.env)。以下命令适用于已创建 `agentcd` 命名空间的集群。`ca.crt` 是接收端的信任根。使用受信任的公共证书时，可去掉 `OTEL_EXPORTER_OTLP_CERTIFICATE` 和第二个 Secret。

```bash
kubectl -n agentcd create secret generic agentcd-otel \
  --from-env-file=examples/observability/agentcd-otel.env \
  --dry-run=client -o yaml | kubectl apply --server-side -f -
kubectl -n agentcd create secret generic agentcd-otel-tls \
  --from-file=ca.crt=./ca.crt \
  --dry-run=client -o yaml | kubectl apply --server-side -f -
kubectl -n agentcd rollout restart deployment/agentcd
kubectl -n agentcd rollout status deployment/agentcd --timeout=180s
```

如在首次安装前创建 Secret，按[安装手册](operations.md)启动服务即可。配置和证书在启动时读取。Secret 变更后滚动重启，并留意主备切换。使用专用 Secret，只放所需的 `OTEL_*` 键。通过环境文件传入请求头时，应限制该文件的读取权限，不要提交到仓库。

| 设定 | 行为 |
|---|---|
| `OTEL_EXPORTER_OTLP_ENDPOINT=https://otel-collector.observability.svc:4318` | 为三个信号启用通用端点。HTTP 下在基础路径后添加 `/v1/traces`、`/v1/metrics`、`/v1/logs` |
| `OTEL_EXPORTER_OTLP_PROTOCOL=http/protobuf` | 默认二进制 Protobuf。使用 gRPC 时改为 `grpc` 和对应的 `https://…:4317`，无需路径 |
| `OTEL_EXPORTER_OTLP_METRICS_ENDPOINT` 等 | `METRICS`、`TRACES`、`LOGS` 单独设置时优先于通用值。独立 HTTP 地址要写完整路径。只提供一个信号的端点就只启用该信号 |
| `OTEL_TRACES_EXPORTER`、`OTEL_METRICS_EXPORTER`、`OTEL_LOGS_EXPORTER` | 可分别设 `none` 停用、`otlp` 启用。明确启用且未指定端点时使用 SDK 的本地默认地址 |
| `OTEL_SDK_DISABLED=true` | 全部关闭。未配置端点或显式导出器时默认不创建出站连接 |
| `OTEL_EXPORTER_OTLP_HEADERS` | SDK 的键值头配置，可使用 `authorization=Bearer%20…`。不要把口令放进 URL 或资源属性 |
| `OTEL_EXPORTER_OTLP_CERTIFICATE` | 接收端 CA 文件。双向 TLS 另设 `OTEL_EXPORTER_OTLP_CLIENT_CERTIFICATE` 和 `OTEL_EXPORTER_OTLP_CLIENT_KEY` |
| `OTEL_EXPORTER_OTLP_TIMEOUT`、`OTEL_METRIC_EXPORT_INTERVAL` | 毫秒。示例为 5000 和 10000。超时只作用于遥测导出 |
| `OTEL_TRACES_SAMPLER`、`OTEL_TRACES_SAMPLER_ARG` | 例如 `parentbased_traceidratio` 与 `0.1`。采样会影响能否找到完整链路 |
| `OTEL_SERVICE_NAME`、`OTEL_RESOURCE_ATTRIBUTES` | 服务名默认 `agentcd`。可补充非敏感的环境标识。勿在所有副本上固定同一 `service.instance.id` |

可为多种信号分别指定协议和接收端。AgentCD 要求配置的地址带 `http://` 或 `https://`，不接收 URL 用户信息、查询或片段。未支持的导出器、协议或无效地址会阻止新进程启动。HTTP 路径和环境变量约定见 [OpenTelemetry OTLP 规范](https://opentelemetry.io/docs/specs/otel/protocol/exporter/)。

### 双向 TLS 与混合协议

下面的示例让指标和日志走 HTTPS，链路走 gRPC。将这些行合并到控制器的 `agentcd-otel` 环境文件。`OTEL_EXPORTER_OTLP_CERTIFICATE` 用于验证接收端，另两个文件为控制器的客户端身份。三个文件均从 `agentcd-otel-tls` 挂载，私钥不要放入环境文件。在 [Collector 示例](../../examples/observability/collector.yaml)共用的 `tls` 配置下增加 `client_ca_file: /tls/client-ca.crt`，并挂载签发客户端证书的 CA。

```dotenv
OTEL_EXPORTER_OTLP_PROTOCOL=http/protobuf
OTEL_EXPORTER_OTLP_ENDPOINT=https://otel-collector.observability.svc:4318
OTEL_EXPORTER_OTLP_TRACES_PROTOCOL=grpc
OTEL_EXPORTER_OTLP_TRACES_ENDPOINT=https://otel-collector.observability.svc:4317
OTEL_EXPORTER_OTLP_CERTIFICATE=/otel-tls/ca.crt
OTEL_EXPORTER_OTLP_CLIENT_CERTIFICATE=/otel-tls/client.crt
OTEL_EXPORTER_OTLP_CLIENT_KEY=/otel-tls/client.key
OTEL_EXPORTER_OTLP_COMPRESSION=gzip
```

接收端要求客户端证书时，先给控制器配置证书与私钥，再启用接收端验证。更换证书后滚动重启控制器，核对两个副本的三类信号是否都到达。

## 指标与排查

每个资源包含 `service.name`、`service.version`、`service.instance.id`、`k8s.cluster.name`、`k8s.namespace.name`、`k8s.pod.name` 和 SDK 信息。实例标识默认每次进程启动重新生成。以集群维度聚合时，对计数器使用增量或速率，对 Gauge 使用各实例最新且未过期的点。下表省略统一前缀 `agentcd.`，耗时直方图单位均为秒。

| 指标 | 解释与维度 |
|---|---|
| `controller.leader`、`controller.ready`、`leadership.acquisitions` | 是否持有主角色、主引擎能否执行、选主次数。备用副本可正常转发时 `controller.ready` 仍为 0。`/readyz` 独立反映服务入口是否可用 |
| `controller.recovery.duration` | 主引擎恢复和首次留存清理耗时，按 `success` 区分 |
| `controller.queue.depth` | `queue` 取 `active_targets`、`pending_commands`、`waiting_decisions`、`running_operations`、`protection_checks`、`dirty_targets`。各项可能重叠，不要相加当作发布数 |
| `reconcile.duration`、`reconcile.errors` | 按 `full` 区分周期和唤醒协调。错误按 `stage` 区分命令与目标 |
| `api.requests`、`api.request.duration` | 主副本匹配到的 API 路由，按 `http.request.method`、`http.route` 和 `http.response.status_code`。取首个正式响应码，直接写响应体默认 200。探针和备用转发不会重复计入 |
| `client.requests`、`client.request.duration` | 按 `component` 区分 `kubernetes`、`lease`、`relay`。含请求方法和状态码。没有 HTTP 响应时为 0，耗时截至收到响应头或传输失败 |
| `commands`、`command.duration` | 命令类别与 `accepted`、`rejected`、`replayed`。命令被接受后仍可能在后台失败 |
| `run.transitions`、`runs`、`run.duration` | 已提交的任务状态或控制模式转换，以及完成的策略、结果和从创建到结束的耗时。`Restored` 与 `Promoted` 分开统计 |
| `operations`、`operation.duration` | 单次工作线程执行，包含动作、结果和 `recovering`。恢复重试可能导致同一逻辑操作有多次观察 |
| `incidents`、`rollback.duration` | 熔断原因和动作。回退耗时从开始执行回退到结束，按状态和 `automatic` 区分 |
| `notification.pending`、`notification.attempts`、`notification.attempt.duration` | 待发送、在途或等待重试的 Kubernetes Warning 数。尝试次数和耗时按 `sink=event`（Warning）或 `sink=event_webhook`（统一事件投递）以及 `success` 分组 |
| `events.published` | 控制器确认写入的应用事件数。消费进度以持久化游标为准 |
| `events.webhook.pending`、`events.webhook.dead` | 旧版 `agentcd-event-webhook` 所有应用两条通道的待投递与死信事件总数，包含熔断和恢复失败事件，不含拉取订阅或 Kubernetes Warning |
| `events.webhook.oldest` | 旧版 Webhook 待投递事件的最大等待秒数，从事件生成时计，无积压为 0 |
| `events.policy.pending`、`events.policy.dead`、`events.policy.oldest` | 所有 `NotificationPolicy` 目的地（`feishu` 与 `webhook`）两条通道的待投递数、死信数与最大等待秒数 |
| `events.delivery_lag.duration` | 事件生成至一次成功 Webhook 投递的延迟直方图，单位秒，包含重放和迁移 |
| `patrol.checks` | 后台巡检次数，按 `mode` 与 `status` 分组。关注 `Drifted`、`Unhealthy`、`Unknown` |
| `retention.removed` | 确认已删除的管理资源数，按 `kind` 分组。业务配置与其管理绑定分开处理 |
| `retention.sweep.duration` | 保留策略清理一轮的秒数，按 `success` 分组。目标发生并发变化会留待下轮复核 |
| `registry.syncs`、`registry.sync.duration`、`registry.versions` | 轮询结果、耗时和新增或拒绝的版本数量。超时轮次可能已有部分登记成功，未核验的标签不计为拒绝。同一冲突可能在多次扫描中被拒绝 |
| `go.goroutines`、`go.heap.alloc` | 各进程的 goroutine 数和 Go 堆对象字节数 |

先确认两个副本持续输出数据，再查看是否有一个可写主副本。若 `pending_commands` 持续增长，同时 Kubernetes 请求耗时上升，优先检查 API Server。若只有 `waiting_decisions` 增长，结合 `run context` 检查评审期限。Warning 积压应对照 `IncidentNotification.status.event`，Webhook 积压应分别查看 `webhook_status` 的 `standard` 和 `incident` 通道。没有新遥测样本时应先检查 Collector 与导出路径。

从当前主副本读取 `agentcd.events.policy.*` 与 `agentcd.events.webhook.*`。建议死信非零就通知，最久等待超过接收端约定时限且队列持续增长时排查。单独观察成功延迟可能漏掉全部失败的接收端。用 `notification_status` 或 `webhook_status` 查看每个目标的积压、首条事件、隔离原因和恢复进度。切主后的短暂空值应结合主副本就绪情况判断。详见[处置流程](autonomy.md#webhook-失败与恢复)。

## 链路与日志

入口接受 W3C `traceparent`。只导出指标时，已采样的上游 Trace ID 和 Span ID 仍可随指标样本（exemplar）导出，不会增加指标标签。启用链路时，服务端 Span 使用路由模板命名。发布请求下有 `agentcd.command` 和异步的 `agentcd.operation deploy` 等操作。控制器在请求与目标记录里持久化父上下文，重启后继续关联。独立评审请求有自己的命令 Span，使用 `agentcd.run.id` 关联同一发布。确认提交、回退、熔断、选主、恢复、登记同步和通知都有结构化事件。可在日志中按 `agentcd.release.incident` 定位原因，再用任务 ID 查询现场。

仅导出预定义的结构化事件。请求体、Token、任务模板内容、人工理由、原始错误正文、外部证据引用和 Pod 环境不写入遥测。任务 ID 只用于日志和链路。不会把外部 baggage 或 tracestate 持久化到集群。常规进程日志仍保留在标准错误流。

批处理、周期导出及重试由 SDK 执行。进程退出时三种信号并发排空，使用 4 秒超时预算。接收端故障时可能丢失样本，无法保证每条事件都送达。持久化执行事实和审计仍查管理资源。SDK 异常只在本地输出限频后的通用提示。若配置错误，先核对协议、路径、CA 和时钟，再查看接收端日志。

## 本地验收

在 Linux 环境准备官方 `otelcol` 和 OCI Distribution `registry` 可执行文件，使用绝对路径。`make e2e-platform` 创建一次性 Kind 集群，在专用网络上启动接收端，分别验证 TLS HTTP/protobuf 和 TLS gRPC、断连恢复、日志关联与制品接入。验收数据来自测试应用，业务指标为模拟值。

```bash
AGENTCD_OTELCOL_BIN=/path/to/otelcol \
AGENTCD_REGISTRY_BIN=/path/to/registry \
make e2e-platform
```
