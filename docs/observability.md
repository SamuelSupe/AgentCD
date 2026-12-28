# AgentCD platform observability

Both controller replicas can export their own metrics, traces and structured logs through the OpenTelemetry Go SDK. Export is disabled by default. A Collector outage leaves circuit protection, approvals and delivery receipts intact. Your external agent uses its own credentials to read business data. AgentCD never queries that platform or dereferences evidence. See [gate decisions](progressive-delivery.md).

## Configure a receiver

The [Collector example](../examples/observability/collector.yaml) listens for OTLP/gRPC and OTLP/HTTP. Mount the DNS-matching certificate and private key in `/tls`. The debug exporter demonstrates connectivity. For production, configure durable destinations in all three pipelines and restrict receiver access. You can use any compatible existing Collector.

```bash
otelcol validate --config=examples/observability/collector.yaml
```

## Configure the controller

The deployment reads variables from the optional `agentcd-otel` Secret and mounts `agentcd-otel-tls` at `/otel-tls`. Edit the [environment file](../examples/observability/agentcd-otel.env). In an existing management namespace, use the receiver's trust root as `ca.crt`. For a publicly trusted certificate omit `OTEL_EXPORTER_OTLP_CERTIFICATE` and the second Secret.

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

If creating Secrets before [installation](operations.md), start the service normally. Configuration and certificates load on process start. Roll the controller after a change and check leadership. Use a dedicated Secret containing only the required `OTEL_*` variables. Keep header files private and out of version control.

| Variable | Behavior |
| --- | --- |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | A common endpoint such as `https://otel-collector.observability.svc:4318` enables all signals. HTTP appends `/v1/traces`, `/v1/metrics` and `/v1/logs`. |
| `OTEL_EXPORTER_OTLP_PROTOCOL` | Default `http/protobuf`. For `grpc` use the corresponding HTTPS endpoint on 4317 without a path. |
| `OTEL_EXPORTER_OTLP_METRICS_ENDPOINT` and equivalents | `METRICS`, `TRACES` and `LOGS` override shared settings. Signal-specific HTTP URLs require the full path. One endpoint alone enables that signal only. |
| `OTEL_TRACES_EXPORTER`, `OTEL_METRICS_EXPORTER`, `OTEL_LOGS_EXPORTER` | `none` disables a signal. Explicit `otlp` without an endpoint uses the SDK's local default. |
| `OTEL_SDK_DISABLED=true` | Disable all signals. With no exporter or endpoint configured there are no telemetry connections. |
| `OTEL_EXPORTER_OTLP_HEADERS` | SDK key-value headers, e.g. `authorization=Bearer%20…`. Keep credentials out of URLs and resource attributes. |
| `OTEL_EXPORTER_OTLP_CERTIFICATE` | Receiver CA. For mutual TLS configure the client certificate and key as well. |
| `OTEL_EXPORTER_OTLP_TIMEOUT`, `OTEL_METRIC_EXPORT_INTERVAL` | Milliseconds, 5,000 and 10,000 in the example. The timeout applies only to export. |
| `OTEL_TRACES_SAMPLER`, `OTEL_TRACES_SAMPLER_ARG` | For example `parentbased_traceidratio` and `0.1`. Sampling affects trace completeness. |
| `OTEL_SERVICE_NAME`, `OTEL_RESOURCE_ATTRIBUTES` | Default service name `agentcd`. Add non-sensitive environment labels. Keep `service.instance.id` distinct. |

Configure endpoints with `http://` or `https://` and no user information, query or fragment. Invalid endpoints, protocols or exporters block startup. See the [OTLP specification](https://opentelemetry.io/docs/specs/otel/protocol/exporter/).

### Mutual TLS and mixed protocols

Send metrics and logs over HTTPS and traces over gRPC. The CA verifies the receiver. Mount all three files from `agentcd-otel-tls`. Keep key material out of the environment. Add `client_ca_file: /tls/client-ca.crt` to the shared TLS configuration in the [Collector example](../examples/observability/collector.yaml) and mount the client issuer CA.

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

Install the client identity before enforcing it on the receiver. Roll the controller after rotation and verify all three signals from both replicas.

## Metrics and troubleshooting

Resources include `service.name`, `service.version`, `service.instance.id`, `k8s.cluster.name`, `k8s.namespace.name`, `k8s.pod.name` and SDK metadata. By default each process start gets a fresh instance ID. Aggregate rates or deltas for counters and the latest fresh point per instance for gauges. Names below omit the `agentcd.` prefix. Durations are measured in seconds.

| Metric | Interpretation |
| --- | --- |
| `controller.leader`, `controller.ready`, `leadership.acquisitions` | Leader status, engine readiness and elections. A healthy forwarding standby reports zero engine readiness. Check `/readyz` separately. |
| `controller.recovery.duration` | Leader recovery and first retention sweep by `success`. |
| `controller.queue.depth` | `active_targets`, `pending_commands`, `waiting_decisions`, `running_operations`, `protection_checks` and `dirty_targets` overlap. Never sum them as releases. |
| `reconcile.duration`, `reconcile.errors` | Full versus triggered passes by `full`. Failures identify `stage`. |
| `api.requests`, `api.request.duration` | Leader requests by method, route template and status. Probes and standby forwarding avoid duplicate counts. |
| `client.requests`, `client.request.duration` | `kubernetes`, `lease` or `relay` by method and status. Zero means no response. Duration ends at headers or transport failure. |
| `commands`, `command.duration` | Category and accepted, rejected or replayed commands. Accepted work can fail asynchronously. |
| `run.transitions`, `runs`, `run.duration` | Committed state or control transitions, finished strategies, outcomes and elapsed time. Compare `Restored` and `Promoted` separately. |
| `operations`, `operation.duration` | Worker attempts by action, result and recovery. One logical operation can produce multiple observations. |
| `incidents`, `rollback.duration` | Circuit reason and action, rollback duration by state and automatic flag. |
| `notification.pending`, `notification.attempts`, `notification.attempt.duration` | Pending Kubernetes Warnings and delivery attempts by `sink` (`event` or `event_webhook`) and `success`. |
| `events.published` | Confirmed event writes. Check durable cursors for consumption. |
| `events.webhook.pending`, `events.webhook.dead` | Pending and dead letters across both lanes of legacy `agentcd-event-webhook`, excluding pull subscriptions and Kubernetes Warnings. |
| `events.webhook.oldest` | Maximum age from event creation for legacy webhook delivery, zero when empty. |
| `events.policy.pending`, `events.policy.dead`, `events.policy.oldest` | Pending count, dead-letter count and maximum event age across all `NotificationPolicy` destinations (`feishu` and `webhook`) and both lanes. |
| `events.delivery_lag.duration` | Time until successful delivery, including replay and migration. |
| `patrol.checks` | Checks by mode and status. Investigate `Drifted`, `Unhealthy` and `Unknown`. |
| `retention.removed`, `retention.sweep.duration` | Confirmed deletions by kind and sweep duration by success. Concurrent changes defer cleanup. |
| `registry.syncs`, `registry.sync.duration`, `registry.versions` | Sync result, latency and added or rejected versions. Timed-out scans can partially succeed. Unchecked tags are excluded. |
| `go.goroutines`, `go.heap.alloc` | Per-process goroutines and allocated Go heap bytes. |

Confirm fresh samples from both replicas and one writable leader. A growing command queue with rising Kubernetes latency warrants an API server check. For only `waiting_decisions`, inspect review deadlines. Compare Warning backlog to `IncidentNotification.status.event` and Webhook backlog to `webhook_status` per lane. Missing telemetry warrants a Collector and export path check first.

Read `agentcd.events.policy.*` and `agentcd.events.webhook.*` from the current leader. Alert on dead letters. Investigate a growing queue when oldest age exceeds your target. Successful-delivery latency misses a wholly unavailable receiver. Check [receiver recovery](autonomy.md#webhook-failure-and-recovery) (`notification_status` / `webhook_status`), including the head, isolation reasons and replay progress. Interpret temporary gaps with leader readiness.

## Traces and logs

The service accepts W3C `traceparent`. Metrics-only export can include sampled upstream trace and span IDs in exemplars without adding labels. Traces use route templates, `agentcd.command` and asynchronous spans such as `agentcd.operation deploy`. Persisted parent context preserves correlation across restarts. Independent reviews have their own command spans, joined by `agentcd.run.id`. Search for `agentcd.release.incident` and inspect the associated run.

Only predefined structured events are exported. Request bodies, tokens, scripts, reasons, raw errors, evidence references and Pod environments are excluded. Run IDs stay in logs and traces. External baggage and tracestate are never persisted in Kubernetes. Normal process diagnostics still use stderr.

The SDK batches and retries exports. All signals drain concurrently within four seconds on shutdown. Samples can be lost during an outage. Use management records for durable audit and execution facts. SDK failures produce rate-limited local diagnostics. Check protocol, path, CA, clocks and receiver logs.

## Local verification

Provide absolute paths to the Collector and Distribution registry binaries. A disposable Kind cluster verifies both TLS protocols, reconnection, log correlation and registry intake with demo data.

```bash
AGENTCD_OTELCOL_BIN=/path/to/otelcol \
AGENTCD_REGISTRY_BIN=/path/to/registry \
make e2e-platform
```
