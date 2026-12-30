# High availability and recovery

Agents keep using one HTTPS endpoint. Distinguish controller failure, notification issues and lost state. A standby handles a failed leader. Restoring a snapshot moves management history back in time and requires verified data loss.

| Symptom | Inspect | Action |
| --- | --- | --- |
| Timeout, disconnect or `RECOVERING` | Service, Pods, Lease and identity | Wait for recovery and look up the original ID. |
| Open circuit without notification | Run incident, Warning receipt and incident lane | Inspect protection immediately and repair delivery independently. |
| `maintenance/…` Lease holder | Last restore digest and error | Keep replicas at zero. Correct the problem and resume the same snapshot. |
| Missing history or live mismatch | Management records, workload UIDs, external receipts and backup time | Freeze submissions and establish the loss boundary before selecting a backup. |
| One troubled application | Run issues, actions, gates, recovery lock and business evidence | Resolve that target first. |

[Platform telemetry](observability.md) helps compare leadership, recovery, review queues and delivery backlog. Restore management state from durable records. Verify the configured telemetry, registry and event receiver Secrets separately.

## Failover

The [deployment](../deploy/server.yaml) defaults to two replicas, one Service and a disruption budget. Check actual distribution across workers.

```bash
kubectl -n agentcd get deployment,pods,pdb -o wide
kubectl -n agentcd get lease agentcd-leader -o yaml
kubectl -n agentcd get endpointslices -l kubernetes.io/service-name=agentcd
kubectl -n agentcd logs -l app.kubernetes.io/name=agentcd --prefix --tail=50
agentctl identity get
```

The Lease holder has the form `PodIP/PodName/termID`. Lease duration is 10 seconds, renewal deadline six seconds and retry period one second. A graceful exit conditionally releases the Lease after stopping requests and workers. A crash requires expiry, election, recovery, verification of dispatched work and request retention checks. The lease duration is only part of the outage.

- `/healthz` reports process liveness. `/leaderz` succeeds only for the recovered leader. `/readyz` checks the serving path, including forwarding by a standby.
- Allow TCP 8443 between replicas, Kubernetes API access and enabled registry, telemetry and Webhook egress.
- Kubernetes may still route to a failed worker after election. Record election, first readable run, sustained endpoint availability and restored redundancy separately. EndpointSlice and forwarding updates take time. Investigate repeated loss of leadership and restart backoff on the old Pod.
- Check `agentctl request local`, `agentctl request get "$id"` and `agentctl run context "$run"`. Resume from the receipt. A new controller leader does not transfer the agent's control lease or extend its deadline.
- A Lease check and a workload write cannot form a cross-resource transaction. Verify requests that may already have reached Kubernetes before considering any retry.

## Certificate rotation

Cover `agentcd.agentcd.svc` and the actual client endpoint in the SAN. Replicas verify an identical leaf certificate. Establish client trust in the new chain, freeze submissions and settle in-flight work. Scale to zero as in the [cold backup](#cold-management-backup). Supply `AGENTCD_TLS_CERT`, `AGENTCD_TLS_KEY`, the image, cluster ID and existing optional configuration. Run `bash deploy/install.sh`. Verify both Pods, Lease and actual entry point. A mixed-certificate rolling update can stall at readiness.

## Recover application events

Use `retention_status.events` to inspect retained ranges and Webhook backlog. Resume each target at its last checkpoint and deduplicate by event ID. On `EVENT_CURSOR_EXPIRED` [reconcile the gap](autonomy.md#reconcile-a-retention-gap) before acknowledging.

Cold backups use `agentcd.io/management-v3` (and `verify-backup` / `restore` also accept v1.0.0 `agentcd.io/management-v2` snapshots). `DeliveryArchive` stores artifact identities, event and dead-letter pages and run summaries. `ReleaseTarget` stores references, tails, acknowledgements, proposals, epochs and delivery progress. `NotificationPolicy` and `NotificationDelivery` preserve declarative routing rules and per-destination Feishu/webhook delivery cursors and dead letters. Recheck proposal validity, claim leases, deadlines and external receiver receipts after restoration.

## Circuit notifications

`run_context.release.incident` records the circuit event. Address it immediately even if delivery is pending. Route incidents declaratively with [`NotificationPolicy`](maintenance.md#notification-policies-and-feishu) (signed Feishu bots or HTTPS webhooks, inspected per destination with `notification_status` / `notification_control`), or enable the legacy [event Webhook](maintenance.md#webhook-delivery) with `AGENTCD_EVENT_WEBHOOK=1`.

| Lane | Scope | Inspection and recovery |
| --- | --- | --- |
| `standard` | Matching ordinary application events | Default for `notification_status`/`notification_control` and `webhook_status`/`webhook_control` |
| `incident` | Matching circuit, recovery lock and failed recovery events | Pass `lane=incident` to those operations |

Each lane has its own worker, cursor, retries, dead letters and migration progress. Ordinary replay cannot hold up incidents. Arrival across lanes can differ from sequence order. Lost acknowledgements can duplicate delivery. See [Webhook recovery](autonomy.md#webhook-failure-and-recovery).

An `IncidentNotification` named after the run references its UID and handles Kubernetes Warnings. `status.event` tracks attempts, latest error, next retry and delivery time. A new leader repairs outstanding notifications. Expired Kubernetes Events with a confirmed receipt are not recreated.

```bash
kubectl -n agentcd get incidentnotifications \
  -o custom-columns='RUN:.metadata.name,PHASE:.status.phase,ERROR:.status.event.lastError'
kubectl -n agentcd get incidentnotification "$run" -o yaml
kubectl -n agentcd get events --field-selector reason=ReleaseCircuitOpened
agentctl notification status shop/catalog --lane incident
agentctl webhook status shop/catalog --lane incident
agentctl run context "$run"
```

## Cold management backup

The backup retains names, specs and state for all twelve management resource kinds (including `ManifestBundle`, `NotificationPolicy` and `NotificationDelivery` in `agentcd.io/management-v3`; older 11-kind `management-v3` and v1.0.0 `management-v2` snapshots remain readable for restore). **Treat the file as sensitive plaintext.** It can contain scripts, application configuration, policy and evidence. Store it encrypted with access controls. Use an explicit administrator kubeconfig. The operator needs read access to the Deployment, Pods, kube-system namespace, Lease and twelve resource types. Restore also requires updating the Lease, creating resources and writing status.

Freeze submissions and administrator changes to declarations and policy. Settle outstanding effects. Prefer an idle window. During shutdown protection and notification workers stop while absolute deadlines keep advancing. Check the cluster and choose a new file.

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

Backup verifies zero replicas, Pods, Lease and cluster identity. It compares UIDs and resource versions across two scans and publishes a complete file with mode 0600. The filesystem must support hard links and sync. Existing paths are preserved. Allow memory for validation. Store the reported SHA-256 and object counts separately in trusted storage. A digest alone cannot establish origin. For backup only, use the restart commands below after success.

## Restore management data

1. Keep the controller at zero. Confirm the original cluster, declarations, workload UIDs, Jobs, external receipts and any administrator changes. Establish an appropriate recovery point.
2. Retrieve the file and separately protected digest. `verify-backup` validates format, digest, inventory and cutoff offline. Verify application and external consistency independently. Compare the trusted digest before restore.
3. Existing objects must match exactly. Extra objects or conflicting state stop the operation. Preserve newer records and investigate differences.

```bash
agentcd verify-backup --file "$file"
# Set EXPECTED_SHA256 from the separately stored trusted digest.
agentcd restore --file "$file" --kubeconfig "$KUBECONFIG" \
  --cluster-id "$AGENTCD_CLUSTER_ID" --confirm-sha256 "$EXPECTED_SHA256"
```

After a full inventory check, the tool locks the Lease with `maintenance/<digest>` and creates missing objects only. On interruption preserve the lock and zero replicas. Resolve quota, storage or permission errors. Retry with the same file and digest. Only a continuation of this restore can complete missing status using the observed UID and resource version. The tool compares the full inventory again before recording the restore time and unlocking in one update.

Review pending dispatches, automatically resumed work and immediately expiring protection before restarting. Keep the controller offline if external effects or live workloads disagree with the snapshot.

```bash
kubectl -n agentcd scale deployment/agentcd --replicas=2
kubectl -n agentcd rollout status deployment/agentcd --timeout=180s
kubectl -n agentcd get lease agentcd-leader
agentctl identity get
agentctl app list
agentctl request list
```

With a scoped agent, check stable versions, recovery locks, unresolved actions and notifications. Recreated management objects can have new UIDs. Refresh application snapshots and previews. Resolve changed declarations or identities first. Workload objects, Secrets, RBAC, historical Events and external systems remain outside management restore.

## Requests after restore

Recorded requests replay their receipts first. Missing receipts dated at or before the restore cutoff return HTTP 410. A five-minute client clock allowance creates an overlap. During that period the server supplies `requestIdTag` for **new** requests. CLI and MCP handle it automatically. Raw HTTP clients read `GET /v1/whoami` and put the tag immediately after the UTC timestamp and first hyphen, before the unique suffix. This marker is independent of authentication.

The timestamp in the ID determines the overlap even after five minutes. For `REQUEST_ID_EXPIRED` check target history, live objects and external transactions. Never retrofit a marker or silently issue a different ID to replay the old action.

Synchronize the administrator, node and agent clocks. IDs are second-granular. A tagged ID must still be newer than the restore cutoff. A slow client or an ID generated in the same second can return 410.

## Cluster recovery and verification

For full cluster loss use the platform's control plane and workload backups. Management snapshots cannot recover etcd, nodes, databases or persistent volumes. For an older etcd state keep AgentCD stopped and submissions frozen. Follow platform procedures for revision rollback, client caches and data consistency. Verify live state and record a new UTC recovery boundary before starting the controller.

```bash
kubectl -n agentcd annotate lease agentcd-leader \
  "agentcd.io/restored-at=$(date -u +%Y-%m-%dT%H:%M:%SZ)" --overwrite
```

Use the source tests only on a dedicated Linux Docker environment. `make e2e-ha` freezes and restores the leader's worker in a three-node Kind cluster. `make e2e-ops` creates an isolated cluster, kills the controller, temporarily revokes event permission, simulates receiver faults and exercises data loss and restoration. With a compatible `AGENTCD_ETCDUTL_BIN` it also stops that disposable control plane and replaces its etcd data directory. Never apply this test procedure to another cluster.

```bash
make e2e-ha
make e2e-ops
AGENTCD_ETCDUTL_BIN=/opt/etcd/etcdutl make e2e-ops
```

The default scale fixture registers 256 additional apps, deploys 12 and runs four waves of 128 simultaneous approval gates with 12 clients. Configure `AGENTCD_SCALE_APPS`, `AGENTCD_SCALE_RELEASES`, `AGENTCD_SCALE_GATES`, `AGENTCD_SCALE_ROUNDS` and `AGENTCD_SCALE_CLIENTS` respectively. After draining it takes another cold backup, protects an extra policy and restores a missing run, request and notification. See [verification](verification.md).
