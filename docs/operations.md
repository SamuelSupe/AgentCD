# Installation and operations

Version 1.2.3 supports fresh installations and in-place upgrades from 1.2.2, 1.2.1, 1.2.0, 1.1.6, 1.1.5, 1.1.4, 1.1.3, 1.1.2, 1.1.1, 1.1.0 or 1.0.0. In-place migration from prerelease state is unsupported.

## Choose a distribution

- For a local cluster, use the source tree on Linux. `make demo` prepares a standalone orders service. `make demo-agent` starts with empty `shop/catalog` and `shop/shipping` applications. `make e2e` creates and deletes two isolated clusters. These use dedicated kubeconfigs. See [quickstart](quickstart.md).
- Each [Linux bundle](https://github.com/SamuelSupe/AgentCD/releases/tag/v1.2.3) includes `bin/agentcd`, `bin/agentctl`, a controller image, `THIRD_PARTY_NOTICES.txt`, manifests, examples, docs, both English skills and `openapi.json`, `tools.json` and `tools-all.json`. Match the client and node architecture. For mixed clusters provide matching node images or your own multi-architecture registry reference.
- The skills archive contains `agentcd-cli` and `agentcd-mcp` with `SKILL.md` and `agents/openai.yaml`. Install the desired directory intact. The skills require the CLI or a connected MCP server.
- Build scripts, cluster fixtures, tests and website sources ship in the source archive. The offline controller bundle excludes Kind nodes, gateway controllers, application images and test tools. Replace local demo tags and simulated business values before deployment.

## Verify and load

`make package-all` builds the Linux bundles, source, skills, static site, both tool schemas and OpenAPI in `dist/`. Building the website requires Node.js 20+, npm and Python 3.9+. With all release files present, run `sha256sum -c agentcd-1.2.3-SHA256SUMS`. For a single archive, get its `.sha256` file from a trusted channel. The checksum detects corruption.

This example uses Linux ARM64. Substitute `amd64` for AMD64. Verify the inner contents after extraction. `images/image.txt` specifies the image tag in the bundle.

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

Make the image available to the target nodes. For existing Kind clusters use `kind load docker-image "$AGENTCD_IMAGE" --name "$KIND_CLUSTER"` with the cluster name without a context prefix. For a private registry import the image, set a pullable reference and provide pull credentials separately. `make image` defaults to `agentcd:1.2.3`. The manifest uses `IfNotPresent`.

## Install into an existing cluster

Verify the kubectl context. The installer needs CRD, RBAC, namespace, workload and TLS Secret access plus read access to management Leases, Pods and EndpointSlices. Assign a distinct stable `AGENTCD_CLUSTER_ID` per cluster. By default the ClusterIP Service is `agentcd.agentcd.svc:443`. Certificate SANs must cover `agentcd.agentcd.svc` and the actual DNS name or IP used by clients. Substitute real certificate paths.

```bash
kubectl config current-context
export AGENTCD_CLUSTER_ID=shop-staging
export AGENTCD_TLS_CERT=/etc/agentcd/tls.crt
export AGENTCD_TLS_KEY=/etc/agentcd/tls.key
bash deploy/install.sh
kubectl -n agentcd get deployment,service,pod
kubectl -n agentcd get releasetargets,workflowruns,resourcebindings
```

The installer waits for [twelve CRDs](../deploy/crds.yaml), applies [RBAC](../deploy/rbac.yaml) and installs [two replicas and a disruption budget](../deploy/server.yaml). Omit both TLS variables when `agentcd/agentcd-tls` already exists. The replicas share a leaf certificate. Schedule downtime for [rotation](resilience.md#certificate-rotation). The demo generates a seven-day self-signed certificate for isolated use.

| Setting | Default | Purpose |
| --- | --- | --- |
| `AGENTCD_IMAGE` | Required | A controller image the nodes can access |
| `AGENTCD_CLUSTER_ID` | Required | Stable identity in client records and identity responses |
| `AGENTCD_RETENTION` | `720h` | Request deduplication window. Integer followed by h, m or s |
| `AGENTCD_MAINTENANCE_INTERVAL` | `1h` | History and artifact cleanup interval, minimum 5 seconds |
| `AGENTCD_EVENT_WEBHOOK` | `0` | Set to `1` for legacy `agentcd-event-webhook` and `destination.json`. Specify a target allowlist. See [delivery recovery](autonomy.md#webhook-failure-and-recovery) |
| `AGENTCD_NOTIFICATION_SECRETS` | `0` | Set to `1` to bind optional control-plane-only Role `agentcd-notification-secrets` (`get` Secrets in namespace `agentcd` only) for dynamic `NotificationPolicy` Secret resolution |
| `AGENTCD_NOTIFICATION_SECRETS_DIR` | Empty | Passes `-notification-secrets-dir` to read destination credentials via `os.OpenRoot` from a read-only mounted directory instead of Kubernetes Secrets API |
| `AGENTCD_NOTIFICATION_ALLOWED_HOSTS` | Empty | Passes `-notification-allowed-hosts` (comma-separated exact hosts or `.suffix` domains) to allow private-CA Feishu gateways or constrain webhook egress alongside built-in SSRF checks |
| `AGENTCD_HUMAN_PREFIXES` | Empty | Passes `-human-prefixes` (comma-separated TokenReview username prefixes such as `oidc:`) to classify verified human operators for `approval.requireHuman: true`; `system:serviceaccount:*` is always excluded |
| `AGENTCD_HUMAN_GROUPS` | Empty | Passes `-human-groups` (comma-separated TokenReview groups such as `sre-humans`) to classify verified human operators; `system:serviceaccounts*` groups are always excluded |
| `AGENTCD_JOB_TTL` | `86400` | Seconds to retain finished template Jobs. Zero disables TTL |
| `AGENTCD_REGISTRY` | `0` | Set to `1` for `agentcd-registry` and `sources.json`. A `verifyOnly` source skips tag polling |
| `agentcd-otel`, `agentcd-otel-tls` | Optional | Standard `OTEL_*` variables and certificates under `/otel-tls` |
| `-audience` | `agentcd` | TokenReview audience |
| `-poll` | `500ms` | Active reconciliation interval, minimum 50 ms |
| `-namespace` | `agentcd` | Management namespace. Adjust manifests and bindings together |

### Platform telemetry and registries

Configure the [OTLP exporter](observability.md), [registry sources](onboarding.md) and declarative [`NotificationPolicy`](maintenance.md#notification-policies-and-feishu) (see [production-feishu.yaml](../examples/notifications/production-feishu.yaml)) independently. Static Secrets load on startup; dynamic `NotificationPolicy` Secrets resolve on demand with a 30-second cache strictly inside the `agentcd` control-plane namespace (never grant AgentCD Secret permissions in workload namespaces). Roll the controller after changing startup Secrets, then recheck the Lease and receivers. Preserve enabled OTLP, notification, [event Webhook](maintenance.md#webhook-delivery) and registry options when reinstalling. Ordinary events and incidents have separate delivery lanes.

## Authorize one application

Installing AgentCD alone grants no application access. Configure three layers per workload namespace. See the [orders policy](../examples/shop/access.yaml).

1. Bind `agentcd-application` in the workload namespace to the management namespace's `agentcd` ServiceAccount. It can operate supported objects, read status, Pods and endpoints and delete created objects for rollback. Narrow it where possible. It cannot read Secret data. Versioned configuration cleanup requires a separate `agentcd-config-retention` binding. See [cleanup conditions](maintenance.md#configuration-and-bindings).
2. Issue a distinct ServiceAccount to the external agent. Match its TokenReview username, namespace, application, actions, resource names, images, Ingress hosts and replica limits in a management `ReleasePolicy`. Unmatched requests are denied. Inspect overlapping grants. The role excludes workload logs and diagnostic events.
3. Use separate Job identities. Register names, purposes, digest-pinned images, interpreters, scripts and service accounts under `jobs` in the granting rule. Agents select an allowed name.

The complete orders example also needs images, an application Secret and an ingress controller. `make demo` prepares these. Applying only `access.yaml` lets you verify identity and policy.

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

The example address needs cluster DNS. From outside the cluster, run `kubectl -n agentcd port-forward service/agentcd 8443:443` separately. Use `https://localhost:8443` if the certificate covers localhost. Trust the correct CA. Mount rotating audience-bound tokens or refresh the token file through an authorized issuer. The CLI rereads it on each request.

### Grant cluster access to a template

Ordinary templates omit the token. Direct access needs `direct: true`, an exact `boundTarget`, a dedicated account and minimal RBAC. The [example binding](../examples/shop/direct-access.yaml) grants only `get` for Deployment `shop/orders`. Administrators register the [check](../examples/shop/direct-check.sh). Direct actions and migrations need external receipts.

Templates, parameters, configuration, IDs and evidence references can appear in custom resources. Keep credentials in Secrets and out of these fields, logs and task output. See [Job templates](workflows.md#registered-job-templates).

## Failover and maintenance

The default Deployment uses `RollingUpdate` with two replicas.

- **From 1.2.2, 1.2.1, 1.2.0, 1.1.6, 1.1.5, 1.1.4, 1.1.3, 1.1.2 or 1.1.1**, load the 1.2.3 image and set `AGENTCD_IMAGE`. Keep the original cluster ID, namespace and enabled options (and set `AGENTCD_HUMAN_PREFIXES` / `AGENTCD_HUMAN_GROUPS` if enabling human-gated [stateful delivery](stateful.md)). Run `bash deploy/install.sh` from the new bundle. It applies the 12 CRDs (including `ManifestBundle`) and updated RBAC before rolling out the controller. Wait for both replicas to finish upgrading, then update `agentctl` and restart MCP sessions. The `management-v3` backup format remains backward-compatible with older 11-kind `management-v3` and `management-v2` snapshots.
- **To enable stateful delivery, `ManifestBundle`, HPA/KEDA or delegated environments**, apply the 1.2.3 CRDs and RBAC first. Bind optional ClusterRoles (`agentcd-autoscaling`, `agentcd-bundle-retirement` or custom scoped bundle roles) only where needed, and configure `-human-prefixes` / `-human-groups` before setting `approval.requireHuman: true`. See [Stateful delivery and ManifestBundle](stateful.md).
- **To enable idle-slot delayed scale-down**, apply the 1.1.6+ CRDs and roll out both controller replicas before declaring `spec.idleSlot` on `DeliveryApplication`. Ensure release actors hold `scale` and `ready` grants on both Deployment slots so cold rollbacks can scale the superseded slot back up before cutting traffic.
- **To enable rebaselining**, grant `rebaseline` explicitly in the target's `ReleasePolicy`. Existing grants and adoption records remain valid. See the [rebaselining procedure](onboarding.md#rebaseline-an-adopted-application).
- **To [share an artifact pin](onboarding.md#share-a-pin-with-an-init-container)**, upgrade to 1.1.3 or later before adding `initContainer` alongside `versionEnv` in `DeliveryApplication.spec.rebaseline`. The 1.1.2 CRD lacks this field. Read the application back and verify that Kubernetes retained the loader name before requesting a preview.
- **For [template reconciliation](onboarding.md#reconcile-an-adopted-template)**, apply the matching CRDs, upgrade both controller replicas and the CLI, then restart MCP sessions. Version 1.1.3 lacks `spec.templateReconciliation`. Read the field back and verify `agentctl schema app_reconcile_template`. Grant `reconcileTemplate` explicitly for the original Deployment. Existing grants do not enable this operation. Workload Secret access stays disabled by default. For telemetry, add only the [role granting `get` on the named Secret](onboarding.md#authorize-the-operation) in the workload namespace.
- **For [exec probes](onboarding.md#review-an-exec-startup-probe)**, upgrade to 1.1.5 first. The 1.1.4 CRDs and binaries lack digest support. Deploy the updated controller under a distinct image tag. Verify that Kubernetes retained `spec.templateReconciliation.execStartupProbe.digest` before previewing. Keep `pods/exec` out of the controller’s permissions.
- **From 1.1.0**, follow the same steps. If you copied the checkout hook example, include `checkout-hook-creds` in the rule's `resources.Secret` list.
- **From 1.0.0** apply the 1.2.3 CRDs and RBAC before rolling the controller. The installer applies them in this order. Restore still accepts `management-v2` snapshots.
- `/healthz` checks the process. `/readyz` also checks standby access to the leader. `/leaderz` succeeds only on a recovered leader. Check `kubectl -n agentcd get deployment,pod,lease` and `agentctl identity get`. Recover lost responses by original ID. Control leases and protection deadlines keep running.
- Use `agentcd backup`, `verify-backup` and `restore` for [cold backups](resilience.md#cold-management-backup) in the same cluster. Protect workload resources, keys, RBAC and external effects separately.
- Request retention checks run on startup and hourly. A cutoff is persisted before deletion. Active and unresolved work retains its requests. Monitor `retention status`, Kubernetes storage and [OTLP metrics](observability.md). The [retention policy](maintenance.md#retention-policy) handles history, plan revisions, delivered incidents and eligible bindings. Versioned ConfigMaps are retained by default.

### Production checks

- Configure [artifact protection and independent identities](autonomy.md). Start with `monitor`. Before `enforce`, pin stable and rollback images by digest, verify registry access and retain versioned config.
- Monitor `events.policy.dead` / `events.policy.oldest` and `events.webhook.dead` / `events.webhook.oldest`. Check `agentctl notification preview NAMESPACE/APP` and `agentctl notification status NAMESPACE/APP` (plus `agentctl webhook status NAMESPACE/APP` for legacy webhooks), repeating with `--lane incident`. Dead letters remain until successful redelivery. Alert on backlog and storage. Deduplicate at the receiver by original ID.
- Change windows, approvals and claims never extend gate deadlines. Preauthorize the on-call subject for takeover, resource actions and rollback. Exercise recovery on an uncached worker.

### Enable progressive delivery

Register a `DeliveryApplication` and `ReleasePolicy`. Blue-green uses primary and preview Services. Percentage canaries also require Gateway API v1, a programmable Gateway and a compatible controller. Restrict HTTPRoutes, Services, Gateways, hosts, weights and sources. Choose [initial release](applications.md) or [adoption](onboarding.md).

Inspect `agentctl app inspect NAMESPACE/APP` and `agentctl release plan NAMESPACE/APP --release-version VERSION`. Give the external agent its own [observation tools](progressive-delivery.md) with minimal read access. Keep observability query credentials out of the controller. Allow egress for Kubernetes, replica forwarding and enabled OCI, Webhook and OTLP destinations.

## Circuit alerts and response

Before selecting `rollback` for `onDecisionTimeout` or `onBreach`, grant recovery permissions. For `pause`, arrange authorized on-call coverage. Keep clocks synchronized. Allow time for coordination, verification of outstanding writes, draining and recovery.

The controller persists `release.incident` and a `release.circuit_opened` event. `IncidentNotification.status.event` tracks a separate Kubernetes Warning receipt. Check the incident lane for open circuits, recovery locks and failed recovery. Notification failures do not delay protection.

```bash
kubectl -n agentcd get incidentnotifications
kubectl -n agentcd get incidentnotification "$run" -o jsonpath='{.status}'
kubectl -n agentcd get events --field-selector reason=ReleaseCircuitOpened --watch
agentctl run context "$run" | jq '{finished,runState,blockingOperations,issues,release,actions}'
agentctl run context "$run" --cursor "$cursor" --until action --wait-seconds 20
agentctl notification status shop/catalog --lane incident
agentctl webhook status shop/catalog --lane incident
```

Use the run from the event and the cursor from `run_context` or `run_watch`. Webhook status requires `delivery` on the target. See [circuit notifications](resilience.md#circuit-notifications).

## Troubleshooting

| Symptom | First check | Response |
| --- | --- | --- |
| Lost receipt | `agentctl request get --view unresolved`, `--view recent` or `agentctl request local` | Look up the ID. Retry only the same ID and body. |
| `DECISION_TIMEOUT` | Protection, incident and recovery state | Check automatic restoration or take over a paused run with authorization. |
| External observations unavailable | Source, actual version and deadline | Recover external visibility or roll back. Readiness alone cannot justify an advance. |
| 401 or 403 | Token, audience, policy and RoleBinding | Review agent and execution identities separately. |
| Persistent `Draining` | Blockers, Job UID, Pods, cancellation and stop status | Wait for termination or [verify the effect](workflows.md#resolve-outstanding-operations) as an authorized successor. |
| `RESOURCE_DRIFT` or `UID_CHANGED` | `agentctl target get`, live objects, recorded changes | Identify external writes or a replacement before intervening. |
| `OWNERSHIP_CONFLICT` | `kubectl -n agentcd get resourcebindings` and both targets | Verify quiescence, identity and a migration plan first. |
| Missing logs | Job, Pods and log rotation | Check retained structured results and external records. Never replay an unknown effect as a failure. |
| Rollback failed | `run.rollback.cursor` and failed `undoOf` | Resolve conflicts and permissions. Resume the latest run with a fresh recovery intent. |

Use `kubectl -n agentcd logs deploy/agentcd --tail=100` for service logs. Resolve active runs and standalone Jobs before scaling down. Accepted Jobs and Deployments can outlive the controller. Preserve CRDs during normal maintenance. Remove a disposable demo only with its printed, cluster-specific cleanup command.
