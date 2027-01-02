# Stateful delivery and ManifestBundle

Version 1.2.0 extends AgentCD beyond stateless Deployments to cover human-gated stateful workloads (`StatefulSet`, Operator-managed `CustomResource`, `DaemonSet`) and OCI-backed infrastructure manifests (`ManifestBundle`) while preserving the control plane's core safety boundaries.

## Two-track delivery model

AgentCD separates workload rollouts from static cluster manifests using two tracks backed by the same durable state machine, approvals, control epochs, inbox, notifications and cold backup:

| Track | CRD | Workloads & scope | Execution strategy |
| --- | --- | --- | --- |
| Track A | `DeliveryApplication` | `Deployment`, `StatefulSet`, Operator `CustomResource`, `DaemonSet` | `blueGreen` / `canary`, `partition`, `operator`, `wave` |
| Track B | `ManifestBundle` | Static Kubernetes manifests packaged in immutable OCI artifacts (`@sha256:`) | Server-Side Apply with `dryRun=All` preview and optional manual prune |

Both tracks enforce four non-negotiable boundaries:

- **No Git pull or in-cluster rendering.** CI renders manifests, charts or overlays and pushes digest-pinned container images or OCI bundles.
- **No plaintext workload Secrets.** AgentCD never reads or writes `v1/Secret` objects in `ManifestBundle` or `CustomResource` operations.
- **No unattended self-healing.** Patrol reports drift and health failures without silently overwriting live cluster state unless explicitly authorized under a bounded repair policy.
- **No silent deletion of stateful storage or cluster foundations.** `PersistentVolumeClaim`, `PersistentVolume`, `Namespace` and `CustomResourceDefinition` are permanently blocked from deletion across all prune, rollback and uninstall paths.

Existing `DeliveryApplication` objects that omit `spec.workload` default to `kind: Deployment` with full backward compatibility.

## Human-gated governance and AI copilot

Stateful targets follow a **zero-write AI copilot + human final key** model: external AI agents inspect live state, run read-only diagnostics, draft proposals and attach telemetry assessments, while verified human operators hold exclusive approval, gate advancement, rollback and emergency-stop authority.

### Human identity isolation

Configure trusted human OIDC/SSO subjects at controller startup via `AGENTCD_HUMAN_PREFIXES` (`-human-prefixes`) and `AGENTCD_HUMAN_GROUPS` (`-human-groups`) in [installation and operations](operations.md). Call `agentctl identity get` to inspect `isHuman` and `principalClass`.

- Any subject starting with `system:serviceaccount:` (including whitespace/case variants), `system:anonymous`, or any principal carrying a `system:serviceaccounts` / `system:serviceaccounts:*` group is **permanently non-human** regardless of server flags or request context.
- When `approval.requireHuman: true` is set, non-human callers attempting `approval_review`, `run_review(approve|reject)` or human-gated writes always receive `403 HUMAN_APPROVAL_REQUIRED`. Both standalone and delegated (`runId != ""`) mutating `operation_submit` calls enforce the target/run approval policy (rejecting unapproved mutations under `independent`/`dual`, enforcing UTC windows and `evidence` mode, and allowing read-only `observe` or `readOnly: true` diagnostic Jobs). Verified human emergency controls (`pause`, `cancel`, `rollback`) remain available even if a target's application or bundle declaration is temporarily malformed or conflicted.
- `StatefulSet`, Operator `CustomResource` and `DaemonSet` declarations **must** set `approval.mode` to `independent` or `dual`, set `approval.requireHuman: true` and configure a UTC maintenance window (`startUTC` and `endUTC`). `autonomous` and `evidence` modes are rejected at validation time.

### Three-tier permissions and single-step approval

Separate `ReleasePolicy` grants into three roles:

| Tier | Typical actions | Subject | Boundary |
| --- | --- | --- | --- |
| Read-only diagnostics | `read`, `subscribe`, `job:readOnly` | AI copilot | Inspect state and run `readOnly: true` check templates with zero cluster writes |
| Proposal & assessment | `propose`, `assess` | AI copilot | Draft `release`, `operation`, `bundle`, `repair` or `rebaseline` proposals and attach non-binding gate assessments |
| Approval & execution | `approve`, `submit`, `decide`, `rollback`, `control`, `resolve`, workload write actions | Human DBA / SRE | Approve proposals, advance individual gates, execute Day-2 operations, freeze or roll back |

To eliminate double-click friction when a zero-write AI copilot drafts a proposal under `requireHuman: true`:

- **`independent` (single human):** One authorized human reviews the proposal and submits `release_submit` / `operation_submit` / `bundle_submit` (or decides a waiting gate via `run_decide` / `agentctl review decide`) in one step without needing a separate pre-vote.
- **`dual` (two distinct humans):** Human A approves the proposal or gate; a different verified human B executes the submission or final decision.
- **Per-step ticket:** Every decision and approval binds to the exact `stepId`, `iteration`, `controlEpoch`, preview digest and resource UID. Approving one partition or wave never unlocks subsequent stages.

### Non-binding assessments and dual-panel review

AI agents attach telemetry findings to any open gate using `run_review(mode="assess")` (up to 4 assessments per gate). Assessments record `recommendation` (`proceed`, `pause`, `rollback` or `investigate`), `summary` and `evidenceRefs`, emit a `run.assessed` event, and **never** count toward approval quorum, advance state or extend deadlines.

Human operators inspect and act on pending approvals or running gates with `agentctl review`:

```bash
agentctl review list
agentctl review show data/redis
agentctl review decide data/redis --continue \
  --reason "Verified replica lag < 2ms and fresh backup" \
  --evidence-refs "grafana/redis-lag-9" \
  --confirm data/redis
```

`agentctl review show` renders two physically separated panels and strips all ANSI/C0/C1 control sequences from untrusted text:

- **Panel 1 — Control-Plane Ground Truth:** Cluster, target, object UIDs, immutable `@sha256:` image or bundle digests, `dataCompatibility`, affected partitions/waves, fail-closed hook evidence parsed from `/dev/termination-log`, maintenance window status and remaining deadline.
- **Panel 2 — AI Agent Assessment:** Explicitly labeled untrusted advisory notes (`reason`, `assessments[].summary` and `evidenceRefs`) for independent human verification.

`agentctl review show` automatically falls back to `bundle_inspect` for `ManifestBundle` targets.

### Timeout freeze and emergency stop

- Stateful targets default to `risk.onBreach: pause`, `risk.onDecisionTimeout: pause` and `risk.decisionTimeoutSeconds: 1800` (30 minutes). On timeout or window expiration, AgentCD freezes in place rather than auto-promoting or auto-rolling back, keeping updated and older Pods running while alerting incident channels.
- Any authorized human can immediately freeze an active release or preempt an agent lease with `agentctl review decide NAMESPACE/APP --freeze --reason "..."` (or `run_control(control=pause)`). In-flight writes settle safely under their active control epoch before the run enters `Suspended`.

## Data compatibility and rollback scope

Declare `spec.dataCompatibility` on stateful `DeliveryApplication` specs (defaults to `forwardOnly`):

| Value | `rollbackScope` | Behavior on failure, timeout or rollback |
| --- | --- | --- |
| `forwardOnly` (default) | `FreezeOnlyDataIrreversible` | Automatic image rollback and `release_rollback` are blocked (`409 FORWARD_ONLY_ROLLBACK`). Failures or timeouts freeze the rollout for human recovery via backup restore or forward fix. Under `artifactPolicy.mode: enforce`, subsequent forward versions remain plannable while reporting `rollbackReady: false`. |
| `backwardCompatible` | `InPlaceCompatibleOnly` | Timeouts still default to freeze; an authorized human may explicitly trigger `release_rollback` to patch the prior image and roll back partitions or waves in reverse order, waiting for restored Pods to become ready. |

## StatefulSet partition delivery

Use `workload.kind: StatefulSet` with `strategy: partition` to roll out StatefulSets in descending ordinal batches using Kubernetes native `RollingUpdate` partitions (2–6 stages).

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

### Partition strategy and lifecycle hooks

1. **`statefulPatch`** requires `updateStrategy.type: RollingUpdate`, pins `rollingUpdate.partition` to `replicas` (or higher), and updates the target container image (and optional versioned ConfigMap) without immediately restarting any Pod.
2. **Each partition step** (`statefulPartition-N` → `statefulReady-N` → optional `hook_postPartition-N` → `reviewPartition-N`) lowers `partition` strictly monotonically down to `0`.
3. **`statefulReady`** verifies `observedGeneration`, `updateRevision`, matching runtime images and `imageID` on both updated and held-back Pods, `availableReplicas == replicas` whenever `spec.minReadySeconds > 0`, and unchanged PVC UIDs.
4. **`hook_postPromote`** runs immediately **before** the final `reviewPartition-0` decision gate under the clamped cutover deadline so an `onFailure: review` outcome pauses for human judgment instead of auto-promoting.
5. **Rollback (when `backwardCompatible`)** restores the previous image and partition, verifies restored Pod readiness, and runs `hook_postRollback` once if configured.

### Adoption, ordinals and Day-2 operations

At adoption, AgentCD reads the PVCs for active ordinals and any other referenced claims. Each version records a digest of their names and UIDs. A healthy replacement Pod can proceed with the original claim. A missing, deleting or recreated claim blocks advancement and rollback writes. Patrol reports a `pvcIdentity` difference that requires manual investigation. Verify the volume binding and data before recovery. Unreferenced claims retained after scaling down are excluded.

Older records lack historical UIDs. The first new release preview after upgrade shows the current identity digest. Once approved and submitted, the stable version retains this baseline for patrol and historical rollback even if that release is reversed. Earlier replacements cannot be detected retroactively. Already dispatched releases without a digest keep their original checks.

- **Zero-downtime adoption:** `agentctl app adopt data/redis --mode preview|apply` binds the existing StatefulSet UID without restarting Pods or modifying PVCs.
- **Custom start ordinals:** When `spec.ordinals.start` is non-zero (for example `start: 7` with 3 replicas and `partitions: [2, 0]`), partition counts the replicas held back; AgentCD checks actual Pod and PVC ordinals (`redis-9`, `redis-8`, `redis-7`). See [StatefulSet ordinals and custom resources](applications.md#statefulset-ordinals-and-custom-resources).
- **Day-2 operational jobs:** Administrators register operational Job templates (primary stepdown, backup snapshot, PVC expansion, controlled restart) in `ReleasePolicy`. AI copilots propose them via `approval_request(mode="operation", operationTemplate="...")`, humans verify the exact target and `JobTemplate` digest (mutations after approval fail closed), and execution shares the `ReleaseTarget` lock so maintenance never collides with a release.

## Operator-managed CustomResource delivery

Use `workload.kind: CustomResource` with `strategy: operator` to update Operator-managed databases, caches or serving CRs (such as CloudNativePG `Cluster`, RedisCluster or Knative `Service`) without fighting the Operator controller.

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

### Scoped Server-Side Apply and readiness

- **Strict `.spec.*` whitelist & multi-path fields:** `crPatch` sends Server-Side Apply (`application/apply-patch+yaml`, `force=true`, dedicated field manager `agentcd.io/operator:<ns>.<app>`) containing **only** the declared primary path (`imagePath` or mutually exclusive `versionPath`, such as `.spec.kafka.version` on Strimzi `Kafka`), optional `configPath`, up to 16 bounded `fields[]` (`path` + `type: scalar|map`), and the operation marker annotation. Operator-defaulted sibling keys are preserved, status-only `409 Conflict` races retry safely only when UID, generation, marker and spec are unchanged, and rolling back a previously absent field cleanly removes it. `artifactPolicy` is supported only with `imagePath` (rejected on `versionPath` apps because OCI digest verification requires an image reference).
- **No CR creation or deletion:** `crPatch` only updates an existing namespaced CR; creating or deleting CRs is rejected with `403 PROTECTED_RESOURCE`.
- **Scalar freshness checks:** `crReady` validates `status.observedGeneration` (when present), per-condition `observedGeneration`, scalar `readiness.imagePath` and every `readiness.conditions` assertion, rejecting `nil` or non-scalar values.
- Conditions can target nested fields such as `.status.health.status` or select a condition by type with `.status.conditions[type=Ready].status` or `.status.conditions[type=example.org/Ready].status`. Every reported `observedGeneration` along the selected path must be an integer at least as recent as the resource generation. Selectors apply only to read-only conditions.
- **Built-in kind collisions:** Operator CRs whose `resourceKind` matches a core kind (for example `serving.knative.dev/v1` `Service`) are tracked and adopted strictly as `CustomResource` (`crPatch`), never confused with `v1/Service`.

## DaemonSet wave delivery

Use `workload.kind: DaemonSet` with `strategy: wave` for node-level agents, log collectors and CNI/CSI plugins requiring controlled blast radius.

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

### OnDelete waves and full-cluster restore

Every wave checks `maxUnavailable` against DaemonSet availability, actual Pods and outstanding replacements. With a positive `minReadySeconds`, a Pod must remain Ready for that interval before it counts as available. A misscheduled Pod cannot fill a missing node's slot. AgentCD waits for scheduling to settle before deleting more Pods, subject to the original step deadline.

- **Mandatory `OnDelete` strategy:** `daemonPatch` requires `updateStrategy.type: OnDelete` so patching the Pod template never triggers an uncontrolled cluster-wide rollout.
- **Controlled Pod replacement:** Each `daemonWave-N` step selects eligible nodes by `nodeSelector` or `percent`, deletes outdated DaemonSet Pods while strictly respecting `maxUnavailable`, re-queues nodes on transient or `409 Conflict` delete errors, and waits until replacement Pods are running, ready and match `deprecated.daemonset.template.generation` (with `numberMisscheduled == 0`).
- **Final verification and rollback:** `hook_postPromote` runs before the final `reviewWave-N` gate. On an approved rollback, `InRestore` bypasses wave `nodeSelector` restrictions so every updated node across the cluster is rolled back cleanly, followed by optional `hook_postRollback`.

## ManifestBundle infrastructure delivery

Track B introduces the `ManifestBundle` CRD (`manifestbundles.agentcd.io`) for non-workload and supporting manifests (`ConfigMap`, `ServiceAccount`, `Role`, `RoleBinding`, `ClusterRole`, `ClusterRoleBinding`, `NetworkPolicy`, `PodDisruptionBudget`, `CronJob`, `Gateway`, `HTTPRoute`, `GRPCRoute`, `ReferenceGrant`, `ExternalSecret`, `SecretStore`, `CRD`, etc.).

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

### Immutable OCI bundles and tier ordering

1. **Package in CI:** Render Helm charts, Kustomize overlays or plain YAML in CI, push as an OCI artifact (YAML, JSON, `.tar`, `.tar.gz` or `.tgz`), and register the immutable `@sha256:` digest via `agentctl bundle register`.
2. **Preview with SSA `dryRun=All`:** `agentctl bundle plan shop/infra --bundle-version v1.2.3` verifies every manifest against `scope.namespaces`, `scope.allowedGVKs` and existing `ResourceBinding` ownership without mutating the cluster (including same-bundle Namespace/CRD + dependent object previews via deferred dry-run validation).
3. **Deterministic tier ordering:** `bundle_submit` applies resources in fixed dependency tiers—`Namespace`/`CRD` (waiting for readiness and resetting the RESTMapper before higher tiers when `waitReady: true`) → RBAC (`ServiceAccount`/`Role`/`ClusterRole` → bindings) → `ConfigMap`/`SecretStore`/`ClusterSecretStore`/`StorageClass`/`Quota` → `ExternalSecret` → `Service`/`PDB`/`NetworkPolicy` → `Gateway`/`HTTPRoute`/`GRPCRoute`/`ReferenceGrant`/`Ingress` → workloads—and prunes in strict reverse order.

### Readiness checks, pruning and hard bans

- **Native readiness checks (`waitReady: true`):** Built-in checks verify `Deployment`, `StatefulSet`, `DaemonSet`, `Pod`, `PVC`, `Namespace`, `LoadBalancer Service`, `Job` (failing immediately on `Failed=True`), `CRD` (`Established=True`, `NamesAccepted=True`, `Terminating!=True`), `Gateway` (`Programmed=True`), `HTTPRoute`/`GRPCRoute` (`Accepted=True` and `ResolvedRefs=True` on all `parentRefs`), and `ExternalSecret`/`SecretStore`/`ClusterSecretStore` (`Ready=True` at current generation), plus optional custom scalar `.status` `healthChecks`.
- **Deferred dry-run & Webhook-injection protection:** When a bundle creates a new `Namespace` or `CustomResourceDefinition` alongside dependent objects (`DeferredDryRun`), AgentCD runs server-side dry-run after the prerequisite becomes ready and verifies that admission did not mutate declared values, append items, inject undeclared security-sensitive fields (`initContainers`, `env`/`envFrom`, `hostNetwork`/`hostPID`/`hostIPC`, `securityContext` escalations, unreviewed annotations, or spoofed `kube-api-access-*` projected volumes), or allow non-finalizer foreign field managers (checked strictly via `FieldsV1`).
- **Hard security invariants:** `v1/Secret` and `"*"` GVK wildcards are permanently blocked (`403 UNSUPPORTED_RESOURCE`). `PVC`, `PV`, `Namespace` and `CRD` are never deleted (`403 PROTECTED_RESOURCE`). Objects already bound to a `DeliveryApplication` or another bundle fail with `409 OWNERSHIP_CONFLICT`.
- **Least-privilege permissions & rollback:** Submitting a reviewed bundle requires `bundleApply` (not `bundlePlan`); rolling back requires `bundleRollback`. See [ManifestBundle readiness and rollback cleanup](applications.md#manifestbundle-readiness-and-rollback-cleanup) and [Retiring a ManifestBundle](applications.md#retiring-a-manifestbundle) for `bundleDetach` and `bundleUninstall`.

## Cluster discovery and Argo CD handoff

Before onboarding an existing namespace or migrating off Argo CD, run the read-only cluster scanner (never reads Secrets):

```bash
agentctl discover --namespace shop --output text --out-dir ./agentcd-drafts
```

`agentctl discover` inspects `Deployment`, `StatefulSet`, `DaemonSet`, `CronJob`, `Service`, `HPA`, `PVC`, `PDB` and `NetworkPolicy`, normalizes Docker Hub short image references (`nginx:1.25` → `docker.io/library/nginx`), rejects malformed or wildcard/control-character image references (`INVALID_IMAGE_REF`), matches Services (including multi-port and `targetPort` mappings) across Deployments and DaemonSets, flags Argo CD, Flux and Helm ownership annotations/labels, mutable tags, `RollingUpdate` DaemonSets or unsupported Service types (`green`/`yellow`/`red` readiness), sanitizes terminal output, and writes ready-to-edit `DeliveryApplication`, `ReleasePolicy` and `ManifestBundle` drafts safely through `os.OpenRoot` (refusing symlinks and path traversal).

For non-cascading Argo CD transfer, adoption, leader failover during a gate, rollback and safe handback, see [Round trip with Argo CD](verification.md#round-trip-with-argo-cd) and the [API reference](api.md).
