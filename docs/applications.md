# Applications and release history

AgentCD stores the stable version, release history, protection window and recovery state in Kubernetes. An external agent can discover targets with just a service URL and an authorized identity. Each run addresses one application. Administrators own the declaration. Release agents propose versions, check business evidence outside the cluster and decide whether to promote, take over or restore.

Use [artifact and approval policies](autonomy.md) for protected releases. `rollback_readiness` checks the actual recovery source. A change ticket and an independent review at a running gate are distinct approvals. Examples below use the default policy.

## Register and manage an application

1. Create a `DeliveryApplication` named `namespace.app` and a `ReleasePolicy` in the controller namespace. See the [canary](../examples/applications/catalog.yaml), [blue-green](../examples/applications/shipping.yaml) and [lifecycle hooks](../examples/applications/hooks.yaml) examples. Prepare the workload namespace, grants and any required Gateway separately. Add optional `spec.labels` (up to 32 key/value labels) when routing alerts via [`NotificationPolicy`](maintenance.md#notification-policies-and-feishu).
2. Give each application two Deployments with distinct tracks, one primary `service` (or 1–8 `services` with `ports` and `localTrafficMode` for blue-green) and a `previewService`. Blue-green switches the primary Service(s); canary also needs a dedicated HTTPRoute and a Gateway in the workload namespace. An initial release refuses to overwrite existing resources. [Adopt a live baseline](onboarding.md#adoption-procedure) first. `servicePort` defaults to the container `port` (single-port mode).
3. Configure [a registry or CI source](onboarding.md), or declare `spec.versions` with images, replicas and optional immutable ConfigMap data. Use new version and config names for changes. Version names start with a letter or digit, allow letters, digits, periods, underscores and hyphens, and have a 63-character limit. Pin real images by digest. Config values are retained with the plan. Keep secrets in existing Kubernetes Secrets and reference them via `spec.secret`.
4. Grant `read`, `release`, `submit`, `decide`, required resource actions and recovery permissions. `manage` controls application state separately. Each resource action must fit one complete grant. The plan checks versions, permission, live state and risk limits together.
5. Edit static versions, source templates and risk limits while idle. Dynamic registration leaves an active selection unchanged. Changes to the declaration can interrupt a run. Stable applications lock topology fields including slots, services, container, ports, ingress and Secret references.

Use `spec.retention` for history and `spec.patrol` for drift. Inspect `app_inspect(view=permissions)` for policy and `canSubscribe`. Compare a fresh `app_repair(mode=preview)` with the last background check in `app_inspect(view=live).lastInspection`. See [lifecycle management](maintenance.md).

After an external emergency update to an adopted application, independently verify every backend before [rebaselining](onboarding.md#rebaseline-an-adopted-application). In release history, `Rebaselined` means the controller accepted the live version. The `from` field retains the prior baseline for audit. With `rollbackAvailable=false`, direct rollback to that baseline is unavailable.

AgentCD records [approved template additions](onboarding.md#reconcile-an-adopted-template) as `TemplateReconciled`. The version can stay the same. Compare the run IDs and `generation` to distinguish the two baselines. A release inheriting a confirmed exec startup probe requires independent or dual approval for the candidate image. A later release can roll back to the verified template if the original slot, probe and any bound Secret still verify.

`app_control` supports `active`, `suspended` and `archived`. Suspend for maintenance or archive to retire releases. Both preserve resources and history, block new template Jobs and allow reactivation. Use `run_control` for unfinished work and resolve recovery locks first. To archive an idle demo, supply the latest digest and a reason.

```bash
agentctl app inspect shop/catalog --view summary |
  jq '{target,appDigest,mode:"archived",reason:"Retire this demonstration application"}' |
  agentctl app control -f -
```

## Delegated environments

Administrators can preauthorize application templates in `ReleasePolicy.spec.rules[].environments`. An environment is a namespace and application pair. Prepare the workload namespace and workload permissions first. In the controller namespace, bind the optional `agentcd-environments` Role to the controller ServiceAccount. Provision creates a `DeliveryApplication`. Namespaces, policies and RBAC remain under administrator control. This example grants creation only. Authorize images and release operations separately.

```yaml
# ReleasePolicy.spec.rules[]
subjects: ["system:serviceaccount:team:delivery"]
namespaces: [stage, production]
apps: [billing, checkout]
actions: [read, provision]
environments:
  - name: web
    application:
      target: {namespace: "${namespace}", app: "${app}"}
      strategy: blueGreen
      slots:
        - {deployment: "${app}-blue", track: blue}
        - {deployment: "${app}-green", track: green}
      service: "${app}"
      previewService: "${app}-preview"
      container: app
      port: 8080
      minReady: 2
      drainSeconds: 3
      versions: [{version: v1, image: "agentcd-orders:v1", replicas: 2}]
      risk: {onBreach: rollback, maxReplicas: 4, maxStepPercent: 100, maxChangedResources: 5, maxScaleDelta: 1}
```

```bash
agentctl app environment stage/billing --mode preview \
  --environment-action provision --environment-template web
agentctl app environment stage/billing --mode apply \
  --environment-action provision --environment-template web \
  --preview-digest "$REVIEWED_DIGEST" --reason "Create the approved billing environment"
```

List namespaces and lifecycle actions explicitly. Only validated DNS labels replace `${namespace}` and `${app}`. Exactly one matching rule must both grant provision and supply the named template. Server-side dry-run checks permissions and admission. Review the target and template before setting `REVIEWED_DIGEST` to the returned `previewDigest`. A changed template requires a fresh preview.

Finish pending releases, recovery and approvals, then use `manage` to archive. Grant the human operator `read` and the selected action explicitly. Repeat the preview and apply sequence without `--environment-template`. Review every entry in `resources`. Both actions release bindings and remove the declaration while preserving audit history.

- `detach` leaves workloads and configurations in place.
- `uninstall` requires AgentCD creation proof, current binding, matching UID and resource authorization. Eligible kinds are Deployment, Service, Ingress, HTTPRoute and immutable ConfigMap. For configuration deletion bind `agentcd-config-retention` in the workload namespace. Adopted objects and older bindings without proof are marked `retain`. Storage, Secrets and external autoscalers stay in place. Retire autoscaler dependencies or detach before removing a jointly managed app.

To uninstall Deployments, bind the read-only `agentcd-environment-inspection` role in the workload namespace or grant equivalent list permissions. A live HPA or ScaledObject targeting a Deployment blocks its removal. ConfigMaps referenced by other workloads are retained, including consumers scaled to zero. Resolve any pending deletion, finalizer or external owner on the declaration or its bindings first.

Kubernetes processes deletes individually. After an interruption, query the original request ID. If live state changes, review a fresh preview of the remaining inventory.

## Release a reviewed Pod template

For a Deployment, add a new entry to `spec.versions` and set `spec.approval.mode` to `independent` or `dual`. The optional `podTemplate` overlay applies to the declared main container. A new version can use the same image while changing its runtime settings.

```yaml
- version: v3
  image: registry.example.com/shop:v3
  replicas: 2
  podTemplate:
    env: {LOG_LEVEL: info}
    resources:
      requests: {cpu: 100m, memory: 64Mi}
      limits: {cpu: 500m, memory: 256Mi}
    readinessProbe: {path: /ready, port: 8080, periodSeconds: 3}
    terminationGracePeriodSeconds: 20
```

Use positive CPU and memory quantities, up to 32 public literal environment variables, and HTTP `startupProbe`, `readinessProbe` or `livenessProbe` on declared container ports. The Pod termination grace period is 1–3600 seconds. The effective overlay is limited to 4 KiB. Entries cannot replace version pins, `valueFrom` variables or exec probes. They cannot supply commands, credentials, volumes, mounts, sidecars or security settings.

Review the candidate impact and `release.candidate.template` in `release plan`. Check the effective settings and `reviewedDigest` against the proposal's `reviewedTemplate` before approving. Subsequent releases inherit omitted settings by key and require a fresh approval, including image-only releases. The controller verifies the projected template against the serving slot and checks the actual Pods before switching traffic. A rollback restores the previous stable version and the reused slot's original settings, removing any keys introduced by the release. When adopting a running application, register the original version without an overlay, then release the new version.

### Register settings from CI

For a Deployment with `spec.artifactSource`, CI may send the same bounded `podTemplate` object through `POST /v1/artifacts`, MCP `artifact_register` or the CLI. The same matching ReleasePolicy rule must explicitly grant both `register` and `registerTemplate` and allow the pinned image. Keep `read` access and require `independent` or `dual` approval on the application. An existing image-only grant continues to work without template access. Use `verifyOnly: true` in `sources.json` if the registry should check availability while CI owns registration. An automatic poll can otherwise register the version first.

For example, if the previous approved template contains `LOG_LEVEL`, `readinessProbe` and CPU settings, register the next version with a JSON overlay.

```bash
agentctl artifact register shop/orders --release-version v4 \
  --image "registry.example.com/shop/orders@$IMAGE_DIGEST" --pod-template - <<'JSON'
{"env":{"REGION":"west"},"remove":{"env":["LOG_LEVEL"],"readinessProbe":true,"limits":["cpu"],"requests":["cpu"]}}
JSON
```

Set `IMAGE_DIGEST` to the full `sha256:…` digest. `artifact_list` shows the registered overlay and `artifactDigest`. Changing the overlay, even with the same image, requires a new version. Registration grants no deployment rights. Review the effective template and explicit removals on the release proposal.

`remove` accepts previously approved keys in `env`, `requests` and `limits`, plus `true` for `startupProbe`, `readinessProbe`, `livenessProbe` or `terminationGracePeriodSeconds`. Removing the grace period restores the Kubernetes default of 30 seconds. Remove a matching limit when removing its request, since Kubernetes otherwise defaults the request from the limit. Each slot honors removals when reused until a new version sets the field again. Use omission to inherit a value. JSON `null` is invalid. A rollback restores the old values and environment variable order.

If a CPU or memory limit is supplied without a request and neither slot has an existing request, the effective template includes the request defaulted from that limit. Review both values. Existing requests remain outside this overlay unless explicitly set.

Direct rollback restores the predecessor of the current stable release. To reissue an older controlled template, read `run.release.candidate.template.podTemplate` from the retained `run_context(view=full)` and verify the image digest. Compare it with the current effective template and explicitly clear later additions using `remove`. Register the result under a fresh version and obtain new release approval. Retain the necessary history, images and configuration. Do not infer missing settings from the image.

## Give an external agent a trial

Run `make demo-agent` on Linux for a dedicated Kind cluster, local images and a scoped identity. `shop/catalog` uses Gateway API with Traefik. `shop/shipping` switches a Service. Tags, business values and failures are simulated. Provide test traffic and an external observability platform separately.

Give the agent the [CLI skill](../skills/agentcd-cli/SKILL.md) or [MCP skill](../skills/agentcd-mcp/SKILL.md), its scoped connection and a business goal. Ask it to discover the environment and report the previous and current versions, decisions, evidence references and recovery limits. Keep administrative credentials separate.

## Start from an empty application

Check identity, inbox and unresolved requests first. Discover the stable and candidate slots, policy, drift, approval requirements and artifact origins. Recover existing work before creating a new run. After sourcing the printed demo environment, inspect the plan.

```bash
umask 077
work=$(mktemp -d)
app=shop/catalog
agentctl identity get
agentctl app list
agentctl app inspect "$app"
agentctl artifact list "$app"
agentctl release plan "$app" --release-version v1 > "$work/plan.json"
jq '{allowed,findings,impacts,release,previewDigest}' "$work/plan.json"
```

Review `allowed`, changes, quotas, approvals and rollback limits. Submit the same preview.

```bash
jq -e 'select(.allowed) | {target,releaseVersion:.release.candidate.version,previewDigest}' \
  "$work/plan.json" > "$work/release.json" &&
  agentctl release submit -f "$work/release.json" --external-task-id demo/catalog/1 > "$work/receipt.json" &&
  run=$(jq -er .runId "$work/receipt.json")
agentctl run context "$run" --until action --wait-seconds 30
```

## Gates and promotion

- The first release prepares configuration, Deployment and primary entry point. Once backends and any required HTTPRoute are ready, `review100` opens without a stable baseline.
- A canary prepares the candidate and preview Service. Route acceptance and backend checks precede each `reviewN`. The sample advances through 25%, 50% and 100%. Only after the final decision does AgentCD normalize the primary entry point, verify backends and route and wait for the configured drain interval.
- Blue-green switches the primary Service and waits for usable backends before `review100`. Users may already reach the candidate at that gate.
- At every [decision](progressive-delivery.md), the external agent supplies the current gate, revision, epoch, reason and evidence references. AgentCD rechecks the resources, readiness generation, route, authorization and approvals.
- A final check precedes the atomic update of stable pointer, application generation and terminal release state. Business monitoring stays external. Background patrol checks Kubernetes resources. A later rollback starts its own run.

## Release lifecycle hooks

Configure optional `spec.hooks` on `DeliveryApplication` to run policy-approved Kubernetes Job templates automatically at five release points. See [hooks.yaml](../examples/applications/hooks.yaml). Hook templates must be non-direct `check` Jobs with `effect.type=none`, `verification=jobExit` and `requireEvidence=false` (otherwise `release_plan` blocks with `HOOK_TEMPLATE_INELIGIBLE`); administrators may attach up to two workload Secrets via `JobTemplate.secretRefs`.

| Stage | When it runs | Bootstrap default | Failure policies (`onFailure` / `onInconclusive` / `onTimeout`) |
| --- | --- | --- | --- |
| `preDeploy` | Before deploying the candidate slot | Skipped unless `runOnBootstrap: true` | `block` only (aborts before candidate changes) |
| `postDeploy` | After candidate Pods and `previewService` are ready, before production cutover | Skipped by default. Setting `runOnBootstrap: true` adds preview Service creation and backend verification to the first release. | `block` only (triggers failure handling before cutover) |
| `prePromote` | Immediately before switching production traffic | Always skipped (`runOnBootstrap` forbidden) | `block` only |
| `postPromote` | After production traffic switches, before/with `review100` | Skipped unless `runOnBootstrap: true` | `review` (default), `rollback` or `pause`; `timeoutSeconds` must be strictly `< risk.decisionTimeoutSeconds` |
| `postRollback` | Once after rollback restores Services/routes | Always skipped (`runOnBootstrap` forbidden) | `recoveryRequired` only (zero-loop: never starts another rollback) |

- **Hook verdicts.** Each hook container receives `AGENTCD_RUN_ID`, `AGENTCD_HOOK_STAGE`, `AGENTCD_ATTEMPT_ID`, `AGENTCD_OUTPUT_PATH=/dev/termination-log`, `AGENTCD_EXIT_INCONCLUSIVE=75`, plus service host, port and baseline metadata. With a successful Job and an observed exit code of `0`, empty output or valid `{"status":"passed"}` means the check passed. A result of `{"status":"failed"}` fails the check even with exit code `0`. Use exit code `75` or `{"status":"inconclusive"}` when the check cannot reach a verdict. Malformed, oversized or secret-bearing output and mismatched `runId`, `stage` or `attemptId` cannot pass.
- **Recovery after Pod cleanup.** AgentCD reuses a recorded hook verdict. If the Job completed but the script's termination status is gone before the verdict was recorded, the outcome is `Inconclusive` with code `INVALID_HOOK_OUTPUT`.
- **Anchored cutover deadline (`cutoverDL`).** `postPromote` shares the cutover deadline anchored when production traffic switched, so a slow or failing `postPromote` hook never extends the exposure window of `review100`.
- **Zero-loop `postRollback`.** If `postRollback` fails, times out or is inconclusive, the run enters `RecoveryRequired` rather than triggering recursive rollbacks; an authorized operator can verify live health and resolve the failed `postRollback` attempt via `run_control(control=resolve)`.
- **Step budget.** For canary applications, stages plus enabled forward hooks (`preDeploy`..`postPromote`) must fit within the 32-step workflow limit (`10 + 3 * len(percentages) + forwardHooks <= 32`). Each finished hook emits a `release.hook_completed` event.

## v1 → v2 → v3 → restore v2 → v4

Repeat discovery, preview, submission and gate decisions for each release. Read the terminal `run_context` and check `release_history` after each change.

| Action | Primary slot | Stable | Previous | Delivery outcome |
| --- | --- | --- | --- | --- |
| First release v1 | blue | v1 | none | Promoted |
| Release v2 | green | v2 | v1 | Promoted |
| Release v3 | blue | v3 | v2 | Promoted |
| Undo v3 | green | v2 | v3 | Restored |
| Release v4 | blue | v4 | v2 | Promoted |

To undo v3, set `v3run` to the ID that promoted the **current** stable v3. After checking rollback eligibility, run the following.

```bash
agentctl release rollback "$app" --source-run-id "$v3run" \
  --external-task-id demo/catalog/restore-v2 > "$work/restore.json"
restore=$(jq -er .runId "$work/restore.json")
agentctl run context "$restore" --until finished --wait-seconds 30
agentctl release history "$app"
agentctl app inspect "$app" --view live
```

Repeat the wait if necessary. Verify `deliveryOutcome=Restored`, `recovery=Succeeded` and `stableVersion=v2`. Confirm business recovery before submitting v4. Rollback retains versioned immutable configuration and rechecks ownership, UID and digest when reused. Database changes and other [external effects](workflows.md) require separate review.

## Execution limits and lost agents

Configure `spec.risk` in the [application](../examples/applications/catalog.yaml). See the [resource definitions](../deploy/crds.yaml) for validation.

| Field | Effect |
| --- | --- |
| `maxStepPercent` | Maximum increment between traffic stages, 1–100. Blue-green switches 100% at once. |
| `maxReplicas`, `maxScaleDelta` | Replica count and change limits. For StatefulSets and operator-managed custom resources, an omitted replica limit defaults to 10,000. A StatefulSet release still requires the live replica count to match the selected version. |
| `maxChangedResources` | Maximum distinct resources changed by one plan. For StatefulSets, operator-managed custom resources and DaemonSets, the default covers one workload plus one versioned ConfigMap if declared. An explicit limit takes precedence. |
| `onBreach` | `pause` or `rollback` after an execution failure or other covered breach. |
| `decisionTimeoutSeconds` | 1–86,400 seconds per gate. Default 300. |
| `onDecisionTimeout` | `pause` or `rollback` once a decision or controlled hold expires. Defaults to `onBreach`. |
| `spec.drainSeconds` | Top-level fixed drain interval of 1–240 seconds. AgentCD checks route and endpoints during this time. |

Leader change, pause, takeover and handback preserve a running gate clock. Controlled holds after switching traffic also expire. The controller settles in-flight writes before pausing or restoring. Without reversible changes it pauses. An open circuit blocks bypass via continue or handback. Failed recovery blocks new releases. Fix the cause and resume the recorded work. An absent agent cannot respond to business degradation, so plan for observability outages and lost sessions.

## Blue-green Deployments with HPA or KEDA

Before switching traffic, AgentCD checks the owner chain from each selected Pod through its ReplicaSet to the expected Deployment UID. This also applies to releases without a template or a version pin. Rollback checks the standby slot's running image, configuration, ports and readiness. If you see `FOREIGN_BACKEND` or `RESOURCE_DRIFT`, resolve the unexpected selector match or restore the intended standby version before retrying through the run context. Leave the production Service and autoscaler target in place.

To share replica management with an existing scaler, declare it in the same namespace as the two slots **before adoption or the first release**. Leave `spec.autoscaling` unset to keep fixed replica management.

```yaml
# DeliveryApplication.spec
strategy: blueGreen
autoscaling:
  kind: HorizontalPodAutoscaler
  name: orders-capacity
minReady: 2
```

Use `kind: ScaledObject` and the ScaledObject name for KEDA. AgentCD uses `autoscaling/v2` or `keda.sh/v1alpha1`. The scaler must initially target the serving `apps/v1` Deployment, or the first slot on bootstrap. Set its minimum at or above `minReady` and maximum at or below `risk.maxReplicas`. Both slots stay warm. Omit `idleSlot` and KEDA `idleReplicaCount`. Scale-to-zero is incompatible with the serving readiness floor. Configure one scaler for the pair. KEDA retains ownership of its generated HPA.

Bind the optional `agentcd-autoscaling` ClusterRole with a RoleBinding in the application namespace. For a narrower role grant list access to HPAs and ScaledObjects to detect conflicts. Restrict patch to the named scaler and allow get for that scaler and, for KEDA, its generated HPA. Add `retargetAutoscaler` explicitly to the applicable ReleasePolicy rule and list the exact name under `resources.HorizontalPodAutoscaler` or `resources.ScaledObject`. The rule also needs both names under `resources.Deployment`. A wildcard action alone cannot authorize a switch. Include this extra resource in `risk.maxChangedResources`.

AgentCD seeds a **new** Deployment from the version's `replicas`. Existing slots retain live capacity. Before reusing a slot or switching traffic, AgentCD checks that its live replica count falls between `minReady` and `risk.maxReplicas`. If preview returns `REPLICA_LIMIT`, bring the idle slot within those bounds and preview again. Patrol, adoption and rollback tolerate replica changes within those bounds and keep checking readiness, identity, template and ports. After the production Services have verified candidate endpoints, the release patches `spec.scaleTargetRef.name` and its operation marker with UID and resource-version preconditions. The preview records both destinations. When KEDA reports a generated HPA, AgentCD checks its owner and waits for its target to match. Rollback rechecks access to the old Deployment and restores the target before moving traffic back or removing the candidate. Metrics, triggers, thresholds and other external policy remain untouched. A missing, replaced, conflicting or unexpectedly redirected scaler requires operator review. A separate ManifestBundle must not bind the same object.

Blue-green releases check the main container image and configuration references on the actual backend Pods. Shared `envFrom` references inherited at adoption are tracked by reference. The original owner manages the external data. For older records with extra references and no evidence of inheritance, verify their origin before rebaselining. A paused Deployment cannot qualify as a ready backend. Before restoring an adopted slot's HPA or Service, rollback checks the Pods matched by the original selector, their readiness and the UID and content of the versioned ConfigMap.

At release gates and before retargeting HPA or KEDA, AgentCD rechecks each production Service's type, public ports, target ports and `publishNotReadyAddresses`, along with the candidate Pods and versioned configuration. If a live Pod's `envFrom` differs from the template, AgentCD cannot confirm the version for that group of Pods. Rollback checks the destination slot and Service identities before making changes. If a new candidate ConfigMap is retained, AgentCD restores production traffic before checking that ConfigMap. A same-name replacement is preserved and reported as drift.

The main container of a Deployment, StatefulSet or DaemonSet must be running and ready, with a reported image and image ID. Observed generations on the Pod and its Ready condition must be current when present. A conflicting runtime image blocks promotion. A local image ID alone cannot prove the manifest identity because a platform image and its multi-platform index can have different digests. Patrol reports differences and omits an unverified version when runtime evidence is missing or versioned configuration has changed.

## StatefulSet ordinals and custom resources

For the complete human-gated walkthrough covering `StatefulSet` (`strategy: partition`), Operator `CustomResource` (`strategy: operator`), `DaemonSet` (`strategy: wave`), `ManifestBundle` and `agentctl review`/`discover`, see [Stateful delivery and ManifestBundle](stateful.md).

StatefulSet partitions check both updated Pods and Pods that should still be running the old version. At approval and final verification, StatefulSet and DaemonSet releases use the main container name from the plan and check Pod readiness and revisions. Inconsistent aggregate and Pod counts prevent stable verification. Operator applications manage declared parameters through `managedFields.configPath`. Versioned ConfigMaps in their `artifactSource` are unsupported.

Patrol checks the UID, immutability and contents of versioned ConfigMaps used by StatefulSets and DaemonSets. Operator adoption and patrol compare the keys declared by the current version under `managedFields.configPath`. Other keys remain externally managed. A matching image alone cannot verify a version with conflicting configuration.

AgentCD rechecks prior progress before advancing a partition or wave. If a DaemonSet has eligible nodes but its canary selects none, check the node labels and selector. With a stable baseline and a reversible release, new StatefulSet, DaemonSet and Operator rollback plans wait for the restored version to become ready before completion and cleanup. Plans persisted before upgrade keep their original step order.

For a StatefulSet with `spec.ordinals.start: 7` and three replicas, `partitions: [2, 0]` updates Pod 9 first, then Pods 8 and 7. The partition counts the replicas held back. Pod and PVC names use the actual ordinals.

Install the CRD and wait for Kubernetes to serve the required version before planning an Operator application. AgentCD looks up the exact group, version and kind (GVK), including the resource plural and scope. An Operator delivery must use a namespaced resource in the application namespace.

A ManifestBundle can include cluster-scoped resources if the GVK is explicitly allowed and the controller has the required permissions. Omit `metadata.namespace` for these resources. Namespaced objects default to the target namespace and must fall within the namespace allowlist. Each combination of namespace, kind and name has one binding. You can upgrade the API version within the same group across releases. A second object with the same binding key is rejected, even across API groups.

On first delivery, a ManifestBundle may include a Namespace or CRD and its dependent objects. If a server-side dry-run cannot proceed because that namespace or custom API does not yet exist, the preview marks the dependent object with `deferredDryRun: true` and a warning. Its digest covers only the submitted manifest. The executor waits for the Namespace to become active or the CRD to be established, then runs the server-side dry-run before writing the dependent object. An admission failure leaves the new Namespace or CRD in place. Permission denials still block delivery.

Use `bundle_inspect(view=live)` to compare `gvk`, `namespace`, UID and manifest digest for each managed object. An empty namespace denotes cluster scope.

## Retiring a ManifestBundle

Apply the updated `deploy/crds.yaml` before upgrading the controller so DeliveryArchive accepts the `retired` kind. With more than 64 bindings, the preview summarizes confirmed historical deletions using `retiredCount` and `retiredHead`. Every proposed workload deletion remains individually visible. Preview writes no archive pages. Submission rechecks the set and recovery releases claims in batches by binding UID and digest.

Stop submissions and finish active work and outstanding reviews. Bind the optional `agentcd-bundle-retirement` Role to the controller in the control namespace. Explicitly grant the operator the action, target namespace and app name under `resources.ManifestBundle`. A wildcard action does not grant retirement. Both operations require a human executor, remove the declaration, bindings and active catalog, and preserve audit history.

- `bundleDetach` keeps all workload objects for handoff.
- `bundleUninstall` also requires `prunePolicy: manual`, `approval.requireHuman: true`, independent or dual review and workload permissions. Only eligible, in-scope objects with a confirmed AgentCD creation and matching UID can be deleted. Adopted, protected and unproven objects stay. Resolve ownership, finalizer or identity conflicts before proceeding.

Preview with `app_environment` and check every `retain`, `absent` and `delete` disposition. For uninstall, request review of that digest, then have the human executor preview again and submit. After a lost response look up the original request ID. If deletion partially completed before a failure, review the remaining inventory again. Confirmation of deletion waits up to 90 seconds per object.

If a declaration or binding changes after retirement commits, `agent_inbox(view=pending)` reports `BUNDLE_RETIREMENT_PENDING`. Only the affected target is held. Check finalizers, object UIDs and the reviewed declaration before resolving the conflict. Check the original request after reconciliation resumes. Retrying the receipt only finishes releasing the claims and declaration. It never repeats workload deletion.

## ManifestBundle readiness and rollback cleanup

With `waitReady` enabled, adoption checks current health at preview and again at execution. If it returns `BUNDLE_UNHEALTHY`, wait for recovery and preview again. Delivery rechecks identity, ownership and managed content during readiness checks and after pruning. Custom conditions cannot override a failed Job. A Pod's `Ready` condition must also report a current `observedGeneration` when present. Clusters serving `v1beta1` Gateway or HTTPRoute resources use the same readiness checks as `v1`.

AgentCD checks the first write and any recovered write against the preview. If admission changes the approved content, the run pauses with `RESOURCE_DRIFT` before pruning or promoting the candidate. Inspect the live object and preview again. Create previews normalize automatically allocated Service IPs and ports, Job selector IDs and randomized Pod service account volume names. User-specified values still participate in the comparison. Patrol reports missing declared `metadata.finalizers` and ignores changes in their order.

Approval summaries identify each object by GVK, namespace and name. Cleanup rechecks live ownership and stops if a controller owner has appeared. A Deployment's automatic revision annotation alone does not constitute drift. Review older digests that no longer match exactly before retrying. After a partial write, a retry inherits creation evidence only for the same binding and object UID.

Skipping prune retains bindings. Later plans can still list traceable objects omitted from several versions. Check the GVK, namespace, name, UID and live changes before pruning. An API version change for the same resource does not make it a deletion candidate. After pruning, AgentCD verifies all desired UIDs again and repeats the health checks if `waitReady` is enabled. If another object appears or the reviewed content changes after submission, check the live object and obtain a fresh preview before proceeding.

`spec.waitReady` defaults to false. Set it to true to check every applied object before pruning or advancing the stable version. `spec.timeoutSeconds` covers the whole apply, repair or rollback step, including readiness and worker recovery. It defaults to 300 and accepts 1–86400. A timeout pauses the run with `TIMEOUT`. Inspect `run_context(view=full)` for the first pending object in the step result. Writes already accepted by Kubernetes can remain live. Recheck them before resuming.

```yaml
waitReady: true
timeoutSeconds: 120
healthChecks:
  - gvk: {group: external-secrets.io, version: v1, kind: ExternalSecret}
    namespace: shop
    name: settings
    conditions:
      - {path: ".status.conditions[type=Ready].status", equals: "True"}
```

AgentCD checks Deployment, StatefulSet and DaemonSet rollout, Pod readiness, PVC binding, active Namespaces, LoadBalancer ingress, Job completion, CRD establishment (`Established` and `NamesAccepted`), Gateway `Programmed`, HTTPRoute/GRPCRoute `Accepted` and `ResolvedRefs` across all `parentRefs`, and ExternalSecret/SecretStore/ClusterSecretStore `Ready`. Other resources must exist under the applied UID and satisfy a reported `Ready` condition when present. Add exact string assertions on scalar `.status` fields or a named condition for custom controllers. Every declared object must occur in the pinned bundle and its allowlist. All checks must pass, including observed generation when reported. The preview shows the checks and deadline.

Only a version previously promoted or adopted during the current management period can be restored. AgentCD checks the retained run history and OCI digest. Use the normal approval and submit flow for an unverified version. A rollback checks live identities even when you omit the preview digest. Pruning preserves the old binding until explicit retirement. A missing object can be recreated, but a same-name replacement blocks rollback.

`bundle_rollback` retains extra objects by default. To review cleanup, call `bundle_plan` with `mode=rollback` and the previously promoted `bundleVersion`. Inspect `diffs`, `pruneList`, UIDs and findings. Request `approval_request(mode=bundleRollback)` for that version and preview. A human can execute `bundle_rollback` with the same version, `prune=true`, `previewDigest`, `approvalDigest` and a reason under manual pruning and independent or dual human review. A forward preview cannot authorize this operation. Cleanup covers only additional objects created by this bundle with matching inventory, binding, live UID and content. Adopted objects, entries without creation evidence, PVCs, PVs, Namespaces and CRDs are retained.

For a reviewed change, the worker checks each object's UID and pre-change digest before claiming or updating it. If a new object appears under a name that was absent during preview, the run pauses with `RESOURCE_DRIFT`. Recheck the live owner and request a new preview. Changing only the API version of a resource such as a HorizontalPodAutoscaler keeps the same object out of the deletion list.

For unattended correction, follow the [MCP skill](../skills/agentcd-mcp/SKILL.md) on an explicitly authorized low-risk target. Patrol emits `bundle.drift` with status `Drifted`. With `waitReady` enabled, `BUNDLE_UNHEALTHY` flags a failed health check even if the manifests match. A blocked preview reports its error code. `BUNDLE_OBSERVATION_FAILED` means the controller could not complete the observation. Investigate these conditions before attempting any writes. Only a successful observation with no differences or health issues emits `Resolved`.

Patrol honors `intervalSeconds` on a five-second scheduling tick. If a single observation exhausts its 20-second budget, the leader records an observation failure. After an event acknowledgment or client restart, check `agent_inbox(view=pending)` for unresolved drift. `view=actionable` suggests `bundle_repair` in preview mode to authorized callers. A clean observation closes the item.
