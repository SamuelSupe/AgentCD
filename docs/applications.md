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
| `maxReplicas`, `maxScaleDelta` | Replica count and change limits. |
| `maxChangedResources` | Maximum resources changed by one plan. |
| `onBreach` | `pause` or `rollback` after an execution failure or other covered breach. |
| `decisionTimeoutSeconds` | 1–86,400 seconds per gate. Default 300. |
| `onDecisionTimeout` | `pause` or `rollback` once a decision or controlled hold expires. Defaults to `onBreach`. |
| `spec.drainSeconds` | Top-level fixed drain interval of 1–240 seconds. AgentCD checks route and endpoints during this time. |

Leader change, pause, takeover and handback preserve a running gate clock. Controlled holds after switching traffic also expire. The controller settles in-flight writes before pausing or restoring. Without reversible changes it pauses. An open circuit blocks bypass via continue or handback. Failed recovery blocks new releases. Fix the cause and resume the recorded work. An absent agent cannot respond to business degradation, so plan for observability outages and lost sessions.
