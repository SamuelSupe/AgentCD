---
name: agentcd-cli
description: Use agentctl to plan and deliver Kubernetes releases, correlate external tasks, judge stages using independent telemetry, resume across sessions and recover failures.
---

# Deliver an application from a shell

Stay within the authorized cluster, target, version and objective. Stop after preview when asked to plan. Keep secrets and raw telemetry outside AgentCD. Use `AGENTCD_SERVER` (HTTPS), `AGENTCD_TOKEN_FILE`, optional `AGENTCD_CA` and a private `AGENTCD_STATE_DIR`. Inspect `agentctl help`, `agentctl schema` for 15 core tools, `agentctl schema --all` for all 51 tools, or `agentctl schema run_decide`. The MCP guide is available offline via `agentctl skill get mcp`.

## Discover and resume

For ManifestBundle retirement, use `agentctl app environment NAMESPACE/APP --mode preview --environment-action bundleDetach` to retain everything, or `bundleUninstall` to review specific deletions. Check the namespace, GVK, UID and disposition of every binding, including previously retained objects. Only a human may apply. Uninstall also requires manual prune and approval for that exact preview. Stop on changed evidence.

For a delegated application use `agentctl app environment stage/billing --mode preview --environment-action provision --environment-template web`. Check the template, target and digest before applying with `--mode apply --preview-digest DIGEST --reason TEXT`. Archive keeps resources. A human must review and execute a separate detach or uninstall.

When resuming a multi-application stage, use the original `--external-task-id` with `agentctl request get --view recent` and `agentctl run list`. Match each target and inspect its run before proceeding. Confirm the intended stable release on all targets before promotion to another environment.

```bash
agentctl identity get
agentctl agent inbox --view actionable --limit 10
agentctl app list
app=shop/catalog
version=v2
agentctl app inspect "$app"
agentctl artifact list "$app"
```

Read the active run, stable and previous versions, recovery obligations, permissions and risk policy. Use `--view summary`, `permissions`, `live` or `diagnosis` for narrower inspection. Use `--view pending` on the inbox to see obligations across owners. Neither work view advances event consumption.

Look up lost replies by `agentctl request get "$id"`. With no ID, search your own `--view unresolved` and then `--view recent`. Use the external scheduler ID if known. Check `agentctl request local` for a local journal. Reuse the original subject, request ID and exact body after an ambiguous write. Never submit a replacement while its effect is unknown.

```bash
agentctl request get --view unresolved --namespace shop --app catalog
agentctl request get --view recent --external-task-id "$task" --limit 10
```

## Plan and submit

```bash
umask 077
work=$(mktemp -d)
agentctl release plan "$app" --release-version "$version" > "$work/plan.json"
jq '{target,allowed,findings,impacts,release,previewDigest}' "$work/plan.json"
```

Check the exact diff, risk limits, rollback readiness, lifecycle hooks (`release.hooks`), notification coverage (`notifications`) and external effects. On blue-green applications with multi-port or `LoadBalancer` Services, inspect `LOCAL_TRAFFIC_POLICY` findings and `affectedServices`. When `spec.idleSlot` is enabled, inspect `IDLE_SLOT_POLICY` findings and check `rollbackMode` (`warm` vs `cold`), `warmUntil` and `idleSlot` in `app inspect` or `rollback readiness`—a `cold` rollback scales the idle slot back up and waits for readiness before switching traffic. For protected releases obtain the required `approval request`, `approval get` and `approval review` results. Include the approved fields and digest. The following example assumes an approved scope with no separate review requirement. Set `task` to the scheduler's ID, or omit the optional flag. It correlates commands and events. Idempotency uses `requestId`.

```bash
jq -e 'select(.allowed) | {target,releaseVersion:.release.candidate.version,previewDigest}' \
  "$work/plan.json" > "$work/release.json" &&
  agentctl release submit -f "$work/release.json" --external-task-id "$task" > "$work/receipt.json" &&
  run=$(jq -er .runId "$work/receipt.json")
```

Keep the request ID, run ID and cursor. `Pending` can still take effect. `Applied` confirms admission. Plan again after `PREVIEW_STALE`.

## Judge and decide

```bash
agentctl run context "$run" --until action --wait-seconds 20 > "$work/context.json"
jq '{cluster,target,stage,configuredTrafficPercent,routeAcceptedAt,stageReadyAt,decisionDeadline,
     release,runState,control,actions,reviews,issues,cursor,finished,outcome}' "$work/context.json"
```

Use `--cursor "$cursor" --until change` to await another actor. A current condition can match with `changed=false`. All modes wake on completion. Keep the new cursor on a timeout. On `CURSOR_EXPIRED` reload without it. Use `--view full` for the execution record and `assessmentHistory`.

At each decision, including bootstrap and 100%, query an independent observability platform with your own tools. AgentCD checks Kubernetes resources and any configured policy-approved lifecycle hooks (`preDeploy`, `postDeploy`, `prePromote`, `postPromote`, `postRollback`). A `postPromote` hook runs under the anchored cutover deadline and records `HOOK_FAILED`, `HOOK_INCONCLUSIVE`, `HOOK_TIMEOUT`, `INVALID_HOOK_OUTPUT` or `STALE_HOOK_RESULT` when fail-closed checks do not pass; hook evidence never replaces your independent business judgment. AgentCD never queries business telemetry or follows your references. Match cluster, target, candidate and stable versions, artifact, slot and cohort. Require sufficient fresh samples after `stageReadyAt`. A configured traffic weight cannot prove actual traffic. Check errors, latency and business objectives. Refresh context and confirm unchanged stage, control, revision, deadline and required votes before acting.

Only after a verified pass, supply your factual `reason` and durable external `ref`. Build the decision from the current offered arguments. Keep credentials, raw data and signed links out of the audit record.

```bash
agentctl run context "$run" > "$work/current.json"
jq -e --arg reason "$reason" --arg ref "$ref" '
  .actions[] | select(.tool=="run_decide" and (.choices | index("continue"))) |
  .arguments + {decision:"continue",businessVerdict:"Passed",reason:$reason,evidenceRefs:[$ref]}' \
  "$work/current.json" > "$work/decision.json" &&
  agentctl run decide "$run" -f "$work/decision.json"
```

Declare `businessVerdict="Passed"` only after verifying the business objective. An authorized continuation still requires reason and references. Omitting the final verdict leaves the business result `NotEvaluated`. Never infer success from readiness or missing data. When a check fails, use the offered `release_rollback` arguments with step and iteration in `agentctl release rollback -f recovery.json`. Record `Failed` or `Inconclusive` with reason and references when declaring an assessment. Wait for more external information or escalate when appropriate. Waiting and takeover preserve the original deadline. Timeout follows policy.

Repeat for every gate. Confirm `finished`, delivery outcome, stable version, resource verification, external verdict and recovery separately. Check `agentctl release history "$app"` and live state. Ongoing business monitoring stays external. To reverse a current promotion use `agentctl release rollback "$app" --source-run-id "$source"` and verify again.

## Control, events and administration

- For CI Pod settings, check `app inspect --view permissions` for `canRegisterTemplate`. Use `artifact register NAMESPACE/APP --release-version VERSION --image REPO@sha256:DIGEST --pod-template FILE` with public JSON settings. Omitted values inherit. Use `remove` for previously approved keys, then inspect the effective release template and obtain new independent or dual approval.

- `agentctl run control "$run" -f command.json` handles pause, takeover, renew, handback, resume and resolution. Use the latest epoch, revision and offered position. Wait for delegated control before submitting a run-scoped operation; on `requireHuman: true` targets, mutating delegated `operation submit` still enforces approval, UTC windows and `evidence` (read-only `observe` and `readOnly: true` diagnostic jobs remain allowed). Managed changes stay within the approved plan. Use pre-registered Job templates. Verify ambiguous effects against independent receipts before resolving. Rollback covers managed Kubernetes resources only.
- `agentctl agent inbox "$app" --wait-seconds 20` reads events. Deduplicate by cluster, target and event ID. For a single target, omit `--after` for a checkpoint page. Use `--after start` or an event ID for historical replay only. Never advance a checkpoint from a replay. Follow fleet `next` as `--after`. Reconcile any gap. Only acknowledge complete, durably processed pages via `agentctl inbox ack "$app" --cursor "$cursor"` with the same subscription and reconciliation digest where required.
- Reviewers use `run review` with their own reason and references. Collaborators use `run coordinate`. Check a new review digest after a transfer. Use `app adopt` or `app repair` with `--mode preview` before `--mode apply`, confirming digest, reason, version when adopting, and any required approval. Multi-port and existing `LoadBalancer` blue-green adoption patches Service selectors in place without mutating `clusterIP`, `nodePort`, `loadBalancerClass` or sidecars, and enforces `localTrafficMode` (`requireOverlap`, `preserveNodes`, `anyNode`) for `externalTrafficPolicy: Local`. Register immutable digests with `artifact register`. Change lifecycle with `app control` only under explicit authority.
- After independently verifying an emergency change to a previously adopted app, use `agentctl app rebaseline "$app" --mode preview --release-version "$version" --evidence-refs "$ref"` with the dedicated `rebaseline` grant. Inspect differences, UIDs, backends and rollback limitations. If review is required, request it with mode `rebaseline` and keep the reviewed reason and evidence unchanged. To confirm, repeat the same version and evidence with `--mode apply --preview-digest "$digest" --reason "$reason"` and the required `--approval-digest` if applicable. Separate references with commas, or use `-f` JSON for references containing commas. Confirm `Rebaselined` and check `agentctl app inspect "$app" --view live`. Workloads and traffic stay unchanged.
- When changing an artifact shared with an init container, require the loader name in `proposed.initContainer` and exactly two matching pin changes, one per container. Stop for missing or inconsistent evidence on any backend. Use a separate template review for a new probe or telemetry mount. Never substitute a normal release or edit management records to bypass a rejection.
- Preview verified template changes (bounded non-topological edits via `reviewedDigest`, 1–4 `readonlySecretMounts`, or legacy startup probes / `telemetry`) with `agentctl app reconcile-template "$app" --mode preview --release-version "$version" --evidence-refs "$ref"`. Compute offline digests with `agentctl template-digest -f reviewed-deployment.json --container APP`, `agentctl secret-items-digest -f reviewed-items.json` (alias `telemetry-items-digest`), or legacy `agentctl exec-probe-digest -f reviewed-probe.json`. Use the current version for template-only changes. Require `reconcileTemplate` and, if the artifact pin changes too, `rebaseline`. Inspect both template digests, exact additions, backend identities and any Secret UIDs. Supply 1–8 distinct `sha256:` references to independent evidence with 64 lowercase hex digits each. Use `agentctl approval request` with `mode=reconcileTemplate`. After independent or dual approval, the initiator repeats the reviewed inputs using `--mode apply --preview-digest "$digest" --reason "$reason" --approval-digest "$approval"`. Verify `TemplateReconciled` and live health; keep probe commands, arguments and Secret contents out of requests and reviews. Each managed release inheriting an exec startup probe needs fresh approval covering the candidate image and probe digest.
- Use `agentctl notification preview NAMESPACE/APP` to dry-run `NotificationPolicy` matching and secret status, `agentctl notification status NAMESPACE/APP` (with optional `--run-id` or `--event-id`) to explain per-destination delivery outcomes across Feishu, Slack, DingTalk, WeCom and HTTPS webhook sinks, and `agentctl notification control` to isolate, replay or migrate one `(target, policy, destination, lane)` without affecting other destinations.
- If a missing Secret left a dead letter without an original route, restore the Secret and verify the destination's current `route`. Replay only the exact `eventId` with that fingerprint in both `fromRoute` and `toRoute`. Confirm delivery in the same lane.

## Human-assisted stateful delivery and ManifestBundle

Inspect `waitReady`, `timeoutSeconds` and custom health checks in the bundle plan. For rollback cleanup, use `agentctl bundle plan NAMESPACE/APP --mode rollback --bundle-version VERSION`. Review the UIDs and changes before requesting `agentctl approval request NAMESPACE/APP --mode bundleRollback --bundle-version VERSION --preview-digest HEX --reason TEXT --evidence-refs REF`. An authorized human can then use `agentctl bundle rollback NAMESPACE/APP --bundle-version VERSION --prune --preview-digest HEX --approval-digest HEX --reason TEXT`. Omit cleanup to retain additional objects.

Stateful targets (`StatefulSet` with `strategy: partition`, Operator `CustomResource` with `strategy: operator`, and `DaemonSet` with `strategy: wave`) enforce human governance (`requireHuman: true`, UTC maintenance window, `dataCompatibility: forwardOnly` default). Check `agentctl identity get` for `isHuman` and `principalClass`; `system:serviceaccount:` subjects are never human (`403 HUMAN_APPROVAL_REQUIRED`).

- **Zero-write AI copilot**: Run `readOnly: true` diagnostic job templates, draft release or Day-2 operational proposals with `agentctl approval request NAMESPACE/APP --mode release|operation|bundle --reason TEXT --evidence-refs REF[,REF...]` (use `--operation-template TEMPLATE` for `mode=operation` such as primary stepdown, backup snapshot or PVC expansion), and post non-binding gate assessments with `agentctl run review RUN --mode assess --base-revision N --control-epoch N --step-id STEP --iteration N --recommendation proceed|pause|rollback|investigate --summary TEXT --reason TEXT --evidence-refs REF`. Assessments never count as approval votes, never advance gates and never extend deadlines.
- **Human review and emergency stop**: Humans inspect separated Control-Plane Ground Truth vs AI Agent Assessment panels and decide via `agentctl review list`, `agentctl review show NAMESPACE/APP`, and `agentctl review decide NAMESPACE/APP --continue|--freeze|--rollback --reason TEXT --evidence-refs REF`. High-risk or `forwardOnly` continuations and rollbacks require explicit `--confirm NAMESPACE/APP` (or interactive confirmation); `--freeze` pauses immediately. `forwardOnly` releases freeze on timeout or breach and never auto-roll back; PVCs are never deleted.
- **ManifestBundle (Track B infrastructure)**: CI renders static manifests into an immutable OCI bundle (`@sha256:`) and registers it via `agentctl bundle register`. Inspect with `agentctl bundle list` / `bundle inspect`, dry-run Server-Side Apply with `agentctl bundle plan NAMESPACE/APP --bundle-version VERSION`, adopt live objects with `agentctl bundle adopt --mode preview|apply`, apply with `agentctl bundle submit` (add `--prune` only under `prunePolicy: manual` after preview and approval), reconcile drift with `agentctl bundle repair`, or reverse with `agentctl bundle rollback`. Plaintext `v1/Secret` writes, `"*"` GVK wildcards, deleting `PVC`/`PV`/`Namespace`/`CRD`, and taking over `DeliveryApplication`-owned resources (`OWNERSHIP_CONFLICT`) are hard-forbidden.
- **Migration discovery**: Run `agentctl discover --namespace NS [--output text|json|yaml] [--out-dir DIR]` for a read-only cluster scan (never reads Secrets) producing a green/yellow/red readiness report, Argo CD/Flux/Helm/HPA/PVC/`matchExpressions`/`INVALID_IMAGE_REF` findings and ready-to-edit `DeliveryApplication`, `ReleasePolicy` and `ManifestBundle` YAML drafts written safely through `os.OpenRoot`.
