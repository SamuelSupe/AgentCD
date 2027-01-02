# Agent inbox, coordination and approvals

Use the inbox to resume work from another session. The current caller, target permissions and execution state determine which actions are available.

## Start with outstanding work

Start with `agent_inbox(view=actionable)`. It filters by subject, control, invitations, reviewer eligibility and votes. Recovery and unknown effects take precedence over interventions, transfers, gates, approvals and repairs. MCP adds `available` and `requiresRole` to pending items. Use `view=pending` for the larger set of unresolved work and `view=events` for durable consumption.

Use `request_get(view=unresolved)` to locate active requests or `view=recent` for completed ones. These require target read access and work without local files. See [lost response recovery](api.md#lost-response-or-missing-local-record).

```bash
agentctl identity get
agentctl agent inbox --view actionable
agentctl agent inbox --view pending
agentctl request get --view unresolved --namespace shop --app shipping
agentctl agent inbox --limit 20 --wait-seconds 20
agentctl app inspect shop/shipping --view diagnosis
agentctl approval get shop/shipping
agentctl rollback readiness shop/shipping
```

1. The default event inbox uses targets with `read` and `subscribe` and requires no setup. `--subscription NAME` selects only the caller's registered subscriptions of that name with their saved filters and checkpoints.
2. Use top-level `next` as `--after` to page targets. Default 20, maximum 100. Only the first page can long-poll for 1–30 seconds. After one pass omit `after` to start the next sweep. Concurrent writes can change later pages.
3. Each item has `target`, `acknowledged`, `latestSequence`, `floor`, `events` and `cursor`. It scans at most 64 events and returns up to eight matches. Filtered empty pages can advance. Deduplicate by cluster, target and event ID. Preserve the checkpoint for an item with `error` and continue other targets.
4. Read `app_inspect(view=diagnosis)` to check stable generation, executor, control epoch, pending step, deadlines, incidents, drift, recovery source and approvals. `delivery` grants backlog visibility. Busy targets can expose only a prior same-generation readiness check. A failed read, `Unknown` or an absent field cannot establish health. Inspect `issues` and refresh actions.
5. After persisting the full page, use `agentctl inbox ack shop/shipping --cursor "$cursor"` per target. Include the same named subscription if applicable. Only acknowledge contiguous processed pages. Explicit `after` on a single target replays history. Omit it for a fresh normal page. Keep target cursors, pagination markers and run cursors separate.

The first default acknowledgement creates `_inbox`. It shares the 64-subscription target limit. To retire it use `agentctl event unsubscribe shop/shipping --subscription _inbox`. Future use starts without that saved acknowledgement. Serialize consumers sharing a subject and checkpoint or use distinct names.

### Reconcile a retention gap

An expired explicit replay returns HTTP 410 `EVENT_CURSOR_EXPIRED`. Omit `after` and read the same subscription. Review the returned `reconciliation` snapshot against live state, current releases, history and pending work. Process the current page. Retired events may be irretrievable. Acknowledge the cursor and `reconcileDigest` from that exact item only after reconciliation.

```bash
agentctl agent inbox --subscription reviewer
# Use both values from the same item after reconciliation.
agentctl inbox ack shop/shipping --subscription reviewer \
  --cursor "$cursor" --reconcile-digest "$reconcile_digest"
```

## Webhook failure and recovery

Enable [the receiver](maintenance.md#webhook-delivery) with `AGENTCD_EVENT_WEBHOOK=1`. In `destination.json` set `maxAttempts` (default 6, range 1–32) and `maxPendingSeconds` (default 600, range 5–86,400). Isolation preserves the original event, route, attempt count, latest error and timestamps and allows later events through. Redelivery can arrive out of order.

```bash
agentctl webhook status shop/shipping --limit 30
agentctl webhook control shop/shipping -f change.json
agentctl webhook status shop/shipping
```

Both status and changes require `read` and `delivery`. Inspect `pending`, `oldestSeconds`, `head`, `delivery`, `deadCount`, `items` and the current `route`. Follow `--after "$next"` up to 100 records a page. Supply an auditable `reason`. CLI accepts a positional target. MCP and HTTP use a nested `target`.

| Mode | Fields | Use |
| --- | --- | --- |
| `isolate` | `eventId` from `head.id` | Isolate the confirmed blocking event. Refresh if it changed. |
| `replay` | Both route fields equal the current `route`. Optional `eventId` | Retry one or all dead letters for a recovered receiver. |
| `migrate` | `fromRoute` from the original `hook`, a different current `toRoute` and no event ID | After an administrator changes the receiver and restarts, move matching queued events and dead letters within the captured range. |

To replay one item, verify that `items[].event.hook` matches the current route. Set the variables from fresh status.

```bash
jq -n --arg id "$event_id" --arg route "$route" \
  '{mode:"replay",eventId:$id,fromRoute:$route,toRoute:$route,
    reason:"Receiver recovered. Verified durable deduplication."}' > change.json
agentctl webhook control shop/shipping -f change.json
```

`Applied` confirms recording. Check the audit run and the subsequent `migration`, `replay.done`, `delivered`, `failed`, `lastError` and backlog. Live delivery alternates with bulk replay. Failed retries stay in the dead log. A receiver may have persisted a request before losing the response. Deduplicate by `Idempotency-Key`. Migration resets only a matching head's retry budget. Replay cannot change the allowlist or advance pull subscriptions. Correct configuration in the Secret.

Dead letters are paged in groups of 64 and retained until successful retry. Monitor [delivery metrics](observability.md). Leader changes, timeouts and isolation can duplicate in-flight messages. Use `lane=incident` on both `webhook_status` and `webhook_control` for the separate worker, cursor, retries and dead letters reserved for incidents. The default is `standard`.

### NotificationPolicy diagnostics and recovery

For declarative [`NotificationPolicy`](maintenance.md#notification-policies-and-feishu) destinations, use the three `operations`-role tools:

```bash
agentctl notification preview shop/shipping --event-type release.completed
agentctl notification status shop/shipping --run-id "$run"
agentctl notification control shop/shipping -f notif-change.json
```

- `notification_preview` (`read` only) dry-runs policy matching for any managed or standalone target, reporting match tiers (`exact`, `label`, `wildcard`), secret availability (`ready`, `secret_unavailable`, `unconfigured`), excluded policies and warnings without exposing credentials.
- `notification_status` (`read` + `delivery`) inspects per-destination cursors, pending counts and dead letters, or explains exact outcomes for a specific `--run-id` or `--event-id` across `no_matching_policy`, `filtered`, `pending`, `delivered`, `failed`, `dead_lettered` and `unknown`. When dead-letter history expires or the delivery record is retired, `unknown` with `reason=delivery_history_unavailable` indicates that the cursor alone cannot prove success. An unreadable archive returns an error.
- `notification_control` (`read` + `delivery`) isolates, replays or migrates one `(target, policy, destination, lane)` idempotently using exact `fromRoute` and `toRoute` fingerprints and a `reason`, without affecting or replaying any sibling destination. If the receiver changes again, pending events covered by the migration are quarantined against the confirmed destination fingerprint. Confirm the receiver before replaying them.

A target can match up to eight active destinations. During policy rotation, retired destinations retain their cursors until their backlog drains. A transient error reading an application or bundle declaration leaves event routing available for retry.

If a Secret was unavailable before the first delivery, automatic isolation (`RouteUnavailable`) or manual isolation (`OperatorIsolated`) can leave a dead letter without `event.hook`. Restore the Secret and verify the destination's current `route` in `notification_status`. Use `mode=replay` with that fingerprint in both `fromRoute` and `toRoute` and the exact `eventId`. Bulk replay and migration skip unbound events. A failed replay retains the confirmed fingerprint for subsequent recovery.

## Verify rollback readiness

For images pinned as `registry/repository@sha256:<64 lowercase hex digits>`, configure the application artifact policy.

```yaml
spec:
  artifactPolicy:
    mode: enforce
    intervalSeconds: 300
```

- By default check on demand. `monitor` adds periodic checks and notifications. `enforce` also verifies plans and submissions, blocking a new managed release on failure. Adoption, rebaselining and repair check their own required images and live constraints. Emergency restoration remains possible.
- Checks run every 5–86,400 seconds, default 300, for active idle applications with a stable release. See `app_inspect(view=live).lastReadiness` and `application.rollback_changed`. Configure patrol separately.
- Enable [the registry](onboarding.md#administrator-setup). Reuse a matching polling source or merge this verification-only source into `sources.json`. Each target can have several repositories, one of which may poll.

```json
{
  "sources": [
    {
      "target": {"namespace": "shop", "app": "shipping"},
      "repository": "registry.example.com/shop/shipping",
      "verifyOnly": true
    }
  ]
}
```

```bash
agentctl rollback readiness shop/shipping --release-version v3
agentctl release plan shop/shipping --release-version v3
```

Inspect `checks` for `candidate`, `stable` and `rollback`. Omit the version to check current state alone. The controller verifies manifests by digest including child manifests, and checks config and layer availability with HEAD. Limits include one index level, 128 descriptors and 1,024 distinct blobs per image. Versioned ConfigMaps must match UID, ownership, immutability and content. `CreateFromPlan` marks a creatable candidate config. Submission checks must still be valid after live and approval verification, within 30 seconds. Refresh after `ARTIFACT_CHECK_STALE` or catalog changes.

`ready` summarizes the required artifacts and snapshots. `rollbackReady` answers whether the stable version has a usable historical rollback. When [`spec.idleSlot`](maintenance.md#retention-policy) is configured, also check `rollbackMode` (`warm` for full-replica standby, `cold` when the idle slot has scaled down and rollback must scale it up and wait for readiness before cutting traffic), `warmUntil` and `idleSlot`. A first release can satisfy only the former. Trace the actual promotion and predecessor, never catalog order. Recheck after restoration. Resolve `TARGET_BUSY` or `RECOVERY_REQUIRED` first. Exercise a cold worker since future connectivity, credentials, scheduling and pulls remain external conditions.

## Change approval and business gates

Configure `DeliveryApplication.spec`. Daily UTC windows include the start and exclude the end, including across midnight. Specify both different endpoints. `dual` requires a window. Other modes default to all day. Proposal validity begins after live verification, default 900 seconds, range 30–86,400. Refresh expired proposals.

```yaml
spec:
  approval:
    mode: dual
    ttlSeconds: 900
    startUTC: "22:00"
    endUTC: "02:00"
```

| Mode | Managed release, adoption, rebaselining or repair | Per running gate |
| --- | --- | --- |
| Default or `autonomous` | Normal preview, reason, grants and window | Executor evaluates the evidence |
| `evidence` | Also require reason and references | Executor supplies gate-specific external evidence |
| `independent` | Evidence and one other identity's approval | One independent affirmative vote |
| `dual` | Evidence and two other identities' approvals | Two distinct independent votes |

When `requireHuman: true` is set, standalone and delegated (`runId != ""`) mutating `operation_submit` calls also enforce the target or run approval policy, UTC change window (rechecked before dispatch) and `evidence` requirements; read-only `observe` and `readOnly: true` diagnostic Jobs remain unrestricted.

### Assign permissions

Merge the following rules into `ReleasePolicy.spec.rules`. Give each reviewer a separate audience-bound token. Reviewers can read proposals, runs and events and vote without deployment rights.

```yaml
- subjects:
    - system:serviceaccount:shop:reviewer-a
    - system:serviceaccount:shop:reviewer-b
  namespaces: [shop]
  apps: [shipping]
  actions: [read, subscribe, approve]
```

The initiator needs `read`, `propose` and all original operation rights. Separately grant `subscribe`, `delivery` or `coordinate` where needed. Verify distinct identities and inspect `app_inspect(view=permissions)`, `approval_get` and `run_context`.

### From preview to execution

1. Review `release_plan`, `app_adopt(mode=preview)`, `app_rebaseline(mode=preview)`, `app_reconcile_template(mode=preview)` or `app_repair(mode=preview)`. Save the allowed `previewDigest`. Prepare up to eight durable references of 256 bytes each, at most 1,024 serialized bytes total, and a reason of at most 512 bytes. Exclude sensitive data.
2. For independent approval use `approval_request` with `mode=release`, `adopt`, `rebaseline`, `reconcileTemplate` or `repair`. Supply `releaseVersion` for all modes except `repair`. One pending or approved proposal is allowed per application. Check status, required votes, window and digest with `approval_get`.
3. Independent identities use `approval_review` with `approvalDigest`, `reason` and `mode=approve` or `reject`. One vote per identity. Any rejection ends the proposal. Only the initiator can `withdraw` a pending or approved proposal.
4. Within the window, the initiator submits the original operation with the exact preview and `proposal.approvalDigest`. The server verifies target, identity, operation, version, live preview, authorization version and validity. `Consumed` links to `consumedBy`. Recover by original ID and content. Reassess rejection, withdrawal, expiry or drift.

[Rebaselining an adopted application](onboarding.md#rebaseline-an-adopted-application) requires at least one independent evidence reference starting at preview, even in `autonomous` mode. For independent approval, reviewers should compare `proposal.rebaseline` in `approval_get` with the evidence for each backend. Check the version change, resource UIDs, differences and lack of rollback. The initiator must keep the approved reason and the evidence references in their original order when applying.

[Template reconciliation](onboarding.md#reconcile-an-adopted-template) always requires `independent` or `dual` approval. Compare `proposal.templateReconciliation` with the before-and-after evidence on every backend. Check both template digests, all additions, the Secret UID if present and any simultaneous pin changes. Supply 1–8 distinct `sha256:` references at preview and preserve their order through confirmation.

For an [exec startup probe](onboarding.md#review-an-exec-startup-probe), independently compute the reviewed probe digest and compare it with `proposed.template.policy.execStartupProbe.digest` in the proposal. Keep the command and arguments out of review text. Each later managed release inheriting the probe requires a new release approval covering the candidate image.

The initiator creates a proposal with the reviewed preview and external evidence.

```bash
jq -n --arg d "$preview" --arg evidence "$evidence" \
  '{mode:"release",releaseVersion:"v3",previewDigest:$d,
    reason:"Deploy the verified v3 artifact",evidenceRefs:[$evidence]}' > proposal.json
agentctl approval request shop/shipping -f proposal.json
agentctl approval get shop/shipping
```

Each independent reviewer checks the proposal under their own identity.

```bash
agentctl approval get shop/shipping
jq -n --arg d "$approval" --arg r "$review_reason" \
  '{mode:"approve",approvalDigest:$d,reason:$r}' > vote.json
agentctl approval review shop/shipping -f vote.json
```

After approval the original initiator submits the change.

```bash
jq -n --arg d "$preview" \
  '{target:{namespace:"shop",app:"shipping"},releaseVersion:"v3",previewDigest:$d}' > release.json
agentctl release submit -f release.json --approval-digest "$approval"
```

### Review a live gate

On `release.waiting_decision` inspect `reviews[]`, configured traffic, candidate, readiness and deadline. Reviewers must be independent of the initiator and current controller. Verify business data externally. Build `gate-vote.json` from the offered `baseRevision`, `controlEpoch`, `stepId`, `iteration` and gate-specific `approvalDigest`. Add `mode` (`approve` or `reject`), a reason and the reviewer's own `evidenceRefs`.

```bash
agentctl run context "$run"
agentctl run review "$run" -f gate-vote.json
```

Vote validity begins at the first review and is bounded by the original deadline. A holder or epoch change requires a fresh digest and votes. After quorum the controller of the run must still submit `run_decide` with `decision=continue`, a reason and external references. Only an explicit `businessVerdict=Passed` declares success. Reviews and renewals never extend the gate deadline.

## Claim and transfer

Use `run_coordinate` at safe stops such as a managed decision, a pause or a delegated run without pending effects. In delegated mode the current holder claims first. For executing work use [takeover](workflows.md). Repair runs cannot be reassigned.

```bash
agentctl run context "$run"
jq -n --argjson rev "$revision" --argjson epoch "$epoch" \
  '{baseRevision:$rev,controlEpoch:$epoch,mode:"claim",
    leaseSeconds:120,reason:"Investigate current release evidence"}' > assignment.json
agentctl run coordinate "$run" -f assignment.json
```

Send current `baseRevision`, `controlEpoch` and a reason. Refresh after each change. Claiming or accepting requires `read`, `coordinate`, `control`, `takeover` and remaining plan rights. Automatic mode also requires `decide` and managed releases require `release`. Independent approvers cannot become executors of the same change.

| Mode | Effect |
| --- | --- |
| `claim`, `renew` | Default 300 seconds, range 5–3,600. Existing delegation limits still apply. |
| `offer` | Name the complete `assignee` identity. Eligibility is checked. The current holder retains control. |
| `accept` | The invited identity accepts after inspecting context. An optional lease applies after reauthorization. |
| `withdraw` | The holder revokes an unaccepted invitation. |
| `release` | Relinquish the claim. Use `run_control` for handback to managed execution. |

Leases must remain valid through reauthorization. After `ASSIGNMENT_CHANGED` or `CONTROL_CHANGED`, refresh ownership, epoch and deadline. Expiry never approves a release. Old writes become stale after an epoch change. Overriding an active claim requires `replace`. Resolve unknown effects under the correct authority before ordinary claims.

## Emergency recovery

Rollback checks `rollback`, `rollbackCreated` when necessary, resource permissions, control, ownership and recovery prerequisites. A closed forward window, missing forward approval or failed registry check alone cannot veto a recovery attempt. Take over if necessary. Preserve service when backend readiness is uncertain. Fix the cause, resume and verify execution, stable generation, actual Pod images and external business evidence.

See the [isolated tests](https://github.com/SamuelSupe/AgentCD/blob/v1.2.3/test/e2e/autonomy.py) and [verification](verification.md).
