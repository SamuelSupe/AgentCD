# Progressive delivery with an external agent

Preview with `release_plan` and confirm with `release_submit` for initial, blue-green and canary releases. The controller reports Kubernetes facts. Your agent chooses the signals, observation window and decision. Raw data stays on your observability platform.

## Release stages

| Stage | AgentCD checks | Your agent checks |
| --- | --- | --- |
| First release | Candidate readiness, primary Service backends and any required HTTPRoute acceptance | Correct version and configuration at the entry point, business goals without a stable baseline |
| Canary | Preview Service and a separate `reviewN` for each accepted weight | Actual request distribution, coverage, responses and outcomes by version |
| Blue-green | Primary Service cutover (single or multi-Service / `LoadBalancer` with `externalTrafficPolicy: Local` coverage) and backend readiness before `review100` | Candidate traffic across all Services and comparison to the pre-switch baseline |
| Lifecycle hooks | Optional `preDeploy`, `postDeploy`, `prePromote`, `postPromote` (within anchored `cutoverDL`) and zero-loop `postRollback` Jobs | Inspect hook evidence (`Passed`/`Failed`/`Inconclusive`/`Timeout`); never treat a passing hook as a substitute for external business verification |
| Promotion | Explicit 100% authorization, route and endpoint verification, drain interval and final resource check | Actual traffic, business goals and any outstanding requests |
| Recovery | Restored managed resources (including multi-Service selector compensation), availability, optional `postRollback` hook and stable pointer | Independent business recovery and any external effects, including migrations |

The `shop/catalog` example runs 25%, 50% and 100% gates. Only after approval at 100% does AgentCD point the primary Service at the new slot and return the HTTPRoute backend to the primary Service. `shop/shipping` uses one blue-green gate. Real traffic can reach the candidate while a first release or a blue-green switch awaits approval.

## Make one decision

Use the `runId` from the submission receipt as `run`. The examples assume a private temporary directory named by `work`, as in the [quickstart](quickstart.md).

```bash
agentctl run context "$run" --until action --wait-seconds 30 > "$work/context.json"
jq '{cluster,target,externalTaskId,stage,stageReadyAt,routeAcceptedAt,
     configuredTrafficPercent,decisionDeadline,release,control,actions,
     reviews,issues,finished,timedOut,outcome}' "$work/context.json"
```

1. Select external data by `cluster`, `target.namespace`, `target.app`, `release.candidate` and optional `release.stable`. Verify digests, Deployments and slots. Exclude stale, cross-cluster and preview-only requests.
2. Use a fresh window after `stageReadyAt`. For HTTPRoute, `routeAcceptedAt` records when the controller confirmed readiness. A configured weight cannot prove actual traffic. If attribution is uncertain, wait or take an allowed recovery action.
3. Check freshness, coverage, volume, errors, latency and business goals. Save the report externally. Set `ref` to a stable, non-sensitive reference and `reason` to a short factual explanation.
4. Refresh context and compare run, stage, artifacts, iteration, epoch, readiness time and remaining time. Reassess any change. Choose an offered action. Independent reviewers [vote separately](autonomy.md#review-a-live-gate).

### Authorize the next stage

The example declares business success. Use it only when the evidence supports that statement. To authorize without declaring a verdict, omit `businessVerdict` and retain the reason and references. Insufficient evidence alone cannot justify an increase in traffic.

```bash
agentctl run context "$run" > "$work/current.json" &&
jq -e --slurpfile seen "$work/context.json" --arg reason "$reason" --arg ref "$ref" '
  def gate: {cluster,target,runId,appliedRevision,controlEpoch,stage,stageReadyAt,decisionDeadline};
  select(.stageReadyAt and (gate == ($seen[0] | gate))) |
  .actions[] | select(.tool=="run_decide" and (.choices | index("continue"))) |
  select(.arguments as $a | any($seen[0].actions[]; .arguments == $a)) |
  .arguments + {decision:"continue",businessVerdict:"Passed",reason:$reason,evidenceRefs:[$ref]}' \
  "$work/current.json" > "$work/decision.json" &&
  agentctl run decide "$run" -f "$work/decision.json"
```

`evidenceRefs` can identify external tickets, reports or objects with content digests. Keep credentials, signed URLs and sensitive material out of the reason and references. AgentCD records these claims without retrieving or interpreting their contents. The authorized caller is accountable for their accuracy.

### Reject and roll back

For a failed business check choose the gate's `release_rollback` action. Use `Inconclusive` if policy requires rollback despite insufficient evidence. This example uses `Failed`.

```bash
agentctl run context "$run" > "$work/current.json" &&
jq -e --slurpfile seen "$work/context.json" --arg reason "$reason" --arg ref "$ref" '
  def gate: {cluster,target,runId,appliedRevision,controlEpoch,stage,stageReadyAt,decisionDeadline};
  select(.stageReadyAt and (gate == ($seen[0] | gate))) |
  .actions[] | select(.tool=="release_rollback" and .arguments.stepId!=null) |
  select(.arguments as $a | any($seen[0].actions[]; .arguments == $a)) |
  .arguments + {businessVerdict:"Failed",reason:$reason,evidenceRefs:[$ref]}' \
  "$work/current.json" > "$work/recovery.json" &&
  agentctl release rollback -f "$work/recovery.json"
```

Follow recovery on the same run. Inspect `outcome.deliveryOutcome`, `resourceVerification`, `recovery`, `stableVersion` and `businessVerdict`. A `Completed` phase can mean a successful restoration after business rejection.

## Takeover and recovery

- Wait for more samples outside AgentCD. Use `run_context` with `until=change` and a cursor to wait for an operator or timeout instead of repeatedly satisfying `action` at an open gate.
- Request takeover with `run_control`. Wait until `control.mode=Delegated` and you hold the lease before submitting checks or approved templates via `operation_submit`. Use an offered `resumeAt` for handback. The deadline survives takeover, handback and leader changes.
- `onDecisionTimeout` selects pause or rollback. Without reversible changes the run pauses. The external agent acts on business problems. If it goes offline, the controller neither authorizes the next gate nor trips a breaker on business data.
- A historical rollback requires the current stable source run. For failed recovery, address the blocker and resume the recorded work. See [control](workflows.md) and [request recovery](api.md#lost-response-or-missing-local-record).

## Independent observability exercise

The [1.1.1 verification](https://github.com/SamuelSupe/AgentCD/blob/v1.1.1/docs/verification.md) ran Prometheus outside the controller. An external client sends HTTP requests through the real test entry point, reads version and configuration from the demo service, and records latency, status and simulated order acceptance. It queries a window after readiness. The sample counts, time windows and values apply only to this isolated fixture. You can change the external platform without changing the controller, release policy or CRDs.
