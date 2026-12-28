# Release execution and control

Managed releases and standalone operations share authorization, durable request records and recovery. Choose the scope before writing.

## Two operation scopes

`release_plan` builds a plan from a registered application, version, policy and live state. `release_submit` confirms that preview. AgentCD manages dependencies, concurrent independent branches, resource exclusion, bounded retries and gates. Each dispatched operation has a stable ID. The plan is inspectable. To change it, end or recover the current run safely and plan again. Arbitrary workflow uploads, live edits and skipping gates are outside this interface.

`operation_submit` accepts one structured `action` per request.

| Scope | Arguments | Constraints |
| --- | --- | --- |
| Idle target | `target` and `action` | Opens a separate run. An occupied target returns `TARGET_BUSY`. |
| Delegated run | `runId`, `baseRevision`, `controlEpoch` and `action` | Appends a manual operation. Requires `Delegated` and a valid lease. |
| Managed application | Choose one scope above | Authorized observations and checks. Only active applications can start registered Jobs. Managed releases own workload writes and traffic changes. |

See `agentctl schema operation_submit`. An unmanaged target may permit a [scale operation](../examples/shop/scale.json). For a read-only check during takeover, substitute the actual ID, revision and epoch from `run_context.actions`.

```json
{"runId":"run-example","baseRevision":1,"controlEpoch":2,"action":{"type":"endpoints","name":"catalog","minReady":1}}
```

## Registered Job templates

An administrator defines `ReleasePolicy.spec.rules[].jobs`. The same rule must scope `subjects`, `namespaces` and `apps` and grant the required `operation` and `job` actions. This fragment comes from the [orders policy](../examples/shop/access.yaml).

```yaml
jobs:
- name: smoke-v1
  purpose: check
  image: docker.io/library/busybox@sha256:73aaf090f3d85aa34ee199857f03fa3a95c8ede2ffd4cc2cdb5b94e566b11662
  serviceAccount: orders-script
  interpreter: /bin/sh
  script: echo fixed-ok
```

The agent selects an allowed template by name. Run `agentctl operation submit -f examples/shop/job-fixed.json` with the following request.

```json
{
  "target": {"namespace": "shop", "app": "orders"},
  "action": {"type": "job", "template": "smoke-v1"}
}
```

- Purpose is `check` or `migration`. Administrators pin a SHA-256 image and define script, interpreter, service account, optional `secretRefs` (up to two workload-namespace Secrets mounted via `envFrom`) and verification. Callers cannot override them.
- [Release lifecycle hooks](applications.md#release-lifecycle-hooks) (`preDeploy`, `postDeploy`, `prePromote`, `postPromote`, `postRollback`) reuse these templates with stricter eligibility: non-direct `check` templates with `effect.type=none`, `verification=jobExit` and `requireEvidence=false`. Hook Jobs report structured JSON to `/dev/termination-log` (fail-closed `Passed`/`Failed`/`Inconclusive`/`Timeout`, exit `75` for `Inconclusive`).
- Suspended and archived applications return `APP_INACTIVE`. Admission pins the template digest. Dispatch rechecks it and authorization. An updated template cannot replace an admitted one. For dispatched work AgentCD verifies the original Job identity, terminal state and stopped Pods.
- Ordinary Jobs omit the service account token. Direct cluster access requires `direct: true`, an exact `boundTarget` and minimal RBAC. The [separate account](../examples/shop/direct-access.yaml) can read only a specified Deployment. Kubernetes RBAC governs its token.
- Migrations, direct access and `requireEvidence` require extra evidence. Verify by operation ID in the business system. An exit code alone cannot justify retrying a migration.

### Declare external effects

The following fields describe a migration that permanently changes an orders table.

```yaml
purpose: migration
effect:
  type: database
  reversibility: irreversible
  verification: externalReceipt
  instructions: "Check the migration ledger by AGENTCD_OPERATION_ID and verify the new schema."
```

| Field | Rules |
| --- | --- |
| `type` | `none`, `database`, `external` or `cluster`. Defaults are `database` for migration, `cluster` for direct access and `none` for ordinary checks. The first two cannot declare `none`. |
| `reversibility` | `notApplicable` for no effect. Otherwise `irreversible` by default, or `compensatable` when a separate compensation process exists. |
| `verification` | Ordinary checks default to `jobExit`. Declared effects, migration, direct access and `requireEvidence` force `externalReceipt`. |
| `instructions` | Optional single line, up to 256 bytes. Exclude credentials. |

`app_inspect(view=permissions)` shows effective declarations. `release_plan.optionalTemplateRisks` describes optional templates. A release never launches them implicitly. Changes to templates or existing risks invalidate an old preview. `run_context.attempts[].effect` records the declaration at dispatch.

After the Job stops, verify `externalReceipt` by `AGENTCD_OPERATION_ID` in the business system. With `run_control` and `resolve` provide `Succeeded` or `Failed` and an auditable `evidence` reference. The verifier owns the external assertion. Success clears the pending error. Failure records `CONFIRMED_FAILED`. The original event preserves the reason for uncertainty.

Review `release.rollbackLimits` for releases and top-level `rollbackLimits` for standalone operations and compact receipts. Up to six groups summarize type, reversibility, count, latest operation, template, status and receipt marker. Even a failed or unknown operation may have partial effects. Full references last as long as the run. `rollback_readiness` checks restoration prerequisites. `ManagedKubernetesOnly` covers managed Kubernetes resources. SQL, external calls and direct template writes need separate review. Follow `externalReviewRequired` after `Restored` and obtain separate authorization for compensation.

## Takeover, handback and lost connections

Use `run_control`, `agentctl run control RUN -f command.json` or `POST /v1/runs/{runId}/control`. Refresh `run_context` and start with `actions[].arguments`.

| Control | Required behavior |
| --- | --- |
| `takeover` | `leaseSeconds` defaults to 300, maximum 86,400. Wait through `Draining` until old work stops and `Delegated` starts with a new epoch. Replacing an unexpired holder requires `replace`. |
| `renew` | The current holder explicitly extends the lease. Reads and open MCP sessions do not renew it. |
| `handback` | Choose an offered `resumeAt`. After settling writes and rechecking permissions, dependencies and live state, control returns to `Managed`. |
| `pause` / `resume` | Pause into `Suspended` and resume at an offered location. |
| `cancel` | Stop further scheduling. Changes already made remain. Managed rollback cannot be cancelled. |
| `resolve` | For `Unknown` provide `operationId`, `resolution` (`Succeeded` or `Failed`) and an `evidence` reference of 4–512 characters. |

By default in-flight operations finish naturally. `cancelActive=true` requires extra permission. Stopping a Job tightens its active deadline and still requires terminal and Pod checks. Verify native writes. Wait for an empty `blockingOperations` and confirm the new mode and epoch.

Takeover preserves the open gate and deadline. Hand back at an offered location such as `review25`. During rollback the location uses `stepId=rollback` and the recovery cursor plus one. `$end` requires all steps to be complete.

```json
{"baseRevision":1,"controlEpoch":2,"control":"handback","resumeAt":{"stepId":"review25","iteration":1}}
```

A disconnect leaves managed work running. Expired delegation stops new standalone actions, waits for verification, then pauses and clears the holder. An authorized subject can take over. A receipt while `Draining` does not grant ownership. `run_coordinate` manages separate collaboration claims and transfers.

### Resolve outstanding operations

1. Read `blockingOperations` and `control`. An undispatched managed step in `Ready` is a reservation. Handback to that location preserves its ID, version and original deadline. A proven unsent manual action frozen by handback or lease expiration records `Cancelled / NOT_DISPATCHED`. After a crash with dispatch recorded, verify the live effect first.
2. When a lease has expired and automatic verification is blocked, a successor with `takeover` and `resolve` can request control. Replacing that successor also requires `replace`. The run stays in `Draining` with the same epoch. The former holder cannot submit receipts. Granting a lease waits for all blockers.
3. A permitted controller or designated successor with `resolve` submits evidence. Successful Kubernetes writes require the original operation marker, UID and managed fields. Deletion requires confirmed absence. A proven unsent deletion can only be reported as failed, with the original UID still present and deletion unstarted. A Job without reliable terminal state remains blocked.
4. Refresh epoch, blockers and actions. A confirmed failure resumes failure handling at the same step and iteration. It cannot authorize a duplicate write. Partial rollback needs a new explicit recovery command.

## Rollback

Use `release_rollback` with the [appropriate input set](api.md#rollback) for an active run, a gate or a stable release. Resolve conflicts and missing dependencies before resuming the remaining work. Confirm the prior request failed before assigning a new ID.

```bash
agentctl release rollback shop/catalog --source-run-id "$stable_run"
```

Restore the recorded managed fields in dependency order, covering configuration, workloads, readiness, HTTPRoute, Services (including multi-Service blue-green selector compensation and original pre-adoption selectors on `ClusterIP` and `LoadBalancer` Services) and Ingress, followed by any configured zero-loop `postRollback` hook. Multiple writes to one HTTPRoute UID collapse to its initial rules. Recovery verifies traffic entry, `externalTrafficPolicy: Local` coverage and any required drain period before cleanup. Previous config references return while newly created immutable ConfigMaps remain. Removing new HTTPRoutes, Ingresses, Services and Deployments requires `rollbackCreated` and checks the original UID, spec digest and current resource version. Externally modified resources remain for investigation.

Secret contents, databases, external Job effects and unrelated fields are outside the rollback scope. `run.rollback` records source, order, cursor and state. `steps[].undoOf` identifies each reversed operation. Inspect restored and failed items before taking another action.
