# Architecture and execution boundaries

Run one Go control plane per cluster with two replicas by default. Administrators define applications, risks and Job templates. The external agent selects a version, queries its own platform and decides when to advance or recover. AgentCD executes and verifies Kubernetes changes. If the agent disconnects at a gate, the current traffic configuration stays in effect until intervention or the configured timeout response.

```text
Observability platform  ← queries and reports →  External AI agent
                                                   │
                                     MCP stdio / CLI / HTTPS
                                                   │
                                    TokenReview and target grants
                                                   │
                                   Lease leader ← standby forwarding
                                                   │
                  Applications → plans → releases / standalone operations
                                                   │
                                 Conditional ReleaseTarget updates
                     ┌───────────────┬─────────────┴──────┬──────────────┐
               Plans and runs    Kubernetes executor    Event log    OTLP export
                                  Resources and Jobs    Inbox and HTTPS
```

## Follow a request through the code

| Behavior | Source | Invariant |
| --- | --- | --- |
| Inputs | [operations.go](https://github.com/SamuelSupe/AgentCD/blob/v1.0.0/internal/contract/operations.go), [arguments.go](https://github.com/SamuelSupe/AgentCD/blob/v1.0.0/cmd/agentctl/arguments.go), [query.go](https://github.com/SamuelSupe/AgentCD/blob/v1.0.0/internal/transport/query.go) | Use the same field definitions for query parameters and OpenAPI. Path variables cannot be duplicated in the query. |
| Submission and replay | [requests.go](https://github.com/SamuelSupe/AgentCD/blob/v1.0.0/internal/controller/requests.go), [admission.go](https://github.com/SamuelSupe/AgentCD/blob/v1.0.0/internal/controller/admission.go), [apply.go](https://github.com/SamuelSupe/AgentCD/blob/v1.0.0/internal/controller/apply.go) | Authorize at admission and execution. Recover recorded receipts before repeating work. |
| Control and gates | [control.go](https://github.com/SamuelSupe/AgentCD/blob/v1.0.0/internal/controller/control.go), [gate_review.go](https://github.com/SamuelSupe/AgentCD/blob/v1.0.0/internal/controller/gate_review.go), [handoff.go](https://github.com/SamuelSupe/AgentCD/blob/v1.0.0/internal/controller/handoff.go) | Verify resume position and remaining permissions before handback and after in-flight work settles. |
| Dispatch and recovery | [reconcile.go](https://github.com/SamuelSupe/AgentCD/blob/v1.0.0/internal/controller/reconcile.go), [work_item.go](https://github.com/SamuelSupe/AgentCD/blob/v1.0.0/internal/controller/work_item.go), [restore.go](https://github.com/SamuelSupe/AgentCD/blob/v1.0.0/internal/workflow/restore.go) | Persist intent before dispatch. Resume with the recorded revision and rollback cursor. |
| Resource verification | [managed_fields.go](https://github.com/SamuelSupe/AgentCD/blob/v1.0.0/internal/executor/managed_fields.go), [patrol.go](https://github.com/SamuelSupe/AgentCD/blob/v1.0.0/internal/executor/patrol.go), [repair.go](https://github.com/SamuelSupe/AgentCD/blob/v1.0.0/internal/executor/repair.go) | Patrol and delivery compare the same managed fields. Refresh identity and differences before repair. |
| Jobs | [job.go](https://github.com/SamuelSupe/AgentCD/blob/v1.0.0/internal/executor/job.go), [effects.go](https://github.com/SamuelSupe/AgentCD/blob/v1.0.0/internal/controller/effects.go) | Follow the same Job after ambiguous creation. Verify Job and Pod termination even after cancellation. |
| Events | [event_delivery.go](https://github.com/SamuelSupe/AgentCD/blob/v1.0.0/internal/controller/event_delivery.go), [dead_letters.go](https://github.com/SamuelSupe/AgentCD/blob/v1.0.0/internal/controller/dead_letters.go) | After delivery re-read the cursor and route. Separate live and replay receipts. |
| Queries | [pagination.go](https://github.com/SamuelSupe/AgentCD/blob/v1.0.0/internal/controller/pagination.go), [options.go](https://github.com/SamuelSupe/AgentCD/blob/v1.0.0/internal/controller/options.go), [actions.go](https://github.com/SamuelSupe/AgentCD/blob/v1.0.0/internal/controller/actions.go) | Page only readable items. Reauthorize every suggested action when used. |

See [verification](verification.md) for release, rollback and failover exercises.

## Nine custom resources

The [CRDs](../deploy/crds.yaml) use `agentcd.io/v1alpha1`. Product release numbers and Kubernetes API group versions are separate. Management state lives in the controller namespace.

| Kind | Responsibility | Consistency rule |
| --- | --- | --- |
| `DeliveryApplication` | Target, slots, services, versions, sources, thresholds, patrol and approval policy | Administrator-owned `namespace.app` declaration. The controller reads it. |
| `ReleaseTarget` | Mode, stable and previous versions, history head, recovery lock, active run, epoch, pending receipts, catalog, proposals, inspection, archive references and cursors | One conditional status update commits a target transition. |
| `ResourceBinding` | Resource kind, name, owning application and current or retired UID | Namespace, kind and name identify a resource independently of the application. |
| `WorkflowRun` | Historical steps, manual operations, before and after values, handoff and recovery cursor | The current snapshot on the target is authoritative. Synchronize history before replacing it. |
| `WorkflowRevision` | Plan, author, run and revision | Immutable content-based identity. Only a target reference activates a revision. |
| `ChangeRequest` | Subject, timestamped request ID, canonical command, digest, expiry and result | One admitted command per subject and ID. Retention is separate from run history. |
| `IncidentNotification` | Kubernetes Warning receipt, errors and next retry | Same name as the run. HTTPS delivery uses the event log. |
| `DeliveryArchive` | Artifact identities, event pages, dead-letter pages and run summaries | Immutable pages become visible through target references. Verify summaries before removing originals. |
| `ReleasePolicy` | Allowed identities, targets, actions and argument constraints | Each action must fit a complete administrator-defined rule. |

## Events, retention and patrol

The target commits state and event sequence together. The controller writes an immutable page for every 64 entries before publishing its reference. The next leader resumes from committed sequence and delivery progress. Subscription and artifact changes use separate audit runs, preserving the release head, gate and epoch. Webhook delivery keeps independent standard and incident lanes. Consumption checkpoints are separate from live work.

Retention preserves stable and rollback sources, outstanding commands, unresolved effects and other active references. The [maintenance guide](maintenance.md) details archive lifetimes, optional config cleanup, drift detection and per-caller repair previews. Background patrol checks the stable baseline only when the application is idle.

## Authority and rollback readiness

A policy may require evidence, independent approval or dual review. A ticket binds the initiating subject, action and exact preview. Gate votes bind the current execution position and control epoch. A transfer can invalidate earlier reviews. UTC windows and leases are checked when used. Neither postpones a running protection deadline.

Artifact readiness follows actual stable and recovery sources. Verify registry data by digest, versioned configuration and the stored predecessor snapshot. A protected forward deployment can be denied while emergency rollback remains available under separate checks. See [approvals and recovery](autonomy.md).

## Artifact intake, adoption and telemetry

Static declarations, administrator-bound registry polling and explicit CI registration populate a version catalog. Intake never schedules a release implicitly. Adoption records verified UIDs, templates and the existing Service selector without switching traffic. After interruption, complete only bindings for the original identities. See [adoption](onboarding.md).

Platform telemetry flows outward to an [OTLP Collector](observability.md). Declaration, request and execution records remain authoritative if it is offline. Business measurements and evidence storage belong to the external agent and its platform.

## Promotion

The planner distinguishes first release, blue-green and canary. Each requires an explicit 100% decision. Canary adds intermediate decisions after the Gateway accepts each configured weight. Before promotion the controller normalizes the public entry point as needed, checks backends and route, waits the fixed drain interval and verifies final resource identity and ownership.

One conditional target update commits the stable pointer, generation, history result and `Promoted` outcome. Recovery similarly verifies before recording `Restored`. An external rejection and successful resource recovery can coexist. Patrol never treats Kubernetes health as business performance.

## Leader and standby

A Kubernetes Lease elects a single writer. The standby forwards to the active leader and checks the serving path for readiness. A term change stops stale workers. The next leader reconciles persisted commands, ambiguous operations, protections and retention before serving as ready. An old request may already have reached Kubernetes. Conditional writes and effect verification remain necessary across the Lease boundary. See [failover](resilience.md#failover).

## Submission and restart

1. TokenReview verifies the audience and supplies the username. Cluster storage isolates records. The subject and business ID determine request identity. Check existing receipts and read rights before new-request timing, arguments and grants.
2. Persist the request and prepare an immutable plan revision. Reconciliation or restart can complete pending commands. Existing runs require revision and control checks.
3. Commit the target with enough information to project run and request receipts. Clear that pending record only after both projections are confirmed. Reconciliation repairs interrupted projections even for idle targets and runs waiting for decisions.
4. Prepare the write and before-state. Recheck policy after preparation and verify mode, holder, epoch and lease at dispatch. Persist step, iteration, attempt, revision, authorization version, operation ID and dispatch marker first. Operations on independent resources can run concurrently. Conflicting resource access is serialized.
5. On missing results, inspect the original operation. Native changes use the `agentcd.io/operation` marker, UID and managed fields. Jobs use deterministic names, UIDs, markers, template digests and execution identities. Unproven effects enter `Unknown`. Raw logs stay outside custom resources.

`appliedRevision` identifies the current plan. `baseRevision` binds a command to it. `controlEpoch` rejects stale holders, `resourceVersion` guards Kubernetes updates and `requestId` deduplicates the same intent. Replay retrieves current facts without reclaiming control.

Dispatched writes can succeed after process exit. An unchanged-looking resource cannot prove a request was never sent. Reobserve read-only work. Follow the original Job and Pods instead of substituting a new template. Verify unresolved operations at startup and periodically while the same evidence still applies.

## Delivery checkpoints

Commit the stable pointer and recovery lock, record possible external effects and freeze the final delivery outcome together. Run, history and receipt projections derive from the same committed state. Projection retries do not republish an event. `pending` derives from live run, approval and inspection state. `actionable` additionally filters for the caller. An event acknowledgement never advances a gate.

## Scheduling and read consistency

Commands, operation completions, recovery probes and risk checks wake the target. Multiple wakeups can coalesce. Periodic scans cover active targets and outstanding requests. For idle decision waits the scheduler tracks target identity, resource version and next deadline. Incomplete metadata pages require authoritative reads.

Application discovery filters authorized declarations before reading the page. Only a complete inventory can prove absence. History validates the chain and reports gaps explicitly. Read traffic shares the Kubernetes request budget with reconciliation. Large polling loads are constrained to preserve background progress.

A single query can reuse ordered policy data. New commands, preparation and later dispatch recheck grants. Long polls may reuse an immutable run-to-target mapping but refresh the target and authority on wakeup. Receipt cleanup alone cannot advance a run cursor.

## Control and progress

Phase and control mode are independent. `WaitingDecision` can remain `Managed`. A paused run can reflect operator intent, an uncertain result, a conflict or external control. The gate deadline remains independent of the delegation lease.

```text
Managed ── takeover ──→ Draining ── settled ───→ Delegated
Managed ←── verified ── Draining ←── handback ── Delegated
                            │
                   failed checks or expiry
                            ↓
                        Suspended
```

While draining, settle old operations and validate authority and dependencies before completing handoff. A manual action can start a new run or join a delegated one. Its identity includes subject and request so different agents can use the same request suffix safely. Direct Kubernetes clients bypass the internal scheduler. Recheck live state at handback and rollback.

## Native writes and recovery evidence

- Reserve only the written resource. Referenced read dependencies remain independent. Verify a temporary claim before binding the resulting UID.
- Compare and restore managed fields. Preserve unrelated metadata. Use a fresh resource version and stop on competing managed writes.
- Deleting a created object needs extra permission and the complete creation response's spec digest. A later read cannot reconstruct that proof after a lost response.
- Historical `release_rollback` creates an independent run preserving the source and plan. Save progress per operation. Resume only unfinished recovery after correcting conflicts.
- A 780 KiB state budget reserves space for in-flight results, inverse operations, remaining rollback work and readiness checks before dispatch. `STATE_LIMIT` stops an oversized change. Each run retains the latest 128 control events.

## Preview, evidence and resumption

`release_plan` models changes to managed fields in execution order. `release_submit` confirms the selected version and digest. Business references stay opaque. An optional `externalTaskId` follows the run, subsequent requests, events and history. The authenticated subject and request ID remain the idempotency boundary.

Committed operation and control changes receive increasing sequence numbers. Waiters subscribe before rereading and recheck authorization on notification, timeout or periodic wakeup. Recover with [run context and request history](api.md).

## Executor contract

Kubernetes is the shipped executor. Extensions must preserve the following guarantees.

| Method | Contract |
| --- | --- |
| `Preview` | Optional, read-only. Missing support returns `PREVIEW_UNSUPPORTED`. |
| `Prepare` | Identify write scope, snapshot, claims and recoverable identity without mutating the workload. |
| `Execute` | Dispatch once or verify an existing action. Recovery observes possible writes. Report identity and cancellation through `Checkpoint`. |
| `Observe` | Return live facts scoped by target and ownership. |
| `VerifyGate`, `CheckStable` | Recheck original readiness and current route before advance, and target state before promotion or restoration. |
| `Stopped` | Verify termination of independently running entities before releasing control. |
| `Verify` | Check the latest managed values and object identity at handback or explicit resolution. |

One leader per cluster serializes short state transitions and delegates effects to workers. Standbys provide redundancy. Cross-cluster scheduling, persistent log storage and database compensation remain external. The installed Gateway controller enforces traffic weights.
