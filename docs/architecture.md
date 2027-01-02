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

AgentCD 1.1.1 consolidates the entire production control plane, CLI, MCP server and embedded skills into **17 production Go files** with compiled policy/notification caches, single-pass planning and validation, and 100x+ hot-path optimizations.

| Behavior | Source | Invariant |
| --- | --- | --- |
| Wire types and schema | [types.go](https://github.com/SamuelSupe/AgentCD/blob/v1.2.3/api/v1alpha1/types.go), [stateful.go](https://github.com/SamuelSupe/AgentCD/blob/v1.2.3/api/v1alpha1/stateful.go), [bundle.go](https://github.com/SamuelSupe/AgentCD/blob/v1.2.3/api/v1alpha1/bundle.go), [flags.go](https://github.com/SamuelSupe/AgentCD/blob/v1.2.3/api/v1alpha1/flags.go), [contract.go](https://github.com/SamuelSupe/AgentCD/blob/v1.2.3/internal/contract/contract.go) | One canonical definition drives MCP schemas, CLI flags, HTTP queries and OpenAPI. Path variables cannot be duplicated in the query. |
| CLI, client, MCP and skills | [agentctl/main.go](https://github.com/SamuelSupe/AgentCD/blob/v1.2.3/cmd/agentctl/main.go), [review.go](https://github.com/SamuelSupe/AgentCD/blob/v1.2.3/cmd/agentctl/review.go), [discover.go](https://github.com/SamuelSupe/AgentCD/blob/v1.2.3/cmd/agentctl/discover.go), [client.go](https://github.com/SamuelSupe/AgentCD/blob/v1.2.3/internal/client/client.go), [skills.go](https://github.com/SamuelSupe/AgentCD/blob/v1.2.3/skills/skills.go) | Atomically record every mutation ID before sending. Dual-panel `agentctl review` strips control escapes; `agentctl discover` is strictly read-only. |
| Server entrypoint, HTTP and HA | [agentcd/main.go](https://github.com/SamuelSupe/AgentCD/blob/v1.2.3/cmd/agentcd/main.go), [transport.go](https://github.com/SamuelSupe/AgentCD/blob/v1.2.3/internal/transport/transport.go), [lease.go](https://github.com/SamuelSupe/AgentCD/blob/v1.2.3/internal/leadership/lease.go) | TokenReview uses an isolated client budget (never consuming Lease fencing). Standbys forward one hop using identical leaf certificates. |
| Policy, planning and rollback order | [policy.go](https://github.com/SamuelSupe/AgentCD/blob/v1.2.3/internal/policy/policy.go), [workflow.go](https://github.com/SamuelSupe/AgentCD/blob/v1.2.3/internal/workflow/workflow.go), [stateful.go](https://github.com/SamuelSupe/AgentCD/blob/v1.2.3/internal/workflow/stateful.go), [bundle.go](https://github.com/SamuelSupe/AgentCD/blob/v1.2.3/internal/workflow/bundle.go) | Authorize at admission and execution. Multi-port/Service blue-green, StatefulSet partition, Operator CR, DaemonSet wave and ManifestBundle plans validate statically and reverse in dependency order. |
| Controller, gates, dispatch and queries | [controller.go](https://github.com/SamuelSupe/AgentCD/blob/v1.2.3/internal/controller/controller.go), [human.go](https://github.com/SamuelSupe/AgentCD/blob/v1.2.3/internal/controller/human.go), [stateful.go](https://github.com/SamuelSupe/AgentCD/blob/v1.2.3/internal/controller/stateful.go), [bundle.go](https://github.com/SamuelSupe/AgentCD/blob/v1.2.3/internal/controller/bundle.go) | Persist intent before dispatch. Enforce human identity isolation (`requireHuman: true`), anchor cutover deadlines across `postPromote`, prevent recursive `postRollback` loops and reauthorize every suggested action. |
| Resource verification, adoption and Jobs | [kubernetes.go](https://github.com/SamuelSupe/AgentCD/blob/v1.2.3/internal/executor/kubernetes.go), [stateful.go](https://github.com/SamuelSupe/AgentCD/blob/v1.2.3/internal/executor/stateful.go), [operator.go](https://github.com/SamuelSupe/AgentCD/blob/v1.2.3/internal/executor/operator.go), [daemonset.go](https://github.com/SamuelSupe/AgentCD/blob/v1.2.3/internal/executor/daemonset.go), [bundle.go](https://github.com/SamuelSupe/AgentCD/blob/v1.2.3/internal/executor/bundle.go) | Patch ClusterIP/LoadBalancer selectors in place, enforce HPA/KEDA ownership, apply scoped SSA to Operator CRs and OCI bundles with native readiness checks, and parse fail-closed hook evidence from `/dev/termination-log`. |
| Notifications, IM sinks and SSRF egress | [notification.go](https://github.com/SamuelSupe/AgentCD/blob/v1.2.3/internal/notification/notification.go), [sinks.go](https://github.com/SamuelSupe/AgentCD/blob/v1.2.3/internal/notification/sinks.go), [egress.go](https://github.com/SamuelSupe/AgentCD/blob/v1.2.3/internal/egress/egress.go) | Match `NotificationPolicy` tiers (`exact` > `label` > `wildcard`), resolve control-plane-only Secrets, validate every resolved IP through shared `internal/egress`, and deliver to Feishu, Slack, DingTalk, WeCom and custom HTTPS webhooks. |
| Storage, registry, telemetry and backup | [store.go](https://github.com/SamuelSupe/AgentCD/blob/v1.2.3/internal/store/store.go), [registry.go](https://github.com/SamuelSupe/AgentCD/blob/v1.2.3/internal/registry/registry.go), [telemetry.go](https://github.com/SamuelSupe/AgentCD/blob/v1.2.3/internal/telemetry/telemetry.go), [recovery.go](https://github.com/SamuelSupe/AgentCD/blob/v1.2.3/internal/recovery/recovery.go), [provider.go](https://github.com/SamuelSupe/AgentCD/blob/v1.2.3/internal/flags/provider.go) | Conditional CRD writes, digest-verified OCI image and bundle polling, non-blocking OTLP export, vendor-neutral `FlagProvider` boundary and 12-kind `management-v3` cold backup/restore (backward-compatible with 11-kind `management-v3` and `management-v2`). |

Version 1.1.2 introduced rebaselining. The types in [`api/v1alpha1`](https://github.com/SamuelSupe/AgentCD/blob/v1.2.3/api/v1alpha1/rebaseline.go) define the preview and audit record. The executor in [`internal/executor`](https://github.com/SamuelSupe/AgentCD/blob/v1.2.3/internal/executor/rebaseline.go) reads the adopted resources and ready backends. Before commit, [`internal/controller`](https://github.com/SamuelSupe/AgentCD/blob/v1.2.3/internal/controller/rebaseline.go) tests the proposed baseline under patrol rules, reads live state again and checks approval. One conditional `ReleaseTarget` update commits the new version, verified external artifact identities, inspection and link to the prior release. The superseded baseline stays in the audit record and never populates the previous rollback version. See [Rebaseline an adopted application](onboarding.md#rebaseline-an-adopted-application).

Starting with 1.1.3, the stable version records the [shared pin binding](onboarding.md#share-a-pin-with-an-init-container). Even if an administrator later removes the loader name from the application spec, AgentCD still checks both containers during patrol and before switching traffic on rollback.

[Template reconciliation](onboarding.md#reconcile-an-adopted-template) uses the same conditional commit after independent review. The stable version records the public policy, field digests and any bound Secret UID. The executor compares the Deployment and every serving Pod with that binding during patrol and before cutover or rollback. For an exec probe, the CLI and controller apply the same defaults and hash the ordered argument array and probe settings. AgentCD records digests and keeps command arguments and Secret data out of the audit trail.

Version 1.2.0 adds [human-gated stateful delivery and `ManifestBundle`](stateful.md) (`StatefulSet` partitions, Operator `CustomResource` scoped Server-Side Apply, `DaemonSet` `OnDelete` waves, `forwardOnly`/`backwardCompatible` data compatibility, non-binding AI assessments and dual-panel review), blue-green HPA/KEDA ownership, CI-reviewed Pod templates, managed version pins and delegated environments while keeping all workload state and resource claims on the existing conditional `ReleaseTarget` and `ResourceBinding` primitives. Version 1.2.1 completes a Round-2 correctness and security hardening pass (54 fixes across controller, executor, policy, workflow, notification, registry, contract, CLI and installer). Version 1.2.2 generalizes shared SSRF egress (`internal/egress`), IM notification sinks (`slack`/`dingtalk`/`wecom` + enhanced `webhook`), `TemplatePolicy` `readonlySecretMounts`, multi-path Operator CR `managedFields`, Flux/Helm discovery and the vendor-neutral `FlagProvider` boundary while adding Round-3 admission, PVC-identity and recovery hardening. Version 1.2.3 completes Rounds 4 and 5 of deep correctness, stability and security hardening (63 fixes and 17 regression suites) across StatefulSet ConfigMap rollouts, `ManifestBundle` `DeferredDryRun`/`FieldsV1` checks, resilient bundle recovery/patrol/compaction, human emergency controls and delegated `requireHuman` enforcement, Kubernetes list pagination, HA negative peer caching, Registry Bearer challenge/cache bounds and `agentctl` safety guards.

See [verification](verification.md) for release, rollback, property-based security/invariant and failover exercises.

## Twelve custom resources

The [CRDs](../deploy/crds.yaml) use `agentcd.io/v1alpha1`. Product release numbers and Kubernetes API group versions are separate. Management state lives in the controller namespace.

| Kind | Responsibility | Consistency rule |
| --- | --- | --- |
| `DeliveryApplication` | Target, `labels`, `workload` (`Deployment`, `StatefulSet`, `CustomResource`, `DaemonSet`), slots/partitions/waves, `autoscaling`, `idleSlot`, single/multi-port & `services`, lifecycle `hooks`, `dataCompatibility`, versions, sources, `rebaseline`, `templateReconciliation`, thresholds, patrol and approval policy | Administrator-owned `namespace.app` declaration. The controller reads it. |
| `ManifestBundle` | Target, OCI bundle source (`repository`, `tagPattern`), `scope` (`namespaces`, explicit `allowedGVKs`), `prunePolicy`, `waitReady`, `timeoutSeconds`, `healthChecks`, patrol and approval policy | Administrator-owned `namespace.app` declaration for Track B static infrastructure bundles; hard-forbids `v1/Secret`, `"*"` GVKs and protected-kind deletion. |
| `ReleaseTarget` | Mode, stable and previous versions, history head, recovery lock, active run, epoch, pending receipts, catalog, confirmed external pins, proposals, inspection, archive references and cursors | One conditional status update commits a target transition. |
| `ResourceBinding` | Resource kind, name, owning application and current or retired UID | Namespace, kind and name identify a resource independently of the application. |
| `WorkflowRun` | Historical steps, lifecycle hook evidence, manual operations, before and after values, handoff and recovery cursor | The current snapshot on the target is authoritative. Synchronize history before replacing it. |
| `WorkflowRevision` | Plan, author, run and revision | Immutable content-based identity. Only a target reference activates a revision. |
| `ChangeRequest` | Subject, timestamped request ID, canonical command, digest, expiry and result | One admitted command per subject and ID. Retention is separate from run history. |
| `IncidentNotification` | Kubernetes Warning receipt, errors and next retry | Same name as the run. HTTPS and Feishu delivery use the event log and `NotificationDelivery`. |
| `DeliveryArchive` | Artifact identities, event pages, dead-letter pages and run summaries | Immutable pages become visible through target references. Verify summaries before removing originals. |
| `ReleasePolicy` | Allowed identities, targets, actions, argument constraints and Job templates (including up to two `secretRefs`) | Each action must fit a complete administrator-defined rule. |
| `NotificationPolicy` | Explicit namespaces, `apps`/`excludeApps`, `matchLabels`, `kinds`, `eventTypes` and 1–8 Feishu or HTTPS webhook destinations | Administrator-owned policy in `agentcd` namespace; credentials stay isolated in control-plane Secrets or `-notification-secrets-dir`. |
| `NotificationDelivery` | Per-`(target, policy, destination)` standard and incident cursors, route fingerprint, retries, dead letters, replay and migration progress | Independent status per destination so one stalled sink never blocks another; immutable spec. |

## Events, retention and patrol

The target commits state and event sequence together. The controller writes an immutable page for every 64 entries before publishing its reference. The next leader resumes from committed sequence and delivery progress. Subscription, artifact and notification control changes use separate audit runs, preserving the release head, gate and epoch. Declarative `NotificationPolicy` fan-out maintains independent `NotificationDelivery` state (with separate standard and incident lanes) for up to eight destinations per target, with SSRF-safe dialing that validates every resolved IP before connecting and rejects Feishu HTTP 200 responses carrying nonzero `code`/`StatusCode`. Legacy `agentcd-event-webhook` delivery remains supported alongside `NotificationPolicy`. Consumption checkpoints are separate from live work.

Retention preserves stable and rollback sources, outstanding commands, unresolved effects and other active references. The [maintenance guide](maintenance.md) details archive lifetimes, optional config cleanup, drift detection and per-caller repair previews. Background patrol checks the stable baseline only when the application is idle.

## Authority and rollback readiness

A policy may require evidence, independent approval or dual review. A ticket binds the initiating subject, action and exact preview. Gate votes bind the current execution position and control epoch. A transfer can invalidate earlier reviews. UTC windows and leases are checked when used. Neither postpones a running protection deadline.

Artifact readiness follows actual stable and recovery sources. Verify registry data by digest, versioned configuration and the stored predecessor snapshot. A protected forward deployment can be denied while emergency rollback remains available under separate checks. See [approvals and recovery](autonomy.md).

## Artifact intake, adoption and telemetry

Static declarations, administrator-bound registry polling and explicit CI registration populate a version catalog. Intake never schedules a release implicitly. Adoption records verified UIDs, templates (preserving sidecar containers) and existing ClusterIP or `LoadBalancer` Service selectors without switching traffic or mutating cloud load-balancer fields (`clusterIP`, `nodePort`, `loadBalancerClass`, `externalTrafficPolicy`). After interruption, complete only bindings for the original identities. See [adoption](onboarding.md).

Platform telemetry flows outward to an [OTLP Collector](observability.md). Declaration, request and execution records remain authoritative if it is offline. Business measurements and evidence storage belong to the external agent and its platform.

## Promotion

The planner distinguishes first release, blue-green (single or multi-port/multi-Service) and canary. Each requires an explicit 100% decision. Canary adds intermediate decisions after the Gateway accepts each configured weight. Policy-approved lifecycle hooks (`preDeploy`, `postDeploy`, `prePromote`, `postPromote`, `postRollback`) run fail-closed Jobs reading `/dev/termination-log` (`Passed`/`Failed`/`Inconclusive`/`Timeout`, exit `75` for `Inconclusive`). `postPromote` shares the anchored cutover deadline (`cutoverDL`) with `review100`, while `postRollback` runs once after rollback without triggering recursive loops. Before promotion the controller normalizes public entry points (including `externalTrafficPolicy: Local` node-coverage verification), checks backends and route, waits the fixed drain interval and verifies final resource identity and ownership.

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
