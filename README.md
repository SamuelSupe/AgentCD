<p align="center">
  <a href="https://samuelsupe.github.io/AgentCD/"><img src="docs/assets/agentcd.png" width="100%" alt="AgentCD — Continuous delivery for AI agents on Kubernetes"></a>
</p>

<p align="center">
  <a href="https://samuelsupe.github.io/AgentCD/#demo"><strong>Try the interactive demo</strong></a> ·
  <a href="docs/quickstart.md">Quickstart</a> ·
  <a href="https://samuelsupe.github.io/AgentCD/docs/">Documentation</a> ·
  <a href="https://github.com/SamuelSupe/AgentCD/releases/tag/v1.2.3">Download v1.2.3</a> ·
  <a href="README.zh-CN.md">简体中文</a>
</p>

**AgentCD** is a Go control plane for external AI agents delivering stateless applications, human-gated stateful workloads (`StatefulSet`, Operator `CustomResource`, `DaemonSet`) and immutable OCI `ManifestBundle` infrastructure on Kubernetes. An agent can discover a cluster, preview a change, advance a rollout one stage at a time and resume the same run after a disconnect.

Your agent reads your observability platform and decides whether the business goal is met. AgentCD checks permissions, applies the reviewed plan, verifies Kubernetes resources and records the outcome. It needs no model credentials, observability query credentials or separate database.

> **What happens if the agent disappears at 25%?** The gate keeps its original deadline. Another authorized agent can take over. If time runs out, the controller pauses or rolls back according to policy. [Try a gate timeout →](https://samuelsupe.github.io/AgentCD/?scenario=timeout#demo)

## Run your first release

For a disposable Linux demo, install Git, Go 1.27.5+, Docker, Kind, kubectl, GNU Make, Bash, OpenSSL, curl, jq and Python 3.9+. On macOS, use an OrbStack Linux machine. For an existing cluster, use the [Linux installation guide](docs/operations.md) and the AMD64 or ARM64 bundle.

```bash
git clone --branch v1.2.3 --depth 1 https://github.com/SamuelSupe/AgentCD.git
cd AgentCD
make demo-agent
```

Run the printed `source …/env.sh` command in the same Linux shell. Then inspect the demo application and its first release plan.

```bash
agentctl identity get
agentctl app list
agentctl app inspect shop/catalog --view summary
agentctl artifact list shop/catalog
agentctl release plan shop/catalog --release-version v1
```

The commands above stop at preview. Follow the **[first release walkthrough](docs/quickstart.md)** to submit the reviewed digest, check the sample service externally and confirm promotion. Save the cleanup command printed by `make demo-agent`.

## Give your agent a delivery task

Start `agentctl mcp` over stdio, use the [CLI skill](skills/agentcd-cli/SKILL.md), or integrate over [HTTP](docs/api.md#http-calls). The [MCP skill](skills/agentcd-mcp/SKILL.md) explains how to recover an uncertain request and use the next actions returned by the server.

> Deploy v2 of shop/catalog. At each stage, compare the candidate with the stable version in our observability platform. Require at least 98% order acceptance. Roll back on confirmed failure. Report the final stable version and evidence references.

AgentCD has **15 default MCP tools** and 36 role extensions, for **51 tools** in total. Roles cover adoption, rebaselining, template reconciliation, registration, approvals, collaboration, operations, diagnostics, repair and ManifestBundle delivery. The server checks authorization again before a change.

| Step | Tools | What to verify |
| --- | --- | --- |
| Discover | `identity_get` · `app_list` | Cluster, caller and visible applications |
| Inspect | `app_inspect` · `artifact_list` | Live resources, stable baseline, permitted versions and drift |
| Plan | `release_plan` | Changes, gates, approval requirements and rollback scope |
| Execute | `release_submit` · `operation_submit` | Preview digest for a release, or one authorized operation |
| Decide | `run_context` · `run_decide` · `run_control` | Gate, deadline, evidence, control and remaining work |
| Confirm or recover | `release_history` · `release_rollback` · `request_get` | Effective version, recovery state and original request |
| Resume later | `agent_inbox` · `inbox_ack` | Actionable work and per-application event progress |

```bash
agentctl skill get mcp
agentctl schema run_decide
agentctl schema --all
agentctl openapi
```

## What a release protects

- **An existing application.** [Adopt its live baseline](docs/onboarding.md) without restarting Pods—including multi-port and existing `LoadBalancer` blue-green frontends with `externalTrafficPolicy: Local` verification and sidecar preservation. Register digest-pinned builds from CI or poll an OCI registry.
- **After an emergency update.** Independently verify the running version on each backend. Use [`app_rebaseline`](docs/onboarding.md#rebaseline-an-adopted-application) to accept that version without restarting Pods or switching traffic. The previous baseline stays in the audit trail and cannot be used for direct rollback.
- **After an external template change.** Use [`app_reconcile_template`](docs/onboarding.md#reconcile-an-adopted-template) to record a new HTTP startup probe, [an exec probe reviewed by digest](docs/onboarding.md#review-an-exec-startup-probe) or a read-only telemetry Secret mount. You can keep the current version or confirm matching artifact pins in the same operation.
- **Every traffic change and lifecycle hook.** Blue-green switches and canary stages require explicit decisions, including the 100% gate. Policy-approved Kubernetes Job [lifecycle hooks](docs/applications.md#release-lifecycle-hooks) (`preDeploy`, `postDeploy`, `prePromote`, `postPromote`, `postRollback`) run fail-closed checks with anchored cutover deadlines and zero-loop post-rollback verification. Inspect [a complete version chain](docs/applications.md) from v1 through v3, restore v2 and ship v4.
- **The work between sessions and notifications.** [Transfer a run](docs/autonomy.md) with its original deadline. Recover by request ID, consume durable events, route alerts through declarative [`NotificationPolicy`](docs/maintenance.md#notification-policies-and-feishu) to signed Feishu, Slack, DingTalk, WeCom and generic HTTPS webhooks with shared SSRF protection, and inspect [drift repair previews](docs/maintenance.md).
- **Human-gated stateful delivery and infrastructure bundles.** Run a [zero-write AI copilot alongside verified human operators](docs/stateful.md) for `StatefulSet` partition rollouts (`strategy: partition`), Operator-managed `CustomResource` Server-Side Apply (`strategy: operator`), `DaemonSet` `OnDelete` waves (`strategy: wave`), Day-2 operational Job proposals and immutable OCI `ManifestBundle` delivery—with hard bans on plaintext `v1/Secret` access, `"*"` wildcards and deleting PVCs/PVs/Namespaces/CRDs, plus dual-panel `agentctl review` and read-only `agentctl discover`.
- **The recovery boundary.** [Rollback](docs/workflows.md#rollback) restores managed Kubernetes resources across single or multiple Services. External effects such as a database migration require independent verification and, where necessary, compensation.

A delivery can end with `deliveryOutcome=Restored`, `resourceVerification=Passed` and `businessVerdict=Failed`. This means the platform restored the prior resources after the agent rejected the candidate. The agent still verifies business recovery externally.

## Build and verify

| Command | Purpose |
| --- | --- |
| `make build` / `make image` | Build `agentcd` and `agentctl` or the local controller image |
| `make verify` | Check formatting, modules, vet, unit tests and the race detector |
| `make e2e` | Exercise two isolated Kind clusters and release recovery |
| `make e2e-hooks` | Test preview routing, lost hook evidence and rollback in Kind |
| `make e2e-rebaseline` | Verify both main-only and shared artifact pins after an emergency update in Kind |
| `make e2e-reconcile-template` | Verify template approvals, unchanged traffic, drift detection and a later release and rollback in Kind |
| `make e2e-exec-startup` | Verify exec probe digests, approval boundaries and later releases in Kind |
| `make e2e-stateful` | Exercise human-reviewed StatefulSet delivery, DaemonSet waves and Operator resource updates in Kind |
| `make e2e-bundle` | Test OCI bundle apply, manual prune and rollback with a local registry (`AGENTCD_REGISTRY_BIN`) |
| `make e2e-argocd` | [Transfer an application from Argo CD and back](docs/verification.md#round-trip-with-argo-cd), including a leader change, rollback and a Git update |
| `make e2e-replacement` | Test delegated environments, CI template updates, client recovery, HPA and optional live KEDA |
| `make site-check` | Build both documentation languages and test the API lookup, links and demo |
| `make package-all` | Produce Linux bundles, source, skills, static website, schemas and checksums |

**1.2.3** builds on 1.2.2 with two deep correctness, stability and security hardening passes (63 verified fixes across controller, executor, policy, workflow, notification, registry, egress, flags, transport, contract and CLI, plus dead-code cleanup and 17 new regression suites)—hardening StatefulSet ConfigMap/envFrom partition checks, `ManifestBundle` `DeferredDryRun` admission/Webhook-injection and `FieldsV1` verification, pending bundle recovery and reconcile backoff, bounded `worker()` checkpoint payload shedding, concurrent `PatrolBundle` and lock-free orphan-revision `Compact()`, human emergency controls, delegated/evidence `requireHuman` enforcement, Kubernetes list pagination, HA standby negative peer caching, Registry Bearer challenge/cache limits, and `agentctl discover`/`review` safety guards (15 default / 51 total MCP tools, 50 HTTP operations, 12 CRDs).

[Upgrade the 12 CRDs, RBAC, both controller replicas and CLI](docs/operations.md#failover-and-maintenance) before enabling stateful workloads, `ManifestBundle`, `spec.autoscaling`, `spec.idleSlot` or `spec.templateReconciliation`. See the [verification results](docs/verification.md).

The controller runs per cluster and delegates traffic weighting to your Gateway implementation. See [architecture](docs/architecture.md), [OTLP export](docs/observability.md) and the [recovery runbook](docs/resilience.md).

## License

[Apache License 2.0](LICENSE)
