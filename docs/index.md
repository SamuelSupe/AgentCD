# AgentCD documentation

AgentCD gives external AI agents a controlled way to deploy stateless Kubernetes applications, assist human operators with stateful workloads (`StatefulSet`, Operator `CustomResource`, `DaemonSet`) and deliver immutable OCI `ManifestBundle` manifests. An agent uses MCP, the CLI or HTTP. It can discover an application, plan a change and recover a release across sessions. Start with the [interactive demo](https://samuelsupe.github.io/AgentCD/#demo) or the [first-release walkthrough](quickstart.md).

## Connect an agent

1. Use the [Linux installation guide](operations.md) for a fresh cluster installation, or start a [disposable demo](quickstart.md).
2. Give the agent its own scoped identity and [MCP skill](../skills/agentcd-mcp/SKILL.md) or [CLI skill](../skills/agentcd-cli/SKILL.md). The [API reference](api.md) covers the 15 default tools, 36 role extensions (51 tools total), 50 HTTP operations and recovery after a lost response.
3. Connect the agent to your observability platform separately. Decide which signals, minimum sample volume, thresholds and recovery actions apply. Keep raw data and credentials on that side of the boundary.

## Deliver and recover

| Goal | Guide |
| --- | --- |
| Register a CI artifact, poll OCI tags or adopt single/multi-port & `LoadBalancer` baselines | [Artifacts and adoption](onboarding.md) |
| Record a verified emergency update without restarting Pods | [Rebaseline an adopted application](onboarding.md#rebaseline-an-adopted-application) |
| Keep a new startup probe or read-only telemetry mount after independent review | [Reconcile an adopted template](onboarding.md#reconcile-an-adopted-template) |
| Compute a probe digest offline and verify every serving Pod | [Review an exec startup probe](onboarding.md#review-an-exec-startup-probe) |
| Check the same artifact version in a loader and the main container | [Share a pin with an init container](onboarding.md#share-a-pin-with-an-init-container) |
| Discover targets, configure lifecycle hooks, promote versions and undo a stable release | [Application lifecycle](applications.md) |
| Run human-gated `StatefulSet` partitions, Operator CRs, `DaemonSet` waves and OCI `ManifestBundle` delivery | [Stateful delivery and ManifestBundle](stateful.md) |
| Judge a canary or blue-green gate and record the evidence | [Progressive delivery](progressive-delivery.md) |
| Take over, run a registered Job, resolve its effects and hand back | [Operations and control](workflows.md) |
| Resume from an inbox, coordinate reviewers or transfer work | [Agent coordination](autonomy.md) |

## Operate the platform

- [Retention, events and drift](maintenance.md) covers per-target cursors, declarative `NotificationPolicy` (Feishu, Slack, DingTalk, WeCom and multi-destination webhooks), patrol and repair.
- [Platform observability](observability.md) configures one-way OTLP export for the controller itself.
- [High availability and recovery](resilience.md) covers failover, certificate changes, `management-v3` cold backups and restoration.
- [Architecture](architecture.md) explains the Go control plane, 12 CRDs, durable state, dispatch, permission checks and executor boundaries.
- [Release verification](verification.md) lists reproducible checks, property-based security/invariant tests and their limits.

Download the [1.2.3 release assets](https://github.com/SamuelSupe/AgentCD/releases/tag/v1.2.3) for Linux AMD64 or ARM64. See [installation and upgrades](operations.md) for fresh installs and upgrades from 1.2.2, 1.2.1, 1.2.0, 1.1.6, 1.1.5, 1.1.4, 1.1.3, 1.1.2, 1.1.1, 1.1.0 or 1.0.0.
