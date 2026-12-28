# AgentCD 1.1.0 verification

Verified on December 28–29, 2026 in an OrbStack Linux ARM64 VM with Go 1.27.5, Kind 0.30.0, Kubernetes and kubectl 1.34.0, Node.js 20+ and Python 3.13.7. The Go unit, race, property-based, contract, site and multi-architecture package checks ran against the v1.1.0 release tree; the multi-cluster Kind end-to-end suite baseline ran on the v1.0.0 core engine and remains reproducible with the commands below.

## Coverage

| Check | Result | Observed behavior |
| --- | --- | --- |
| Go, race and contracts (v1.1.0) | Passed | Formatting, module integrity, vet, unit and `-race` tests across the consolidated 17-file control plane, plus static website link/search/contract verification (`make site-check`). 15 default tools, 40 total tools and 39 HTTP operations. |
| Security, stability and formal invariants (v1.1.0) | Passed | 20 security, stability and invariant fixes verified by deterministic property-based suites covering `SEC-01..06`, `STAB-01..06` and formal invariants `CE-4..CE-11` (including isolated TokenReview client budgets, single-pass planning/validation and 100x+ hot-path optimizations). |
| Multi-port & LoadBalancer blue-green adoption (Issue #1) | Passed | Unit, controller and property tests covering multi-port `ports` & multi-Service `services`, selector-only in-place patching on existing `ClusterIP`/`LoadBalancer` Services, sidecar preservation, `externalTrafficPolicy: Local` (`requireOverlap`/`preserveNodes`/`anyNode`) and multi-Service rollback compensation. |
| Release lifecycle hooks (Issue #2) | Passed | Unit, policy, executor property and controller suites covering `preDeploy`, `postDeploy`, `prePromote`, `postPromote` and `postRollback`, `JobTemplate.secretRefs`, fail-closed `/dev/termination-log` parsing (`Passed`/`Failed`/`Inconclusive`/`Timeout`, exit `75`), anchored `cutoverDL` and zero-loop `postRollback`. |
| NotificationPolicy & signed Feishu delivery (Issue #3) | Passed | Unit, property, transport and recovery tests covering 3-tier `exact`/`label`/`wildcard` routing, `DeliveryApplication.spec.labels`, signed Feishu custom bots (including HTTP 200 nonzero `code`/`StatusCode` failure detection), control-plane-only Secret isolation & `-notification-secrets-dir`, SSRF IP validation, 8-destination fan-out, `notification_preview`/`notification_status`/`notification_control` and `management-v3` backup/restore (backward-compatible with `management-v2`). |
| Multi-arch packaging (v1.1.0) | Passed | `make package-all` built and checksum-verified `linux/arm64` and `linux/amd64` bundles and images, source, skills, bilingual website, OpenAPI and tool schemas. |
| Main journey (Kind E2E baseline) | Passed | Two isolated clusters. Canary and blue-green both followed v1 → v2 → v3 → restore v2 → v4, verifying stable state, configuration and entry points. After external checks, v5 degradation and v6 HTTP errors both led to restoration of v4. |
| Platform (Kind E2E baseline) | Passed | Real OCI registry, CI registration, live adoption and original selector restoration. OTLP/HTTP and OTLP/gRPC over TLS, including Collector outage and recovery. |
| Lifecycle (Kind E2E baseline) | Passed | Simulated yearly rotation. A test policy retained 12 of 285 matching tags and archived 273. Exact digest reactivation, configuration protection, ordered events, approved and automatic drift repair. |
| Coordination (Kind E2E baseline) | Passed | Two independent reviewers, stale votes rejected after transfer, rollback on an uncached worker, dead-letter replay and migration. |
| External effects (Kind E2E baseline) | Passed | Reconnected to a migration and verified the receipt with one dispatch. Application rollback preserved the database change. |
| Worker failure (Kind E2E baseline) | Passed | Froze the leader's worker. The other worker completed the original run. Election took about 12.8 seconds. Ten consecutive reads succeeded by about 49.3 seconds. |
| Operations and scale (Kind E2E baseline) | Passed | Process loss, notification recovery, cold management backup and etcd recovery. Across four waves, 512 distinct gate runs drained with no pending commands, pending gates or undelivered notifications. |

A separate [quickstart](quickstart.md) cluster promoted v1. The external client sampled 64 real requests to the demo entry point during the v5 canary and rejected the candidate. AgentCD restored v1 with `deliveryOutcome=Restored`, `businessVerdict=Failed` and `resourceVerification=Passed`. Looking up the original submission ID returned the same run.

## Reproduce the checks

Prepare the Linux [quickstart tools](quickstart.md) and a Python `jsonschema` installation with Draft 2020-12 support. Run from the source root. Supply absolute paths to compatible executables, including `etcdutl` matching the Kind node. Each cluster suite creates and deletes its own disposable clusters. Use an isolated Docker environment for node freezing and recovery tests.

```bash
go mod tidy -diff
make verify
make site-check
make package-all
go vet -tags=integration ./...
go test -count=1 -shuffle=on -tags=integration -race -skip '^TestKind' ./...
AGENTCD_PROMETHEUS_BIN=/path/to/prometheus make e2e
export AGENTCD_REGISTRY_BIN=/path/to/registry
export AGENTCD_OTELCOL_BIN=/path/to/otelcol
make e2e-platform
make e2e-maintenance
make e2e-autonomy
make e2e-effects
make e2e-ha
AGENTCD_ETCDUTL_BIN=/path/to/etcdutl make e2e-ops
```

Each suite prints the evidence directory for that execution. Inspect `results.jsonl` and the corresponding logs there. Retain raw records privately because they can include environment identifiers and operational details.

## Interpreting the results

The demo service simulates business data. The HTTP entry point and independent Prometheus ran for real. Automated external clients submitted decisions. This release run did not repeat a live language model autonomy evaluation. The browser demo is a local simulation. Single-environment failover times and load measurements cannot establish a production capacity or recovery guarantee. Before rollout validate your actual Gateway, registry, identities, external observation and restore paths.
