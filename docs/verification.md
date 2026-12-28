# AgentCD 1.0.0 verification

Run on December 28, 2026 in an OrbStack Linux ARM64 VM with Go 1.27.5, Kind 0.30.0, Kubernetes and kubectl 1.34.0, and Python 3.13.7. Tests used fresh clusters and locally built images.

## Coverage

| Check | Result | Observed behavior |
| --- | --- | --- |
| Go and contracts | Passed | Formatting, module integrity, vet, unit and race tests, shuffled integration tests. 15 default tools, 37 total tools and 36 HTTP operations. |
| Main journey | Passed | Two isolated clusters. Canary and blue-green both followed v1 → v2 → v3 → restore v2 → v4, verifying stable state, configuration and entry points. After external checks, v5 degradation and v6 HTTP errors both led to restoration of v4. |
| Platform | Passed | Real OCI registry, CI registration, live adoption and original selector restoration. OTLP/HTTP and OTLP/gRPC over TLS, including Collector outage and recovery. |
| Lifecycle | Passed | Simulated yearly rotation. A test policy retained 12 of 285 matching tags and archived 273. Exact digest reactivation, configuration protection, ordered events, approved and automatic drift repair. |
| Coordination | Passed | Two independent reviewers, stale votes rejected after transfer, rollback on an uncached worker, dead-letter replay and migration. |
| External effects | Passed | Reconnected to a migration and verified the receipt with one dispatch. Application rollback preserved the database change. |
| Worker failure | Passed | Froze the leader's worker. The other worker completed the original run. Election took about 12.8 seconds. Ten consecutive reads succeeded by about 49.3 seconds. |
| Operations and scale | Passed | Process loss, notification recovery, cold management backup and etcd recovery. Across four waves, 512 distinct gate runs drained with no pending commands, pending gates or undelivered notifications. |

A separate [quickstart](quickstart.md) cluster promoted v1. The external client sampled 64 real requests to the demo entry point during the v5 canary and rejected the candidate. AgentCD restored v1 with `deliveryOutcome=Restored`, `businessVerdict=Failed` and `resourceVerification=Passed`. Looking up the original submission ID returned the same run.

## Reproduce the checks

Prepare the Linux [quickstart tools](quickstart.md) and a Python `jsonschema` installation with Draft 2020-12 support. Run from the source root. Supply absolute paths to compatible executables, including `etcdutl` matching the Kind node. Each cluster suite creates and deletes its own disposable clusters. Use an isolated Docker environment for node freezing and recovery tests.

```bash
go mod tidy -diff
make verify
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
