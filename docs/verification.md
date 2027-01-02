# AgentCD verification

## 1.2.3 correctness, stability and security hardening

Version 1.2.3 completes two deep repository-wide correctness, stability and security audit passes (Rounds 4 and 5: 63 verified fixes across controller, executor, policy, workflow, notification, registry, egress, flags, transport, contract and CLI, plus dead-code removal and 17 new regression suites):

- **Stateful workloads, Operator CRs & ManifestBundle hardening:** Restores pre-patch `envFrom` in `verifyStatefulAdvance` so StatefulSet ConfigMap rollouts pass initial partition checks while preserving Pod drift detection; filters terminal `Failed`/`Succeeded` Pods in `daemonPods`; hardens `ManifestBundle` `DeferredDryRun` to tolerate benign Kubernetes defaults (`omitempty` empty collections, Service zero allocations, `opAnnotation`, Job auto-labels, numeric quantities) while blocking Webhook injection of undeclared security-sensitive fields and spoofed `kube-api-access-*` projected volumes; replaces spoofable manager-name allowlists with strict `FieldsV1` finalizer-only verification; supports rolling back genuine absent-before-patch Operator CR preimages in `CheckRestore`; rejects `artifactPolicy` on `versionPath` Operator apps; and paginates `podOwners`, `Observe` and `listStatefulPVCs`.
- **Controller stability, concurrency & resilience:** Prevents pending `ManifestBundle` `ChangeRequest` 5xx/registry faults from crashlooping `Recover()` or starving `reconcile()` (adding 15s per-request timeouts and 1s–60s exponential backoff); removes cluster-wide `globalMu.Lock()` across `Compact()` RPCs and blocks phantom `e.pending` entries on canceled `Submit()`; sheds non-essential `Result` payloads and exits cleanly on persistent 4xx in `worker()`; runs `PatrolBundle` concurrently after `store.Walk` with independent app/bundle deadlines; guards `deliverPolicyEvent` against `Ack` regressions below `curLog.Floor`; detects equal-length replacement votes in `recordTransitions`; aligns `runActions` with `verifyGateDecisionApproval`; coalesces `inboxWatch` burst wakeups; and adds negative peer caching with single-flight lookup to HA standbys.
- **Human governance, egress, registry & CLI security:** Short-circuits `enforceHumanCommand` for verified humans so malformed target specs cannot block emergency `pause`/`cancel`/`rollback`; closes cross-target `SourceRunID` rollback oracles and `targetApprovalPolicy` delete-TOCTOU; closes `requireHuman` UTC-window/approval/evidence gaps on standalone `Required()==0` and delegated (`runId != ""`) mutating `operation_submit`; validates `readonlySecretMounts` and execution-hijacking env vars in template digests; hardens Registry Bearer challenge query rejection, bounded token/inflight caches, `MaxResponseHeaderBytes` and `VerifyOnly` connection cleanup; hardens notification sink secret validation and SSRF DNS-rebinding guards; and adds image validation, ANSI/Bidi draft sanitization and `os.OpenRoot` symlink-safe writes to `agentctl discover` alongside cross-target `--run-id` checks in `agentctl review`.

In OrbStack (Linux ARM64, Go 1.27.5), we verified `bash -n deploy/install.sh`, `make fmt`, `make check`, `go vet -tags=integration ./...`, `go test -count=1 -race ./...` across all 20 Go packages, `make site-check` and `make package-all` (verifying 15 default tools, 51 total tools, 50 HTTP operations, 12 CRDs and SHA-256 checksums across all 14 release artifacts).

## 1.2.2 ecosystem generalizations and hardening

Version 1.2.2 generalizes specialized control-plane primitives for broader ecosystem reuse while landing Round-3 correctness and recovery hardening across stateful workloads, `ManifestBundle` admission and notification/request recovery:

- **Shared SSRF egress & multi-sink notifications:** Extracts SSRF/DNS-rebinding endpoint validation and host-pattern matching into shared `internal/egress` (used by both `internal/notification` and `internal/registry`); upgrades `webhook` with custom Secret-backed headers, explicit signature headers/encodings and JSON response status code assertions; and adds built-in `slack`, `dingtalk` (HMAC-SHA256 timestamp signatures) and `wecom` sinks alongside `feishu`.
- **Generalized templates, Operator fields, discovery & FlagProvider boundary:** Converges `TemplatePolicy` around bounded `readonlySecretMounts` (1–4 mounts with `reviewedDigest` and `agentctl template digest secret-items-digest`, backward-compatible with legacy `telemetry`/`startupProbe`/`execStartupProbe`); extends Operator CR `managedFields` with `versionPath` and bounded `fields[]` under strict `.spec.*` SSA whitelists; adds Flux (`FLUX_TRACKING_DETECTED`) and Helm (`HELM_MANAGED_DETECTED`) ownership detection in `agentctl discover`; and introduces the vendor-neutral `FeatureFlagTarget` contract (`api/v1alpha1/flags.go`) and 3-method `FlagProvider` boundary (`internal/flags`).
- **ManifestBundle admission & stateful/workload hardening:** Supports same-bundle `Namespace`/CRD bootstrap via `DeferredDryRun` with post-creation dry-run checks; pauses with `RESOURCE_DRIFT` before pruning or promotion when admission mutates an approved write; normalizes auto-allocated Service ClusterIP/NodePorts in create previews and checks declared `metadata.finalizers` drift; supports `v1beta1` Gateway/HTTPRoute readiness and Pod `Ready` `observedGeneration`; records StatefulSet `PVCIdentityDigest` across active ordinals to detect missing or recreated PVCs; supports nested and selector-based Operator CR readiness paths (including qualified condition types such as `example.org/Ready`); rechecks production Service fields and Pod `envFrom` at release gates and HPA/KEDA retargeting; and enforces fail-closed HPA/KEDA checks on `idleSlot` and `minReadySeconds`/misscheduled-Pod accounting in DaemonSet waves.
- **Notification & request recovery:** Adds `unknown` (`delivery_history_unavailable`) to `notification_status` when dead-letter history expires (`UnverifiedThrough`); retains retired destination cursors during policy rotation until backlog drains; preserves routing on transient target lookup failures; quarantines pending migrated events when receivers change again; and hardens request recovery across lost create replies and stale pending snapshots.

In OrbStack (Linux ARM64, Go 1.27.5), we verified `bash -n deploy/install.sh`, `make fmt`, `make check`, `go vet -tags=integration ./...`, `make build`, `go test -count=1 -race ./...` across all 19 Go packages, `make site-check` and `make package-all` (verifying 15 default tools, 51 total tools, 50 HTTP operations, 12 CRDs and SHA-256 checksums across all 14 release artifacts).

## 1.2.1 correctness and security hardening

Version 1.2.1 delivers a Round-2 deep correctness and security audit (54 fixes across 31 production files spanning controller, executor, policy, workflow, notification, registry, contract, CLI and installer, plus 8 new `round2_correctness_test.go` regression suites):

- **Policy, contract & installer:** Standalone `operation_submit` can no longer invoke internal plan-only `ExtendedActions` (`hpaTarget`, `daemonPatch`, `crPatch`, `statefulPatch`, `bundleApply`, etc.); `CheckRestore` checks Operator CRs with core Kind collisions (such as Knative `Service`) via `apiVersion` before built-in kind switches; `IsHumanActor` enforces `system:serviceaccounts*` group vetoes from request context; `ManifestBundle` policy rules omitting `resources.ManifestBundle` work cleanly when explicitly granted; and `deploy/install.sh` resolves relative `AGENTCD_TLS_CERT`/`AGENTCD_TLS_KEY` paths before changing directory and quotes `-notification-allowed-hosts` in YAML.
- **Stateful, bundle & controller state machine:** `RecoveryRequired` runs can now be transferred via `"replace"` when the original holder is unreachable; cold rollback succeeds even when the active production slot is degraded; idle-slot scale-down handles warm-window partial scale-downs and `observedGeneration` drift safely; uncertain `bundleApply` writes persist `Unknown` instead of silently succeeding or clearing bindings; same-bundle CRD + CR rollouts refresh the RESTMapper per tier; `statefulPatch` enforces `RollingUpdate` rather than silently rewriting `OnDelete` strategies; and `human` identity and `approval` flows enforce exact `requireHuman` / `controlEpoch` invariants.
- **Executor, registry & notifications:** Single-port `EndpointSlice` checks, terminal-Pod filtering, foreground `uninstall` deletion wait, explicit-tag vs. digest image matching (`repo:tag@sha256:...`), and `strictVersionPin` parity across patrol/rebaseline/rollback are hardened; OCI bundle YAML decoding enforces size/depth limits and rejects alias bombs, duplicate keys, `!!binary` and `!!timestamp`; Bearer token exchange evicts immediately rejected tokens; and `NotificationPolicy` delivery prevents concurrent event drops (`w.Pending = 0` only when caught up), preserves `PreviousRoute` on route changes, and eliminates cross-lane duplicate notifications.
- **CLI:** `agentctl review decide --freeze` properly falls back when a 403/policy denial applies to only one path, and `agentctl discover` detects duplicate `targetPortName` conflicts across Services.

In OrbStack (Linux ARM64, Go 1.27.5), we verified `bash -n deploy/install.sh`, `make fmt`, `make check`, `go vet -tags=integration ./...`, `make build`, `go test -count=1 -race ./...` across all 17 Go packages, `make site-check` and `make package-all` (verifying 15 default tools, 51 total tools, 50 HTTP operations, 12 CRDs and SHA-256 checksums across all 14 release artifacts).

## 1.2.0 stateful delivery, ManifestBundle and hardening

Version 1.2.0 introduces [human-gated stateful delivery and `ManifestBundle`](stateful.md) (`StatefulSet` partitions, Operator `CustomResource` scoped Server-Side Apply, `DaemonSet` `OnDelete` waves, `forwardOnly`/`backwardCompatible` data compatibility, zero-write AI assessments, dual-panel `agentctl review` and read-only `agentctl discover`), blue-green HPA/KEDA routing, CI-reviewed Pod templates, managed version pins, delegated environments (`provision`/`detach`/`uninstall`), non-cascading Argo CD round-trip migration, and a full-codebase correctness audit across all 17 Go packages and deploy manifests.

In OrbStack (Linux ARM64, Go 1.27.5), we verified formatting, module integrity, `go vet ./...`, all 17 Go packages under `go test -count=1 ./...` and `go test -count=1 -race ./...`, plus `make site-check` and `make package-all` (verifying 15 default tools, 51 total tools, 50 HTTP operations, 12 CRDs and SHA-256 checksums across Linux AMD64 and ARM64 bundles). Regression tests added in 1.2.0 specifically cover human kill-switch draining without epoch deadlock, group-based human policy and post-approval `JobTemplate` tamper rejection, `forwardOnly` `StatefulSet` planning under `artifactPolicy.mode=enforce`, `directDecide` preserving `Control.Holder`, Knative `Service` CR adoption, `postPromote` ordering before final StatefulSet/DaemonSet gates, Operator CR `Observe`+`CheckStable` and historical rollback verification, `Gateway`/`HTTPRoute`/`ExternalSecret`/`CRD` bundle readiness, empty binding cleanup on `POST` conflict, RFC 8288 pagination and `token68` registry parsing, fail-closed notification secret resolution and warning delivery, and `agentctl review`/`discover` edge cases.

## Round trip with Argo CD

In the isolated environment below, also install Git with `git http-backend`, curl, sha256sum and a C toolchain for Go race detection. Run `AGENTCD_REGISTRY_BIN=/path/to/registry make e2e-argocd`. The test pins the [upstream Argo CD installation](https://argo-cd.readthedocs.io/en/stable/getting_started/) to v3.6.7 and checks its digest. Set `AGENTCD_ARGO_MANIFEST` to use an identical local copy. Allow pulling the pinned Argo CD and Redis images or preload them. Dex and notifications are scaled down.

The disposable Kind cluster uses a read-only Git origin, ApplicationSet, Application and an OCI registry. Checks cover Git sync, non-cascading transfer, leader replacement at a release gate, rollback, deferred cleanup, human uninstall and return to Argo CD with a new commit and self-healing. Service proxy samples record versions and failures. Two additional race-enabled passes in isolated namespaces check HPA version changes, concurrent creation after approval, irregular plurals and live inspection across namespaces. The focused tests use fixture artifacts and a real API server. The handoff uses the running controllers and registry.

## Stateful delivery and manifest bundles

Run these suites from the source tree in an isolated Linux Docker environment with Kind, kubectl, Go, OpenSSL and Python 3 with jsonschema. Use an absolute path to a local Distribution registry binary.

```bash
make e2e-stateful
AGENTCD_REGISTRY_BIN=/path/to/registry make e2e-bundle
make e2e-replacement
make e2e-rebaseline
```

The first three suites create a temporary reviewer in the disposable Kind API server. The reviewer uses Kubernetes TokenReview and has no workload RBAC grants. Keep the evidence directory private. Normal cleanup deletes the temporary credentials along with the cluster.

`e2e-replacement` provisions two applications in each of two delegated namespaces. The test kills the MCP client and resumes from server-side task IDs using a fresh directory. It checks gates, service selectors, workload readiness, archive, stale previews, uninstall, detach and reprovision. It also verifies independently approved Pod changes, slot reuse, historical rollback and HPA ownership. By default a test ScaledObject CRD and external scale writes exercise the KEDA contract. For a real KEDA operator, set `AGENTCD_KEDA_DIR` to an absolute directory containing a trusted `keda-kind.yaml` and an `images` file with one preloaded image tag per line. The integration uses KEDA 2.18.3 with local image pulls, a cron trigger and its generated HPA.

The replacement suite adds a second Deployment whose Pods match the candidate Service selector and verifies that traffic stays on the original version. It changes a ready standby slot before rollback with fixed replicas and with an HPA. It samples the production Service after rejection, corrects the slot and retries the same recovery. The bundle suite also rejects an unpromoted version, an outdated generic rollback and a same-name object created after cleanup. It restarts the controller after acknowledging drift, then checks that an authorized agent can find and resolve the outstanding work.

The bundle suite checks that health timeouts block promotion and prune, that approved rollback removes only new managed objects, and that the MCP client completes two event-driven repair cycles under a limited policy. Set `AGENTCD_HELM_BIN` to the absolute path of Helm to also render a chart, apply a Kustomize overlay, publish the result to OCI and verify the live configuration and UID.

Check StatefulSet Pod identities, images and PVC UIDs across partition changes. The executor tests in `kind.log` use a real DaemonSet and a test CRD with simulated Operator status. The bundle test uses a local OCI registry and checks apply, manual prune, protected PVCs, ownership conflicts and reverse apply. The rebaseline suite checks the executable served by each replica, including managed shared pins and cold rollback after scale-down.

Release tests replace running Pod images without changing ownership before approval. They check that blue-green and multi-container StatefulSet gates reject the change and resume the original run after correction. Rollback tests recreate the adopted slot's immutable ConfigMap and check that the HPA, Service and actual responses stay on the healthy version. Bundle tests check that routine Deployment revisions allow cleanup while an owner added after approval stops it. Go tests cover prune counts after interruption, paged binding release, catalog expiry and re-registration after archival.

## 1.1.6 registry auth, idle-slot scale-down and hardening

Version 1.1.6 adds standard OCI Registry `WWW-Authenticate: Bearer` token exchange and administrator-declared controlled redirects (`authHosts`, `redirectHosts`, `useSystemRoots`) with SSRF egress validation and credential stripping, post-promotion idle-slot delayed scale-down (`spec.idleSlot`) with explicit `warm`/`cold` rollback readiness and cold-rollback scale-up, and controller/notification/transport/policy security hardening.

In OrbStack (Linux ARM64, Go 1.27.5), we verified formatting, module integrity, `go vet ./...`, `go vet -tags=integration ./...`, all 17 Go packages under `go test -count=1 ./...` and `go test -count=1 -race ./...`, plus `make site-check` and `make package-all` (verifying 15 default tools, 42 total tools, 41 HTTP operations and SHA-256 checksums across Linux AMD64 and ARM64 bundles). Dedicated unit and security tests cover Bearer challenge parsing, token caching/coalescing/refresh, scope-escalation and downgrade rejection, redirect credential stripping and SHA-256 manifest verification, SSRF/DNS-rebinding IP blocking, idle-slot scale-down crash safety (`ScalingDown` intent persistence), `appDigest` invariance, cold-rollback `scaleStable`/`readyStable` ordering and template drift blocking before scale-up.

## 1.1.5 reviewed exec startup probes

For [issue #7](https://github.com/SamuelSupe/AgentCD/issues/7), run the [exec probe](onboarding.md#review-an-exec-startup-probe) suite in a disposable Kind cluster. For the optional upgrade test, unpack the 1.1.4 Linux release separately and load its controller image locally.

```bash
make e2e-exec-startup IMAGE=agentcd:exec-check
old=/absolute/path/to/unpacked-agentcd-1.1.4
AGENTCD_OLD_ROOT="$old" AGENTCD_OLD_IMAGE="$(cat "$old/images/image.txt")" \
  make e2e-exec-startup IMAGE=agentcd:exec-check
```

Check `results.jsonl` for the following outcomes.

- Reject reordered arguments, changed timings, a divergent ready Pod and stale approvals. Check that ordinary rebaseline and a telemetry-only declaration cannot accept the probe.
- Confirm the probe alone at the same version, then verify a separate application with shared pins and a telemetry mount. Check the original Deployment, Service and Pod UIDs, sampled traffic, release parent and replay behavior.
- Require a new release approval before inheriting the probe. Verify promotion and rollback, then check drift after removing the declaration. Check that controller logs and management records omit the test command and arguments and that the controller cannot use `pods/exec`.

We tested a fresh install and an in-place upgrade from 1.1.4 on separate single-node Kubernetes 1.34.0 clusters in OrbStack (Linux ARM64, Kind 0.30.0). Each cluster ran two controller replicas and two serving Pods per application. Each run confirmed the probe alone on v1 and the probe with a shared artifact pin and telemetry mount on v2. Deployment and Service specs and UIDs, Pod UIDs and release history were preserved. All 22 fresh-install samples and 21 upgrade samples returned the expected versions during confirmation.

The test harness independently checked the running binaries. The controller had no `pods/exec` permission. The probe was synthetic and the telemetry Secret was empty. Traffic samples do not cover the intervals between requests, cloud load balancers or cross-node failover.

## 1.1.4 template reconciliation

Use the [template reconciliation guide](onboarding.md#reconcile-an-adopted-template) with the 1.1.4 controller, CLI and CRDs. The [issue #6](https://github.com/SamuelSupe/AgentCD/issues/6) suite uses a disposable Kind cluster, two controller replicas and two ready Pods per application. For the upgrade run, unpack the 1.1.3 release into a separate directory containing `bin/agentctl` and `deploy/install.sh`. Load the old image locally. Build the new image under a different tag.

```bash
make verify
make e2e-reconcile-template IMAGE=agentcd:template-check
AGENTCD_OLD_ROOT=/absolute/path/to/unpacked-agentcd-1.1.3 \
AGENTCD_OLD_IMAGE=agentcd:1.1.3 \
  make e2e-reconcile-template IMAGE=agentcd:template-check
make e2e-rebaseline IMAGE=agentcd:template-check
```

The harness prints the location of `results.jsonl`. Check these outcomes on both a fresh installation and an in-place upgrade.

- Ordinary rebaseline accepts a single pin or synchronized pins. It rejects all four variants with template additions. The upgrade test runs this matrix on 1.1.3, then checks that the controller upgrade retained the drift report, workload identities and original release.
- An extra Deployment change, a missing grant, a Pod revision change after review or substituted evidence leaves the old baseline in place. The fresh installation also tests each addition separately and checks that the controller needs a named Secret grant for the mount.
- Confirm both safeguards at the same version and alongside a shared pin update. Compare the exact field list, template hashes, approval, release parent, Deployment and Service specs and UIDs, both Pod UIDs and in-cluster HTTP responses. Replaying after a leader change returns the same run.
- Check restore permissions before publishing v3. Verify that v3 inherits the safeguards and rollback restores the original v1 Pods. Removing the declaration must not hide a subsequent change in Secret UID.

On single-node Kind 0.30.0 clusters with Kubernetes 1.34.0 in OrbStack (Linux ARM64), both confirmations preserved the Deployment, Service and Pod identities in each run. All 18 fresh-install and 21 upgrade HTTP samples returned the expected version. The controller rejected a missing restore grant during release planning.

The tests use an empty synthetic Secret. They check the running binary in each Pod and sample Service traffic. They cannot establish the contents of a production mount, uninterrupted traffic between samples, cloud load balancer behavior or cross-node failover.

## 1.1.3 shared artifact pins

For [issue #5](https://github.com/SamuelSupe/AgentCD/issues/5), we tested the [shared pin](onboarding.md#share-a-pin-with-an-init-container) on single-node Kind 0.30.0 clusters running Kubernetes 1.34.0 in OrbStack on Linux ARM64.

- The `fetch` init container downloaded a binary to a shared volume. The test checked the SHA-256 of the executable in each of two ready Pods. Moving both pins from `build-41` to `build-42` produced two changes. Confirmation preserved the Deployment and Service specs and UIDs, both Pod UIDs and the release chain. Sampled in-cluster requests returned v2.
- Changing only one pin, adding a read-only mount alongside the pin changes or applying a stale preview left the original baseline intact. Removing the binding after confirmation still blocked an ordinary release with a different main image.
- In a separate rolling upgrade, the 1.1.2 controller accepted a main-only preview and rejected a synchronized change. After upgrading the CRDs, controller and CLI to 1.1.3, an independent reviewer approved both changes. Replaying the request after a controller restart returned the original run. The recorded binding detected init-only drift after policy removal. Restoring the declaration allowed a second shared confirmation.

Executor tests cover individual Pod differences, including conflicting tags, missing or duplicate entries and drift before Service or HTTPRoute rollback. The cluster runs used in-cluster traffic and did not test cloud load balancers or node failure.

## Reproduce the 1.1.3 checks

The rebaseline and platform suites each start a fresh cluster. To reproduce the separate upgrade, adopt an application with 1.1.2 and update both pins externally. Then [upgrade AgentCD](operations.md#failover-and-maintenance), declare the init container and [confirm the shared pin](onboarding.md#share-a-pin-with-an-init-container).

Run these commands from the `v1.1.3` source root. The environment used Go 1.27.5, Node.js 20, Python 3, Docker, Kind and kubectl. Prepare the [quickstart tools](quickstart.md) and Python `jsonschema`. Supply absolute paths to the registry and collector executables.

```bash
make verify
go test -count=1 -tags=integration -run '^TestLifecycleYear$' ./internal/controller
make e2e-rebaseline
AGENTCD_REGISTRY_BIN=/path/to/registry AGENTCD_OTELCOL_BIN=/path/to/otelcol make e2e-platform
make package-all
(cd dist && sha256sum -c agentcd-1.1.3-SHA256SUMS)
```

## 1.1.2 rebaselining and rollback

Version 1.1.2 added [rebaselining an adopted application](onboarding.md#rebaseline-an-adopted-application). To verify [issue #4](https://github.com/SamuelSupe/AgentCD/issues/4), we exercised an external emergency update on actual Kubernetes resources in an OrbStack Linux ARM64 VM. The application downloaded test binaries and served HTTP requests.

Two controller replicas and two application Pods ran on a single Kind 0.30.0 node with Kubernetes 1.34.0. The same digest-pinned image downloaded different executables. The test compared the SHA-256 of each Pod's `/proc/1/exe` with the local build. The results below come from a single run of `test/e2e/rebaseline.py`. The harness prints the evidence directory containing `results.jsonl`.

| Scenario | Observed result |
| --- | --- |
| Reproduce and confirm | An external v1 to v2 variable change replaced the Pods and triggered drift. Notify-only repair and repeat adoption were blocked. Independent approval and confirmation established a healthy v2 baseline. Deployment and Service UIDs and specs and both Pod UIDs stayed unchanged during confirmation. All 12 HTTP samples returned v2. |
| Reject and replay | Missing authorization, changed ownership, a mismatched artifact, a foreign EndpointSlice, a stale preview and substituted evidence left the old baseline intact. After a leader change, the original request ID returned the same run. A conflicting payload was rejected. |
| Promote and roll back | Direct rollback to v1 was unavailable. Normal releases using the loader or an explicitly mapped pin were rejected. After promoting a self-contained v3 image, drift in the original slot stopped rollback before any traffic switch. v3 kept serving. Recovery blocked rebaselining. After correcting and verifying the slot, the same rollback completed to v2. |
| Confirm again | A declared mapping identified binary v4 as `hotfix-4` and retained the rollback as the preceding history entry. Reassigning the previously confirmed v2 was rejected. |

This test used in-cluster HTTP. It did not cover cloud load balancers or cross-node failure. The HTTP samples apply only to the sampled requests.

## 1.1.2 upgrade checks

In a separate rolling upgrade, the 1.1.1 controller and CLI adopted v1. After the external change to v2, we upgraded the CRDs and both controller replicas to 1.1.2. The Deployment UID, prior release and drift report survived the leadership change. The new CLI received `FORBIDDEN` until the operator received the explicit grant. Confirmation then retained the original release link and reported `Healthy`. The application Pods and Service stayed unchanged throughout the upgrade and confirmation.

The CLI and OpenAPI checks covered 15 default tools, 41 total tools, 82 input and output schemas, and 40 HTTP operations. To repeat it, [upgrade an adopted application](operations.md) after verifying external drift and follow the [rebaseline procedure](onboarding.md#rebaseline-an-adopted-application).

## Historical verification for 1.1.1

The results below apply only to 1.1.1.

The stability checks passed for the fixes included in 1.1.1. Testing started from `v1.1.0` (`cc992d5`), where the MCP inbox could return `503 INVALID_RESPONSE` and a suspended leader could leave the replica pair unable to regain readiness. We reran affected suites in batches as fixes landed. The results below span several builds. No single release binary ran every scenario.

### Coverage

The checks ran on December 29, 2026 in an OrbStack Linux ARM64 VM with Go 1.27.5, Kind 0.30.0, Kubernetes and kubectl 1.34.0, Node.js 20 and Python 3.13.7.

| Check | Observed result |
| --- | --- |
| Go and contracts | Module, formatting, vet, unit, property and race checks passed. Integration tests ran in randomized order with the race detector, separately from the Kind tests. CLI and OpenAPI checks covered 15 default tools, 40 total tools and 39 HTTP operations. |
| Regression tests | Deterministic tests covered `SEC-01..06`, `STAB-01..06` and `CE-4..CE-11`. Other checks covered sidecar preservation, `externalTrafficPolicy: Local`, multi-Service rollback, all five hook stages and the shared cutover deadline. |
| Notification tests | Covered exact, label and wildcard matching, signed Feishu payloads against a test receiver, error responses with HTTP 200, selective replay after manual isolation, and `management-v3` recovery with support for `management-v2` backups. |
| Site and packaging | The bilingual site passed link, search and contract checks and 14 tests. Eight SHA-256 checks passed for the Linux ARM64 and AMD64 bundles, source, skills, website, OpenAPI and two tool schemas. |

### Stability results in Kind

| Scenario | Observed behavior |
| --- | --- |
| Rolling upgrade from 1.1.0 to 1.1.1 | On a single-node cluster with two replicas, leadership changed and the Deployment UID stayed the same. A pending gate retained its run ID, step, deadline, revision and epoch. Retrying the original request before and after the decision returned the same run. It completed once and the new CLI read the completion event. This check did not measure continuous availability during the upgrade. |
| Release and rollback | The two-cluster journey produced 70 evidence records. All 23 top-level Kind integration tests passed. Canary and blue-green both followed v1 → v2 → v3 → restore v2 → v4. External checks using an independent Prometheus led to restoration of v4 after simulated v5 degradation and v6 HTTP errors. |
| Adoption and consecutive releases | Existing LoadBalancer and ClusterIP Services with `targetPort: web` kept their UIDs. Only the selector changed in each Service spec. Rollback restored the original selector and later releases reused the idle slot. A supplemental test of two Services with two ports each verified 84 HTTP responses at 14 checkpoints. |
| Release hooks | On bootstrap and upgrade, `postDeploy` reached the candidate through the preview Service. Losing the completed hook Pod before its verdict was recorded produced `Inconclusive` with `INVALID_HOOK_OUTPUT` and blocked the switch. A check that failed after the switch restored the previous version and ran `postRollback` once. |
| Inbox and migration | MCP read completion events with a `NotEvaluated` verdict. The pending migration remained visible after acknowledging multiple event pages. Recovery and application rollback preserved the SQLite change and receipt with one dispatch. |
| Notifications | After restoring a missing Secret, the operator replayed one event by ID and verified route fingerprint. The other receiver got one copy. Bulk replay excluded the event without an original route. |
| Platform and maintenance | Tested OCI synchronization, CI registration, OTLP/HTTP and OTLP/gRPC over TLS, and Collector outage and recovery. The retention policy kept 12 of 285 matching OCI tags and archived 273. Approval, automatic drift repair, stale votes after transfer and rollback on an uncached worker were also checked. |
| Process and node loss | Killing, suspending or gracefully stopping the leader during a Job preserved the original Job through completion. With the leader's worker frozen, election took 12.8 seconds and ten consecutive reads succeeded by 47.7 seconds. The run finished while the worker was still frozen. |
| Backup and restore | Management backup and etcd recovery covered 11 collections. The etcd restore preserved UIDs and the original decision deadline. Verification finished 32.6 seconds after restore began. A separate history restore recovered three missing records and replayed the original request. |
| Concurrency and backlog | Twelve clients ran 512 distinct gates in four waves. Leader loss with 128 gates and 12 releases awaiting decisions preserved the decision steps and deadlines. The final check covered 550 runs and 1,094 requests with no pending commands, pending gates or undelivered notifications. |
| Replay and consistent reads | Replaying 50 measured operations and two warm-ups left one step per run and the workload generation unchanged. After the first patrol of the new release, eight clients per cluster compared five endpoints against their full reference responses. All 1,200 samples in one cluster and 480 in another matched. |

A separate Go integration test used a simulated clock to process 3,650 versions over 365 days with 15 controller restarts.

### Reproduce the checks

Prepare the Linux [quickstart tools](quickstart.md) and Python `jsonschema` with Draft 2020-12 support. Run from the `v1.1.1` source root. Supply absolute paths to compatible executables, including `etcdutl` matching the Kind node. Each cluster suite creates and deletes its own disposable clusters. Use an isolated Docker environment for node freezing and recovery tests.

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
make e2e-hooks
make e2e-ha
AGENTCD_ETCDUTL_BIN=/path/to/etcdutl make e2e-ops
```

The suites print their evidence directories. Keep `results.jsonl` and logs private because they may include environment identifiers and operational details.

For the additional replay and read checks, run `make demo-agent` in a fresh shell, source the printed `env.sh` and run the following commands before submitting any other releases. Use the printed cleanup command afterwards. For the second read sample, repeat on a fresh cluster with `--rounds 12` on the last command.

```bash
python3 test/e2e/demo.py
python3 test/e2e/operation_benchmark.py --rounds 50
python3 test/e2e/session_size.py catalog
python3 test/e2e/session_size.py shipping
python3 test/e2e/read_benchmark.py --clients 8 --rounds 30
```

### Interpreting the results

The HTTP entry point, independent Prometheus and local HTTPS receivers ran against simulated business data. Automated external clients made decisions. These tests did not exercise autonomous language models, live Feishu delivery, cloud load balancer data planes or sustained production load. HTTP samples cannot establish uninterrupted traffic during cutover. Before rollout, validate capacity, recovery time, Gateway, registry, identities and external monitoring in your target environment.
