# Artifact intake and live application adoption

Registration makes a version selectable. Adoption records a live baseline. Actual delivery requires a preview, confirmation, external decisions and resource verification. Use `run_control` to take over an active **run**.

With `artifactPolicy.mode=enforce` check both digest pinning and registry availability. For protected adoption, follow the [approval process](autonomy.md#from-preview-to-execution) with `mode=adopt`, the live `releaseVersion` and current preview digest.

## Choose an entry point

| Situation | Action |
| --- | --- |
| Administrator declared `versions` | Inspect `agentctl artifact list NAMESPACE/APP`. |
| Registry receives version tags | Configure `artifactSource` and a matching controller source for polling and digest pinning. |
| CI knows the exact build digest | Configure `artifactSource` and grant the CI identity `artifact register`. Polling is optional. |
| Running Deployment and Service without a stable record | Inspect the live image. Use `app adopt --mode preview` then `app adopt --mode apply`. |
| An external emergency update finished on an adopted app and you verified the new artifact | [Rebaseline an adopted application](#rebaseline-an-adopted-application). |
| An adopted loader app updates a literal version env var (or shared initContainer pin) on every release | [Manage declared artifact pins natively](#manage-declared-artifact-pins-natively). |
| An external rollout added a startup probe, telemetry mount, or bounded non-topological edits | [Reconcile an adopted template](#reconcile-an-adopted-template). |
| Existing stable record, live release or recovery lock | Inspect and resume current work. |

## Administrator setup

Prepare [workload access](operations.md#authorize-one-application) and caller identities. Create a `DeliveryApplication` and `ReleasePolicy` in the controller namespace. The [single-port adoption example](../examples/onboarding/shipping.yaml) uses existing Deployment `shop/shipping` and reserves `shipping-green`. Original names and labels can stay. Container `port` is 8080 and `servicePort` is 80. The latter defaults to the former. For multi-port workloads fronted by multiple ClusterIP or existing `LoadBalancer` Services, use the [multi-port LoadBalancer example](../examples/onboarding/rgnix.yaml).

For a single-port application, an existing Service can use `targetPort: web` if the declared container names its TCP port 8080 `web`. AgentCD preserves that name when switching slots and verifies the mapping on the target container. A matching port on a sidecar alone is insufficient.

Substitute the actual repository, identities, topology, image and change limits. Use the example separately from the same-named demo application. Make sure the external agent can distinguish stable and candidate traffic in its own platform.

```yaml
artifactSource:
  repository: registry.example.org/shop/shipping
  tagPattern: "v[0-9]+"
  replicas: 2
```

`repository` requires an explicit host, optional port and path. `tagPattern` is a Go regular expression matched against the full tag. Version names use up to 63 letters, digits, periods, underscores or hyphens and begin with a letter or digit. Static and dynamic versions can coexist. A source can replace `versions`. For a tagged live image, declare the exact current reference as a static baseline and exclude that old tag from polling. The controller preserves the running reference.

To create a versioned ConfigMap, add these fields. Use one configuration management mode across versions. Each expanded name must be unique, DNS-label compliant and authorized. Keep credentials in the application's existing Secret.

```yaml
configMap: shipping-{version}
config:
  APP_CONFIG: shipping-{version}
expectedConfig: shipping-{version}
```

`{version}` expands in names, values and the expected configuration ID. Up to 1,024 static declarations are allowed. Dynamic [retention](maintenance.md#retention-policy) defaults to 256 active versions. A filter or template change can produce `inactivePins` until cleanup. Polling skips archived versions. Before explicit CI reactivation, inspect `archive list --category pins`. The original digest and expanded fingerprint must match.

### Poll the registry from the leader

Bind each target and repository in [sources.json](../examples/onboarding/sources.json). Match the application repository exactly. A file allows 1–1,024 unique target/repository pairs. One source may poll per target. Additional repositories can use `verifyOnly: true` for [rollback readiness](autonomy.md#verify-rollback-readiness).

Polling intervals range from 5 to 86,400 seconds. Scans for one target never overlap. The leader runs at most four simultaneous target scans and four total registry requests. A 45-second budget reserves five seconds for registration. Each request is limited to eight seconds.

AgentCD hashes raw manifest bytes with SHA-256. It accepts OCI images and indexes and Docker v2 manifests and lists. A matching strong ETag enables subsequent [conditional requests](https://www.rfc-editor.org/rfc/rfc9110.html#section-13.1.2). Only a matching 304 reuses a verified digest. A 200 always verifies the body again. Validators live in leader memory. See the [OCI Distribution specification](https://github.com/opencontainers/distribution-spec/blob/main/spec.md).

Use HTTPS with either `username` and `password` or a `bearerToken`. For a private CA, set `caFile` to `/registry/ca.crt` and include the CA in the same Secret; set `useSystemRoots: true` if that source also needs public roots (for example when redirecting to public object storage). Only administrators choose URLs. Plain HTTP is restricted to credential-free isolated tests and disallows `caFile` and `useSystemRoots`. When a registry responds `401` with `WWW-Authenticate: Bearer` (and no static `bearerToken` is set), the client exchanges a pull-only Bearer token against a same-origin `realm` or administrator-declared `authHosts` (exact host or `.suffix`) and caches it in memory. To follow object-storage/CDN redirects (`301`/`302`/`303`/`307`/`308`) for manifests or blobs, declare `redirectHosts` on the source (at most three hops, no HTTPS downgrade, and `Authorization`/`Cookie` headers are always stripped). Both cross-host token exchanges and redirects run SSRF IP validation before dialing, blocking loopback, link-local, metadata and control-plane addresses. Use CI registration when external login flows are required.

```bash
# Create the namespace on first installation, or use the existing one.
kubectl create namespace agentcd --dry-run=client -o yaml | kubectl apply -f -
kubectl -n agentcd create secret generic agentcd-registry \
  --from-file=sources.json=examples/onboarding/sources.json \
  --dry-run=client -o yaml | kubectl apply --server-side -f -
# Preserve the current image, cluster ID, TLS and other enabled options.
AGENTCD_REGISTRY=1 bash deploy/install.sh
kubectl apply -f examples/onboarding/shipping.yaml
```

Keep `AGENTCD_REGISTRY=1` on reinstall. A standalone server can use `-registry-config=/registry/sources.json`. Nodes need their own ServiceAccount, imagePullSecrets or node credentials to pull private images.

### Register from CI

Grant `read`, `register` and the exact image scope to CI. `registry.example.org/shop/shipping@sha256:*` matches SHA-256 digests in that repository. Keep release, resource, adoption and rollback rights separate. Administrator-configured polling leaves release authorization to the caller's policy.

```bash
# Set IMAGE_DIGEST from the verified build, including the sha256: prefix.
work=$(mktemp -d)
jq -n --arg version "$VERSION" --arg image "registry.example.org/shop/shipping@$IMAGE_DIGEST" \
  '{target:{namespace:"shop",app:"shipping"},releaseVersion:$version,image:$image}' \
  > "$work/artifact.json"
agentctl artifact register -f "$work/artifact.json"
agentctl artifact list shop/shipping
```

Alternatively run `agentctl artifact register shop/shipping --release-version "$VERSION" --image "registry.example.org/shop/shipping@$IMAGE_DIGEST"`. Here `VERSION` names the application artifact.

CI registration trusts the authorized builder's digest without downloading the image or validating a signature or provenance. It creates a separate receipt and audit run. Registration during another version's approval preserves its selection, epoch and deadline. Identical content can succeed idempotently. A conflicting version returns `ARTIFACT_CONFLICT`. Recover lost responses by original ID before retrying the same request.

`artifact list` sorts by version string. Pass `next` to `--after`. Origins are `declaration`, `registry` or `ci`. The latest leader-local `sync` can be empty after failover. Read `matched`, `scanned`, `more`, `added`, `rejected`, `checkedAt` and `error`. For `SOURCE_UNAVAILABLE` check the binding. For `LIST_FAILED` check the endpoint, credentials and filters. For `MANIFEST_REJECTED` verify the manifest and digest. For `REGISTRATION_REJECTED` check retagging, templates, mode and capacity. Valid sibling entries can still register.

Each round lists at most 50 pages, segments after at least 4,096 matching tags if more pages exist and checks at most 256 manifests. `matched` counts the segment, `scanned` counts checked or failed tags and `more` signals outstanding work. A new leader can restart scanning. Fingerprints and archives prevent duplicate registration events. `SYNC_TIMEOUT` can include successful additions. Unchecked tags do not count as rejected. The same leader resumes at the interruption. For repeated timeouts check registry latency and narrow `tagPattern` if appropriate.

## Adoption procedure

1. Declare the existing resource names, slots, primary Service, container, ports and version source. Stop competing writers. The application must be active with no release history, active run or recovery lock.
2. Grant `read`, `adopt` and the necessary resource, image, config, Gateway and replica scopes. `app inspect --view permissions` reports `canAdoptPlan`. Preview checks live state and actual grants again.
3. Read `adoptionCandidates` for declared visible slots, image, UID, replica count, readiness and `matchingVersions`. Register the exact version if none match.

```bash
agentctl app inspect shop/shipping
agentctl artifact list shop/shipping
work=$(mktemp -d)
agentctl app adopt shop/shipping --mode preview --release-version v1 > "$work/preview.json"
jq '{allowed,stable,previewDigest}' "$work/preview.json"
```

4. Compare the slot, image, config, UIDs and fingerprints. Preview creates no bindings. Omit `--release-version` only for a unique match. Confirm adoption separately from deployment approvals.
5. Apply the reviewed digest. A successful `release.result=Adopted` records the baseline, preserving Pods, Deployment, Service, HTTPRoute and traffic.

```bash
jq -e 'select(.allowed) | {target,mode:"apply",releaseVersion:.stable.version,previewDigest,reason:"Verified current shipping baseline"}' \
  "$work/preview.json" > "$work/adopt.json" &&
  agentctl app adopt -f "$work/adopt.json"
agentctl app inspect shop/shipping --view live
agentctl release history shop/shipping
```

Alternatively use `agentctl app adopt shop/shipping --mode apply --release-version v1 --preview-digest "$DIGEST" --reason "$REASON"`. Targets in flags and files must match.

6. Confirm `stableVerified=true`. For a [shared pin](#share-a-pin-with-an-init-container), either opt into [native managed pin releases](#manage-declared-artifact-pins-natively) (`spec.rebaseline.managed: true`) or keep the default (`managed: false`), update both containers externally and rebaseline the verified change. For a normal release, first review the plan. AgentCD copies the verified original Pod template—including probes, resources, environment and sidecar containers—into the new slot, updating only the declared target container's image, ports and managed config references. It removes labels matching the old selectors and rejects remaining overlap. On cutover and rollback, existing ClusterIP and `LoadBalancer` Services are patched in place on `spec.selector` only, preserving `type`, `clusterIP`, `nodePort`, `loadBalancerClass`, `externalTrafficPolicy`, `allocateLoadBalancerNodePorts` and cloud-provider annotations. Multi-Service blue-green plans compensate every switched Service in reverse order on rollback. Adoption itself has no preceding release to restore.

### Multi-port and LoadBalancer blue-green adoption

Blue-green applications can declare `spec.ports` (1–8 named TCP ports with `name`, `port`, `containerPort`, and optional `targetPortName`) instead of single `port`/`servicePort`, and `spec.services` (1–8 entries referencing port subsets by name) instead of a single `service`. See [rgnix.yaml](../examples/onboarding/rgnix.yaml).

- **Existing LoadBalancer Services only.** AgentCD adopts pre-existing selector-based `ClusterIP` or `LoadBalancer` Services (never `NodePort`, `ExternalName`, headless or selectorless Services) and never provisions a brand-new `LoadBalancer`. If a live `LoadBalancer` Service's ports diverge from the declaration, AgentCD fails with `RESOURCE_DRIFT` instead of mutating cloud ports.
- **`externalTrafficPolicy: Local` verification.** When an adopted Service uses `externalTrafficPolicy: Local`, `release_plan` emits a `LOCAL_TRAFFIC_POLICY` advisory and each cutover checks candidate node coverage against the previous slot's serving nodes before switching traffic. Configure `services[].localTrafficMode` per Service:
  - `requireOverlap` (default): candidate ready Pods must share at least one serving node with the currently active slot (rejects disjoint placement with `LOCAL_NODE_COVERAGE`).
  - `preserveNodes`: candidate ready Pods must cover every node currently serving traffic.
  - `anyNode`: verifies `minReady` local endpoints without requiring node overlap.
- **Multi-Service rollback compensation.** If switching a second Service fails or a gate/hook triggers rollback, AgentCD restores every previously switched Service back to its recorded selector (including original pre-adoption selectors) and verifies endpoints and drain intervals before completing recovery.

### Scope and rejection conditions

- A fully ready, unpaused stateless Deployment must occupy exactly one declared slot. The other slot and preview Service must be absent. Use `matchLabels`. Direct PVC and hostPath mounts are unsupported for two-slot cloning. Sidecar containers in the adopted Pod template are preserved verbatim when cloning into the new slot.
- Primary Services must be selector-based, non-headless `ClusterIP` or pre-existing `LoadBalancer` Services (with `publishNotReadyAddresses` unset/false). Single-port canaries use one `ClusterIP` Service and one TCP port; blue-green supports up to eight TCP ports (`spec.ports`) and up to eight Services (`spec.services`). Numeric and named target ports are supported. Every selected Pod, including unready Pods, must trace by UID to the original ReplicaSet and Deployment. Ready EndpointSlice backends and ports must agree. Foreign controllers and manual backends can trigger `FOREIGN_BACKEND`. Resolve shared backends and port mismatches first.
- Versioned ConfigMaps must exist, be immutable and match the declaration. A canary requires a dedicated accepted HTTPRoute pointing only at the primary Service. Shared rules, extra paths and filters need prior adjustment.
- For `PREVIEW_STALE` refresh state and digest. For `ADOPTION_CONFLICT`, `OWNERSHIP_CONFLICT`, `FOREIGN_BACKEND` or `RESOURCE_DRIFT` investigate ownership, controllers and topology. Preserve existing objects.
- Before commit, interrupted reservations are cleaned up and checked again. After commit, recovery completes bindings to the original UIDs. Replacement objects never inherit an old identity. Kubernetes offers no transaction lock across these resources. Verify the stable state after adoption.

## Rebaseline an adopted application

Use `app_rebaseline` to keep a verified external update when all backends are healthy. The controller updates the stable record and collects fresh fingerprints. It leaves Pods, routing and the patrol policy untouched. Use `app_adopt` for initial adoption. For a new startup probe or read-only telemetry mount, see [template reconciliation](#reconcile-an-adopted-template). For other changes, follow the [template recovery procedure](maintenance.md#recover-an-adopted-template).

[Update the CRDs](operations.md#failover-and-maintenance) before rolling out the controller and matching CLI. Grant the operator `rebaseline` explicitly in the target's `ReleasePolicy`, alongside `read`, `deploy`, `service`, `endpoints` and the applicable image, replica, configuration and route permissions. Neither `adopt` nor `repair` grants this permission. Grant `propose` and independent review rights separately as needed.

### Verify the live artifact

1. Stop competing writers. The active stable record must come from adoption, a prior rebaseline or a confirmed template change. Finish any release, pending effect or recovery first. The proposed version must exist in the catalog. Only the original slot may be present. Resource UIDs, ownership, bindings and selectors must match, and every production Service must reach the same ready Pods.
2. Verify the actual artifact on every backend. For a loader image, compare each running executable's SHA-256 with the trusted build record. Supply up to eight non-secret references to your evidence. AgentCD verifies Kubernetes state and records the references. It does not fetch the evidence or read executables inside containers.
3. The controller reverses the proposed changes on a private copy of the template and requires the original fingerprint. By default the main container can change one literal version variable, switch to a digest-pinned image, or do both. An image-only change must identify a unique version. Changes to replicas, probes, unrelated variables, configuration or routes block confirmation.

The controller can infer a single literal change from the old version name to the new one, such as `BINARY_VERSION` changing from `v1` to `v2`. To name the variable explicitly, set `DeliveryApplication.spec.rebaseline.versionEnv`. If artifact IDs differ from version names, include both versions in `pins` with unique, public values. The controller rejects `valueFrom` and values containing `$`. Register a new version for a new artifact.

### Share a pin with an init container

Starting with 1.1.3, an init container can download a binary and the main container can verify it using the same artifact pin. This example binds `fetch` and the main container `app` to the same `ARTIFACT` variable. Omit `initContainer` to check the main container alone.

```yaml
spec:
  container: app
  rebaseline:
    initContainer: fetch
    versionEnv: ARTIFACT
    pins:
      v1: build-41
      v2: build-42
```

Register `v1` and `v2` with the same main image and replica count. If you declare the loader before adoption, specify the current version explicitly (here, `--release-version v1`). AgentCD verifies and records the binding at adoption. For an existing adoption, you can enable the binding on the first shared rebaseline.

To confirm `v2`, both entries must have been `build-41` in the recorded template and must now be `build-42`. Only these two values may change. Keep both images unchanged. Wait for the external rollout to finish, then check every ready Pod.

- The named init container must have completed with exit code 0. Restartable sidecars are unsupported as loaders. Prefer a digest-pinned loader image. For a tag, AgentCD requires a nonempty, consistent runtime image ID across the selected Pods.
- Each of the two containers must have exactly one literal `ARTIFACT` entry. Other containers must omit that variable, even if their value would stay unchanged.

Check `proposed.initContainer=fetch` and both changes in `differences` before approval. Each path below must show the same old and new values.

- `spec.template.spec.containers[app].env[ARTIFACT].value`
- `spec.template.spec.initContainers[fetch].env[ARTIFACT].value`

If the old template had different pins, reverting both values to the same old pin cannot reproduce its fingerprint. Stop and [review the recorded template](maintenance.md#recover-an-adopted-template). Changing only the main container cannot establish a shared baseline.

### Preview, review and apply

Set `EVIDENCE` to the reference for your verification. Omit the request ID on the read-only preview. Check both versions, the exact changes, resource UIDs, ready counts and rollback implications. Each Service lists up to 32 Pod UIDs. The `liveDigest` covers every backend.

```bash
work=$(mktemp -d)
agentctl app inspect shop/shipping --view live
agentctl app rebaseline shop/shipping --mode preview --release-version v2 \
  --evidence-refs "$EVIDENCE" > "$work/preview.json"
jq '{previous,proposed,differences,backends,evidenceRefs,generation,liveDigest,rollbackAvailable,previewDigest}' "$work/preview.json"
jq -e 'select(.allowed) | {target,mode:"apply",releaseVersion:.proposed.version,
  previewDigest,evidenceRefs,reason:"Verified the v2 binary on all shipping backends"}' \
  "$work/preview.json" > "$work/apply.json"
```

For independent or dual [approval](autonomy.md#from-preview-to-execution), submit this proposal. Reviewers check the evidence and vote in their own sessions. Once the status is `Approved` and the window is open, the original proposer copies `proposal.approvalDigest` into `apply.json` as `approvalDigest`, keeping the reason, version, preview digest and ordered evidence identical. Skip this step if no vote is required.

```bash
jq '.mode="rebaseline"' "$work/apply.json" > "$work/proposal.json"
agentctl approval request -f "$work/proposal.json"
agentctl approval get shop/shipping
```

Check the receipt and inspect the live state. After a lost response retry with the original request ID and payload. Changes to grants, target generation, Pod identity or resource revisions require a fresh preview and any required approvals. Rejected and stale requests preserve the prior baseline. Kubernetes has no cross-object transaction, so verify again after commit.

```bash
agentctl app rebaseline -f "$work/apply.json"
agentctl app inspect shop/shipping --view live
agentctl release history shop/shipping
```

Expect `deliveryOutcome=Rebaselined`, `driftStatus=Healthy` and `stableVerified=true`. The business verdict remains `NotEvaluated`. Inspect the full preview under `run.release.rebaseline` and the prior version under `from` in release history. The superseded version remains audit evidence. Direct rollback is unavailable. Patrol and rollback checks use the recorded pin and loader identity even if the declaration changes. Drift in the original slot blocks a switch back to it.

Normal releases inherit the original Pod template. The following rules prevent a new version from silently reusing an old artifact.

- **Shared pin.** By default (`spec.rebaseline.managed: false`), an adopted application with a declared or confirmed shared pin returns `EXTERNAL_PIN_REQUIRED` on ordinary releases even with a different main image. It would still inherit the loader. Either enable [native managed pin releases](#manage-declared-artifact-pins-natively), or keep the same explicit binding for subsequent rebaselines, update both pins externally and verify every backend again.
- **Main container only.** With `managed: false`, after confirmation an ordinary release reusing a known loader image, a confirmed external version or a version explicitly listed in `pins` returns `EXTERNAL_PIN_REQUIRED`. Use a distinct self-contained image, enable `spec.rebaseline.managed: true`, or verify the external update and rebaseline again. A later normal promotion can roll back to the confirmed version.

### Manage declared artifact pins natively

Set `spec.rebaseline.managed: true` on an adopted `DeliveryApplication` to roll out declared literal version pins through the standard `release_plan` -> `release_submit` -> `run_decide` -> `release_rollback` lifecycle without performing an external update and `app_rebaseline` on every version. Leaving `managed` omitted or `false` preserves the existing `EXTERNAL_PIN_REQUIRED` behavior.

#### Single-container managed pin

Use `versionEnv` without `initContainer` when the main container itself selects its runtime binary or bundle from a public literal environment variable:

```yaml
spec:
  container: app
  rebaseline:
    managed: true
    versionEnv: ARTIFACT
    pins:
      v1: build-41
      v2: build-42
      v3: build-43
  versions:
    - {version: v1, image: "registry.example.org/shop/loader@sha256:...", replicas: 2}
    - {version: v2, image: "registry.example.org/shop/loader@sha256:...", replicas: 2}
    - {version: v3, image: "registry.example.org/shop/loader@sha256:...", replicas: 2}
```

#### Shared initContainer loader managed pin

Add `initContainer` when a one-shot init container downloads the artifact and the main container verifies or executes the same pin:

```yaml
spec:
  container: app
  rebaseline:
    managed: true
    initContainer: fetch
    versionEnv: ARTIFACT
    pins:
      v1: build-41
      v2: build-42
      v3: build-43
  versions:
    - {version: v1, image: "registry.example.org/shop/loader@sha256:...", replicas: 2}
    - {version: v2, image: "registry.example.org/shop/loader@sha256:...", replicas: 2}
    - {version: v3, image: "registry.example.org/shop/loader@sha256:...", replicas: 2}
```

If `pins` is omitted, each version name in `versions` is used directly as its literal pin. When `pins` is provided with `managed: true`, every declared version in `versions` must map to a unique, non-empty public literal (no `$`, whitespace or control characters).

```bash
# 1. Adopt the live v1 baseline (records versionEnv, versionPin and optional initContainer).
work=$(mktemp -d)
agentctl app adopt shop/shipping --mode preview --release-version v1 > "$work/adopt-preview.json"
jq -e 'select(.allowed) | {target,mode:"apply",releaseVersion:.stable.version,previewDigest,reason:"Adopt v1 build-41"}' \
  "$work/adopt-preview.json" > "$work/adopt.json" &&
  agentctl app adopt -f "$work/adopt.json"

# 2. Plan v2 and inspect the exact before->after pin pair in impacts and approval proposals.
agentctl release plan shop/shipping --release-version v2 > "$work/plan-v2.json"
jq '{allowed,candidate:.release.candidate,deployImpact:(.impacts[] | select(.stepId=="candidate") | {effect,before,after})}' \
  "$work/plan-v2.json"

# 3. Submit, verify candidate Pods, promote at review100, and roll back if needed.
jq -e 'select(.allowed) | {target,releaseVersion:.release.candidate.version,previewDigest}' \
  "$work/plan-v2.json" > "$work/release-v2.json" &&
  agentctl release submit -f "$work/release-v2.json"
```

- **Fail-closed Deployment mutation.** During candidate creation (cloning the adopted slot on the first release) and in-place slot updates (subsequent releases such as `v3`), AgentCD modifies only the declared literal `env[versionEnv].value` on the main container (and on `initContainers[initContainer]` when shared). It fails closed with `ARTIFACT_MISMATCH` or `AMBIGUOUS_VERSION` if the variable is missing, duplicated or uses `valueFrom`, if `initContainer` is missing or sets `restartPolicy: Always`, or if any other container, initContainer or ephemeralContainer declares `versionEnv`.
- **Pre-cutover and patrol Pod verification.** Candidate `ready`, `endpoints`, traffic cutover (`routingPods`), `VerifyGate`, final promotion (`CheckStable`), cold-rollback scaling (`idleSlot`) and ongoing patrol (`ObserveStable`) verify the literal pin on every serving Pod—and for shared pins also require `initContainer` `terminated.exitCode == 0` plus a consistent runtime `imageID` when the loader image is tagged. Any mismatch or failed init container blocks traffic cutover and promotion and reports drift without exposing unexpected live values.
- **Governance and immutability.** Normal approval policies (binding `versionEnv`, `initContainer`, `previousVersionPin`, `versionPin` and `previewDigest` in `Proposal`), lifecycle hooks and `execStartupProbe` review requirements stay enforced. Confirmed bindings cannot silently change `versionEnv` or drop `initContainer` (`REBASELINE_CONFLICT`), previously confirmed versions cannot be redefined to a different pin (`ARTIFACT_CHANGED`), and standalone `operation_submit` strictly rejects `versionEnv`, `versionPin` and `initContainer`.

## Reconcile an adopted template

After an external rollout, use `app_reconcile_template` to accept a new HTTP or [exec startup probe](#review-an-exec-startup-probe), a read-only telemetry Secret mount, or [bounded non-topological Deployment edits via `reviewedDigest`](#review-bounded-non-topological-edits-with-revieweddigest) (optionally alongside a telemetry mount). Confirmation updates AgentCD's stable record and audit history. It leaves the Deployment, Services, Pods and traffic untouched. For an artifact change alone, use [rebaseline](#rebaseline-an-adopted-application). For other changes, follow [template recovery](maintenance.md#recover-an-adopted-template).

### Declare the additions

Upgrade the CRDs, both controller replicas and CLI together. Start with an idle, adopted application in its original slot. Stop competing writers and wait for all backends to become ready. Merge these fields into the existing `DeliveryApplication` for [shop/shipping](../examples/onboarding/shipping.yaml). Omit either addition if absent. The declaration describes what is already running.

```yaml
spec:
  approval: {mode: independent}
  templateReconciliation:
    startupProbe: {path: /health, port: 8080}
    telemetry:
      volumeName: telemetry
      secretName: shipping-telemetry
      mountPath: /etc/telemetry
```

- For an **HTTP startup probe**, declare `startupProbe` with a public, canonical HTTP GET path and a declared numeric container port on the main container. The optional `initialDelaySeconds`, `timeoutSeconds`, `periodSeconds` and `failureThreshold` default to 0, 1, 10 and 3. Custom headers, hosts and query strings are unsupported. For an **exec startup probe**, replace that declaration with `execStartupProbe`. For **bounded non-topological edits** (such as `minReadySeconds`, `resources`, probes, non-sensitive literal `env`, or bounded disk-backed `emptyDir` scratch volumes), use `reviewedDigest` instead of `startupProbe` or `execStartupProbe`.
- For **read-only immutable Secret mounts**, prefer `spec.templateReconciliation.readonlySecretMounts` (1–4 non-overlapping mounts for TLS certificates, configs or telemetry agents; legacy single-mount `telemetry` remains supported as an alias and cannot be set alongside `readonlySecretMounts`). Each mount uses one non-optional (`optional` omitted or `false`) Secret volume with `defaultMode` defaulting to `0644` (or a declared [restrictive read-only `defaultMode` and/or reviewed `itemsDigest`](#review-telemetry-secret-mode-and-items)), and one main-container mount with `readOnly: true` at an exact non-root path. Every referenced Secret must be in the workload namespace, have `immutable: true`, and be explicitly granted under `resources.Secret` in the `reconcileTemplate` rule. Avoid overlapping paths, `subPath`, projections, extra consumers and environment references to those Secrets. Read-only Secret mounts never enter `reviewedDigest` and can be combined with `reviewedDigest`.
- **At least one field must be new.** Previously confirmed settings carry forward and cannot be replaced or removed here. Keep images, configuration, replicas, selectors, routes and unrelated fields unchanged. AgentCD removes the additions and restores any previous artifact pins on an in-memory copy of the Deployment. The result must match the original fingerprint.
- Use the **current catalog version** for a template-only change. To also confirm a new literal artifact pin, follow the [artifact checks](#verify-the-live-artifact) and grant `rebaseline` too. For a [shared pin](#share-a-pin-with-an-init-container), preserve the loader binding and verify both values on every backend.

### Review an exec startup probe

Version 1.1.5 adds `execStartupProbe`. [Upgrade the CRDs, controller and CLI](operations.md#failover-and-maintenance) first. In 1.1.4, template reconciliation supports only HTTP startup probes. Review the main container’s complete `startupProbe` object from a trusted manifest. Hashing a copy from the live cluster alone cannot establish what was approved.

For example, save this synthetic probe as `reviewed-probe.json`. Supply only the object inside `startupProbe`.

```json
{"exec":{"command":["/app/check","ready"]},"periodSeconds":5,"failureThreshold":6}
```

Run `agentctl exec-probe-digest -f reviewed-probe.json` offline, or use `-f -` to read JSON from stdin. Supply one object up to 2 MiB. Write numeric settings as JSON integers without a decimal point or exponent. The command prints one `sha256:` digest with 64 lowercase hex digits. For this example, merge the following fields into the application, retaining `telemetry` if applicable.

```yaml
spec:
  templateReconciliation:
    execStartupProbe:
      digest: sha256:aca21cd7c514812d32f65218d9c92cf75f02fd5e7bb01d608845d74118f92f79
```

The digest preserves the exact argument array, including whitespace, order and argument boundaries. Omitted `initialDelaySeconds`, `timeoutSeconds`, `periodSeconds`, `successThreshold` and `failureThreshold` default to 0, 1, 10, 1 and 3. A startup probe requires `successThreshold: 1`. Only an explicit `terminationGracePeriodSeconds` is included. The CLI and controller hash the normalized object with SHA-256 using Go’s `encoding/json.Marshal` on maps (compact JSON, sorted keys, default HTML escaping).

Compare `proposed.template.policy.execStartupProbe.digest` with the offline result. The Deployment and every serving Pod must match. Each main container must be running, ready and have `started: true`. AgentCD never runs the probe or needs `pods/exec`. Keep commands and arguments out of the policy, requests, reasons and evidence references. Supply the independent evidence below even when the digest matches.

After confirmation, a mismatch on even one serving Pod causes drift. Inspection withholds the observed version even if the image still matches. Before restoring an old image in a reused Deployment, AgentCD also checks that the probe still matches the reviewed digest.

### Review telemetry Secret mode and items

When any entry under `spec.templateReconciliation.readonlySecretMounts` (or legacy `spec.templateReconciliation.telemetry`) uses a restrictive file mode or projects selected keys with `items`, declare `defaultMode` and/or `itemsDigest` on that mount:

- **`defaultMode`** (optional integer): allows only owner-readable, non-executable modes without group or other write bits—octal `0400` (256), `0404` (260), `0440` (288), `0444` (292), `0600` (384), `0604` (388), `0640` (416) or `0644` (420). Omitting `defaultMode` keeps the legacy Kubernetes `0644` requirement; declaring any mode other than `0644` requires the exact `defaultMode` field to be explicitly set on the Deployment and every serving Pod.
- **`itemsDigest`** (optional `sha256:` digest): binds a reviewed `secret.items` array without placing Secret key names, item paths or file contents into `DeliveryApplication`, proposals, previews, audit records or logs. When `itemsDigest` is omitted, `secret.items` must be absent.

Review the complete `items` array from a trusted manifest (either as a JSON array `[...]` or as `{"items":[...]}`), save it as `reviewed-items.json`, and compute its digest offline:

```json
[{"key":"agent.yaml","path":"agent.yaml"},{"key":"tls.crt","path":"certs/tls.crt","mode":256}]
```

Run `agentctl secret-items-digest -f reviewed-items.json` (or `-f -` for stdin; legacy alias `agentctl telemetry-items-digest` remains supported). Input is limited to 2 MiB and rejects duplicate JSON keys, floating-point numbers, unknown fields, `optional: true`, absolute or `..` traversal paths, duplicate or overlapping item paths, and non-restrictive per-item `mode` values. The digest hashes the normalized array in declared order with compact, sorted-key JSON. Merge the result into `DeliveryApplication` (1–4 mounts under `readonlySecretMounts`):

```yaml
spec:
  templateReconciliation:
    readonlySecretMounts:
      - volumeName: telemetry
        secretName: shipping-telemetry
        mountPath: /etc/telemetry
        defaultMode: 288
        itemsDigest: sha256:3f27d6dec7355691df69a983c480d8a0e00ad651c8f9672f73dc3013a9b7614e
```

During verification, AgentCD checks that the Deployment and every serving Pod match both `defaultMode` and `itemsDigest`, and verifies that every projected key exists in the fetched immutable Secret's `data` map without recording any key name or value.

**Why `optional: true` remains rejected:** when a Secret volume sets `optional: true`, kubelet allows containers to start even if the Secret or a projected key did not exist when the Pod started. Checking the current immutable Secret afterwards cannot prove that every running Pod actually mounted the reviewed files at startup. If an external rollout used `optional: true`, update the Deployment externally to remove `optional: true` (or set `optional: false`), ensure the immutable Secret contains every projected key, wait for the rollout to replace all serving Pods cleanly, and then run `app reconcile-template` preview, review and apply (or follow [template recovery](maintenance.md#recover-an-adopted-template) if unrelated template fields also changed).

### Review bounded non-topological edits with reviewedDigest

When an external rollout or migration Job modifies bounded non-topological Deployment settings—such as `minReadySeconds`, `resources`, probes, non-sensitive literal environment variables, or a bounded disk-backed `emptyDir` scratch volume—use `spec.templateReconciliation.reviewedDigest` instead of re-adopting the workload.

AgentCD splits the Deployment `spec` fail-closed into two cryptographic digests:

- **Immutable core (`coreDigest`):** hashes every field outside the five bounded fields below—including `selector`, `replicas`, `paused`, Pod labels/annotations, all sidecars/initContainers/ephemeralContainers, main container `image`, `ports`, `command`, `args`, `envFrom`, `valueFrom` env entries, declared `versionEnv`, `securityContext`, `lifecycle`, `serviceAccountName`, host namespaces, and all Secret/ConfigMap/PVC/hostPath/projected volumes. Any edit to a core or unknown field changes `coreDigest` and is rejected.
- **Reviewed non-topological projection (`reviewedDigest`):** binds only these five bounded fields:
  1. `spec.minReadySeconds` (`0..600`, defaulted to `0`) and optional `spec.template.spec.terminationGracePeriodSeconds` (`1..3600`, preserving omitted vs explicit).
  2. Main container `resources` (`requests` and `limits` only, valid non-negative Kubernetes quantities).
  3. Main container `startupProbe`, `readinessProbe`, and `livenessProbe` (`exec`, `httpGet`, `tcpSocket`, or `grpc`; `startupProbe` requires `successThreshold: 1`, and an `exec` `startupProbe` records `hasExecStartupProbe: true` so every subsequent managed release continues to require `independent` or `dual` approval).
  4. Main container non-sensitive literal `env` entries (`valueFrom == nil` and `name != versionEnv`), canonicalized by variable name. Duplicate names, credential/secret patterns, execution-hijacking variables (`LD_PRELOAD`, `LD_LIBRARY_PATH`, `PATH`, `AGENTCD_*`) and `$(...)` variable expansion stay in `coreDigest` or are rejected, and literal values are never written to errors, previews, proposals or logs.
  5. Bounded disk-backed `emptyDir` scratch volumes with empty `medium` and explicit `sizeLimit` (`> 0` and `<= 1Gi`), mounted only on the main container at a canonical non-root `mountPath` with no `subPath`/`subPathExpr` and no overlap with any other mount (including telemetry mounts). Unbounded `emptyDir` volumes are rejected.

Compute the digest offline from a trusted Deployment (or `DeploymentSpec`) JSON file up to 2 MiB:

```bash
agentctl template-digest -f reviewed-deployment.json --container app [--version-env ARTIFACT]
```

Merge the resulting `sha256:` digest into `DeliveryApplication` (mutually exclusive with `startupProbe` and `execStartupProbe`; combinable with `telemetry`):

```yaml
spec:
  approval: {mode: independent}
  templateReconciliation:
    reviewedDigest: sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef
```

During confirmation, AgentCD reverses any declared version pin or newly added telemetry mount on a private copy, requires `coreDigest(prior) == adopted.coreDigest` and `reviewedDigest(live) == policy.reviewedDigest`, and verifies every serving Pod matches the Deployment's Pod-level reviewed projection (plus `started: true` when `hasExecStartupProbe` is set). `reviewedDigest` supports in-place updates from an earlier `reviewedDigest` as well as upgrading from a previously confirmed legacy `startupProbe` or `execStartupProbe` (replacing legacy probe fields while preserving `telemetry` and `hasExecStartupProbe` approval enforcement). Existing v1.1.6 adoptions automatically backfill `coreDigest` during healthy zero-drift patrol without re-adoption; an already-drifted legacy baseline without `coreDigest` fails closed.

**Release-plan drift triage and single-approval convergence:** when an adopted baseline has healthy non-topological drift (`coreDigest` unchanged, all backends ready), `release plan` returns a structured read-only preview (`allowed: false`) with finding `RECONCILABLE_TEMPLATE_DRIFT` instead of a generic conflict, while core/version drift remains hard-blocked (`RESOURCE_DRIFT`). `app inspect --view diagnosis` and `agent inbox` omit `app_repair` on adopted or non-repairable drift and surface the applicable `onboarding` action (`app_reconcile_template` or `app_rebaseline`). If `spec.templateReconciliation.reviewedDigest` is already pre-declared matching the live Deployment and all serving Pods and `spec.approval.mode` is `independent` or `dual`, `release plan` emits `BASELINE_TEMPLATE_CONVERGENCE` (`baselineTemplateTransition`) and an approved `release submit` atomically converges the stable baseline and launches the candidate release in one review.

**Standalone Job warnings and drift triage:** when a target has an adopted baseline and a permitted standalone Job template sets `direct: true` or `effect.type: cluster`, `app inspect --view permissions` and the `operation submit` receipt attach a read-only `BASELINE_IMPACT_UNKNOWN` warning noting that `Completed` does not advance the stable baseline and any template edit will trigger drift requiring independent approval. If drift occurs afterwards, `app inspect --view diagnosis` computes `coreDigest` read-only and reports either `RECONCILABLE_TEMPLATE_DRIFT` (eligible for `app reconcile-template` with independent approval and `sha256:` `evidenceRefs`, such as the verified Job receipt digest) or `UNSUPPORTED_BASELINE_DRIFT` (touches immutable core/topology/security or unsupported fields and must be restored externally).

### Authorize the operation

Add this rule to `ReleasePolicy.spec.rules` alongside the operator's existing `read`, `deploy`, `service`, `endpoints` and applicable image, replica, configuration and route permissions. Name the current Deployment and the telemetry Secret explicitly in the same rule as `reconcileTemplate`. Wildcards do not opt in. Give each [independent reviewer](autonomy.md#from-preview-to-execution) a separate identity with `read` and `approve` for this application. Use `independent` for one vote or `dual` for two.

```yaml
- subjects: ["system:serviceaccount:shop:shipping-agent"]
  namespaces: [shop]
  apps: [shipping]
  actions: [propose, reconcileTemplate]
  resources:
    Deployment: [shipping]
    Secret: [shipping-telemetry]
```

If the baseline has no telemetry binding and you add only a probe, omit the Secret grant and the following Kubernetes objects. By default the controller has no access to workload Secrets. For telemetry, grant only `get` on the named Secret in the workload namespace. Kubernetes returns the full Secret to the controller. AgentCD checks its identity and immutability without recording its data. Initial verification rejects a Secret whose `creationTimestamp` is later than that of any backend Pod. Same-second timestamps cannot establish ordering. Keep this grant for subsequent verification.

```yaml
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata: {namespace: shop, name: shipping-telemetry-reader}
rules:
  - apiGroups: [""]
    resources: [secrets]
    resourceNames: [shipping-telemetry]
    verbs: [get]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata: {namespace: shop, name: shipping-telemetry-reader}
subjects:
  - {kind: ServiceAccount, namespace: agentcd, name: agentcd}
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: Role
  name: shipping-telemetry-reader
```

### Preview, review and confirm

Collect before-and-after evidence. Independently verify the running executable, startup health and mounted contents on **every** backend. AgentCD checks the Kubernetes declaration and Secret identity, so a matching UID alone cannot prove what the process read. Keep the report outside AgentCD. Set `EVIDENCE` to its content reference, `sha256:` followed by 64 lowercase hexadecimal characters. Use 1–8 distinct references in review order. AgentCD records the references without fetching the reports.

```bash
work=$(mktemp -d)
agentctl app inspect shop/shipping --view live
agentctl app reconcile-template shop/shipping --mode preview --release-version v1 \
  --evidence-refs "$EVIDENCE" > "$work/preview.json"
jq '{previous,proposed,templateChange,differences,backends,liveDigest,evidenceRefs,rollbackAvailable}' \
  "$work/preview.json"
```

Check both template digests, the exact field paths, the Secret UID under `proposed.template.secretUid`, Service and Pod identities, and readiness. For the example, expect three differences (probe, volume and mount). A simultaneous shared pin update adds two more. Stop if these disagree with the report.

```bash
jq -e 'select(.allowed) | {target,mode:"reconcileTemplate",releaseVersion:.proposed.version,
  previewDigest,evidenceRefs,reason:"Verified startup and read-only telemetry on every backend"}' \
  "$work/preview.json" > "$work/proposal.json"
agentctl approval request -f "$work/proposal.json"
agentctl approval get shop/shipping
```

Each reviewer compares `proposal.templateReconciliation` with the report and [votes independently](autonomy.md#from-preview-to-execution). Within the approval window, the original proposer submits the same version, reason, ordered references and preview digest with the approved digest.

```bash
agentctl approval get shop/shipping > "$work/review.json"
jq -e --slurpfile reviewed "$work/review.json" '
  $reviewed[0] as $r | select($r.status == "Approved" and $r.windowOpen and
    $r.proposal.templateReconciliation.previewDigest == .previewDigest) |
  .mode = "apply" | .approvalDigest = $r.proposal.approvalDigest' \
  "$work/proposal.json" > "$work/apply.json" &&
  agentctl app reconcile-template -f "$work/apply.json"
agentctl app inspect shop/shipping --view live
agentctl release history shop/shipping
```

Expect `TemplateReconciled`, `stableVerified=true` and a healthy inspection. Inspect `run.release.templateReconciliation` for the retained preview. Even at the same version, the generation advances and history links to the prior run. That entry remains audit evidence with no direct rollback. For a lost response, reuse the original request ID and payload. If the preview goes stale, recheck live state, withdraw any pending or approved proposal, then preview and review again.

Patrol and cutover checks keep verifying the confirmed fields even if the declaration is removed. Replacing a Secret under the same name changes its UID and causes drift. A later eligible self-contained release inherits the confirmed fields. Include the telemetry Secret in the `deploy` rules for the candidate and the rollback destination. An existing slot must already have those fields. A later promotion can roll back to this verified baseline. [Shared pin restrictions](#share-a-pin-with-an-init-container) still apply.

Every managed release inheriting a confirmed exec probe needs a fresh `mode=release` approval under `independent` or `dual`. Disabling approval blocks planning with `APPROVAL_REQUIRED`. Check `proposal.execStartupProbeDigest` alongside `proposal.image` because the same path can resolve to a different executable. Rollback retains the existing restore permissions and checks the destination’s binding.

See the [API reference](api.md) and [platform observability](observability.md).
