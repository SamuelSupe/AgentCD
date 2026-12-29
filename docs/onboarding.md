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

Use HTTPS with either `username` and `password` or a `bearerToken`. For a private CA, set `caFile` to `/registry/ca.crt` and include the CA in the same Secret. Only administrators choose URLs. Plain HTTP is restricted to credential-free isolated tests. The client neither follows redirects nor negotiates login tokens. Use CI registration for dynamic credentials.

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

6. Confirm `stableVerified=true` before planning the next release. AgentCD copies the verified original Pod template—including probes, resources, environment and sidecar containers—into the new slot, updating only the declared target container's image, ports and managed config references. It removes labels matching the old selectors and rejects remaining overlap. On cutover and rollback, existing ClusterIP and `LoadBalancer` Services are patched in place on `spec.selector` only, preserving `type`, `clusterIP`, `nodePort`, `loadBalancerClass`, `externalTrafficPolicy`, `allocateLoadBalancerNodePorts` and cloud-provider annotations. Multi-Service blue-green plans compensate every switched Service in reverse order on rollback. Adoption itself has no preceding release to restore.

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

Use `app_rebaseline` to keep a verified external update when all backends are healthy. The controller updates the stable record and collects fresh fingerprints. It leaves Pods, routing and the patrol policy untouched. Use `app_adopt` for initial adoption and [repair](maintenance.md) to return to the recorded state.

For [AgentCD 1.1.2](operations.md#failover-and-maintenance), update the CRDs before rolling out the controller and matching CLI. Grant the operator `rebaseline` explicitly in the target's `ReleasePolicy`, alongside `read`, `deploy`, `service`, `endpoints` and the applicable image, replica, configuration and route permissions. Neither `adopt` nor `repair` grants this permission. Grant `propose` and independent review rights separately as needed.

### Verify the live artifact

1. Stop competing writers. The active stable record must come from adoption or a prior rebaseline. Finish any release, pending effect or recovery first. The proposed version must exist in the catalog. Only the original slot may be present. Resource UIDs, ownership, bindings and selectors must match, and every production Service must reach the same ready Pods.
2. Verify the actual artifact on every backend. For a loader image, compare each running executable's SHA-256 with the trusted build record. Supply up to eight non-secret references to your evidence. AgentCD verifies Kubernetes state and records the references. It does not fetch the evidence or read executables inside containers.
3. The controller reverses the proposed changes on a private copy of the template and requires the original fingerprint. The main container can change one literal version variable, switch to a digest-pinned image, or do both. An image-only change must identify a unique version. Changes to replicas, probes, unrelated variables, configuration or routes block confirmation.

By default, the controller looks for one literal change from the old version name to the new one, such as `BINARY_VERSION` changing from `v1` to `v2`. If artifact IDs differ from version names, declare a public mapping on the `DeliveryApplication`. When specifying `pins`, include both versions and use unique values. The controller rejects `valueFrom` and values containing `$`. It remembers accepted version identities and verifies the recorded variable on actual Pods during later patrols. Register a new version for a new artifact.

```yaml
spec:
  rebaseline:
    versionEnv: BINARY_VERSION
    pins:
      v1: build-100
      v2: build-105
```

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

Expect `deliveryOutcome=Rebaselined`, `driftStatus=Healthy` and `stableVerified=true`. The business verdict remains `NotEvaluated`. Inspect the full preview under `run.release.rebaseline` and the prior version under `from` in release history. The superseded version remains audit evidence. Direct rollback is unavailable. A later normal promotion can roll back to this confirmed version. Drift in the original slot blocks that switch until corrected.

Normal deployment inherits literal environment values. Once a pin has been confirmed, an ordinary release reusing a known loader image, a confirmed external version or a version explicitly listed in `pins` returns `EXTERNAL_PIN_REQUIRED`. Use a distinct self-contained image for a normal release, or independently update and verify the external artifact before rebaselining again.

See the [API reference](api.md) and [platform observability](observability.md).
