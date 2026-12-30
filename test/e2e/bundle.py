"""Real-cluster Kind E2E suite for P3 ManifestBundle (Track B).

Verifies:
- CRD / policy red-lines: rejects "*" wildcard GVKs and plaintext v1/Secret
  (matching metadata.name == namespace.app so CEL tests the exact GVK rule).
- MCP `--roles bundle` advertises the 8 bundle_* tools when authorized.
- Immutable OCI manifest bundle register -> SSA dryRun=All plan -> human-gated
  proposal/apply (including manual prune requiring explicit preview + human approval)
  -> reverse SSA rollback and approved cleanup of bundle-created objects.
- Readiness checks on a real PDB, including a timeout before prune and promotion.
- Two drift events repaired through MCP under an autonomous ConfigMap-only policy.
- Hard PVC delete protection: PersistentVolumeClaim is NEVER deleted even under prune=true.
- Ownership exclusivity: ManifestBundle targeting a resource already bound to a
  DeliveryApplication fails with OWNERSHIP_CONFLICT.

Requires a disposable kind-agentcd-* cluster with AGENTCD_E2E_CONTEXT, AGENTCD_SERVER,
AGENTCD_CA, AGENTCD_TOKEN_FILE, optional AGENTCD_HUMAN_TOKEN_FILE (for live human-gated
apply/prune/rollback execution), and AGENTCD_REGISTRY_BIN for local OCI bundle pushes.
"""
from contextlib import closing
import hashlib
import json
import os
from pathlib import Path
import tempfile
import urllib.request

from disaster import disposable
from harness import Stdio, cli, command, drain_events, emit, get, guard, kube, refresh_request_tag, request_id, versions, wait, wait_for
from lifecycle import promote
from platform_receivers import bridge, registry, secret
from leadership import await_replacement, leader, restart_service

NS = "bundle-e2e"
APP = "infra"
TARGET = {"namespace": NS, "app": APP}
AUTO = {"namespace": NS, "app": "low-risk"}
NAME = f"{NS}/{APP}"
PVC = {
    "apiVersion": "v1", "kind": "PersistentVolumeClaim",
    "metadata": {"name": "protected-data", "namespace": NS},
    "spec": {"accessModes": ["ReadWriteOnce"], "resources": {"requests": {"storage": "16Mi"}}},
}


def env_with_token(token_path):
    return {**os.environ, "AGENTCD_TOKEN_FILE": str(token_path)}


def apply_obj(obj):
    kube("apply", "-f", "-", data=json.dumps(obj))


def push_oci_yaml_bundle(repo, tag, docs):
    """Push a multi-document YAML manifest bundle to a plain-HTTP OCI v2 registry."""
    yaml_blob = "\n---\n".join(json.dumps(d) for d in docs).encode("utf-8")
    cfg_blob = b"{}"
    cfg_digest = "sha256:" + hashlib.sha256(cfg_blob).hexdigest()
    layer_digest = "sha256:" + hashlib.sha256(yaml_blob).hexdigest()

    addr, path = repo.split("/", 1)
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))

    def upload_blob(data, digest):
        start = urllib.request.Request(f"http://{addr}/v2/{path}/blobs/uploads/", method="POST")
        with opener.open(start, timeout=10) as resp:
            loc = resp.headers["Location"]
            if loc.startswith("/"):
                loc = f"http://{addr}{loc}"
        sep = "&" if "?" in loc else "?"
        put = urllib.request.Request(f"{loc}{sep}digest={digest}", data=data, method="PUT",
                                     headers={"Content-Type": "application/octet-stream"})
        with opener.open(put, timeout=10) as resp:
            assert resp.status in (200, 201, 202), resp.status

    upload_blob(cfg_blob, cfg_digest)
    upload_blob(yaml_blob, layer_digest)

    manifest = json.dumps({
        "schemaVersion": 2,
        "mediaType": "application/vnd.oci.image.manifest.v1+json",
        "config": {
            "mediaType": "application/vnd.oci.empty.v1+json",
            "digest": cfg_digest,
            "size": len(cfg_blob),
        },
        "layers": [{
            "mediaType": "application/vnd.agentcd.manifest-bundle.v1+yaml",
            "digest": layer_digest,
            "size": len(yaml_blob),
        }],
    }).encode("utf-8")
    req = urllib.request.Request(
        f"http://{addr}/v2/{path}/manifests/{tag}",
        data=manifest, method="PUT",
        headers={"Content-Type": "application/vnd.oci.image.manifest.v1+json"},
    )
    with opener.open(req, timeout=10) as resp:
        digest = resp.headers["Docker-Content-Digest"]
        assert digest.startswith("sha256:") and len(digest) == 71, digest
    return f"{repo}@{digest}"


def verify_crd_red_lines(repo):
    """Hard red-lines: ManifestBundle CRD must reject wildcard '*' and plaintext v1/Secret."""
    cases = (
        ("wildcard-kind", {"group": "", "version": "v1", "kind": "*"}, "wildcard '*' is forbidden"),
        ("wildcard-partial", {"group": "", "version": "v1", "kind": "Secret*"}, "wildcard '*' is forbidden"),
        ("wildcard-group", {"group": "*", "version": "v1", "kind": "ConfigMap"}, "wildcard '*' is forbidden"),
        ("plaintext-secret", {"group": "", "version": "v1", "kind": "Secret"}, "plaintext v1/Secret is forbidden"),
    )
    for label, gvk, expected_err in cases:
        app_name = f"bad-{label}"
        bad = {
            "apiVersion": "agentcd.io/v1alpha1",
            "kind": "ManifestBundle",
            "metadata": {"name": f"{NS}.{app_name}", "namespace": "agentcd"},
            "spec": {
                "target": {"namespace": NS, "app": app_name},
                "source": {"repository": repo, "tagPattern": "v[0-9]+"},
                "scope": {"namespaces": [NS], "allowedGVKs": [gvk]},
                "prunePolicy": "manual",
            },
        }
        res = command("kubectl", "create", "--dry-run=server", "-f", "-", data=json.dumps(bad), fail=False)
        assert res.returncode != 0, f"ManifestBundle unexpectedly accepted forbidden GVK {label}: {gvk}"
        assert "name must be namespace.app" not in res.stderr, f"false positive name error: {res.stderr}"
        assert expected_err in res.stderr, f"{label}: expected {expected_err!r} in stderr, got: {res.stderr[:400]}"
    emit("bundle-crd-redlines", wildcardRejected=True, secretRejected=True)


def setup_bundle_fixture(repo, sa_subject, human_subject):
    apply_obj({"apiVersion": "v1", "kind": "Namespace", "metadata": {"name": NS}})
    apply_obj({
        "apiVersion": "rbac.authorization.k8s.io/v1",
        "kind": "RoleBinding",
        "metadata": {"name": "agentcd-bundle-e2e", "namespace": NS},
        "roleRef": {"apiGroup": "rbac.authorization.k8s.io", "kind": "ClusterRole", "name": "agentcd-bundle"},
        "subjects": [{"kind": "ServiceAccount", "name": "agentcd", "namespace": "agentcd"}],
    })
    # The PVC participates in v1 and is omitted in v2. Permit SSA on this fixture
    # alone so that its protection is exercised by the actual prune preview.
    apply_obj(PVC)
    apply_obj({
        "apiVersion": "rbac.authorization.k8s.io/v1", "kind": "Role",
        "metadata": {"name": "protected-data", "namespace": NS},
        "rules": [{"apiGroups": [""], "resources": ["persistentvolumeclaims"],
                   "resourceNames": ["protected-data"], "verbs": ["get", "patch"]},
                  {"apiGroups": ["apps"], "resources": ["deployments"],
                   "verbs": ["get", "create", "patch", "delete"]}],
    })
    apply_obj({
        "apiVersion": "rbac.authorization.k8s.io/v1", "kind": "RoleBinding",
        "metadata": {"name": "protected-data", "namespace": NS},
        "roleRef": {"apiGroup": "rbac.authorization.k8s.io", "kind": "Role", "name": "protected-data"},
        "subjects": [{"kind": "ServiceAccount", "name": "agentcd", "namespace": "agentcd"}],
    })
    # Declare ManifestBundle with prunePolicy=manual and human-gated approval (requireHuman=true).
    apply_obj({
        "apiVersion": "agentcd.io/v1alpha1",
        "kind": "ManifestBundle",
        "metadata": {"name": f"{NS}.{APP}", "namespace": "agentcd"},
        "spec": {
            "target": TARGET,
            "source": {"repository": repo, "tagPattern": "v[0-9]+"},
            "scope": {
                "namespaces": [NS, "shop"],
                "allowedGVKs": [
                    {"group": "apps", "version": "v1", "kind": "Deployment"},
                    {"group": "", "version": "v1", "kind": "ConfigMap"},
                    {"group": "", "version": "v1", "kind": "PersistentVolumeClaim"},
                    {"group": "", "version": "v1", "kind": "Service"},
                    {"group": "policy", "version": "v1", "kind": "PodDisruptionBudget"},
                ],
            },
            "prunePolicy": "manual",
            "patrol": {"mode": "notify", "intervalSeconds": 300},
            "approval": {"mode": "independent", "requireHuman": True, "ttlSeconds": 600},
        },
    })
    rules = [{
        "subjects": [sa_subject],
        "namespaces": [NS],
        "apps": [APP],
        "actions": [
            "read", "subscribe", "propose", "approve", "bundlePlan", "bundleRegister",
            "bundleApply", "bundleAdopt", "bundleRepair", "bundleRollback",
        ],
        "resources": {"ManifestBundle": [APP]},
        "images": [repo + "@sha256:*"],
    }]
    if human_subject:
        rules.append({
            "subjects": [human_subject],
            "namespaces": [NS],
            "apps": [APP],
            "actions": [
                "read", "subscribe", "propose", "approve", "bundlePlan", "bundleRegister", "control", "cancel",
                "bundleApply", "bundleAdopt", "bundleRepair", "bundleRollback", "operation", "rollback",
            ],
            "resources": {"ManifestBundle": [APP]},
            "images": [repo + "@sha256:*"],
        })
    apply_obj({
        "apiVersion": "agentcd.io/v1alpha1",
        "kind": "ReleasePolicy",
        "metadata": {"name": f"{NS}-{APP}", "namespace": "agentcd"},
        "spec": {"rules": rules},
    })


def configure_health(want=None, timeout=30):
    spec = {"waitReady": want is not None, "timeoutSeconds": timeout, "healthChecks": None}
    if want is not None:
        spec["healthChecks"] = [{
            "gvk": {"group": "policy", "version": "v1", "kind": "PodDisruptionBudget"},
            "namespace": NS, "name": "infra-pdb",
            "conditions": [{"path": ".status.disruptionsAllowed", "equals": want}],
        }]
    kube("-n", "agentcd", "patch", "manifestbundle", f"{NS}.{APP}", "--type=merge", "-p", json.dumps({"spec": spec}))


def completed_bundle(receipt, expected):
    data = wait(receipt["runId"], predicate=lambda d: d["finished"] or d["runState"] == "Paused")
    assert data["runState"] == "Completed", (data["runState"], data["run"]["steps"], data["issues"])
    record = data["run"]["bundle"]
    assert record["result"] == expected, record
    return record


def exercise_bundle_lifecycle(repo, human_token):
    pvc_uid_before = get("persistentvolumeclaim", "protected-data", ns=NS)["metadata"]["uid"]

    v1_docs = [
        PVC,
        {"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": "infra-cfg", "namespace": NS}, "data": {"tier": "v1", "extra": "v1-only"}},
        {"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": "ephemeral-cfg", "namespace": NS}, "data": {"keep": "yes"}},
        {"apiVersion": "policy/v1", "kind": "PodDisruptionBudget", "metadata": {"name": "infra-pdb", "namespace": NS},
         "spec": {"minAvailable": 1, "selector": {"matchLabels": {"app": "infra"}}}},
    ]
    v2_docs = [
        {"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": "infra-cfg", "namespace": NS}, "data": {"tier": "v2"}},
        {"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": "only-v2", "namespace": NS}, "data": {"tier": "v2"}},
        {"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": "preexisting", "namespace": NS}, "data": {"tier": "external"}},
        {"apiVersion": "policy/v1", "kind": "PodDisruptionBudget", "metadata": {"name": "infra-pdb", "namespace": NS},
         "spec": {"minAvailable": 1, "selector": {"matchLabels": {"app": "infra"}}}},
        {"apiVersion": "apps/v1", "kind": "Deployment", "metadata": {"name": "revision-probe", "namespace": NS},
         "spec": {"replicas": 1, "selector": {"matchLabels": {"app": "probe"}},
                  "template": {"metadata": {"labels": {"app": "probe"}}, "spec": {"containers": [
                      {"name": "app", "image": "agentcd-orders:v1", "imagePullPolicy": "IfNotPresent"}]}}}},
    ]
    # v3 intentionally targets shop/shipping Service owned by an existing DeliveryApplication!
    v3_conflict_docs = [
        {"apiVersion": "v1", "kind": "Service", "metadata": {"name": "shipping", "namespace": "shop"},
         "spec": {"selector": {"app": "shipping"}, "ports": [{"port": 80, "targetPort": 8080}]}},
    ]

    d1 = push_oci_yaml_bundle(repo, "v1", v1_docs)
    d2 = push_oci_yaml_bundle(repo, "v2", v2_docs)
    d3 = push_oci_yaml_bundle(repo, "v3", v3_conflict_docs)

    with closing(Stdio("bundle,approval")) as sa_client:
        sa_client.send("tools/list", {})
        tools = {t["name"] for t in sa_client.receive()["tools"]}
        expected_bundle_tools = {
            "bundle_list", "bundle_inspect", "bundle_plan", "bundle_register",
            "bundle_submit", "bundle_adopt", "bundle_repair", "bundle_rollback",
        }
        assert expected_bundle_tools <= tools, f"missing bundle MCP tools: {expected_bundle_tools - tools}"

        # 1. Register v1, v2, v3 immutable OCI digests and verify SSA dryRun=All plans.
        sa_client.call("bundle_register", {"target": TARGET, "bundleVersion": "v1", "bundleDigest": d1})
        sa_client.call("bundle_register", {"target": TARGET, "bundleVersion": "v2", "bundleDigest": d2})
        sa_client.call("bundle_register", {"target": TARGET, "bundleVersion": "v3", "bundleDigest": d3})

        p1 = sa_client.call("bundle_plan", {"namespace": NS, "app": APP, "bundleVersion": "v1"})
        assert p1["allowed"] and len(p1["diffs"]) == len(v1_docs), p1
        assert not kube("-n", NS, "get", "cm/infra-cfg", "cm/ephemeral-cfg", "pdb/infra-pdb",
                        "--ignore-not-found", "-o", "name")

        # 2. Unapproved / ServiceAccount bundle_submit (especially with prune=True) MUST be rejected!
        sa_denied = sa_client.call("bundle_submit", {
            "target": TARGET, "bundleVersion": "v1", "previewDigest": p1["previewDigest"],
            "prune": True, "reason": "SA unapproved prune attempt", "evidenceRefs": ["ci/bundle-v1"],
        }, error=True)
        assert sa_denied["error"]["code"] in ("HUMAN_APPROVAL_REQUIRED", "APPROVAL_REQUIRED"), sa_denied

        # 3. OWNERSHIP_CONFLICT: bundle targeting DeliveryApplication-owned Service/shipping MUST be blocked.
        p3 = sa_client.call("bundle_plan", {"namespace": NS, "app": APP, "bundleVersion": "v3"})
        codes = {f["code"] for f in p3.get("findings", [])}
        assert not p3["allowed"] and "OWNERSHIP_CONFLICT" in codes, p3

        if not human_token:
            emit("bundle-p3-sa-verified", target=NAME, ssaPlanVerified=True,
                 saPruneRejected=True, ownershipConflictBlocked=True,
                 humanApplySkipped="no AGENTCD_HUMAN_TOKEN_FILE")
            return

        # 4. Copilot SA proposes v1; human consumes proposal and applies v1 via SSA.
        sa_client.call("approval_request", {
            "target": TARGET, "mode": "bundle", "bundleVersion": "v1",
            "previewDigest": p1["previewDigest"], "reason": "propose initial bundle v1",
            "evidenceRefs": ["ci/bundle-v1"],
        })
        prop1 = sa_client.call("approval_get", TARGET)["proposal"]

    human_env = env_with_token(human_token)
    with closing(Stdio("bundle,approval", env=human_env)) as human_client:
        applied = human_client.call("bundle_submit", {
            "target": TARGET, "bundleVersion": "v1", "previewDigest": p1["previewDigest"],
            "approvalDigest": prop1["approvalDigest"],
            "reason": "human-approved SSA apply v1", "evidenceRefs": ["ci/bundle-v1"],
        })
        completed_bundle(applied, "Applied")
        assert get("configmap", "infra-cfg", ns=NS)["data"] == {"tier": "v1", "extra": "v1-only"}
        ephemeral_uid = get("configmap", "ephemeral-cfg", ns=NS)["metadata"]["uid"]

        # Registration alone must never turn a new deployment into an undo.
        v2_plan = human_client.call("bundle_plan", {**TARGET, "bundleVersion": "v2"})
        denied = human_client.call("bundle_submit", {"target": TARGET, "bundleVersion": "v2",
            "previewDigest": v2_plan["previewDigest"], "reason": "unapproved update"}, error=True)
        assert denied["error"]["code"] == "APPROVAL_REQUIRED", denied
        denied = human_client.call("bundle_rollback", {"target": TARGET, "bundleVersion": "v2",
            "reason": "unreleased version"}, error=True)
        assert denied["error"]["code"] == "NO_PREVIOUS_VERSION", denied
        assert not kube("-n", NS, "get", "cm/only-v2", "--ignore-not-found", "-o", "name")
        assert get("configmap", "infra-cfg", ns=NS)["data"]["tier"] == "v1"

        # 5. Preview v2 (showing ephemeral-cfg in pruneList), obtain human approval, apply with prune=True.
        apply_obj(v2_docs[2])
        external_uid = get("configmap", "preexisting", ns=NS)["metadata"]["uid"]
        configure_health("0")
        p2 = human_client.call("bundle_plan", {"namespace": NS, "app": APP, "bundleVersion": "v2"})
        assert p2["allowed"], p2
        assert p2["waitReady"] and p2["timeoutSeconds"] == 30 and p2["healthChecks"][0]["name"] == "infra-pdb", p2
        pruned, = p2["pruneList"]
        assert pruned["name"] == "ephemeral-cfg" and pruned["uid"] == ephemeral_uid, p2
        assert any(f["code"] == "PROTECTED_RESOURCE" for f in p2["findings"]), p2
        with closing(Stdio("bundle,approval")) as sa_client:
            sa_client.call("approval_request", {
                "target": TARGET, "mode": "bundle", "bundleVersion": "v2",
                "previewDigest": p2["previewDigest"], "reason": "propose bundle v2 with manual prune",
                "evidenceRefs": ["ci/bundle-v2"],
            })
            prop2 = sa_client.call("approval_get", TARGET)["proposal"]
            # SA still cannot execute prune=True even with an existing proposal digest!
            sa_prune_err = sa_client.call("bundle_submit", {
                "target": TARGET, "bundleVersion": "v2", "previewDigest": p2["previewDigest"],
                "approvalDigest": prop2["approvalDigest"], "prune": True,
                "reason": "SA prune escalation attempt", "evidenceRefs": ["ci/bundle-v2"],
            }, error=True)
            assert sa_prune_err["error"]["code"] == "HUMAN_APPROVAL_REQUIRED", sa_prune_err

        upgrade = {
            "requestId": request_id("bundle-prune"),
            "target": TARGET, "bundleVersion": "v2", "previewDigest": p2["previewDigest"],
            "approvalDigest": prop2["approvalDigest"], "prune": True,
            "reason": "human-approved upgrade to v2 with manual prune", "evidenceRefs": ["ci/bundle-v2"],
        }
        upgraded = human_client.call("bundle_submit", upgrade)
        summary = completed_bundle(upgraded, "Applied")["summary"]
        assert summary["pruned"] == 1 and summary["ready"] == len(v2_docs), summary
        created_uid = get("configmap", "only-v2", ns=NS)["metadata"]["uid"]
        assert get("configmap", "infra-cfg", ns=NS)["data"] == {"tier": "v2"}
        wait_for("manual prune", lambda: kube("-n", NS, "get", "cm/ephemeral-cfg",
                                              "--ignore-not-found", "-o", "name"), lambda name: not name)
        assert get("persistentvolumeclaim", "protected-data", ns=NS)["metadata"]["uid"] == pvc_uid_before
        restart_service()
        replay = human_client.call("bundle_submit", upgrade)
        assert replay["replayed"] and replay["runId"] == upgraded["runId"], replay
        recreate = human_client.call("bundle_plan", {**TARGET, "bundleVersion": "v1"})
        assert recreate["allowed"] and any(d["op"] == "create" and d["name"] == "ephemeral-cfg"
                                           for d in recreate["diffs"]), recreate

        # The protected PVC is deliberately unbound on this test cluster.
        configure_health()
        # Startup maintenance has run with the old object absent. Its name is
        # now reused by an unrelated writer, who must not be enrolled by undo.
        kube("-n", NS, "create", "configmap", "ephemeral-cfg", "--from-literal=unrelated=kept")
        foreign = get("cm", "ephemeral-cfg", ns=NS)
        assert foreign["metadata"]["uid"] != ephemeral_uid
        blocked = human_client.call("bundle_plan", {**TARGET, "bundleVersion": "v1", "mode": "rollback"})
        assert not blocked["allowed"] and any(f["code"] == "OWNERSHIP_CONFLICT" for f in blocked["findings"]), blocked
        denied = human_client.call("bundle_rollback", {"target": TARGET, "reason": "verify historical UID"}, error=True)
        assert denied["error"]["code"] == "OWNERSHIP_CONFLICT", denied
        assert get("cm", "ephemeral-cfg", ns=NS) == foreign
        assert get("cm", "infra-cfg", ns=NS)["data"] == {"tier": "v2"}
        kube("-n", NS, "delete", "configmap", "ephemeral-cfg")
        # A real rolling update changes the Deployment controller's revision.
        # That change must not invalidate a later cleanup of this Deployment.
        original = get("deployment", "revision-probe", NS)["metadata"]
        v2_docs[-1]["spec"]["template"]["metadata"]["labels"]["stage"] = "next"
        d4 = push_oci_yaml_bundle(repo, "v4", v2_docs)
        with closing(Stdio("bundle,approval")) as sa_client:
            sa_client.call("bundle_register", {"target": TARGET, "bundleVersion": "v4", "bundleDigest": d4})
            p4 = sa_client.call("bundle_plan", {**TARGET, "bundleVersion": "v4"})
            assert p4["allowed"], p4
            sa_client.call("approval_request", {"target": TARGET, "mode": "bundle", "bundleVersion": "v4",
                "previewDigest": p4["previewDigest"], "reason": "update the Pod label", "evidenceRefs": ["ci/v4"]})
            prop4 = sa_client.call("approval_get", TARGET)["proposal"]
        update = human_client.call("bundle_submit", {"target": TARGET, "bundleVersion": "v4",
            "previewDigest": p4["previewDigest"], "approvalDigest": prop4["approvalDigest"], "reason": "apply approved label"})
        completed_bundle(update, "Applied")
        kube("-n", NS, "rollout", "status", "deployment/revision-probe", "--timeout=90s", timeout=100)
        live = get("deployment", "revision-probe", NS)["metadata"]
        revision = "deployment.kubernetes.io/revision"
        assert live["uid"] == original["uid"] and live["annotations"][revision] != original["annotations"][revision]
        back = human_client.call("bundle_plan", {**TARGET, "bundleVersion": "v1", "mode": "rollback"})
        assert back["allowed"] and back["mode"] == "rollback", back
        expected = {"only-v2": created_uid, "revision-probe": live["uid"]}
        assert {d["name"]: d["uid"] for d in back["pruneList"]} == expected, back
        assert any(f["code"] == "PRUNE_SKIPPED" and "preexisting" in f["message"] for f in back["findings"]), back
        with closing(Stdio("bundle,approval")) as sa_client:
            sa_client.call("approval_request", {
                "target": TARGET, "mode": "bundleRollback", "bundleVersion": "v1",
                "previewDigest": back["previewDigest"], "reason": "restore v1 and remove only-v2",
                "evidenceRefs": ["ci/revert-to-v1"],
            })
            proposal = sa_client.call("approval_get", TARGET)["proposal"]
            rollback = {"target": TARGET, "bundleVersion": "v1", "reason": "restore v1 and remove only-v2",
                        "prune": True, "previewDigest": back["previewDigest"], "approvalDigest": proposal["approvalDigest"]}
            denied = sa_client.call("bundle_rollback", rollback, error=True)
            assert denied["error"]["code"] == "HUMAN_APPROVAL_REQUIRED", denied
        owner = {"apiVersion": "v1", "kind": "ConfigMap", "name": "preexisting", "uid": external_uid, "controller": True}
        kube("-n", NS, "patch", "cm/only-v2", "--type=merge", "-p", json.dumps({"metadata": {"ownerReferences": [owner]}}))
        blocked = human_client.call("bundle_plan", {**TARGET, "bundleVersion": "v1", "mode": "rollback"})
        assert not blocked["allowed"] and any(f["code"] == "OWNERSHIP_CONFLICT" for f in blocked["findings"]), blocked
        rejected = human_client.call("bundle_rollback", rollback, error=True)
        assert rejected["error"]["code"] in ("PREVIEW_STALE", "OWNERSHIP_CONFLICT"), rejected
        assert get("cm", "only-v2", NS)["metadata"]["uid"] == created_uid
        assert get("deployment", "revision-probe", NS)["metadata"]["uid"] == live["uid"]
        kube("-n", NS, "patch", "cm/only-v2", "--type=merge", "-p", '{"metadata":{"ownerReferences":null}}')
        rolled_back = human_client.call("bundle_rollback", rollback)
        assert completed_bundle(rolled_back, "Restored")["summary"]["pruned"] == 2
        wait_for("rollback cleanup", lambda: kube("-n", NS, "get", "cm/only-v2", "deploy/revision-probe", "--ignore-not-found", "-o", "name"),
                 lambda name: not name)
        emit("bundle-revision-and-owner", ownerChangeBlocked=True, revision=live["annotations"][revision], pruned=2)
        assert get("configmap", "preexisting", ns=NS)["metadata"]["uid"] == external_uid
        assert get("configmap", "infra-cfg", ns=NS)["data"] == {"tier": "v1", "extra": "v1-only"}
        restored = get("configmap", "ephemeral-cfg", ns=NS)
        assert restored["metadata"]["uid"] != ephemeral_uid and restored["data"]["keep"] == "yes"
        state = human_client.call("bundle_inspect", {**TARGET, "view": "summary"})["state"]
        assert state["stable"]["version"] == "v1" and state["previous"]["version"] == "v4", state
        denied = human_client.call("release_rollback", {"target": TARGET, "sourceRunId": upgraded["runId"],
            "reason": "outdated bundle source"}, error=True)
        assert denied["error"]["code"] == "BUNDLE_ROLLBACK_REQUIRED", denied
        emit("bundle-rollback-guards", unpromotedRejected=True, staleSourceRejected=True,
             replacementPreserved=True, approvedRecreation=True)
        assert get("persistentvolumeclaim", "protected-data", ns=NS)["metadata"]["uid"] == pvc_uid_before

        # Repair an out-of-band deletion, then verify the next inspection can
        # use the new UID without reporting another ownership conflict.
        kube("-n", NS, "delete", "cm/ephemeral-cfg")
        repair = human_client.call("bundle_repair", {"target": TARGET, "mode": "preview"})
        assert repair["allowed"] and any(d["name"] == "ephemeral-cfg" and d["op"] == "create"
                                         for d in repair["diffs"]), repair
        with closing(Stdio("bundle,approval")) as sa_client:
            denied = sa_client.call("bundle_repair", {"target": TARGET, "mode": "apply",
                "previewDigest": repair["previewDigest"], "reason": "human gate must be enforced"}, error=True)
            assert denied["error"]["code"] == "HUMAN_APPROVAL_REQUIRED", denied
            sa_client.call("approval_request", {
                "target": TARGET, "mode": "bundleRepair", "previewDigest": repair["previewDigest"],
                "reason": "restore missing ConfigMap", "evidenceRefs": ["drift/ephemeral-cfg"],
            })
            proposal = sa_client.call("approval_get", TARGET)["proposal"]
        repaired = human_client.call("bundle_repair", {
            "target": TARGET, "mode": "apply", "previewDigest": repair["previewDigest"],
            "approvalDigest": proposal["approvalDigest"], "reason": "restore missing ConfigMap",
        })
        completed_bundle(repaired, "Repaired")
        live = get("configmap", "ephemeral-cfg", ns=NS)
        assert live["metadata"]["uid"] != restored["metadata"]["uid"] and live["data"] == restored["data"]
        after = human_client.call("bundle_repair", {"target": TARGET, "mode": "preview"})
        assert after["allowed"] and all(d["op"] == "unchanged" for d in after["diffs"]), after

        # A non-converging PDB must block both promotion and removal of the old ConfigMap.
        configure_health("999", timeout=5)
        with closing(Stdio("bundle,approval")) as sa_client:
            pending = sa_client.call("bundle_plan", {**TARGET, "bundleVersion": "v2"})
            assert pending["allowed"] and pending["timeoutSeconds"] == 5, pending
            sa_client.call("approval_request", {
                "target": TARGET, "mode": "bundle", "bundleVersion": "v2", "previewDigest": pending["previewDigest"],
                "reason": "exercise readiness deadline", "evidenceRefs": ["ci/timeout"],
            })
            proposal = sa_client.call("approval_get", TARGET)["proposal"]
        timeout_run = human_client.call("bundle_submit", {
            "target": TARGET, "bundleVersion": "v2", "prune": True, "previewDigest": pending["previewDigest"],
            "reason": "exercise readiness deadline", "approvalDigest": proposal["approvalDigest"],
        })
        paused = wait(timeout_run["runId"], state="Paused")
        failed = paused["run"]["steps"][-1]
        assert failed["code"] == "TIMEOUT" and "infra-pdb" in failed["result"]["pending"], failed
        stable = human_client.call("bundle_inspect", {**TARGET, "view": "summary"})["state"]["stable"]
        assert stable["version"] == "v1" and get("configmap", "ephemeral-cfg", ns=NS)["metadata"]["uid"] == live["metadata"]["uid"]
        human_client.call("run_control", {"runId": timeout_run["runId"], **versions(paused), "control": "cancel"})
        wait(timeout_run["runId"], state="Cancelled")

    emit("bundle-p3-verified", target=NAME, ssaApplied=True, humanGatedPrune=True,
         pruneReplayAfterRestart=True, recreatePreview=True, rolledBack=True,
         missingObjectRepaired=True, pvcProtected=True, ownershipConflictBlocked=True,
         healthChecked=True, timeoutBlockedPromotionAndPrune=True, rollbackCleanup=True, preexistingRetained=True)


def exercise_agent_repair(repo, subject):
    """The agent acts only on one autonomous, ConfigMap-only target. Patrol itself never writes."""
    app = AUTO["app"]
    name = "low-risk-settings"
    doc = {"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": name, "namespace": NS},
           "data": {"level": "normal"}}
    apply_obj({
        "apiVersion": "agentcd.io/v1alpha1", "kind": "ManifestBundle",
        "metadata": {"name": f"{NS}.{app}", "namespace": "agentcd"},
        "spec": {"target": AUTO, "source": {"repository": repo, "tagPattern": "v[0-9]+"},
                 "scope": {"namespaces": [NS], "allowedGVKs": [{"group": "", "version": "v1", "kind": "ConfigMap"}]},
                 "prunePolicy": "never", "approval": {"mode": "autonomous"}, "waitReady": True,
                 "patrol": {"mode": "notify", "intervalSeconds": 5}},
    })
    apply_obj({
        "apiVersion": "agentcd.io/v1alpha1", "kind": "ReleasePolicy",
        "metadata": {"name": f"{NS}-{app}", "namespace": "agentcd"},
        "spec": {"rules": [{"subjects": [subject], "namespaces": [NS], "apps": [app],
                             "actions": ["read", "subscribe", "bundlePlan", "bundleRegister", "bundleApply", "bundleRepair"],
                             "resources": {"ManifestBundle": [app]}, "images": [repo + "@sha256:*"]}]},
    })
    pin = push_oci_yaml_bundle(repo, "v4", [doc])
    with closing(Stdio("bundle")) as agent:
        agent.call("bundle_register", {"target": AUTO, "bundleVersion": "v4", "bundleDigest": pin})
        preview = agent.call("bundle_plan", {**AUTO, "bundleVersion": "v4"})
        seed = agent.call("bundle_submit", {"target": AUTO, "bundleVersion": "v4", "previewDigest": preview["previewDigest"]})
        completed_bundle(seed, "Applied")
        uid = get("configmap", name, ns=NS)["metadata"]["uid"]
        for cycle in (1, 2):
            kube("-n", NS, "patch", "configmap", name, "--type=merge", "-p", json.dumps({"data": {"level": f"drift-{cycle}"}}))
            page = wait_for("bundle drift notification", lambda: agent.call("agent_inbox", AUTO)["items"][0],
                            lambda p: any(e["type"] == "bundle.drift" and e["status"] == "Drifted" for e in p.get("events", [])),
                            interval=1)
            assert get("configmap", name, ns=NS)["data"]["level"] == f"drift-{cycle}"
            agent.call("inbox_ack", {"target": AUTO, "cursor": page["cursor"]})
            if cycle == 1:
                restart_service()
                with closing(Stdio("bundle")) as fresh:
                    for view in ("pending", "actionable"):
                        entry, = fresh.call("agent_inbox", {**AUTO, "view": view})["items"]
                        work, = entry["pending"]
                        assert work["type"] == "drift" and work["digest"], work
                        if view == "actionable":
                            assert (work["tool"], work["action"]) == ("bundle_repair", "preview"), work
            spec = agent.call("bundle_inspect", {**AUTO, "view": "summary"})["bundle"]
            assert spec["approval"]["mode"] == "autonomous" and spec["prunePolicy"] == "never", spec
            plan = agent.call("bundle_repair", {"target": AUTO, "mode": "preview"})
            change, = plan["diffs"]
            assert plan["allowed"] and not plan.get("pruneList") and plan["bundleDigest"] == pin.split("@")[1], plan
            assert change["gvk"]["kind"] == "ConfigMap" and change["op"] == "update" and change["uid"] == uid
            receipt = agent.call("bundle_repair", {"target": AUTO, "mode": "apply", "previewDigest": plan["previewDigest"],
                                                  "reason": f"restore reviewed settings, cycle {cycle}"})
            completed_bundle(receipt, "Repaired")
            verified = agent.call("bundle_repair", {"target": AUTO, "mode": "preview"})
            assert verified["allowed"] and verified["diffs"][0]["op"] == "unchanged", verified
            assert get("configmap", name, ns=NS)["data"] == doc["data"]
            wait_for("patrol resolved the recorded drift",
                     lambda: agent.call("agent_inbox", {**AUTO, "view": "pending"})["items"],
                     lambda items: not items, interval=1)
    emit("bundle-agent-repair", cycles=2, eventTriggered=True, resumeAfterAck=True,
         unchangedUID=True, policy="autonomous", prune=False)


def exercise_rendered_delivery(repo, helm):
    """Render outside AgentCD. Only the reviewed OCI contents enter the release."""
    assert Path(helm).is_absolute() and Path(helm).is_file()
    with tempfile.TemporaryDirectory() as work:
        chart = Path(work) / "chart"
        (chart / "templates").mkdir(parents=True)
        (chart / "Chart.yaml").write_text("apiVersion: v2\nname: settings\nversion: 1.0.0\n")
        (chart / "templates" / "settings.yaml").write_text(
            "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: {{ .Release.Name }}-settings\n"
            "data:\n  level: {{ .Values.level | quote }}\n")
        rendered = command(helm, "template", "low-risk", str(chart), "--set-string", "level=reviewed").stdout
        overlay = Path(work) / "overlay"
        overlay.mkdir()
        (overlay / "base.yaml").write_text(rendered)
        (overlay / "kustomization.yaml").write_text(
            f"resources: [base.yaml]\nnamespace: {NS}\ncommonAnnotations:\n  delivery.example/stage: tested\n")
        output = kube("kustomize", str(overlay))
        doc = json.loads(kube("create", "--dry-run=client", "-f", "-", "-o", "json", data=output))
    name = "low-risk-settings"
    assert doc["metadata"]["name"] == name and doc["metadata"]["namespace"] == NS
    uid = get("configmap", name, ns=NS)["metadata"]["uid"]
    pin = push_oci_yaml_bundle(repo, "v5", [doc])
    with closing(Stdio("bundle")) as agent:
        agent.call("bundle_register", {"target": AUTO, "bundleVersion": "v5", "bundleDigest": pin})
        p = agent.call("bundle_plan", {**AUTO, "bundleVersion": "v5"})
        assert p["allowed"] and p["diffs"][0]["uid"] == uid and p["diffs"][0]["op"] == "update", p
        completed_bundle(agent.call("bundle_submit", {"target": AUTO, "bundleVersion": "v5",
                         "previewDigest": p["previewDigest"]}), "Applied")
    live = get("configmap", name, ns=NS)
    assert live["metadata"]["uid"] == uid and live["data"] == {"level": "reviewed"}, live
    assert live["metadata"]["annotations"]["delivery.example/stage"] == "tested"
    emit("bundle-rendered", helm=True, kustomize=True, oci=True, sameUID=True, version="v5")


def exercise_replaced_object():
    name = "low-risk-settings"
    original = get("cm", name, ns=NS)
    with closing(Stdio("bundle")) as agent:
        drain_events(agent.call, AUTO)
        kube("-n", NS, "patch", "cm", name, "--type=merge", "-p", '{"data":{"level":"third-drift"}}')

        def drift():
            page, = agent.call("agent_inbox", AUTO)["items"]
            return [e for e in page.get("events", []) if e["type"] == "bundle.drift"]

        wait_for("config drift", drift, lambda events: events and events[-1]["status"] == "Drifted", interval=1)
        drain_events(agent.call, AUTO)
        kube("-n", NS, "delete", "cm", name, "--wait")
        apply_obj({"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": name, "namespace": NS},
                   "data": original["data"]})
        new = get("cm", name, ns=NS)["metadata"]
        assert new["uid"] != original["metadata"]["uid"]
        events = wait_for("ownership conflict", drift, lambda es: es and es[-1].get("code") == "RESOURCE_DRIFT", interval=1)
        assert all(e["status"] == "Drifted" for e in events), events
        blocked = agent.call("bundle_repair", {"target": AUTO, "mode": "preview"})
        assert not blocked["allowed"] and any(f["code"] == "RESOURCE_DRIFT" for f in blocked["findings"]), blocked
        assert get("cm", name, ns=NS)["metadata"]["resourceVersion"] == new["resourceVersion"]
        emit("bundle-uid-replaced", sameData=True, openIncident=True, repairBlocked=True, replacementUnchanged=True)


def cleanup():
    kube("-n", "agentcd", "delete", "--ignore-not-found",
         f"manifestbundle/{NS}.{APP}", f"releasepolicy/{NS}-{APP}",
         f"manifestbundle/{NS}.{AUTO['app']}", f"releasepolicy/{NS}-{AUTO['app']}")
    kube("delete", "--ignore-not-found", f"namespace/{NS}", "--wait=false")


def main():
    guard()
    refresh_request_tag()
    sa_subject = cli("identity", "get")["subject"]
    human_token = os.environ.get("AGENTCD_HUMAN_TOKEN_FILE", "")
    human_subject = ""
    if human_token:
        human_subject = cli("identity", "get", env=env_with_token(human_token))["subject"]
    with tempfile.TemporaryDirectory() as tmp:
        folder = Path(tmp)
        if os.environ.get("AGENTCD_REGISTRY_BIN"):
            cluster = disposable()
            # A declaration alone does not claim a Service. Establish ownership
            # through an actual DeliveryApplication release before the conflict.
            with closing(Stdio()) as client:
                promote(client, "shipping", "v1")
            host = bridge()
            with registry(folder, host) as repo:
                verify_crd_red_lines(repo)
                secret("agentcd-registry", {"sources.json": json.dumps({"sources": [
                    {"target": target, "repository": repo, "verifyOnly": True, "plainHTTP": True}
                    for target in (TARGET, AUTO)]})})
                old = leader()
                command("bash", "deploy/install.sh", timeout=210, env={
                    **os.environ, "AGENTCD_CLUSTER_ID": cluster, "AGENTCD_IMAGE": os.environ["IMAGE"],
                    "AGENTCD_REGISTRY": "1",
                })
                await_replacement(old)
                refresh_request_tag()
                try:
                    setup_bundle_fixture(repo, sa_subject, human_subject)
                    exercise_bundle_lifecycle(repo, human_token)
                    exercise_agent_repair(repo, sa_subject)
                    if helm := os.environ.get("AGENTCD_HELM_BIN"):
                        exercise_rendered_delivery(repo, helm)
                    exercise_replaced_object()
                finally:
                    cleanup()
        else:
            repo = os.environ.get("AGENTCD_BUNDLE_REPO", "registry.example.org/platform/bundle-e2e")
            verify_crd_red_lines(repo)
            emit("bundle-crd-only", note="Set AGENTCD_REGISTRY_BIN for full live OCI SSA push/apply verification")


if __name__ == "__main__":
    main()
