"""Real-cluster Kind E2E suite for P3 ManifestBundle (Track B).

Verifies:
- CRD / policy red-lines: rejects "*" wildcard GVKs and plaintext v1/Secret
  (matching metadata.name == namespace.app so CEL tests the exact GVK rule).
- MCP `--roles bundle` advertises the 8 bundle_* tools when authorized.
- Immutable OCI manifest bundle register -> SSA dryRun=All plan -> human-gated
  proposal/apply (including manual prune requiring explicit preview + human approval)
  -> reverse SSA rollback.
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

from harness import Stdio, cli, command, emit, get, guard, kube, refresh_request_tag, wait_for
from platform_receivers import bridge, registry, secret
from leadership import await_replacement, leader

NS = "bundle-e2e"
APP = "infra"
TARGET = {"namespace": NS, "app": APP}
NAME = f"{NS}/{APP}"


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
    # Create a live PVC in NS that MUST survive every bundle apply/prune/rollback!
    apply_obj({
        "apiVersion": "v1", "kind": "PersistentVolumeClaim",
        "metadata": {"name": "protected-data", "namespace": NS},
        "spec": {"accessModes": ["ReadWriteOnce"], "resources": {"requests": {"storage": "16Mi"}}},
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
                    {"group": "", "version": "v1", "kind": "ConfigMap"},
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
                "read", "subscribe", "propose", "approve", "bundlePlan", "bundleRegister",
                "bundleApply", "bundleAdopt", "bundleRepair", "bundleRollback",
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


def exercise_bundle_lifecycle(repo, human_token):
    pvc_uid_before = get("persistentvolumeclaim", "protected-data", ns=NS)["metadata"]["uid"]

    v1_docs = [
        {"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": "infra-cfg", "namespace": NS}, "data": {"tier": "v1"}},
        {"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": "ephemeral-cfg", "namespace": NS}, "data": {"keep": "yes"}},
        {"apiVersion": "policy/v1", "kind": "PodDisruptionBudget", "metadata": {"name": "infra-pdb", "namespace": NS},
         "spec": {"minAvailable": 1, "selector": {"matchLabels": {"app": "infra"}}}},
    ]
    v2_docs = [
        {"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": "infra-cfg", "namespace": NS}, "data": {"tier": "v2"}},
        {"apiVersion": "policy/v1", "kind": "PodDisruptionBudget", "metadata": {"name": "infra-pdb", "namespace": NS},
         "spec": {"minAvailable": 1, "selector": {"matchLabels": {"app": "infra"}}}},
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
        assert p1["allowed"] and len(p1["diffs"]) == 3, p1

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
        human_client.call("bundle_submit", {
            "target": TARGET, "bundleVersion": "v1", "previewDigest": p1["previewDigest"],
            "approvalDigest": prop1["approvalDigest"],
            "reason": "human-approved SSA apply v1", "evidenceRefs": ["ci/bundle-v1"],
        })
        wait_for("infra-cfg v1", lambda: get("configmap", "infra-cfg", ns=NS),
                 lambda cm: cm["data"]["tier"] == "v1", seconds=45)

        # 5. Preview v2 (showing ephemeral-cfg in pruneList), obtain human approval, apply with prune=True.
        p2 = human_client.call("bundle_plan", {"namespace": NS, "app": APP, "bundleVersion": "v2"})
        assert p2["allowed"], p2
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

        human_client.call("bundle_submit", {
            "target": TARGET, "bundleVersion": "v2", "previewDigest": p2["previewDigest"],
            "approvalDigest": prop2["approvalDigest"], "prune": True,
            "reason": "human-approved upgrade to v2 with manual prune", "evidenceRefs": ["ci/bundle-v2"],
        })
        wait_for("infra-cfg v2", lambda: get("configmap", "infra-cfg", ns=NS),
                 lambda cm: cm["data"]["tier"] == "v2", seconds=45)
        assert get("persistentvolumeclaim", "protected-data", ns=NS)["metadata"]["uid"] == pvc_uid_before

        # 6. Human rollback restores v1 via reverse SSA and preserves protected PVC.
        human_client.call("bundle_rollback", {"target": TARGET, "reason": "human rollback to v1"})
        wait_for("infra-cfg rolled back to v1", lambda: get("configmap", "infra-cfg", ns=NS),
                 lambda cm: cm["data"]["tier"] == "v1", seconds=45)
        assert get("persistentvolumeclaim", "protected-data", ns=NS)["metadata"]["uid"] == pvc_uid_before

    emit("bundle-p3-verified", target=NAME, ssaApplied=True, humanGatedPrune=True,
         rolledBack=True, pvcProtected=True, ownershipConflictBlocked=True)


def cleanup():
    kube("-n", "agentcd", "delete", "--ignore-not-found",
         f"manifestbundle/{NS}.{APP}", f"releasepolicy/{NS}-{APP}")
    kube("delete", "--ignore-not-found", f"namespace/{NS}", "--wait=false")


def main():
    cluster = guard()
    refresh_request_tag()
    sa_subject = cli("identity", "get")["subject"]
    human_token = os.environ.get("AGENTCD_HUMAN_TOKEN_FILE", "")
    human_subject = ""
    if human_token:
        human_subject = cli("identity", "get", env=env_with_token(human_token))["subject"]
    with tempfile.TemporaryDirectory() as tmp:
        folder = Path(tmp)
        if os.environ.get("AGENTCD_REGISTRY_BIN"):
            host = bridge()
            with registry(folder, host) as repo:
                verify_crd_red_lines(repo)
                secret("agentcd-registry", {"sources.json": json.dumps({"sources": [
                    {"target": TARGET, "repository": repo, "verifyOnly": True, "plainHTTP": True}]})})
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
                finally:
                    cleanup()
        else:
            repo = os.environ.get("AGENTCD_BUNDLE_REPO", "registry.example.org/platform/bundle-e2e")
            verify_crd_red_lines(repo)
            emit("bundle-crd-only", note="Set AGENTCD_REGISTRY_BIN for full live OCI SSA push/apply verification")


if __name__ == "__main__":
    main()
