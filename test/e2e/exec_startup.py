"""Reviewed exec startup probes on a real Kubernetes cluster, optionally upgrading from v1.1.4."""
from contextlib import closing, contextmanager
import json
import os
from pathlib import Path
import re
import sys

from disaster import KINDS, disposable
from harness import Stdio, cli, command, emit, get, http, kube, request_id, run, versions, wait, wait_for
from lifecycle import api, approve, gate, plan, target
from platform_acceptance import APP, originals, patch
from rebaseline import serve, verify_binary
from reconcile_template import (ARTIFACT, PATH, POLICY, SHARED, adopt_pair, allow_secret, authorize,
                                check_logs, check_public, confirm, live, reject_stale, rollout, telemetry, upgrade)

# Both orders succeed. Only comparing the exact argument vector can distinguish them.
PRIVATE = ("/bin/busybox", "probe-marker-left", "probe-marker-right")
EXEC = {"exec": {"command": [PRIVATE[0], "test", "-x", "/proc/1/exe", "-a", PRIVATE[1], "!=", PRIVATE[2]]},
        "periodSeconds": 2, "failureThreshold": 5, "terminationGracePeriodSeconds": 2}
REORDERED = {**EXEC, "exec": {"command": [*EXEC["exec"]["command"][:-3], PRIVATE[2], "!=", PRIVATE[1]]}}


def digest(probe):
    # Calculate from the reviewed fixture before contacting the cluster.
    result = command("agentctl", "exec-probe-digest", "-f", "-", data=json.dumps(probe),
                     env={k: v for k, v in os.environ.items() if not k.startswith("AGENTCD_")})
    check_public(PRIVATE, result.stdout, result.stderr)
    value = result.stdout.strip()
    assert re.fullmatch("sha256:[a-f0-9]{64}", value)
    return {"execStartupProbe": {"digest": value}}


def reject_invalid_policy(declaration):
    app = get("deliveryapplication", "shop." + APP)
    for invalid in ({**declaration, "startupProbe": POLICY["startupProbe"]},
                    {"execStartupProbe": {"digest": "sha256:" + "A" * 64}},
                    {"execStartupProbe": {}}):
        app["spec"]["templateReconciliation"] = invalid
        result = command("kubectl", "replace", "--dry-run=server", "-f", "-", data=json.dumps(app), fail=False)
        assert result.returncode and "templateReconciliation" in result.stderr


def conflict(args):
    error = http(PATH, args, status=409)
    check_public(PRIVATE, error)
    assert error["error"]["code"] == "TEMPLATE_CONFLICT"


@contextmanager
def divergent_pod(folder):
    # A Pod's probe is immutable. Let the existing ReplicaSet adopt a ready Pod
    # with a different probe and retain it when balancing replicas. This models
    # an admission change without installing a cluster-wide admission webhook.
    app_label = "app.kubernetes.io/name"
    rs, = [r for r in get("replicasets", ns="shop")["items"] if r["spec"]["replicas"]
           and r["spec"]["template"]["metadata"]["labels"].get(app_label) == "original-" + APP]
    template = rs["spec"]["template"]
    name = "exec-probe-divergent"
    labels = {**template["metadata"]["labels"], app_label: name}
    template["spec"]["containers"][0]["startupProbe"] = REORDERED
    pod = {"apiVersion": "v1", "kind": "Pod", "spec": template["spec"],
           "metadata": {"name": name, "namespace": "shop", "labels": labels,
                        "annotations": {"controller.kubernetes.io/pod-deletion-cost": "10000"}}}
    kube("create", "-f", "-", data=json.dumps(pod))
    try:
        kube("-n", "shop", "wait", "--for=condition=Ready", "pod/" + name, "--timeout=45s")
        kube("-n", "shop", "label", "pod", name, app_label + "=original-" + APP, "--overwrite")
        verify_binary(folder, "v1")
        adopted = get("pod", name, "shop")["metadata"]
        assert adopted["ownerReferences"][0]["uid"] == rs["metadata"]["uid"]
        assert adopted["uid"] in originals(APP)[1]
        yield
    finally:
        kube("-n", "shop", "delete", "pod", name, "--ignore-not-found")
    verify_binary(folder, "v1")


def reject_mismatch(folder, args, before, declaration):
    snapshot = originals()
    for other in (digest(REORDERED), digest({**EXEC, "timeoutSeconds": 3}),
                  digest({**EXEC, "terminationGracePeriodSeconds": 1}),
                  {"execStartupProbe": None, "startupProbe": POLICY["startupProbe"]}):
        patch("deliveryapplication", "shop." + APP, {"templateReconciliation": other})
        conflict(args)
    patch("deliveryapplication", "shop." + APP, {"templateReconciliation": {**declaration, "startupProbe": None}})
    assert originals() == snapshot and live(APP)["state"] == before
    with divergent_pod(folder):
        conflict(args)
    assert http(PATH, args)["allowed"]
    emit("exec-backend", differentProbeOnOneOfTwoReadyPodsRejected=True, restored=True)
    emit("exec-digest", reorderedArgumentsRejected=True, changedTimingRejected=True, httpPolicyRejected=True,
         malformedAndMixedDeclarationsRejected=True)


def release(client, node, url, declaration):
    before = originals()
    patch("deliveryapplication", "shop." + APP, {"approval": None, "templateReconciliation": None})
    assert live(APP)["stableVerified"]
    assert not http(api(APP, "?view=permissions"))["canPlan"]
    assert http(api(APP, "/plan?releaseVersion=v3"), status=409)["error"]["code"] == "APPROVAL_REQUIRED"
    patch("deliveryapplication", "shop." + APP, {"approval": {"mode": "independent"}})
    preview = plan(APP, "v3")
    assert preview["allowed"] and preview["release"]["candidate"]["template"]["policy"] == declaration
    check_public(PRIVATE, preview)
    args = {"target": target(APP), "releaseVersion": "v3", "previewDigest": preview["previewDigest"]}
    assert client.call("release_submit", args, error=True)["error"]["code"] == "APPROVAL_REQUIRED"
    assert originals() == before
    proposal = client.call("approval_request", {**args, "mode": "release", "reason": "Reviewed the probe on v3",
                                               "evidenceRefs": [declaration["execStartupProbe"]["digest"]]})
    reviewed = run(proposal["runId"])["run"]["approval"]
    assert reviewed["scope"] == "release" and reviewed["previewDigest"] == args["previewDigest"]
    assert reviewed["execStartupProbeDigest"] == declaration["execStartupProbe"]["digest"]
    assert reviewed["image"] == preview["release"]["candidate"]["image"]
    backup = os.environ["AGENTCD_BACKUP_FILE"]
    vote = {"target": target(APP), "mode": "approve", "approvalDigest": reviewed["approvalDigest"],
            "reason": "Verified probe compatibility with the new image"}
    http("approvals/reviews", vote, request_id(), token=backup)
    rid = client.call("release_submit", {**args, "approvalDigest": reviewed["approvalDigest"]})["runId"]
    waiting = gate(rid)
    wait_for("v3 traffic", lambda: serve(node, url), lambda v: v == "v3")
    candidate = get("deployment", APP + "-green", "shop")["spec"]["template"]["spec"]["containers"][0]
    assert digest(candidate["startupProbe"]) == declaration
    review, = waiting["reviews"]
    decision = {**versions(waiting), "mode": "approve", "stepId": review["stepId"], "iteration": review["iteration"],
                "approvalDigest": review["approvalDigest"], "reason": "Validated candidate traffic and probe",
                "evidenceRefs": ["fixture/exec/" + rid]}
    cli("run", "review", rid, body=decision, env={**os.environ, "AGENTCD_TOKEN_FILE": backup})
    approve(client, waiting)
    promoted = wait(rid, "Completed", seconds=120)
    assert promoted["run"]["release"]["result"] == "Promoted" and live(APP)["stableVerified"]
    undo = client.call("release_rollback", {"target": target(APP), "sourceRunId": rid})
    restored = wait(undo["runId"], "Completed", seconds=120)
    assert restored["run"]["release"]["result"] == "Restored"
    wait_for("v1 restored", lambda: serve(node, url), lambda v: v == "v1")
    assert originals() == before and live(APP)["stableVerified"]
    history = client.call("release_history", target(APP))["items"]
    assert [h["result"] for h in history] == ["Restored", "Promoted", "TemplateReconciled", "Adopted"]
    check_public(PRIVATE, reviewed, waiting, promoted, restored, history)
    emit("exec-release", unreviewedInheritanceBlocked=True, releaseAndGateApproved=True, promoted="v3",
         restored="v1", originalPodUIDsPreserved=True, history=[h["result"] for h in history])


def main(folder, loader, next_image):
    declaration = digest(EXEC)
    cluster = disposable()
    node = cluster + "-control-plane"
    secret_uid = telemetry()
    states = adopt_pair(folder, loader, next_image)
    app = rollout(folder, APP, "v1", EXEC, False)
    shared = rollout(folder, SHARED, "v2", EXEC, True)
    upgrade(cluster, states)
    reject_invalid_policy(declaration)
    assert http(ARTIFACT, shared, status=409)["error"]["code"] == "REBASELINE_CONFLICT"
    with closing(Stdio("onboarding,approval,governance")) as client:
        authorize(APP, app, declaration)
        reject_mismatch(folder, app, states[APP], declaration)
        url = confirm(client, node, APP, app, states[APP], None, declaration, PRIVATE)
        combined = {**declaration, "telemetry": POLICY["telemetry"]}
        authorize(SHARED, shared, combined)
        conflict(shared)  # Kubernetes Secret GET is still absent.
        allow_secret()
        patch("deliveryapplication", "shop." + SHARED, {"templateReconciliation": {"execStartupProbe": None}})
        conflict(shared)  # Mount-only evidence cannot cover a newly added probe.
        patch("deliveryapplication", "shop." + SHARED, {"templateReconciliation": combined})
        reject_stale(client, shared, states[SHARED])
        confirm(client, node, SHARED, shared, states[SHARED], secret_uid, combined, PRIVATE)
        assert http(api(SHARED, "/plan?releaseVersion=v3"), status=409)["error"]["code"] == "EXTERNAL_PIN_REQUIRED"
        release(client, node, url, declaration)
        with divergent_pod(folder):
            report = client.call("app_repair", {"target": target(APP), "mode": "preview"})
            assert report["status"] == "Drifted" and not live(APP)["stableVerified"]
            assert any(d["field"] == "runningTemplate" for d in report["differences"])
            assert "observedVersion" not in report and all("version" not in pod for pod in report["running"])
            check_public(PRIVATE, report)
        assert live(APP)["stableVerified"]
        emit("exec-pod-patrol", unverifiedVersionWithheld=True, restored=True)
        patch("deliveryapplication", "shop." + SHARED, {"templateReconciliation": None})
        assert live(SHARED)["stableVerified"]
        rollout(folder, SHARED, "v2", REORDERED, True)
        report = client.call("app_repair", {"target": target(SHARED), "mode": "preview"})
        assert report["status"] == "Drifted" and not live(SHARED)["stableVerified"]
        check_public(PRIVATE, report)
        emit("exec-patrol", sharedPinBoundaryPreserved=True, changedProbeAfterDeclarationRemovalRejected=True)
    for kind in KINDS:
        check_public(PRIVATE, get(kind))
    check_logs(PRIVATE)
    denied = command("kubectl", "auth", "can-i", "create", "pods", "--subresource=exec", "-n", "shop",
                     "--as=system:serviceaccount:agentcd:agentcd", fail=False)
    assert denied.returncode == 1 and denied.stdout.strip() == "no"
    emit("exec-privacy", managementRecordsChecked=True, controllerLogsChecked=True, podExecPermission=False)


if __name__ == "__main__":
    main(Path(sys.argv[1]), sys.argv[2], sys.argv[3])
