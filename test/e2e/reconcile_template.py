"""Real-cluster template reconciliation, optionally starting on AgentCD v1.1.3."""
from contextlib import closing
import hashlib
import json
import os
from pathlib import Path
import sys

from disaster import disposable
from harness import Stdio, cli, command, emit, get, http, kube, request_id, run, wait, wait_for
from leadership import await_replacement, leader, restart_service
from lifecycle import api, approve, gate, plan, submit, target
from platform_acceptance import APP, apply, originals, patch, validate
from rebaseline import PATH as ARTIFACT
from rebaseline import check_traffic, install, serve, setup, shared_loader, verify_binary

SHARED = "parcel"
EXEC = "freight"
EXEC_PROBE = {"exec": {"command": ["/bin/busybox", "test", "-x", "/artifact/orders"]}}
PATH = "apps/reconcile-template"
TOOL = "app_reconcile_template"
SECRET = "fixture-telemetry"
MOUNT = {"name": "telemetry", "mountPath": "/etc/telemetry", "readOnly": True}
PROBE = {"path": "/health", "port": 8080}
POLICY = {"startupProbe": PROBE,
          "telemetry": {"secretName": SECRET, "volumeName": MOUNT["name"], "mountPath": MOUNT["mountPath"]}}


def live(name):
    return http(api(name, "?view=live"))


def telemetry():
    # Empty, synthetic Secret. Grant only a named GET to the controller in shop.
    apply({"apiVersion": "v1", "kind": "Secret", "immutable": True,
           "metadata": {"name": SECRET, "namespace": "shop"}})
    return kube("-n", "shop", "get", "secret", SECRET, "-o", "jsonpath={.metadata.uid}")


def allow_secret():
    group = "rbac.authorization.k8s.io"
    meta = {"name": "template-telemetry", "namespace": "shop"}
    apply({"apiVersion": group + "/v1", "kind": "Role", "metadata": meta,
           "rules": [{"apiGroups": [""], "resources": ["secrets"], "resourceNames": [SECRET], "verbs": ["get"]}]})
    apply({"apiVersion": group + "/v1", "kind": "RoleBinding", "metadata": meta,
           "subjects": [{"kind": "ServiceAccount", "name": "agentcd", "namespace": "agentcd"}],
           "roleRef": {"kind": "Role", "name": meta["name"], "apiGroup": group}})


def adopt(name, folder):
    verify_binary(folder, "v1", app=name)
    env = os.environ.copy()
    if env.get("AGENTCD_OLD_ROOT"):
        env["PATH"] = env["AGENTCD_OLD_ROOT"] + "/bin:" + env["PATH"]
    args = ["app", "adopt", "shop/" + name, "--release-version", "v1"]
    info = cli(*args, "--mode", "preview", env=env)
    receipt = cli(*args, "--mode", "apply", "--preview-digest", info["previewDigest"],
                  "--reason", "Verified v1 on both backends", env=env)
    current = live(name)
    assert current["stableVerified"] and current["state"]["lastReleaseId"] == receipt["runId"]
    return current["state"]


def rollout(folder, name, version, probe, mount):
    # Replace the arrays in a merge patch so that every case starts with the
    # same original loader and only the requested additions.
    spec = get("deployment", name + "-blue", "shop")["spec"]["template"]["spec"]
    app, = spec["containers"]
    for container in [app, *spec.get("initContainers", [])]:
        pin, = container["env"]
        pin["value"] = version
    app.pop("startupProbe", None)
    if probe:
        app["startupProbe"] = EXEC_PROBE if name == EXEC else {"httpGet": PROBE}
    volumes = [v for v in spec.get("volumes", []) if v["name"] != MOUNT["name"]]
    mounts = [m for m in app.pop("volumeMounts", []) if m["name"] != MOUNT["name"]]
    if mount:
        volumes.append({"name": MOUNT["name"], "secret": {"secretName": SECRET}})
        mounts.append(MOUNT)
    if mounts:
        app["volumeMounts"] = mounts
    spec["volumes"] = volumes or None
    patch("deployment", name + "-blue", {"template": {"spec": spec}}, "shop")
    return {"target": target(name), "mode": "preview", "releaseVersion": version,
            "evidenceRefs": [verify_binary(folder, version, app=name)]}


def matrix(folder, loader, next_image):
    setup(folder, loader, next_image)
    host = get("pod", "artifacts", "shop")["status"]["podIP"]
    for name in (SHARED, EXEC):
        install(name, loader, next_image, shared_loader(loader, host, "v1", "v1"))
        patch("deliveryapplication", "shop." + name,
              {"rebaseline": {"versionEnv": "BINARY_VERSION", "initContainer": "fetch"}})
    states = {name: adopt(name, folder) for name in (APP, SHARED, EXEC)}
    previews = {}
    for name in (APP, SHARED):
        pins = rollout(folder, name, "v2", False, False)
        assert len(http(ARTIFACT, pins)["differences"]) == (2 if name == SHARED else 1)
        additions = [(True, False)]
        if name == SHARED:
            additions.extend([(False, True), (True, True)])
        for probe, mount in additions:
            args = rollout(folder, name, "v2", probe, mount)
            assert http(ARTIFACT, args, status=409)["error"]["code"] == "REBASELINE_CONFLICT"
            assert live(name)["state"] == states[name]
            previews[name] = args
    emit("template-artifact-boundary", appPin=True, sharedPins=True, appProbeRejected=True,
         sharedProbeRejected=True, sharedMountRejected=True, sharedBothRejected=True)
    # Keep the combined v2 rollout in place. The main-only app returns to its
    # original artifact with both safeguards added, exercising same-version use.
    previews[APP] = rollout(folder, APP, "v1", True, True)
    previews[EXEC] = rollout(folder, EXEC, "v2", True, True)
    assert http(ARTIFACT, previews[EXEC], status=409)["error"]["code"] == "REBASELINE_CONFLICT"
    return states, previews


def upgrade(cluster, states):
    if not os.environ.get("AGENTCD_OLD_ROOT"):
        return
    before = {name: originals(name) for name in states}
    old = get("deployment", "agentcd")
    assert old["spec"]["template"]["spec"]["containers"][0]["image"] == os.environ["AGENTCD_OLD_IMAGE"]
    previous = leader()
    command("bash", "deploy/install.sh", timeout=260,
            env={**os.environ, "AGENTCD_CLUSTER_ID": cluster, "AGENTCD_IMAGE": os.environ["IMAGE"]})
    assert await_replacement(previous) != previous
    new = get("deployment", "agentcd")
    assert new["metadata"]["uid"] == old["metadata"]["uid"]
    assert new["spec"]["template"]["spec"]["containers"][0]["image"] == os.environ["IMAGE"]
    for name in states:
        assert originals(name) == before[name] and live(name)["state"] == states[name]
        assert live(name)["stableIssue"] == "RESOURCE_DRIFT"
    emit("template-upgrade", source="v1.1.3", leaderChanged=True, controllerUIDPreserved=True,
         workloadAndServiceUnchanged=True, historyAndDriftRetained=True)


def authorize(name, args):
    patch("deliveryapplication", "shop." + name, {"templateReconciliation": POLICY,
                                                  "approval": {"mode": "independent"}})
    assert get("deliveryapplication", "shop." + name)["spec"]["templateReconciliation"] == POLICY
    # Ordinary artifact permission alone cannot accept a template change.
    assert http(PATH, args, status=403)["error"]["code"] == "FORBIDDEN"
    rule_name = "shop-" + name
    policy = get("releasepolicy", rule_name)["spec"]
    operator = policy["rules"][0]
    operator["actions"].append("reconcileTemplate")
    patch("releasepolicy", rule_name, policy)
    assert http(PATH, args, status=403)["error"]["code"] == "FORBIDDEN"
    operator["resources"]["Secret"] = [SECRET]
    operator["actions"].remove("rebaseline")
    patch("releasepolicy", rule_name, policy)
    if name != APP:
        assert http(PATH, args, status=403)["error"]["code"] == "FORBIDDEN"
        operator["actions"].append("rebaseline")
        patch("releasepolicy", rule_name, policy)


def separate_additions(folder, before):
    # Probe-only preview needs no Kubernetes Secret permission. Mount-only
    # preview requires a named GET even after the operator has both grants.
    for probe in (True, False):
        declaration = {"startupProbe": PROBE if probe else None,
                       "telemetry": None if probe else POLICY["telemetry"]}
        patch("deliveryapplication", "shop." + SHARED, {"templateReconciliation": declaration})
        args = rollout(folder, SHARED, "v2", probe, not probe)
        if not probe:
            assert http(PATH, args, status=409)["error"]["code"] == "TEMPLATE_CONFLICT"
            allow_secret()
        info = http(PATH, args)
        expected = "startupProbe" if probe else "telemetry"
        assert info["proposed"]["template"]["policy"] == {expected: POLICY[expected]}
        assert len(info["differences"]) == (3 if probe else 4) and live(SHARED)["state"] == before
    emit("template-separate", probeOnly=True, mountOnly=True, defaultSecretReadDenied=True)
    patch("deliveryapplication", "shop." + SHARED, {"templateReconciliation": POLICY})
    return rollout(folder, SHARED, "v2", True, True)


def review(client, info, preview):
    body = {**preview, "mode": "apply", "previewDigest": info["previewDigest"],
            "reason": "Verified startup, read-only telemetry and both running binaries"}
    proposal = client.call("approval_request", {**body, "mode": "reconcileTemplate"})
    reviewed = run(proposal["runId"])["run"]["approval"]
    assert reviewed["scope"] == "reconcileTemplate" and reviewed["templateReconciliation"] == info
    assert len(reviewed["changes"]) == len(info["differences"])
    body["approvalDigest"] = reviewed["approvalDigest"]
    vote = {"target": body["target"], "mode": "approve", "approvalDigest": body["approvalDigest"],
            "reason": "Compared the exact template changes and the immutable evidence"}
    assert http("approvals/reviews", vote, request_id(), status=403)["error"]["code"] == "SELF_APPROVAL"
    approved = http("approvals/reviews", vote, request_id(), token=os.environ["AGENTCD_BACKUP_FILE"])
    assert run(approved["runId"])["run"]["approval"]["status"] == "Approved"
    return body


def reject_stale(client, args, before):
    # An unrelated change outside the Pod template must also fail closed.
    dep = SHARED + "-blue"
    limit = get("deployment", dep, "shop")["spec"]["revisionHistoryLimit"]
    patch("deployment", dep, {"revisionHistoryLimit": limit + 1}, "shop")
    try:
        kube("-n", "shop", "rollout", "status", "deployment/" + dep)
        assert http(PATH, args, status=409)["error"]["code"] == "TEMPLATE_CONFLICT"
    finally:
        patch("deployment", dep, {"revisionHistoryLimit": limit}, "shop")
    kube("-n", "shop", "rollout", "status", "deployment/" + dep)
    old = http(PATH, args)
    body = review(client, old, args)
    kube("-n", "shop", "annotate", "pod", "-l", "app.kubernetes.io/name=original-" + SHARED,
         "test.agentcd.io/revision=2")
    assert http(PATH, body, request_id(), status=409)["error"]["code"] == "PREVIEW_STALE"
    assert live(SHARED)["state"] == before
    client.call("approval_review", {"target": target(SHARED), "mode": "withdraw",
                                     "approvalDigest": body["approvalDigest"], "reason": "Fresh Pod revisions"})
    assert http(PATH, args)["liveDigest"] != old["liveDigest"]
    emit("template-rejected", separateGrantRequired=True, namedSecretRequired=True,
         extraDeploymentChangeRejected=True, staleApprovalRejected=True, oldBaselineIntact=True)


def confirm(client, node, name, args, before, secret_uid, policy=POLICY):
    version = args["releaseVersion"]
    snapshot = originals(name)
    url = "http://" + snapshot[0][1][1]["clusterIP"] + ":8080/" + name
    assert serve(node, url, starting=True) == version
    with check_traffic(node, url, version) as samples:
        info = client.call(TOOL, args)
        validate(TOOL, info)
        assert info == cli("app", "reconcile-template", "shop/" + name, "--mode", "preview",
                           "--release-version", version, "--evidence-refs", args["evidenceRefs"][0])
        assert info["previous"] == before["stable"] and info["evidenceRefs"] == args["evidenceRefs"]
        digests = info["templateChange"]
        assert digests["previousDigest"] and digests["proposedDigest"] != digests["previousDigest"]
        assert info["proposed"]["template"]["secretUid"] == secret_uid
        assert info["proposed"]["template"]["policy"] == policy
        fields = {"containers[app].startupProbe", "volumes[telemetry]", "containers[app].volumeMounts[telemetry]"}
        if name != APP:
            fields.update({"containers[app].env[BINARY_VERSION].value", "initContainers[fetch].env[BINARY_VERSION].value"})
        assert {d["field"] for d in info["differences"]} == {"spec.template.spec." + field for field in fields}
        assert all(d["uid"] == snapshot[0][0][0] for d in info["differences"])
        backend, = info["backends"]
        assert sorted(backend["podUids"]) == snapshot[1] and backend["uid"] == snapshot[0][1][0]
        assert backend["ready"] == 2 and not info["rollbackAvailable"]
        body = review(client, info, args)
        other = {**body, "evidenceRefs": ["sha256:" + "1" * 64]}
        assert http(PATH, other, request_id(), status=409)["error"]["code"] in ("PREVIEW_STALE", "APPROVAL_STALE")
        assert live(name)["state"] == before
        key = request_id("template")
        reply = client.call(TOOL, {**body, "requestId": key})
        validate(TOOL, reply)
        assert reply["runState"] == "Completed" and reply["outcome"]["deliveryOutcome"] == "TemplateReconciled"
        current = live(name)
        state = current["state"]
        assert current["stableVerified"] and current["lastInspection"]["status"] == "Healthy"
        assert state["generation"] == before["generation"] + 1 and "previous" not in state
        assert state["stable"]["runId"] == state["lastReleaseId"] == reply["runId"]
        assert state["stable"]["version"] == version and state["stable"]["template"] == info["proposed"]["template"]
        record = run(reply["runId"])["run"]["release"]
        assert record["previousReleaseId"] == before["lastReleaseId"] and record["templateReconciliation"] == info
        assert record["approval"]["status"] == "Consumed"
        if name == EXEC:
            assert info["proposed"]["template"]["probeDigest"] == policy["execStartupProbeDigest"]
            assert "/bin/busybox" not in json.dumps([info, record, current])
        assert originals(name) == snapshot and serve(node, url) == version
    if name == SHARED:
        old, new = restart_service()
        assert old != new
    replay = cli("app", "reconcile-template", "--request-id", key, body=body)
    assert replay["replayed"] and replay["runId"] == reply["runId"] and live(name)["state"] == state
    history = client.call("release_history", target(name))["items"]
    assert [h["result"] for h in history] == ["TemplateReconciled", "Adopted"]
    assert history[0]["from"] == before["stable"] and not history[0]["rollbackAvailable"]
    assert originals(name) == snapshot
    emit("template-confirmed", app=name, version=version, runId=reply["runId"], previous=before["lastReleaseId"],
         fields=sorted(fields), digests=digests, podUIDs=snapshot[1], independentApproval=True,
         workloadsAndTrafficUnchanged=True, replayed=True, leaderChanged=name == SHARED,
         evidenceSubstitutionRejected=True, requests=samples.result(), httpErrors=0)
    return url


def confirm_exec(client, node, args, before, secret_uid):
    # Compare to an independently specified fixture, including the API server's probe defaults.
    probe = {**EXEC_PROBE, "timeoutSeconds": 1, "periodSeconds": 10, "successThreshold": 1, "failureThreshold": 3}
    digest = hashlib.sha256(json.dumps(probe, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    authorize(EXEC, args)
    assert http(PATH, args, status=409)["error"]["code"] == "TEMPLATE_CONFLICT"
    policy = {"startupProbe": None, "execStartupProbeDigest": "0" * 64}
    patch("deliveryapplication", "shop." + EXEC, {"templateReconciliation": policy})
    assert http(PATH, args, status=409)["error"]["code"] == "TEMPLATE_CONFLICT"
    patch("deliveryapplication", "shop." + EXEC, {"templateReconciliation": {"execStartupProbeDigest": digest}})
    confirm(client, node, EXEC, args, before, secret_uid,
            {"execStartupProbeDigest": digest, "telemetry": POLICY["telemetry"]})


def followup(client, node, url):
    # Standard release policy, with the telemetry Secret still explicitly allowed.
    patch("deliveryapplication", "shop." + APP, {"approval": None})
    before = originals(APP)
    # Grant the new image only. An automatic rollback also needs permission
    # for the original deployment with its confirmed telemetry mount.
    rule_name = "shop-" + APP
    policy = get("releasepolicy", rule_name)["spec"]
    operator = policy["rules"][0]
    images = operator["images"]
    operator["images"] = [images[-1]]
    patch("releasepolicy", rule_name, policy)
    try:
        blocked = plan(APP, "v3")
        assert not blocked["allowed"] and any(f["code"] == "AUTO_ROLLBACK_DENIED" for f in blocked["findings"])
        assert originals(APP) == before
    finally:
        operator["images"] = images
        patch("releasepolicy", rule_name, policy)
    rid = submit(client, APP, "v3")
    decision = gate(rid)
    wait_for("v3 traffic", lambda: serve(node, url), lambda v: v == "v3")
    template = get("deployment", APP + "-green", "shop")["spec"]["template"]["spec"]
    container = template["containers"][0]
    assert container["startupProbe"]["httpGet"]["path"] == PROBE["path"]
    assert MOUNT in container["volumeMounts"]
    assert any(v["name"] == MOUNT["name"] and v["secret"]["secretName"] == SECRET for v in template["volumes"])
    approve(client, decision)
    assert wait(rid, "Completed", seconds=120)["run"]["release"]["result"] == "Promoted"
    undo = client.call("release_rollback", {"target": target(APP), "sourceRunId": rid})
    assert wait(undo["runId"], "Completed", seconds=120)["run"]["release"]["result"] == "Restored"
    wait_for("v1 restored", lambda: serve(node, url), lambda v: v == "v1")
    assert originals(APP) == before and live(APP)["stableVerified"]
    history = client.call("release_history", target(APP))["items"]
    assert [h["result"] for h in history] == ["Restored", "Promoted", "TemplateReconciled", "Adopted"]
    emit("template-release-rollback", restoreGrantPreflight=True, safeguardsInherited=True, promoted="v3", restored="v1",
         originalPodUIDsPreserved=True, history=[h["result"] for h in history])


def main(folder, loader, next_image):
    cluster = disposable()
    node = cluster + "-control-plane"
    secret_uid = telemetry()
    states, args = matrix(folder, loader, next_image)
    upgrade(cluster, states)
    with closing(Stdio("onboarding,approval,governance")) as client:
        authorize(SHARED, args[SHARED])
        if os.environ.get("AGENTCD_OLD_ROOT"):
            # Preserve the exact rollout completed before the controller upgrade.
            allow_secret()
        else:
            args[SHARED] = separate_additions(folder, states[SHARED])
        reject_stale(client, args[SHARED], states[SHARED])
        confirm(client, node, SHARED, args[SHARED], states[SHARED], secret_uid)
        confirm_exec(client, node, args[EXEC], states[EXEC], secret_uid)
        authorize(APP, args[APP])
        url = confirm(client, node, APP, args[APP], states[APP], secret_uid)
        followup(client, node, url)
        # A same-name replacement is a different Secret, even if still immutable.
        patch("deliveryapplication", "shop." + SHARED, {"templateReconciliation": None})
        assert live(SHARED)["stableVerified"]
        kube("-n", "shop", "delete", "secret", SECRET)
        assert telemetry() != secret_uid
        patrol = client.call("app_repair", {"target": target(SHARED), "mode": "preview"})
        assert patrol["status"] == "Drifted" and not live(SHARED)["stableVerified"]
        emit("template-patrol", declarationRemoved=True, changedSecretUIDRejected=True)


if __name__ == "__main__":
    main(Path(sys.argv[1]), sys.argv[2], sys.argv[3])
