"""Offline management-state loss and recovery, only in the dedicated Kind fixture."""
import contextlib
import json
import os
from pathlib import Path
import tempfile
import time

from harness import (run, Stdio, TARGET, command, control, decide, emit, get, guard, http, kube,
                     refresh_request_tag, request_id, wait, wait_for)
from lifecycle import describe, gate, promote, stable, submit, verify
from leadership import await_replacement, leader

KINDS = ("releasepolicies", "notificationpolicies", "deliveryapplications", "manifestbundles", "workflowrevisions",
         "resourcebindings", "changerequests", "workflowruns", "incidentnotifications",
         "deliveryarchives", "notificationdeliveries", "releasetargets")


def disposable():
    context = guard()
    assert context.startswith("kind-agentcd-test-") and context.endswith("-a")
    assert os.environ.get("AGENTCD_RECOVERY_UID") == get("namespace", "kube-system")["metadata"]["uid"]
    return context.removeprefix("kind-")


def scale(n):
    kube("-n", "agentcd", "scale", "deployment", "agentcd", f"--replicas={n}")
    if n == 0:
        wait_for("quiesced controller", lambda: get("pod")["items"], lambda pods: not pods)
        wait_for("scaled down", lambda: get("deployment", "agentcd")["status"], lambda s: not s.get("replicas"))


def managed_review():
    assert not stable("catalog")
    with contextlib.closing(Stdio()) as client:
        rid = submit(client, "catalog", "v1")
    return gate(rid)


def management(cluster, path):
    def admin(action, *extra, fail=True, file=path):
        args = [] if action == "verify-backup" else ["--kubeconfig", os.environ["KUBECONFIG"], "--cluster-id", cluster]
        return command("agentcd", action, "--file", str(file), *args, *extra, fail=fail, timeout=600)

    return admin


def verify_records(snapshot):
    for kind in KINDS:
        actual = {r["metadata"]["name"]: (r["spec"], r.get("status")) for r in get(kind)["items"]}
        saved = {r["name"]: (r["spec"], r.get("status")) for r in snapshot["records"][kind]}
        assert actual == saved, kind


def exercise(folder):
    cluster = disposable()
    if not stable("shipping"):
        with contextlib.closing(Stdio()) as client:
            promote(client, "shipping", "v1")
    verify("shipping", "v1")
    # Keep a real managed release in review. Allow time for a cold
    # cluster restart without resetting the original review deadline.
    kube("-n", "agentcd", "patch", "deliveryapplication", "shop.catalog", "--type=merge",
         "-p", json.dumps({"spec": {"risk": {"decisionTimeoutSeconds": 600}}}))
    managed = managed_review()
    old_app = get("deliveryapplication", "shop.catalog")["metadata"]["uid"]
    # Exercise the bundle collection with a real record in both logical and etcd restores.
    kube("create", "-f", "-", data=json.dumps({
        "apiVersion": "agentcd.io/v1alpha1", "kind": "ManifestBundle",
        "metadata": {"name": "shop.restore", "namespace": "agentcd"},
        "spec": {"target": {"namespace": "shop", "app": "restore"},
                 "source": {"repository": "registry.example.org/shop/restore", "tagPattern": "^v[0-9]+$"},
                 "scope": {"namespaces": ["shop"], "allowedGVKs": [
                     {"group": "", "version": "v1", "kind": "ConfigMap"}]},
                 "approval": {"mode": "independent", "requireHuman": True}},
    }))
    path = folder / "snapshot.json"
    admin = management(cluster, path)
    assert admin("backup", fail=False).returncode and not path.exists()
    key = request_id("restore")
    body = {"target": TARGET, "action": {"type": "decision"}, "timeoutSeconds": 600}
    rid = http("operations", body, key, status=202)["runId"]
    waiting = wait(rid, "WaitingDecision")
    before = waiting["run"]
    term = leader()
    scale(0)
    start = time.monotonic()
    report = json.loads(admin("backup").stdout)
    backup_time = time.monotonic() - start
    assert path.stat().st_mode & 0o777 == 0o600
    optional = {"deliveryarchives", "notificationpolicies", "notificationdeliveries"}
    assert set(report["counts"]) == set(KINDS) and all(report["counts"][kind] for kind in set(KINDS) - optional), report
    assert admin("backup", fail=False).returncode
    assert json.loads(admin("verify-backup").stdout) == report
    snapshot = json.loads(path.read_text())
    changed = folder / "damaged.json"
    changed.write_bytes(path.read_bytes().replace(b'"cluster":"', b'"cluster":"wrong-', 1))
    assert admin("verify-backup", file=changed, fail=False).returncode
    assert admin("restore", "--confirm-sha256", "00", fail=False).returncode
    # Admit a real command after the snapshot from a client four minutes
    # ahead. The restore will erase its receipt and its delegated session.
    scale(2)
    await_replacement(term)
    missing_key = request_id("after-backup")
    future_key = request_id("fast-client", ahead=240)
    control(waiting, "takeover", key=future_key)
    wait(rid, mode="Delegated")
    term = leader()
    scale(0)
    args = ("--confirm-sha256", report["sha256"])
    # Destructive only inside the opt-in fixture whose kube-system UID was
    # captured at creation. Never derive the deletion list from file input.
    assert disposable() == cluster
    for kind in KINDS:
        kube("-n", "agentcd", "delete", kind + ".agentcd.io", "--all", "--wait=true", timeout=180)
    start = time.monotonic()
    hard = {"count/releasetargets.agentcd.io": "0"}
    quota = {"apiVersion": "v1", "kind": "ResourceQuota", "metadata": {"name": "interrupt-restore"},
             "spec": {"hard": hard}}
    kube("-n", "agentcd", "create", "-f", "-", data=json.dumps(quota))
    wait_for("active quota", lambda: get("resourcequota", "interrupt-restore"),
             lambda q: q.get("status", {}).get("hard") == hard)
    try:
        failure = admin("restore", *args, fail=False)
        assert failure.returncode and "quota" in failure.stderr.lower(), failure.stderr[:240]
        assert leader() == "maintenance/" + report["sha256"]
        assert len(get("workflowruns")["items"]) == report["counts"]["workflowruns"]
        assert not get("releasetargets")["items"]
        # A mistakenly restarted Deployment must stay fenced.
        scale(2)
        wait_for("maintenance standbys", lambda: get("pod")["items"],
                 lambda pods: len(pods) == 2 and all(p["status"]["phase"] == "Running" for p in pods))
        wait_for("maintenance election rejected", lambda: kube("-n", "agentcd", "logs", "-l",
                 "app.kubernetes.io/name=agentcd", "--tail=10"), lambda log: "under maintenance" in log)
        assert leader() == "maintenance/" + report["sha256"]
        assert not get("releasetargets")["items"]
        scale(0)
    finally:
        kube("-n", "agentcd", "delete", "resourcequota", "interrupt-restore")
    assert json.loads(admin("restore", *args).stdout) == report
    assert not leader()
    restored_seconds = time.monotonic() - start
    verify_records(snapshot)
    scale(2)
    await_replacement(term)
    tag = refresh_request_tag()
    assert tag and tag not in future_key
    reply = http("operations", body, key, status=200)
    assert reply["replayed"] and reply["runId"] == rid and run(rid)["run"]["steps"] == before["steps"]
    assert http("operations", body, missing_key, status=410)["error"]["code"] == "REQUEST_ID_EXPIRED"
    assert control(waiting, "takeover", key=future_key, status=410)["error"]["code"] == "REQUEST_ID_EXPIRED"
    assert reply["controlMode"] == "Managed"
    assert tag in decide(reply, "operation")["requestId"]
    assert len(wait(rid, "Completed")["run"]["steps"]) == 1
    # Logical restore recreates the application object. Its old preview must
    # not authorize a promotion. Withdraw the candidate using its saved undo.
    assert get("deliveryapplication", "shop.catalog")["metadata"]["uid"] != old_app
    restored = gate(managed["runId"])
    assert restored["run"]["release"]["protection"]["deadline"] == managed["run"]["release"]["protection"]["deadline"]
    control(restored, "rollback")
    withdrawn = wait(managed["runId"], "Completed", seconds=120)["run"]
    assert withdrawn["release"]["result"] == "Restored" and withdrawn["rollback"]["state"] == "Completed"
    assert not stable("catalog") and not describe("catalog")["state"].get("recoveryRunId")
    verify("shipping", "v1")
    emit("management-restore", counts=report["counts"], sha256=report["sha256"], bytes=path.stat().st_size,
         backupSeconds=round(backup_time, 3), interruptedRestoreSeconds=round(restored_seconds, 3),
         partialStartupBlocked=True, exactSpecAndStatus=True, runId=rid, originalReplayed=True,
         missingReceiptRejected=True, fastClientReceiptRejected=True, stable="v1", corruptionRejected=True,
         managedReview=managed["runId"], originalDeadline=True, changedApplicationUID=True, candidateWithdrawn=True)
    with contextlib.closing(Stdio()) as client:
        promote(client, "shipping", "v2")


def main():
    with tempfile.TemporaryDirectory() as temp:
        exercise(Path(temp))


if __name__ == "__main__":
    main()
