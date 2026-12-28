"""Optional drill for an idle, unreleased shop/shipping in make demo-agent."""
import contextlib
import json

from harness import Stdio, emit, get, guard, kube, wait, wait_for
from leadership import restart_service
from lifecycle import describe, gate, submit


def patch_risk(limits):
    kube("-n", "agentcd", "patch", "deliveryapplication", "shop.shipping",
         "--type=merge", "-p", json.dumps({"spec": {"risk": limits}}))


@contextlib.contextmanager
def warning_sink_off():
    original = get("role", "agentcd-state")["rules"]
    reduced = [r for r in original if r["resources"] != ["events"]]
    assert len(original) == len(reduced) + 1

    def replace(before, after):
        patch = [{"op": "test", "path": "/rules", "value": before},
                 {"op": "replace", "path": "/rules", "value": after}]
        kube("-n", "agentcd", "patch", "role", "agentcd-state", "--type=json", "-p", json.dumps(patch))

    replace(original, reduced)
    try:
        yield
    finally:
        replace(reduced, original)


def restored(rid):
    r = wait(rid, predicate=lambda data: "endedAt" in data["run"], seconds=100)["run"]
    assert r["release"]["result"] == "Restored" and r["rollback"]["state"] == "Completed"
    app = describe("shipping")
    assert "activeRunId" not in app and "stable" not in app["state"] and "recoveryRunId" not in app["state"]
    for kind, name in (("service", "shipping"), ("deployment", "shipping-blue")):
        assert not kube("-n", "shop", "get", kind, name, "--ignore-not-found", "-o", "name")
    assert get("configmap", "shipping-v1", "shop")["immutable"]
    return r


def notification_failure():
    with warning_sink_off():
        client = Stdio()
        try:
            rid = submit(client, "shipping", "v1")
            gate(rid)
        finally:
            client.disconnect()
        r = restored(rid)
        assert r["release"]["incident"]["code"] == "DECISION_TIMEOUT"
        assert sum(x["event"] == "circuitOpened" for x in r["history"]) == 1
        assert not any(e["involvedObject"]["name"] == rid for e in get("events")["items"])
        pending = get("incidentnotification", rid)
        assert pending["status"]["phase"] == "Pending" and pending["status"]["event"]["lastError"] == "Forbidden"
        terms = restart_service()
        assert get("incidentnotification", rid)["status"]["event"]["attempts"] >= pending["status"]["event"]["attempts"]
    delivered = wait_for("notification retry", lambda: get("incidentnotification", rid),
                         lambda n: n["status"]["phase"] == "Delivered", seconds=90)
    warning, = [e for e in get("events")["items"] if e["involvedObject"]["name"] == rid]
    assert warning["count"] == 1 and warning["involvedObject"]["uid"] == get("workflowrun", rid)["metadata"]["uid"]
    assert pending["spec"] == delivered["spec"]
    emit("warning-sink-recovered", runId=rid, denied="events.create", incident="DECISION_TIMEOUT",
         terms=terms, attempts=delivered["status"]["event"]["attempts"], warnings=1,
         result=r["release"]["result"], stableAbsent=True)


def reject_bootstrap():
    with contextlib.closing(Stdio()) as client:
        rid = submit(client, "shipping", "v1")
        data = gate(rid)
        assert "stable" not in describe("shipping")["state"]
        undo, = [a for a in data["actions"] if a["tool"] == "release_rollback"]
        client.call("release_rollback", {**undo["arguments"], "businessVerdict": "Inconclusive",
                                       "reason": "No independent report for bootstrap.",
                                       "evidenceRefs": ["fixture/unavailable"]})
        r = restored(rid)
        assert r["release"]["finalOutcome"]["businessVerdict"] == "Inconclusive"
        emit("bootstrap-rejected", runId=rid, outcome=r["release"]["finalOutcome"], stableAbsent=True)


def main():
    assert guard().startswith("kind-agentcd-test-")
    assert not any(app.get("activeRunId") for app in (describe("shipping"), describe("catalog")))
    assert "stable" not in describe("shipping")["state"]
    original = get("deliveryapplication", "shop.shipping")["spec"]["risk"]
    patch_risk({"decisionTimeoutSeconds": 12})
    try:
        notification_failure()
        reject_bootstrap()
    finally:
        patch_risk(original)


if __name__ == "__main__":
    main()
