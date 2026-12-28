"""Autonomous protection in a disposable Kind cluster with a stable v4."""
import contextlib
import json
import os

from harness import Stdio, control, emit, get, guard, http, kube, timestamp_ns, versions, wait, wait_for
from lifecycle import describe, gate, stable, submit, verify
from leadership import restart_service


def patch_catalog(**changes):
    kube("-n", "agentcd", "patch", "deliveryapplication", "shop.catalog",
         "--type=merge", "-p", json.dumps({"spec": changes}))


def protected(data):
    return data["run"]["release"]["protection"]


def check_warning(rid, incident):
    def warnings():
        return [e for e in get("events")["items"] if e["involvedObject"]["name"] == rid
                and e["reason"] == "ReleaseCircuitOpened"]

    warning, = wait_for("committed circuit warning", warnings, bool, seconds=12)
    obj = warning["involvedObject"]
    assert warning["type"] == "Warning" and warning["count"] == 1
    assert obj["kind"] == "WorkflowRun" and obj["uid"] == get("workflowruns", rid)["metadata"]["uid"]
    assert all(incident[k] in warning["message"] for k in ("stepId", "code", "action"))
    emit("circuit-warning", runId=rid, workflowRunUID=obj["uid"], code=incident["code"],
         action=incident["action"], reason=warning["reason"], count=warning["count"])


def assert_recovered(rid, code, original):
    r = wait(rid, predicate=lambda x: "endedAt" in x["run"], seconds=150)["run"]
    rel = r["release"]
    assert rel["result"] == "Restored" and r["rollback"]["state"] == "Completed", rel
    assert rel["incident"]["code"] == code and rel["incident"]["action"] == "rollback", rel
    assert rel["finalOutcome"]["businessVerdict"] == "NotEvaluated" and rel["restoredAt"], rel
    assert sum(x["event"] == "circuitOpened" for x in r["history"]) == 1
    check_warning(rid, rel["incident"])
    assert not any(a["stepId"] == "traffic50" for a in r["steps"])
    app = describe("catalog")
    assert app["state"]["stable"] == original and "recoveryRunId" not in app["state"]
    verify("catalog", "v4")
    return r


def offline_at_gate():
    original = describe("catalog")["state"]["stable"]
    patch_catalog(risk={"decisionTimeoutSeconds": 12})
    client = Stdio()
    try:
        rid = submit(client, "catalog", "v3")
        waiting = gate(rid)
        deadline = protected(waiting)["deadline"]
        snapshot = client.call("run_context", {"runId": rid})
        idle = client.call("run_context", {"runId": rid, "until": "change", "waitSeconds": 1,
                                           "cursor": snapshot["cursor"]})
        assert idle["timedOut"] and not idle["changed"] and idle["decisionDeadline"] == deadline
    finally:
        client.disconnect()
    pods = restart_service()
    r = assert_recovered(rid, "DECISION_TIMEOUT", original)
    incident = r["release"]["incident"]
    lag = (timestamp_ns(incident["at"]) - timestamp_ns(deadline)) / 1_000_000_000
    failed, = [x for x in r["steps"] if x["stepId"] == "review25"]
    assert lag >= 0 and failed["deadline"] == deadline and failed["code"] == "DECISION_TIMEOUT"
    changes = http(f"runs/{rid}/watch?cursor=" + snapshot["cursor"])
    assert changes["finished"] and changes["reason"] == "finished"
    assert changes["outcome"] == r["release"]["finalOutcome"]
    assert changes["outcome"]["circuit"] == incident["code"] and changes["outcome"]["recovery"] == "Succeeded"
    assert any(a["event"] == "circuitOpened" for a in changes["events"])
    emit("decision-timeout", runId=rid, deadline=deadline, tripAt=incident["at"],
         step=incident["stepId"], delayedSeconds=lag, disconnected=True, restarted=pods,
         waitDidNotExtendDeadline=True, notification=True, recovered=original["version"])


def takeover_and_pause():
    backup = os.environ["AGENTCD_BACKUP_FILE"]
    backup_id = "system:serviceaccount:shop:orders-backup"
    policy = ("-n", "agentcd", "patch", "releasepolicy", "shop-catalog", "--type=json", "-p")
    patch_catalog(risk={"decisionTimeoutSeconds": 8, "onDecisionTimeout": "pause"})
    with contextlib.closing(Stdio()) as client:
        rid = submit(client, "catalog", "v3")
    waiting = gate(rid)
    control(waiting, "takeover", token=backup, status=403)
    # Grant this backup identity the same release scope for the drill only.
    old = get("releasepolicy", "shop-catalog")["spec"]["rules"][0]["subjects"]
    path = "/spec/rules/0/subjects"
    kube(*policy, json.dumps([{"op": "replace", "path": path, "value": old + [backup_id]}]))
    try:
        control(waiting, "takeover", token=backup, leaseSeconds=90)
        held = wait(rid, mode="Delegated")
        assert held["run"]["control"]["holder"] == backup_id
        assert control(waiting, "rollback", status=409)["error"]["code"] == "CONTROL_CHANGED"
        assert protected(held)["deadline"] == protected(waiting)["deadline"]
        paused = wait(rid, mode="Suspended", state="Paused")
        incident = paused["run"]["release"]["incident"]
        assert incident["code"] == "DECISION_TIMEOUT" and incident["action"] == "pause"
        check_warning(rid, incident)
        assert "rollback" not in paused["run"] and stable("catalog") == "v4"
        assert control(paused, "resume", status=409)["error"]["code"] == "CIRCUIT_OPEN"
        control(paused, "takeover", token=backup)
        held = wait(rid, mode="Delegated")
        control(held, "rollback", token=backup)
        done = wait(rid, state="Completed", seconds=150)["run"]
        assert done["release"]["result"] == "Restored" and done["rollback"]["actor"] == backup_id
        emit("delegated-timeout-pause", runId=rid, step=incident["stepId"], deadline=protected(held)["deadline"],
             action=incident["action"], recoveredBy=backup_id, staleSessionRejected=True)
    finally:
        kube(*policy, json.dumps([{"op": "replace", "path": path, "value": old}]))
    verify("catalog", "v4")


def main():
    guard()
    original = get("deliveryapplication", "shop.catalog")["spec"]["risk"]
    assert stable("catalog") == "v4"
    try:
        offline_at_gate()
        takeover_and_pause()
    finally:
        patch_catalog(risk={"decisionTimeoutSeconds": original["decisionTimeoutSeconds"],
                            "onDecisionTimeout": original.get("onDecisionTimeout")})


if __name__ == "__main__":
    main()
