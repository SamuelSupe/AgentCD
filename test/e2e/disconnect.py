"""Lease loss must suspend the run and preserve unfinished evidence."""
import os

from contextlib import closing

from harness import Stdio, TARGET, control, emit, guard, http, job, open_gate, request_id, versions, wait
from jobs import register_template


def disconnected():
    rid = open_gate()["runId"]
    control(wait(rid, "WaitingDecision"), "takeover")
    holder = wait(rid, mode="Delegated")
    shared = request_id("both-holders")
    inspect = {"type": "observe", "name": "orders"}
    first = http("operations", {"runId": rid, **versions(holder), "action": inspect}, shared)
    wait(rid, predicate=lambda d: not d.get("blockingOperations"))
    short = control(holder, "renew", leaseSeconds=1)
    expired = short["leaseUntil"]
    paused = wait(rid, "Paused", mode="Suspended")
    with closing(Stdio()) as client:
        events = client.call("agent_inbox", {**TARGET, "after": "start", "limit": 100})["items"][0]["events"]
        types = [e["type"] for e in events if e["runId"] == rid]
        assert types.count("run.lease_expired") == types.count("run.intervention_required") == 1, types
        item, = client.call("agent_inbox", {**TARGET, "view": "pending"})["items"]
        assert item["pending"][0]["code"] == "LEASE_EXPIRED" and item["pending"][0]["runId"] == rid
        notice = client.call("run_context", {"runId": rid, "until": "action", "cursor": paused["cursor"], "waitSeconds": 2})
        assert notice["reason"] == "intervention" and not notice["timedOut"]
    assert paused["controlEpoch"] > holder["controlEpoch"]
    assert "expired" in paused["run"]["control"]["reason"]
    token = os.environ["AGENTCD_BACKUP_FILE"]
    control(paused, "takeover", token=token)
    new = wait(rid, mode="Delegated")
    assert new["run"]["control"]["holder"].endswith(":orders-backup")
    assert control(holder, "renew", status=409)["error"]["code"] == "CONTROL_CHANGED"
    assert control(new, "renew", status=409)["error"]["code"] == "CONTROL_CHANGED"
    second = http("operations", {"runId": rid, **versions(new), "action": inspect}, shared, token=token)
    assert first["operationId"] != second["operationId"]
    recorded = wait(rid, predicate=lambda d: not d.get("blockingOperations"))
    actions = [a for a in recorded["run"]["steps"] if a.get("manual")]
    assert [a["operationId"] for a in actions] == [first["operationId"], second["operationId"]]
    assert all(a["state"] == "Succeeded" for a in actions) and actions[0]["actor"] != actions[1]["actor"]
    emit("A08-holder-identity", requestId=shared, runId=rid,
         operations=[a["operationId"] for a in actions], actors=[a["actor"] for a in actions])
    receipt = control(new, "handback", token=token, resumeAt={"stepId": "operation", "iteration": 1})
    gate = wait(rid, "WaitingDecision", mode="Managed")
    assert gate["controlEpoch"] > receipt["controlEpoch"] and gate["appliedRevision"] == 1
    http(f"runs/{rid}/decisions", {**versions(gate), "stepId": "operation", "iteration": 1,
                                    "decision": "continue"}, request_id("resume"), token=token)
    wait(rid, "Completed")
    emit("lease-expiry", runId=rid, epoch=[holder["controlEpoch"], gate["controlEpoch"]], deadline=expired)


def expired_with_evidence():
    token = os.environ["AGENTCD_BACKUP_FILE"]
    register_template("receipt", "echo receipt-required", purpose="migration")
    rid = open_gate()["runId"]
    control(wait(rid, "WaitingDecision"), "takeover")
    held = wait(rid, mode="Delegated")
    manual = http("operations", {"runId": rid, **versions(held),
                                  "action": job("receipt")},
                  request_id("uncertain"))
    unknown = wait(rid, predicate=lambda d: d["run"]["steps"][-1].get("code") == "EVIDENCE_REQUIRED")
    proof = unknown["run"]["steps"][-1]
    assert proof["job"]["stopped"] and proof["job"]["exitCode"] == 0
    control(unknown, "renew", leaseSeconds=1)
    expired = wait(rid, mode="Draining")
    assert expired["blockingOperations"] == [manual["operationId"]]
    pending = control(expired, "takeover", token=token)
    assert pending["controlEpoch"] == held["controlEpoch"]
    assert pending["controlMode"] == "Draining"
    receipt = dict(operationId=manual["operationId"], resolution="Succeeded",
                   evidence="simulated://verified-termination/" + proof["job"]["uid"])
    assert control(pending, "resolve", status=409, **receipt)["error"]["code"] == "CONTROL_CHANGED"
    body = {"runId": rid, **versions(pending), "action": {"type": "observe", "name": "orders"}}
    assert http("operations", body, request_id(), status=409, token=token)["error"]["code"] == "CONTROL_CHANGED"
    control(pending, "resolve", token=token, **receipt)
    delegated = wait(rid, mode="Delegated")
    verified = delegated["run"]["steps"][-1]
    assert verified["state"] == "Succeeded" and verified["evidence"] == receipt["evidence"]
    assert not verified.get("code") and not verified.get("message")
    assert delegated["controlEpoch"] == held["controlEpoch"] + 1
    assert delegated["run"]["control"]["holder"].endswith(":orders-backup")
    control(delegated, "handback", token=token, resumeAt={"stepId": "operation", "iteration": 1})
    gate = wait(rid, "WaitingDecision", mode="Managed")
    assert len(gate["run"]["steps"]) == 2 and gate["run"]["steps"][1]["job"]["uid"] == proof["job"]["uid"]
    assert gate["appliedRevision"] == 1
    control(gate, "cancel", token=token)
    wait(rid, "Cancelled")
    emit("lease-proof", runId=rid, confirmedByNewHolder=True, manual=manual["operationId"])


if __name__ == "__main__":
    guard()
    disconnected()
    expired_with_evidence()
