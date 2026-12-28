"""Session recovery and control fencing across all three public interfaces."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing

from harness import (Stdio, action, cli, control, decide, emit, guard, http, open_gate, request_id,
                     versions, wait)
from leadership import restart_service

POSITION = {"stepId": "operation", "iteration": 1}


def recover():
    key = request_id("handoff")
    rid = open_gate(key)["runId"]
    gate = wait(rid, "WaitingDecision")
    original = gate["run"]["steps"][0]
    control(gate, "pause")
    paused = wait(rid, "Paused", mode="Suspended")
    old, new = restart_service()
    with closing(Stdio()) as client:
        fetched = client.call("request_get", {"requestId": key})
        assert fetched["runId"] == rid and client.call("run_context", {"runId": rid, "view": "full"})["run"]["steps"] == [original]
        held = client.call("run_control", {"runId": rid, **versions(paused), "control": "takeover",
                                          "leaseSeconds": 120})
        holder = wait(rid, mode="Delegated")
        control(holder, "renew", leaseSeconds=120)
        assert holder["controlEpoch"] > paused["controlEpoch"]
        assert held["appliedRevision"] == paused["appliedRevision"] == 1
        current = client.call("run_context", {"runId": rid})
        cmd = next(i for i in current["actions"] if i["tool"] == "operation_submit")
        receipt = client.call("operation_submit", {**cmd["arguments"], "action": action("observe", name="orders")})
        ready = wait(rid, predicate=lambda r: not r["blockingOperations"])
        op = ready["run"]["steps"][-1]
        assert op["operationId"] == receipt["operationId"] and op["state"] == "Succeeded"
        blocked = control(ready, "handback", resumeAt={"stepId": "$end", "iteration": 1}, status=422)
        assert blocked["error"]["code"] == "INVALID_PLAN"
        cli("run", "control", rid, body={**versions(ready), "control": "handback", "resumeAt": POSITION})
        active = wait(rid, "WaitingDecision", mode="Managed")
        assert active["run"]["steps"][0] == original
        stale = client.call("operation_submit", {**cmd["arguments"], "action": action("scale", name="orders",
                              replicas=8)}, error=True)
        assert stale["error"]["code"] == "CONTROL_CHANGED", stale
        decide(active, "operation")
        done = wait(rid, "Completed")
        assert done["appliedRevision"] == 1 and len(done["run"]["steps"]) == 2
        emit("handoff", runId=rid, leaderChanged=old != new, oldEpochRejected=True,
             gatePreserved=True, revision=done["appliedRevision"])


def competing():
    rid = open_gate()["runId"]
    gate = wait(rid, "WaitingDecision")
    def take(kind):
        try:
            reply = control(gate, kind, status=None)
            return reply["requestId"]
        except AssertionError as exc:
            info = exc.args[0]
            assert isinstance(info, tuple) and info[1] == 409, info
            return None

    with ThreadPoolExecutor(max_workers=2) as pool:
        winners = list(pool.map(take, ["takeover", "pause"]))
    assert sum(bool(x) for x in winners) == 1, winners
    held = wait(rid, predicate=lambda r: r["control"]["mode"] in ("Delegated", "Suspended"))
    assert held["controlEpoch"] == gate["controlEpoch"] + 1
    assert decide(gate, "operation", status=409)["error"]["code"] == "CONTROL_CHANGED"
    control(held, "cancel")
    wait(rid, "Cancelled")
    emit("competing-writers", runId=rid, singleWinner=True, rejectedStaleDecision=True)


if __name__ == "__main__":
    guard()
    recover()
    competing()
