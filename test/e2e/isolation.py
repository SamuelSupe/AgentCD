import json
import os
import pathlib
import sys

from harness import (run, TARGET, Stdio, cli, control, emit, get, guard, http, request_id,
                     wait, wait_for)

PEER = pathlib.Path(os.environ["AGENTCD_PEER_DIR"])
STATE = PEER / "isolation.json"

# The peer gate must outlive the entire acceptance suite. Its request has
# a 10-second retention window, independent of the decision deadline.
PEER_TIMEOUT = 3600
PRIMARY_TIMEOUT = PEER_TIMEOUT + 10


def start():
    env = dict(os.environ)
    env.update(AGENTCD_SERVER="https://" + (PEER / "ip").read_text() + ":30443",
               AGENTCD_CA=str(PEER / "server.crt"), AGENTCD_TOKEN_FILE=str(PEER / "token"),
               AGENTCD_STATE_DIR=str(PEER / "requests"))
    main = cli("identity", "get")
    peer = cli("identity", "get", env=env)
    assert main["subject"] == peer["subject"] and main["cluster"] != peer["cluster"]
    assert http("whoami", status=401, token=PEER / "token")["error"]["code"] == "UNAUTHENTICATED"
    expires = request_id("short")
    expiring = cli("operation", "submit", "--request-id", expires, env=env,
                   body={"target": TARGET, "action": {"type": "wait", "seconds": 1}})
    wait_for("short run", lambda: cli("run", "context", expiring["runId"], env=env),
             lambda r: r["runState"] == "Completed")
    same = request_id("shared")
    a = cli("operation", "submit", "--request-id", same,
            body={"target": TARGET, "action": {"type": "decision"}, "timeoutSeconds": PRIMARY_TIMEOUT})
    b = cli("operation", "submit", "--request-id", same, env=env,
            body={"target": TARGET, "action": {"type": "decision"}, "timeoutSeconds": PEER_TIMEOUT})
    assert not a["replayed"] and not b["replayed"]
    paused = wait(a["runId"], "WaitingDecision")
    control(paused, "takeover")
    holder = wait(a["runId"], mode="Delegated")
    other = wait_for("peer decision", lambda: cli("request", "get", same, env=env),
                     lambda r: r["runState"] == "WaitingDecision")
    other = cli("run", "context", other["runId"], "--view", "full", env=env)
    assert other["run"]["control"]["mode"] == "Managed"
    assert other["run"]["plan"]["steps"][0]["timeoutSeconds"] == PEER_TIMEOUT
    assert holder["run"]["plan"]["steps"][0]["timeoutSeconds"] == PRIMARY_TIMEOUT
    assert other["run"]["control"]["epoch"] == b["controlEpoch"]
    control(holder, "cancel")
    wait(a["runId"], "Cancelled")
    STATE.write_text(json.dumps({"expired": expires, "active": same, "runId": expiring["runId"]}))
    emit("A11-clusters", clusters=[main["cluster"], peer["cluster"]], shared=same,
         timeouts=[PRIMARY_TIMEOUT, PEER_TIMEOUT], modes=["Delegated", "Managed"], crossClusterToken="rejected")


def check(finish):
    saved = json.loads(STATE.read_text())
    expired = saved["expired"]
    count = len(get("workflowruns")["items"])
    requests = get("changerequests")["items"]
    assert not any(r["spec"]["requestId"] == expired for r in requests)
    expired_error = cli("request", "get", expired, error=True)["error"]
    assert expired_error["code"] == "REQUEST_ID_EXPIRED", expired_error
    body = {"target": TARGET, "action": {"type": "wait", "seconds": 1}}
    assert http("operations", body, expired, status=410)["error"]["code"] == "REQUEST_ID_EXPIRED"
    client = Stdio()
    try:
        problem = client.call("operation_submit", {**body, "requestId": expired}, error=True)["error"]
        assert problem["code"] == "REQUEST_ID_EXPIRED" and problem["requestId"] == expired
    finally:
        client.close()
    assert len(get("workflowruns")["items"]) == count
    assert cli("run", "context", saved["runId"])["runState"] == "Completed"
    live = cli("request", "get", saved["active"])
    assert live["runState"] == "WaitingDecision" and run(live["runId"])["run"]["plan"]["steps"][0]["timeoutSeconds"] == PEER_TIMEOUT
    if finish:
        control(live, "cancel")
        wait(live["runId"], "Cancelled")
    emit("A12-upgrade" if finish else "A12-sweep", requestId=expired,
         window="90d" if finish else "10s", code=problem["code"], retained=live["runId"], runs=count)


if __name__ == "__main__":
    guard()
    if sys.argv[1] == "start":
        start()
    else:
        check(sys.argv[1] == "finish")
