from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import os
import tempfile

from harness import (TARGET, Stdio, action, cli, decide, emit, get, guard, http,
                     open_gate, operation, request_id, wait, wait_for)


def cross_entry():
    mcp = Stdio()
    mcp.send("tools/list", {})
    tools = mcp.receive()["tools"]
    expected = {x["name"] for x in cli("schema")}
    assert len(tools) == len(expected) and {x["name"] for x in tools} == expected
    assert all("inputSchema" in x and "outputSchema" in x for x in tools)
    assert mcp.call("identity_get", {}) == cli("identity", "get") == http("whoami")
    before = get("deployment", "orders", "shop")["metadata"]["generation"]
    payload = {"target": TARGET, "action": action("restart", name="orders")}
    def journal():
        entries, after = [], []
        while True:
            page = cli("request", "local", *after)
            entries += page["items"]
            if not page.get("next"):
                return entries
            after = ["--after", page["next"]]

    prior = {item["requestId"] for item in journal()}
    # The response stays in the unread pipe. The client process disappears
    # without handing its caller either a request ID or a run ID.
    mcp.send("tools/call", {"name": "operation_submit", "arguments": payload})
    entries = wait_for("pre-send journal", journal,
                       lambda items: any(x["requestId"] not in prior for x in items))
    entry, = [x for x in entries if x["requestId"] not in prior]
    key = entry["requestId"]
    wait_for("request recorded", lambda: get("changerequests")["items"],
             lambda rows: any(x["spec"]["requestId"] == key for x in rows))
    mcp.disconnect()
    # The replacement session has no journal, request ID or run ID.
    with tempfile.TemporaryDirectory() as empty, closing(Stdio(env={**os.environ, "AGENTCD_STATE_DIR": empty})) as fresh:
        recent = fresh.call("request_get", {"view": "recent", **TARGET})["items"]
        # The harness is the only writer on this target. Use the newest
        # operation, then compare to the lost journal only as an independent oracle.
        latest = next(x for x in recent if x["kind"] == "operation")
        restored = fresh.call("request_get", {"requestId": latest["requestId"]})
        assert latest["requestId"] == key and latest["digest"] == entry["digest"]
    found = cli("request", "get", key)
    assert restored["runId"] == found["runId"]
    original = wait(found["runId"], state="Completed")
    retried = http("operations", payload, key, status=200)
    assert retried["runId"] == found["runId"] and retried["replayed"]
    assert found["expiresAt"] == retried["expiresAt"]
    assert len(original["run"]["steps"]) == 1
    current = get("deployment", "orders", "shop")
    step = original["run"]["steps"][0]
    assert current["metadata"]["generation"] == before + 1
    assert current["metadata"]["annotations"]["agentcd.io/operation"] == step["operationId"]
    other = Stdio()
    try:
        assert other.call("run_context", {"runId": found["runId"], "view": "full"})["run"] == original["run"]
        bad = other.call("operation_submit", {**payload, "requestId": key, "action": action("scale", name="orders", replicas=2)}, error=True)
        assert bad["error"]["code"] == "REQUEST_ID_CONFLICT"
        recovered = other.call("request_get", {"requestId": key})
        assert recovered["runId"] == original["runId"]
    finally:
        other.close()
    assert http("operations", payload, status=400)["error"]["code"] == "REQUEST_ID_REQUIRED"
    denied = os.environ["AGENTCD_DENIED_FILE"]
    assert http("runs/" + found["runId"] + "/context", status=403, token=denied)["error"]["code"] == "FORBIDDEN"
    emit("A01", requestId=key, runId=found["runId"], expiresAt=found["expiresAt"],
         generation=[before, before + 1], operation=step["operationId"], tools=len(tools),
         request=payload, recovery=[{k: record.get(k) for k in (
             "requestId", "runId", "commandState", "runState", "replayed", "appliedRevision", "controlEpoch"
         )} | {"entry": entry} for entry, record in (("CLI", found), ("HTTP", retried), ("MCP", recovered))])


def concurrent_replay():
    dep = get("deployment", "orders", "shop")
    current = dep["spec"]["template"]["spec"]["containers"][0]["image"]
    new = "agentcd-orders:v2" if current.endswith(":v1") else "agentcd-orders:v1"
    payload = {"target": TARGET, "action": action("image", name="orders", image=new)}
    key = request_id("concurrent")
    with ThreadPoolExecutor(max_workers=10) as pool:
        results = list(pool.map(lambda _: http("operations", payload, key), range(10)))
    assert sum(not x["replayed"] for x in results) == 1
    run_id, = {x["runId"] for x in results}
    result = wait(run_id, "Completed")
    assert len(result["run"]["steps"]) == 1
    actual = get("deployment", "orders", "shop")
    assert actual["metadata"]["generation"] == dep["metadata"]["generation"] + 1
    assert actual["spec"]["template"]["spec"]["containers"][0]["image"] == new
    emit("concurrent", requests=10, runId=run_id, requestId=key,
         generation=actual["metadata"]["generation"], operation=result["run"]["steps"][0]["operationId"])


def concurrent_waiters():
    rid = open_gate()["runId"]
    gate = wait(rid, "WaitingDecision")
    before = cli("run", "context", rid)["cursor"]
    key = request_id("review")
    with closing(Stdio("diagnostics")) as mcp, ThreadPoolExecutor(max_workers=6) as pool:
        path = f"runs/{rid}/watch?cursor={before}&waitSeconds=15"
        readers = [pool.submit(http, path) for _ in range(6)]
        idle = mcp.call("run_context", {"runId": rid, "cursor": before, "waitSeconds": 1})
        assert idle["timedOut"] and not idle["changed"] and idle["cursor"] == before
        decide(gate, "operation", key=key)
        for reader in readers:
            change = reader.result()
            assert change["changed"] and not change["timedOut"]
            assert [a["stepId"] for a in change["attempts"]] == ["operation"]
            assert [e.get("requestId") for e in change["events"]].count(key) == 1
        wait(rid, "Completed")
        final = cli("run", "context", rid)
        # Replacing the head changes the archive bit without replaying the decision.
        wait(operation("observe", name="orders")["runId"], "Completed")
        archived = mcp.call("run_watch", {"runId": rid, "cursor": final["cursor"]})
        assert archived["archived"] and archived["finished"] and archived["changed"]
        assert archived["attempts"] == [] and archived["events"] == []
        replay = mcp.call("request_get", {"requestId": key})
        assert replay["runId"] == rid and replay["cursor"] == archived["cursor"] and replay["runState"] == "Completed"
    emit("concurrent-waiters", runId=rid, readers=len(readers), idleTimeout=True,
         cursors=[before, final["cursor"], archived["cursor"]], replayState=replay["runState"])


if __name__ == "__main__":
    guard()
    cross_entry()
    concurrent_replay()
    concurrent_waiters()
