"""Compare real stdio replies at identical milestones on fresh demo-agent clusters.

Use the same driver for both revisions. HTTP waits below are a test barrier,
not additional model calls. Count the structured content once, never its text
duplicate, SSE/JSON-RPC framing, tool descriptions or the HTTP barriers.
"""
from collections import Counter
from contextlib import closing
import json
import sys

from harness import Stdio, emit, guard, request_id, versions, wait
from lifecycle import gate, target


def size(value):
    return len(json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode())


def compare(client, app):
    calls, totals, sequence = Counter(), Counter(), []
    t = target(app)
    client.send("tools/list", {})
    tools = client.receive()["tools"]
    assert len(tools) == 15

    def call(name, args):
        result = client.call(name, args)
        n = size(result)
        totals[name] += n
        calls[name] += 1
        sequence.append([name, n])
        return result

    call("identity_get", {})
    call("app_list", {})
    assert not call("app_inspect", {**t, "view": "summary"})["state"].get("stable")
    assert len(call("artifact_list", t)["items"]) >= 4
    previous = ""
    for index, version in enumerate(("v1", "v2", "v3", "v2", "v4")):
        rollback = index == 3
        key = request_id("compare")
        if rollback:
            accepted = call("release_rollback", {"target": t, "sourceRunId": previous, "requestId": key})
        else:
            planned = call("release_plan", {**t, "releaseVersion": version})
            assert planned["allowed"], planned["findings"]
            accepted = call("release_submit", {"target": t, "requestId": key,
                                                "releaseVersion": version, "previewDigest": planned["previewDigest"]})
        rid = accepted["runId"]
        ref = {"runId": rid}
        cursor = ""
        stages = 0 if rollback else 3 if index and app == "catalog" else 1
        for i in range(stages):
            state = gate(rid)
            if i == 0:
                assert call("request_get", {"requestId": key})["runId"] == rid
            ctx = call("run_context", {**ref, "until": "action", "waitSeconds": 5,
                                       **({"cursor": cursor} if cursor else {})})
            assert ctx["reason"] == "decision"
            cursor = ctx["cursor"]
            a, = [x for x in state["run"]["steps"] if x["type"] == "decision" and x["state"] == "Waiting"]
            assert ctx["decisionDeadline"] == a["deadline"]
            ref_id = "fixture/" + rid + "/" + a["stepId"]
            call("run_decide", {**ref, **versions(ctx), "stepId": a["stepId"], "iteration": a["iteration"],
                                "decision": "continue", "reason": "Regression fixture verdict.",
                                "businessVerdict": "Passed", "evidenceRefs": [ref_id]})
        wait(rid, "Completed", seconds=180)
        if rollback:
            assert call("request_get", {"requestId": key})["runId"] == rid
        done = call("run_context", {**ref, "until": "finished", "waitSeconds": 5})
        assert done["finished"]
        assert done["release"]["result"] == ("Restored" if rollback else "Promoted")
        page, = call("agent_inbox", t)["items"]
        assert any(e["runId"] == rid and e["type"] == "release.completed" for e in page["events"])
        call("inbox_ack", {"target": t, "cursor": page["cursor"]})
        previous = rid
        emit("measured-stage", app=app, version=version, result=done["release"]["result"], calls=len(sequence))

    history = call("release_history", t)
    assert [r["effectiveVersion"] for r in history["items"]] == ["v4", "v2", "v3", "v2", "v1"]
    emit("session-size", app=app, tools=len(tools), toolBytes=size(tools), calls=len(sequence),
         structuredBytes=sum(totals.values()), counts=dict(calls), bytesByTool=dict(totals), sequence=sequence)


if __name__ == "__main__":
    guard()
    assert len(sys.argv) == 2 and sys.argv[1] in ("catalog", "shipping")
    with closing(Stdio()) as mcp:
        compare(mcp, sys.argv[1])
