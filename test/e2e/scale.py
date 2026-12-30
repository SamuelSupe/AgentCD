"""Kubernetes-backed, concurrent publication and history workload for make e2e-ops."""
from concurrent.futures import ThreadPoolExecutor
import contextlib
import json
import math
import os
import time

from availability import disrupt
from harness import (ROOT, Stdio, decide, emit, get, guard, http, kube, refresh_request_tag, request_id, run,
                     wait, wait_for)
from lifecycle import approve, target
from leadership import restart_service

APPS = int(os.environ.get("AGENTCD_SCALE_APPS", "256"))
PUBLISH = int(os.environ.get("AGENTCD_SCALE_RELEASES", "12"))
GATES = int(os.environ.get("AGENTCD_SCALE_GATES", "128"))
ROUNDS = int(os.environ.get("AGENTCD_SCALE_ROUNDS", "4"))
CLIENTS = int(os.environ.get("AGENTCD_SCALE_CLIENTS", "12"))
REGISTERED = [f"fleet-{i:04d}" for i in range(APPS)]
ACTIVE = REGISTERED[:PUBLISH]
BATCH = [f"review-{i:04d}" for i in range(GATES)]


def parallel(fn, items):
    with ThreadPoolExecutor(max_workers=CLIENTS) as pool:
        return list(pool.map(fn, items))


def percentiles(values):
    s = sorted(values)
    return {f"p{n}": round(s[math.ceil(len(s)*n/100)-1]*1000, 1) for n in (50, 95, 100)}


def setup():
    guard()
    assert 2 <= PUBLISH <= min(30, APPS) and 1 <= GATES <= 1000 and 1 <= CLIENTS <= 64
    assert 1 <= ROUNDS <= 50 and APPS <= 2000
    actor = http("whoami")["subject"]
    refresh_request_tag()
    rules = [{"subjects": [actor], "namespaces": ["shop"], "apps": REGISTERED, "actions": ["read"]},
             {"subjects": [actor], "namespaces": ["shop"], "apps": BATCH,
              "actions": ["read", "subscribe", "operation", "decision", "decide"]}]
    app = get("deliveryapplication", "shop.shipping")["spec"]
    template = get("releasepolicy", "shop-shipping")["spec"]["rules"][0]
    def clone(value, name):
        return json.loads(json.dumps(value).replace("shipping", name))

    objects = []
    for name in REGISTERED:
        spec = clone(app, name)
        spec.update(minReady=1, drainSeconds=1)
        spec["risk"].update(decisionTimeoutSeconds=300)
        for art in spec["versions"]:
            art["replicas"] = 1
            if name == ACTIVE[0] and art["version"] == "v2":
                art["config"]["SIMULATED_ORDER_ACCEPTANCE"] = "0.75"
        objects.append({"apiVersion": "agentcd.io/v1alpha1", "kind": "DeliveryApplication",
                        "metadata": {"name": "shop." + name, "namespace": "agentcd"}, "spec": spec})
        if name in ACTIVE:
            rules.append(clone(template, name))
    objects.append({"apiVersion": "agentcd.io/v1alpha1", "kind": "ReleasePolicy",
                    "metadata": {"name": "fleet", "namespace": "agentcd"}, "spec": {"rules": rules}})
    kube("create", "-f", "-", data=json.dumps({"kind": "List", "apiVersion": "v1", "items": objects}), timeout=300)


def pages(resource, key):
    ids, after, elapsed = set(), "", []
    while True:
        start = time.monotonic()
        sep = "&" if "?" in resource else "?"
        data = http(resource + sep + "limit=100" + ("&after=" + after if after else ""))
        elapsed.append(time.monotonic() - start)
        for item in data["items"]:
            assert "error" not in item, item.get("error")
            identity = key(item)
            assert identity not in ids
            ids.add(identity)
        if not data.get("next"):
            return ids, percentiles(elapsed)
        assert data["next"] > after
        after = data["next"]


def open_gate(name):
    body = {"target": target(name), "action": {"type": "decision"}, "timeoutSeconds": 1800}
    key = request_id("load")
    start = time.monotonic()
    result = http("operations", body, key, status=202)
    return result["runId"], body, key, time.monotonic() - start


def gate_data(record):
    rid, body, key, _ = record
    data = http("operations", body, key, status=200)
    assert data["replayed"] and data["runId"] == rid
    # The acknowledgement carries a cursor, not an attempt snapshot.
    # Read the full gate on both sides of failover, even for a fast replay.
    return wait(rid, "WaitingDecision", seconds=180)


def complete(data):
    start = time.monotonic()
    key = request_id("finish")
    decide(data, "operation", key=key)
    rid = data["runId"]
    done = wait(rid, "Completed", seconds=180)
    assert len(done["run"]["steps"]) == 1
    replay = decide(data, "operation", key=key, status=200)
    assert replay["replayed"] and replay["runId"] == rid and replay["runState"] == "Completed"
    return time.monotonic() - start


def release(name, version):
    start = time.monotonic()
    preview = http(f"apps/shop/{name}/plan?releaseVersion={version}")
    assert preview["allowed"], (name, preview.get("findings"))
    body = {"target": target(name), "releaseVersion": version, "previewDigest": preview["previewDigest"]}
    key = request_id("publish")
    accepted = http("releases", body, key, status=202)
    rid = accepted["runId"]
    ack = time.monotonic() - start
    replay = http("releases", body, key, status=200)
    assert replay["replayed"] and rid == replay["runId"]
    return dict(app=name, rid=rid, start=start, ack=ack)


def reach(record, goal):
    rid = record["rid"]
    cursor = ""
    end = time.monotonic() + 300
    while time.monotonic() < end:
        observed = http(f"runs/{rid}/watch?waitSeconds=6" + ("&cursor=" + cursor if cursor else ""), poll=True)
        cursor = observed["cursor"]
        if observed["finished"] or observed["runState"] in (goal, "Paused", "Failed"):
            detailed = run(rid)
            assert detailed["runState"] == goal, (record["app"], rid, detailed["runState"],
                                                  detailed.get("issues"), detailed.get("outcome"), detailed.get("release", {}).get("incident"), detailed["run"].get("history", [])[-4:])
            return detailed
    raise AssertionError(("no progress", rid, goal))


def finish_release(record):
    with contextlib.closing(Stdio()) as client:
        review = reach(record, "WaitingDecision")
        approve(client, review)
    done = reach(record, "Completed")
    rel = done["run"]["release"]
    assert rel["result"] == "Promoted" and rel["finalOutcome"]["resourceVerification"] == "Passed", record["rid"]
    assert sum(e["event"] == "promoted" for e in done["run"]["history"]) == 1
    return time.monotonic() - record["start"]


def check_stable(name, expected):
    view = http("apps/shop/" + name + "?view=live")
    assert view["stableVerified"] and view["state"]["stable"]["version"] == expected, name
    return view["state"]["stable"]["runId"]


def main():
    setup()
    apps, read_ms = pages("apps", lambda x: x["target"]["app"])
    assert apps == set(REGISTERED + ["catalog", "shipping"])
    emit("scale-discovery", registered=len(apps), pageSize=100, pageMs=read_ms, clients=CLIENTS)
    all_runs = set()
    for wave in range(ROUNDS):
        start = time.monotonic()
        records = parallel(open_gate, BATCH)
        reviews = parallel(gate_data, records)
        all_runs.update(item[0] for item in records)
        assert len(all_runs) == (wave+1)*GATES
        elapsed = time.monotonic() - start
        if wave == ROUNDS-1:
            break
        decisions = parallel(complete, reviews)
        emit("scale-durable-wave", wave=wave+1, completed=GATES, seconds=round(time.monotonic()-start, 3),
             admissionMs=percentiles([x[3] for x in records]), admissionToAllWaitingSeconds=round(elapsed, 3),
             decideThroughReplayMs=percentiles(decisions))

    # Discover work across the whole fleet with per-target pages. No run
    # IDs are supplied to the inbox and none of these reads acknowledge.
    pending = {}

    def target_name(item):
        name = item["target"]["app"]
        pending[name] = item
        return name

    visible, inbox_ms = pages("inbox", target_name)
    assert set(BATCH) <= visible, visible
    for _ in range(ROUNDS):
        item = pending.pop(BATCH[0])
        http("inbox/ack", {"target": item["target"], "cursor": item["cursor"]}, request_id("fleet-ack"))
        if item["events"][-1]["sequence"] == item["latestSequence"]:
            break
        pages("inbox", target_name)
    assert BATCH[0] not in pending
    emit("scale-inbox", discovered=GATES, visibleTargets=len(visible), pageMs=inbox_ms, acknowledgedTargets=1)
    # One target's event cursor is now fully acknowledged. Its open
    # decision and outstanding request must still be found by a fresh reader.
    def attention(item):
        if item["target"]["app"] in BATCH:
            work, = item["pending"]
            assert work["type"] == "decision" and "cursor" not in item
            return work["runId"]
        return item["target"]["app"]

    unresolved, pending_ms = pages("inbox?view=pending", attention)
    actionable, action_ms = pages("inbox?view=actionable", attention)
    assert actionable == unresolved
    current, unresolved_ms = pages("requests?view=unresolved", lambda x: x["requestId"])
    assert all(rid in unresolved and key in current for rid, _, key, _ in records)
    emit("scale-pending", gates=GATES, pendingPageMs=pending_ms, unresolvedPageMs=unresolved_ms,
         ackDidNotDischarge=True, actionablePageMs=action_ms)
    # Keep a full wave open across a crash, together with the managed gates.
    initial = parallel(lambda a: release(a, "v1"), ACTIVE)
    gates = parallel(lambda r: reach(r, "WaitingDecision"), initial)
    deadlines = [g["run"]["release"]["protection"]["deadline"] for g in gates]
    cut = disrupt("SIGKILL")
    reloaded = parallel(lambda r: reach(r, "WaitingDecision"), initial)
    assert deadlines == [g["run"]["release"]["protection"]["deadline"] for g in reloaded]
    recovered = parallel(gate_data, records)
    assert [g["run"]["steps"] for g in recovered] == [g["run"]["steps"] for g in reviews]
    emit("scale-failover", **cut, waiting=GATES, managed=PUBLISH, preservedDeadlines=len(deadlines),
         historicalGates=GATES*(ROUNDS-1))
    durations = parallel(finish_release, initial)
    ids = parallel(lambda name: check_stable(name, "v1"), ACTIVE)
    assert ids == [r["rid"] for r in initial]
    remaining, inbox_ms = pages("inbox", lambda x: x["target"]["app"])
    assert BATCH[0] not in remaining and set(BATCH[1:]) <= remaining
    emit("scale-inbox-recovered", waitingTargets=GATES-1, ackSurvivedElection=True, pageMs=inbox_ms)
    emit("scale-managed", version="v1", promoted=PUBLISH, pendingGates=GATES,
         planToAcceptedMs=percentiles([r["ack"] for r in initial]), planToFinishedMs=percentiles(durations))

    next_wave = parallel(lambda a: release(a, "v2"), ACTIVE)
    durations = parallel(finish_release, next_wave[1:])
    rejected = reach(next_wave[0], "WaitingDecision")
    undo, = [a["arguments"] for a in rejected["actions"] if a["tool"] == "release_rollback"]
    http("releases/rollback", {**undo, "businessVerdict": "Failed", "reason": "Negative regression verdict",
                               "evidenceRefs": ["fixture/negative"]}, request_id("reject"))
    fault = reach(next_wave[0], "Completed")["run"]["release"]
    assert fault["result"] == "Restored" and fault["finalOutcome"]["businessVerdict"] == "Failed"
    expected = [ids[0]] + [r["rid"] for r in next_wave[1:]]
    assert parallel(lambda name: check_stable(name, "v1" if name == ACTIVE[0] else "v2"), ACTIVE) == expected
    emit("scale-managed", version="v2", promoted=PUBLISH-1, restored=1, externalVerdict=fault["finalOutcome"]["businessVerdict"],
         planToAcceptedMs=percentiles([r["ack"] for r in next_wave]), planToFinishedMs=percentiles(durations))
    decisions = parallel(complete, recovered)
    runs, run_ms = pages("runs", lambda x: x["runId"])
    requests, req_ms = pages("requests", lambda x: x["requestId"])
    rows = get("workflowruns")["items"]
    commands = get("changerequests")["items"]
    subject = http("whoami")["subject"]
    assert runs == {r["metadata"]["name"] for r in rows} and all_runs <= runs
    assert requests == {r["spec"]["requestId"] for r in commands if r["spec"]["subject"] == subject}
    assert all("endedAt" in r["status"] for r in rows)
    assert not http("requests?view=unresolved")["items"]
    assert not http("inbox?view=pending")["items"]
    assert all(r["status"]["commandState"] in ("Applied", "Rejected") for r in commands)
    notices = wait_for("notification backlog", lambda: get("incidentnotifications")["items"],
                       lambda items: all(n["status"]["phase"] == "Delivered" for n in items))
    emit("scale-drained", workflows=len(rows), requestRecords=len(commands), notices=len(notices),
         pendingCommands=0, pendingGates=0, undelivered=0, uniqueGateRuns=len(all_runs),
         finalDecideThroughReplayMs=percentiles(decisions), runPageMs=run_ms, requestPageMs=req_ms)


if __name__ == "__main__":
    main()
