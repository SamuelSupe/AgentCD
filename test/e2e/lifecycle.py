"""Real Kubernetes regression. Autonomous AI acceptance is recorded separately."""
import contextlib
from http.client import HTTPConnection
import json
import os
import urllib.parse

from harness import (Stdio, cli, command, control, emit, get, guard, http, kube,
                     request_id, timestamp_ns, versions, wait)
from leadership import restart_service


def api(app, suffix=""):
    return "apps/shop/" + app + suffix


def target(app):
    return {"namespace": "shop", "app": app}


def describe(app):
    return http(api(app, "?view=summary"))


def stable(app):
    return describe(app)["state"].get("stable", {}).get("version")


def plan(app, version):
    return cli("release", "plan", "shop/" + app, "--release-version", version)


def entry():
    ip = urllib.parse.urlsplit(os.environ["AGENTCD_SERVER"]).hostname
    conn = HTTPConnection(ip, 30080, timeout=5)
    try:
        conn.request("GET", "/catalog", headers={"Host": "catalog.test"})
        res = conn.getresponse()
        obj = json.loads(res.read())
        assert res.status == 200 and obj["simulated"], (res.status, obj)
        return obj["version"], obj["config"]
    finally:
        conn.close()


def verify(app, version):
    info = describe(app)["state"]
    head = info["stable"]
    assert head["version"] == version and not info.get("recoveryRunId"), info
    live = cli("app", "inspect", "shop/" + app, "--view", "live")
    assert live["stableVerified"], live.get("stableIssue")
    slot = head["slot"]
    dep = get("deploy", slot["deployment"], "shop")
    container = dep["spec"]["template"]["spec"]["containers"][0]
    assert container["image"] == "agentcd-orders:" + version
    config = app + "-" + version
    assert container["envFrom"][0]["configMapRef"]["name"] == config
    assert get("configmap", config, "shop")["immutable"]
    assert dep["status"]["availableReplicas"] == head["replicas"] == 2
    svc = get("service", app, "shop")
    assert svc["spec"]["selector"]["agentcd.io/track"] == slot["track"]
    result = {"version": version, "track": slot["track"], "image": container["image"],
              "config": config, "generation": info["generation"], "runId": head["runId"]}
    if app == "catalog":
        route = get("httproute", "catalog-entry", "shop")
        refs = route["spec"]["rules"][0]["backendRefs"]
        assert len(refs) == 1 and refs[0]["name"] == "catalog" and refs[0]["weight"] == 100, refs
        responses = [entry() for _ in range(15)]
        assert set(responses) == {(version, config)}, responses
        result.update(route=refs, requests=len(responses))
    emit("stable-verified", app=app, **result)


def lifecycle_controls(manager):
    from jsonschema import Draft202012Validator as Schema
    manager.send("tools/list", {})
    advertised = manager.receive()["tools"]
    tool, = [t for t in advertised if t["name"] == "app_control"]
    assert len(advertised) == 16
    request, response = Schema(tool["inputSchema"]), Schema(tool["outputSchema"])
    subset = http("apps", token=os.environ["AGENTCD_BACKUP_FILE"])
    assert [i["target"]["app"] for i in subset["items"]] == ["catalog"]
    http(api("shipping"), token=os.environ["AGENTCD_BACKUP_FILE"], status=403)
    hidden = http("apps", token=os.environ["AGENTCD_DENIED_FILE"])
    assert not hidden["items"], hidden
    first = http("apps?limit=1")
    second = http("apps?limit=1&after=" + first["next"])
    assert len(first["items"]) == len(second["items"]) == 1 and "next" not in second
    app = "catalog"
    registered = get("deliveryapplication", "shop.catalog")
    replace = ("replace", "--dry-run=server", "-f", "-")
    kube(*replace, data=json.dumps(registered))
    registered["spec"]["versions"][0]["image"] = "agentcd-orders:retagged"
    rejected = command("kubectl", *replace, data=json.dumps(registered), fail=False)
    assert rejected.returncode and "spec.versions" in rejected.stderr, rejected
    for field, invalid in (("decisionTimeoutSeconds", 0), ("maxReplicas", 0), ("onDecisionTimeout", "approve")):
        spec = get("deliveryapplication", "shop.catalog")
        spec["spec"]["risk"][field] = invalid
        rejected = command("kubectl", *replace, data=json.dumps(spec), fail=False)
        assert rejected.returncode and field in rejected.stderr, rejected
    p = plan(app, "v1")
    assert p["allowed"], p["findings"]
    original = describe(app)
    assert "stable" not in original["state"]
    for mode in ["suspended", "archived", "active"]:
        body = {"target": target(app), "mode": mode, "reason": "maintenance test " + mode,
                "appDigest": describe(app)["appDigest"]}
        key = request_id("manage")
        args = {**body, "requestId": key}
        request.validate(args)
        done = manager.call("app_control", args)
        response.validate(done)
        assert not done["replayed"] and done["runState"] == "Completed" and describe(app)["state"]["mode"] == mode
        replay = http("apps/control", body, key)
        assert replay["replayed"] and replay["runId"] == done["runId"]
        if mode != "active":
            assert http(api(app, "/plan?releaseVersion=v1"), status=409)["error"]["code"] == "APP_INACTIVE"
    old = {"target": target(app), "releaseVersion": "v1", "previewDigest": p["previewDigest"]}
    assert http("releases", old, request_id("old"), status=409)["error"]["code"] == "PREVIEW_STALE"
    old = {"target": target(app), "mode": "suspended", "reason": "stale", "appDigest": original["appDigest"]}
    assert http("apps/control", old, request_id("old"), status=409)["error"]["code"] == "APP_STALE"
    bad = {"target": target(app), "action": {"type": "scale", "name": "catalog-blue", "replicas": 0}}
    assert http("operations", bad, request_id("raw"), status=409)["error"]["code"] == "MANAGED_APPLICATION"
    assert not http(api(app, "/releases"))["items"]
    emit("lifecycle-controls", immutableArtifact=True, visibleToBackup=1, visibleToUnprivileged=0,
         role="management", validated="app_control", crossProtocolReplays=3,
         modes=["suspended", "archived", "active"], stalePreviewRejected=True, directWriteRejected=True)


def submit(client, app, version):
    p = plan(app, version)
    assert p["allowed"], p["findings"]
    args = {"requestId": request_id("release"), "target": target(app),
            "releaseVersion": version, "previewDigest": p["previewDigest"]}
    accepted = client.call("release_submit", args)
    rid = accepted["runId"]
    replay = http("releases", {k: v for k, v in args.items() if k != "requestId"}, args["requestId"])
    assert replay["replayed"] and replay["runId"] == rid
    return rid


def gate(rid):
    data = wait(rid, predicate=lambda d: d["runState"] in ("WaitingDecision", "Failed", "Paused", "Completed", "Cancelled"),
                seconds=150)
    assert data["runState"] == "WaitingDecision", (data["runState"], data["run"]["release"], data["run"]["steps"][-1:])
    assert data["decisionDeadline"] == data["run"]["release"]["protection"]["deadline"]
    return data


def approve(client, data, *, expect_error=False):
    """Scripted regression verdict. The independent AI trial uses its own Prometheus client."""
    rid = data["runId"]
    current, = [x for x in data["run"]["steps"] if x["state"] == "Waiting" and x["type"] == "decision"]
    summary = client.call("run_context", {"runId": rid, "until": "action", "waitSeconds": 2})
    assert summary["reason"] == "decision" and not summary["timedOut"]
    action = next(x for x in summary["actions"] if x["tool"] == "run_decide")
    rule = action["choiceInputs"]["continue"]
    assert action["available"] and set(rule["required"]) == {"reason", "evidenceRefs"}
    assert summary["stageReadyAt"] == data["stageReadyAt"] and summary["decisionDeadline"] == current["deadline"]
    assert timestamp_ns(data["stageReadyAt"]) <= timestamp_ns(current["startedAt"]) < timestamp_ns(current["deadline"])
    assert current["stepId"] == "review" + str(summary["configuredTrafficPercent"])
    if data["run"]["release"]["strategy"] == "canary":
        assert summary["routeAcceptedAt"] == summary["stageReadyAt"]
    ref = "fixture/" + rid + "/" + current["stepId"]
    offered = {**action["arguments"], "businessVerdict": "Passed", "decision": "continue",
               "reason": "Explicit pass from the automated regression fixture.", "evidenceRefs": [ref]}
    assert offered["stepId"] == current["stepId"] and offered["businessVerdict"] == "Passed"
    reply = client.call("run_decide", offered, error=expect_error)
    if expect_error:
        return reply["error"]["code"]
    assert reply["cursor"] and "run" not in reply
    return {"step": current["stepId"], "evidence": ref, "stageReadyAt": summary["stageReadyAt"]}


def promote(client, app, version, restart=False):
    previous = stable(app)
    rid = submit(client, app, version)
    receipts = []
    stages = 3 if previous and app == "catalog" else 1
    for i in range(stages):
        data = gate(rid)
        if i == 0 and restart:
            before = data["run"]["release"]
            pods = restart_service()
            data = gate(rid)
            after = data["run"]["release"]
            assert {k: v for k, v in after.items() if k != "protection"} == {
                k: v for k, v in before.items() if k != "protection"}
            assert after["protection"]["deadline"] == before["protection"]["deadline"]
            emit("managed-restart", runId=rid, serverPods=pods, unchangedBinding=True)
            control(data, "takeover")
            held = wait(rid, mode="Delegated")
            action = {"type": "scale", "name": "catalog-green", "replicas": 1}
            denied = http("operations", {"runId": rid, **versions(held), "action": action}, request_id(), status=409)
            assert denied["error"]["code"] == "MANAGED_APPLICATION"
            pos = {"stepId": "review25", "iteration": 1}
            control(held, "handback", resumeAt={"stepId": "$end", "iteration": 1}, status=422)
            control(held, "handback", resumeAt=pos)
            wait(rid, mode="Managed")
            data = gate(rid)
            assert data["run"]["release"]["protection"]["deadline"] == before["protection"]["deadline"]
        assert stable(app) == previous
        receipts.append(approve(client, data))
    done = wait(rid, predicate=lambda x: "endedAt" in x["run"], seconds=130)
    rel = done["run"]["release"]
    assert rel["result"] == "Promoted" and rel["promotedAt"] == done["run"]["endedAt"], rel
    assert done["outcome"] == rel["finalOutcome"]
    out = done["outcome"]
    assert out["deliveryOutcome"] == "Promoted" and out["businessVerdict"] == "Passed" and out["verdictSource"] == "ExternalAgent"
    assert out["stableVersion"] == version and out["resourceVerification"] == "Passed"
    assert out.get("previousVersion") == previous and out["durationSeconds"] >= 0
    assert [h["evidenceRefs"][0] for h in done["assessmentHistory"]] == [g["evidence"] for g in receipts]
    emit("promotion", app=app, runId=rid, previous=previous, version=version, gates=receipts)
    verify(app, version)
    return rid


def restore(client, app, rid, old):
    stale = {"target": target(app), "sourceRunId": old}
    assert client.call("release_rollback", stale, error=True)["error"]["code"] == "STALE_RELEASE"
    ctx = client.call("run_context", {"runId": rid})
    assert control(ctx, "rollback", status=409)["error"]["code"] == "RELEASE_PROMOTED"
    undo, = [a["arguments"] for a in ctx["actions"] if a["tool"] == "release_rollback"]
    assert undo == {"target": target(app), "sourceRunId": rid}, undo
    start = client.call("release_rollback", undo)
    result = wait(start["runId"], predicate=lambda x: "endedAt" in x["run"], seconds=180)
    r = result["run"]
    assert r["rollback"]["state"] == "Completed" and r["release"]["result"] == "Restored", r["steps"][-1]
    outcome = result["outcome"]
    assert outcome == r["release"]["finalOutcome"] and outcome["deliveryOutcome"] == "Restored"
    assert outcome["requestedVersion"] == outcome["stableVersion"] == "v2"
    assert outcome["recovery"] == "Succeeded" and outcome["businessVerdict"] == "NotEvaluated"
    drains = [x["result"] for x in r["steps"] if x["type"] == "drain"]
    assert len(drains) == 1 and drains[0]["method"] == "gracePeriod" and drains[0]["verifiedRoute"], drains
    assert outcome["resourceVerification"] == "Passed" and outcome["previousVersion"] == "v3"
    emit("historical-rollback", app=app, runId=r["runId"], source=rid, outcome=outcome, grace=drains[0])
    verify(app, "v2")


def reject_fixture(client, version, verdict):
    rid = submit(client, "catalog", version)
    data = gate(rid)
    rollback, = [x for x in data["actions"] if x["tool"] == "release_rollback"]
    assert rollback["arguments"]["stepId"] == "review25"
    client.call("release_rollback", {**rollback["arguments"], "businessVerdict": verdict,
                                     "reason": "Regression fixture rejected this stage.",
                                     "evidenceRefs": ["fixture/" + rid + "/rejected"]})
    result = wait(rid, predicate=lambda x: "endedAt" in x["run"], seconds=180)
    out = result["outcome"]
    assert out["deliveryOutcome"] == "Restored" and out["stableVersion"] == "v4" and out["requestedVersion"] == version
    assert out["businessVerdict"] == verdict and out["verdictSource"] == "ExternalAgent"
    assert out["recovery"] == "Succeeded" and out["resourceVerification"] == "Passed"
    assert not any(a["stepId"] == "traffic50" for a in result["run"]["steps"])
    emit("external-rejection", runId=rid, candidate=version, outcome=out)
    verify("catalog", "v4")


def pause_and_retry(client):
    # The operator sets a pause-only policy before scheduling. Change one
    # candidate field out of band to test the resumption of a partial undo.
    guard()
    app = "catalog"
    candidate = describe(app)["nextSlot"]["deployment"]
    patch = ("-n", "agentcd", "patch", "deliveryapplication", "shop.catalog", "--type=merge", "-p")
    scale = ("-n", "shop", "scale", "deployment/" + candidate)
    kube(*patch, '{"spec":{"risk":{"onDecisionTimeout":"pause","decisionTimeoutSeconds":6}}}')
    try:
        rid = submit(client, app, "v7")
        held = wait(rid, state="Paused", mode="Suspended", seconds=150)
        alarm = held["run"]["release"]["incident"]
        assert alarm["code"] == "DECISION_TIMEOUT" and alarm["action"] == "pause", alarm
        assert control(held, "resume", status=409)["error"]["code"] == "CIRCUIT_OPEN"
        assert not any(a["stepId"] == "traffic50" for a in held["run"]["steps"])
        kube(*scale, "--replicas=3")
        try:
            control(held, "rollback")
            failure = wait(rid, state="Failed", seconds=150)
            r = failure["run"]
            cursor = r["rollback"]["cursor"]
            assert r["rollback"]["state"] == "Failed" and cursor > 0, r["rollback"]
            assert r["steps"][-1]["code"] == "RESOURCE_DRIFT", r["steps"][-1]
            assert r["release"]["result"] == "RecoveryRequired"
            assert failure["outcome"]["deliveryOutcome"] == "RecoveryRequired"
            assert failure["outcome"]["requiresAction"] and failure["outcome"]["recovery"] == "Failed"
            assert failure["outcome"]["resourceVerification"] == "NotVerified" and failure["outcome"]["businessVerdict"] == "NotEvaluated"
            events = client.call("agent_inbox", {**target(app), "after": "start", "limit": 100})["items"][0]["events"]
            types = [e["type"] for e in events if e["runId"] == rid]
            for required in ("run.intervention_required", "release.recovery_required", "recovery.failed"):
                assert types.count(required) == 1, types
            assert describe(app)["state"]["recoveryRunId"] == rid
            locked = http(api(app, "/plan?releaseVersion=v5"), status=409)
            assert locked["error"]["code"] == "RECOVERY_REQUIRED", locked
            assert entry() == ("v4", "catalog-v4")
            generation = get("httproute", "catalog-entry", "shop")["metadata"]["generation"]
            pods = restart_service()
            assert describe(app)["state"]["recoveryRunId"] == rid
        finally:
            kube(*scale, "--replicas=2")
        current = wait(rid, state="Failed")
        assert current["run"]["rollback"]["cursor"] == cursor
        pending = client.call("agent_inbox", {**target(app), "view": "pending"})["items"][0]["pending"]
        assert any(x["runId"] == rid and x["type"] == "recovery" for x in pending)
        assert current["outcome"] == failure["outcome"]
        control(current, "rollback")
        done = wait(rid, state="Completed", seconds=150)["run"]
        assert done["release"]["result"] == "Restored"
        outcome = done["release"]["finalOutcome"]
        assert outcome["deliveryOutcome"] == "Restored" and outcome["recovery"] == "Succeeded"
        assert outcome["businessVerdict"] == "NotEvaluated" and not outcome["requiresAction"]
        assert not client.call("agent_inbox", {**target(app), "view": "pending"})["items"]
        assert done["rollback"]["cursor"] == len(done["rollback"]["operations"])
        assert get("httproute", "catalog-entry", "shop")["metadata"]["generation"] == generation
        emit("paused-recovery", runId=rid, incident=alarm["code"], action=alarm["action"],
             failure="RESOURCE_DRIFT", recoveryLocked=True, cursor=cursor, restarted=pods,
             finalCursor=done["rollback"]["cursor"], routeGeneration=generation, restored="v4")
    finally:
        kube(*patch, '{"spec":{"risk":{"onDecisionTimeout":"rollback","decisionTimeoutSeconds":300}}}')
    verify(app, "v4")


def main():
    guard()
    with contextlib.closing(Stdio("management")) as manager:
        lifecycle_controls(manager)
    with contextlib.closing(Stdio()) as client:
        for app in ("catalog", "shipping"):
            promote(client, app, "v1")
            two = promote(client, app, "v2", restart=app == "catalog")
            three = promote(client, app, "v3")
            restore(client, app, three, two)
            promote(client, app, "v4")
            first = http(api(app, "/releases?limit=2"))
            rest = http(api(app, "/releases?after=" + first["next"]))
            history = first["items"] + rest["items"]
            assert [i["result"] for i in history] == ["Promoted", "Restored", "Promoted", "Promoted", "Promoted"]
            assert [i["candidate"]["version"] for i in history] == ["v4", "v3", "v3", "v2", "v1"]
            assert len({x["runId"] for x in history}) == 5
            emit("release-chain", app=app, versions=["v1", "v2", "v3", "rollback-v2", "v4"],
                 history=[x["runId"] for x in reversed(history)])
        reject_fixture(client, "v6", "Inconclusive")
        reject_fixture(client, "v7", "Failed")
        # Re-plan with a retained immutable ConfigMap after an automatic restore.
        retry = plan("catalog", "v6")
        assert retry["allowed"] and all(x["action"]["type"] != "config" for x in retry["plan"]["steps"])
        emit("immutable-retry", version="v6", reusedConfig=True)
        pause_and_retry(client)


if __name__ == "__main__":
    main()
