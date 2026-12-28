"""Real cold-node restore, delivery recovery and four independently authorized actors in isolated Kind."""
from contextlib import closing
import json
import os
from pathlib import Path
import tempfile
import time

from disaster import disposable
from harness import run, Stdio, cli, command, emit, get, http, kube, refresh_request_tag, request_id, versions, wait, wait_for
from lifecycle import describe, gate, plan
from notifications import receiver
from platform_acceptance import apply, patch, validate, validated_responses
from platform_receivers import address, bridge, certificate, collector, configure_collector, publish, registry, secret
from platform_signals import records
from leadership import await_replacement, leader, restart_service

T = {"namespace": "shop", "app": "shipping"}
NAME = "shop/shipping"
PREFIX = "system:serviceaccount:shop:"
BACKUP = PREFIX + "orders-backup"


def actor(path):
    return {**os.environ, "AGENTCD_TOKEN_FILE": str(path)}


def node(worker, *args, data=None):
    assert worker in [disposable() + suffix for suffix in ("-worker", "-worker2")]
    return command("bash", "-ec", 'source scripts/docker.sh; docker_local exec -i "$@"',
                   "fixture", worker, *args, data=data).stdout


def change_window(start=-1, end=2):
    def stamp(hours):
        return time.strftime("%H:%M", time.gmtime(time.time() + hours * 3600))
    return {"mode": "dual", "startUTC": stamp(start), "endUTC": stamp(end), "ttlSeconds": 600}


def route(destination):
    secret("agentcd-event-webhook", {"destination.json": json.dumps({
        **destination, "targets": [T], "maxAttempts": 2, "maxPendingSeconds": 120})})


def install(folder, repo, destination, endpoint):
    cluster = disposable()
    workers = [cluster + suffix for suffix in ("-worker", "-worker2")]
    host = repo.split("/")[0]
    for worker in workers:
        node(worker, "sh", "-ec", 'd="/etc/containerd/certs.d/$1"; mkdir -p "$d"; cat > "$d/hosts.toml"',
             "test", host, data=f'server = "http://{host}"\n[host."http://{host}"]\n  capabilities = ["pull", "resolve"]\n')
    reviewers = []
    for user in ("reviewer-one", "reviewer-two"):
        kube("-n", "shop", "create", "serviceaccount", user)
        path = folder / user
        path.touch(mode=0o600)
        path.write_text(kube("-n", "shop", "create", "token", user, "--audience=agentcd", "--duration=1h"))
        reviewers.append(path)
    images = {v: publish(repo, v, v) for v in ("v1", "v2", "v3")}
    manifests = kube("create", "--dry-run=client", "-o", "json", "-f", "examples/applications/shipping.yaml")
    app, end = json.JSONDecoder().raw_decode(manifests)
    policy = json.loads(manifests[end:])
    spec = app["spec"]
    spec["versions"] = spec["versions"][:3]
    for v in spec["versions"]:
        v["image"] = images[v["version"]]
    spec["artifactPolicy"] = {"mode": "enforce", "intervalSeconds": 5}
    spec["patrol"] = {"mode": "approval", "intervalSeconds": 5, "graceSeconds": 5}
    spec["approval"] = {"mode": "dual"}
    invalid = command("kubectl", "create", "--dry-run=server", "-f", "-", data=json.dumps(app), fail=False)
    assert invalid.returncode and "change window" in invalid.stderr, invalid.stderr[:250]
    spec["approval"] = change_window()
    rule = policy["spec"]["rules"][0]
    rule["images"] = [repo + "@sha256:*"]
    rule["subjects"].append(BACKUP)
    rule["actions"].extend(["delivery", "coordinate", "repair", "propose", "approve"])
    policy["spec"]["rules"].append({"subjects": [PREFIX + p.name for p in reviewers],
                                    "namespaces": ["shop"], "apps": ["shipping"],
                                    "actions": ["read", "approve", "subscribe"]})
    apply(policy)
    apply(app)
    route(destination)
    configure_collector(folder, "grpc", endpoint)
    secret("agentcd-registry", {"sources.json": json.dumps({"sources": [
        {"target": T, "repository": repo, "verifyOnly": True, "plainHTTP": True}]})})
    old = leader()
    command("bash", "deploy/install.sh", timeout=210, env={**os.environ,
            "AGENTCD_CLUSTER_ID": cluster, "AGENTCD_IMAGE": os.environ["IMAGE"],
            "AGENTCD_REGISTRY": "1", "AGENTCD_EVENT_WEBHOOK": "1",
            "AGENTCD_MAINTENANCE_INTERVAL": "5s"})
    await_replacement(old)
    refresh_request_tag()
    kube("cordon", workers[1])
    assert not any(image.split("@")[1] in node(workers[1], "ctr", "-n", "k8s.io", "content", "ls", "-q")
                   for image in images.values())
    emit("autonomy-install", pinned=len(images), reviewOnly=len(reviewers), invalidDualRejected=True, coldWorker=True)
    return reviewers, workers, images


def checked(client, op, args):
    response = client.call(op, args)
    validate(op, response)
    return response


def review(client, reviewers, proposal):
    applied = checked(client, "approval_request", proposal)
    obj = checked(client, "approval_get", T)
    assert obj["status"] == "Pending" and obj["required"] == 2 and obj["windowOpen"]
    preview = obj["proposal"]
    assert preview["previewDigest"] == proposal["previewDigest"] and preview["changes"]
    assert preview["approvalDigest"] == run(applied["runId"])["run"]["approval"]["approvalDigest"]
    args = {"mode": "approve", "approvalDigest": preview["approvalDigest"], "reason": "verified evidence and scope"}
    assert client.call("approval_review", {"target": T, **args}, error=True)["error"]["code"] == "SELF_APPROVAL"
    for i, reviewer in enumerate(reviewers):
        vote = cli("approval", "review", NAME, body=args, env=actor(reviewer))
        validate("approval_review", vote)
        assert run(vote["runId"])["run"]["approval"]["status"] == ("Approved" if i else "Pending")
        if not i:
            repeat = cli("approval", "review", NAME, body=args, env=actor(reviewer), error=True)
            assert repeat["error"]["code"] == "ALREADY_REVIEWED", repeat
    return args["approvalDigest"]


def proposal(client, reviewers, version):
    p = plan("shipping", version)
    assert p["allowed"], p["findings"]
    args = {"target": T, "releaseVersion": version, "previewDigest": p["previewDigest"]}
    assert client.call("release_submit", args, error=True)["error"]["code"] == "APPROVAL_REQUIRED"
    args["approvalDigest"] = review(client, reviewers, {**args, "mode": "release",
                                    "reason": "roll out reviewed image", "evidenceRefs": ["build/" + version]})
    return args


def webhook():
    obj = cli("webhook", "status", NAME)
    validate("webhook_status", obj)
    return obj


def deliver(client, folder, old, new):
    # Stop the second head manually during its first retry. The first head
    # already exhausted its retry budget. Both must survive leader turnover.
    before = wait_for("dead and retrying", webhook,
                      lambda x: x["deadCount"] and x["pending"] and x["delivery"].get("attempts"))
    assert before["maxPendingSeconds"] == 120 and before["maxAttempts"] == 2
    a = before["items"][0]
    assert a["attempts"] == 2 and a["event"]["hook"] == before["route"], a
    checked(client, "webhook_control", {"target": T, "mode": "isolate", "eventId": before["head"]["id"],
                                      "reason": "isolate the pending change until receiver recovery"})
    failed = wait_for("persisted failed deliveries", webhook, lambda x: not x["pending"] and x["deadCount"] >= 3)
    assert len(old[1]) >= 3 and not old[2]
    check_metrics(folder, False)
    assert checked(client, "app_inspect", {**T, "view": "diagnosis"})["delivery"]["deadCount"] == failed["deadCount"]
    old[3].set()
    origin = before["route"]
    retry = {"mode": "replay", "eventId": a["event"]["id"], "fromRoute": origin, "toRoute": origin,
             "reason": "retry one quarantined receipt"}
    validate("webhook_control", cli("webhook", "control", NAME, body=retry))
    replayed = wait_for("targeted replay", webhook, lambda x: x.get("replay", {}).get("done"))
    assert replayed["replay"]["delivered"] == 1 and set(old[2]) == {retry["eventId"]}
    remaining = {x["event"]["id"] for x in replayed["items"]}
    route(new[0])
    new[3].set()
    restart_service()
    changed = checked(client, "webhook_status", T)
    assert changed["route"] != origin and not new[1] and changed["deadCount"] == len(remaining)
    stale = client.call("webhook_control", {"target": T, **retry}, error=True)
    assert stale["error"]["code"] == "ROUTE_CHANGED", stale
    change = checked(client, "webhook_control", {"target": T, "mode": "migrate", "fromRoute": origin,
                   "toRoute": changed["route"], "reason": "move retained deliveries to the replacement receiver"})
    final = wait_for("route migration", webhook, lambda x: not x["deadCount"] and x["replay"].get("done"))
    assert final["replay"]["auditRunId"] == change["runId"] and set(new[2]) == remaining, final
    emit("webhook-recovery", automatic=True, isolated=True, replayed=1, migrated=len(remaining),
         auditRun=change["runId"], staleRouteDenied=True, leaderReplaced=True, originalIDs=True)


def check_metrics(folder, lag):
    def complete():
        observed = set()
        for _, metric in records(folder, "metrics", "grpc"):
            if metric["name"] == "agentcd.events.delivery_lag.duration" and lag:
                if any(int(pt["count"]) for pt in metric["histogram"]["dataPoints"]):
                    return True
            if metric["name"].startswith("agentcd.events.webhook."):
                if any(int(pt["asInt"]) > 0 for pt in metric["gauge"]["dataPoints"]):
                    observed.add(metric["name"].split(".")[-1])
        return not lag and {"pending", "oldest", "dead"}.issubset(observed)
    wait_for("OTLP delivery lag" if lag else "OTLP backlog gauges", complete, bool, seconds=20)


def drain_inbox(client):
    rows = []
    for _ in range(20):
        page = checked(client, "agent_inbox", {})
        if not page["items"]:
            return rows
        item, = page["items"]
        assert item["target"] == T and "error" not in item
        rows.extend(item["events"])
        checked(client, "inbox_ack", {"target": T, "cursor": item["cursor"]})
        cli("inbox", "ack", NAME, "--cursor", item["cursor"])
    raise AssertionError("inbox did not drain")


def publish_release(client, args, reviewers, ticketed=False):
    submitted = checked(client, "release_submit", {**args, "requestId": request_id("approved")})
    rid = submitted["runId"]
    assert checked(client, "approval_get", T)["status"] == "Consumed"
    waiting = gate(rid)
    seen = drain_inbox(client)
    assert any(x["type"] == "release.waiting_decision" and x["runId"] == rid for x in seen), seen
    diagnosis = checked(client, "app_inspect", {**T, "view": "diagnosis"})
    current, = diagnosis["run"]["reviews"]
    assert current["status"] == "Pending" and current["required"] == 2
    assert current["deadline"] == waiting["decisionDeadline"]
    assert not http("inbox", token=os.environ["AGENTCD_DENIED_FILE"])["items"]
    prior, = cli("agent", "inbox", env=actor(reviewers[0]))["items"]
    assert prior["acknowledged"] == 0
    old = current

    # A suggestion can require another tool set even when the identity is
    # authorized to vote. The model must know this before trying the action.
    with closing(Stdio(env=actor(reviewers[0]))) as core, closing(Stdio("approval", env=actor(reviewers[0]))) as approver:
        for adapter, enabled in ((core, False), (approver, True)):
            context = checked(adapter, "run_context", {"runId": rid})
            review, = [a for a in context["actions"] if a["tool"] == "run_review"]
            assert review["requiresRole"] == "approval" and review["available"] is enabled
            assert set(review["required"]) == {"mode", "reason", "evidenceRefs"}
            assert review["arguments"]["approvalDigest"] == current["approvalDigest"]
            page, = checked(adapter, "agent_inbox", {**T, "view": "actionable"})["items"]
            pending, = [w for w in page["pending"] if w["tool"] == "run_review"]
            assert pending["runId"] == rid and pending["deadline"] == current["deadline"]
            assert pending["requiresRole"] == "approval" and pending["available"] is enabled
    with closing(Stdio()) as core:
        for adapter, enabled in ((core, False), (client, True)):
            actions = checked(adapter, "run_context", {"runId": rid})["actions"]
            action, = [a for a in actions if a["tool"] == "run_coordinate"]
            assert action["requiresRole"] == "collaboration" and action["available"] is enabled
            assert not any("continue" in a.get("choices", []) for a in actions)
    emit("action-visibility", runId=rid, core=["review-unavailable", "coordinate-unavailable"],
         extensions=["approval", "collaboration"], gateBound=True)

    def decision(g):
        return {"stepId": g["stepId"], "iteration": g["iteration"], "evidenceRefs": ["fixture/review/" + g["approvalDigest"]],
                "reason": "independent regression verdict"}

    def vote(data, review, reviewer):
        answer = cli("run", "review", rid, body={**versions(data), **decision(review), "mode": "approve",
                     "approvalDigest": review["approvalDigest"]}, env=actor(reviewer))
        validate("run_review", answer)

    vote(waiting, current, reviewers[0])
    with closing(Stdio("approval", env=actor(reviewers[0]))) as voter:
        assert not checked(voter, "agent_inbox", {**T, "view": "actionable"})["items"]
    denied = client.call("run_decide", {"runId": rid, **versions(waiting), **decision(current),
                         "decision": "continue", "businessVerdict": "Passed"}, error=True)
    assert denied["error"]["code"] == "APPROVAL_REQUIRED", denied
    executor = os.environ["AGENTCD_TOKEN_FILE"]
    if ticketed:
        idle = checked(client, "run_context", {"runId": rid, "cursor": run(rid)["cursor"], "waitSeconds": 1})
        assert idle["timedOut"] and idle["decisionDeadline"] == current["deadline"]
        assert idle["reviews"][0]["votes"][0]["evidenceRefs"] == decision(current)["evidenceRefs"]
        assert not any(x["type"] == "release.waiting_decision" and x["runId"] == rid for x in drain_inbox(client))
        claim = waiting
        for mode in ("claim", "renew", "offer", "withdraw", "release", "claim"):
            extra = {"assignee": BACKUP} if mode == "offer" else {}
            if mode in ("claim", "renew"):
                extra["leaseSeconds"] = 120
            claim = checked(client, "run_coordinate", {"runId": rid, **versions(claim), "mode": mode,
                             "reason": "reserve and rotate the on-call operator", **extra})
        offered = cli("run", "coordinate", rid, body={**versions(claim), "mode": "offer",
                      "reason": "handoff to the standby", "assignee": BACKUP})
        validate("run_coordinate", offered)
        executor = os.environ["AGENTCD_BACKUP_FILE"]
        waiting = http(f"runs/{rid}/coordination", {**versions(offered), "mode": "accept",
                       "reason": "verified the release context"}, request_id("accept"), token=executor)
        validate("run_coordinate", waiting)
        assert run(waiting["runId"])["run"]["control"]["holder"] == BACKUP
        stale = client.call("run_coordinate", {"runId": rid, **versions(offered), "mode": "release",
                            "reason": "lost race"}, error=True)
        assert stale["error"]["code"] == "CONTROL_CHANGED", stale
        context = checked(client, "run_context", {"runId": rid})
        current, = context["reviews"]
        assert current["approvalDigest"] != old["approvalDigest"] and current["deadline"] == old["deadline"]
        assert not current.get("votes")
        previous = {**versions(waiting), **decision(old), "mode": "approve", "approvalDigest": old["approvalDigest"]}
        refused = cli("run", "review", rid, body=previous, env=actor(reviewers[1]), error=True)
        assert refused["error"]["code"] == "APPROVAL_STALE", refused
        vote(waiting, current, reviewers[0])
    vote(waiting, current, reviewers[1])
    ctx = checked(client, "run_context", {"runId": rid})
    assert ctx["reviews"][0]["status"] == "Approved"
    http(f"runs/{rid}/decisions", {**versions(waiting), **decision(current),
        "decision": "continue", "businessVerdict": "Passed"}, request_id("pass"), token=executor)
    done = wait(rid, predicate=lambda d: d["runState"] == "Paused" or "endedAt" in d["run"], seconds=150)
    rel = done["run"]["release"]
    assert rel["result"] == "Promoted", (rel["result"], done["run"]["steps"][-1])
    assert len(rel["approval"]["votes"]) == 2 and rel["approval"]["consumedBy"] == rid
    assert describe("shipping")["state"]["stable"]["runId"] == rid
    assert cli("app", "inspect", NAME, "--view", "live")["stableVerified"]
    emit("dual-reviewed-release", runId=rid, version=args["releaseVersion"], handoff=ticketed, reviewers=2,
         insufficientVotesBlocked=True, gateApproval=current["approvalDigest"], backlogProcessed=len(seen),
         staleApprovalDenied=ticketed, freshVotesAfterHandoff=ticketed)
    return rid


def reviewed_repair(client, reviewers):
    prior = describe("shipping")["state"]
    slot = prior["stable"]["slot"]["deployment"]
    kube("-n", "shop", "scale", "deployment/" + slot, "--replicas=3")
    kube("-n", "shop", "rollout", "status", "deployment/" + slot, "--timeout=60s")
    diff = checked(client, "app_repair", {"target": T, "mode": "preview"})
    assert diff["allowed"] and any(d["field"] == "replicas" for d in diff["differences"]), diff
    change = {"target": T, "mode": "apply", "previewDigest": diff["previewDigest"], "reason": "restore the stable replica count"}
    assert client.call("app_repair", change, error=True)["error"]["code"] == "APPROVAL_REQUIRED"
    digest = review(client, reviewers, {**change, "mode": "repair", "evidenceRefs": [diff["stableRunId"]]})
    started = checked(client, "app_repair", {**change, "approvalDigest": digest})
    done = wait(started["runId"], predicate=lambda d: "endedAt" in d["run"], seconds=90)
    assert done["runState"] == "Completed", done["run"].get("repair")
    assert cli("app", "repair", NAME, "--mode", "preview")["status"] == "Healthy"
    assert describe("shipping")["state"]["generation"] == prior["generation"]
    assert get("deployment", slot, "shop")["spec"]["replicas"] == 2
    emit("dual-reviewed-repair", runId=started["runId"], restoredReplicas=2, generationPreserved=True)


def test_loss(client, folder, images):
    def observed():
        return cli("app", "inspect", NAME, "--view", "live").get("lastReadiness", {})
    report = checked(client, "rollback_readiness", {**T, "releaseVersion": "v3"})
    assert report["ready"] and report["rollbackReady"], report
    assert {r["role"]: r["version"] for r in report["checks"]} == {
        "stable": "v2", "rollback": "v1", "candidate": "v3"}
    wait_for("recorded restore readiness", observed, lambda x: x.get("rollbackReady"))
    p = plan("shipping", "v3")
    assert p["allowed"], p["findings"]
    digest = images["v1"].split(":")[-1]
    blob = folder / "registry-data/docker/registry/v2/blobs/sha256" / digest[:2] / digest / "data"
    moved = blob.with_name("offline")
    blob.rename(moved)
    try:
        bad = cli("rollback", "readiness", NAME)
        assert not bad["ready"] and not bad["rollbackReady"], bad
        assert bad["rollbackReason"] == "ROLLBACK_ARTIFACT_UNAVAILABLE"
        assert not plan("shipping", "v3")["allowed"]
        refused = client.call("release_submit", {"target": T, "releaseVersion": "v3",
                              "previewDigest": p["previewDigest"]}, error=True)
        assert refused["error"]["code"] == "MANIFEST_UNAVAILABLE", refused
        wait_for("periodic loss detected", observed, lambda x: x.get("rollbackReason") == bad["rollbackReason"])
    finally:
        moved.rename(blob)
    wait_for("periodic readiness restored", observed, lambda x: x.get("rollbackReady"))
    statuses = [x["status"] for x in drain_inbox(client) if x["type"] == "application.rollback_changed"]
    assert statuses[-2:] == ["Unavailable", "Ready"], statuses
    emit("periodic-readiness", role="rollback", lost="v1", blocked="v3", recovered=True, transitions=statuses)


def cold_restore(client, rid, workers, images):
    warm, cold = workers
    pin = images["v1"]
    manifest = pin.split("@")[1]
    patch("deliveryapplication", "shop.shipping", {"approval": change_window(2, 3)})
    assert not cli("approval", "get", NAME)["windowOpen"]
    kube("cordon", warm)

    def pods():
        return [p for p in get("pods", ns="shop")["items"] if p["spec"]["containers"][0]["image"] == pin]
    prior = pods()
    assert len(prior) == 2 and all(p["spec"]["nodeName"] == warm for p in prior)
    kube("-n", "shop", "delete", "pod", *(p["metadata"]["name"] for p in prior))
    wait_for("rollback pods pending", pods, lambda ps: len(ps) == 2 and all(not x["spec"].get("nodeName") for x in ps))
    assert manifest not in node(cold, "ctr", "-n", "k8s.io", "content", "ls", "-q")
    undo = {"target": T, "sourceRunId": rid}
    restore = client.call("release_rollback", undo)["runId"]
    failed = wait(restore, "Failed", seconds=80)
    assert failed["run"]["steps"][-1]["code"] == "INSUFFICIENT_BACKENDS", failed["run"]["steps"][-1]
    assert describe("shipping")["state"]["stable"]["version"] == "v2"
    assert describe("shipping")["state"]["recoveryRunId"] == restore
    kube("uncordon", cold)
    ready = wait_for("fresh pull on cold worker", pods, lambda ps: len(ps) == 2 and all(
        x["spec"].get("nodeName") == cold and x["status"].get("containerStatuses", [{}])[0].get("ready")
        for x in ps), seconds=90)
    assert manifest in node(cold, "ctr", "-n", "k8s.io", "content", "ls", "-q")
    runtime = [x["status"]["containerStatuses"][0]["imageID"] for x in ready]
    assert all(manifest in image for image in runtime), runtime
    client.call("release_rollback", {"runId": restore, **versions(failed)})
    result = wait(restore, "Completed", seconds=150)
    assert result["run"]["release"]["result"] == "Restored"
    assert describe("shipping")["state"]["stable"]["version"] == "v1"
    assert cli("app", "inspect", NAME, "--view", "live")["stableVerified"]
    report = checked(client, "rollback_readiness", T)
    assert report["ready"] and not report["rollbackReady"] and report["rollbackReason"] == "NO_PREVIOUS_VERSION", report
    emit("cold-node-rollback", runId=restore, closedWindow=True, cacheBefore=False, liveDigest=manifest,
         nodes=2, replicas=len(runtime), blockedWhileUnready=True, retried=True, stable="v1")


def lost_config(client):
    # After rollback, remove and recreate a fixture ConfigMap with identical
    # bytes. It must never be accepted as the bound immutable resource.
    config = get("configmap", "shipping-v1", "shop")
    kube("-n", "shop", "delete", "configmap", "shipping-v1")
    report = checked(client, "rollback_readiness", T)
    assert not report["ready"] and report["checks"][0]["configStatus"] == "CONFIG_MISSING", report
    config["metadata"] = {"namespace": "shop", "name": "shipping-v1"}
    apply(config)
    report = checked(client, "rollback_readiness", T)
    assert not report["ready"] and report["checks"][0]["configStatus"] == "CONFIG_OWNERSHIP_CHANGED", report
    emit("config-readiness", missing=True, recreatedUIDRejected=True)


def acceptance():
    host = bridge()
    with tempfile.TemporaryDirectory() as temp:
        folder = Path(temp)
        endpoint = address(host)
        tls = certificate(folder, host)
        with registry(folder, host) as repo, collector(folder, {"grpc": endpoint}, tls), \
                receiver("shipping", False) as old, receiver("shipping", False) as new:
            reviewers, workers, images = install(folder, repo, old[0], endpoint)
            with closing(Stdio("all")) as client:
                first = proposal(client, reviewers, "v1")
                deliver(client, folder, old, new)
                publish_release(client, first, reviewers)
                second = publish_release(client, proposal(client, reviewers, "v2"), reviewers, ticketed=True)
                check_metrics(folder, True)
                emit("backlog-otlp", positive=["pending", "oldest", "dead", "delivery_lag.duration"])
                reviewed_repair(client, reviewers)
                test_loss(client, folder, images)
                cold_restore(client, second, workers, images)
                lost_config(client)


if __name__ == "__main__":
    acceptance()
    emit("role-response-schemas", tools=sorted(validated_responses))
