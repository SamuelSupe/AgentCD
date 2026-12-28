"""0.9 lifecycle acceptance, restricted to the disposable single-node Kind harness."""
from contextlib import closing
from hashlib import sha256
import json
import os
from pathlib import Path
import tempfile
import time
import urllib.request

from bootstrap_protection import patch_risk, restored
from disaster import disposable, management, scale, verify_records
from harness import (Stdio, cli, command, emit, get, http, kube, refresh_request_tag, wait, wait_for)
from lifecycle import approve, describe, gate, submit, target, verify
from notifications import receiver
from platform_acceptance import validate
from platform_receivers import bridge, publish, registry, secret
from leadership import await_replacement, leader

CAT = target("catalog")
SHIP = target("shipping")
NAME = "shop/catalog"
OLD = "2021-01-01T00:00:00Z"


def digest(text):
    return sha256(text.encode()).hexdigest()


def patch(kind, name, body, ns="agentcd", status=False):
    opts = ["--subresource=status"] if status else []
    kube("-n", ns, "patch", kind, name, *opts, "--type=merge", "-p", json.dumps(body))


def create(kind, name, spec, status=None):
    data = {"apiVersion": "agentcd.io/v1alpha1", "kind": kind, "metadata": {"name": name, "namespace": "agentcd"},
            "spec": spec}
    kube("create", "-f", "-", data=json.dumps(data))
    if status is not None:
        patch(kind.lower(), name, {"status": status}, status=True)


def absent(kind, name, ns="agentcd"):
    return not kube("-n", ns, "get", kind, name, "--ignore-not-found", "-o", "name")


def replace_field(kind, name, path, value):
    ops = [{"op": "replace", "path": path, "value": value}]
    kube("-n", "shop", "patch", kind, name, "--type=json", "-p", json.dumps(ops))


def patrol(mode):
    patch("deliveryapplication", "shop.catalog", {"spec": {"patrol": {
        "mode": mode, "intervalSeconds": 5, "graceSeconds": 5}}})


def events(app="catalog"):
    items, cursor = [], "start"
    while cursor:
        page, = http(f"inbox?namespace=shop&app={app}&after={cursor}&limit=100")["items"]
        items.extend(page["events"])
        cursor = page["cursor"]
    return items


def target_state():
    return get("releasetarget", "target-" + digest(NAME)[:32])["status"]


def install(repo, destination):
    # Long history extends the default archive window. An explicit shorter
    # window and an unsupported patrol mode must fail at admission.
    for spec, valid in [
        ({"retention": {"historyDays": 730}}, True),
        ({"retention": {"historyDays": 730, "archiveDays": 365}}, False),
        ({"patrol": {"mode": "unsupported"}}, False),
    ]:
        checked = command("kubectl", "-n", "agentcd", "patch", "deliveryapplication", "shop.catalog",
                          "--dry-run=server", "--type=merge", "-p", json.dumps({"spec": spec}), fail=False)
        assert (checked.returncode == 0) == valid, checked.stderr[:256]
    emit("policy-validation", extendedHistory=True, shortArchiveRejected=True, invalidModeRejected=True)
    source = {"repository": repo, "replicas": 2, "tagPattern": "v[0-9]{3}",
              "configMap": "shipping-{version}",
              "config": {"APP_CONFIG": "shipping-{version}"}}
    retention = {"keepVersions": 12, "keepRuns": 1, "historyDays": 1, "archiveDays": 3650,
                 "warnPercent": 75, "cleanConfigs": True}
    patch("deliveryapplication", "shop.shipping", {"spec": {"retention": retention, "artifactSource": source}})
    patch("deliveryapplication", "shop.catalog", {"spec": {"retention": retention}})
    patrol("notify")
    rules = get("releasepolicy", "shop-shipping")["spec"]["rules"]
    rules[0]["actions"].append("register")
    rules[0]["images"].append(repo + "@sha256:*")
    patch("releasepolicy", "shop-shipping", {"spec": {"rules": rules}})
    kube("-n", "shop", "create", "rolebinding", "test-collect", "--clusterrole=agentcd-config-retention",
         "--serviceaccount=agentcd:agentcd")
    secret("agentcd-registry", {"sources.json": json.dumps({"sources": [
        {"target": SHIP, "repository": repo, "intervalSeconds": 5, "plainHTTP": True}]})})
    secret("agentcd-event-webhook", {"destination.json": json.dumps({**destination, "targets": [CAT]})})
    old = leader()
    command("bash", "deploy/install.sh", timeout=200, env={**os.environ,
            "AGENTCD_CLUSTER_ID": disposable(), "AGENTCD_IMAGE": os.environ["IMAGE"],
            "AGENTCD_REGISTRY": "1", "AGENTCD_EVENT_WEBHOOK": "1",
            "AGENTCD_MAINTENANCE_INTERVAL": "5s"})
    await_replacement(old)


def fill(repo):
    image = publish(repo, "v000", "v1")
    addr, path = repo.split("/", 1)
    url = f"http://{addr}/v2/{path}/manifests/"
    client = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    req = urllib.request.Request(url + "v000", headers={
        "Accept": "application/vnd.oci.image.manifest.v1+json, application/vnd.docker.distribution.manifest.v2+json"})
    with client.open(req, timeout=8) as res:
        payload, media = res.read(), res.headers["Content-Type"]
    for n in range(1, 285):
        req = urllib.request.Request(url + f"v{n:03d}", data=payload, method="PUT", headers={"Content-Type": media})
        with client.open(req, timeout=8) as res:
            assert res.headers["Docker-Content-Digest"] == image.split("@")[1]
    return image


def artifact_lifecycle(client, image):
    def status():
        return cli("retention", "status", "shop/shipping")
    report = wait_for("second OCI batch", status, lambda r: r["versions"]["archivedIdentities"] == 273, seconds=105)
    validate("retention_status", report)
    assert report["warning"] and report["versions"]["registered"] == 12, report
    pins = client.call("archive_list", {**SHIP, "category": "pins", "limit": 5})
    validate("archive_list", pins)
    assert len(pins["items"]) == 5 and pins["items"][0]["version"] == "v000"
    again = cli("archive", "list", "shop/shipping", "--category", "pins", "--after", pins["next"])
    assert again["items"][0]["version"] == "v005"
    sync = cli("artifact", "list", "shop/shipping")["sync"]
    assert sync["matched"] == 285 and not sync.get("error"), sync
    body = {"target": SHIP, "releaseVersion": "v000", "image": image}
    different = image.split("@")[0] + "@sha256:" + "a" * 64
    denied = client.call("artifact_register", {**body, "image": different}, error=True)
    assert denied["error"]["code"] == "ARTIFACT_CONFLICT"
    ack = client.call("artifact_register", body)
    assert ack["runState"] == "Completed"
    items = events("shipping")
    assert sum(x["type"] == "artifact.registered" for x in items) == 286
    assert sum(x["type"] == "application.capacity_warning" for x in items) == 1
    assert len({x["id"] for x in items}) == len(items)
    emit("oci-retention", matched=sync["matched"], active=12, archivedBeforeReactivation=273,
         warning=True, retagRejected=True, exactReactivation=True, events=len(items))


def delivery(client, received, applied, accept):
    keys = {"target": CAT, "subscription": "approver"}
    sub = cli("event", "subscribe", NAME, "--subscription", "approver",
              "--event-types", "release.waiting_decision,release.completed", "--cursor", "latest")
    assert sub["runState"] == "Completed"
    rid = submit(client, "catalog", "v1")
    def pending():
        page, = cli("agent", "inbox", NAME, "--subscription", "approver", "--wait-seconds", "15")["items"]
        return page
    first = wait_for("decision without run ID", pending, lambda r: r["events"], seconds=120)
    x, = first["events"]
    assert x["type"] == "release.waiting_decision" and x["runId"] == rid and x["stepId"]
    wait_for("durable negative HTTPS receipt", lambda: target_state()["feed"]["webhook"]["delivery"],
             lambda d: d.get("attempts", 0) > 0)
    old = leader()
    kube("-n", "agentcd", "delete", "pod", old.split("/")[1], "--wait=false")
    await_replacement(old)
    accept.set()
    wait_for("webhook after lost reply", lambda: target_state()["feed"]["webhook"]["delivery"],
             lambda d: d.get("ack", 0) >= x["sequence"], seconds=100)
    # The approver subscription filters events, while the webhook receives the full release stream.
    expected = [event for event in events() if event["sequence"] <= x["sequence"]]
    assert expected[0]["type"] == "release.started" and expected[-1] == x, expected
    assert list(applied.values()) == expected
    retries = [event for event in received if event["id"] == expected[0]["id"]]
    assert len(retries) >= 3 and all(event == expected[0] for event in retries)
    def batch(**params):
        response = client.call("agent_inbox", {**CAT, "subscription": "approver", **params})
        validate("agent_inbox", response)
        page, = response["items"]
        return page
    replay = batch()
    assert first == replay
    ack = {**keys, "cursor": replay["cursor"]}
    client.call("inbox_ack", ack)
    cli("inbox", "ack", NAME, "--subscription", "approver", "--cursor", replay["cursor"])
    assert not batch()["events"]
    assert http("inbox?namespace=shop&app=catalog&subscription=approver", token=os.environ["AGENTCD_BACKUP_FILE"],
                status=403)["error"]["code"] == "FORBIDDEN"
    approve(client, gate(rid))
    done = wait(rid, "Completed", seconds=120)
    assert done["run"]["release"]["result"] == "Promoted"
    final = batch()
    assert [x["type"] for x in final["events"]] == ["release.completed"]
    client.call("inbox_ack", {**keys, "cursor": final["cursor"]})
    replay = batch(after="start")
    assert len(replay["events"]) == 2 and replay["acknowledged"] == final["events"][0]["sequence"]
    client.call("event_unsubscribe", keys)
    verify("catalog", "v1")
    emit("event-delivery", release=rid, leaderChanged=True, failedThenLostReply=True,
         duplicateAck=True, filteredReplay=True, crossIdentityDenied=True)


def drift(client):
    base = describe("catalog")["state"]
    dep = base["stable"]["slot"]["deployment"]
    observed = lambda: cli("app", "repair", NAME, "--mode", "preview")
    live = observed()
    validate("app_repair", live)
    assert live["status"] == "Healthy" and live["observedVersion"] == "v1", live
    assert live["running"] == [{"image": "agentcd-orders:v1", "configMap": "catalog-v1",
                                "version": "v1", "replicas": 2, "ready": 2}], live
    patrol("ignore")
    replace_field("deployment", dep, "/spec/replicas", 1)
    time.sleep(7)
    assert not any(x["type"] == "application.drift" for x in events())
    ignored = observed()
    assert not ignored["allowed"] and ignored["mode"] == "ignore"
    patrol("notify")
    wait_for("drift event", events, lambda items: any(x["type"] == "application.drift" for x in items))
    assert not observed()["allowed"] and get("deployment", dep, "shop")["spec"]["replicas"] == 1
    patrol("approval")
    stale = client.call("app_repair", {"target": CAT, "mode": "preview"})
    assert stale["allowed"], stale
    replace_field("deployment", dep, "/spec/template/spec/containers/0/image", "agentcd-orders:v2")
    reply = client.call("app_repair", {"target": CAT, "mode": "apply", "previewDigest": stale["previewDigest"],
                        "reason": "approval of stale diff"}, error=True)
    assert reply["error"]["code"] == "PREVIEW_STALE", reply
    # Change the config reference, Service selector and dedicated Gateway route independently.
    replace_field("deployment", dep, "/spec/template/spec/containers/0/envFrom/0/configMapRef/name", "missing-drift")
    replace_field("service", "catalog", "/spec/selector/agentcd.io~1track", "green")
    replace_field("httproute", "catalog-entry", "/spec/rules/0/backendRefs/0/name", "catalog-preview")
    plan = observed()
    validate("app_repair", plan)
    fields = {d["field"] for d in plan["differences"] if d["repairable"]}
    assert {"image", "envFrom", "replicas", "selector", "rules"} <= fields and plan["allowed"], plan
    assert plan["observedImage"] == "agentcd-orders:v2" and plan["stableVersion"] == "v1"
    assert [p["operation"] for p in plan["repairSteps"]] == ["deploy", "service", "traffic"]
    assert plan["observedConfigMap"] == "missing-drift" and plan["observedReplicas"] == 1, plan
    accepted = client.call("app_repair", {"target": CAT, "mode": "apply", "previewDigest": plan["previewDigest"],
                           "reason": "restore verified v1"})
    validate("app_repair", accepted)
    rid = accepted["runId"]
    result = wait(rid, predicate=lambda out: "endedAt" in out["run"], seconds=130)
    assert result["runState"] == "Completed", result["run"]["repair"]
    verify("catalog", "v1")
    assert observed()["status"] == "Healthy" and describe("catalog")["state"] == base
    emit("drift-approval", fields=sorted(fields), staleRejected=True, runId=rid, generation=base["generation"])
    patrol("auto")
    replace_field("deployment", dep, "/spec/replicas", 3)
    view = wait_for("missing system grant", lambda: target_state()["inspection"],
                    lambda v: v["mode"] == "auto" and v.get("blocked") == "FORBIDDEN")
    assert not view["allowed"]
    rules = get("releasepolicy", "shop-catalog")["spec"]["rules"]
    rule = {**rules[0], "subjects": ["system:agentcd:repair"], "actions": ["read", "repair", "deploy", "service", "traffic"]}
    patch("releasepolicy", "shop-catalog", {"spec": {"rules": rules + [rule]}})
    auto = wait_for("durable automatic repair", lambda: target_state()["run"],
                    lambda r: r.get("subject") == "system:agentcd:repair" and "endedAt" in r, seconds=115)
    assert auto["runState"] == "Completed", auto["repair"]
    verify("catalog", "v1")
    assert describe("catalog")["state"] == base
    stream = events()
    signal = [x for x in stream if x["type"] == "application.health_changed"]
    assert signal and signal[-1]["status"] == "Healthy", signal
    assert sum(x["type"] == "application.repaired" for x in stream) == 2
    drift_events = [x for x in stream if x["type"] == "application.drift"]
    resolved = [i for i, x in enumerate(drift_events) if x["status"] == "Resolved"]
    assert len(resolved) == 2, drift_events
    for i in resolved:
        assert i and drift_events[i-1]["status"] == "Drifted"
        assert drift_events[i]["digest"] == drift_events[i-1]["digest"]
    emit("drift-automatic", runId=auto["runId"], ungrantedBlocked=True, healthEvents=len(signal),
         matchedResolutions=len(resolved),
         generationUnchanged=True, stableVerified=True)


def interrupted_repair():
    patrol("approval")
    dep = describe("catalog")["state"]["stable"]["slot"]["deployment"]
    probe = "/spec/template/spec/containers/0/readinessProbe/tcpSocket/port"
    selector = "/spec/selector/agentcd.io~1track"
    # A Service must not be switched to an unready Deployment.
    replace_field("deployment", dep, probe, 65534)
    replace_field("service", "catalog", selector, "green")
    plan = cli("app", "repair", NAME, "--mode", "preview")
    assert plan["allowed"] and plan["health"] != "Healthy", plan
    job = cli("app", "repair", NAME, "--mode", "apply", "--preview-digest", plan["previewDigest"],
              "--reason", "switch only when ready")["runId"]
    wait(job, "Running")
    old = leader()
    kube("-n", "agentcd", "delete", "pod", old.split("/")[1], "--wait=false")
    await_replacement(old)
    # Exercise the product client's bounded read retry across Service convergence.
    resumed = cli("run", "context", job, "--view", "full")
    assert resumed["runId"] == job and resumed["runState"] == "Running", resumed.get("issues")
    def track():
        return get("service", "catalog", "shop")["spec"]["selector"]["agentcd.io/track"]
    assert track() == "green"
    # New drift is outside the approved preview even after leadership changes.
    replace_field("service", "catalog", selector, "quarantine")
    failed = wait(job, "Failed")
    validate("run_context", failed)
    context = cli("run", "context", job)
    validate("run_context", context)
    assert context["actions"] == [{"requiresRole": "governance", "tool": "app_repair", "arguments": {"target": CAT, "mode": "preview"}}], context
    assert context["issues"][0]["code"] == "PREVIEW_STALE"
    assert failed["run"]["repair"]["error"] == "PREVIEW_STALE" and track() == "quarantine"
    assert [item["code"] for item in events() if item.get("runId") == job
            and item["type"] == "recovery.failed"] == ["PREVIEW_STALE"]
    replace_field("deployment", dep, probe, "http")
    kube("-n", "shop", "rollout", "status", "deployment/" + dep, "--timeout=90s", timeout=100)
    plan = cli("app", "repair", NAME, "--mode", "preview")
    fixed = cli("app", "repair", NAME, "--mode", "apply", "--preview-digest", plan["previewDigest"],
                "--reason", "new inspection after recovery failure")["runId"]
    wait(fixed, "Completed", seconds=100)
    verify("catalog", "v1")
    emit("interrupted-repair", runId=job, leaderChanged=True, unreadySwitchBlocked=True,
         staleWritePrevented=True, failureEvent=True, freshApprovalVerified=True)


def history():
    # These synthetic, already-aged records avoid changing the cluster clock.
    # Build the same deterministic revision ID as a real archived workflow.
    rid = "run-archival-test"
    rev = {"runId": rid, "revision": 1, "author": "fixture", "plan": {"steps": []}}
    name = rid + "-r1-" + digest(json.dumps(rev, separators=(",", ":")))[:12]
    ref = {"runId": rid, "subject": "fixture", "target": CAT}
    create("WorkflowRun", rid, ref)
    create("WorkflowRevision", name, rev)
    create("IncidentNotification", rid, {"id": "old", "cluster": disposable(), "runId": rid, "target": CAT,
           "stepId": "review", "code": "TIMEOUT", "action": "pause", "at": OLD},
           {"phase": "Delivered", "event": {"attempts": 1, "deliveredAt": OLD}})
    patch("workflowrun", rid, {"status": {**ref, "runState": "Completed", "createdAt": OLD,
          "endedAt": OLD, "appliedRevision": 1, "revisions": [name], "plan": {"steps": []}}}, status=True)
    wait_for("aged run collection", lambda: absent("workflowrun", rid), bool)
    wait_for("dependent records", lambda: absent("workflowrevision", name) and absent("incidentnotification", rid), bool)
    page = cli("archive", "list", NAME, "--category", "runs")
    validate("archive_list", page)
    summary = page["items"]
    assert http("runs/" + rid + "/context", status=410)["error"]["code"] == "RUN_ARCHIVED"
    assert any(x["runId"] == rid and len(x["digest"]) == 64 for x in summary)
    stable = describe("catalog")["state"]["stable"]
    assert get("workflowrun", stable["runId"])["status"]["release"]["result"] == "Promoted"
    emit("history-reclaimed", syntheticTimestamps=True, revisionRemoved=True, deliveredReceiptRemoved=True,
         summaryVerified=True, stableProtected=True)


def configs():
    def key(name):
        return "binding-" + digest("shop/ConfigMap/" + name)[:40]
    source = get("configmap", "catalog-v1", "shop")
    proof = get("resourcebinding", key("catalog-v1"))["status"]["config"]
    assert proof["marker"] and proof["digest"]
    def aged_config(name, uid=None):
        meta = {"namespace": "shop", "name": name, "labels": source["metadata"]["labels"],
                "annotations": source["metadata"]["annotations"]}
        obj = {"apiVersion": "v1", "kind": "ConfigMap", "metadata": meta,
               "immutable": True, "data": source["data"]}
        kube("create", "-f", "-", data=json.dumps(obj))
        uid = uid or get("configmap", name, "shop")["metadata"]["uid"]
        create("ResourceBinding", key(name), {"target": CAT, "resource": {"kind": "ConfigMap", "name": name}},
               {"uid": uid, "config": {**proof, "createdAt": OLD, "runId": "run-archival-test"}})

    name = "catalog-obsolete"
    aged_config(name)
    aged_config("catalog-replaced", "different-uid")
    def due():
        return get("resourcebinding", key(name))["status"]["config"].get("cleanupAfter")

    wait_for("first inventory", due, bool)
    pod = {"apiVersion": "v1", "kind": "PodTemplate",
           "metadata": {"namespace": "shop", "name": "reader"},
           "template": {"spec": {"containers": [{"name": "reader", "image": "busybox:1.36",
                                "envFrom": [{"configMapRef": {"name": name}}]}]}}}
    kube("create", "-f", "-", data=json.dumps(pod))
    wait_for("reference canceled reclaim", due, lambda d: d is None)
    assert not absent("configmap", name, "shop")
    kube("-n", "shop", "delete", "podtemplate", "reader")
    wait_for("second inventory", due, bool)
    for candidate in ["catalog-replaced", name]:
        patch("resourcebinding", key(candidate), {"status": {"config": {"cleanupAfter": OLD}}}, status=True)
    wait_for("versioned config reclaim", lambda: absent("configmap", name, "shop") and absent("resourcebinding", key(name)), bool)
    assert not absent("configmap", "catalog-replaced", "shop")
    assert not absent("resourcebinding", key("catalog-replaced"))
    assert get("configmap", "catalog-v1", "shop")["metadata"]["uid"] == source["metadata"]["uid"]
    emit("configuration-reclaimed", syntheticAgeAndBinding=True, templateProtected=True,
         replacementUIDProtected=True, orphanAndBindingRemoved=True, stableConfigUnchanged=True)


def recover_archives(folder):
    cli("event", "subscribe", NAME, "--subscription", "restart", "--cursor", "latest")
    before = events()
    cluster, old = disposable(), leader()
    path = folder / "maintenance-backup.json"
    admin = management(cluster, path)
    scale(0)
    report = json.loads(admin("backup").stdout)
    assert json.loads(admin("verify-backup").stdout) == report
    snapshot = json.loads(path.read_text())
    kinds = {r["spec"]["kind"] for r in snapshot["records"]["deliveryarchives"]}
    assert kinds == {"pins", "events", "run"}, kinds
    assert disposable() == cluster
    for kind in ["deliveryarchives", "releasetargets"]:
        kube("-n", "agentcd", "delete", kind + ".agentcd.io", "--all", "--wait=true", timeout=100)
    assert json.loads(admin("restore", "--confirm-sha256", report["sha256"]).stdout) == report
    verify_records(snapshot)
    scale(2)
    await_replacement(old)
    refresh_request_tag()
    assert events() == before
    resumed, = cli("agent", "inbox", NAME, "--subscription", "restart")["items"]
    assert resumed["acknowledged"] == before[-1]["sequence"] and not resumed["events"], resumed
    assert cli("archive", "list", NAME, "--category", "runs")["items"]
    assert cli("archive", "list", "shop/shipping", "--category", "pins")["items"]
    page, = http("inbox?namespace=shop&app=shipping&after=start&limit=100")["items"]
    assert len(page["events"]) == 100 and page["events"][0]["sequence"] == 1
    verify("catalog", "v1")
    emit("maintenance-restore", pages=report["counts"]["deliveryarchives"],
         cursorPreserved=True, replayUnchanged=True, restoredKinds=sorted(kinds))


def main():
    disposable()
    with tempfile.TemporaryDirectory() as temp, registry(Path(temp), bridge()) as repo, receiver() as hook:
        image = fill(repo)
        destination, received, applied, accept = hook
        install(repo, destination)
        with closing(Stdio("all")) as client:
            artifact_lifecycle(client, image)
            delivery(client, received, applied, accept)
            drift(client)
            interrupted_repair()
            history()
            configs()
            patch_risk({"decisionTimeoutSeconds": 8})
            rid = submit(client, "shipping", "v1")
            gate(rid)
            restored(rid)
            found = {x["type"] for x in events("shipping") if x.get("runId") == rid}
            assert {"release.circuit_opened", "release.completed"} <= found, found
            emit("circuit-stream", timeoutRollback=True, runId=rid)
        wait_for("webhook queue drained", lambda: cli("retention", "status", NAME),
                 lambda s: s["events"]["webhookPending"] == 0, seconds=120)
        validate("agent_inbox", http("inbox?namespace=shop&app=catalog&after=start&limit=100"))
        # The two lanes advance independently. Each preserves its own event order.
        urgent = {"release.circuit_opened", "recovery.failed", "release.recovery_required"}
        retained = events()
        for lane in (True, False):
            def subset(rows):
                return [row for row in rows if (row["type"] in urgent) == lane]
            assert subset(applied.values()) == subset(retained)
        assert len(applied) == len(retained)
        emit("delivery-order", attempts=len(received), unique=len(applied), sameAsReplay=True)
        recover_archives(Path(temp))


if __name__ == "__main__":
    main()
