"""Disposable adoption, CI/OCI registration, traffic rollback and OTLP acceptance."""
import base64
from contextlib import closing
from functools import cache
import json
import os
from pathlib import Path
import tempfile
import time

from disaster import disposable, management, scale, verify_records
from harness import run, Stdio, cli, command, emit, get, http, kube, request_id, wait, wait_for
from lifecycle import approve, entry, gate, stable, submit, target
from platform_receivers import (address, bridge, certificate, collector, configure, publish, registry)
from platform_signals import records, verify, wait_event
from unattended import check_warning
from leadership import await_replacement, leader, restart_service

APP = "shipping"
T = target(APP)
NAME = "shop/shipping"


@cache
def response_schemas():
    from jsonschema import Draft202012Validator as Schema
    return {op["name"]: Schema(op["outputSchema"]) for op in cli("schema", "--all")}


validated_responses = set()


def validate(name, result):
    response_schemas()[name].validate(result)
    validated_responses.add(name)


def apply(obj):
    kube("apply", "-f", "-", data=json.dumps(obj))


def patch(kind, name, spec, ns="agentcd"):
    kube("-n", ns, "patch", kind, name, "--type=merge", "-p", json.dumps({"spec": spec}))


def setup(repo):
    # A pre-existing Deployment with its own selector, environment, resources,
    # readiness probe and a differently numbered, named Service targetPort.
    app = get("deliveryapplication", "shop.shipping")["spec"]
    original = app["versions"][0]
    source = {"repository": repo, "tagPattern": "v[0-9]+", "replicas": 2,
              "configMap": "shipping-{version}",
              "config": {"APP_CONFIG": "shipping-{version}", "SIMULATED_ORDER_ACCEPTANCE": "0.999"}}
    patch("deliveryapplication", "shop.shipping", {"artifactSource": source, "versions": [original], "servicePort": 80,
                                                   "patrol": {"mode": "notify", "intervalSeconds": 5}})
    policy = get("releasepolicy", "shop-shipping")["spec"]
    rule = policy["rules"][0]
    rule["actions"].extend(["register", "adopt"])
    rule["images"] = [original["image"], repo + "@sha256:*"]
    patch("releasepolicy", "shop-shipping", policy)
    existing(APP, original, 80)


def existing(app, original, port):
    matches = {"app.kubernetes.io/name": "original-" + app}
    identity = {"name": app + "-blue", "namespace": "shop"}
    apply({"apiVersion": "v1", "kind": "ConfigMap", "immutable": True,
           "metadata": {"namespace": "shop", "name": original["configMap"]}, "data": original["config"]})
    container = {"name": "app", "image": original["image"], "imagePullPolicy": "IfNotPresent",
                 "ports": [{"containerPort": 8080, "name": "web"}],
                 "readinessProbe": {"tcpSocket": {"port": "web"}, "periodSeconds": 1},
                 "env": [{"name": "FIXTURE", "value": "keep-this-out-of-otlp"}],
                 "envFrom": [{"configMapRef": {"name": original["configMap"]}}],
                 "resources": {"requests": {"memory": "8Mi"}}}
    template = {"metadata": {"labels": {**matches, "team": "delivery"}},
                "spec": {"automountServiceAccountToken": False, "containers": [container]}}
    apply({"apiVersion": "apps/v1", "kind": "Deployment", "metadata": identity,
           "spec": {"replicas": 2, "selector": {"matchLabels": matches}, "template": template}})
    apply({"apiVersion": "v1", "kind": "Service", "metadata": {"namespace": "shop", "name": app},
           "spec": {"type": "LoadBalancer" if app == APP else "ClusterIP",
                    "selector": matches, "ports": [{"port": port, "targetPort": "web"}]}})
    kube("-n", "shop", "rollout", "status", "deployment/" + app + "-blue", "--timeout=75s", timeout=90)


def originals(app=APP):
    objects = [get("deployment", app + "-blue", "shop"), get("service", app, "shop")]
    if app == "catalog":
        objects.append(get("httproute", "catalog-entry", "shop"))
    return [(o["metadata"]["uid"], o["spec"]) for o in objects], sorted(
        p["metadata"]["uid"] for p in get("pods", ns="shop")["items"]
        if p["metadata"].get("labels", {}).get("app.kubernetes.io/name") == "original-" + app)


def check_switch(app, before):
    objects, _ = before
    uid, spec = objects[1]
    current = get("service", app, "shop")
    selector = current["spec"]["selector"]
    assert current["metadata"]["uid"] == uid and selector != spec["selector"]
    assert current["spec"] == {**spec, "selector": selector}, current["spec"]


def check_stable(version):
    env = cli("app", "inspect", NAME, "--view", "live")
    assert env["stableVerified"] and env["state"]["stable"]["version"] == version, env.get("stableIssue")
    service = get("service", APP, "shop")["spec"]
    ip = service["clusterIP"]
    assert service["ports"][0]["port"] == 80
    node = disposable() + "-control-plane"
    out = command("bash", "-ec", 'source scripts/docker.sh; docker_local exec "$1" curl -fsS --max-time 4 "$2"',
                  "test", node, "http://" + ip + ":80/shipping")
    body = json.loads(out.stdout)
    assert body["version"] == version and body["config"] == "shipping-" + version
    return env["state"]["stable"]["runId"]


def adoption(client):
    before = originals()
    assert len(before[1]) == 2
    inspection = client.call("app_inspect", {**T, "view": "live"})
    validate("app_inspect", inspection)
    candidate, = inspection["adoptionCandidates"]
    assert candidate["matchingVersions"] == ["v1"] and candidate["ready"]
    kube("-n", "shop", "label", "deployment", APP + "-blue", "agentcd.io/app=another-owner")
    try:
        conflict = client.call("app_adopt", {"target": T, "mode": "preview"}, error=True)
        assert conflict["error"]["code"] == "ADOPTION_CONFLICT" and not stable(APP)
        assert not client.call("app_inspect", {**T, "view": "live"})["adoptionCandidates"]
    finally:
        kube("-n", "shop", "label", "deployment", APP + "-blue", "agentcd.io/app-")
    # Reuse a valid Pod address. A foreign slice must still be rejected,
    # without ever adding a broken route while kube-proxy converges.
    owned = next(s for s in get("endpointslices", ns="shop")["items"]
                 if s["metadata"]["labels"].get("kubernetes.io/service-name") == APP and s["endpoints"])
    endpoint = next(e for e in owned["endpoints"] if e["conditions"]["ready"])
    extra = "shipping-external"
    apply({"apiVersion": "discovery.k8s.io/v1", "kind": "EndpointSlice", "addressType": owned["addressType"],
           "metadata": {"name": extra, "namespace": "shop", "labels": {
               "kubernetes.io/service-name": APP, "endpointslice.kubernetes.io/managed-by": "external-test"}},
           "ports": owned["ports"], "endpoints": [endpoint]})
    try:
        conflict = client.call("app_adopt", {"target": T, "mode": "preview"}, error=True)
        assert conflict["error"]["code"] == "FOREIGN_BACKEND" and not stable(APP)
    finally:
        kube("-n", "shop", "delete", "endpointslice", extra)
    old = cli("app", "adopt", NAME, "--mode", "preview")
    assert old["allowed"] and old["stable"]["version"] == "v1"
    assert originals() == before and not stable(APP)
    patch("deployment", APP + "-blue", {"revisionHistoryLimit": 8}, "shop")
    body = {"target": T, "mode": "apply", "releaseVersion": "v1", "previewDigest": old["previewDigest"],
            "reason": "bind a pre-existing service without a rollout"}
    refused = http("apps/adopt", body, request_id("stale"), status=409)
    assert refused["error"]["code"] == "PREVIEW_STALE" and not stable(APP)
    preview = client.call("app_adopt", {"target": T, "mode": "preview"})
    validate("app_adopt", preview)
    assert preview["previewDigest"] != old["previewDigest"]
    before = originals()
    body["previewDigest"] = preview["previewDigest"]
    key = request_id("adopt")
    reply = client.call("app_adopt", {**body, "requestId": key})
    validate("app_adopt", reply)
    assert reply["outcome"]["deliveryOutcome"] == "Adopted"
    again = cli("app", "adopt", "--request-id", key, body=body)
    assert again["replayed"] and again["runId"] == reply["runId"]
    assert originals() == before and check_stable("v1") == reply["runId"]
    assert client.call("app_adopt", {"target": T, "mode": "preview"}, error=True)["error"]["code"] == "ADOPTION_CONFLICT"
    emit("existing-adopted", runId=reply["runId"], podCount=2, podUIDsUnchanged=True,
         deploymentAndServiceSpecsUnchanged=True, originalNamedTargetPort="web", staleRejected=True,
         foreignOwnerRejected=True, foreignEndpointSliceRejected=True)
    return before


def ci_during_gate(client, version, image, review):
    body = {"target": T, "releaseVersion": version, "image": image}
    key = request_id("ci")
    reply = http("artifacts", body, key, status=202)
    validate("artifact_register", reply)
    assert reply["runState"] == "Completed"
    replay = client.call("artifact_register", {**body, "requestId": key})
    assert replay["runId"] == reply["runId"] and replay["replayed"]
    alt = dict(body, image=image.split("@")[0] + "@sha256:" + "e"*64)
    refused = cli("artifact", "register", body=alt, error=True)
    assert refused["error"]["code"] == "ARTIFACT_CONFLICT"
    current = gate(review["runId"])
    deadline = review["run"]["release"]["protection"]["deadline"]
    assert current["controlEpoch"] == review["controlEpoch"]
    assert current["run"]["release"]["protection"]["deadline"] == deadline
    emit("ci-during-review", release=current["runId"], registered=version, replayed=True,
         conflictRejected=True, reviewDeadlineUnchanged=True, epochUnchanged=True)


def finish(client, rid, version):
    approve(client, gate(rid))
    result = wait(rid, predicate=lambda r: r["runState"] in ("Completed", "Failed", "Paused"), seconds=120)
    assert result["run"]["release"]["result"] == "Promoted", result["run"]["steps"][-1:]
    assert check_stable(version) == rid


def exercise(client, v2, v3):
    entries = wait_for("OCI sync", lambda: client.call("artifact_list", T),
                       lambda data: any(a["image"] == v2 for a in data["items"]))
    validate("artifact_list", entries)
    pins = {x["version"]: x for x in entries["items"]}
    assert sorted(pins) == ["v1", "v2"] and pins["v2"]["origin"] == "registry", entries
    assert cli("artifact", "list", NAME)["items"] == entries["items"]
    emit("oci-synced", version="v2", image=v2, filteredNonReleaseTags=True)
    original = adoption(client)
    inspected = client.call("app_repair", {"target": T, "mode": "preview"})
    validate("app_repair", inspected)
    assert inspected["status"] == "Healthy", inspected
    live, = inspected["running"]
    assert live["version"] == "v1" and live["ready"] == live["replicas"] == 2, live
    rid = submit(client, APP, "v2")
    review = gate(rid)
    check_switch(APP, original)
    ci_during_gate(client, "v3", v3, review)
    pods = restart_service()
    resumed = gate(rid)
    assert pods[0] != pods[1] and resumed["controlEpoch"] == review["controlEpoch"]
    assert resumed["run"]["release"]["protection"]["deadline"] == review["run"]["release"]["protection"]["deadline"]
    recovered = client.call("artifact_list", T)["items"]
    assert {x["version"]: x["image"] for x in recovered if x["version"] != "v1"} == {"v2": v2, "v3": v3}
    emit("adoption-leader-recovery", release=rid, persistedPins=2, deadlineAndControlPreserved=True,
         changedLeader=True)
    finish(client, rid, "v2")
    check_switch(APP, original)
    dep = get("deployment", "shipping-green", "shop")["spec"]["template"]
    assert dep["metadata"]["labels"]["team"] == "delivery"
    assert "app.kubernetes.io/name" not in dep["metadata"]["labels"]
    assert dep["spec"]["containers"][0]["env"][0]["name"] == "FIXTURE"
    assert dep["spec"]["containers"][0]["image"] == v2
    assert dep["spec"]["containers"][0]["readinessProbe"]["tcpSocket"]["port"] == "web"
    undo = client.call("release_rollback", {"target": T, "sourceRunId": rid})
    restored = wait(undo["runId"], predicate=lambda r: r["runState"] in ("Completed", "Paused", "Failed"), seconds=120)
    assert restored["run"]["release"]["result"] == "Restored", restored["run"]["steps"][-1:]
    check_stable("v1")
    assert originals() == original
    history = client.call("release_history", T)["items"]
    assert [r["result"] for r in history] == ["Restored", "Promoted", "Adopted"], history
    emit("adopted-rollback", release=rid, restored=undo["runId"], stable="v1",
         originalUIDsAndSpecs=True, candidateTemplatePreserved=True)
    return rid, undo["runId"]


def timeout(client, repo, v2):
    v4 = publish(repo, "v4", "v4")
    publish(repo, "v2", "v3")
    entries = wait_for("retag conflict", lambda: client.call("artifact_list", T),
                       lambda data: data.get("sync", {}).get("rejected", 0) > 0
                       and any(a["image"] == v4 for a in data["items"]))
    pins = {x["version"]: x for x in entries["items"]}
    assert pins["v2"]["image"] == v2 and pins["v3"]["origin"] == "ci"
    assert pins["v4"]["image"] == v4 and entries["sync"]["error"] == "REGISTRATION_REJECTED"
    emit("retag-conflict", immutable="v2", accepted="v4", rejected=entries["sync"]["rejected"])
    patch("deliveryapplication", "shop.shipping", {"risk": {"decisionTimeoutSeconds": 8}})
    rid = submit(client, APP, "v4")
    gate(rid)
    data = wait(rid, predicate=lambda r: "endedAt" in r["run"] or r["runState"] == "Paused", seconds=140)
    rel = data["run"]["release"]
    assert rel["result"] == "Restored" and rel["incident"]["code"] == "DECISION_TIMEOUT"
    assert data["run"]["rollback"]["state"] == "Completed"
    check_stable("v3")
    check_warning(rid, rel["incident"])
    emit("adopted-app-protected", release=rid, version="v4", stable="v3", automaticRollback=True)
    return rid


def outage(client, folder, endpoints, tls):
    before = {o["metadata"]["uid"] for o in get("pods")["items"]}
    rid = submit(client, APP, "v2")
    finish(client, rid, "v2")
    # Keep the same endpoint and credentials. A new command must export on
    # the original processes without an operator restart or resubmission.
    path = folder / "reconnected"
    path.mkdir()
    with collector(path, endpoints, tls):
        def observed():
            client.call("app_adopt", {"target": T, "mode": "preview"}, error=True)
            return all(any(records(path, name, "http/protobuf")) for name in ("metrics", "traces", "logs"))
        wait_for("OTLP reconnect", observed, bool, seconds=45, interval=1)
    assert before == {o["metadata"]["uid"] for o in get("pods")["items"]}
    emit("collector-outage", release=rid, promoted="v2", samePods=True, exportResumed=True)


def setup_canary(repo, image):
    spec = get("deliveryapplication", "shop.catalog")["spec"]
    original = dict(spec["versions"][0], image=image)
    source = {"repository": repo, "tagPattern": "v[0-9]+", "replicas": 2,
              "configMap": "catalog-{version}",
              "config": {"APP_CONFIG": "catalog-{version}", "SIMULATED_ORDER_ACCEPTANCE": "0.999"}}
    patch("deliveryapplication", "shop.catalog", {"artifactSource": source, "versions": None,
                                                   "approval": {"mode": "independent"}})
    policy = get("releasepolicy", "shop-catalog")["spec"]
    policy["rules"][0]["actions"].extend(["adopt", "register", "propose"])
    policy["rules"][1]["actions"].append("approve")
    policy["rules"][0]["images"] = [repo + "@sha256:*"]
    patch("releasepolicy", "shop-catalog", policy)
    existing("catalog", original, 8080)
    route = {"parentRefs": [{"name": "shop-http"}], "hostnames": ["catalog.test"],
             "rules": [{"matches": [{"path": {"type": "PathPrefix", "value": "/catalog"}}],
                        "backendRefs": [{"name": "catalog", "port": 8080, "weight": 1}]}]}
    apply({"apiVersion": "gateway.networking.k8s.io/v1", "kind": "HTTPRoute",
           "metadata": {"namespace": "shop", "name": "catalog-entry"}, "spec": route})

    def ready():
        parents = get("httproute", "catalog-entry", "shop").get("status", {}).get("parents", [])
        return {c["type"] for p in parents for c in p["conditions"] if c["status"] == "True"}
    wait_for("existing route", ready, lambda types: types >= {"Accepted", "ResolvedRefs"})
    # Gateway status can precede data-plane convergence on a new host.
    def serving():
        try:
            return entry()
        except (OSError, AssertionError, json.JSONDecodeError):
            return None
    wait_for("existing Gateway backend", serving, lambda value: value == ("v1", "catalog-v1"))


def adopt_canary(client, repo):
    app = "catalog"
    t = target(app)
    first = publish(repo, "ci-v1", "v1")
    second = publish(repo, "ci-v2", "v2")
    def advertised():
        client.send("tools/list", {})
        return {row["name"] for row in client.receive()["tools"]}
    assert "approval_request" not in advertised()
    setup_canary(repo, first)
    assert "approval_request" in advertised()
    assert not client.call("artifact_list", t)["items"]
    grants = client.call("app_inspect", {**t, "view": "permissions"})
    assert grants["canAdoptPlan"] and grants["canRegister"]
    restricted = http("apps/shop/catalog?view=live", token=os.environ["AGENTCD_BACKUP_FILE"])
    assert "adoptionCandidates" not in restricted
    current, = client.call("app_inspect", {**t, "view": "live"})["adoptionCandidates"]
    assert current["image"] == first and current["ready"] and not current["matchingVersions"]
    missing = client.call("app_adopt", {"target": t, "mode": "preview"}, error=True)
    assert missing["error"]["code"] == "ARTIFACT_MISMATCH"
    first_pin = {"target": t, "releaseVersion": "v1", "image": current["image"]}
    rejected = cli("artifact", "register", NAME, body=first_pin, error=True)
    assert rejected["error"]["code"] == "INVALID_ARGUMENT"
    cli("artifact", "register", body=first_pin)
    cli("artifact", "register", "shop/catalog", "--release-version", "v2", "--image", second)
    before = originals(app)
    p = client.call("app_adopt", {"target": t, "mode": "preview", "releaseVersion": "v1"})
    assert len(p["stable"]["adopted"]["resources"]) == 4
    adoption = {"target": t, "mode": "apply", "releaseVersion": "v1", "previewDigest": p["previewDigest"],
                "reason": "bind existing Gateway API application"}
    missing = client.call("app_adopt", adoption, error=True)
    assert missing["error"]["code"] == "APPROVAL_REQUIRED", missing
    proposed = client.call("approval_request", {**adoption, "mode": "adopt", "evidenceRefs": [current["uid"]]})
    digest = run(proposed["runId"])["run"]["approval"]["approvalDigest"]
    approved = http("approvals/reviews", {"target": t, "mode": "approve", "approvalDigest": digest,
                    "reason": "verified existing route and workload UIDs"}, request_id("adopt-review"),
                    token=os.environ["AGENTCD_BACKUP_FILE"])
    assert run(approved["runId"])["run"]["approval"]["status"] == "Approved"
    reply = cli("app", "adopt", "shop/catalog", "--mode", "apply", "--release-version", "v1", "--approval-digest", digest,
                "--preview-digest", p["previewDigest"], "--reason", adoption["reason"])
    validate("app_adopt", reply)
    assert reply["outcome"]["deliveryOutcome"] == "Adopted"
    assert before == originals(app) and client.call("app_inspect", {**t, "view": "live"})["stableVerified"]
    assert run(reply["runId"])["run"]["release"]["approval"]["status"] == "Consumed"
    patch("deliveryapplication", "shop.catalog", {"approval": None})
    policy = get("releasepolicy", "shop-catalog")["spec"]
    policy["rules"][0]["actions"].remove("propose")
    patch("releasepolicy", "shop-catalog", policy)
    assert "approval_request" not in advertised()
    revoked = client.call("approval_request", {**adoption, "mode": "adopt", "evidenceRefs": [current["uid"]]}, error=True)
    assert revoked["error"]["code"] == "FORBIDDEN", revoked
    emit("adoption-discovery", app=app, sourceOnly=True, grantAddedAndRevoked=True, candidateUID=current["uid"], independentReview=True,
         ciPins=2, restrictedIdentityFiltered=True, gatewayRouteUnchanged=True,
         responseSchemasValidated=bool(response_schemas()), conflictingTargetRejected=True)
    rid = submit(client, app, "v2")
    stages = []
    for pct in (25, 50, 100):
        review = gate(rid)
        receipt = approve(client, review)
        assert receipt["step"] == "review" + str(pct)
        stages.append(pct)
    done = wait(rid, predicate=lambda r: "endedAt" in r["run"] or r["runState"] == "Paused", seconds=120)
    assert done["run"]["release"]["result"] == "Promoted", done["run"]["steps"][-1:]
    assert stable(app) == "v2" and entry() == ("v2", "catalog-v2")
    check_switch(app, before)
    undo = client.call("release_rollback", {"target": t, "sourceRunId": rid})
    restored = wait(undo["runId"], predicate=lambda r: "endedAt" in r["run"] or r["runState"] == "Paused", seconds=120)
    assert restored["run"]["release"]["result"] == "Restored", restored["run"]["steps"][-1:]
    assert stable(app) == "v1" and client.call("app_inspect", {**t, "view": "live"})["stableVerified"]
    assert entry() == ("v1", "catalog-v1") and originals(app) == before
    emit("adopted-canary", release=rid, stages=stages, promoted="v2", restored="v1",
         originalUIDsAndRouteRestored=True, gatewayHTTPVerified=True)


def restore_onboarding(folder):
    """Recover durable pins, original owners and receipts with both receivers offline."""
    cluster = disposable()
    current = originals("catalog")
    catalog = target("catalog")
    pins = {name: cli("artifact", "list", "shop/" + name)["items"] for name in [APP, "catalog"]}
    term = leader()
    assert term
    scale(0)
    path = folder / "adoption-snapshot.json"
    admin = management(cluster, path)
    report = json.loads(admin("backup").stdout)
    assert json.loads(admin("verify-backup").stdout) == report
    snapshot = json.loads(path.read_text())
    rows = snapshot["records"]
    requests = [row for row in rows["changerequests"] if row["spec"]["target"] == catalog
                and row["spec"]["command"]["kind"] in ("register", "adopt")
                and row["status"]["commandState"] == "Applied"]
    assert len(requests) == 3
    lost = ["releasetarget/" + row["name"] for row in rows["releasetargets"] if row["spec"] in (catalog, T)]
    assert len(lost) == 2
    binding, = [row for row in rows["resourcebindings"] if row["spec"]["target"] == catalog
                and row.get("status", {}).get("original")]
    lost.append("resourcebinding/" + binding["name"])
    for row in requests:
        lost.extend(["changerequest/" + row["name"], "workflowrun/" + row["spec"]["runId"]])
    assert disposable() == cluster
    kube("-n", "agentcd", "delete", *lost)
    assert json.loads(admin("restore", "--confirm-sha256", report["sha256"]).stdout) == report
    verify_records(snapshot)
    scale(2)
    await_replacement(term)
    for row in requests:
        req = row["spec"]
        route = "apps/adopt" if req["command"]["kind"] == "adopt" else "artifacts"
        receipt = http(route, req["command"]["input"], req["requestId"], status=200)
        assert receipt["replayed"] and receipt["runId"] == req["runId"]
    shipping = wait_for("offline registry", lambda: cli("artifact", "list", NAME),
                        lambda r: r.get("sync", {}).get("error") == "LIST_FAILED")
    assert shipping["items"] == pins[APP] and cli("artifact", "list", "shop/catalog")["items"] == pins["catalog"]
    assert cli("app", "inspect", "shop/catalog", "--view", "live")["stableVerified"]
    assert originals("catalog") == current and entry() == ("v1", "catalog-v1")
    check_stable("v3")
    emit("onboarding-restore", missingRecords=len(lost), exactSpecAndStatus=True, replayed=len(requests),
         registryOffline=True, collectorOffline=True, pinsPreserved=True, originalServiceVerified=True)


def main():
    host = bridge()
    with tempfile.TemporaryDirectory(prefix="agentcd-test-platform-") as temp:
        folder = Path(temp)
        tls = certificate(folder, host)
        with registry(folder, host) as repo, closing(Stdio("all")) as client:
            v2 = publish(repo, "v2", "v2")
            v3 = publish(repo, "ci-only", "v3")
            setup(repo)
            # Use one receiver protocol at a time to rule out SDK fallback.
            endpoints = {"http": address(host)}
            with collector(folder, endpoints, tls):
                configure(folder, repo, "http/protobuf", endpoints["http"])
                release, restored = exercise(client, v2, v3)
                wait_event(folder, "http/protobuf", restored)
            verify(folder, "http/protobuf", release, restarted=True)
            outage(client, folder, endpoints, tls)
            grpc = folder / "grpc"
            grpc.mkdir()
            endpoints = {"grpc": address(host)}
            with collector(grpc, endpoints, tls):
                configure(folder, repo, "grpc", endpoints["grpc"])
                check_stable("v2")
                rid = submit(client, APP, "v3")
                finish(client, rid, "v3")
                emit("ci-promoted", release=rid, version="v3", originalSlotReused=True)
                rid = timeout(client, repo, v2)
                wait_event(grpc, "grpc", rid)
            verify(grpc, "grpc", rid, incident=True)
            adopt_canary(client, repo + "/catalog")
        restore_onboarding(folder)


if __name__ == "__main__":
    main()
