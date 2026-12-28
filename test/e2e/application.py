import json
import os
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor

from harness import (TARGET, action, cli, control, decide, emit, get, guard, http, kube,
                     open_gate, operation, request_id, versions, wait, wait_for)


def traffic(path):
    node = urllib.parse.urlsplit(os.environ["AGENTCD_SERVER"]).hostname
    req = urllib.request.Request(f"http://{node}:30080{path}", headers={"Host": "orders.test"})
    try:
        with urllib.request.urlopen(req, timeout=4) as r:
            return json.load(r)
    except (urllib.error.URLError, ConnectionError, TimeoutError):
        return {}


def inspect(version, path, track, service):
    def read():
        return cli("target", "get", "shop/orders")["live"]

    def routed(live):
        item = next(x for x in live["resources"] if x["resource"] == "Service/" + service)
        return item.get("endpoints", {}).get("ready") == 2
    live = wait_for("EndpointSlice convergence", read, routed)
    routed = wait_for("real Ingress traffic", lambda: traffic(path),
                      lambda reply: reply.get("version") == version and reply.get("config") == "shop-" + version)
    assert routed["simulated"] and routed["credentialPresent"]
    resources = {x["resource"]: x for x in live["resources"]}
    deployment = resources["Deployment/orders"]["status"]
    container = deployment["containers"][0]
    assert deployment["ready"] and deployment["track"] == track
    assert container["image"] == "agentcd-orders:" + version
    refs = container["envFrom"]
    assert {"configMapRef": {"name": "orders-" + version}} in refs
    assert {"secretRef": {"name": "orders-credentials"}} in refs
    assert resources["Service/orders"]["selector"]["agentcd.io/track"] == track
    rule = resources["Ingress/orders"]["rules"][0]
    backend = rule["http"]["paths"][0]
    assert backend["path"] == path and backend["backend"]["service"]["name"] == service
    targets = resources["Service/" + service]["endpoints"]["backends"]
    assert routed["pod"] in [t["pod"] for t in targets if t["ready"]]
    assert routed["pod"] in [x["name"] for x in live["pods"] if x["ready"]]
    return {"reply": routed, "service": service, "backends": targets, "image": container["image"]}


def bootstrap():
    guard()
    def apply(kind, **fields):
        rid = operation(kind, **fields)["runId"]
        result = wait(rid, predicate=lambda x: x["finished"], seconds=110)
        assert result["runState"] == "Completed", result.get("issues")
        return rid

    apply("config", name="orders-v1", data={"APP_CONFIG": "shop-v1"})
    apply("deploy", name="orders", image="agentcd-orders:v1", container="app", replicas=2, port=8080,
          track="stable", configMap="orders-v1", secret="orders-credentials")
    apply("ready", name="orders")
    apply("service", name="orders", port=8080, track="stable")
    apply("service", name="orders-preview", port=8080, track="candidate")
    apply("ingress", **{"name": "orders", "class": "traefik", "host": "orders.test",
                       "path": "/orders", "service": "orders", "port": 8080})
    return apply("endpoints", name="orders")


def manual_session(actions):
    # The external caller owns each choice. The controller journals each operation.
    rid = open_gate()["runId"]
    control(wait(rid, "WaitingDecision"), "takeover", leaseSeconds=240)
    held = wait(rid, mode="Delegated")
    for params in actions:
        receipt = http("operations", {"runId": rid, **versions(held), "action": params}, request_id("manual"))
        op = receipt["operationId"]
        held = wait(rid, predicate=lambda r: any(a["operationId"] == op and a["state"] != "Started"
                                                 for a in r["run"]["steps"]), seconds=110)
        last = held["run"]["steps"][-1]
        assert last["operationId"] == op and last["state"] == "Succeeded", last
    control(held, "handback", resumeAt={"stepId": "operation", "iteration": 1})
    return wait(rid, "WaitingDecision", mode="Managed")


def release():
    bootstrap()
    initial = inspect("v1", "/orders", "stable", "orders")
    review = manual_session([
        action("config", name="orders-v2", data={"APP_CONFIG": "shop-v2"}),
        action("deploy", name="orders", image="agentcd-orders:v2", container="app", replicas=2, port=8080,
               track="candidate", configMap="orders-v2", secret="orders-credentials"),
        action("ready", name="orders"),
        action("service", name="orders", port=8080, track="candidate"),
        action("ingress", **{"name": "orders", "class": "traefik", "host": "orders.test",
                             "path": "/v2", "service": "orders-preview", "port": 8080}),
        action("endpoints", name="orders-preview"),
    ])
    upgraded = inspect("v2", "/v2", "candidate", "orders-preview")
    kube("-n", "shop", "annotate", "deployment", "orders", "test.agentcd.io/note=keep", "--overwrite")
    decide(review, "operation", "rollback")
    restored = wait(review["runId"], "Completed", seconds=110)
    assert restored["run"]["rollback"]["state"] == "Completed"
    checked = inspect("v1", "/orders", "stable", "orders")
    assert get("deployment", "orders", "shop")["metadata"]["annotations"]["test.agentcd.io/note"] == "keep"
    assert get("configmap", "orders-v2", "shop")["immutable"]
    emit("A10", runId=review["runId"], first=initial, upgrade=upgraded, rollback=checked)


def drift():
    original = get("deployment", "orders", "shop")
    count = original["spec"]["replicas"]
    gate = manual_session([action("scale", name="orders", replicas=count + 1),
                           action("service", name="orders", port=8080, track="candidate")])
    rid = gate["runId"]

    def change_selector(track):
        patch = {"spec": {"selector": {"agentcd.io/track": track}}}
        kube("-n", "shop", "patch", "service", "orders", "--type=merge", "-p", json.dumps(patch))
    change_selector("external")
    diff = cli("target", "get", "shop/orders")["drift"]
    assert diff["code"] == "RESOURCE_DRIFT" and "selector" in diff["message"]
    decide(gate, "operation", "rollback")
    failed = wait(rid, "Failed", seconds=90)
    undo = [s for s in failed["run"]["steps"] if "undoOf" in s]
    assert failed["run"]["rollback"]["state"] == "Failed"
    assert undo[0]["state"] == "Succeeded" and undo[-1]["code"] == "RESOURCE_DRIFT"
    assert get("deployment", "orders", "shop")["spec"]["replicas"] == count
    assert get("service", "orders", "shop")["spec"]["selector"]["agentcd.io/track"] == "external"
    change_selector("candidate")
    control(failed, "rollback")
    fixed = wait(rid, "Completed")
    assert fixed["run"]["rollback"]["state"] == "Completed"
    assert get("service", "orders", "shop")["spec"]["selector"]["agentcd.io/track"] == "stable"
    emit("A10-partial", runId=rid, restored=count, conflict=undo[-1]["message"],
         retried="only outstanding route", final="stable")


def shared_route():
    policy = {"apiVersion": "agentcd.io/v1alpha1", "kind": "ReleasePolicy",
              "metadata": {"name": "e2e-route", "namespace": "agentcd"},
              "spec": {"rules": [{
                "subjects": ["system:serviceaccount:shop:orders-agent"],
                "namespaces": ["shop"], "apps": ["alpha", "beta"],
                "actions": ["read", "operation", "ingress"],
                "hosts": ["shared.test"], "resources": {"Ingress": ["shared"], "Service": ["orders"]},
              }]}}
    kube("apply", "-f", "-", data=json.dumps(policy))

    def attempt(app):
        params = {"name": "shared", "host": "shared.test", "class": "traefik", "port": 8080,
                  "path": "/" + app, "service": "orders"}
        record = http("operations", {"target": {**TARGET, "app": app}, "action": action("ingress", **params)}, request_id(app))
        return wait(record["runId"], predicate=lambda d: d["runState"] in ("Completed", "Failed"))
    with ThreadPoolExecutor(max_workers=2) as pool:
        records = list(pool.map(attempt, ["alpha", "beta"]))
    ok, = [r for r in records if r["runState"] == "Completed"]
    failed, = [r for r in records if r["runState"] == "Failed"]
    winner = ok["run"]["target"]["app"]
    bad = failed["run"]["steps"][0]
    assert bad["code"] == "OWNERSHIP_CONFLICT" and not bad.get("dispatched")
    owner = [r for r in get("resourcebindings")["items"] if r["spec"]["resource"] == {"kind": "Ingress", "name": "shared"}]
    assert len(owner) == 1 and owner[0]["spec"]["target"]["app"] == winner
    route = get("ingress", "shared", "shop")
    assert route["metadata"]["generation"] == 1 and route["metadata"]["uid"] == owner[0]["status"]["uid"]
    assert route["spec"]["rules"][0]["http"]["paths"][0]["path"] == "/" + winner
    emit("A11-ownership", owner=winner, loser=bad["code"], generation=1,
         uid=owner[0]["status"]["uid"], noLoserDispatch=True)


if __name__ == "__main__":
    guard()
    release()
    drift()
    shared_route()
