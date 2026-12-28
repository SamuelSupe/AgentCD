"""Real Gateway routing limits and side-effect-free managed release planning."""
from contextlib import closing
import http.client
import json
import os
import urllib.parse

from harness import ROOT, Stdio, emit, get, guard, http as api, kube, operation, request_id, wait, wait_for
from lifecycle import plan, target


def example(name):
    return json.loads((ROOT / "examples" / (name + ".json")).read_text())


def entry():
    ip = urllib.parse.urlsplit(os.environ["AGENTCD_SERVER"]).hostname
    headers = {"Host": "canary.orders.test"}
    conn = http.client.HTTPConnection(ip, 30080, timeout=2)
    try:
        conn.request("GET", "/orders", headers=headers)
        res = conn.getresponse()
        if res.status != 200:
            return str(res.status)
        data = json.loads(res.read())
        if data.get("version") not in ("v1", "v2") or data.get("config") != "shop-" + data["version"]:
            return "wrong-version-or-config"
        return data["version"]
    except (OSError, http.client.HTTPException, ValueError):
        return "unavailable"
    finally:
        conn.close()


def baseline_route():
    if not kube("-n", "shop", "get", "httproute", "orders-canary", "--ignore-not-found", "-o", "name"):
        payload = example("releases/gateway-baseline")
        rid = api("operations", payload, request_id("route"))["runId"]
        wait(rid, "Completed")
        wait(operation("routeReady", name="orders-canary")["runId"], "Completed")
    wait_for("stable Gateway", lambda: entry(), lambda v: v == "v1")


def generation():
    return get("httproute", "orders-canary", "shop")["metadata"]["generation"]


def traffic_limits():
    # Limit only this test policy. No write should reach the live route.
    before = generation()
    def ceiling(percent):
        kube("-n", "agentcd", "patch", "releasepolicy", "shop-orders", "--type=json", "-p",
             json.dumps([{"op": "replace", "path": "/spec/rules/0/trafficLimits/maxPercent", "value": percent}]))
    try:
        ceiling(5)
        payload = example("releases/gateway-baseline")
        tr = payload["action"]["traffic"]
        tr["percent"] = 6
        api("operations", payload, request_id("above-limit"), status=403)
        tr["percent"] = 5
        tr["stableService"], tr["candidateService"] = tr["candidateService"], tr["stableService"]
        api("operations", payload, request_id("wrong-role"), status=403)
        tr["stableService"], tr["candidateService"] = tr["candidateService"], tr["stableService"]
        tr["header"] = {"name": "X-Release-Cohort", "value": "unapproved"}
        api("operations", payload, request_id("wrong-header"), status=403)
        assert generation() == before
    finally:
        ceiling(100)
    emit("gateway-limits", ceiling=5, writes=0, rejected=["over-limit", "reversed-roles", "other-header"])


def previews():
    def snapshot():
        return {kind: {r["metadata"]["uid"] for r in get(kind)["items"]}
                for kind in ("changerequests", "workflowruns", "workflowrevisions")}
    before = snapshot()
    with closing(Stdio()) as client:
        for app in ("catalog", "shipping"):
            t = target(app)
            view = client.call("app_inspect", t)
            assert view["canPlan"] and view["application"]["target"] == t
            preview = client.call("release_plan", {**t, "releaseVersion": "v1"})
            alt = plan(app, "v1")
            assert preview["allowed"] and preview["previewDigest"] == alt["previewDigest"]
            assert preview["plan"] == alt["plan"] and preview["impacts"]
            assert any(s["action"]["type"] == "decision" for s in preview["plan"]["steps"])
        assert before == snapshot()
    emit("release-plan", apps=2, writes=0, cliMatchesMCP=True)


if __name__ == "__main__":
    guard()
    baseline_route()
    traffic_limits()
    previews()
