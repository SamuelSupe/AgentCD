"""Delegated application environments and interrupted multi-target deliveries."""
from contextlib import closing
import json
import os
import tempfile

from harness import Stdio, cli, emit, get, guard, kube, request_id, wait, wait_for
from lifecycle import approve, gate

NAMESPACES = ("qa-stage", "qa-prod")
APPS = ("billing", "checkout")
REVIEWER = "e2e-human:reviewer"


def setup():
    kube("-n", "agentcd", "create", "rolebinding", "environment-admin",
         "--role=agentcd-environments", "--serviceaccount=agentcd:agentcd")
    for ns in NAMESPACES:
        kube("create", "namespace", ns)
        for role in ("agentcd-application", "agentcd-config-retention", "agentcd-environment-inspection"):
            kube("-n", ns, "create", "rolebinding", role, "--clusterrole=" + role,
                 "--serviceaccount=agentcd:agentcd")
    spec = get("deliveryapplication", "shop.shipping")["spec"]
    spec = json.loads(json.dumps(spec).replace("shipping", "${app}"))
    spec["target"]["namespace"] = "${namespace}"
    spec["versions"] = spec["versions"][:2]
    spec["drainSeconds"] = 1
    rule = get("releasepolicy", "shop-shipping")["spec"]["rules"][0]
    rule["namespaces"], rule["apps"] = NAMESPACES, APPS
    rule["actions"].extend(["provision", "detach", "uninstall"])
    for kind, names in rule["resources"].items():
        rule["resources"][kind] = [name.replace("shipping", app) for name in names for app in APPS]
    human = {**rule, "subjects": [REVIEWER], "actions": ["read", "uninstall", "detach"]}
    rule["environments"] = [{"name": "web", "application": spec}]
    doc = {"apiVersion": "agentcd.io/v1alpha1", "kind": "ReleasePolicy",
           "metadata": {"name": "web-team", "namespace": "agentcd"}, "spec": {"rules": [rule, human]}}
    kube("create", "-f", "-", data=json.dumps(doc))


def intent(target, action="provision", mode="preview", **kwargs):
    body = {"target": target, "environmentAction": action, "mode": mode, **kwargs}
    if action == "provision":
        body["environmentTemplate"] = "web"
    return body


def apply(client, plan):
    args = intent(plan["target"], plan["environmentAction"], "apply",
                  reason="reviewed environment inventory", previewDigest=plan["previewDigest"],
                  requestId=request_id("env"))
    result = client.call("app_environment", args)
    assert result["commandState"] == "Applied", result
    replay = client.call("app_environment", args)
    assert replay["replayed"] and result["runId"] == replay["runId"]


def deliver(ns):
    # Model a restarted Agent with no local journal, no prior cursors and no run IDs.
    task = request_id("promotion-" + ns)
    started = Stdio("management")
    for app in APPS:
        target = {"namespace": ns, "app": app}
        preview = cli("app", "environment", ns + "/" + app, "--mode", "preview",
                      "--environment-action", "provision", "--environment-template", "web")
        assert preview["allowed"] and not preview["resources"]
        apply(started, preview)
        plan = started.call("release_plan", {**target, "releaseVersion": "v1"})
        assert plan["allowed"], plan["findings"]
        started.call("release_submit", {"target": target, "externalTaskId": task,
                                         "releaseVersion": "v1", "previewDigest": plan["previewDigest"]})
    started.disconnect()
    with tempfile.TemporaryDirectory() as empty, closing(Stdio("diagnostics", env={
            **os.environ, "AGENTCD_STATE_DIR": empty})) as resumed:
        receipts = resumed.call("request_get", {"view": "recent", "externalTaskId": task})["items"]
        runs = resumed.call("run_list", {"externalTaskId": task})["items"]
        assert len(receipts) == len(runs) == 2
        assert {r["runId"] for r in runs} == {r["runId"] for r in receipts}
        assert {r["target"]["app"] for r in runs} == set(APPS), runs
        for row in runs:
            rid = row["runId"]
            assert row["target"]["namespace"] == ns
            data = gate(rid)
            ctx = resumed.call("run_context", {"runId": rid})
            assert ctx["externalTaskId"] == task and ctx["runState"] == "WaitingDecision"
            approve(resumed, data)
            wait(rid, "Completed", seconds=120)
            live = resumed.call("app_inspect", {**row["target"], "view": "live"})
            assert live["stableVerified"], live
            app = row["target"]["app"]
            assert get("deployment", app + "-blue", ns)["status"]["availableReplicas"] == 2
            assert get("service", app, ns)["spec"]["selector"]["agentcd.io/track"] == "blue"
        assert len(resumed.call("run_list", {"externalTaskId": task})["items"]) == len(APPS)
    emit("environment-agent-resume", namespace=ns, task=task, targets=list(APPS),
         interrupted=True, emptyLocalJournal=True, verifiedRuns=len(runs))


def recycle(ns, app, client, reviewer):
    target = {"namespace": ns, "app": app}
    action = "detach" if app == "checkout" else "uninstall"
    query = intent(target, action)
    assert reviewer.call("app_environment", query, error=True)["error"]["code"] == "ARCHIVE_REQUIRED"
    current = client.call("app_inspect", {**target, "view": "summary"})
    client.call("app_control", {"target": target, "mode": "archived", "appDigest": current["appDigest"],
                                 "reason": "retire test environment"})
    uid = get("deployment", app + "-blue", ns)["metadata"]["uid"]
    if action == "uninstall":
        kube("-n", "agentcd", "patch", "deliveryapplication", ns + "." + app, "--type=merge",
             "-p", json.dumps({"metadata": {"finalizers": ["e2e.agentcd.io/hold"]}}))
        assert reviewer.call("app_environment", query, error=True)["error"]["code"] == "RESOURCE_BUSY"
        kube("-n", "agentcd", "patch", "deliveryapplication", ns + "." + app, "--type=merge",
             "-p", json.dumps({"metadata": {"finalizers": []}}))
        kube("-n", ns, "autoscale", "deployment", app + "-blue", "--min=2", "--max=3", "--cpu=70%")
        assert reviewer.call("app_environment", query, error=True)["error"]["code"] == "AUTOSCALER_ACTIVE"
        kube("-n", ns, "delete", "hpa", app + "-blue")
    shared = action == "uninstall" and ns == "qa-prod"
    if shared:
        # A scaled-down workload still needs the configuration on its next rollout.
        kube("create", "-f", "-", data=json.dumps({
            "apiVersion": "apps/v1", "kind": "Deployment", "metadata": {"name": "consumer", "namespace": ns},
            "spec": {"replicas": 0, "selector": {"matchLabels": {"app": "consumer"}},
                     "template": {"metadata": {"labels": {"app": "consumer"}},
                                  "spec": {"containers": [{"name": "consumer", "image": "agentcd-orders:v1",
                                           "envFrom": [{"configMapRef": {"name": app + "-v1"}}]}]}}}}))
    before = get("deliveryapplication", ns + "." + app)["metadata"]
    plan = reviewer.call("app_environment", query)
    after = get("deliveryapplication", ns + "." + app)["metadata"]
    assert before["uid"] == after["uid"] and before["resourceVersion"] == after["resourceVersion"]
    assert "deletionTimestamp" not in after
    items = plan["resources"]
    assert items and any(i.get("uid") == uid for i in items), items
    for i in items:
        retained = action == "detach" or (shared and i["resource"]["kind"] == "ConfigMap")
        assert i["operation"] == ("retain" if retained else "delete"), items
    blocked = client.call("app_environment", intent(target, action, "apply", previewDigest=plan["previewDigest"],
                          reason="nonhuman request"), error=True)
    assert blocked["error"]["code"] == "HUMAN_APPROVAL_REQUIRED", blocked
    if action == "uninstall":
        kube("-n", ns, "annotate", "deployment", app + "-blue", "changed=after-review")
        stale = reviewer.call("app_environment", intent(target, action, "apply",
                              previewDigest=plan["previewDigest"], reason="stale inventory"), error=True)
        assert stale["error"]["code"] == "PREVIEW_STALE", stale
        assert get("service", app, ns)["metadata"]["uid"]
        plan = reviewer.call("app_environment", query)
    apply(reviewer, plan)
    assert not kube("-n", "agentcd", "get", "deliveryapplication", ns + "." + app, "--ignore-not-found", "-o", "name")
    assert not [b for b in get("resourcebindings")["items"] if b["spec"]["target"] == target]
    for item in items:
        r = item["resource"]
        if item["operation"] == "delete":
            wait_for("removed " + str(r), lambda: kube("-n", ns, "get", r["kind"], r["name"],
                     "--ignore-not-found", "-o", "name"), lambda value: not value)
        else:
            assert get(r["kind"], r["name"], ns)["metadata"]["uid"] == item["uid"]
    assert get("namespace", ns, ns)["status"]["phase"] == "Active"
    if action == "uninstall":
        apply(client, client.call("app_environment", intent(target)))
        fresh = client.call("app_inspect", {**target, "view": "summary"})["state"]
        assert fresh["mode"] == "active" and not fresh.get("stable"), fresh
    emit("environment-" + action, namespace=ns, app=app, resources=len(items),
         humanOnly=True, sameUIDVerified=True, reprovisioned=action == "uninstall", sharedConfigPreserved=shared)


def main():
    guard()
    assert get("namespace", "kube-system")["metadata"]["uid"] == os.environ["AGENTCD_RECOVERY_UID"]
    setup()
    with closing(Stdio("management")) as client, closing(Stdio("management", env={
            **os.environ, "AGENTCD_TOKEN_FILE": os.environ["AGENTCD_HUMAN_TOKEN_FILE"]})) as reviewer:
        for bad in ({"namespace": NAMESPACES[0], "app": "unlisted"},
                    {"namespace": "shop", "app": APPS[0]}):
            assert client.call("app_environment", intent(bad), error=True)["error"]["code"] == "FORBIDDEN"
        for ns in NAMESPACES:
            deliver(ns)
        for ns in NAMESPACES:
            for app in APPS:
                recycle(ns, app, client, reviewer)


if __name__ == "__main__":
    main()
