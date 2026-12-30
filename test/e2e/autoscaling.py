"""Disposable Kind cluster with the standard shop fixture and orders:v1-v4.

The real Kubernetes HPA controller scales both slots through its minimum
replica count. Set AGENTCD_REAL_KEDA=1 with KEDA installed to exercise
the cron scaler, generated HPA and operator. The default case uses a
fixture CRD and external /scale writes, without a KEDA operator.
"""
from contextlib import closing
import json
import os
import time

from harness import Stdio, command, control, emit, get, guard, http, kube, wait, wait_for
from lifecycle import api, approve, gate, plan, submit, target

REAL_KEDA = os.environ.get("AGENTCD_REAL_KEDA") == "1"


def apply(obj):
    kube("apply", "-f", "-", data=json.dumps(obj))


def fixture_crd():
    name = "scaledobjects.keda.sh"
    existing = command("kubectl", "get", "crd", name, "--ignore-not-found", "-o", "name")
    assert not existing.stdout.strip(), "KEDA fixture requires an isolated cluster without an installed KEDA CRD"
    apply({"apiVersion": "apiextensions.k8s.io/v1", "kind": "CustomResourceDefinition",
           "metadata": {"name": name},
           "spec": {"group": "keda.sh", "scope": "Namespaced",
                    "names": {"kind": "ScaledObject", "plural": "scaledobjects", "singular": "scaledobject"},
                    "versions": [{"name": "v1alpha1", "served": True, "storage": True,
                                  "schema": {"openAPIV3Schema": {"type": "object", "properties": {
                                      "spec": {"type": "object", "x-kubernetes-preserve-unknown-fields": True}}}}}]}})
    kube("wait", "--for=condition=Established", "--timeout=60s", "crd/" + name)


def ready(name, count):
    def converged(dep):
        status = dep.get("status", {})
        return (status.get("observedGeneration") == dep["metadata"]["generation"]
                and dep["spec"]["replicas"] == status.get("replicas") == status.get("updatedReplicas")
                == status.get("availableReplicas") == count)
    wait_for(name + " scaled and ready", lambda: get("deployment", name, "shop"), converged, seconds=100)
    wait_for(name + " ready endpoints", lambda: get("endpointslices", ns="shop")["items"],
             lambda rows: sum(e.get("conditions", {}).get("ready") is True
                              for row in rows if row["metadata"]["labels"].get("kubernetes.io/service-name")
                              == name.rsplit("-", 1)[0] for e in row.get("endpoints", [])) == count)


def provision(app, keda, bootstrap, *, fixed=False, config=False):
    kind = "ScaledObject" if keda else "HorizontalPodAutoscaler"
    scaler = {"kind": kind, "name": app}
    blue = app + "-blue"
    raw = kube("create", "--dry-run=client", "-o", "json", "-f",
               "examples/applications/shipping.yaml").replace("shipping", app)
    declaration, end = json.JSONDecoder().raw_decode(raw)
    policy = json.loads(raw[end:])
    declaration["spec"]["versions"] = [
        {"version": v, "image": "agentcd-orders:" + v, "replicas": 2} for v in ("v1", "v2", "v3")]
    if config:
        for row in declaration["spec"]["versions"]:
            row.update(configMap=app + "-" + row["version"], config={"APP_CONFIG": row["version"]})
        apply({"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": app + "-v1", "namespace": "shop"},
               "immutable": True, "data": {"APP_CONFIG": "v1"}})
    rule = policy["spec"]["rules"][0]
    rule["subjects"] = [http("whoami")["subject"]]
    rule["actions"] += ["adopt", "repair"]
    if not fixed:
        declaration["spec"]["autoscaling"] = scaler
        rule["actions"].append("retargetAutoscaler")
        rule["resources"][kind] = [app]
    apply(policy)
    apply(declaration)
    assert get("deliveryapplication", "shop." + app)["spec"].get("autoscaling") == (None if fixed else scaler)

    selector = {"app.kubernetes.io/name": blue}
    if not bootstrap:
        main = {"name": "app", "image": "agentcd-orders:v1", "ports": [{"containerPort": 8080}]}
        if config:
            main["envFrom"] = [{"configMapRef": {"name": app + "-v1"}}]
        apply({"apiVersion": "apps/v1", "kind": "Deployment", "metadata": {"name": blue, "namespace": "shop"},
               "spec": {"replicas": 2, "selector": {"matchLabels": selector},
                        "template": {"metadata": {"labels": selector}, "spec": {"containers": [main]}}}})
        apply({"apiVersion": "v1", "kind": "Service", "metadata": {"name": app, "namespace": "shop"},
               "spec": {"selector": selector, "ports": [{"port": 8080, "targetPort": 8080}]}})
    if fixed:
        return selector, None, None
    if keda:
        spec = {"scaleTargetRef": {"name": blue}, "minReplicaCount": 2, "maxReplicaCount": 4,
                "triggers": [{"type": "cpu", "metricType": "Utilization", "metadata": {"value": "70"}}]}
        if REAL_KEDA:
            # The current UTC time is inside this daily window even across midnight.
            hour = time.gmtime().tm_hour
            spec.update(pollingInterval=5, triggers=[{"type": "cron", "metadata": {
                "timezone": "UTC", "start": f"0 {(hour - 6) % 24} * * *",
                "end": f"0 {(hour + 6) % 24} * * *", "desiredReplicas": "3"}}])
    else:
        spec = {"scaleTargetRef": {"apiVersion": "apps/v1", "kind": "Deployment", "name": blue},
                "minReplicas": 3, "maxReplicas": 4, "metrics": [{"type": "Resource", "resource": {
                    "name": "cpu", "target": {"type": "Utilization", "averageUtilization": 70}}}]}
    apply({"apiVersion": "keda.sh/v1alpha1" if keda else "autoscaling/v2", "kind": kind,
           "metadata": {"name": app, "namespace": "shop"}, "spec": spec})
    resource = "scaledobjects.keda.sh" if keda else "horizontalpodautoscalers.autoscaling"
    return selector, scaler, resource


def adopt(client, app):
    args = {"target": target(app), "mode": "preview", "releaseVersion": "v1"}
    adoption = client.call("app_adopt", args)
    client.call("app_adopt", {**args, "mode": "apply", "previewDigest": adoption["previewDigest"],
                              "reason": "Confirmed autoscaled original and exclusive Service"})


def exercise(client, keda, bootstrap=False):
    app = "autoscale-bootstrap" if bootstrap else ("autoscale-keda" if keda else "autoscale-hpa")
    blue, green = app + "-blue", app + "-green"
    selector, scaler, resource = provision(app, keda, bootstrap)
    kind = scaler["kind"]
    original = get(resource, app, "shop")

    def assert_target(deployment):
        live = get(resource, app, "shop")
        assert live["metadata"]["uid"] == original["metadata"]["uid"]
        expected = {**original["spec"], "scaleTargetRef": {**original["spec"]["scaleTargetRef"], "name": deployment}}
        assert live["spec"] == expected, live["spec"]
        if keda and REAL_KEDA:
            def reconciled(hpas):
                children = [row for row in hpas if any(
                    owner.get("controller") and owner["uid"] == live["metadata"]["uid"]
                    for owner in row["metadata"].get("ownerReferences", []))]
                return (len(children) == 1 and children[0]["spec"]["scaleTargetRef"]["name"] == deployment
                        and children[0].get("status", {}).get("desiredReplicas") == 3)
            wait_for("KEDA-generated HPA converged on " + deployment,
                     lambda: get("horizontalpodautoscalers.autoscaling", ns="shop")["items"],
                     reconciled, seconds=150)

    if bootstrap:
        preview = plan(app, "v1")
        assert preview["allowed"], preview["findings"]
        switch, = [i for i in preview["impacts"] if i["type"] == "retargetAutoscaler"]
        assert switch["before"] == switch["after"] == {"scaleTarget": blue}
        rid = submit(client, app, "v1")
        review = gate(rid)
        ready(blue, 3)
        approve(client, review)
        promoted = wait(rid, "Completed", seconds=120)
        assert promoted["run"]["release"]["result"] == "Promoted"
        assert_target(blue)
        binding, = [row for row in get("resourcebindings")["items"] if row["spec"]["resource"] == scaler]
        assert binding["spec"]["target"] == target(app)
        assert binding["status"]["uid"] == original["metadata"]["uid"] and not binding["status"].get("created")
        assert http(api(app, "?view=live"))["stableVerified"]
        emit("autoscaling-bootstrap", release=rid, replicas=3, originalScalerBound=True, policyPreserved=True)
        return

    if keda and not REAL_KEDA:
        kube("-n", "shop", "scale", "deployment/" + blue, "--replicas=3")
    assert_target(blue)
    ready(blue, 3)
    adopt(client, app)
    preview = plan(app, "v2")
    switch, = [i for i in preview["impacts"] if i["type"] == "retargetAutoscaler"]
    assert preview["allowed"] and switch["before"] == {"scaleTarget": blue} and switch["after"] == {"scaleTarget": green}, preview
    assert_target(blue)
    rid = submit(client, app, "v2")
    review = gate(rid)
    assert_target(green)
    if keda and not REAL_KEDA:
        kube("-n", "shop", "scale", "deployment/" + green, "--replicas=3")
    ready(green, 3)
    approve(client, review)
    promoted = wait(rid, predicate=lambda item: item["finished"], seconds=120)
    assert promoted["run"]["release"]["result"] == "Promoted", promoted["run"]["steps"][-1:]
    assert http(api(app, "?view=live"))["stableVerified"]
    inspection = client.call("app_repair", {"target": target(app), "mode": "preview"})
    assert inspection["observedReplicas"] == 3 and not inspection["differences"], inspection
    undo = client.call("release_rollback", {"target": target(app), "sourceRunId": rid})
    restored = wait(undo["runId"], predicate=lambda item: item["finished"], seconds=150)
    assert restored["run"]["release"]["result"] == "Restored", restored["run"]["steps"][-2:]
    assert_target(blue)
    ready(blue, 3)
    assert get("service", app, "shop")["spec"]["selector"] == selector
    assert http(api(app, "?view=live"))["stableVerified"]
    controller = ("KEDA cron and generated HPA" if REAL_KEDA else "external scale fixture") if keda else "Kubernetes HPA"
    emit("autoscaling", kind=kind, release=rid, rollback=undo["runId"], replicas=3,
         controller=controller, policyPreserved=True)


def serving(app, version):
    proxy = "/api/v1/namespaces/shop/services/" + app + ":8080/proxy/"
    replies = [json.loads(kube("get", "--raw", proxy)) for _ in range(10)]
    assert all(row["version"] == version for row in replies), replies


def adopted_config_rollback(client):
    app = "routing-config"
    blue, green = app + "-blue", app + "-green"
    _, _, resource = provision(app, False, False, config=True)
    ready(blue, 3)
    adopt(client, app)
    rid = submit(client, app, "v2")
    approve(client, gate(rid))
    wait(rid, "Completed", seconds=120)
    ready(green, 3)
    selector = get("service", app, "shop")["spec"]["selector"]
    name = app + "-v1"
    uid = get("configmap", name, "shop")["metadata"]["uid"]
    kube("-n", "shop", "delete", "configmap", name)
    apply({"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": name, "namespace": "shop"},
           "immutable": True, "data": {"APP_CONFIG": "external"}})
    assert get("configmap", name, "shop")["metadata"]["uid"] != uid
    undo = client.call("release_rollback", {"target": target(app), "sourceRunId": rid})
    failed = wait(undo["runId"], "Failed", seconds=120)
    assert failed["run"]["steps"][0]["state"] == "Failed", failed["run"]["steps"]
    assert get(resource, app, "shop")["spec"]["scaleTargetRef"]["name"] == green
    assert get("service", app, "shop")["spec"]["selector"] == selector
    ready(green, 3)
    serving(app, "v2")
    emit("adopted-config-rollback-blocked", release=rid, hpa=green, stable="v2", requests=10)


def check_running_images(client, review, slot):
    pods = [p["metadata"]["name"] for p in get("pods", ns="shop")["items"]
            if p["metadata"]["name"].startswith(slot + "-")]
    assert len(pods) == 2
    for version in ("v4", "v2"):
        for pod in pods:
            kube("-n", "shop", "set", "image", "pod/" + pod, "app=agentcd-orders:" + version)
        wait_for("same-owner running images", lambda: [
            get("pod", p, "shop")["status"]["containerStatuses"][0] for p in pods],
            lambda rows: all(c.get("ready") and c["image"].endswith(":" + version) for c in rows), seconds=60)
        ready(slot, 2)
        if version == "v4":
            assert approve(client, review, expect_error=True) == "RESOURCE_DRIFT"
            assert gate(review["runId"])["decisionDeadline"] == review["decisionDeadline"]
    emit("same-owner-image-blocked", release=review["runId"], corrected=True, pods=len(pods))


def routing_safety(client, foreign, *, fixed=False):
    app = "routing-fixed" if fixed else ("routing-foreign" if foreign else "routing-warm")
    blue, green = app + "-blue", app + "-green"
    _, _, resource = provision(app, False, False, fixed=fixed)
    replicas = 2 if fixed else 3
    ready(blue, replicas)
    adopt(client, app)

    def routing():
        svc = get("service", app, "shop")
        identity = (svc["metadata"]["uid"], svc["metadata"]["resourceVersion"], svc["spec"]["selector"])
        if fixed:
            return identity
        hpa = get(resource, app, "shop")
        # Status updates can advance resourceVersion and HPA generation can
        # be absent. Check the durable target and policy directly.
        return identity + (hpa["metadata"]["uid"], hpa["spec"], hpa["spec"]["scaleTargetRef"]["name"])

    if foreign:
        # A different Deployment selects only its own workload, while its Pod
        # matches both labels that the proposed Service would select.
        other = app + "-other"
        sel = {"agentcd.io/workload": other}
        labels = {**sel, "agentcd.io/app": app, "agentcd.io/track": "green"}
        apply({"apiVersion": "apps/v1", "kind": "Deployment", "metadata": {"name": other, "namespace": "shop"},
               "spec": {"replicas": 1, "selector": {"matchLabels": sel},
                        "template": {"metadata": {"labels": labels}, "spec": {"containers": [{
                            "name": "app", "image": "agentcd-orders:v4", "ports": [{"containerPort": 8080}]}]}}}})
        kube("-n", "shop", "rollout", "status", "deployment/" + other, "--timeout=60s", timeout=70)
        before = routing()
        rid = submit(client, app, "v2")
        result = wait(rid, predicate=lambda item: item["finished"] or item["runState"] in ("Paused", "WaitingDecision"), seconds=120)
        assert any(step.get("code") == "FOREIGN_BACKEND" for step in result["run"]["steps"]), result["runState"]
        assert routing() == before and before[-1] == blue
        serving(app, "v1")
        emit("foreign-backend-blocked", release=rid, serviceUnchanged=True, hpaUnchanged=True, requests=10)
        return

    for version, slot in (("v2", green), ("v3", blue)):
        rid = submit(client, app, version)
        review = gate(rid)
        ready(slot, replicas)
        if fixed and version == "v2":
            check_running_images(client, review, slot)
        approve(client, review)
        promoted = wait(rid, "Completed", seconds=120)
        assert promoted["run"]["release"]["result"] == "Promoted"

    def replace_image(version):
        kube("-n", "shop", "set", "image", "deployment/" + green, "app=agentcd-orders:" + version)
        kube("-n", "shop", "rollout", "status", "deployment/" + green, "--timeout=90s", timeout=100)

    replace_image("v4")
    before = routing()
    undo = client.call("release_rollback", {"target": target(app), "sourceRunId": rid})
    failed = wait(undo["runId"], "Failed", seconds=120)
    assert failed["run"]["steps"][0].get("code") == "RESOURCE_DRIFT", failed["run"]["steps"][:1]
    assert routing() == before and (fixed or before[-1] == blue)
    serving(app, "v3")
    replace_image("v2")
    control(failed, "rollback")
    restored = wait(undo["runId"], predicate=lambda item: item["finished"], seconds=120)
    assert restored["run"]["release"]["result"] == "Restored", restored["run"]["steps"][-1:]
    ready(green, replicas)
    assert (fixed or routing()[-1] == green) and http(api(app, "?view=live"))["stableVerified"]
    serving(app, "v2")
    emit("warm-rollback-guard", release=rid, rollback=undo["runId"], serviceUnchanged=True,
         autoscaling=not fixed, restoredAfterCorrection=True, requests=20)


def main():
    guard()
    apply({"apiVersion": "rbac.authorization.k8s.io/v1", "kind": "RoleBinding",
           "metadata": {"name": "agentcd-autoscaling", "namespace": "shop"},
           "roleRef": {"apiGroup": "rbac.authorization.k8s.io", "kind": "ClusterRole", "name": "agentcd-autoscaling"},
           "subjects": [{"kind": "ServiceAccount", "name": "agentcd", "namespace": "agentcd"}]})
    with closing(Stdio("onboarding,governance,operations")) as client:
        exercise(client, False, bootstrap=True)
        exercise(client, False)
        routing_safety(client, foreign=True)
        routing_safety(client, foreign=False)
        routing_safety(client, foreign=False, fixed=True)
        adopted_config_rollback(client)
        if REAL_KEDA:
            kube("wait", "--for=condition=Established", "--timeout=60s", "crd/scaledobjects.keda.sh")
            kube("wait", "--for=condition=Available", "--timeout=120s", "apiservice/v1beta1.external.metrics.k8s.io")
        else:
            fixture_crd()
        exercise(client, True)


if __name__ == "__main__":
    main()
