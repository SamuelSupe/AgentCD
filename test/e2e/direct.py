import hashlib
import json
import os

from harness import (ROOT, TARGET, cli, command, control, emit, get, guard, http, job,
                     kube, request_id, wait)


def direct_access():
    kube("apply", "-f", "examples/shop/direct-access.yaml")
    script = (ROOT / "examples/shop/direct-check.sh").read_text()
    digest = hashlib.sha256(script.encode()).hexdigest()
    image = os.environ["AGENTCD_KUBECTL_IMAGE"]
    grant = {"image": image, "interpreter": "/bin/sh", "serviceAccount": "orders-checker",
             "direct": True, "boundTarget": TARGET, "name": "replicas-v1", "purpose": "check", "script": script}
    policy = {"apiVersion": "agentcd.io/v1alpha1", "kind": "ReleasePolicy",
              "metadata": {"name": "shop-orders-checker", "namespace": "agentcd"},
              "spec": {"rules": [{
                  "subjects": ["system:serviceaccount:shop:orders-agent"],
                  "namespaces": ["shop"], "apps": ["orders"], "actions": ["job"], "jobs": [grant]
              }]}}
    kube("apply", "-f", "-", data=json.dumps(policy))
    user = "system:serviceaccount:shop:orders-checker"
    for resource, allowed in [("deployments/orders", True), ("deployments/other", False)]:
        auth = command("kubectl", "-n", "shop", "auth", "can-i", "get", resource,
                       "--as", user, fail=False)
        assert (auth.stdout.strip() == "yes") == allowed and auth.stdout.strip() in ("yes", "no"), auth.stderr
    write = command("kubectl", "-n", "shop", "auth", "can-i", "patch", "deployments/orders",
                    "--subresource=scale", "--as", user, fail=False)
    assert write.stdout.strip() == "no"
    rid = http("operations", {"target": TARGET, "action": job("replicas-v1")}, request_id("direct"))["runId"]
    pending = wait(rid, "Paused", mode="Suspended", seconds=45)
    op = pending["run"]["steps"][0]
    assert op["job"]["stopped"] and op["code"] == "EVIDENCE_REQUIRED"
    actual = get("deployment", "orders", "shop")
    count = actual["spec"]["replicas"]
    assert op["job"]["exitCode"] == 0 and count > 0
    receipt = control(pending, "resolve", operationId=op["operationId"], resolution="Succeeded",
                      evidence="kubernetes://shop/deployments/orders?resourceVersion=" + actual["metadata"]["resourceVersion"])
    control(receipt, "resume", resumeAt={"stepId": "$end", "iteration": 1})
    complete = wait(rid, "Completed")
    assert complete["run"]["steps"][-1]["state"] == "Succeeded"
    emit("template-bound-check", runId=rid, subject=user, resource="deployments/orders", replicas=count,
         readOnly=True, otherDeploymentsDenied=True, decision=op["code"], image=image, scriptDigest=digest)


if __name__ == "__main__":
    guard()
    direct_access()
