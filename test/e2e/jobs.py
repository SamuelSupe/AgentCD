import json
import time

from harness import (TARGET, action, cli, control, emit, get, guard, http, job, kube,
                     request_id, run, versions, wait)
from leadership import restart_service


def submit_job(body, key=None, status=202, **kwargs):
    return http("operations", {"target": TARGET, "action": body, **kwargs},
                key or request_id("job"), status=status)


def running_job(data):
    op = data["run"]["steps"][-1] if data["run"]["steps"] else {}
    return op.get("state") == "Started" and op.get("job", {}).get("pod")


def register_template(name, script, **options):
    # Administrator provisioning in the disposable cluster, outside the Agent API.
    guard()
    rule = get("releasepolicy", "shop-orders")["spec"]["rules"][0]
    base = next(j for j in rule["jobs"] if j["name"] == "smoke-v1")
    template = {**base, "name": name, "script": script, **options}
    patch = [{"op": "add", "path": "/spec/rules/0/jobs/-", "value": template}]
    kube("-n", "agentcd", "patch", "releasepolicy", "shop-orders", "--type=json", "-p", json.dumps(patch))


def template_tests():
    denied = job("not-approved")
    assert submit_job(denied, status=403)["error"]["code"] == "FORBIDDEN"
    submit_job({**job("smoke-v1"), "script": "echo changed"}, status=400)
    submit_job({**job("smoke-v1"), "image": "agentcd-orders:v1"}, status=422)
    key = request_id("fixed")
    fixed = submit_job(job("smoke-v1"), key)
    assert submit_job(denied, key, status=409)["error"]["code"] == "REQUEST_ID_CONFLICT"
    result = wait(fixed["runId"], "Completed")
    op = result["run"]["steps"][0]
    assert op["job"]["exitCode"] == 0 and op["job"]["stopped"]
    admission = get("changerequest", fixed["runId"].replace("run-", "req-", 1))["spec"]
    assert len(admission["templateDigest"]) == 64
    assert admission["templateDigest"] == op["templateDigest"] == result["run"]["plan"]["steps"][0]["templateDigest"]
    recorded = get("workflowrun", fixed["runId"])["status"]["steps"][0]
    assert recorded["job"]["exitCode"] == 0 and "output" not in recorded["result"]
    assert "echo fixed-ok" not in json.dumps(recorded)
    assert "echo fixed-ok" not in json.dumps(run(fixed["runId"]))
    emit("template", job=op["job"]["uid"], fixed="smoke-v1", denied=["unknown", "script", "image"])
    kube("-n", "shop", "delete", "job", op["job"]["name"], "--cascade=foreground", "--wait")
    final = run(fixed["runId"])
    assert final["runState"] == "Completed" and final["run"]["steps"][0]["job"]["exitCode"] == 0
    emit("A09", runId=fixed["runId"], jobRemoved=True, exitCode=0)
    # The deadline includes authorization and dispatch. Leave time to create
    # the Job, then wait for its Pods to terminate before checking the result.
    register_template("timeout-check", "sleep 60")
    timeout = submit_job(job("timeout-check"), timeoutSeconds=15)
    failed = wait(timeout["runId"], "Failed", seconds=75)
    timed = failed["run"]["steps"][0]
    recorded = timed.get("job") or {}
    observed = get("job", recorded["name"], "shop") if recorded.get("uid") else {}
    conditions = observed.get("status", {}).get("conditions", [])
    reasons = [c.get("reason") for c in conditions if c["status"] == "True"]
    emit("job-timeout", runId=timeout["runId"], code=timed.get("code"), job=recorded.get("uid"),
         dispatched=timed.get("dispatched", False), startedAt=timed.get("startedAt"), deadline=timed.get("deadline"),
         terminal=recorded.get("terminal"), stopped=recorded.get("stopped"), exitCode=recorded.get("exitCode"), reasons=reasons)
    assert recorded.get("uid") and recorded["uid"] == observed["metadata"]["uid"], "missing or replaced Job"
    assert timed["code"] == "TIMEOUT" and recorded.get("terminal") == "Timeout" and recorded.get("stopped"), (
        timed["state"], timed["code"], reasons)
    assert cli("run", "context", timeout["runId"])["runState"] == "Failed"


def finish_job(op):
    pod = op["job"]["pod"]
    kube("-n", "shop", "wait", "--for=condition=Ready", "pod/" + pod, "--timeout=45s")
    kube("-n", "shop", "exec", pod, "-c", "script", "--", "touch", "/tmp/finish")


def reattach():
    deploy = get("deployment", "orders", "shop")
    old = deploy["spec"]["replicas"]
    # Keep the Job active until the test observes draining, even on a slow rollout.
    barrier = "until [ -f /tmp/finish ]; do sleep 1; done; "
    register_template("restart-check", barrier + "echo still-the-same-job")
    register_template("migrate", barrier + "echo delegated", purpose="migration")
    rid = submit_job(job("restart-check"))["runId"]
    original = wait(rid, predicate=running_job)
    op = original["run"]["steps"][0]
    pod_uids = restart_service()
    reloaded = run(rid)
    assert reloaded["run"]["steps"][0]["job"]["uid"] == op["job"]["uid"]
    handoff = control(reloaded, "takeover", leaseSeconds=90)
    assert handoff["controlMode"] == "Draining"
    early = http("operations", {"runId": rid, **versions(handoff), "action": action("scale", name="orders", replicas=6)},
                 request_id("early"), status=409)
    assert early["error"]["code"] == "CONTROL_CHANGED"
    assert get("deployment", "orders", "shop")["spec"]["replicas"] == old
    finish_job(op)
    taken = wait(rid, mode="Delegated")
    finished = taken["run"]["steps"][0]
    assert finished["job"]["uid"] == op["job"]["uid"] and finished["job"]["stopped"]
    matching = [i for i in get("job", ns="shop")["items"]
                if i["metadata"]["annotations"].get("agentcd.io/operation") == op["operationId"]]
    assert len(matching) == 1 and matching[0]["metadata"]["uid"] == op["job"]["uid"]
    emit("A04-job", runId=rid, job=op["job"]["uid"], pods=pod_uids, count=len(matching))
    change = http("operations", {"runId": rid, **versions(taken), "action": job("migrate")}, request_id("delegated"))
    busy = wait(rid, predicate=running_job)
    assert busy["run"]["steps"][-1]["operationId"] == change["operationId"]
    returned = control(busy, "handback", resumeAt={"stepId": "$end", "iteration": 1})
    assert returned["controlMode"] == "Draining"
    paused = run(rid)
    assert len(paused["run"]["steps"]) == 2 and paused["run"]["control"]["mode"] == "Draining"
    finish_job(paused["run"]["steps"][-1])
    blocked = wait(rid, mode="Draining", predicate=lambda d: d["run"]["steps"][-1]["state"] == "Unknown")
    proof = blocked["run"]["steps"][-1]
    assert proof["code"] == "EVIDENCE_REQUIRED" and proof["job"]["stopped"]
    assert len(blocked["run"]["steps"]) == 2
    control(blocked, "resolve", operationId=proof["operationId"], resolution="Succeeded",
            evidence="simulated://verified-no-outstanding-change/" + proof["job"]["uid"])
    done = wait(rid, "Completed")
    assert done["run"]["steps"][-1]["state"] == "Succeeded"
    emit("A07-reverse", runId=rid, evidence=proof["code"], transition=["Draining", "Managed"], manual=proof["operationId"])


def cancel_job():
    register_template("stop-check", "trap 'sleep 3; exit 1' TERM; while true; do sleep 1; done")
    rid = submit_job(job("stop-check"))["runId"]
    live = wait(rid, predicate=running_job)
    op = live["run"]["steps"][0]
    time.sleep(1)
    draining = control(live, "takeover", cancelActive=True, leaseSeconds=60)
    assert draining["controlMode"] == "Draining"
    notified = wait(rid, predicate=lambda d: d["run"]["steps"][0].get("job", {}).get("cancelRequested"))
    assert notified["run"]["control"]["mode"] == "Draining"
    holder = wait(rid, mode="Delegated", seconds=40)
    final = holder["run"]["steps"][0]
    assert final["state"] == "Cancelled" and final["job"]["stopped"] and len(holder["run"]["steps"]) == 1
    assert get("deployment", "orders", "shop")["spec"]["replicas"] != 8
    control(holder, "cancel")
    wait(rid, "Cancelled")
    emit("A07-cancel", runId=rid, job=op["job"]["uid"], cancelRequested=True,
         confirmed=final["job"]["stopped"], state=final["state"])


if __name__ == "__main__":
    guard()
    template_tests()
    reattach()
    cancel_job()
