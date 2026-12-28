"""Lifecycle hook drills in a disposable Kind cluster, including loss of a completed Pod."""
import contextlib
import json

from disaster import disposable, scale
from harness import Stdio, emit, get, kube, run, wait
from leadership import await_replacement, leader
from lifecycle import promote, submit, verify


def configure():
    # Use the documented hook templates and the local orders images and identity.
    hooks = get("deliveryapplication", "shop.checkout")["spec"]["hooks"]
    example = get("releasepolicy", "shop-checkout")["spec"]["rules"][0]
    rule = get("releasepolicy", "shop-shipping")["spec"]["rules"][0]
    rule["actions"].append("job")
    rule["resources"]["Secret"] = example["resources"]["Secret"]
    rule["jobs"] = example["jobs"]
    for job in rule["jobs"]:
        job["serviceAccount"] = "orders-script"
        if job["name"] == hooks["postDeploy"]["template"]:
            # A leftover preview may be healthy but still serve the previous slot.
            job["script"] = r"""
                for i in 1 2 3 4 5 6 7 8 9 10; do
                    wget -T 2 -qO- "http://$AGENTCD_PREVIEW_SERVICE_HOST:$AGENTCD_PREVIEW_SERVICE_PORT/healthz" |
                        grep -Fq '"version":"'"$AGENTCD_TARGET_VERSION"'"' && break
                    test "$i" -lt 10 || exit 1
                    sleep 1
                done
            """ + job["script"]
        if job["name"] == hooks["prePromote"]["template"]:
            job["script"] = """
                if [ "$AGENTCD_TARGET_VERSION" = v2 ]; then
                    sleep 15
                    printf '{"status":"failed"}' > "$AGENTCD_OUTPUT_PATH"
                    exit 0
                fi
            """ + job["script"]
        if job["name"] == hooks["postPromote"]["template"]:
            job["script"] = """
                test "$SIMULATED_REGRESSION" = yes || exit 75
                printf '{"status":"failed","code":"REGRESSION"}' > "$AGENTCD_OUTPUT_PATH"
            """
    kube("-n", "shop", "create", "secret", "generic", "checkout-hook-creds",
         "--from-literal=SIMULATED_REGRESSION=yes")
    for kind, name, patch in (("releasepolicy", "shop-shipping", {"rules": [rule]}),
                              ("deliveryapplication", "shop.shipping", {"hooks": hooks})):
        kube("-n", "agentcd", "patch", kind, name, "--type=merge", "-p", json.dumps({"spec": patch}))


def lose_pod(rid):
    def active(data):
        steps = data["run"]["steps"]
        return steps and steps[-1]["stepId"] == "hook_prePromote" and steps[-1].get("job", {}).get("pod")

    job = wait(rid, predicate=active, seconds=120)["run"]["steps"][-1]["job"]
    old = leader()
    try:
        scale(0)
        kube("-n", "shop", "wait", "--for=condition=Complete", "job/" + job["name"], "--timeout=45s")
        status = get("pod", job["pod"], "shop")["status"]["containerStatuses"][0]["state"]["terminated"]
        assert status["exitCode"] == 0 and json.loads(status["message"])["status"] == "failed", status
        kube("-n", "shop", "delete", "pod", job["pod"], "--wait")
    finally:
        scale(2)
        await_replacement(old)


def rollback(client, version):
    rid = submit(client, "shipping", version)
    if version == "v2":
        lose_pod(rid)
    result = wait(rid, predicate=lambda d: d["finished"] or d["runState"] in ("WaitingDecision", "Paused"),
                  seconds=150)
    steps = result["run"]["steps"]
    assert result["run"]["release"]["result"] == "Restored", (result["run"]["release"], steps[-1:])
    hooks = {s["job"]["hook"]["stage"]: s["job"]["hook"] for s in steps if s.get("job")}
    assert hooks["postDeploy"]["outcome"] == "Passed", hooks
    if version == "v2":
        assert hooks["prePromote"]["outcome"] == "Inconclusive", hooks
        assert hooks["prePromote"]["code"] == "INVALID_HOOK_OUTPUT", hooks
        assert not any(s["stepId"] == "switch" for s in steps) and "postRollback" not in hooks
    else:
        assert hooks["postPromote"]["code"] == "REGRESSION" and hooks["postRollback"]["outcome"] == "Passed"
        assert sum(s.get("undoOf") == "hook:postRollback" for s in steps) == 1
    verify("shipping", "v1")
    emit("hook-rollback", runId=rid, version=version, hooks=hooks, outcome=result["outcome"])


if __name__ == "__main__":
    disposable()
    configure()
    with contextlib.closing(Stdio()) as client:
        first = run(promote(client, "shipping", "v1"))
        post, = [s for s in first["run"]["steps"] if s["stepId"] == "hook_postDeploy"]
        assert post["job"]["hook"]["outcome"] == "Passed", post
        rollback(client, "v2")
        rollback(client, "v3")
