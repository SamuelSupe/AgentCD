"""Exercise actual process loss in the disposable, single-node Kind fixture."""
import os
from pathlib import Path
import time
import urllib.error

from harness import (TARGET, command, decide, emit, get, guard, http, job, request_id,
                     wait, wait_for)
from jobs import register_template, running_job
from leadership import await_replacement, leader


def probe_pair(node, term):
    # Pod Ready can lag process death and report the previous container.
    # Check both live listeners from inside the disposable node, using TLS.
    cert = Path(os.environ["AGENTCD_CA"]).read_text()
    pods = get("pod")["items"]
    if len(pods) != 2:
        return False
    for pod in pods:
        ip = pod["status"].get("podIP")
        if not ip or pod["metadata"].get("deletionTimestamp"):
            return False
        for path in ("readyz", "leaderz"):
            result = command("bash", "-ec",
                             'source scripts/docker.sh; docker_local exec -i "$1" curl -sS -o /dev/null -w "%{http_code}" '
                             '--noproxy "*" --max-time 2 --resolve "agentcd.agentcd.svc:8443:$2" --cacert /dev/stdin '
                             '"https://agentcd.agentcd.svc:8443/$3"', "probe", node, ip, path, data=cert, fail=False)
            expected = "200" if path == "readyz" or term.startswith(ip + "/") else "503"
            if result.returncode or result.stdout != expected:
                return False
    return leader() == term


def disrupt(signal):
    context = guard()
    assert context.startswith("kind-agentcd-test-")
    old = leader()
    ip, pod, term = old.split("/")
    obj = get("pod", pod)
    node = obj["spec"]["nodeName"]
    assert node == context.removeprefix("kind-") + "-control-plane"
    assert obj["status"]["podIP"] == ip and obj["metadata"]["labels"]["app.kubernetes.io/name"] == "agentcd"
    container, = obj["status"]["containerStatuses"]
    assert container["name"] == "agentcd" and container["containerID"].startswith("containerd://")
    task = container["containerID"].removeprefix("containerd://")

    def send(sig):
        command("bash", "-ec", 'source scripts/docker.sh; docker_local exec "$1" ctr -n k8s.io tasks kill --signal "$2" "$3"',
                "signal-test-controller", node, sig, task)

    start = time.monotonic()
    send(signal)
    try:
        successor = wait_for("successor", leader, lambda value: value and value != old, seconds=35)
        elected = time.monotonic() - start
    finally:
        if signal == "SIGSTOP":
            send("SIGCONT")
    def serving():
        try:
            reply = http("whoami", timeout=2)
        except (urllib.error.URLError, ConnectionError, TimeoutError, AssertionError):
            return False
        return reply["cluster"] == context.removeprefix("kind-") and leader() == successor

    wait_for("new leader reachable through the Service", serving, bool, seconds=60)
    available = time.monotonic() - start
    ready = await_replacement(old)
    assert ready == successor
    wait_for("one serving leader and one forwarding standby", lambda: probe_pair(node, ready), bool, seconds=60)
    if signal == "SIGTERM":
        # The new listener can be live before kubelet publishes the previous exit status.
        def previous_exit():
            status, = get("pod", pod)["status"]["containerStatuses"]
            return status.get("lastState", {}).get("terminated", {})

        previous = wait_for("terminated leader status", previous_exit,
                            lambda last: last.get("containerID") == container["containerID"])
        assert previous["exitCode"] == 0, previous
    return dict(disruption=signal, oldTerm=term, newTerm=ready.split("/")[2],
                electionSeconds=round(elected, 3), servingSeconds=round(available, 3),
                bothReadySeconds=round(time.monotonic() - start, 3))


def main():
    guard()
    register_template("failover-check", "sleep 18; echo one-job")
    for sig in ("SIGKILL", "SIGSTOP", "SIGTERM"):
        key = request_id("term")
        body = {"target": TARGET, "action": job("failover-check")}
        rid = http("operations", body, key, status=202)["runId"]
        before = wait(rid, predicate=running_job)["run"]["steps"][0]
        cut = disrupt(sig)
        replay = http("operations", body, key, status=200)
        assert replay["runId"] == rid and replay["replayed"]
        end = wait(rid, "Completed")["run"]
        op, = end["steps"]
        assert op["operationId"] == before["operationId"]
        jobs = [i for i in get("job", ns="shop")["items"]
                if i["metadata"]["annotations"].get("agentcd.io/operation") == op["operationId"]]
        assert len(jobs) == 1 and jobs[0]["metadata"]["uid"] == before["job"]["uid"] == op["job"]["uid"]
        assert leader().endswith("/" + cut["newTerm"])
        emit("leader-failover", **cut, runId=rid, jobUID=op["job"]["uid"], jobs=len(jobs), replayed=True, state=end["runState"])


if __name__ == "__main__":
    main()
