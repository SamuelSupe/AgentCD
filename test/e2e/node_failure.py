"""Freeze the leader's disposable Kind worker, keeping the control plane alive."""
from concurrent.futures import ThreadPoolExecutor
import re
import time
import urllib.error

from availability import probe_pair
from cluster_restore import docker
from disaster import disposable
from harness import run, TARGET, cli, decide, emit, get, http, request_id, wait, wait_for
from leadership import await_replacement, leader


def ready_nodes():
    return {n["metadata"]["name"] for n in get("nodes")["items"]
            if any(c["type"] == "Ready" and c["status"] == "True" for c in n["status"]["conditions"])}


def only_endpoint(pod):
    names = {e["targetRef"]["name"] for s in get("endpointslices")["items"]
             if s["metadata"]["labels"].get("kubernetes.io/service-name") == "agentcd-test"
             for e in s.get("endpoints", []) if e["conditions"].get("ready")}
    return names == {pod}


def stable_route(cluster):
    # An EndpointSlice update can precede the node's actual routing update.
    # Count fresh TLS connections and expose any lag instead of hiding it.
    consecutive = misses = 0

    def probe():
        nonlocal consecutive, misses
        try:
            assert http("whoami", timeout=2)["cluster"] == cluster
        except (urllib.error.URLError, ConnectionError, TimeoutError):
            consecutive = 0
            misses += 1
        else:
            consecutive += 1
        return consecutive

    wait_for("ten consecutive Service reads", probe, lambda count: count == 10, seconds=25, interval=.1)
    return misses


def main():
    cluster = disposable()
    assert re.fullmatch("agentcd-test-[0-9]+-[0-9]+-a", cluster)
    workers = {cluster+"-worker", cluster+"-worker2"}
    control = cluster+"-control-plane"
    assert ready_nodes() == workers | {control}
    pods = get("pods")["items"]
    assert len(pods) == 2 and {p["spec"]["nodeName"] for p in pods} == workers
    assert get("poddisruptionbudget", "agentcd")["spec"]["minAvailable"] == 1
    old = leader()
    victim = next(p["spec"]["nodeName"] for p in pods if p["metadata"]["name"] == old.split("/")[1])
    assert docker("inspect", victim, "--format", '{{index .Config.Labels "io.x-k8s.kind.cluster"}}') == cluster
    assert docker("inspect", victim, "--format", '{{index .Config.Labels "io.x-k8s.kind.role"}}') == "worker"
    assert probe_pair(control, old)
    def commands():
        return [c["spec"]["requestId"] for c in get("changerequests")["items"]]

    previous = commands()
    key = request_id("worker")
    body = {"target": TARGET, "action": {"type": "decision"}, "timeoutSeconds": 300}
    rid = http("operations", body, key, status=202)["runId"]
    before = wait(rid, "WaitingDecision")
    assert leader() == old and disposable() == cluster
    start = time.monotonic()
    misses = 0

    def replay():
        nonlocal misses
        try:
            return http("operations", body, key, status=200, timeout=2)
        except (urllib.error.URLError, ConnectionError, TimeoutError):
            misses += 1
        except AssertionError as err:
            if not isinstance(err.args[0], tuple) or err.args[0][1] != 503:
                raise
            misses += 1
        return None

    pool = ThreadPoolExecutor(max_workers=1)
    docker("pause", victim)
    try:
        # One CLI call during the outage, without a shell retry loop.
        read = pool.submit(cli, "run", "context", rid, "--view", "full")
        new = wait_for("election on survivor", leader, lambda x: x and x != old, seconds=45)
        elected = time.monotonic()-start
        survivor = new.split("/")[1]
        assert get("pod", survivor)["spec"]["nodeName"] in workers-{victim}
        recovered = wait_for("replay via Service", replay, bool, seconds=80)
        serving = time.monotonic()-start
        assert recovered["replayed"] and recovered["runId"] == rid
        assert read.result(timeout=45)["run"]["steps"] == before["run"]["steps"]
        wait_for("failed worker detected", ready_nodes, lambda nodes: nodes == (workers-{victim}) | {control},
                 seconds=100, interval=1)
        wait_for("stale endpoint withdrawn", lambda: only_endpoint(survivor), bool, seconds=60)
        routed = time.monotonic()-start
        route_misses = stable_route(cluster)
        stable = time.monotonic()-start
        # Until withdrawal a fresh raw TCP connection can still select the frozen node.
        # The single CLI read above must recover during the disruption on its own.
        assert before["run"]["steps"] == run(rid)["run"]["steps"]
        decision = request_id("survivor")
        decide(recovered, "operation", key=decision)
        end = wait(rid, "Completed")
        assert len(end["run"]["steps"]) == 1 and leader() == new
        assert docker("inspect", victim, "--format", "{{.State.Paused}}") == "true"
    finally:
        docker("unpause", victim)
        pool.shutdown()
    wait_for("recovered nodes", ready_nodes, lambda nodes: nodes == workers | {control}, seconds=120, interval=1)
    assert await_replacement(old) == new
    wait_for("one leader and a forwarding standby", lambda: probe_pair(control, new), bool, seconds=90)
    assert decide(recovered, "operation", key=decision, status=200)["replayed"]
    assert run(http("operations", body, key, status=200)["runId"])["run"]["steps"] == end["run"]["steps"]
    assert sorted(commands()) == sorted(previous + [key, decision])
    emit("worker-failover", workers=2, frozenWorker=victim, oldTerm=old.split("/")[2],
         newTerm=new.split("/")[2], runId=rid, electionSeconds=round(elected, 3),
         firstReplaySeconds=round(serving, 3), retryAttempts=misses, endpointConvergedSeconds=round(routed, 3),
         postWithdrawalTransportMisses=route_misses, tenConsecutiveReadsSeconds=round(stable, 3),
         healthyReads=10, singleCLIReadRecovered=True, completedWhileFrozen=True, unchangedDeadline=True, requestRecords=2,
         rejoinedWithoutDisplacement=True, restoredPairSeconds=round(time.monotonic()-start, 3))


if __name__ == "__main__":
    main()
