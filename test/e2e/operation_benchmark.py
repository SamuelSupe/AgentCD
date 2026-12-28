"""Time durable observe operations on the isolated orders demo."""
import argparse
import json
import time

from harness import run, TARGET, get, guard, http, request_id


def workload():
    meta = get("deployment", "orders", "shop")["metadata"]
    return meta["uid"], meta["generation"]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rounds", type=int, default=15)
    args = parser.parse_args()
    if args.rounds < 1:
        parser.error("rounds must be positive")
    guard()
    before = workload()
    payload = {"target": TARGET, "action": {"type": "observe", "name": "orders"}}
    samples = []
    runs = set()
    for i in range(-2, args.rounds):
        key = request_id("observe")
        started = time.perf_counter_ns()
        accepted = http("operations", payload, key, status=202)
        ack = time.perf_counter_ns()
        rid = accepted["runId"]
        assert not accepted["replayed"] and rid not in runs
        runs.add(rid)
        path = f"runs/{rid}/watch?waitSeconds=10"
        status = http(path)
        while not status["finished"]:
            if status["timedOut"] or time.perf_counter_ns() - started > 15_000_000_000:
                raise RuntimeError(f"observe did not complete for {rid}")
            status = http(path + "&cursor=" + status["cursor"])
        finished = time.perf_counter_ns()
        assert status["runState"] == "Completed" and not status.get("archived")
        replay = http("operations", payload, key, status=200)
        end = time.perf_counter_ns()
        assert replay["replayed"] and replay["runId"] == rid and replay["commandState"] == "Applied"
        attempt, = run(rid)["run"]["steps"]
        assert attempt["type"] == "observe" and attempt["state"] == "Succeeded"
        if i >= 0:
            samples.append({"acceptedNs": ack - started, "finishedNs": finished - started,
                            "replayNs": end - finished})
    projections = {row["metadata"]["name"]: row["status"] for row in get("workflowruns")["items"]
                   if row["metadata"]["name"] in runs}
    assert set(projections) == runs
    assert all(r["runState"] == "Completed" and len(r["steps"]) == 1 for r in projections.values())
    assert workload() == before
    print(json.dumps({"samples": samples, "verifiedProjections": len(projections),
                      "workloadGeneration": before[1]}))


if __name__ == "__main__":
    main()
