import time

from harness import TARGET, cli, emit, get, guard, http, request_id, wait


def limits():
    before = len(get("workflowruns")["items"])
    for params in [
        {"type": "scale", "name": "orders", "replicas": 11},
        {"type": "deploy", "name": "orders", "container": "app", "image": "example.invalid/orders:other",
         "replicas": 1, "port": 8080, "track": "stable"},
        {"type": "job", "template": "not-registered"},
    ]:
        error = http("operations", {"target": TARGET, "action": params}, request_id("limit"), status=403)
        assert error["error"]["code"] == "FORBIDDEN"
    now = time.time()
    for delta, expected, status in [(600, "REQUEST_ID_INVALID", 400), (-31 * 86400, "REQUEST_ID_EXPIRED", 410)]:
        bad = time.strftime("%Y%m%dT%H%M%SZ-invalid", time.gmtime(now + delta))
        result = http("operations", {"target": TARGET, "action": {"type": "observe", "name": "orders"}}, bad, status=status)
        assert result["error"]["code"] == expected
    assert len(get("workflowruns")["items"]) == before
    seen = set()
    after = ""
    while True:
        args = ["run", "list", "--namespace", "shop", "--app", "orders", "--limit", "5"]
        if after:
            args += ["--after", after]
        page = cli(*args)
        for item in page["items"]:
            assert item["target"] == TARGET and item["runId"] not in seen
            seen.add(item["runId"])
        after = page.get("next")
        if not after:
            break
    assert len(seen) == sum(item["spec"]["target"] == TARGET for item in get("workflowruns")["items"])
    short = http("operations", {"target": TARGET, "timeoutSeconds": 1,
                                "action": {"type": "wait", "seconds": 10}}, request_id())
    outcome = wait(short["runId"], "Failed")
    assert outcome["run"]["steps"][0]["code"] == "TIMEOUT"
    assert http("whoami")["cluster"]
    emit("A12-limits", rejected=5, pagedRuns=len(seen), deadlineEnforced=True)


if __name__ == "__main__":
    guard()
    limits()
