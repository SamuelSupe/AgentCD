"""Cross-entry query and tool discovery checks against the deployed server."""
from jsonschema import Draft202012Validator as Schema

from harness import Stdio, cli, decide, emit, guard, http, open_gate, wait


def contract():
    mcp = Stdio("diagnostics")
    try:
        mcp.send("tools/list", {})
        tools = {t["name"]: t for t in mcp.receive()["tools"]}
        local = cli("schema")
        assert all(tools[t["name"]]["inputSchema"] == t["inputSchema"] and
                   tools[t["name"]]["outputSchema"] == t["outputSchema"] for t in local)
        receipt = open_gate()
        # The worker can advance the gate before the server reads the receipt snapshot.
        assert receipt["commandState"] == "Applied" and not receipt["replayed"], receipt
        assert receipt["runState"] in ("Queued", "Running", "WaitingDecision"), receipt
        assert receipt["cursor"] and receipt["finished"] is False and "run" not in receipt, receipt
        run_id = receipt["runId"]
        decide(wait(run_id, "WaitingDecision"), "operation")
        wait(run_id, "Completed")
        path = f"runs/{run_id}/context?waitSeconds="
        context = Schema(tools["run_context"]["outputSchema"])
        for value in [0, -1, 31]:
            expected = "INVALID_WAIT"
            assert http(path + str(value), status=400)["error"]["code"] == expected
            assert cli("run", "context", run_id, "--wait-seconds", str(value),
                       error=True)["error"]["code"] == expected
            rejected = mcp.call("run_context", {"runId": run_id, "waitSeconds": value}, error=True)
            context.validate(rejected)
            assert rejected["error"]["code"] == expected
        for value in [0, -1, 101]:
            assert http(f"runs?limit={value}", status=400)["error"]["code"] == "INVALID_PAGE"
            assert cli("run", "list", "--limit", str(value), error=True)["error"]["code"] == "INVALID_PAGE"
            assert mcp.call("run_list", {"limit": value}, error=True)["error"]["code"] == "INVALID_PAGE"
        for query, code in [("abc", "INVALID_WAIT"), ("30&waitSeconds=2", "INVALID_ARGUMENT")]:
            assert http(path + query, status=400)["error"]["code"] == code
        assert http(f"runs/{run_id}/revisions/0", status=400)["error"]["code"] == "INVALID_REVISION"
        assert cli("run", "list", "--limit", "3", body={"limit": 4}, error=True)["error"]["code"] == "INVALID_ARGUMENT"
        assert http("runs?limit=1") == cli("run", "list", "--limit", "1") == mcp.call("run_list", {"limit": 1})
        result = mcp.call("run_context", {"runId": run_id, "until": "finished", "waitSeconds": 1})
        context.validate(result)
        assert result["finished"] and result["reason"] == "finished" and not result["timedOut"]
        emit("entry-contract", toolCount=len(tools), compactReceipt=True, consistentLimits=True,
             conflictingInputsRejected=True, validated=["run_context"])
    finally:
        mcp.close()


if __name__ == "__main__":
    guard()
    contract()
