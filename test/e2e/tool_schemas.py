"""Live contract check. Uses jsonschema and a disposable shop Demo."""
from contextlib import closing
import json
import os

from jsonschema import Draft202012Validator as Schema

from harness import ROOT, TARGET, Stdio, action, cli, emit, guard, request_id, versions, wait


def contracts():
    tools = {t["name"]: t for t in cli("schema", "--all")}
    for tool in tools.values():
        assert tool["role"] in ("core", "approval", "collaboration", "operations", "diagnostics",
                                "onboarding", "management", "artifacts", "governance", "bundle")
        Schema.check_schema(tool["inputSchema"])
        Schema.check_schema(tool["outputSchema"])
        reply = Schema(tool["outputSchema"])
        assert not reply.is_valid({}), tool["name"]
        assert not reply.is_valid({"error": {"code": "BUSY"}})
        reply.validate({"error": {"status": 409, "code": "BUSY", "message": "busy", "retryable": False}})
    api = cli("openapi")
    assert api["openapi"] == "3.1.0"
    operations = set()
    for path, methods in api["paths"].items():
        for method, contract in methods.items():
            name = contract["operationId"]
            assert name not in operations
            operations.add(name)
            assert tools[name]["path"] == path and tools[name]["method"].lower() == method
            if "requestBody" in contract:
                Schema.check_schema(contract["requestBody"]["content"]["application/json"]["schema"])
            for code in ["200", "202"]:
                if code in contract["responses"]:
                    success = contract["responses"][code]["content"]["application/json"]["schema"]
                    Schema.check_schema(success)
                    assert not Schema(success).is_valid({}), name
            for param in contract.get("parameters", []):
                Schema.check_schema(param["schema"])
    assert operations == set(tools) - {"request_local"}
    receipt = api["paths"]["/v1/requests/{requestId}"]["get"]["responses"]["200"]
    assert not Schema(receipt["content"]["application/json"]["schema"]).is_valid({"items": []})
    examples = sorted((ROOT / "examples" / "shop").glob("*.json"))
    examples += sorted((ROOT / "examples" / "releases").glob("*.json"))
    for path in examples:
        args = json.loads(path.read_text())
        Schema(tools["operation_submit"]["inputSchema"]).validate(args)
    emit("schema-check", version=api["info"]["version"], schemas=2 * len(tools),
         paths=len(api["paths"]), operations=len(operations), examples=[p.name for p in examples])
    return tools


CORE = set("""
identity_get app_list app_inspect artifact_list
release_plan release_submit release_rollback release_history run_context run_decide
run_control operation_submit agent_inbox inbox_ack request_get
""".split())


def advertised(client):
    client.send("tools/list", {})
    rows = client.receive()["tools"]
    assert len(rows) == len({r["name"] for r in rows})
    return {r["name"] for r in rows}


def discovery(tools):
    with closing(Stdio()) as client:
        assert advertised(client) == CORE == {t["name"] for t in cli("schema")}
        grants = set(client.call("identity_get", {"view": "permissions"})["extensions"])
        assert {"event_subscribe", "run_watch"} <= grants and "webhook_control" not in grants
    with closing(Stdio("diagnostics")) as client:
        names = advertised(client)
        assert CORE < names and "run_watch" in names and "event_subscribe" not in names
    env = {**os.environ, "AGENTCD_TOKEN_FILE": os.environ["AGENTCD_DENIED_FILE"]}
    with closing(Stdio("all", env=env)) as denied:
        assert advertised(denied) == CORE
        assert not denied.call("app_list", {})["items"]
        failure = denied.call("app_inspect", {"namespace": "shop", "app": "catalog"}, error=True)
        assert failure["error"]["code"] == "FORBIDDEN"
    with closing(Stdio("all")) as client:
        names = advertised(client)
        assert names == CORE | grants and names <= set(tools)
        emit("role-discovery", core=len(CORE), authorized=len(names), total=len(tools),
             deniedExtensions=0, diagnosticIsolation=True)
        exercise(client, tools)


def exercise(client, tools):
    seen = set()

    def call(name, args, error=False):
        Schema(tools[name]["inputSchema"]).validate(args)
        reply = client.call(name, args, error=error)
        Schema(tools[name]["outputSchema"]).validate(reply)
        seen.add(name)
        return reply

    call("identity_get", {})
    apps = call("app_list", {})["items"]
    assert {x["target"]["app"] for x in apps} == {"catalog", "shipping"}
    target = {"namespace": "shop", "app": "shipping"}
    for view in ("all", "summary", "live", "diagnosis", "permissions"):
        data = call("app_inspect", {**target, "view": view})
        assert data["target"] == target
        if view in ("all", "permissions"):
            assert data["canPlan"]
    call("agent_inbox", {})
    assert not Schema(tools["agent_inbox"]["outputSchema"]).is_valid({"items": [{"target": target}]})
    assert not Schema(tools["release_plan"]["outputSchema"]).is_valid({"allowed": True})
    call("rollback_readiness", {**target, "releaseVersion": "v1"})
    rejected = call("inbox_ack", {"target": target, "cursor": "1.invalid"}, error=True)
    assert rejected["error"]["code"] == "INVALID_CURSOR"
    assert call("app_repair", {"target": target, "mode": "preview"})["blocked"] == "NO_STABLE_VERSION"
    assert not call("retention_status", target)["warning"]
    for category in ("runs", "pins"):
        assert not call("archive_list", {**target, "category": category})["items"]
    subscription = {"target": target, "subscription": "contracts"}
    call("event_subscribe", {**subscription, "cursor": "latest", "eventTypes": ["artifact.registered"]})
    page, = call("agent_inbox", {**target, "subscription": "contracts"})["items"]
    assert not page["events"]
    rejected = call("inbox_ack", {**subscription, "cursor": "1.invalid"}, error=True)
    assert rejected["error"]["code"] == "INVALID_CURSOR"
    call("event_unsubscribe", subscription)
    assert not call("release_history", target)["items"]
    plan = call("release_plan", {**target, "releaseVersion": "v1"})
    assert plan["allowed"], plan["findings"]
    assert not Schema(tools["release_plan"]["outputSchema"]).is_valid(
        {k: v for k, v in plan.items() if k != "previewDigest"})
    artifacts = call("artifact_list", target)
    assert {a["version"] for a in artifacts["items"]} == {"v1", "v2", "v3", "v4"}
    call("target_get", TARGET)
    body = {"target": TARGET, "action": action("decision"), "requestId": request_id("contract"),
            "externalTaskId": "test/contract-14"}
    accepted = call("operation_submit", body)
    rid = accepted["runId"]
    waiting = wait(rid, "WaitingDecision")
    base = {"runId": rid, **versions(waiting)}
    context = call("run_context", {"runId": rid, "view": "full"})
    assert context["run"]["steps"] == waiting["run"]["steps"]
    assert context["externalTaskId"] == accepted["externalTaskId"] == body["externalTaskId"]
    assert call("run_list", {"externalTaskId": body["externalTaskId"]})["items"][0]["runId"] == rid
    assert call("request_get", {"view": "recent", "externalTaskId": body["externalTaskId"]})["items"][0]["runId"] == rid
    actionable, = call("agent_inbox", {"view": "actionable", **TARGET})["items"]
    assert actionable["pending"][0]["available"]
    assert actionable["pending"][0]["tool"] == "run_decide" and actionable["pending"][0]["externalTaskId"] == body["externalTaskId"]
    validator = Schema(tools["run_context"]["outputSchema"])
    for field in ("actions", "controlEpoch", "cursor", "outcome", "runId", "control"):
        assert not validator.is_valid({k: v for k, v in context.items() if k != field}), field
    assert not validator.is_valid({**context, "actions": [{}]})
    assert not validator.is_valid({**context, "outcome": {"deliveryOutcome": "Promoted"}})
    assert not Schema(tools["operation_submit"]["outputSchema"]).is_valid(
        {k: v for k, v in accepted.items() if k != "requestId"})
    assert "run" not in accepted and accepted["outcome"]["deliveryOutcome"] == "InProgress"
    attention = call("run_watch", {"runId": rid, "cursor": context["cursor"], "until": "action", "waitSeconds": 4})
    assert attention["reason"] == "decision" and not attention["changed"] and not attention["timedOut"]
    pending, = call("agent_inbox", {"view": "pending", **TARGET})["items"]
    assert pending["pending"][0]["runId"] == rid and "cursor" not in pending
    requests = call("request_get", {"view": "unresolved", **TARGET})["items"]
    assert [x["requestId"] for x in requests] == [body["requestId"]]
    assert cli("agent", "inbox", "shop/orders", "--view", "pending")["items"] == [pending]
    assert cli("request", "get", "--view", "unresolved", "--namespace", "shop", "--app", "orders")["items"] == requests
    assert call("request_list", {**TARGET, "view": "unresolved"})["items"] == requests
    assert call("run_list", {**TARGET, "limit": 1})["items"]
    assert call("run_context", {"runId": rid})["outcome"] == context["outcome"]
    call("request_local", {"limit": 1})
    assert not call("run_watch", {"runId": rid, "cursor": context["cursor"]})["changed"]
    assert call("request_get", {"requestId": body["requestId"]})["runId"] == rid
    call("run_revision", {"runId": rid, "revision": 1})
    call("run_decide", {**base, "stepId": "operation", "iteration": 1, "decision": "continue"})
    wait(rid, "Completed")
    assert call("run_watch", {"runId": rid, "cursor": context["cursor"]})["finished"]
    assert not call("request_get", {"view": "unresolved", **TARGET})["items"]
    assert not call("agent_inbox", {"view": "pending", **TARGET})["items"]
    emit("live-schema", count=len(seen), tools=sorted(seen))


if __name__ == "__main__":
    guard()
    discovery(contracts())
