"""The CLI and MCP resource must serve the shipped documents offline."""
import contextlib
import os

from harness import ROOT, Stdio, cli, command, emit


def check_skills():
    env = {k: v for k, v in os.environ.items() if not k.startswith("AGENTCD_")}
    docs = cli("skill", "list", env=env)
    assert {x["name"] for x in docs} == {"agentcd-cli", "agentcd-mcp"}
    # No live endpoint, token or Kubernetes access is needed for discovery.
    with contextlib.closing(Stdio(env=env)) as client:
        assert client.call("identity_get", {}, error=True)["error"]["code"] == "CLIENT_CONFIG"
        client.send("resources/list", {})
        resources = {x["uri"]: x for x in client.receive()["resources"]}
        assert set(resources) == {d["uri"] for d in docs}
        for doc in docs:
            name, uri = doc["name"], doc["uri"]
            kind = name.removeprefix("agentcd-")
            expected = (ROOT / "skills" / name / "SKILL.md").read_text()
            via_cli = command("agentctl", "skill", "get", kind, env=env).stdout
            assert via_cli == expected and resources[uri]["mimeType"] == "text/markdown"
            client.send("resources/read", {"uri": uri})
            body, = client.receive()["contents"]
            assert body["uri"] == uri and body["text"] == expected
        assert command("agentctl", "skill", "get", env=env).stdout == (ROOT / "skills/agentcd-cli/SKILL.md").read_text()
    emit("english-agent-skills", skills=[d["name"] for d in docs], offline=True,
         matched=["CLI", "MCP resources/read", "SKILL.md"])


if __name__ == "__main__":
    check_skills()
