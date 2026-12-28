"""Exercise a registered irreversible migration against a separate SQLite database."""
from contextlib import closing
import json
import os
from tempfile import TemporaryDirectory

from harness import Stdio, emit, get, guard, job, kube, wait, wait_for
from leadership import restart_service
from lifecycle import promote, target, verify

APP = "shipping"
TARGET = target(APP)
TEMPLATE = "add-shipping-zone"
EFFECT = {"type": "database", "reversibility": "irreversible", "verification": "externalReceipt",
          "instructions": "Check the shipping schema and ledger by operation ID. A Kubernetes rollback keeps this column."}

# The fixture exposes exactly one operation on one private synthetic database.
# The Job has no service-account token. Inspect the ledger out of band.
SERVER = r"""
import re, sqlite3
from http.server import BaseHTTPRequestHandler, HTTPServer
db = sqlite3.connect("/data/shipping.db")
db.executescript('''
CREATE TABLE IF NOT EXISTS orders (id INTEGER PRIMARY KEY);
CREATE TABLE IF NOT EXISTS migration (id TEXT PRIMARY KEY);
CREATE TABLE IF NOT EXISTS dispatch (id TEXT NOT NULL);
''')
class Migration(BaseHTTPRequestHandler):
    def do_POST(self):
        oid = self.rfile.read(int(self.headers["Content-Length"])).decode()
        if self.path != "/zone" or not re.fullmatch(r"op-[0-9a-f]{36}", oid):
            self.send_error(400)
            return
        with db:
            db.execute("INSERT INTO dispatch VALUES (?)", (oid,))
            if db.execute("INSERT OR IGNORE INTO migration VALUES (?)", (oid,)).rowcount:
                db.execute("ALTER TABLE orders ADD COLUMN zone TEXT")
        self.send_response(200)
        self.end_headers()
HTTPServer(("", 8080), Migration).serve_forever()
"""
LEDGER = """
import json, sqlite3
db = sqlite3.connect("file:/data/shipping.db?mode=ro", uri=True)
print(json.dumps({"columns": [x[1] for x in db.execute("PRAGMA table_info(orders)")],
                  "receipts": [x[0] for x in db.execute("SELECT id FROM migration")],
                  "dispatches": db.execute("SELECT count(*) FROM dispatch").fetchone()[0]}))
"""


def read_ledger():
    return json.loads(kube("-n", "shop", "exec", "migration-ledger", "--", "python", "-c", LEDGER))


def provision():
    pod = {"apiVersion": "v1", "kind": "Pod", "metadata": {"name": "migration-ledger", "namespace": "shop"},
           "spec": {"automountServiceAccountToken": False, "securityContext": {"runAsUser": 65532, "fsGroup": 65532},
                    "volumes": [{"name": "data", "emptyDir": {}}],
                    "containers": [{"name": "sqlite", "image": "python:3.13-alpine", "imagePullPolicy": "Never",
                                    "command": ["python", "-c", SERVER],
                                    "volumeMounts": [{"name": "data", "mountPath": "/data"}],
                                    "readinessProbe": {"tcpSocket": {"port": 8080}, "periodSeconds": 1}}]}}
    kube("create", "-f", "-", data=json.dumps(pod))
    kube("-n", "shop", "wait", "--for=condition=Ready", "pod/migration-ledger", "--timeout=60s", timeout=70)
    ip = get("pod", "migration-ledger", "shop")["status"]["podIP"]
    assert read_ledger() == {"columns": ["id"], "dispatches": 0, "receipts": []}
    base = get("releasepolicy", "shop-orders")["spec"]["rules"][0]["jobs"][0]
    template = {**base, "name": TEMPLATE, "purpose": "migration", "effect": EFFECT,
                "script": f'wget -qO- --post-data="$AGENTCD_OPERATION_ID" http://{ip}:8080/zone'}
    patch = [{"op": "add", "path": "/spec/rules/0/actions/-", "value": "job"},
             {"op": "add", "path": "/spec/rules/0/jobs", "value": [template]}]
    kube("-n", "agentcd", "patch", "releasepolicy", "shop-shipping", "--type=json", "-p", json.dumps(patch))


def current(client):
    items = client.call("agent_inbox", {**TARGET, "view": "pending"})["items"]
    return [work for item in items for work in item["pending"]]


def recover(client):
    # No prior request ID, run ID, local journal, subscription or event cursor.
    row, = client.call("request_get", {**TARGET, "view": "unresolved"})["items"]
    assert row["kind"] == "operation" and row["state"] == "Applied" and len(row["digest"]) == 64
    key, rid = row["requestId"], row["runId"]
    pending, = current(client)
    assert pending["type"] == "resolution" and pending["runId"] == rid
    oid = pending["operationId"]
    page, = client.call("agent_inbox", TARGET)["items"]
    alerts = [e for e in page["events"] if e["runId"] == rid and e["type"] == "operation.resolution_required"]
    assert len(alerts) == 1 and alerts[0]["operationId"] == oid
    client.call("inbox_ack", {"target": TARGET, "cursor": page["cursor"]})
    assert not client.call("agent_inbox", TARGET)["items"][0]["events"] and current(client) == [pending]
    ctx = client.call("run_context", {"runId": rid})
    assert ctx["blockingOperations"] == [oid] and ctx["attempts"][-1]["effect"] == EFFECT
    assert ctx["outcome"]["requiresAction"] and ctx["outcome"]["externalReviewRequired"]
    assert ctx["rollbackLimits"][0]["operationId"] == oid and not ctx["rollbackLimits"][0]["receiptRecorded"]
    actual = read_ledger()
    assert actual == {"columns": ["id", "zone"], "receipts": [oid], "dispatches": 1}, actual
    resolve, = [a for a in ctx["actions"] if a["arguments"].get("control") == "resolve"]
    assert resolve["available"] and resolve["arguments"]["operationId"] == oid
    client.call("run_control", {**resolve["arguments"], "resolution": "Succeeded", "evidence": "sqlite://shipping/migration/" + oid})
    ctx = client.call("run_context", {"runId": rid})
    result = ctx["attempts"][-1]
    assert result["state"] == "Succeeded" and not result.get("code") and not result.get("message")
    assert result["evidence"] == "sqlite://shipping/migration/" + oid
    if ctx["control"]["mode"] == "Suspended" and not ctx["finished"]:
        resume, = [a for a in ctx["actions"] if a["arguments"].get("control") == "resume"
                   and a["arguments"]["resumeAt"]["stepId"] == "$end"]
        client.call("run_control", resume["arguments"])
    wait(rid, "Completed")
    replay = client.call("operation_submit", {"target": TARGET, "action": job(TEMPLATE), "requestId": key})
    assert replay["replayed"] and replay["runId"] == rid
    assert replay["rollbackLimits"][0]["receiptRecorded"] and not replay["outcome"].get("externalReviewRequired")
    assert not current(client)
    events = client.call("agent_inbox", TARGET)["items"][0]["events"]
    completed, = [e for e in events if e["runId"] == rid]
    assert completed["type"] == "operation.completed" and completed["operationId"] == oid
    assert completed["status"] == "Completed" and not completed.get("code")
    assert not client.call("request_get", {**TARGET, "view": "unresolved"})["items"]
    assert any(x["requestId"] == key for x in client.call("request_get", {**TARGET, "view": "recent"})["items"])
    emit("migration-reconnected", runId=rid, operationId=oid, freshJournal=True, pendingAfterAck=True,
         externalReceipt=True, replayed=True, **actual)
    return oid


def verify_rollback(client, source, before, oid):
    p = client.call("release_plan", {**TARGET, "releaseVersion": "v3"})
    assert p["allowed"] and any(x["code"] == "EXTERNAL_EFFECTS" for x in p["findings"])
    assert p["previewDigest"] != before
    rejected = client.call("release_submit", {"target": TARGET, "releaseVersion": "v3", "previewDigest": before}, error=True)
    assert rejected["error"]["code"] == "PREVIEW_STALE"
    limit, = p["release"]["rollbackLimits"]
    assert limit["operationId"] == oid and limit["count"] == 1 and limit["receiptRecorded"]
    assert limit["type"] == "database" and limit["reversibility"] == "irreversible"
    with closing(Stdio("operations")) as ops:
        ready = ops.call("rollback_readiness", TARGET)
        assert ready["rollbackScope"] == "ManagedKubernetesOnly" and ready["rollbackLimits"] == [limit]
    start = client.call("release_rollback", {"target": TARGET, "sourceRunId": source})
    assert start["rollbackLimits"] == [limit]
    wait(start["runId"], "Completed", seconds=150)
    done = client.call("run_context", {"runId": start["runId"]})
    result = done["outcome"]
    assert result["recovery"] == "Succeeded" and result["deliveryOutcome"] == "Restored"
    assert result["externalReviewRequired"] and result["rollbackScope"] == "ManagedKubernetesOnly"
    assert result["businessVerdict"] == "NotEvaluated" and result["stableVersion"] == "v1"
    top = client.call("release_history", TARGET)["items"][0]
    assert top["outcome"] == result and top["rollbackLimits"] == [limit]
    assert client.call("app_inspect", {**TARGET, "view": "summary"})["rollbackLimits"] == [limit]
    verify(APP, "v1")
    actual = read_ledger()
    assert actual == {"columns": ["id", "zone"], "receipts": [oid], "dispatches": 1}, actual
    emit("migration-rollback", runId=start["runId"], outcome=result, oldPlanRejected=True, **actual)


if __name__ == "__main__":
    guard()
    provision()
    with closing(Stdio()) as first:
        promote(first, APP, "v1")
        source = promote(first, APP, "v2")
        p = first.call("release_plan", {**TARGET, "releaseVersion": "v3"})
        assert p["allowed"] and p["rollbackScope"] == "ManagedKubernetesOnly"
        assert p["optionalTemplateRisks"] == [{"template": TEMPLATE, "effect": EFFECT}]
        assert any(x["code"] == "IRREVERSIBLE_TEMPLATE" for x in p["findings"])
    dying = Stdio()
    try:
        dying.send("tools/call", {"name": "operation_submit", "arguments": {"target": TARGET, "action": job(TEMPLATE)}})
        wait_for("migration receipt", read_ledger, lambda ledger: ledger["dispatches"] == 1)
    finally:
        dying.disconnect()  # The model never received the response.
    with TemporaryDirectory() as home, closing(Stdio(env={**os.environ, "AGENTCD_STATE_DIR": home})) as observer:
        wait_for("external resolution", lambda: current(observer), lambda work: work and work[0]["type"] == "resolution")
    restart_service()
    with TemporaryDirectory() as home, closing(Stdio(env={**os.environ, "AGENTCD_STATE_DIR": home})) as agent:
        verify_rollback(agent, source, p["previewDigest"], recover(agent))
