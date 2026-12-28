"""TLS receiver bound to the disposable Kind bridge. Drop a success reply."""
import contextlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import secrets
import socket
import ssl
import tempfile
import threading
from urllib.parse import urlsplit

from bootstrap_protection import patch_risk, restored
from harness import Stdio, cli, command, emit, get, guard, kube, wait_for
from lifecycle import gate, submit
from leadership import await_replacement, leader


@contextlib.contextmanager
def receiver(app="catalog", lose_first=True, standard=None):
    host = urlsplit(os.environ["AGENTCD_SERVER"]).hostname
    node, = [n for n in get("nodes")["items"] if "node-role.kubernetes.io/control-plane" in n["metadata"]["labels"]]
    assert host in [a["address"] for a in node["status"]["addresses"] if a["type"] == "InternalIP"]
    with socket.create_connection((host, 30443), timeout=5) as conn:
        address = conn.getsockname()[0]
    token = secrets.token_hex(16)
    received, applied = [], {}
    accept = threading.Event()

    class Sink(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_POST(self):
            assert self.path == "/incident" and self.headers.get("Authorization") == "Bearer " + token
            n = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            assert n["target"] == {"namespace": "shop", "app": app} and n["cluster"]
            n = n["event"]
            assert "hook" not in n
            assert self.headers["Idempotency-Key"] == n["id"]
            received.append(n)
            gate = standard if standard is not None and n["type"] != "release.circuit_opened" else accept
            if not gate.is_set():
                self.send_error(503)
                return
            if lose_first and n["id"] not in applied and not applied:
                applied[n["id"]] = n
                self.close_connection = True
                return
            applied[n["id"]] = n
            self.send_response(204)
            self.end_headers()

    with tempfile.TemporaryDirectory() as temp, ThreadingHTTPServer((address, 0), Sink) as server:
        cert, key = (str(Path(temp) / name) for name in ("test.crt", "test.key"))
        command("openssl", "req", "-x509", "-nodes", "-newkey", "rsa:2048", "-days", "1",
                "-keyout", key, "-out", cert, "-subj", "/CN=agentcd-receiver",
                "-addext", f"subjectAltName=IP:{address}")
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.load_cert_chain(cert, key)
        server.socket = context.wrap_socket(server.socket, server_side=True)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        try:
            url = f"https://{address}:{server.server_port}/incident"
            yield {"url": url, "token": token, "caPEM": Path(cert).read_text()}, received, applied, accept
        finally:
            server.shutdown()


def toggle(enabled):
    old = leader()
    args = get("deployment", "agentcd")["spec"]["template"]["spec"]["containers"][0]["args"]
    path = next(i for i, arg in enumerate(args) if arg.startswith("-event-webhook-config="))
    change = {"op": "replace", "path": f"/spec/template/spec/containers/0/args/{path}",
              "value": "-event-webhook-config=" + ("/event-webhook/destination.json" if enabled else "")}
    kube("-n", "agentcd", "patch", "deployment", "agentcd", "--type=json", "-p", json.dumps([change]))
    kube("-n", "agentcd", "rollout", "status", "deployment/agentcd", "--timeout=90s", timeout=100)
    await_replacement(old)


def exercise(received, applied, accept, standard):
    with contextlib.closing(Stdio()) as client:
        rid = submit(client, "shipping", "v1")
        gate(rid)
    r = restored(rid)
    assert r["release"]["incident"]["code"] == "DECISION_TIMEOUT"

    def report(lane="incident"):
        return cli("webhook", "status", "shop/shipping", "--lane", lane)

    first = wait_for("failed HTTPS receipt", report,
                     lambda item: item["delivery"].get("lastError") == "HTTP_503")
    urgent = first["head"]
    assert urgent["type"] == "release.circuit_opened" and urgent["runId"] == rid
    assert report("standard")["pending"] and not applied
    warning = wait_for("Kubernetes Warning", lambda: get("incidentnotification", rid),
                       lambda obj: obj.get("status", {}).get("phase") == "Delivered")["status"]["event"]
    assert warning["deliveredAt"]
    old = leader()
    kube("-n", "agentcd", "delete", "pod", old.split("/")[1], "--wait=false")
    await_replacement(old)
    accept.set()
    final = wait_for("priority redelivery", report, lambda obj: not obj["pending"], seconds=120)
    assert not final["deadCount"] and final["delivery"]["ack"] >= urgent["sequence"]
    assert report("standard")["pending"] and list(applied) == [urgent["id"]]
    assert get("incidentnotification", rid)["status"]["event"] == warning
    copies = [x for x in received if x["id"] == urgent["id"]]
    assert len(copies) >= 3 and all(x == applied[urgent["id"]] for x in copies)
    assert all(k not in copies[0] for k in ("token", "evidence", "url"))
    standard.set()
    end = wait_for("standard delivery", lambda: report("standard"), lambda obj: not obj["pending"], seconds=120)
    assert not end["deadCount"] and len(applied) >= 3
    page, = cli("agent", "inbox", "shop/shipping", "--after", "start", "--limit", "100")["items"]
    expected = {row["id"]: row for row in page["events"] if row.get("runId") == rid}
    assert expected == applied
    emit("priority-webhook", runId=rid, http503=True, lostAcknowledgement=True, changedLeader=True,
         deliveredWhileBlocked=True, sameDeliveryID=True, attempts=len(copies), unique=len(applied),
         warningAttempts=warning["attempts"], rollback=r["release"]["result"])
    return applied[urgent["id"]]


def policy_secret(name, config):
    secret = {"apiVersion": "v1", "kind": "Secret", "type": "agentcd.io/notification-destination",
              "metadata": {"name": name, "labels": {"agentcd.io/secret-role": "notification-destination"}},
              "stringData": config}
    kube("-n", "agentcd", "create", "-f", "-", data=json.dumps(secret))


def policy_recovery(trigger):
    name = "test-incident"
    policy = {"apiVersion": "agentcd.io/v1alpha1", "kind": "NotificationPolicy", "metadata": {"name": name},
              "spec": {"targets": {"namespaces": ["shop"], "apps": ["shipping"]},
                       "eventTypes": ["release.circuit_opened"],
                       "destinations": [{"name": dest, "type": "webhook", "secretRef": name + "-" + dest}
                                        for dest in ("ready", "late")]}}
    with receiver("shipping", lose_first=False) as (ready, sent, _, allow), \
            receiver("shipping", lose_first=False) as (late, replayed, _, resume):
        allow.set()
        resume.set()
        kube("-n", "agentcd", "create", "rolebinding", name, "--role=agentcd-notification-secrets",
             "--serviceaccount=agentcd:agentcd")
        try:
            policy_secret(name + "-ready", ready)
            kube("-n", "agentcd", "create", "-f", "-", data=json.dumps(policy))
            urgent = trigger()
            event_id = urgent["id"]

            def status():
                report = cli("notification", "status", "shop/shipping", "--policy", name, "--lane", "incident",
                             "--event-id", event_id)
                event, = report["events"]
                states = {d["destination"]: d["state"] for d in event["deliveries"]}
                return {d["destination"]: {**d, "state": states[d["destination"]]} for d in report["destinations"]}

            before = wait_for("isolated missing Secret", status,
                              lambda s: s["late"]["deadCount"] == 1 and not s["ready"]["pending"])
            assert before["late"]["state"] == "dead_lettered" and before["ready"]["state"] == "delivered"
            dead, = before["late"]["items"]
            assert dead["error"] == "RouteUnavailable" and dead["event"]["id"] == event_id
            assert not dead["event"].get("hook") and sent == [urgent] and not replayed
            policy_secret(name + "-late", late)
            route = wait_for("repaired Secret", status, lambda s: s["late"].get("route"))["late"]["route"]
            change = {"policy": name, "destination": "late", "mode": "replay", "lane": "incident",
                      "fromRoute": route, "toRoute": route, "reason": "Restore the missing notification Secret"}
            rejected = cli("notification", "control", "shop/shipping", body=change, error=True)
            assert rejected["error"]["code"] == "DELIVERY_CHANGED", rejected
            cli("notification", "control", "shop/shipping", body={**change, "eventId": event_id})
            final = wait_for("replay after Secret creation", status, lambda s: not s["late"]["deadCount"])
            assert final["late"]["state"] == final["ready"]["state"] == "delivered"
            assert final["late"]["replay"]["delivered"] == 1 and replayed == [urgent] and sent == [urgent]
            emit("notification-policy-recovered", eventId=event_id, missingSecret=True, bulkReplayRejected=True,
                 replayed=len(replayed), siblingDeliveries=len(sent))
        finally:
            kube("-n", "agentcd", "delete", "--ignore-not-found", "notificationpolicy/" + name, "rolebinding/" + name,
                 "secret/" + name + "-ready", "secret/" + name + "-late")


def main():
    assert guard().startswith("kind-agentcd-test-")
    original = get("deliveryapplication", "shop.shipping")["spec"]["risk"]
    policy = get("releasepolicy", "shop-shipping")["spec"]["rules"]
    standard = threading.Event()
    with receiver("shipping", standard=standard) as (config, *args):
        config["targets"] = [{"namespace": "shop", "app": "shipping"}]
        kube("-n", "agentcd", "create", "secret", "generic", "agentcd-event-webhook",
             "--from-file=destination.json=/dev/stdin", data=json.dumps(config))
        try:
            kube("-n", "agentcd", "patch", "releasepolicy", "shop-shipping", "--type=json",
                 "-p", json.dumps([{"op": "add", "path": "/spec/rules/0/actions/-", "value": "delivery"}]))
            toggle(True)
            patch_risk({"decisionTimeoutSeconds": 9})
            policy_recovery(lambda: exercise(*args, standard))
        finally:
            standard.set()
            patch_risk(original)
            toggle(False)
            kube("-n", "agentcd", "patch", "releasepolicy", "shop-shipping", "--type=merge",
                 "-p", json.dumps({"spec": {"rules": policy}}))
            kube("-n", "agentcd", "delete", "secret", "agentcd-event-webhook")


if __name__ == "__main__":
    main()
