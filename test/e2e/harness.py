"""Real-cluster acceptance helpers. Uses kubectl, agentctl and Python's standard library."""
import calendar
import json
import os
import pathlib
import select
import ssl
import subprocess
import sys
import time
import urllib.error
import urllib.request
import uuid

TARGET = {"namespace": "shop", "app": "orders"}
BUSYBOX = "docker.io/library/busybox@sha256:73aaf090f3d85aa34ee199857f03fa3a95c8ede2ffd4cc2cdb5b94e566b11662"
ROOT = pathlib.Path(__file__).resolve().parents[2]


def emit(case, **fields):
    print(json.dumps({"case": case, **fields}, ensure_ascii=False), flush=True)


def timestamp_ns(stamp):
    # Server timestamps are UTC RFC3339Nano with variable fractional precision.
    assert stamp.endswith("Z"), stamp
    whole, _, fraction = stamp[:-1].partition(".")
    seconds = calendar.timegm(time.strptime(whole, "%Y-%m-%dT%H:%M:%S"))
    return seconds * 1_000_000_000 + int(fraction.ljust(9, "0"))


def command(*args, data=None, env=None, fail=True, timeout=60):
    p = subprocess.run(args, input=data, text=True, capture_output=True,
                       env=env, timeout=timeout, cwd=ROOT)
    if fail and p.returncode:
        raise AssertionError(f"{args[0]} {args[1:3]} exited {p.returncode}: {p.stderr[:400]}")
    return p


def kube(*args, data=None, timeout=60):
    return command("kubectl", *args, data=data, timeout=timeout).stdout.strip()


def guard():
    if not __debug__:
        raise RuntimeError("Acceptance requires Python assertions")
    context = kube("config", "current-context")
    assert context.startswith("kind-agentcd-") and context == os.environ.get("AGENTCD_E2E_CONTEXT"), (
        "Use an explicitly selected disposable kind-agentcd-* cluster")
    return context


def get(resource, name="", ns="agentcd"):
    parts = [resource]
    if name:
        parts.append(name)
    return json.loads(kube("-n", ns, "get", *parts, "-o", "json"))


def request_id(prefix="e2e", *, ahead=0):
    stamp = time.strftime("%Y%m%dT%H%M%SZ-", time.gmtime(time.time()+ahead))
    return stamp + os.environ.get("AGENTCD_E2E_ID_TAG", "") + prefix + "-" + uuid.uuid4().hex[:12]


def refresh_request_tag():
    tag = http("whoami").get("requestIdTag", "")
    os.environ["AGENTCD_E2E_ID_TAG"] = tag
    return tag


def http(path, body=None, key=None, method=None, status=None, token=None, timeout=30, *, poll=False):
    server = os.environ["AGENTCD_SERVER"]
    token = pathlib.Path(token or os.environ["AGENTCD_TOKEN_FILE"]).read_text().strip()
    headers = {"Authorization": "Bearer " + token, "Content-Type": "application/json"}
    if key:
        headers["Idempotency-Key"] = key
    data = None if body is None else json.dumps(body).encode()
    req = urllib.request.Request(server + "/v1/" + path, data, headers, method=method)
    ctx = ssl.create_default_context(cafile=os.environ["AGENTCD_CA"])
    # Polling may span an election. Never replay writes or hide a status assertion.
    end = time.monotonic() + timeout
    for attempt in range(4):
        try:
            with urllib.request.urlopen(req, context=ctx, timeout=max(.1, end - time.monotonic())) as response:
                result, code = json.load(response), response.status
            break
        except urllib.error.HTTPError as e:
            with e:
                result, code = json.load(e), e.code
            fault = result.get("error") or {}
            if (not poll or req.get_method() != "GET" or status is not None or attempt == 3 or code != 503
                    or not fault.get("retryable") or fault.get("code") not in ("RECOVERING", "UNAVAILABLE")):
                break
            delay = max(1 << attempt, int(e.headers.get("Retry-After", "0")))
            if time.monotonic() + delay >= end:
                break
            print(f"Polling {path.split('?')[0]} after {fault['code']} in {delay}s", file=sys.stderr)
            time.sleep(delay)
    if (status is not None and code != status) or (status is None and not 200 <= code < 300):
        raise AssertionError((path, code, result.get("error"), status))
    return result


def cli(*args, body=None, error=False, env=None):
    args = list(args)
    if body is not None:
        args.extend(["-f", "-"])
    p = command("agentctl", *args, data=json.dumps(body) if body is not None else None, env=env, fail=False)
    assert (p.returncode != 0) == error, (p.returncode, p.stderr[:350])
    return json.loads(p.stderr if error else p.stdout)


def wait_for(label, read, predicate, seconds=45, interval=.25):
    end = time.monotonic() + seconds
    while True:
        observed = read()
        if predicate(observed):
            return observed
        if time.monotonic() >= end:
            raise AssertionError(f"{label} timed out: {str(observed)[-1800:]}")
        time.sleep(interval)


def run(run_id, token=None):
    return http("runs/" + run_id + "/context?view=full", token=token, poll=True)


def drain_events(call, target):
    """Read and acknowledge consecutive default inbox pages through the initial high-water mark."""
    events = []
    through = None
    while True:
        page, = call("agent_inbox", target)["items"]
        if through is None:
            through = page["latestSequence"]
        else:
            assert page["acknowledged"] == events[-1]["sequence"], page
        if page["acknowledged"] >= through:
            return events
        assert page["cursor"] and page["events"] and "reconciliation" not in page, page
        for event in page["events"]:
            assert event["sequence"] == (events[-1]["sequence"] if events else page["acknowledged"]) + 1, event
            events.append(event)
        call("inbox_ack", {"target": target, "cursor": page["cursor"]})
        if events[-1]["sequence"] >= through:
            return events


def wait(run_id, state=None, mode=None, predicate=None, seconds=45):
    def matches(data):
        return ((not state or data["runState"] == state)
                and (not mode or data["run"]["control"]["mode"] == mode)
                and (not predicate or predicate(data)))
    return wait_for(f"{run_id} state={state}, mode={mode}", lambda: run(run_id), matches, seconds)


def action(kind, **params):
    return {"type": kind, **params}


def open_gate(key=None, timeout=300, target=TARGET):
    body = {"target": target, "action": action("decision"), "timeoutSeconds": timeout}
    return http("operations", body, key or request_id("gate"), status=202)


def operation(kind, **params):
    return http("operations", {"target": TARGET, "action": action(kind, **params)}, request_id("op"), status=202)


def versions(data):
    return {"baseRevision": data["appliedRevision"], "controlEpoch": data["controlEpoch"]}


def control(data, kind, *, status=202, key=None, token=None, **params):
    if kind == "rollback":
        return http("releases/rollback", {"runId": data["runId"], **versions(data), **params},
                    key or request_id(kind), status=status, token=token)
    return http("runs/" + data["runId"] + "/control",
                {**versions(data), "control": kind, **params},
                key or request_id(kind), status=status, token=token)


def decide(data, step_id, decision="continue", iteration=1, status=202, key=None):
    if decision == "rollback":
        return http("releases/rollback", {"runId": data["runId"], **versions(data),
                                           "stepId": step_id, "iteration": iteration},
                    key or request_id("decision"), status=status)
    return http("runs/" + data["runId"] + "/decisions",
                {**versions(data), "stepId": step_id, "decision": decision, "iteration": iteration},
                key or request_id("decision"), status=status)


def job(template):
    return action("job", template=template)


class Stdio:
    def __init__(self, roles="", env=None):
        args = ["agentctl", "mcp"] + (["--roles", roles] if roles else [])
        self.process = subprocess.Popen(args, env=env, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                        stderr=subprocess.PIPE, cwd=ROOT, text=True, bufsize=1)
        self.seq = 0
        self.send("initialize", {"protocolVersion": "2025-06-18", "capabilities": {},
                                 "clientInfo": {"name": "agentcd-e2e", "version": "1"}})
        result = self.receive()
        assert result["serverInfo"]["name"] == "agentcd"
        self.send("notifications/initialized", {}, notify=True)

    def send(self, method, params, notify=False):
        self.seq += 1
        msg = {"jsonrpc": "2.0", "method": method, "params": params}
        if not notify:
            msg["id"] = self.seq
        self.process.stdin.write(json.dumps(msg) + "\n")
        self.process.stdin.flush()

    def receive(self):
        while True:
            assert select.select([self.process.stdout], [], [], 45)[0], "MCP response timed out"
            line = self.process.stdout.readline()
            if not line:
                raise AssertionError(self.process.stderr.read()[:500])
            data = json.loads(line)
            if data.get("id") == self.seq:
                if "error" in data:
                    raise AssertionError(data["error"])
                return data["result"]

    def call(self, name, args, error=False):
        self.send("tools/call", {"name": name, "arguments": args})
        result = self.receive()
        assert bool(result.get("isError")) == error, str(result)[:500]
        structured = result["structuredContent"]
        assert json.loads(result["content"][0]["text"]) == structured
        return structured

    def close(self):
        self.process.stdin.close()
        self.process.wait(timeout=8)

    def disconnect(self):
        self.process.kill()
        self.process.wait(timeout=5)
