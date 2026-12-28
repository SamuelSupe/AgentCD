"""Real local OTLP and OCI servers for an isolated Kind test."""
import contextlib
import json
import os
from pathlib import Path
import socket
import subprocess
from urllib.parse import urlsplit
import urllib.request

from disaster import disposable
from harness import command, get, kube, wait_for
from leadership import await_replacement, leader


def bridge():
    disposable()
    host = urlsplit(os.environ["AGENTCD_SERVER"]).hostname
    node = get("node", disposable() + "-control-plane")
    assert host in [a["address"] for a in node["status"]["addresses"] if a["type"] == "InternalIP"]
    with socket.create_connection((host, 30443), timeout=4) as conn:
        return conn.getsockname()[0]


def address(host):
    with socket.socket() as s:
        s.bind((host, 0))
        return f"{host}:{s.getsockname()[1]}"


def service_ready(proc, addr):
    assert proc.poll() is None, f"receiver exited with {proc.returncode}"
    try:
        with socket.create_connection((addr.split(":")[0], int(addr.split(":")[1])), timeout=1):
            return True
    except OSError:
        return False


@contextlib.contextmanager
def serve(folder, binary, args, config, endpoints):
    name = Path(binary).name
    path = folder / (name + ".yaml")
    path.write_text(json.dumps(config))
    log = folder / (name + ".log")
    with log.open("a") as out, subprocess.Popen([binary, *args, str(path)], stdout=out,
                                                stderr=out, cwd=folder,
                                                env={**os.environ, "OTEL_SDK_DISABLED": "true"}) as proc:
        try:
            for addr in endpoints:
                wait_for(name, lambda: service_ready(proc, addr), bool, seconds=15)
            yield
        except Exception:
            if proc.poll() is not None:
                print(log.read_text()[-1000:])
            raise
        finally:
            proc.terminate()
            try:
                proc.wait(timeout=8)
            except subprocess.TimeoutExpired:
                proc.kill()


@contextlib.contextmanager
def registry(folder, host):
    addr = address(host)
    cfg = {"version": "0.1", "log": {"level": "error"}, "http": {"addr": addr},
           "storage": {"filesystem": {"rootdirectory": str(folder / "registry-data")}}}
    with serve(folder, os.environ["AGENTCD_REGISTRY_BIN"], ["serve"], cfg, [addr]):
        yield addr + "/fixture/orders"


def publish(repository, tag, image_tag):
    node = disposable() + "-control-plane"

    def ctr(*args):
        return command("bash", "-ec", 'source scripts/docker.sh; node=$1; shift; docker_local exec "$node" ctr -n k8s.io "$@"',
                       "push", node, *args).stdout

    ref = repository + ":" + tag
    local = "docker.io/library/agentcd-orders:" + image_tag
    info, = [x.split() for x in ctr("images", "ls").splitlines() if x.split()[0] == local]
    media, manifest = info[1:3]
    if "index" in media or "manifest.list" in media:
        arch = get("nodes")["items"][0]["status"]["nodeInfo"]["architecture"]
        entry, = [m for m in json.loads(ctr("content", "get", manifest))["manifests"]
                  if m.get("platform", {}).get("architecture") == arch and m["platform"]["os"] == "linux"]
        media, manifest = entry["mediaType"], entry["digest"]
    ctr("images", "push", "--local", "--plain-http", "--manifest", manifest, "--manifest-type", media, ref)
    addr, path = repository.split("/", 1)
    url = f"http://{addr}/v2/{path}/manifests/"
    client = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    body = ctr("content", "get", manifest).encode()
    req = urllib.request.Request(url + tag, data=body, method="PUT", headers={"Content-Type": media})
    with client.open(req, timeout=8) as response:
        digest = response.headers["Docker-Content-Digest"]
        assert digest.startswith("sha256:") and len(digest) == 71
    # Cache the exact digest in the isolated node, without requiring external
    # pull credentials. Kubernetes still checks the requested image pin.
    pinned = repository + "@" + digest
    assert digest == manifest
    ctr("images", "pull", "--plain-http", pinned)
    return pinned


def certificate(folder, host):
    crt, key = folder / "receiver.crt", folder / "receiver.key"
    command("openssl", "req", "-x509", "-nodes", "-newkey", "rsa:2048", "-days", "1",
            "-keyout", str(key), "-out", str(crt), "-subj", "/CN=agentcd-test",
            "-addext", f"subjectAltName=IP:{host}")
    return {"cert_file": str(crt), "key_file": str(key)}


def collector(folder, endpoints, tls):
    protocols = {name: {"endpoint": addr, "tls": tls} for name, addr in endpoints.items()}
    cfg = {"receivers": {"otlp": {"protocols": protocols}}, "exporters": {},
           "service": {"telemetry": {"metrics": {"level": "none"}}, "pipelines": {}}}
    for signal in ["metrics", "traces", "logs"]:
        dest = "file/" + signal
        cfg["exporters"][dest] = {"path": str(folder / (signal + ".jsonl")), "flush_interval": "100ms"}
        cfg["service"]["pipelines"][signal] = {"receivers": ["otlp"], "exporters": [dest]}
    return serve(folder, os.environ["AGENTCD_OTELCOL_BIN"], ["--config"], cfg, endpoints.values())


def secret(name, data):
    kube("apply", "-f", "-", data=json.dumps({"apiVersion": "v1", "kind": "Secret",
         "metadata": {"name": name, "namespace": "agentcd"}, "stringData": data}))


def configure_collector(folder, protocol, addr):
    secret("agentcd-otel-tls", {"ca.crt": (folder / "receiver.crt").read_text()})
    secret("agentcd-otel", {
        "OTEL_EXPORTER_OTLP_ENDPOINT": "https://" + addr,
        "OTEL_SERVICE_NAME": "agentcd-fixture", "OTEL_RESOURCE_ATTRIBUTES": "test.phase=" + protocol,
        "OTEL_EXPORTER_OTLP_PROTOCOL": protocol, "OTEL_METRIC_EXPORT_INTERVAL": "1000",
        "OTEL_BSP_SCHEDULE_DELAY": "200", "OTEL_BLRP_SCHEDULE_DELAY": "200",
        "OTEL_EXPORTER_OTLP_CERTIFICATE": "/otel-tls/ca.crt", "OTEL_EXPORTER_OTLP_TIMEOUT": "1500",
        "OTEL_EXPORTER_OTLP_HEADERS": "x-test=fixture-collector-header"})


def configure(folder, repository, protocol, addr):
    cluster = disposable()
    configure_collector(folder, protocol, addr)
    source = {"target": {"namespace": "shop", "app": "shipping"}, "repository": repository,
              "intervalSeconds": 5, "plainHTTP": True}
    secret("agentcd-registry", {"sources.json": json.dumps({"sources": [source]})})
    old = leader()
    pod = get("deployment", "agentcd")["spec"]["template"]["spec"]["containers"][0]
    if "-registry-config=/registry/sources.json" in pod["args"]:
        kube("-n", "agentcd", "rollout", "restart", "deployment/agentcd")
    command("bash", "deploy/install.sh", env={**os.environ, "AGENTCD_REGISTRY": "1",
            "AGENTCD_IMAGE": pod["image"], "AGENTCD_CLUSTER_ID": cluster}, timeout=210)
    await_replacement(old)
