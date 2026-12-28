"""An independent Prometheus and read-only queries for the disposable Kind fixtures.

Only the external test client uses this module. It has no AgentCD decision logic.
"""
import contextlib
from collections import defaultdict
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import signal
import socket
import subprocess
import tempfile
import threading
import time
from urllib.parse import urlencode, urlsplit
from urllib.request import build_opener, ProxyHandler

import catalog_metrics
from harness import get, guard, timestamp_ns, wait_for


@contextlib.contextmanager
def prometheus(apps=("catalog",)):
    cluster = guard().removeprefix("kind-")
    with catalog_metrics.lock:
        catalog_metrics.stats.clear()
        catalog_metrics.misses.clear()
        for app in apps:
            catalog_metrics.misses[app] = 0
    # Bind only to the local Kind bridge. The exporter is loopback-only.
    host = urlsplit(os.environ["AGENTCD_SERVER"]).hostname
    node, = get("nodes")["items"]
    assert host in [a["address"] for a in node["status"]["addresses"] if a["type"] == "InternalIP"]
    with socket.create_connection((host, 30443), timeout=5) as connection:
        address = connection.getsockname()[0]
    with socket.socket() as sock:
        sock.bind((address, 0))
        port = sock.getsockname()[1]
    with tempfile.TemporaryDirectory() as temp, catalog_metrics.HTTPServer(("127.0.0.1", 0), catalog_metrics.Handler) as server:
        threading.Thread(target=server.serve_forever, daemon=True).start()
        stop = threading.Event()
        for app in apps:
            threading.Thread(target=catalog_metrics.probe, args=(host, app, stop), daemon=True).start()
        cfg = Path(temp) / "scrape.yml"
        cfg.write_text(json.dumps({
            "global": {"scrape_interval": "300ms", "scrape_timeout": "250ms"},
            "scrape_configs": [{"job_name": "kind", "static_configs": [
                {"targets": [f"127.0.0.1:{server.server_address[1]}"], "labels": {"cluster": cluster}}]}]}))
        proc = subprocess.Popen([os.environ["AGENTCD_PROMETHEUS_BIN"], "--config.file=" + str(cfg),
                                 "--storage.tsdb.path=" + temp + "/tsdb", "--log.level=error",
                                 f"--web.listen-address={address}:{port}"], cwd=temp)
        try:
            def ready():
                assert proc.poll() is None, "Prometheus exited"
                try:
                    with socket.create_connection((address, port), timeout=1):
                        return True
                except OSError:
                    return False
            wait_for("Prometheus startup", ready, bool)
            yield f"http://{address}:{port}/api/v1/query"
        finally:
            stop.set()
            proc.terminate()
            proc.wait(timeout=20)
            server.shutdown()


def stamp(when):
    return datetime.fromtimestamp(when, tz=timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def report(endpoint, cluster, app, since, seconds=6, archive=None):
    """Read raw, non-extrapolated counter changes only after the selected stage."""
    if app not in ("catalog", "shipping") or not cluster.startswith("agentcd-test-"):
        raise ValueError("use a disposable local application")
    earliest = timestamp_ns(since) / 1e9
    pause = earliest + seconds + 1 - time.time()
    if pause > seconds + 2:
        raise ValueError("stage timestamp in the future")
    if pause > 0:
        time.sleep(pause)
    end = time.time()
    selector = ('{job="kind",namespace="shop",cluster=' + json.dumps(cluster)
                + ',app=' + json.dumps(app) + ',__name__=~"gateway_unattributed_total|http_requests_total|'
                + 'orders_submitted_total|http_request_duration_seconds_bucket"}[' + str(seconds) + 's]')
    query = {"query": selector, "time": end}
    with build_opener(ProxyHandler({})).open(endpoint + "?" + urlencode(query), timeout=5) as response:
        reply = json.load(response)
    sample = {"query": query, "since": since, "reply": reply}
    raw = json.dumps(sample, sort_keys=True, separators=(",", ":")).encode()
    digest = hashlib.sha256(raw).hexdigest()
    if archive is not None:
        path = Path(archive)
        path.mkdir(parents=True, exist_ok=True)
        (path / (digest + ".json")).write_bytes(raw)
    return summarize(sample, cluster, app, seconds, digest)


def summarize(sample, cluster, app, seconds, digest):
    """Compute the same report from either a live matrix or an archived response."""
    since, query, reply = sample["since"], sample["query"], sample["reply"]
    earliest, end = timestamp_ns(since) / 1e9, query["time"]
    assert reply["status"] == "success" and reply["data"]["resultType"] == "matrix"
    assert query["query"].endswith(f"[{seconds}s]")
    totals, windows, missing = defaultdict(dict), set(), None
    for item in reply["data"]["result"]:
        labels, values = item["metric"], item["values"]
        assert labels["app"] == app and labels["cluster"] == cluster and labels["namespace"] == "shop"
        assert values[0][0] >= earliest, "old samples crossed the gate"
        if len(values) < 2:
            continue
        assert values[0][0] >= end - seconds - .002 and values[-1][0] <= end + .002
        assert all(a[0] < b[0] for a, b in zip(values, values[1:]))
        counters = [int(float(n)) for _, n in values]
        assert all(b >= a for a, b in zip(counters, counters[1:])), "counter reset"
        delta = counters[-1] - counters[0]
        windows.add((values[0][0], values[-1][0], len(values)))
        if labels["__name__"] == "gateway_unattributed_total":
            missing = delta
            continue
        row = totals[(labels["version"], labels["config"])]
        key = labels.get("code") or labels.get("result") or labels.get("le")
        row[key] = delta
    rows = []
    for (version, config), row in sorted(totals.items()):
        count = row["200"] + row["503"]
        if count == 0:
            continue
        assert row["+Inf"] == count
        assert row["accepted"] + row["rejected"] == count * 1000
        p95 = next((n * 1000 for n in catalog_metrics.buckets if row[str(n)] >= count * .95), None)
        rows.append({"version": version, "config": config, "requests": count, "http5xx": row["503"],
                     "p95UpperBoundMs": p95, "orderAcceptance": row["accepted"] / (count * 1000)})
    return {"provider": "Prometheus", "simulatedOrders": True, "cluster": cluster, "namespace": "shop",
            "app": app, "stageReadyAt": since, "evaluatedAt": stamp(end), "windowSeconds": seconds,
            "scrapes": [{"first": stamp(a), "last": stamp(b), "samples": n} for a, b, n in sorted(windows)],
            "unattributed": missing, "versions": rows, "evidenceRef": "prometheus/sha256/" + digest}


if __name__ == "__main__":
    stop = threading.Event()
    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, lambda *_: stop.set())
    with prometheus(("catalog", "shipping")) as url:
        print(url, flush=True)
        stop.wait()
