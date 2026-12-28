"""Read-only API measurements on a disposable Kind cluster after lifecycle.py."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import hashlib
from http.client import HTTPSConnection
import json
import os
from pathlib import Path
import ssl
from threading import Barrier
import time
from urllib.parse import urlsplit

from harness import guard, wait_for


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rounds", type=int, default=30, help="measured rounds per client")
    parser.add_argument("--clients", type=int, default=1, help="concurrent persistent HTTPS connections")
    args = parser.parse_args()
    if args.rounds < 1 or args.clients < 1:
        parser.error("rounds and clients must be positive")
    guard()
    address = urlsplit(os.environ["AGENTCD_SERVER"])
    assert address.scheme == "https"
    token = Path(os.environ["AGENTCD_TOKEN_FILE"]).read_text().strip()
    tls = ssl.create_default_context(cafile=os.environ["AGENTCD_CA"])
    def connection():
        return HTTPSConnection(address.hostname, address.port, context=tls, timeout=15)

    def read(conn, path):
        start = time.perf_counter_ns()
        conn.request("GET", "/v1/" + path, headers={"Authorization": "Bearer " + token})
        response = conn.getresponse()
        body = response.read()
        duration = time.perf_counter_ns() - start
        if response.status != 200:
            raise RuntimeError(f"{path} returned {response.status}")
        return json.loads(body), duration

    initial = connection()
    try:
        state = read(initial, "apps/shop/shipping?view=summary")[0]["state"]
        assert state["stable"]["version"] == "v4" and not state.get("recoveryRunId")
        run = "runs/" + state["stable"]["runId"]
        context = read(initial, run + "/context")[0]
        assert context["finished"] and not context["archived"]
        history = read(initial, "apps/shop/catalog/releases")[0]["items"]
        assert len(history) >= 5
        paths = {
            "app_list": "apps",
            "release_history": "apps/shop/catalog/releases",
            "run_context": run + "/context",
            "run_watch": run + "/watch?cursor=" + context["cursor"],
            "app_inspect": "apps/shop/shipping?view=live",
        }
        # The first background patrol adds lastInspection after promotion.
        # Take the full reference only once that snapshot belongs to this release.
        live = wait_for("shipping v4 patrol", lambda: read(initial, paths["app_inspect"])[0],
                        lambda data: data.get("lastInspection", {}).get("stableRunId") == state["stable"]["runId"],
                        seconds=120, interval=1)
        assert live["lastInspection"]["status"] == "Healthy" and live["stableVerified"], live
        reference = {key: live if key == "app_inspect" else read(initial, path)[0] for key, path in paths.items()}
        assert not reference["run_watch"]["changed"]
        assert len(reference["app_list"]["items"]) == 2
    finally:
        initial.close()

    ready = Barrier(args.clients, timeout=60)

    def measure(index):
        conn = connection()
        keys = list(paths)
        offset = index % len(keys)
        order = keys[offset:] + keys[:offset]
        samples = {key: [] for key in paths}
        try:
            for i in range(-3, args.rounds):
                if i == 0:
                    ready.wait()
                    start = time.perf_counter_ns()
                for key in order:
                    data, ns = read(conn, paths[key])
                    if data != reference[key]:
                        raise RuntimeError(f"{key} result changed during measurement")
                    if i >= 0:
                        samples[key].append(ns)
            return start, time.perf_counter_ns(), samples
        except Exception:
            ready.abort()
            raise
        finally:
            conn.close()

    with ThreadPoolExecutor(max_workers=args.clients) as pool:
        results = list(pool.map(measure, range(args.clients)))
    elapsed = max(end for _, end, _ in results) - min(start for start, _, _ in results)
    for key in paths:
        values = [ns for _, _, samples in results for ns in samples[key]]
        digest = hashlib.sha256(json.dumps(reference[key], sort_keys=True).encode()).hexdigest()
        print(json.dumps({"endpoint": key, "samplesNs": values, "responseDigest": digest,
                          "historyLength": len(history), "clients": args.clients, "elapsedNs": elapsed}))


if __name__ == "__main__":
    main()
