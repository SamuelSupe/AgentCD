"""Send synthetic traffic through the real Gateway or Ingress and expose counters."""
from collections import Counter
from http.client import HTTPConnection, HTTPException
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
import os
import threading
import time
from urllib.parse import urlsplit

from harness import guard, get

stats = {}
lock = threading.Lock()
misses = Counter()
buckets = (0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 5)


def probe(host, app, stop):
    while not stop.is_set():
        # One new connection per observation. Exclude responses without a
        # recognized fixture version from the version-specific counters.
        conn = HTTPConnection(host, 30080, timeout=2)
        started = time.monotonic()
        attributed = False
        try:
            conn.request("GET", "/" + app, headers={"Host": app + ".test"})
            response = conn.getresponse()
            body = json.loads(response.read())
            if not body.get("simulated") or body.get("version") not in {f"v{i}" for i in range(1, 8)}:
                continue
            elapsed = time.monotonic() - started
            accepted = round(1000 * body["orderAcceptance"])
            with lock:
                attributed = True
                row = stats.setdefault((app, body["version"], body["config"]), Counter())
                row["requests"] += 1
                row["errors"] += int(response.status >= 500)
                # Each response represents a simulated batch of 1000 orders.
                row["accepted"] += accepted
                row["rejected"] += 1000 - accepted
                for le in buckets:
                    row[le] += int(elapsed <= le)
        except (OSError, HTTPException, ValueError):
            pass
        finally:
            if not attributed:
                with lock:
                    misses[app] += 1
            conn.close()
            time.sleep(0.05)


def samples(identity, row):
    app, version, config = identity
    tags = f'namespace="shop",app="{app}",version="{version}",config={json.dumps(config)}'
    yield f'http_requests_total{{{tags},code="200"}} {row["requests"] - row["errors"]}'
    yield f'http_requests_total{{{tags},code="503"}} {row["errors"]}'
    for le in buckets:
        yield f'http_request_duration_seconds_bucket{{{tags},le="{le}"}} {row[le]}'
    yield f'http_request_duration_seconds_bucket{{{tags},le="+Inf"}} {row["requests"]}'
    for result in ("accepted", "rejected"):
        yield f'orders_submitted_total{{{tags},result="{result}"}} {row[result]}'


class Handler(BaseHTTPRequestHandler):
    def collect(self):
        with lock:
            rows = [line for identity, row in stats.items() for line in samples(identity, row)]
            return rows + [f'gateway_unattributed_total{{namespace="shop",app="{app}"}} {n}'
                           for app, n in misses.items()]

    def do_GET(self):
        if self.path != "/metrics":
            return self.send_error(404)
        rows = self.collect()
        data = ("\n".join(rows) + "\n").encode()
        self.send_response(200)
        self.send_header("Content-Type", "text/plain; version=0.0.4")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def log_message(self, *args):
        pass


def main():
    guard()
    ip = urlsplit(os.environ["AGENTCD_SERVER"]).hostname
    node, = get("nodes")["items"]
    assert ip in [a["address"] for a in node["status"]["addresses"] if a["type"] == "InternalIP"]
    with HTTPServer(("127.0.0.1", 0), Handler) as server:
        print(server.server_address[1], flush=True)
        threading.Thread(target=probe, args=(ip, "catalog", threading.Event()), daemon=True).start()
        server.serve_forever()


if __name__ == "__main__":
    main()
