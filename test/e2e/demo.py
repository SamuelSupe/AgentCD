import os

from application import bootstrap, inspect
from harness import emit, guard

if __name__ == "__main__":
    guard()
    rid = bootstrap()
    emit("demo", runId=rid, route=inspect("v1", "/orders", "stable", "orders"))
    if os.environ.get("AGENTCD_WITH_GATEWAY") == "1":
        from progressive import baseline_route
        baseline_route()
