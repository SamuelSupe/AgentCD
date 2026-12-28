import urllib.error

from harness import get, guard, http, kube, wait_for


def leader():
    return get("lease", "agentcd-leader")["spec"].get("holderIdentity", "")


def await_replacement(old):
    def recovered():
        term = leader()
        if not term or term == old:
            return None
        pods = [p for p in get("pod")["items"] if p["metadata"]["labels"].get("app.kubernetes.io/name") == "agentcd"]
        if len(pods) != 2 or not all(any(c["type"] == "Ready" and c["status"] == "True"
                                        for c in p["status"].get("conditions", [])) for p in pods):
            return None
        if term.split("/")[1] not in {p["metadata"]["name"] for p in pods}:
            return None
        try:
            if http("whoami", timeout=2):
                return term
        except (urllib.error.URLError, ConnectionError, TimeoutError, AssertionError):
            return None

    return wait_for("replacement leader and ready standby", recovered, bool)


def restart_service():
    guard()
    old = leader()
    kube("-n", "agentcd", "rollout", "restart", "deployment/agentcd")
    kube("-n", "agentcd", "rollout", "status", "deployment/agentcd", "--timeout=100s", timeout=110)

    new = await_replacement(old)
    return [old.split("/")[2], new.split("/")[2]]
