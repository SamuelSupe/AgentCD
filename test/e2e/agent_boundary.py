"""Optional isolation check for a dedicated, single-node Kind acceptance cluster.

Install the test-only egress restriction inside each controller Pod network
namespace. It disappears with the disposable cluster. No host rules are changed.
"""
import json
import re
import sys
from urllib.parse import urlsplit

from cluster_restore import docker
from disaster import disposable
from harness import command, emit, get, http, kube


def ingress():
    # A test-owned public route for the blue/green Service.
    route = {"apiVersion": "networking.k8s.io/v1", "kind": "Ingress",
             "metadata": {"name": "shipping-trial", "namespace": "shop"},
             "spec": {"ingressClassName": "traefik", "rules": [{"host": "shipping.test",
                      "http": {"paths": [{"path": "/shipping", "pathType": "Prefix",
                      "backend": {"service": {"name": "shipping", "port": {"number": 8080}}}}]}}]}}
    kube("create", "-f", "-", data=json.dumps(route))


def isolate(endpoint, install):
    cluster = disposable()
    assert re.fullmatch(r"agentcd-test-[0-9]+-[0-9]+-a", cluster)
    node = cluster + "-control-plane"
    assert [x["metadata"]["name"] for x in get("nodes")["items"]] == [node]
    assert docker("inspect", node, "--format", '{{index .Config.Labels "io.x-k8s.kind.cluster"}}') == cluster
    bridge = docker("inspect", node, "--format", '{{(index .NetworkSettings.Networks "kind").Gateway}}')
    host = docker("inspect", node, "--format", '{{(index .NetworkSettings.Networks "kind").IPAddress}}')
    u = urlsplit(endpoint)
    assert u.hostname == bridge and 1024 <= u.port <= 65535 and u.path == "/api/v1/query"
    urls = [f"http://{bridge}:{u.port}/-/ready", f"http://{host}:30080/catalog"]
    for name in ("catalog", "shipping"):
        addr = kube("-n", "shop", "get", "service", name, "--ignore-not-found",
                    "-o", "jsonpath={.spec.clusterIP}")
        if addr:
            urls.append(f"http://{addr}:8080/")
    if install:
        ingress()
    for args in [("get", "pods", "--subresource=log"), ("list", "events"), ("get", "events")]:
        check = command("kubectl", "auth", "can-i", *args, "-n", "shop",
                        "--as=system:serviceaccount:agentcd:agentcd", fail=False)
        assert check.returncode == 1 and check.stdout.strip() == "no", check
    pods = {p["metadata"]["uid"]: p for p in get("pods")["items"]}
    assert len(pods) == 2
    sandboxes = json.loads(docker("exec", node, "crictl", "pods", "--namespace", "^agentcd$",
                                  "--label", "app.kubernetes.io/name=agentcd", "-o", "json"))["items"]
    checked = []
    for item in sandboxes:
        if item["state"] != "SANDBOX_READY":
            continue
        pod = pods[item["metadata"]["uid"]]
        assert pod["metadata"]["name"] == item["metadata"]["name"]
        assert pod["spec"]["nodeName"] == node and not pod["spec"].get("hostNetwork")
        meta = json.loads(docker("exec", node, "crictl", "inspectp", item["id"]))
        pid = meta["info"]["pid"]
        assert pid > 1 and meta["status"]["network"]["ip"] == pod["status"]["podIP"]
        ns = ["nsenter", "-t", str(pid), "-n"]
        # Preserve the API, peer forwarding and DNS. Restrict new outbound TCP only.
        rule = ["OUTPUT", "-p", "tcp", "--syn", "-m", "multiport", "!", "--dports",
                "53,443,6443,8443", "-j", "REJECT"]
        if install:
            docker("exec", node, *ns, "iptables", "-w", "-I", *rule)
        docker("exec", node, *ns, "iptables", "-w", "-C", *rule)
        for url in urls:
            probe = ["curl", "--noproxy", "*", "--max-time", "3", "-s", "-o", "/dev/null", url]
            docker("exec", node, *probe)
            rc = docker("exec", node, *ns, "sh", "-c", '"$@"; echo $?', "test-connection", *probe)
            assert rc == "7", (url, rc)
        checked.append({"pod": pod["metadata"]["name"], "deniedConnections": len(urls)})
    assert len(checked) == 2 and http("whoami")["cluster"] == cluster
    emit("controller-isolation", cluster=cluster, controllerPods=checked, mode="install" if install else "verify",
         workloadLogsAndEventsDenied=True, nodeControlsReached=len(urls), kubeAPIAndControlPlaneAvailable=True)


if __name__ == "__main__":
    assert len(sys.argv) == 3 and sys.argv[1] in ("install", "verify")
    isolate(sys.argv[2], sys.argv[1] == "install")
