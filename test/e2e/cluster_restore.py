"""Optional physical etcd recovery on the single-use Kind node only."""
import contextlib
import json
import os
from pathlib import Path
import re
import time

from disaster import KINDS, disposable, managed_review, scale
from harness import (run, Stdio, TARGET, command, decide, emit, get, http, kube, refresh_request_tag,
                     request_id, wait, wait_for)
from lifecycle import approve, gate, stable, verify
from leadership import await_replacement, leader


def docker(*args, data=None):
    return command("bash", "-ec", 'source scripts/docker.sh; docker_local "$@"', "kind-dr", *args,
                   data=data, timeout=120).stdout.strip()


def inventory():
    return {kind: {row["metadata"]["name"]: (row["metadata"]["uid"], row["spec"], row.get("status"))
                   for row in get(kind)["items"]} for kind in KINDS}


def main():
    cluster = disposable()
    node = cluster + "-control-plane"
    assert re.fullmatch("agentcd-test-[0-9]+-[0-9]+-a", cluster)
    selected, = get("nodes")["items"]
    assert selected["metadata"]["name"] == node
    assert docker("inspect", node, "--format", '{{index .Config.Labels "io.x-k8s.kind.cluster"}}') == cluster
    ip, = [a["address"] for a in selected["status"]["addresses"] if a["type"] == "InternalIP"]
    tool = Path(os.environ["AGENTCD_ETCDUTL_BIN"]).resolve(strict=True)
    assert tool.is_file()
    # Kind mounts a separate tmpfs on /run after Docker's rootfs is created.
    binary = "/usr/local/bin/agentcd-etcdutl"
    docker("cp", str(tool), node + ":" + binary)

    def inside(*args, script=None):
        return docker("exec", "-i", node, *args, data=script)

    tool_version = inside(binary, "snapshot", "restore", "--help")
    assert "--mark-compacted" in tool_version and "--bump-revision" in tool_version
    before = stable("shipping")
    assert before and leader()
    verify("shipping", before)
    previous_tag = refresh_request_tag()
    review = managed_review()
    key = request_id("physical")
    body = {"target": TARGET, "action": {"type": "decision"}, "timeoutSeconds": 600}
    rid = http("operations", body, key, status=202)["runId"]
    waiting = wait(rid, "WaitingDecision")
    old = leader()
    scale(0)
    original = inventory()
    old_uid = get("namespace", "kube-system")["metadata"]["uid"]
    member = get("pod", "etcd-" + node, "kube-system")["spec"]["containers"][0]
    peer = "https://" + ip + ":2380"
    assert "--initial-advertise-peer-urls=" + peer in member["command"]
    assert "--data-dir=/var/lib/etcd" in member["command"]
    snapshot = "/var/lib/etcd/agentcd-dr.db"
    kube("-n", "kube-system", "exec", "etcd-" + node, "--", "etcdctl",
         "--endpoints=https://127.0.0.1:2379", "--cacert=/etc/kubernetes/pki/etcd/ca.crt",
         "--cert=/etc/kubernetes/pki/etcd/healthcheck-client.crt",
         "--key=/etc/kubernetes/pki/etcd/healthcheck-client.key", "snapshot", "save", snapshot)
    metadata = json.loads(inside(binary, "snapshot", "status", snapshot, "-w", "json"))
    assert metadata["revision"] > 0 and metadata["totalSize"] > 0, metadata
    started = time.monotonic()
    inside(binary, "snapshot", "restore", snapshot, "--name", node,
           "--initial-cluster", node + "=" + peer, "--initial-advertise-peer-urls", peer,
           "--bump-revision", "1000000", "--mark-compacted", "--data-dir", "/var/lib/agentcd-dr-new")
    # Prove we booted the saved revision, not the original data directory.
    assert disposable() == cluster
    kube("-n", "agentcd", "create", "configmap", "after-dr-snapshot", "--from-literal=simulated=true")
    kube("-n", "agentcd", "delete", "workflowrun", rid)
    assert not kube("-n", "agentcd", "get", "workflowrun", rid, "--ignore-not-found", "-o", "name")
    inside("bash", "-seu", script="""
test -d /var/lib/agentcd-dr-new/member
test -d /var/lib/etcd/member
test ! -e /var/lib/agentcd-dr-old
if mountpoint -q /var/lib/etcd; then exit 1; fi
systemctl stop kubelet
trap 'systemctl start kubelet' EXIT
for component in kube-controller-manager kube-scheduler kube-apiserver etcd; do
  id=$(crictl ps --name "^$component$" -q)
  [[ $id =~ ^[a-f0-9]{64}$ ]]
  # The CRI reply can time out after a successful stop. Never switch
  # etcd data directories until the original container is confirmed down.
  if ! crictl --timeout 20s stop --timeout 8 "$id"; then
    echo "Checking container state after an uncertain stop for $component" >&2
  fi
  state=$(crictl --timeout 20s inspect --output go-template --template '{{.status.state}}' "$id")
  [[ $state == CONTAINER_EXITED ]]
done
mv /var/lib/etcd /var/lib/agentcd-dr-old
mv /var/lib/agentcd-dr-new /var/lib/etcd || { mv /var/lib/agentcd-dr-old /var/lib/etcd; exit 1; }
""")

    def ready():
        result = command("kubectl", "--request-timeout=3s", "get", "--raw=/readyz", fail=False)
        return result.returncode == 0 and result.stdout.strip() == "ok"

    wait_for("restored API server", ready, bool, seconds=180, interval=1)
    api_seconds = time.monotonic() - started
    assert get("namespace", "kube-system")["metadata"]["uid"] == old_uid
    assert not kube("-n", "agentcd", "get", "configmap", "after-dr-snapshot", "--ignore-not-found", "-o", "name")
    assert inventory() == original
    kube("-n", "agentcd", "annotate", "lease", "agentcd-leader",
         "agentcd.io/restored-at=" + time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "--overwrite")
    scale(2)
    await_replacement(old)
    assert refresh_request_tag() != previous_tag
    reply = http("operations", body, key, status=200)
    assert reply["runId"] == rid and reply["replayed"] and run(rid)["run"]["steps"] == waiting["run"]["steps"]
    decide(reply, "operation")
    assert len(wait(rid, "Completed")["run"]["steps"]) == 1
    verify("shipping", before)
    recovery_seconds = time.monotonic() - started
    after = gate(review["runId"])
    old_release, new_release = review["run"]["release"], after["run"]["release"]
    assert old_release["applicationDigest"] == new_release["applicationDigest"]
    assert old_release["protection"]["deadline"] == new_release["protection"]["deadline"]
    # Submit a fresh external verdict at the restored gate.
    with contextlib.closing(Stdio()) as client:
        approved = approve(client, after)
    finished = wait(review["runId"], "Completed", seconds=120)["run"]
    assert finished["release"]["result"] == "Promoted"
    verify("catalog", "v1")
    emit("etcd-disaster-recovery", etcd=member["image"], revision=metadata["revision"],
         snapshotBytes=metadata["totalSize"], restoredCollections=len(original), preservedUIDs=True,
         missingRunRecovered=rid, laterMarkerAbsent=True, replayed=True, stable=before,
         managedReview=review["runId"], originalDeadline=True, freshEvidence=approved["evidence"], promoted="v1",
         restoreToAPISeconds=round(api_seconds, 3), restoreToVerifiedSeconds=round(recovery_seconds, 3),
         restoreToPromotionSeconds=round(time.monotonic() - started, 3))


if __name__ == "__main__":
    main()
