"""Real Argo CD handoff in a disposable Kind cluster, with an isolated Git origin."""
from contextlib import closing, contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import subprocess
import tempfile
import threading
from urllib.parse import urlsplit

from autoscaling import ready
from bundle import apply_obj, completed_bundle, push_oci_yaml_bundle
from disaster import disposable
from harness import Stdio, command, emit, get, guard, http, kube, refresh_request_tag, request_id, wait, wait_for
from leadership import await_replacement, leader, restart_service
from lifecycle import approve, describe, gate, submit, target
from platform_receivers import bridge, registry, secret

WORKLOAD = "handoff"
CONFIG = "handoff-settings"
SCOPE = "shop"
REVIEWER = "e2e-human:reviewer"


@contextmanager
def origin(folder):
    """Serve only fetch operations for the generated, non-sensitive fixture repository."""
    repo = folder / "fixture.git"
    command("git", "init", "-b", "main", str(repo))

    class Fetch(BaseHTTPRequestHandler):
        def serve(self):
            path = urlsplit(self.path)
            if (self.command, path.path) not in {("GET", "/fixture.git/info/refs"),
                                                 ("POST", "/fixture.git/git-upload-pack")}:
                return self.send_error(404)
            n = int(self.headers.get("Content-Length", "0"))
            if not 0 <= n <= 2**20:
                return self.send_error(413)
            result = subprocess.run(["git", "http-backend"], input=self.rfile.read(n),
                                    stdout=subprocess.PIPE, check=True, timeout=15, env={
                "PATH": os.environ["PATH"], "GIT_PROJECT_ROOT": str(folder), "GIT_HTTP_EXPORT_ALL": "1",
                "REQUEST_METHOD": self.command, "PATH_INFO": path.path, "QUERY_STRING": path.query,
                "CONTENT_TYPE": self.headers.get("Content-Type", ""), "CONTENT_LENGTH": str(n),
            })
            headers, body = result.stdout.split(b"\r\n\r\n", 1)
            self.send_response(200)
            for line in headers.decode().splitlines():
                self.send_header(*line.split(": ", 1))
            self.end_headers()
            self.wfile.write(body)

        do_GET = do_POST = serve

    with ThreadingHTTPServer((bridge(), 0), Fetch) as server:
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            yield repo, "http://%s:%s/fixture.git" % server.server_address
        finally:
            server.shutdown()
            thread.join()


def config(value, name=CONFIG):
    return {"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": name, "namespace": SCOPE},
            "data": {"mode": value}}


def commit(repo, value):
    def git(*args):
        return command("git", "-C", str(repo), *args).stdout.strip()
    labels = {"app.kubernetes.io/name": WORKLOAD + "-blue"}
    deployment = {"apiVersion": "apps/v1", "kind": "Deployment",
                  "metadata": {"name": WORKLOAD + "-blue", "namespace": SCOPE},
                  "spec": {"selector": {"matchLabels": labels}, "replicas": 2,
                           "template": {"metadata": {"labels": labels}, "spec": {"containers": [
                               {"name": "app", "image": "agentcd-orders:v1", "ports": [{"containerPort": 8080}]}]}}}}
    svc = {"apiVersion": "v1", "kind": "Service", "metadata": {"name": WORKLOAD, "namespace": SCOPE},
           "spec": {"selector": labels, "ports": [{"port": 8080, "targetPort": 8080}]}}
    for path, doc in [("apps/handoff/deployment", deployment), ("apps/handoff/service", svc), ("config/settings", config(value))]:
        f = repo / (path + ".json")
        f.parent.mkdir(parents=True, exist_ok=True)
        f.write_text(json.dumps(doc))
    git("add", ".")
    git("-c", "user.name=Fixture", "-c", "user.email=fixture@example.invalid", "commit", "-m", value)
    return git("rev-parse", "HEAD")


def argo(url, revision):
    def application(path):
        return {"project": "default", "destination": {"server": "https://kubernetes.default.svc", "namespace": SCOPE},
                "source": {"repoURL": url, "targetRevision": "main", "path": path},
                "syncPolicy": {"automated": {"selfHeal": True, "prune": True}}}
    apply_obj({"apiVersion": "argoproj.io/v1alpha1", "kind": "ApplicationSet",
               "metadata": {"name": WORKLOAD, "namespace": "argocd"},
               "spec": {"generators": [{"git": {"repoURL": url, "revision": "main",
                                                "directories": [{"path": "apps/*"}]}}],
                        "syncPolicy": {"preserveResourcesOnDeletion": True},
                        "template": {"metadata": {"name": "{{path.basename}}"}, "spec": application("{{path}}")}}})
    apply_obj({"apiVersion": "argoproj.io/v1alpha1", "kind": "Application",
               "metadata": {"name": CONFIG, "namespace": "argocd"}, "spec": application("config")})
    for name in (WORKLOAD, CONFIG):
        def state():
            apps = get("applications.argoproj.io", ns="argocd")["items"]
            status = next((a.get("status", {}) for a in apps if a["metadata"]["name"] == name), {})
            sync = status.get("sync", {})
            return sync.get("revision"), sync.get("status"), status.get("health", {}).get("status"), status.get("conditions")
        wait_for(name + " Git sync", state, lambda row: row[:3] == (revision, "Synced", "Healthy"), seconds=120, interval=1)
    generated = get("applications.argoproj.io", WORKLOAD, "argocd")
    assert any(o["kind"] == "ApplicationSet" for o in generated["metadata"]["ownerReferences"])
    ready(WORKLOAD + "-blue", 2)
    emit("argo-synced", revision=revision, applicationSet=True, health="Healthy")


def identities():
    return {name: get(kind, name, SCOPE)["metadata"]["uid"] for kind, name in
            [("deployment", WORKLOAD + "-blue"), ("service", WORKLOAD), ("configmap", CONFIG)]}


def pods():
    return sorted((row["metadata"]["uid"], row["status"]["containerStatuses"][0]["restartCount"])
                  for row in get("pod", ns=SCOPE)["items"]
                  if row["metadata"]["labels"].get("app.kubernetes.io/name") == WORKLOAD + "-blue")


def untrack():
    for name in (WORKLOAD, CONFIG):
        a = get("applications.argoproj.io", name, "argocd")
        assert not a["metadata"].get("finalizers"), "handoff requires non-cascading deletion"
    kube("-n", "argocd", "delete", "applicationset", WORKLOAD, "--cascade=orphan", "--wait")
    kube("-n", "argocd", "delete", "applications.argoproj.io", WORKLOAD, CONFIG, "--wait")
    for resource in ("deployment/" + WORKLOAD + "-blue", "service/" + WORKLOAD, "cm/" + CONFIG):
        annotations = json.loads(kube("-n", SCOPE, "get", resource, "-o", "json"))["metadata"]["annotations"]
        assert annotations.get("argocd.argoproj.io/tracking-id"), annotations
        kube("-n", SCOPE, "annotate", resource, "argocd.argoproj.io/tracking-id-")
    assert not get("applications.argoproj.io", ns="argocd")["items"]


def declare():
    raw = kube("create", "--dry-run=client", "-o", "json", "-f",
               "examples/applications/shipping.yaml").replace("shipping", WORKLOAD)
    app, end = json.JSONDecoder().raw_decode(raw)
    policy = json.loads(raw[end:])
    app["spec"]["versions"] = [{"version": v, "image": "agentcd-orders:" + v, "replicas": 2} for v in ("v1", "v2")]
    rule = policy["spec"]["rules"][0]
    rule["actions"] += ["adopt", "repair"]
    policy["spec"]["rules"].append({**rule, "subjects": [REVIEWER], "actions": ["read", "detach", "uninstall"]})
    apply_obj(policy)
    apply_obj(app)
    for role in ("agentcd-environments", "agentcd-bundle-retirement"):
        kube("-n", "agentcd", "create", "rolebinding", role, "--role=" + role, "--serviceaccount=agentcd:agentcd")
    for role in ("agentcd-environment-inspection", "agentcd-bundle"):
        kube("-n", SCOPE, "create", "rolebinding", role, "--clusterrole=" + role, "--serviceaccount=agentcd:agentcd")


def reply():
    return json.loads(kube("get", "--raw", "/api/v1/namespaces/shop/services/handoff:8080/proxy/"))["version"]


@contextmanager
def sample_service():
    stop = threading.Event()
    responses, errors = [], []

    def sample():
        while not stop.is_set():
            try:
                responses.append(reply())
            except Exception as exc:
                errors.append(str(exc)[:200])
            stop.wait(0.5)

    thread = threading.Thread(target=sample)
    thread.start()
    try:
        yield
    finally:
        stop.set()
        thread.join()
    assert not errors, errors[:5]
    assert set(responses) == {"v1", "v2"} and responses[0] == responses[-1] == "v1", responses
    emit("argo-traffic", v1=responses.count("v1"), v2=responses.count("v2"), failed=len(errors))


def release(human):
    declare()
    before = pods()
    with closing(Stdio("onboarding,governance,operations,management")) as client:
        args = {"target": target(WORKLOAD), "mode": "preview", "releaseVersion": "v1"}
        plan = client.call("app_adopt", args)
        assert plan["allowed"], plan
        client.call("app_adopt", {**args, "mode": "apply", "previewDigest": plan["previewDigest"],
                                  "reason": "Argo controllers released the original resources"})
        assert pods() == before and len(before) == 2 and reply() == "v1"
        rid = submit(client, WORKLOAD, "v2")
        review = gate(rid)
        ready(WORKLOAD + "-green", 2)
        wait_for("v2 traffic", reply, lambda v: v == "v2")
        leaders = restart_service()
        resumed = gate(rid)
        assert resumed["decisionDeadline"] == review["decisionDeadline"] and leaders[0] != leaders[1]
        approve(client, resumed)
        assert wait(rid, "Completed", seconds=120)["run"]["release"]["result"] == "Promoted"
        client.call("app_control", {"target": target(WORKLOAD), "mode": "archived",
                                    "appDigest": describe(WORKLOAD)["appDigest"], "reason": "verify handoff dependencies"})
        blocked = human.call("app_environment", {"target": target(WORKLOAD), "mode": "preview",
                                                 "environmentAction": "uninstall"}, error=True)
        assert blocked["error"]["code"] == "SERVICE_ACTIVE" and reply() == "v2", blocked
        client.call("app_control", {"target": target(WORKLOAD), "mode": "active",
                                    "appDigest": describe(WORKLOAD)["appDigest"], "reason": "restore serving slot"})
        undo = client.call("release_rollback", {"target": target(WORKLOAD), "sourceRunId": rid})
        assert wait(undo["runId"], "Completed", seconds=150)["run"]["release"]["result"] == "Restored"
        wait_for("original traffic", reply, lambda v: v == "v1")
        client.call("app_control", {"target": target(WORKLOAD), "mode": "archived",
                                    "appDigest": describe(WORKLOAD)["appDigest"], "reason": "return to Argo CD"})
        # Remove only verified AgentCD creations after the original backend is restored.
        retire(human, target(WORKLOAD), "uninstall")
        assert reply() == "v1"
        assert not kube("-n", SCOPE, "get", "deployment/handoff-green", "svc/handoff-preview", "--ignore-not-found", "-o", "name")
        emit("argo-release", release=rid, restored=undo["runId"], adoptionPodsUnchanged=True,
             leaderChanged=True, gatePreserved=True, activeUninstallBlocked=True, responses=["v1", "v2", "v1"])


def retire(human, tgt, action, proposer=None):
    args = {"target": tgt, "environmentAction": action, "mode": "preview"}
    preview = human.call("app_environment", args)
    assert preview["allowed"], preview
    args.update(mode="apply", previewDigest=preview["previewDigest"], reason="Reviewed every bound UID",
                requestId=request_id("exit"))
    if proposer:
        proposer.call("approval_request", {"target": tgt, "mode": action, "previewDigest": preview["previewDigest"],
                                           "reason": "Retire only fixture creations", "evidenceRefs": ["git/exit"]})
        args["approvalDigest"] = proposer.call("approval_get", tgt)["proposal"]["approvalDigest"]
    result = human.call("app_environment", args)
    assert result["commandState"] == "Applied"
    replay = human.call("app_environment", args)
    assert replay["replayed"] and replay["runId"] == result["runId"]
    assert not any(r["spec"]["target"] == tgt for r in get("resourcebindings")["items"])
    return preview["resources"]


def settings(repo, tgt, human):
    spec = {"target": tgt, "source": {"repository": repo, "tagPattern": "v[0-9]+"},
            "scope": {"namespaces": [SCOPE], "allowedGVKs": [{"group": "", "version": "v1", "kind": "ConfigMap"}]},
            "prunePolicy": "manual", "waitReady": True,
            "approval": {"mode": "independent", "requireHuman": True, "ttlSeconds": 600}}
    bundle = {"apiVersion": "agentcd.io/v1alpha1", "kind": "ManifestBundle",
              "metadata": {"name": "shop." + CONFIG, "namespace": "agentcd"}, "spec": spec}
    rule = {"subjects": [http("whoami")["subject"]], "namespaces": [SCOPE], "apps": [CONFIG],
            "resources": {"ManifestBundle": [CONFIG]}, "images": [repo + "@sha256:*"],
            "actions": ["read", "propose", "bundlePlan", "bundleRegister", "bundleAdopt", "bundleRepair", "bundleApply"]}
    apply_obj({"apiVersion": "agentcd.io/v1alpha1", "kind": "ReleasePolicy",
               "metadata": {"name": CONFIG, "namespace": "agentcd"},
               "spec": {"rules": [rule, {**rule, "subjects": [REVIEWER], "actions": rule["actions"] +
                                          ["approve", "bundleDetach", "bundleUninstall"]}]}})
    original = get("cm", CONFIG, SCOPE)["metadata"]["uid"]
    extra = "temporary-setting"
    last = "only-final"
    with closing(Stdio("bundle,approval")) as agent:
        def proposal(mode, preview, **fields):
            assert preview["allowed"], preview
            agent.call("approval_request", {"target": tgt, "mode": mode, "previewDigest": preview["previewDigest"],
                                           "reason": "review " + mode, "evidenceRefs": ["git/handoff"], **fields})
            return {"target": tgt, "reason": "verified inventory", "previewDigest": preview["previewDigest"],
                    "approvalDigest": agent.call("approval_get", tgt)["proposal"]["approvalDigest"], **fields}

        for cycle in range(2):
            apply_obj(bundle)
            first = {"bundleVersion": "v1"}
            agent.call("bundle_register", {"target": tgt, **first,
                                           "bundleDigest": push_oci_yaml_bundle(repo, "v1", [config("initial")])})
            adoption = agent.call("bundle_adopt", {"target": tgt, "mode": "preview", **first})
            assert adoption["diffs"][0]["uid"] == original
            human.call("bundle_adopt", {"mode": "apply", **proposal("bundleAdopt", adoption, **first)})
            if cycle == 0:
                kept = retire(human, tgt, "bundleDetach")
                assert [i["operation"] for i in kept] == ["retain"]
                assert get("cm", CONFIG, SCOPE)["metadata"]["uid"] == original
        for version, docs in (("v2", [config("new"), config("temporary", extra)]),
                              ("v3", [config("updated")]), ("v4", [config("initial"), config("final", last)])):
            fields = {"bundleVersion": version}
            agent.call("bundle_register", {"target": tgt, **fields, "bundleDigest": push_oci_yaml_bundle(repo, version, docs)})
            p = agent.call("bundle_plan", {**tgt, **fields})
            if version != "v2":
                assert [d["name"] for d in p["pruneList"]] == [extra], p
            completed_bundle(human.call("bundle_submit", {**proposal("bundle", p, **fields),
                                                          "prune": version == "v4"}), "Applied")
            if version == "v3":
                assert get("cm", extra, SCOPE)["data"]["mode"] == "temporary"
                restart_service()
        assert not kube("-n", SCOPE, "get", "cm/" + extra, "--ignore-not-found", "-o", "name")
        kube("-n", SCOPE, "patch", "cm", CONFIG, "--type=merge", "-p", '{"data":{"mode":"drift"}}')
        p = agent.call("bundle_repair", {"target": tgt, "mode": "preview"})
        completed_bundle(human.call("bundle_repair", {"mode": "apply", **proposal("bundleRepair", p)}), "Repaired")
        assert get("cm", CONFIG, SCOPE)["data"]["mode"] == "initial"
        inventory = retire(human, tgt, "bundleUninstall", proposer=agent)
        verified = {r["resource"]["name"]: r["operation"] for r in inventory}
        assert verified[CONFIG] == "retain" and verified[last] == "delete", inventory
        assert not kube("-n", SCOPE, "get", "cm/" + last, "--ignore-not-found", "-o", "name")
        assert get("cm", CONFIG, SCOPE)["metadata"]["uid"] == original
        emit("argo-bundle", adoptionUID=original, detachAndReAdopt=True, repaired=True, delayedPrune=True,
             restarted=True, uninstall=verified)


def main():
    guard()
    cluster = disposable()
    tgt = target(CONFIG)
    with tempfile.TemporaryDirectory() as root, origin(Path(root)) as (repo, url), registry(Path(root), bridge()) as oci:
        secret("agentcd-registry", {"sources.json": json.dumps({"sources": [
            {"target": tgt, "repository": oci, "verifyOnly": True, "plainHTTP": True}]})})
        old = leader()
        command("bash", "deploy/install.sh", timeout=210, env={**os.environ, "AGENTCD_CLUSTER_ID": cluster,
                "AGENTCD_IMAGE": os.environ["IMAGE"], "AGENTCD_REGISTRY": "1"})
        await_replacement(old)
        refresh_request_tag()
        argo(url, commit(repo, "initial"))
        with sample_service():
            handoff(repo, url, oci, tgt)


def handoff(repo, url, oci, tgt):
    original, serving = identities(), pods()
    assert reply() == "v1"
    untrack()
    assert identities() == original and pods() == serving
    with closing(Stdio("management,bundle,approval", env={
            **os.environ, "AGENTCD_TOKEN_FILE": os.environ["AGENTCD_HUMAN_TOKEN_FILE"]})) as human:
        release(human)
        settings(oci, tgt, human)
    assert not get("applications.argoproj.io", ns="argocd")["items"]
    assert identities() == original and reply() == "v1"
    argo(url, commit(repo, "returned"))
    assert identities() == original and get("cm", CONFIG, SCOPE)["data"]["mode"] == "returned"
    kube("-n", SCOPE, "patch", "cm", CONFIG, "--type=merge", "-p", '{"data":{"mode":"drift-again"}}')
    wait_for("Argo self-heal after return", lambda: get("cm", CONFIG, SCOPE)["data"]["mode"],
             lambda m: m == "returned", seconds=90, interval=1)
    assert identities() == original and reply() == "v1"
    emit("argo-return", originalUIDs=original, originalService=True, gitUpdated=True, selfHeal=True)


if __name__ == "__main__":
    main()
