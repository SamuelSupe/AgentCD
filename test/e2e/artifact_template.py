"""Independently approved Pod template updates and historical slot restoration."""
from contextlib import closing
import json
import os
import tempfile

from harness import Stdio, cli, command, emit, get, guard, http, kube, request_id, run, versions, wait
from lifecycle import api, approve, gate, plan, target


APP = "template-demo"
T = target(APP)
TEMPLATE = {
    "resources": {"requests": {"cpu": "10m", "memory": "16Mi"},
                  "limits": {"cpu": "200m", "memory": "64Mi"}},
    "env": {"APP_CONFIG": "reviewed-v2", "REGION": "local"},
    "readinessProbe": {"path": "/ready", "port": 8080, "periodSeconds": 2},
    "startupProbe": {"path": "/startup", "port": 8080, "periodSeconds": 1, "failureThreshold": 20},
    "livenessProbe": {"path": "/live", "port": 8080},
    "terminationGracePeriodSeconds": 10,
}
UPDATE = {"env": {"APP_CONFIG": "reviewed-v3", "RELEASE_STAGE": "green"},
          "readinessProbe": {"path": "/ready-v3", "port": 8080, "periodSeconds": 3}}
CLEAR = {"remove": {"env": ["APP_CONFIG"], "requests": ["cpu"], "limits": ["cpu"],
                    "livenessProbe": True, "terminationGracePeriodSeconds": True}}
IMAGE = os.environ["AGENTCD_CI_TEMPLATE_IMAGE"]


def install():
    source = kube("create", "--dry-run=client", "-o", "json",
                  "-f", "examples/applications/shipping.yaml").replace("shipping", APP)
    app, end = json.JSONDecoder().raw_decode(source)
    policy = json.loads(source[end:])
    spec = app["spec"]
    spec["approval"] = {"mode": "independent"}
    spec["drainSeconds"] = 1
    spec["versions"] = [{"version": "v1", "image": "agentcd-orders:v1", "replicas": 2},
                        {"version": "v2", "image": IMAGE, "replicas": 2, "podTemplate": TEMPLATE}]
    spec["artifactSource"] = {"repository": IMAGE.split("@")[0], "tagPattern": "v[0-9]+", "replicas": 2}
    rule = policy["spec"]["rules"][0]
    rule["actions"].extend(["propose", "register", "registerTemplate"])
    rule["images"].append(IMAGE)
    policy["spec"]["rules"].append({"subjects": ["system:serviceaccount:shop:orders-backup"],
                                     "namespaces": ["shop"], "apps": [APP], "actions": ["read", "approve"]})
    for doc in (policy, app):
        kube("create", "-f", "-", data=json.dumps(doc))
    current = get("deliveryapplication", "shop." + APP)
    assert current["spec"]["versions"][1]["podTemplate"] == TEMPLATE
    current["spec"]["versions"][1]["podTemplate"]["env"]["REGION"] = "changed"
    immutable = command("kubectl", "replace", "--dry-run=server", "-f", "-", data=json.dumps(current), fail=False)
    assert immutable.returncode and "spec.versions" in immutable.stderr, immutable.stderr


def register(client):
    body = {"target": T, "releaseVersion": "v3", "image": IMAGE, "podTemplate": UPDATE}
    key = request_id("ci-pod-template")
    saved = http("artifacts", body, key, status=202)
    replay = client.call("artifact_register", {**body, "requestId": key})
    assert saved["runState"] == "Completed" and replay["replayed"] and replay["runId"] == saved["runId"]
    changed = client.call("artifact_register", {**body, "podTemplate": CLEAR}, error=True)
    assert changed["error"]["code"] == "ARTIFACT_CONFLICT", changed
    with tempfile.NamedTemporaryFile(mode="w", suffix=".json") as f:
        json.dump(CLEAR, f)
        f.flush()
        added = cli("artifact", "register", "shop/" + APP, "--release-version", "v4", "--image", IMAGE,
                    "--pod-template", f.name)
        assert added["runState"] == "Completed", added
    rows = {r["version"]: r for r in client.call("artifact_list", T)["items"]}
    for version, template in (("v3", UPDATE), ("v4", CLEAR)):
        assert rows[version]["origin"] == "ci" and rows[version]["podTemplate"] == template, rows
    assert rows["v3"]["artifactDigest"] != rows["v4"]["artifactDigest"]
    emit("ci-pod-template-registered", exactReplay=True, immutableTemplate=True, cliRemoval=True)


def verify(version, template):
    live = http(api(APP, "?view=live"))
    head = live["state"]["stable"]
    assert live["stableVerified"] and head["version"] == version, live.get("stableIssue")
    dep = get("deployment", head["slot"]["deployment"], "shop")
    selector = get("service", APP, "shop")["spec"]["selector"]
    assert selector["agentcd.io/track"] == head["slot"]["track"]
    pods = [pod for pod in get("pods", ns="shop")["items"]
            if all(pod["metadata"]["labels"].get(k) == v for k, v in selector.items())
            and "deletionTimestamp" not in pod["metadata"]]
    assert len(pods) == 2 and all(p["status"]["containerStatuses"][0]["ready"] for p in pods)
    if template:
        assert head["template"]["podTemplate"] == template
        for spec in [dep["spec"]["template"]["spec"], *(p["spec"] for p in pods)]:
            main, = spec["containers"]
            assert {e["name"]: e["value"] for e in main["env"]} == template["env"]
            assert main["resources"] == template["resources"]
            assert spec["terminationGracePeriodSeconds"] == template.get("terminationGracePeriodSeconds", 30)
            for key in ("startupProbe", "livenessProbe", "readinessProbe"):
                if key in template:
                    assert main[key]["httpGet"]["path"] == template[key]["path"]
                else:
                    assert key not in main, main
    return dep["metadata"]["name"], dep["spec"]["template"]


def release(client, version, expected=None):
    preview = plan(APP, version)
    assert preview["allowed"], preview["findings"]
    candidate = preview["release"]["candidate"]
    impact, = [i for i in preview["impacts"] if i["stepId"] == "candidate"]
    if expected:
        assert candidate["template"]["podTemplate"] == expected
        assert candidate["template"]["reviewedDigest"].startswith("sha256:")
        env = {**expected["env"], **dict.fromkeys(expected.get("remove", {}).get("env", []))}
        assert impact["after"]["podTemplate"]["env"] == env
        if expected.get("remove", {}).get("livenessProbe"):
            assert impact["after"]["podTemplate"]["livenessProbe"] is None
    args = {"target": T, "releaseVersion": version, "previewDigest": preview["previewDigest"]}
    assert client.call("release_submit", args, error=True)["error"]["code"] == "APPROVAL_REQUIRED"
    proposal = client.call("approval_request", {**args, "mode": "release", "reason": "Checked the Pod settings",
                                               "evidenceRefs": ["fixture/template/" + version]})
    review = run(proposal["runId"])["run"]["approval"]
    if expected:
        assert review["reviewedTemplate"] == candidate["template"]
    backup = os.environ["AGENTCD_BACKUP_FILE"]
    vote = {"target": T, "mode": "approve", "approvalDigest": review["approvalDigest"],
            "reason": "Confirmed candidate image, settings and rollback plan"}
    http("approvals/reviews", vote, request_id(), token=backup)
    rid = client.call("release_submit", {**args, "approvalDigest": review["approvalDigest"]})["runId"]
    data = gate(rid)
    gate_review, = data["reviews"]
    decision = {**versions(data), "mode": "approve", "stepId": gate_review["stepId"],
                "iteration": gate_review["iteration"], "approvalDigest": gate_review["approvalDigest"],
                "reason": "Verified the candidate backends", "evidenceRefs": ["fixture/template/" + rid]}
    cli("run", "review", rid, body=decision, env={**os.environ, "AGENTCD_TOKEN_FILE": backup})
    approve(client, data)
    done = wait(rid, "Completed", seconds=150)
    assert done["run"]["release"]["result"] == "Promoted", done["run"]["steps"][-1]
    snapshot = verify(version, expected)
    emit("artifact-template-promoted", version=version, deployment=snapshot[0], runId=rid,
         reviewDigest=candidate.get("template", {}).get("reviewedDigest"), independentApproval=True)
    return rid, snapshot


def main():
    guard()
    install()
    with closing(Stdio("approval,governance,artifacts")) as client:
        _, first = release(client, "v1")
        second_id, second = release(client, "v2", TEMPLATE)
        register(client)
        merged = {**TEMPLATE, **UPDATE, "env": {**TEMPLATE["env"], **UPDATE["env"]}}
        _, third = release(client, "v3", merged)
        assert third[0] == first[0] and third[1] != first[1]
        cleared = {**merged, **CLEAR, "env": {"REGION": "local", "RELEASE_STAGE": "green"},
                   "resources": {"requests": {"memory": "16Mi"}, "limits": {"memory": "64Mi"}}}
        del cleared["livenessProbe"], cleared["terminationGracePeriodSeconds"]
        rid, fourth = release(client, "v4", cleared)
        assert fourth[0] == second[0] and fourth[1] != second[1]
        undo = client.call("release_rollback", {"target": T, "sourceRunId": rid})
        restored = wait(undo["runId"], "Completed", seconds=180)
        assert restored["run"]["release"]["result"] == "Restored", restored["run"]["steps"][-1]
        assert verify("v3", merged) == third
        assert get("deployment", second[0], "shop")["spec"]["template"] == second[1]
        emit("artifact-template-restored", runId=undo["runId"], stableVersion="v3",
             exactReusedSlotTemplate=True, removedFieldsRestored=True,
             newlyAddedKeysRemoved=True, originalBackendsVerified=True)

        # Once v4 is current again, v2 is no longer its predecessor. Reissue
        # the recorded effective values through CI, clearing later additions.
        release(client, "v4", cleared)
        historical = run(second_id)["run"]["release"]["candidate"]
        saved = historical["template"]["podTemplate"]
        active = http(api(APP, "?view=live"))["state"]["stable"]["template"]["podTemplate"]
        removed = sorted(set(active["env"]) - set(saved["env"]))
        assert saved == TEMPLATE and removed == ["RELEASE_STAGE"]
        restored = {**saved, "remove": {"env": removed}}
        client.call("artifact_register", {"target": T, "releaseVersion": "v5", "image": historical["image"],
                                          "podTemplate": restored})
        published, snapshot = release(client, "v5", restored)
        assert snapshot[1]["spec"]["containers"][0]["image"] == historical["image"]
        emit("artifact-history-reissued", source=second_id, sourceVersion="v2", runId=published,
             version="v5", previous="v4", independentlyApproved=True, laterKeysCleared=removed)


if __name__ == "__main__":
    main()
