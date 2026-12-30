"""Real-cluster Kind E2E suite for human-gated StatefulSet delivery.

Verifies:
- P0: Human vs ServiceAccount hard isolation (SA rejected with HUMAN_APPROVAL_REQUIRED),
      StatefulSet CRD admission guards (rejects autonomous/evidence/no-human/no-UTC-window),
      zero-write AI copilot (propose release + propose Day-2 operation + run_review mode=assess),
      and read-only `agentctl discover --namespace <ns>`.
- P1: StatefulSet ordinal partition rollout (partition locks to replicas on patch so 0 Pods restart,
      then steps through partitions [2, 0]), dual-panel `agentctl review show`,
      `forwardOnly` rollback rejection (FORWARD_ONLY_NO_ROLLBACK), gate timeout freeze (Paused,
      NEVER auto-rolled back), human single-step consume/continue, and zero PVC deletion.

Requires a disposable kind-agentcd-* cluster with:
- AGENTCD_E2E_CONTEXT, AGENTCD_SERVER, AGENTCD_CA, AGENTCD_TOKEN_FILE
- AGENTCD_HUMAN_TOKEN_FILE, AGENTCD_BUSYBOX_IMAGE, AGENTCD_STATEFUL_V2_IMAGE and
  AGENTCD_STATEFUL_V3_IMAGE are prepared by make e2e-stateful.
"""
from contextlib import closing
import json
import os
from pathlib import Path
import tempfile
import time

from harness import Stdio, cli, command, emit, get, guard, kube, refresh_request_tag, run, timestamp_ns, versions, wait_for
from leadership import restart_service

NS = "stateful-e2e"
APP = "kvstore"
START = 7
TARGET = {"namespace": NS, "app": APP}
NAME = f"{NS}/{APP}"
BUSYBOX = os.environ["AGENTCD_BUSYBOX_IMAGE"]
V2 = os.environ["AGENTCD_STATEFUL_V2_IMAGE"]
V3 = os.environ["AGENTCD_STATEFUL_V3_IMAGE"]


def env_with_token(token_path):
    return {**os.environ, "AGENTCD_TOKEN_FILE": str(token_path)}


def open_utc_window(start_offset_h=-1, end_offset_h=2):
    def fmt(offset_h):
        return time.strftime("%H:%M", time.gmtime(time.time() + offset_h * 3600))
    return fmt(start_offset_h), fmt(end_offset_h)


def apply_obj(obj):
    kube("apply", "-f", "-", data=json.dumps(obj))


def create_sa_token(folder, name):
    apply_obj({"apiVersion": "v1", "kind": "ServiceAccount", "metadata": {"name": name, "namespace": NS}})
    path = folder / name
    path.touch(mode=0o600)
    path.write_text(kube("-n", NS, "create", "token", name, "--audience=agentcd", "--duration=1h"))
    return path


def setup_stateful_fixture(folder, human_subject):
    """Create namespace, StatefulSet (3 replicas + VCT PVCs), headless Service, and RBAC."""
    apply_obj({"apiVersion": "v1", "kind": "Namespace", "metadata": {"name": NS}})
    # Bind agentcd-stateful ClusterRole scoped ONLY to NS (contains NO PVC delete).
    apply_obj({
        "apiVersion": "rbac.authorization.k8s.io/v1",
        "kind": "RoleBinding",
        "metadata": {"name": "agentcd-stateful-e2e", "namespace": NS},
        "roleRef": {"apiGroup": "rbac.authorization.k8s.io", "kind": "ClusterRole", "name": "agentcd-stateful"},
        "subjects": [{"kind": "ServiceAccount", "name": "agentcd", "namespace": "agentcd"}],
    })
    apply_obj({
        "apiVersion": "v1", "kind": "Service",
        "metadata": {"name": f"{APP}-headless", "namespace": NS},
        "spec": {
            "clusterIP": "None",
            "selector": {"app": APP},
            "ports": [{"name": "tcp", "port": 6379, "targetPort": 6379}],
        },
    })
    apply_obj({
        "apiVersion": "apps/v1", "kind": "StatefulSet",
        "metadata": {
            "name": APP, "namespace": NS,
            "annotations": {"argocd.argoproj.io/tracking-id": f"e2e:apps/StatefulSet:{NS}/{APP}"},
        },
        "spec": {
            "serviceName": f"{APP}-headless",
            "replicas": 3,
            "ordinals": {"start": START},
            "updateStrategy": {"type": "RollingUpdate"},
            "selector": {"matchLabels": {"app": APP}},
            "template": {
                "metadata": {"labels": {"app": APP}},
                "spec": {
                    "terminationGracePeriodSeconds": 1,
                    "containers": [{
                        "name": "kv",
                        "image": BUSYBOX,
                        "command": ["sh", "-c", "echo ${KV_VERSION:-v1} >> /data/versions && exec sleep 3600"],
                        "volumeMounts": [{"name": "data", "mountPath": "/data"}],
                    }, {"name": "watcher", "image": BUSYBOX, "command": ["sleep", "3600"]}],
                },
            },
            "volumeClaimTemplates": [{
                "metadata": {"name": "data"},
                "spec": {
                    "accessModes": ["ReadWriteOnce"],
                    "resources": {"requests": {"storage": "16Mi"}},
                },
            }],
        },
    })
    kube("-n", NS, "rollout", "status", f"statefulset/{APP}", "--timeout=120s", timeout=130)

    copilot_token = create_sa_token(folder, "stateful-copilot")
    approver_sa_token = create_sa_token(folder, "stateful-approver-sa")

    start_utc, end_utc = open_utc_window()
    base_app = {
        "apiVersion": "agentcd.io/v1alpha1",
        "kind": "DeliveryApplication",
        "metadata": {"name": f"{NS}.{APP}", "namespace": "agentcd"},
        "spec": {
            "target": TARGET,
            "workload": {"kind": "StatefulSet", "name": APP, "serviceName": f"{APP}-headless"},
            "strategy": "partition",
            "partitions": [2, 0],
            "container": "kv",
            "dataCompatibility": "forwardOnly",
            "approval": {
                "mode": "independent",
                "requireHuman": True,
                "ttlSeconds": 600,
                "startUTC": start_utc,
                "endUTC": end_utc,
            },
            "risk": {
                "onBreach": "pause",
                "onDecisionTimeout": "pause",
                "decisionTimeoutSeconds": 35,
            },
            "versions": [
                {"version": "v1", "image": BUSYBOX, "replicas": 3},
                {"version": "v2", "image": V2, "replicas": 3},
                {"version": "v3", "image": V3, "replicas": 3},
            ],
        },
    }

    # P0 Admission Invariants: StatefulSet MUST reject autonomous, evidence, requireHuman=false, or missing UTC window.
    bad_approvals = [
        {"mode": "autonomous"},
        {"mode": "evidence", "requireHuman": True, "startUTC": start_utc, "endUTC": end_utc},
        {"mode": "independent", "requireHuman": False, "startUTC": start_utc, "endUTC": end_utc},
        {"mode": "independent", "requireHuman": True},
    ]
    for bad in bad_approvals:
        invalid = json.loads(json.dumps(base_app))
        invalid["spec"]["approval"] = bad
        res = command("kubectl", "create", "--dry-run=server", "-f", "-", data=json.dumps(invalid), fail=False)
        assert res.returncode != 0 and "StatefulSet and CustomResource require" in res.stderr, (bad, res.stderr)

    apply_obj(base_app)

    # Three-tier ReleasePolicy: zero-write AI copilot vs rogue SA with approve grant vs human DBA.
    stepdown_job = {
        "name": "kvstore-stepdown",
        "purpose": "migration",
        "image": BUSYBOX,
        "serviceAccount": "default",
        "interpreter": "/bin/sh",
        "script": "echo primary-stepdown-complete",
        "effect": {"type": "database", "reversibility": "compensatable", "verification": "externalReceipt"},
    }
    policy_rules = [
        {
            "subjects": [f"system:serviceaccount:{NS}:stateful-copilot"],
            "namespaces": [NS],
            "apps": [APP],
            "actions": ["read", "subscribe", "propose", "assess", "job"],
            "images": [BUSYBOX, V2, V3],
            "jobs": [
                {
                    "name": "kvstore-diag",
                    "purpose": "check",
                    "readOnly": True,
                    "image": BUSYBOX,
                    "serviceAccount": "default",
                    "interpreter": "/bin/sh",
                    "script": "echo quorum=3/3",
                },
                stepdown_job,
            ],
        },
        {
            # Even with approve/submit grants in ReleasePolicy, a ServiceAccount MUST be blocked by HUMAN_APPROVAL_REQUIRED!
            "subjects": [f"system:serviceaccount:{NS}:stateful-approver-sa"],
            "namespaces": [NS],
            "apps": [APP],
            "actions": ["read", "subscribe", "approve", "release", "submit", "decide", "operation"],
            "resources": {"StatefulSet": [APP], "Service": [f"{APP}-headless"]},
            "images": [BUSYBOX, V2, V3],
            "maxReplicas": 3,
        },
    ]
    if human_subject:
        policy_rules.append({
            "subjects": [human_subject],
            "namespaces": [NS],
            "apps": [APP],
            "actions": [
                "read", "subscribe", "adopt", "propose", "approve", "release", "submit",
                "operation", "decide", "control", "pause", "resume", "takeover", "handback",
                "renew", "cancel", "resolve", "rollback", "statefulPatch", "statefulPartition",
                "statefulReady", "decision", "job", "service", "endpoints",
            ],
            "resources": {"StatefulSet": [APP], "Service": [f"{APP}-headless"]},
            "images": [BUSYBOX, V2, V3],
            "maxReplicas": 3,
            "jobs": [stepdown_job],
        })
    apply_obj({
        "apiVersion": "agentcd.io/v1alpha1",
        "kind": "ReleasePolicy",
        "metadata": {"name": f"{NS}-{APP}", "namespace": "agentcd"},
        "spec": {"rules": policy_rules},
    })
    return copilot_token, approver_sa_token


def verify_discover():
    """Verify read-only `agentctl discover --namespace` classifies StatefulSet and flags Argo/PVC."""
    report = cli("discover", "--namespace", NS, "--output", "json")
    assert report["namespace"] == NS and report["summary"]["total"] >= 2, report
    sts = next(r for r in report["resources"] if r["kind"] == "StatefulSet" and r["name"] == APP)
    codes = {f["code"] for f in sts["findings"]}
    assert sts["readiness"] == "yellow" and sts["strategy"] == "partition", sts
    assert {"STATEFUL_HUMAN_GOVERNANCE_REQUIRED", "PVC_PROTECTED_BASELINE", "ARGO_TRACKING_DETECTED"} <= codes, codes
    assert len(sts["pvcs"]) == 3, sts
    assert any(d["kind"] == "DeliveryApplication" and f"{NS}.{APP}" in d["name"] for d in report["drafts"])
    emit("stateful-discover", namespace=NS, statefulSet=APP, readiness=sts["readiness"], pvcs=len(sts["pvcs"]))


def pvc_uids():
    items = get("persistentvolumeclaims", ns=NS)["items"]
    return {p["metadata"]["name"]: p["metadata"]["uid"] for p in items}


def verify_pods(images):
    pods = {p["metadata"]["name"]: p for p in get("pods", ns=NS)["items"]}
    uids = []
    for i, image in enumerate(images, start=START):
        pod = pods[f"{APP}-{i}"]
        assert pod["spec"]["containers"][0]["image"] == image, pod["metadata"]["name"]
        assert pod["status"]["containerStatuses"][0]["ready"], pod["metadata"]["name"]
        uids.append(pod["metadata"]["uid"])
    return uids


def verify_human_vs_sa_and_rollout(copilot_token, approver_sa_token, human_token):
    copilot_env = env_with_token(copilot_token)
    approver_sa_env = env_with_token(approver_sa_token)

    # 1. Verify identity_get hard-classifies ServiceAccounts as non-human.
    who_copilot = cli("identity", "get", env=copilot_env)
    assert who_copilot["isHuman"] is False and who_copilot["principalClass"] == "serviceAccount", who_copilot

    # 2. Verify AI copilot can propose Day-2 operation (mode=operation) and SA cannot approve it.
    op_prop = cli(
        "approval", "request", NAME,
        "--mode", "operation",
        "--operation-template", "kvstore-stepdown",
        "--reason", "prepare primary stepdown before maintenance",
        "--evidence-refs", "diag/quorum-3-of-3",
        env=copilot_env,
    )
    assert op_prop["runId"], op_prop
    approval_state = cli("approval", "get", NAME, env=copilot_env)
    assert approval_state["status"] == "Pending" and approval_state["proposal"]["scope"] == "operation", approval_state
    op_digest = approval_state["proposal"]["approvalDigest"]

    # Rogue SA attempting to approve AI proposal MUST be rejected with HUMAN_APPROVAL_REQUIRED!
    sa_reject = cli(
        "approval", "review", NAME,
        "--mode", "approve", "--approval-digest", op_digest, "--reason", "SA self-escalation attempt",
        env=approver_sa_env, error=True,
    )
    assert sa_reject["error"]["code"] == "HUMAN_APPROVAL_REQUIRED", sa_reject
    # Withdraw operation proposal so target is ready for StatefulSet release proposal.
    cli("approval", "review", NAME, "--mode", "withdraw", "--approval-digest", op_digest,
        "--reason", "cleanup after SA rejection test", env=copilot_env)

    # 3. Human adopts live StatefulSet baseline (zero restarts, records PVCs read-only).
    initial_pvcs = pvc_uids()
    assert set(initial_pvcs) == {f"data-{APP}-{i}" for i in range(START, START + 3)}, initial_pvcs
    initial_pods = verify_pods([BUSYBOX] * 3)

    human_env = env_with_token(human_token)
    who_human = cli("identity", "get", env=human_env)
    assert who_human["isHuman"] is True and who_human["principalClass"] == "human", who_human

    adopt_preview = cli("app", "adopt", NAME, "--mode", "preview", "--release-version", "v1", env=human_env)
    assert adopt_preview["allowed"], adopt_preview
    assert set(adopt_preview["stable"]["adopted"]["readOnlyPvcs"]) == set(initial_pvcs)
    cli("approval", "request", NAME, "--mode", "adopt", "--release-version", "v1",
        "--preview-digest", adopt_preview["previewDigest"], "--reason", "register existing kvstore",
        "--evidence-refs", "inventory/kvstore", env=copilot_env)
    adoption = cli("approval", "get", NAME, env=copilot_env)["proposal"]
    cli("app", "adopt", NAME, "--mode", "apply", "--release-version", "v1",
        "--preview-digest", adopt_preview["previewDigest"], "--reason", "zero-downtime StatefulSet adoption",
        "--approval-digest", adoption["approvalDigest"], env=human_env)
    assert verify_pods([BUSYBOX] * 3) == initial_pods and pvc_uids() == initial_pvcs
    emit("stateful-adoption", saRejected=True, operationProposal=True, podsPreserved=3, pvcsPreserved=3)

    def submit(version):
        plan = cli("release", "plan", NAME, "--release-version", version, env=copilot_env)
        assert plan["allowed"] and plan["rollbackScope"] == "FreezeOnlyDataIrreversible", plan["findings"]
        assert plan["impacts"][0]["after"]["partition"] == 3, plan["impacts"]
        cli("approval", "request", NAME, "--mode", "release", "--release-version", version,
            "--preview-digest", plan["previewDigest"], "--reason", f"draft {version} partition rollout",
            "--evidence-refs", f"ci/build-{version}", env=copilot_env)
        prop = cli("approval", "get", NAME, env=copilot_env)["proposal"]
        body = {"target": TARGET, "releaseVersion": version, "previewDigest": plan["previewDigest"],
                "approvalDigest": prop["approvalDigest"]}
        denied = cli("release", "submit", body=body, env=approver_sa_env, error=True)
        assert denied["error"]["code"] == "HUMAN_APPROVAL_REQUIRED", denied
        return cli("release", "submit", body=body, env=human_env)["runId"]

    def current(run_id):
        return run(run_id, token=human_token)

    def waiting(run_id, partition):
        step = f"reviewPartition-{partition}"
        return wait_for(step, lambda: current(run_id), lambda data: data["runState"] == "WaitingDecision"
                        and any(a["tool"] == "run_decide" and a["arguments"]["stepId"] == step
                                for a in data["actions"]), seconds=90)

    rid = submit("v2")
    gate = waiting(rid, 2)
    partial = verify_pods([BUSYBOX, BUSYBOX, V2])
    assert partial[:2] == initial_pods[:2] and partial[2] != initial_pods[2]
    gate_step = "reviewPartition-2"
    deadline_before = gate["decisionDeadline"]

    # 6. Zero-write AI copilot submits run_review(mode="assess"): non-binding, never advances or extends deadline.
    canary_status = f"{APP}-{START + 2} healthy"
    with closing(Stdio("approval", env=copilot_env)) as copilot_mcp:
        copilot_mcp.call("run_review", {
            "runId": rid, **versions(gate), "stepId": gate_step, "iteration": 1,
            "mode": "assess", "recommendation": "proceed",
            "summary": f"{canary_status}, replication lag 0ms",
            "reason": "advisory telemetry assessment", "evidenceRefs": ["prom/kv-lag-0"],
        })
    after_assess = current(rid)
    assert after_assess["runState"] == "WaitingDecision", after_assess
    assert after_assess["decisionDeadline"] == deadline_before, "assessment must never extend deadline"
    assert any(asmt["recommendation"] == "proceed" for g in after_assess.get("reviews", []) for asmt in g.get("assessments", []))

    # 7. Dual-panel `agentctl review show` separates Ground Truth from AI Assessment.
    review_txt = command("agentctl", "review", "show", NAME, env=human_env).stdout
    p1 = review_txt.index("PANEL 1: CONTROL-PLANE GROUND TRUTH")
    p2 = review_txt.index("PANEL 2: AI AGENT ASSESSMENT")
    assert p1 < p2 and "FORWARD-ONLY" in review_txt[p1:p2] and canary_status in review_txt[p2:]
    assert canary_status not in review_txt[p1:p2]

    # 8. forwardOnly MUST reject destructive rollback.
    rb_err = cli("release", "rollback", body={
        "runId": rid, **versions(after_assess), "stepId": gate_step, "iteration": 1,
        "reason": "attempt forbidden forwardOnly rollback", "evidenceRefs": ["test/rb"],
    }, env=human_env, error=True)
    assert rb_err["error"]["code"] == "FORWARD_ONLY_NO_ROLLBACK", rb_err

    def change_main_image(image):
        name = f"{APP}-{START}"
        before = get("pod", name, NS)
        previous = next(c["containerID"] for c in before["status"]["containerStatuses"] if c["name"] == "kv")
        kube("-n", NS, "set", "image", "pod/" + name, "kv=" + image)
        pod = wait_for("kv restarted", lambda: get("pod", name, NS), lambda row: any(
            c["name"] == "kv" and c.get("ready") and c.get("containerID") != previous
            for c in row["status"]["containerStatuses"]), seconds=20)
        assert pod["metadata"]["uid"] == before["metadata"]["uid"]
        assert pod["metadata"]["labels"]["controller-revision-hash"] == before["metadata"]["labels"]["controller-revision-hash"]

    for partition in (2, 0):
        if partition == 0:
            waiting(rid, partition)
            rolled = verify_pods([V2] * 3)
            assert rolled[2] == partial[2] and all(a != b for a, b in zip(rolled, initial_pods))
            change_main_image(BUSYBOX)
            verify_pods([BUSYBOX, V2, V2])
            rejected = command("agentctl", "review", "decide", NAME, "--continue", "--reason", "verify mixed versions",
                               "--evidence-refs", "diag/mixed", "--confirm", NAME, env=human_env, fail=False)
            assert rejected.returncode != 0, rejected.stdout
            assert current(rid)["runState"] == "WaitingDecision"
            change_main_image(V2)
            verify_pods([V2] * 3)
            emit("stateful-mixed-version-blocked", runId=rid, sameRevision=True, corrected=True)
        # The CLI prints the full high-risk confirmation panel before any error.
        result = command("agentctl", "review", "decide", NAME, "--continue", "--reason", "ordinals verified",
                         "--evidence-refs", f"diag/partition-{partition}", "--confirm", NAME, env=human_env, fail=False)
        assert result.returncode == 0, (partition, result.stderr[-800:])
        decision = json.loads(result.stdout)
        assert decision["runId"] == rid, decision
    done = wait_for(rid, lambda: current(rid), lambda data: data["runState"] == "Completed")
    assert done["run"]["release"]["result"] == "Promoted", done
    live = cli("app", "inspect", NAME, env=human_env)
    assert live["state"]["stable"]["version"] == "v2" and live["stableVerified"], live
    assert len(live["live"]["pods"]) == 3 and pvc_uids() == initial_pvcs
    for i in range(START, START + 3):
        expected = "v1\nv2\nv1\nv2" if i == START else "v1\nv2"
        assert kube("-n", NS, "exec", f"{APP}-{i}", "-c", "kv", "--", "cat", "/data/versions") == expected
    emit("stateful-promotion", runId=rid, partitions=[2, 0], startOrdinal=START, assessmentNonBinding=True,
         forwardOnlyRollbackBlocked=True, persistentHistories=3)

    # Abandon the next run at its first decision. Only the last Pod may change.
    timeout_id = submit("v3")
    deadline = waiting(timeout_id, 2)["decisionDeadline"]
    before = verify_pods([V2, V2, V3])
    assert before[:2] == rolled[:2] and before[2] != rolled[2]
    previous, replacement = restart_service()
    assert previous != replacement
    frozen = wait_for("timeout", lambda: current(timeout_id), lambda data: data["runState"] == "Paused", seconds=60)
    incident = frozen["run"]["release"]["incident"]
    assert incident["code"] == "DECISION_TIMEOUT" and incident["action"] == "pause", incident
    failed, = [step for step in frozen["run"]["steps"] if step["stepId"] == gate_step]
    assert failed["deadline"] == deadline and timestamp_ns(incident["at"]) >= timestamp_ns(deadline), failed
    assert frozen["run"]["control"]["mode"] == "Suspended" and frozen["run"].get("rollback") is None, frozen
    assert verify_pods([V2, V2, V3]) == before
    assert pvc_uids() == initial_pvcs, "PVCs must never be deleted during stateful rollout or timeout"

    emit("stateful-timeout", runId=timeout_id, gateStep=gate_step, timeoutFrozen=True,
         leaderChanged=True, deadline=deadline, tripAt=incident["at"], pvcsPreserved=len(initial_pvcs))


def cleanup():
    kube("-n", "agentcd", "delete", "--ignore-not-found",
         f"deliveryapplication/{NS}.{APP}", f"releasepolicy/{NS}-{APP}")
    kube("delete", "--ignore-not-found", f"namespace/{NS}", "--wait=false")


def main():
    guard()
    refresh_request_tag()
    human_token = os.environ["AGENTCD_HUMAN_TOKEN_FILE"]
    human_subject = cli("identity", "get", env=env_with_token(human_token))["subject"]
    with tempfile.TemporaryDirectory() as tmp:
        try:
            copilot_token, approver_sa_token = setup_stateful_fixture(Path(tmp), human_subject)
            verify_discover()
            verify_human_vs_sa_and_rollout(copilot_token, approver_sa_token, human_token)
        finally:
            cleanup()


if __name__ == "__main__":
    main()
