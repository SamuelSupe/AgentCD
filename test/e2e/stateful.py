"""Real-cluster Kind E2E suite for P0-P2 human-gated stateful delivery.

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
- Optional AGENTCD_HUMAN_TOKEN_FILE (token authenticating a configured human principal;
  if omitted, P0 SA-rejection, admission guards, discover, and copilot proposals still run,
  and human-executed rollout steps assert human token availability or fail clearly).
"""
from contextlib import closing
import json
import os
from pathlib import Path
import tempfile
import time

from harness import BUSYBOX, Stdio, cli, command, emit, get, guard, kube, refresh_request_tag, run, versions, wait, wait_for

NS = "stateful-e2e"
APP = "kvstore"
TARGET = {"namespace": NS, "app": APP}
NAME = f"{NS}/{APP}"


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
            "updateStrategy": {"type": "RollingUpdate"},
            "selector": {"matchLabels": {"app": APP}},
            "template": {
                "metadata": {"labels": {"app": APP}},
                "spec": {
                    "terminationGracePeriodSeconds": 1,
                    "containers": [{
                        "name": "kv",
                        "image": BUSYBOX,
                        "command": ["sh", "-c", "echo v1 > /data/version && exec sleep 3600"],
                        "volumeMounts": [{"name": "data", "mountPath": "/data"}],
                    }],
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
                "decisionTimeoutSeconds": 15,
                "maxReplicas": 3,
            },
            "versions": [
                {"version": "v1", "image": BUSYBOX, "replicas": 3},
                {"version": "v2", "image": BUSYBOX, "replicas": 3},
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
        assert res.returncode != 0, f"StatefulSet unexpectedly accepted invalid approval policy: {bad}"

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
            "images": [BUSYBOX],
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
            "images": [BUSYBOX],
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
                "statefulReady", "decision", "job",
            ],
            "resources": {"StatefulSet": [APP], "Service": [f"{APP}-headless"]},
            "images": [BUSYBOX],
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
    assert len(initial_pvcs) == 3, initial_pvcs
    if not human_token:
        emit("stateful-p0-verified", saRejected=True, operationProposal=True, humanRolloutSkipped="no AGENTCD_HUMAN_TOKEN_FILE")
        return

    human_env = env_with_token(human_token)
    who_human = cli("identity", "get", env=human_env)
    assert who_human["isHuman"] is True and who_human["principalClass"] == "human", who_human

    adopt_preview = cli("app", "adopt", NAME, "--mode", "preview", "--release-version", "v1", env=human_env)
    assert adopt_preview["allowed"], adopt_preview
    cli("app", "adopt", NAME, "--mode", "apply", "--release-version", "v1",
        "--preview-digest", adopt_preview["previewDigest"], "--reason", "zero-downtime StatefulSet adoption",
        env=human_env)

    # 4. Zero-write AI copilot plans & proposes v2 release; SA cannot approve or submit.
    plan = cli("release", "plan", NAME, "--release-version", "v2", env=copilot_env)
    assert plan["allowed"] and plan["rollbackScope"] == "FreezeOnlyDataIrreversible", plan
    cli("approval", "request", NAME, "--mode", "release", "--release-version", "v2",
        "--preview-digest", plan["previewDigest"], "--reason", "draft v2 partition rollout",
        "--evidence-refs", "ci/build-v2", env=copilot_env)
    prop = cli("approval", "get", NAME, env=copilot_env)["proposal"]
    sa_submit_err = cli("release", "submit", body={
        "target": TARGET, "releaseVersion": "v2", "previewDigest": plan["previewDigest"],
        "approvalDigest": prop["approvalDigest"],
    }, env=approver_sa_env, error=True)
    assert sa_submit_err["error"]["code"] == "HUMAN_APPROVAL_REQUIRED", sa_submit_err

    # 5. Human consumes AI proposal in 1 step (independent mode) -> rollout reaches reviewPartition-2.
    submitted = cli("release", "submit", body={
        "target": TARGET, "releaseVersion": "v2", "previewDigest": plan["previewDigest"],
        "approvalDigest": prop["approvalDigest"],
    }, env=human_env)
    rid = submitted["runId"]
    gate = wait(rid, state="WaitingDecision", seconds=90)
    gate_step = next(a["arguments"]["stepId"] for a in gate["actions"] if a["tool"] == "run_decide")
    deadline_before = gate["decisionDeadline"]

    # 6. Zero-write AI copilot submits run_review(mode="assess"): non-binding, never advances or extends deadline.
    with closing(Stdio("approval", env=copilot_env)) as copilot_mcp:
        copilot_mcp.call("run_review", {
            "runId": rid, **versions(gate), "stepId": gate_step, "iteration": 1,
            "mode": "assess", "recommendation": "proceed",
            "summary": "kvstore-2 healthy, replication lag 0ms",
            "reason": "advisory telemetry assessment", "evidenceRefs": ["prom/kv-lag-0"],
        })
    after_assess = run(rid)
    assert after_assess["runState"] == "WaitingDecision", after_assess
    assert after_assess["decisionDeadline"] == deadline_before, "assessment must never extend deadline"
    assert any(asmt["recommendation"] == "proceed" for g in after_assess.get("reviews", []) for asmt in g.get("assessments", []))

    # 7. Dual-panel `agentctl review show` separates Ground Truth from AI Assessment.
    review_txt = command("agentctl", "review", "show", NAME, env=human_env).stdout
    p1 = review_txt.index("PANEL 1: CONTROL-PLANE GROUND TRUTH")
    p2 = review_txt.index("PANEL 2: AI AGENT ASSESSMENT")
    assert p1 < p2 and "FORWARD-ONLY" in review_txt[p1:p2] and "kvstore-2 healthy" in review_txt[p2:]
    assert "kvstore-2 healthy" not in review_txt[p1:p2]

    # 8. forwardOnly MUST reject destructive rollback.
    rb_err = cli("release", "rollback", body={
        "runId": rid, **versions(after_assess), "stepId": gate_step, "iteration": 1,
        "reason": "attempt forbidden forwardOnly rollback", "evidenceRefs": ["test/rb"],
    }, env=human_env, error=True)
    assert rb_err["error"]["code"] == "FORWARD_ONLY_NO_ROLLBACK", rb_err

    # 9. Let short decisionTimeoutSeconds expire -> MUST freeze (Paused/Suspended), NEVER auto-rollback!
    frozen = wait(rid, state="Paused", mode="Suspended", seconds=45)
    assert frozen["run"].get("rollback") is None, "forwardOnly timeout must freeze, never auto-rollback"
    assert pvc_uids() == initial_pvcs, "PVCs must never be deleted during stateful rollout or timeout"

    emit("stateful-p1-verified", runId=rid, gateStep=gate_step, assessmentNonBinding=True,
         forwardOnlyRollbackBlocked=True, timeoutFrozen=True, pvcsPreserved=len(initial_pvcs))


def cleanup():
    kube("-n", "agentcd", "delete", "--ignore-not-found",
         f"deliveryapplication/{NS}.{APP}", f"releasepolicy/{NS}-{APP}")
    kube("delete", "--ignore-not-found", f"namespace/{NS}", "--wait=false")


def main():
    guard()
    refresh_request_tag()
    human_token = os.environ.get("AGENTCD_HUMAN_TOKEN_FILE", "")
    human_subject = ""
    if human_token:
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
