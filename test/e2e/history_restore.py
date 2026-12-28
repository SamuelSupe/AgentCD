"""Restore selected missing receipts and history among many unchanged records."""
import json
from pathlib import Path
import tempfile
import time

from disaster import disposable, management, scale, verify_records
from harness import run, emit, get, http, kube
from leadership import await_replacement, leader


def main():
    cluster = disposable()
    assert get("releasepolicy", "fleet")
    old = leader()
    assert old
    scale(0)
    with tempfile.TemporaryDirectory() as temp:
        path = Path(temp) / "history.json"
        admin = management(cluster, path)
        start = time.monotonic()
        report = json.loads(admin("backup").stdout)
        backup = time.monotonic() - start
        assert path.stat().st_mode & 0o777 == 0o600
        assert json.loads(admin("verify-backup").stdout) == report
        snapshot = json.loads(path.read_text())
        records = snapshot["records"]
        args = ("--confirm-sha256", report["sha256"])
        # A divergent cluster must be refused before taking the recovery lock.
        extra = {"apiVersion": "agentcd.io/v1alpha1", "kind": "ReleasePolicy",
                 "metadata": {"name": "history-conflict"}, "spec": get("releasepolicy", "shop-shipping")["spec"]}
        kube("-n", "agentcd", "create", "-f", "-", data=json.dumps(extra))
        try:
            result = admin("restore", *args, fail=False)
            assert result.returncode and "refusing conflicting releasepolicies/history-conflict" in result.stderr
            assert get("releasepolicy", "history-conflict")["spec"] == extra["spec"] and not leader()
        finally:
            kube("-n", "agentcd", "delete", "releasepolicy", "history-conflict")

        review = next(row for row in records["workflowruns"] if row["spec"]["target"]["app"].startswith("review-")
                      and row["status"]["runState"] == "Completed")
        rid = review["name"]
        request = next(row for row in records["changerequests"] if row["name"] == "req-" + rid.removeprefix("run-"))
        body = request["spec"]["command"]["input"]
        assert request["status"]["commandState"] == "Applied" and body["target"] == review["spec"]["target"]
        notice = next(row for row in records["incidentnotifications"] if row["status"]["phase"] == "Delivered")
        assert disposable() == cluster
        kube("-n", "agentcd", "delete", "workflowrun/" + rid, "changerequest/" + request["name"],
             "incidentnotification/" + notice["name"])
        start = time.monotonic()
        assert json.loads(admin("restore", *args).stdout) == report
        restored = time.monotonic() - start
        assert not leader()
        verify_records(snapshot)
        scale(2)
        await_replacement(old)
        reply = http("operations", body, request["spec"]["requestId"], status=200)
        assert reply["replayed"] and reply["runId"] == rid and reply["runState"] == "Completed"
        assert run(rid)["run"]["steps"] == review["status"]["steps"]
        emit("history-restore", counts=report["counts"], bytes=path.stat().st_size, sha256=report["sha256"],
             backupSeconds=round(backup, 3), restoreSeconds=round(restored, 3), extraPolicyPreserved=True,
             missingRecords=3, exactSpecAndStatus=True, originalReplayed=True, runId=rid)


if __name__ == "__main__":
    main()
