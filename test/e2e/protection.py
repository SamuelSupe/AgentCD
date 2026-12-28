"""Scripted negative controls. The interactive AI trial is recorded separately."""
from contextlib import closing

from external_metrics import prometheus, report
from harness import Stdio, emit, guard, wait
from lifecycle import gate, stable, submit, verify


def main():
    guard()
    assert stable("catalog") == "v4"
    with closing(Stdio()) as client, prometheus() as url:
        for version in ("v5", "v6"):
            rid = submit(client, "catalog", version)
            data = gate(rid)
            assert data["configuredTrafficPercent"] == 25
            sample = report(url, data["cluster"], "catalog", data["stageReadyAt"])
            candidate, = [row for row in sample["versions"] if row["version"] == version]
            assert candidate["requests"] >= 5 and candidate["config"] == "catalog-" + version
            if version == "v5":
                assert not candidate["http5xx"] and candidate["orderAcceptance"] < .98
            else:
                assert candidate["http5xx"] > 0
            current = client.call("run_context", {"runId": rid})
            assert current["cursor"] == data["cursor"] and current["decisionDeadline"] == data["decisionDeadline"]
            rollback, = [a for a in current["actions"] if a["tool"] == "release_rollback"]
            client.call("release_rollback", {**rollback["arguments"], "businessVerdict": "Failed",
                                             "reason": "External regression check rejected the canary.",
                                             "evidenceRefs": [sample["evidenceRef"]]})
            result = wait(rid, "Completed", seconds=150)
            assert result["assessmentHistory"][-1]["evidenceRefs"] == [sample["evidenceRef"]]
            out = result["outcome"]
            assert out["businessVerdict"] == "Failed" and out["verdictSource"] == "ExternalAgent"
            assert out["deliveryOutcome"] == "Restored" and out["resourceVerification"] == "Passed"
            assert "circuit" not in out and out["stableVersion"] == "v4"
            verify("catalog", "v4")
            emit("independent-telemetry-rejection", runId=rid, outcome=out, sample=sample)


if __name__ == "__main__":
    main()
