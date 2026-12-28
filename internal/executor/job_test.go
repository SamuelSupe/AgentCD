package executor

import (
	"testing"

	v "agentcd/api/v1alpha1"
)

func TestJobStopRequiresTerminalJobAndEveryPod(t *testing.T) {
	job := &obj{Object: M{"spec": M{"suspend": true}, "status": M{"active": int64(0)}}}
	if stoppedJob(job, nil) {
		t.Fatal("suspended Job may resume even when there are no visible Pods")
	}
	status := job.Object["status"].(M)
	status["conditions"] = []any{M{"type": "Complete", "status": "True"}}
	status["terminating"] = int64(1)
	if stoppedJob(job, nil) {
		t.Fatal("Job still accounts for a terminating Pod")
	}
	status["terminating"] = int64(0)
	pods := []obj{{Object: M{"status": M{"phase": "Running"}}}}
	if stoppedJob(job, pods) {
		t.Fatal("Pod is still running")
	}
	pods[0].Object["status"] = M{"phase": "Succeeded"}
	if !stoppedJob(job, pods) {
		t.Fatal("completed Job and terminated Pods were not recognized")
	}
}

func TestJobExitEvidenceIsBoundToOnePod(t *testing.T) {
	early := obj{Object: M{
		"metadata": M{"name": "probe-z", "uid": "old", "creationTimestamp": "2026-12-26T09:30:00Z"},
		"status":   M{"containerStatuses": []any{M{"name": "script", "state": M{"terminated": M{"exitCode": int64(9)}}}}},
	}}
	late := obj{Object: M{
		"metadata": M{"name": "probe-a", "uid": "new", "creationTimestamp": "2026-12-26T09:31:00Z"},
	}}
	j := &v.JobStatus{}
	podStatus(j, []obj{early})
	if j.ExitCode == nil || *j.ExitCode != 9 {
		t.Fatalf("missing exit evidence for first Pod %+v", j)
	}
	for _, listed := range [][]obj{{early, late}, {late, early}} {
		podStatus(j, listed)
		if j.PodUID != "new" || j.ExitCode != nil {
			t.Fatalf("mixed exit status between Pods %+v", j)
		}
	}
}
