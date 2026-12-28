//go:build integration

package controller

import (
	"context"
	"testing"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/executor"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// Simulate loss of the Job create response before the first UID checkpoint.
// This uses the real Job controller and production recovery path.
type lostJobResponse struct {
	executor.Driver
	uid string
}

func (d *lostJobResponse) Execute(ctx context.Context, task *executor.Task, recovering bool) {
	task.Checkpoint = func(op v.Operation) (bool, error) { d.uid = op.Job.UID; return false, interrupted }
	d.Driver.Execute(ctx, task, recovering)
}

func TestKindLostJobCreateResponse(t *testing.T) {
	db, d, app := kindEnvironment(t)
	now := time.Now().UTC()
	lost := &lostJobResponse{Driver: d}
	e := testEngine(t, db, lost, &now)
	e.Policy = testJobs("echo observed")
	a := v.Action{Type: "job", Template: "verify"}
	submitted := applyCommand(t, e, key(now, "job-response"), v.Command{Kind: "operation", Input: v.Input{Target: &app, Action: &a, Timeout: 45}})
	ticks(t, e, 1)
	if lost.uid == "" {
		t.Fatal("Job did not reach the API server")
	}
	before, err := e.readRun(t.Context(), submitted.RunID)
	if err != nil || before.Steps[0].Job.UID != "" || !before.Steps[0].Sent {
		t.Fatal("fixture persisted the response before the simulated interruption")
	}
	e = testEngine(t, db, d, &now)
	attached, err := e.readRun(t.Context(), submitted.RunID)
	if err != nil || attached.Steps[0].Job.UID != lost.uid {
		t.Fatal("startup failed to reattach the original Job")
	}
	ticks(t, e, 3)
	final, err := e.readRun(t.Context(), submitted.RunID)
	if err != nil || final.State != v.Completed {
		t.Fatal("Job did not complete", err, final.Steps[0].State)
	}
	jobs, err := db.Client.Resource(schema.GroupVersionResource{Group: "batch", Version: "v1", Resource: "jobs"}).Namespace(app.Namespace).List(t.Context(), metav1.ListOptions{})
	if err != nil || len(jobs.Items) != 1 || string(jobs.Items[0].GetUID()) != lost.uid {
		t.Fatal("unexpected Job identity or count", err)
	}
	t.Logf("one Job reattached without stored UID, operation=%s uid=%s", final.Steps[0].ID, lost.uid)
}

func TestKindMissingJobDoesNotImplyExit(t *testing.T) {
	db, d, app := kindEnvironment(t)
	now := time.Now().UTC()
	lost := &lostJobResponse{Driver: d}
	e := testEngine(t, db, lost, &now)
	e.Policy = testJobs("exit 0")
	a := v.Action{Type: "job", Template: "verify"}
	cmd := v.Command{Kind: "operation", Input: v.Input{Target: &app, Action: &a, Timeout: 30}}
	submitted := applyCommand(t, e, key(now, "gone"), cmd)
	ticks(t, e, 1)
	jobs := db.Client.Resource(schema.GroupVersionResource{Group: "batch", Version: "v1", Resource: "jobs"}).Namespace(app.Namespace)
	list, err := jobs.List(t.Context(), metav1.ListOptions{})
	if err != nil || len(list.Items) != 1 || string(list.Items[0].GetUID()) != lost.uid {
		t.Fatal("fixture did not reach a live Job", err)
	}
	job := list.Items[0]
	uid, propagation := job.GetUID(), metav1.DeletePropagationBackground
	if err = jobs.Delete(t.Context(), job.GetName(), metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &uid}, PropagationPolicy: &propagation}); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(20 * time.Second)
	for {
		_, err = jobs.Get(t.Context(), job.GetName(), metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			break
		}
		if err != nil || time.Now().After(deadline) {
			t.Fatal("fixture Job was not removed", err)
		}
		time.Sleep(100 * time.Millisecond)
	}
	e = testEngine(t, db, d, &now)
	ticks(t, e, 3)
	replayed := applyCommand(t, e, submitted.RequestID, cmd)
	if !replayed.Replayed || replayed.RunState != v.Paused || len(replayed.Blockers) != 1 ||
		replayed.Run.Steps[0].State != v.Unknown || replayed.Run.Steps[0].Job.ExitCode != nil {
		t.Fatal("missing Job inferred a terminal result")
	}
	op := replayed.Blockers[0]
	resolve := v.Command{Kind: "control", Input: v.Input{Control: "resolve", Epoch: replayed.Epoch, BaseRevision: replayed.Revision,
		RunID: replayed.RunID, OperationID: op, Resolution: v.Succeeded, Evidence: "test://missing"}}
	_, err = e.Submit(t.Context(), "agent", key(now, "assertion"), resolve)
	checkError(t, err, "STILL_RUNNING")
	list, err = jobs.List(t.Context(), metav1.ListOptions{})
	if err != nil || len(list.Items) != 0 {
		t.Fatal("missing Job automatically replaced", err)
	}
	t.Logf("Job %s disappeared without a receipt, state=Unknown, no new Job", uid)
}
