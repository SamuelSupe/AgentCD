//go:build integration

package controller

import (
	"context"
	"reflect"
	"testing"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/executor"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// Stop after the Job terminal checkpoint was committed but before the worker
// can finish its attempt. TTL cleanup can occur before the controller returns.
type interruptTerminal struct{ executor.Driver }

func (d interruptTerminal) Execute(ctx context.Context, task *executor.Task, recovering bool) {
	save := task.Checkpoint
	task.Checkpoint = func(op v.Operation) (bool, error) {
		cancel, err := save(op)
		if err == nil && op.Job.Stopped {
			return false, interrupted
		}
		return cancel, err
	}
	d.Driver.Execute(ctx, task, recovering)
}

func TestKindCommittedJobEvidenceSurvivesCleanup(t *testing.T) {
	for _, tc := range []struct {
		script, expected, code string
		exit, timeout          int
	}{
		{"printf '订单已部署'; exit 0", v.Completed, "", 0, 45},
		{"exit 9", v.Failed, "JOB_FAILED", 9, 45},
		{"sleep 30", v.Failed, "TIMEOUT", -1, 2},
	} {
		t.Run(tc.expected+tc.code, func(t *testing.T) {
			db, d, app := kindEnvironment(t)
			now := time.Now().UTC()
			e := testEngine(t, db, interruptTerminal{Driver: d}, &now)
			e.Policy = testJobs(tc.script)
			a := v.Action{Type: "job", Template: "verify"}
			submitted := applyCommand(t, e, key(now, "terminal"), v.Command{Kind: "operation", Input: v.Input{Target: &app, Action: &a, Timeout: tc.timeout}})
			ticks(t, e, 1)
			before, err := e.readRun(t.Context(), submitted.RunID)
			if err != nil || len(before.Steps) != 1 || before.Steps[0].State != v.Started {
				t.Fatal("interruption did not occur after dispatch", err)
			}
			j := before.Steps[0].Job
			if j == nil || !j.Stopped || j.UID == "" || tc.exit >= 0 && (j.ExitCode == nil || *j.ExitCode != tc.exit) {
				t.Fatalf("no terminal checkpoint: %+v", j)
			}
			jobs := db.Client.Resource(schema.GroupVersionResource{Group: "batch", Version: "v1", Resource: "jobs"}).Namespace(app.Namespace)
			o, err := jobs.Get(t.Context(), j.Name, metav1.GetOptions{})
			if err != nil || string(o.GetUID()) != j.UID {
				t.Fatal("different live Job", err)
			}
			if tc.code == "TIMEOUT" && j.Terminal != "Timeout" {
				t.Fatalf("unexpected terminal condition before cleanup: %s, status=%v", j.Terminal, o.Object["status"])
			}
			uid, propagation := o.GetUID(), metav1.DeletePropagationBackground
			if err = jobs.Delete(t.Context(), j.Name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &uid}, PropagationPolicy: &propagation}); err != nil {
				t.Fatal(err)
			}
			for deadline := time.Now().Add(15 * time.Second); ; {
				_, err = jobs.Get(t.Context(), j.Name, metav1.GetOptions{})
				if apierrors.IsNotFound(err) {
					break
				}
				if err != nil || time.Now().After(deadline) {
					t.Fatal("Job not removed", err)
				}
				time.Sleep(150 * time.Millisecond)
			}
			e = testEngine(t, db, d, &now)
			ticks(t, e, 3)
			run, err := e.readRun(t.Context(), submitted.RunID)
			if err != nil {
				t.Fatal(err)
			}
			op := run.Steps[0]
			if run.State != tc.expected || len(run.Steps) != 1 || op.Code != tc.code || !reflect.DeepEqual(op.Job.ExitCode, j.ExitCode) || op.Job.UID != j.UID || op.EndedAt == nil {
				t.Fatalf("lost committed Job result after cleanup: state=%s code=%s uid=%s", run.State, op.Code, op.Job.UID)
			}
			var exit any
			if op.Job.ExitCode != nil {
				exit = *op.Job.ExitCode
			}
			t.Logf("Job %s was removed, preserved %s, exit %v and code %s", j.UID, run.State, exit, op.Code)
		})
	}
}

type ambiguousWrite struct {
	executor.Driver
	applied bool
	sent    int
}

func (d *ambiguousWrite) Execute(ctx context.Context, t *executor.Task, recovering bool) {
	if recovering || t.Op.Change == nil {
		d.Driver.Execute(ctx, t, recovering)
		return
	}
	d.sent++
	if d.applied {
		d.Driver.Execute(ctx, t, false)
		if t.Op.State != v.Succeeded {
			return
		}
	}
	executor.Unknown(&t.Op, "simulated unavailable API response and initial observation")
}

func TestKindUnknownNeedsTheOriginalWriteMarker(t *testing.T) {
	for _, mode := range []string{"unchanged", "restart", "tick"} {
		t.Run(mode, func(t *testing.T) {
			db, k, app := kindEnvironment(t)
			now := time.Now().UTC()
			e := testEngine(t, db, k, &now)
			action := v.Action{Type: "service", Name: "orders", Port: 8080, Track: "stable"}
			cmd := v.Command{Kind: "operation", Input: v.Input{Target: &app, Action: &action}}
			applyCommand(t, e, key(now, "original"), cmd)
			ticks(t, e, 3)
			lost := &ambiguousWrite{Driver: k, applied: mode != "unchanged"}
			e.Driver = lost
			r := applyCommand(t, e, key(now, "uncertain"), cmd)
			ticks(t, e, 1)
			out, err := e.Run(t.Context(), "agent", r.RunID)
			if err != nil || len(out.Blockers) != 1 || out.Run.Steps[0].State != v.Unknown {
				t.Fatal("fixture did not lose write", err)
			}
			if mode == "unchanged" {
				resolve := ctrl(out, "resolve")
				resolve.Input.OperationID = out.Blockers[0]
				resolve.Input.Resolution = v.Succeeded
				resolve.Input.Evidence = "test://identical-field-values"
				_, err = e.Submit(t.Context(), "agent", key(now, "wrong-marker"), resolve)
				checkError(t, err, "UNVERIFIED_RESULT")
				return
			}
			now = now.Add(15 * time.Second)
			if mode == "restart" {
				e = testEngine(t, db, lost, &now)
			}
			ticks(t, e, 3)
			verified, err := e.Run(t.Context(), "agent", r.RunID)
			if err != nil {
				t.Fatal(err)
			}
			if len(verified.Blockers) != 0 || verified.Run.Steps[0].State != v.Succeeded || lost.sent != 1 {
				t.Fatalf("original mutation not reconciled: state=%s submissions=%d", verified.Run.Steps[0].State, lost.sent)
			}
			if verified.RunState == v.Paused {
				resume := ctrl(verified, "resume")
				resume.Input.ResumeAt = &v.Position{StepID: "$end", Iteration: 1}
				applyCommand(t, e, key(now, "confirmed"), resume)
				ticks(t, e, 2)
			}
			done, err := e.Run(t.Context(), "agent", r.RunID)
			if err != nil || done.RunState != v.Completed || lost.sent != 1 {
				t.Fatal("reconciliation did not finish exactly once", err)
			}
			t.Logf("confirmed original Service operation %s via %s, sends=%d", out.Blockers[0], mode, lost.sent)
		})
	}
}

func TestKindUnissuedRemovalRequiresEvidenceBeforeRetry(t *testing.T) {
	db, k, app := kindEnvironment(t)
	now := time.Now().UTC()
	e := testEngine(t, db, k, &now)
	service := v.Action{Type: "service", Name: "orders", Track: "stable", Port: 8080}
	created := applyCommand(t, e, key(now, "service"), v.Command{Kind: "operation", Input: v.Input{Target: &app, Action: &service}})
	ticks(t, e, 3)
	d := &ambiguousWrite{Driver: k}
	e.Driver = d
	applyCommand(t, e, key(now, "remove"), ctrl(created, "rollback"))
	ticks(t, e, 3)
	e = testEngine(t, db, k, &now)
	pending, err := e.Run(t.Context(), "agent", created.RunID)
	if err != nil || len(pending.Blockers) != 1 || pending.Run.Control.Mode != v.Suspended {
		t.Fatal("unknown deletion must pause", err)
	}
	cmd := ctrl(pending, "resolve")
	cmd.Input.OperationID = pending.Blockers[0]
	cmd.Input.Resolution = v.Succeeded
	cmd.Input.Evidence = "test://delete-not-sent"
	_, err = e.Submit(t.Context(), "agent", key(now, "wrong-success"), cmd)
	checkError(t, err, "UNVERIFIED_RESULT")
	cmd.Input.Resolution = v.Failed
	failed := applyCommand(t, e, key(now, "verified-not-issued"), cmd)
	resume := ctrl(failed, "resume")
	resume.Input.ResumeAt = &v.Position{StepID: "rollback", Iteration: 1}
	applyCommand(t, e, key(now, "resume"), resume)
	ticks(t, e, 3)
	stopped, err := e.Run(t.Context(), "agent", created.RunID)
	if err != nil || stopped.RunState != v.Failed || stopped.Run.Restore.State != v.Failed {
		t.Fatal("failure must not trigger automatic deletion", err)
	}
	if _, err = k.Core.Services(app.Namespace).Get(t.Context(), "orders", metav1.GetOptions{}); err != nil {
		t.Fatal("deleted before retry", err)
	}
	applyCommand(t, e, key(now, "retry"), ctrl(stopped, "rollback"))
	ticks(t, e, 4)
	done, err := e.Run(t.Context(), "agent", created.RunID)
	if err != nil || done.RunState != v.Completed || done.Run.Restore.State != v.Completed {
		t.Fatal("explicit deletion retry failed", err)
	}
	if _, err = k.Core.Services(app.Namespace).Get(t.Context(), "orders", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatal("missing verified deletion", err)
	}
	t.Logf("unissued removal %s required a negative receipt and explicit retry", cmd.Input.OperationID)
}

func TestKindDeadlineWhileRecordingDispatch(t *testing.T) {
	db, d, app := kindEnvironment(t)
	now := time.Now().UTC()
	slow := &slowDispatchReceipt{Store: db, delay: func(ctx context.Context, deadline time.Time) error {
		select {
		case <-time.After(time.Until(deadline) + 20*time.Millisecond):
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}}
	e := testEngine(t, slow, d, &now)
	e.Clock = time.Now
	e.Policy = testJobs("echo overdue")
	a := v.Action{Type: "job", Template: "verify"}
	cmd := v.Command{Kind: "operation", Input: v.Input{Target: &app, Action: &a, Timeout: 2}}
	id := key(now, "job-deadline")
	submitted := applyCommand(t, e, id, cmd)
	ticks(t, e, 1)
	now = time.Now().UTC()
	e = testEngine(t, db, d, &now)
	ticks(t, e, 2)
	seen := applyCommand(t, e, id, cmd)
	jobs, err := db.Client.Resource(schema.GroupVersionResource{Group: "batch", Version: "v1", Resource: "jobs"}).Namespace(app.Namespace).List(t.Context(), metav1.ListOptions{})
	if err != nil {
		t.Fatal(err)
	}
	op := seen.Run.Steps[0]
	t.Logf("delayed=%v jobs=%d operation=%s sent=%v state=%s code=%s", slow.delayed, len(jobs.Items), op.ID, op.Sent, seen.RunState, op.Code)
	if !slow.delayed || len(jobs.Items) != 0 || !seen.Replayed || seen.RunID != submitted.RunID || op.Sent || op.Code != "TIMEOUT" || seen.RunState != v.Failed {
		t.Fatal("expired dispatch did not stop before Job creation")
	}
}
