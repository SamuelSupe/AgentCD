//go:build integration

package controller

import (
	"testing"
	"time"

	v "agentcd/api/v1alpha1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestKindRollbackCreated(t *testing.T) {
	db, d, app := kindEnvironment(t)
	now := time.Now().UTC()
	e := testEngine(t, db, d, &now)
	zero := 0
	steps := []v.Step{
		{ID: "config", Action: v.Action{Type: "config", Name: "orders-v1", Data: map[string]string{"COLOR": "blue"}}},
		{ID: "deploy", Action: v.Action{Type: "deploy", Name: "orders", Track: "stable", Replicas: &zero, Image: "agentcd-orders:v1", Port: 8080, ConfigMap: "orders-v1"}},
		{ID: "route", Action: v.Action{Type: "service", Name: "orders", Track: "stable", Port: 8080}},
		{ID: "ingress", Action: v.Action{Type: "ingress", Name: "orders", Service: "orders", Host: "isolated.test", Path: "/", Port: 8080}},
	}
	plan := v.Plan{Steps: steps}
	created := seedPlan(t, e, key(now, "initial"), app, plan)
	ticks(t, e, 7)
	run := func() *v.Run {
		t.Helper()
		r, err := e.readRun(t.Context(), created.RunID)
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	if r := run(); r.State != v.Completed {
		t.Fatalf("unexpected initial outcome %+v", r.Steps)
	}
	var oldUID string
	for _, a := range run().Steps {
		if a.Type == "deploy" {
			oldUID = a.Change.UID
		}
	}
	if oldUID == "" {
		t.Fatal("no workload UID")
	}
	rollback := v.Command{Kind: "control", Input: v.Input{RunID: created.RunID, BaseRevision: 1, Epoch: created.Epoch, Control: "rollback"}}
	applyCommand(t, e, key(now, "undo"), rollback)
	ticks(t, e, 8)
	r := run()
	if r.State != v.Completed || r.Restore == nil || r.Restore.State != v.Completed {
		t.Fatalf("incomplete rollback %s: %+v", r.State, r.Steps[len(r.Steps)-1])
	}
	if _, err := d.Core.ConfigMaps(app.Namespace).Get(t.Context(), "orders-v1", metav1.GetOptions{}); err != nil {
		t.Fatal("versioned config not retained", err)
	}
	if _, err := d.Core.Services(app.Namespace).Get(t.Context(), "orders", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatal("new Service was not retired", err)
	}
	if err := d.Verify(t.Context(), r); err != nil {
		t.Fatal("successful rollback reported drift", err)
	}
	reapplied := applyCommand(t, e, key(now, "create-again"), v.Command{Kind: "operation", Input: v.Input{Target: &app, Action: &steps[1].Action}})
	ticks(t, e, 3)
	next, err := e.readRun(t.Context(), reapplied.RunID)
	if err != nil || next.State != v.Completed || next.Steps[0].Change.UID == oldUID {
		t.Fatal("controlled recreation failed", err)
	}
	t.Logf("retired Deployment %s and recreated %s; versioned config retained", oldUID, next.Steps[0].Change.UID)
}

func TestKindDriftProtectsNewObject(t *testing.T) {
	db, d, app := kindEnvironment(t)
	now := time.Now().UTC()
	e := testEngine(t, db, d, &now)
	action := v.Action{Type: "service", Name: "new-route", Track: "stable", Port: 8080}
	created := applyCommand(t, e, key(now, "create-service"), v.Command{Kind: "operation", Input: v.Input{Target: &app, Action: &action}})
	ticks(t, e, 3)
	svc := d.Core.Services(app.Namespace)
	before, err := svc.Get(t.Context(), action.Name, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	before.Labels["independent-owner"] = "keep"
	if _, err = svc.Update(t.Context(), before, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	applyCommand(t, e, key(now, "roll-back"), v.Command{Kind: "control", Input: v.Input{RunID: created.RunID, BaseRevision: 1, Epoch: created.Epoch, Control: "rollback"}})
	ticks(t, e, 4)
	r, err := e.readRun(t.Context(), created.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if r.State != v.Failed || r.Steps[len(r.Steps)-1].Code != "RESOURCE_DRIFT" {
		t.Fatalf("unrelated label change did not block deletion: %s", r.State)
	}
	current, err := svc.Get(t.Context(), action.Name, metav1.GetOptions{})
	if err != nil || current.Labels["independent-owner"] != "keep" || current.UID != before.UID {
		t.Fatal("changed object was deleted")
	}
}

func TestKindAutomaticWriteDetectsDriftBetweenSteps(t *testing.T) {
	db, d, app := kindEnvironment(t)
	now := time.Now().UTC()
	e := testEngine(t, db, d, &now)
	plan := v.Plan{Steps: []v.Step{
		{ID: "first", Action: v.Action{Type: "service", Name: "orders", Port: 8080, Track: "stable"}},
		{ID: "review", Action: v.Action{Type: "decision"}},
		{ID: "second", Action: v.Action{Type: "service", Name: "orders", Port: 8080, Track: "next"}},
	}}
	first := seedPlan(t, e, key(now, "initial"), app, plan)
	ticks(t, e, 3)
	svc := d.Core.Services(app.Namespace)
	outside, err := svc.Get(t.Context(), "orders", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	outside.Spec.Selector["agentcd.io/track"] = "external"
	if _, err = svc.Update(t.Context(), outside, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	base := v.Input{RunID: first.RunID, BaseRevision: 1, Epoch: first.Epoch}
	decision := base
	decision.StepID = "review"
	decision.Iteration = 1
	decision.Decision = "continue"
	applyCommand(t, e, key(now, "continue"), v.Command{Kind: "decide", Input: decision})
	ticks(t, e, 3)
	paused, err := e.readRun(t.Context(), first.RunID)
	if err != nil {
		t.Fatal(err)
	}
	blocked := paused.Steps[len(paused.Steps)-1]
	if paused.State != v.Paused || blocked.Sent || blocked.Code != "RESOURCE_DRIFT" {
		t.Fatalf("undetected external edit: %s, %+v", paused.State, blocked)
	}
	current, err := svc.Get(t.Context(), "orders", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if current.Spec.Selector["agentcd.io/track"] != "external" {
		t.Fatal("automatic step overwrote the external selector")
	}
	takeover := base
	takeover.Control = "takeover"
	applyCommand(t, e, key(now, "takeover"), v.Command{Kind: "control", Input: takeover})
	ticks(t, e, 2)
	held, err := e.readRun(t.Context(), first.RunID)
	if err != nil {
		t.Fatal(err)
	}
	manual := base
	manual.Epoch = held.Control.Epoch
	manual.Action = &plan.Steps[2].Action
	applyCommand(t, e, key(now, "correct"), v.Command{Kind: "operation", Input: manual})
	ticks(t, e, 3)
	// An independent repair does not make the failed automatic step successful.
	cancel := base
	cancel.Epoch = manual.Epoch
	cancel.Control = "cancel"
	applyCommand(t, e, key(now, "cancel"), v.Command{Kind: "control", Input: cancel})
	ticks(t, e, 3)
	done, err := e.readRun(t.Context(), first.RunID)
	if err != nil || done.State != v.Cancelled || done.Steps[len(done.Steps)-1].State != v.Succeeded || done.Find(blocked.ID).State != v.Failed {
		t.Fatalf("delegated correction or failed step lost: %v %+v", err, done)
	}
	t.Logf("external selector blocked automatic step, delegated correction completed at epoch %d", done.Control.Epoch)
}

func TestKindArchivedRollback(t *testing.T) {
	db, d, app := kindEnvironment(t)
	now := time.Now().UTC()
	e := testEngine(t, db, d, &now)
	submit := func(id string, act v.Action) *v.Run {
		t.Helper()
		record := applyCommand(t, e, key(now, id), v.Command{Kind: "operation", Input: v.Input{Target: &app, Action: &act}})
		ticks(t, e, 6)
		result, err := e.readRun(t.Context(), record.RunID)
		if err != nil || result.State != v.Completed {
			t.Fatalf("operation %s: %v %+v", id, err, result)
		}
		return result
	}
	n := 0
	submit("baseline", v.Action{Type: "deploy", Name: "orders", Container: "app", Image: "agentcd-orders:v1", Replicas: &n, Track: "stable", Port: 8080})
	upgraded := submit("upgrade", v.Action{Type: "image", Name: "orders", Image: "agentcd-orders:v2"})
	inspected := submit("inspect", v.Action{Type: "observe", Name: "orders"})
	if inspected.ID == upgraded.ID {
		t.Fatal("independent observation did not get a new ID")
	}
	rollback := v.Action{Type: "rollback", SourceRunID: upgraded.ID}
	cmd := v.Command{Kind: "operation", Input: v.Input{Target: &app, Action: &rollback}}
	r := applyCommand(t, e, key(now, "restore-archive"), cmd)
	ticks(t, e, 1)
	e = testEngine(t, db, d, &now)
	ticks(t, e, 6)
	original, err := e.readRun(t.Context(), upgraded.ID)
	if err != nil || !original.Archived || len(original.Steps) != 1 || original.Steps[0].Change.After["image"] != "agentcd-orders:v2" {
		t.Fatal("historical run was rewritten", err)
	}
	restored, err := e.readRun(t.Context(), r.RunID)
	if err != nil || restored.State != v.Completed || restored.Restore.SourceRunID != upgraded.ID {
		t.Fatalf("historical restore: %v %+v", err, restored)
	}
	verified := submit("confirm", v.Action{Type: "observe", Name: "orders"})
	containers := verified.Steps[0].Result["containers"].([]any)
	if containers[0].(map[string]any)["image"] != "agentcd-orders:v1" {
		t.Fatal("wrong version after rollback")
	}
	t.Logf("source=%s observation=%s restore=%s verified=v1", upgraded.ID, inspected.ID, r.RunID)
}

func TestKindRejectedCreateReleasesOnlyUnusedClaim(t *testing.T) {
	db, d, app := kindEnvironment(t)
	now := time.Now().UTC()
	e := testEngine(t, db, d, &now)
	route := v.Action{Type: "ingress", Name: "shared", Service: "orders", Host: "isolated.test", Path: "/a/../b", Port: 8080}
	run := func(id string, target v.Target) *v.Run {
		t.Helper()
		out := applyCommand(t, e, key(now, id), v.Command{Kind: "operation", Input: v.Input{Target: &target, Action: &route}})
		ticks(t, e, 3)
		res, err := e.readRun(t.Context(), out.RunID)
		if err != nil {
			t.Fatal(err)
		}
		return res
	}
	failed := run("invalid-route", app)
	if failed.State != v.Failed || failed.Steps[0].Code != "INVALID_RESOURCE" {
		t.Fatalf("expected Kubernetes rejection, got %+v", failed.Steps[0])
	}
	route.Path = "/orders"
	other := v.Target{Namespace: app.Namespace, App: "other"}
	valid := run("valid-route", other)
	if valid.State != v.Completed {
		t.Fatalf("unused claim blocked the second application: %+v", valid.Steps[0])
	}
	denied := run("occupied-route", app)
	if denied.Steps[0].Sent || denied.Steps[0].Code != "OWNERSHIP_CONFLICT" {
		t.Fatal("established claim was not preserved")
	}
	t.Logf("Kubernetes rejection released unused Ingress claim, new owner=%s uid=%s", other.App, valid.Steps[0].Change.UID)
}
