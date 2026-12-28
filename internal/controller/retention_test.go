package controller

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/notification"
	"agentcd/internal/store"
)

type interruptedGC struct {
	store.Store
	lose        bool
	failArchive bool
}

func (db *interruptedGC) Create(ctx context.Context, kind, name string, spec any) (store.Record, error) {
	if kind == store.Archives && db.failArchive {
		return store.Record{}, errors.New("archive unavailable")
	}
	return db.Store.Create(ctx, kind, name, spec)
}
func (db *interruptedGC) Delete(ctx context.Context, kind string, row store.Record) error {
	err := db.Store.Delete(ctx, kind, row)
	if db.lose && err == nil && kind == store.Runs {
		db.lose = false
		return errors.New("lost delete reply")
	}
	return err
}
func checkRow(t *testing.T, db store.Store, kind, name string, exists bool) {
	t.Helper()
	_, err := db.Get(t.Context(), kind, name)
	if exists && err != nil || !exists && !errors.Is(err, store.NotFound) {
		t.Fatalf("%s/%s expected exists=%v: %v", kind, name, exists, err)
	}
}

func TestRetentionSurvivesInterruptedArchiveAndDeletion(t *testing.T) {
	ctx, now, db := t.Context(), origin, memory()
	app := managedApp()
	app.Retention = v.Retention{KeepRuns: 1, HistoryDays: 2, ArchiveDays: 30}
	fixtureRecord(t, db, store.Applications, applicationName(target), app, nil)
	var refs []v.VersionRef
	var revisions []string
	for i := range 5 {
		id := fmt.Sprintf("run-%d", i)
		ref := v.VersionRef{RunID: id, Version: fmt.Sprintf("v%d", i)}
		refs = append(refs, ref)
		ended := now.AddDate(0, 0, i-10)
		rel := &v.ReleaseRecord{Result: "Promoted", Candidate: ref, PromotedAt: &ended}
		if i > 0 {
			rel.Parent = refs[i-1].RunID
			rel.Stable = &refs[i-1]
		}
		if i == 0 || i == 1 {
			rel.Incident = &v.Incident{Code: "SignalLost", At: ended}
			n := notification.Notice{Target: target, RunID: id, Code: "SignalLost", At: ended}
			status := notification.Status{Phase: "Pending"}
			if i == 0 {
				status.Phase = "Delivered"
				status.Event.Delivered = &ended
			}
			fixtureRecord(t, db, store.Notices, id, n, status)
		}
		rev := v.Revision{RunID: id, Number: 1, Author: "agent", Plan: v.Plan{Steps: []v.Step{{ID: "a", Action: v.Action{Type: "observe", Name: "first"}}}}}
		name := v.RevisionName(id, 1, v.Digest(rev))
		revisions = append(revisions, name)
		fixtureRecord(t, db, store.Revisions, name, rev, nil)
		r := v.Run{ID: id, Target: target, Subject: "agent", State: v.Completed, Created: ended.Add(-time.Hour), EndedAt: &ended, Release: rel, Plan: rev.Plan, Revision: 1, Revisions: []string{name}}
		fixtureRecord(t, db, store.Runs, id, v.RunRef{ID: id, Target: target, Subject: "agent"}, r)
	}
	// v3 became stable again after v4. The real next rollback source is v2.
	state := v.TargetState{Application: &v.ApplicationState{Mode: "active", LastRelease: "run-4", Stable: &refs[3], Previous: &refs[4]}}
	fixtureRecord(t, db, store.Targets, target.ID(), target, state)
	failed := &interruptedGC{Store: db, failArchive: true}
	e := managedEngine(t, failed, &now)
	if err := e.Compact(ctx); err == nil {
		t.Fatal("missing archive failure")
	}
	checkRow(t, db, store.Runs, "run-0", true)
	checkRow(t, db, store.Revisions, revisions[0], true)
	failed.failArchive, failed.lose = false, true
	if err := e.Compact(ctx); err == nil {
		t.Fatal("expected lost delete response")
	}
	checkRow(t, db, store.Archives, summaryName("run-0"), true)
	checkRow(t, db, store.Runs, "run-0", false)
	e = managedEngine(t, db, &now)
	if err := e.Compact(ctx); err != nil {
		t.Fatal(err)
	}
	checkRow(t, db, store.Revisions, revisions[0], false)
	_, archivedErr := e.Run(ctx, "agent", "run-0")
	checkError(t, archivedErr, "RUN_ARCHIVED")
	checkRow(t, db, store.Notices, "run-0", false)
	checkRow(t, db, store.Notices, "run-1", true)
	for i := 1; i < 5; i++ {
		checkRow(t, db, store.Runs, refs[i].RunID, true)
		checkRow(t, db, store.Revisions, revisions[i], true)
	}
	view, err := e.ReleaseHistory(ctx, "agent", target, "", 30)
	if err != nil || len(view["items"].([]map[string]any)) != 5 {
		t.Fatal("history broken after compaction", err, view)
	}
	archives, err := e.Archives(ctx, "agent", target, "runs", "", 1)
	if err != nil || len(archives["items"].([]v.RunSummary)) != 1 || archives["items"].([]v.RunSummary)[0].Release.Incident.Code != "SignalLost" {
		t.Fatal(archives, err)
	}
	now = now.AddDate(0, 0, 30)
	if err = e.Compact(ctx); err != nil {
		t.Fatal(err)
	}
	checkRow(t, db, store.Archives, summaryName("run-0"), false)
	view, err = e.ReleaseHistory(ctx, "agent", target, "", 30)
	if err != nil || len(view["items"].([]map[string]any)) != 4 || view["truncated"] != true {
		t.Fatal("archive boundary missing", view, err)
	}
}

type gcDriver struct {
	appDriver
	users     map[string]bool
	listError error
	retired   []string
}

func (d *gcDriver) ConfigUsers(context.Context, v.Target) (map[string]bool, error) {
	return d.users, d.listError
}
func (d *gcDriver) RetireBinding(_ context.Context, b v.Binding, _ v.BindingState) (bool, error) {
	d.retired = append(d.retired, b.Resource.String())
	return true, nil
}

func TestConfigCleanupNeedsTwoCompleteInventories(t *testing.T) {
	ctx, now, db := t.Context(), origin, memory()
	app := autoApp()
	app.Retention = v.Retention{KeepVersions: 1, VersionDays: 2, HistoryDays: 1, CleanConfigs: true}
	fixtureRecord(t, db, store.Applications, applicationName(target), app, nil)
	d := &gcDriver{users: map[string]bool{}}
	e := managedEngine(t, db, &now)
	e.Driver = d
	applyCommand(t, e, key(now, "old"), ci("v1", repository+"@sha256:"+strings.Repeat("a", 64)))
	cfg := v.Resource{Kind: "ConfigMap", Name: "orders-v1"}
	row := cfg.BindingName(target.Namespace)
	fixtureRecord(t, db, store.Bindings, row, v.Binding{Target: target, Resource: cfg}, v.BindingState{UID: "first", Config: &v.ConfigProof{Created: now, RunID: "older-release", Digest: "proof", Marker: "marker"}})
	orphan := v.Resource{Kind: "Service", Name: "removed"}
	fixtureRecord(t, db, store.Bindings, orphan.BindingName(target.Namespace), v.Binding{Target: target, Resource: orphan}, v.BindingState{RetiredUID: "gone"})
	compact := func() {
		t.Helper()
		if err := e.Compact(ctx); err != nil {
			t.Fatal(err)
		}
	}
	now = now.Add(25 * time.Hour)
	compact()
	if fmt.Sprint(d.retired) != "[Service/removed]" {
		t.Fatal("destroyed active pin", d.retired)
	}
	now = now.Add(24 * time.Hour)
	d.listError = errors.New("forbidden")
	if err := e.Compact(ctx); err == nil {
		t.Fatal("incomplete reference scan succeeded")
	}
	d.listError = nil
	compact()
	pins, err := e.Archives(ctx, "agent", target, "pins", "", 4)
	if err != nil || len(pins["items"].([]v.Registration)) != 1 {
		t.Fatal("age policy not applied", pins, err)
	}
	now = now.Add(time.Hour)
	d.users[cfg.Name] = true
	compact()
	checkRow(t, db, store.Bindings, row, true)
	delete(d.users, cfg.Name)
	compact()
	checkRow(t, db, store.Bindings, row, true)
	now = now.Add(time.Hour)
	// Pending steps and rollback patches in the same namespace
	// are references even if there is no live Pod yet.
	other := v.Target{Namespace: target.Namespace, App: "batch"}
	run := v.Run{Target: other, ID: "worker-run", Subject: "agent", State: v.Running}
	run.Plan.Steps = []v.Step{{Action: v.Action{Type: "configure", Name: "worker", ConfigMap: cfg.Name}}}
	fixtureRecord(t, db, store.Targets, other.ID(), other, v.TargetState{Run: &run})
	compact()
	checkRow(t, db, store.Bindings, row, true)
	run.Plan.Steps = nil
	run.Steps = []v.Attempt{{Operation: v.Operation{Change: &v.Change{Before: v.Patch{
		"envFrom": []any{map[string]any{"configMapRef": map[string]any{"name": cfg.Name}}},
	}}}}}
	changeOther := func(r *v.Run) {
		rec, err := db.Get(ctx, store.Targets, other.ID())
		if err != nil {
			t.Fatal(err)
		}
		if _, err = db.Update(ctx, store.Targets, rec, v.TargetState{Run: r}); err != nil {
			t.Fatal(err)
		}
	}
	changeOther(&run)
	compact()
	now = now.Add(time.Hour)
	compact()
	checkRow(t, db, store.Bindings, row, true)
	changeOther(nil)
	compact()
	checkRow(t, db, store.Bindings, row, true)
	now = now.Add(time.Hour)
	compact()
	checkRow(t, db, store.Bindings, row, false)
	if fmt.Sprint(d.retired) != "[Service/removed ConfigMap/orders-v1]" {
		t.Fatal(d.retired)
	}
}

func TestRawRunAndRevisionHeldByRequestAndUnfinishedWork(t *testing.T) {
	ctx, now, db := t.Context(), origin, memory()
	app := autoApp()
	app.Retention = v.Retention{HistoryDays: 1, KeepRuns: 1}
	fixtureRecord(t, db, store.Applications, applicationName(target), app, nil)
	fixtureRecord(t, db, store.Targets, target.ID(), target, v.TargetState{})
	for i, id := range []string{"open", "retained", "recent", "unreferenced"} {
		ended := now.AddDate(0, 0, -10-i)
		if id == "recent" {
			ended = now
		}
		r := v.Run{ID: id, Target: target, Subject: "agent", State: v.Completed, Created: ended.Add(-time.Hour), EndedAt: &ended}
		if id == "open" {
			r.State, r.EndedAt = v.Running, nil
		}
		fixtureRecord(t, db, store.Runs, id, v.RunRef{ID: id, Target: target, Subject: "agent"}, r)
	}
	fixtureRecord(t, db, store.Requests, "retained-key", v.Request{Target: target, RunID: "retained"}, v.RequestState{State: "Applied"})
	e := New(db, allow{}, nil)
	e.Clock = func() time.Time { return now }
	if err := e.Compact(ctx); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"open", "retained", "recent"} {
		checkRow(t, db, store.Runs, id, true)
	}
	checkRow(t, db, store.Runs, "unreferenced", false)
}
