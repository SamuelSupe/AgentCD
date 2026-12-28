package controller

import (
	"context"
	"errors"
	"testing"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/policy"
	"agentcd/internal/store"
)

// Emulate a client that read the run reference just before another agent
// completed that run and started the next one.
type oldRunRead struct {
	store.Store
	first store.Record
}

func (s *oldRunRead) Get(ctx context.Context, kind, name string) (store.Record, error) {
	if kind == store.Runs && name == s.first.Name {
		row := s.first
		s.first = store.Record{}
		return row, nil
	}
	return s.Store.Get(ctx, kind, name)
}

func TestConcurrentArchiveUsesFinalProjection(t *testing.T) {
	now, db := origin, memory()
	e := testEngine(t, db, &driver{}, &now)
	sub := applyCommand(t, e, key(now, "read"), once(v.Action{Type: "observe", Name: "orders"}))
	row, err := db.Get(t.Context(), store.Runs, sub.RunID)
	if err != nil {
		t.Fatal(err)
	}
	ticks(t, e, 2)
	final, err := e.Run(t.Context(), "agent", sub.RunID)
	if err != nil || !final.Run.Finished() {
		t.Fatal(err, final.RunState)
	}
	applyCommand(t, e, key(now, "after"), once(v.Action{Type: "decision"}))
	e = New(&oldRunRead{Store: db, first: row}, allow{}, &driver{})
	archived, err := e.Run(t.Context(), "agent", sub.RunID)
	if err != nil || !archived.Run.Archived || !archived.Run.Finished() || archived.Run.Sequence != final.Run.Sequence {
		t.Fatalf("want archived sequence %d, got state=%q run=%v err=%v", final.Run.Sequence, archived.RunState, archived.Run, err)
	}
	e = New(&oldRunRead{Store: db, first: row}, allow{}, &driver{})
	delta, err := e.Changes(t.Context(), "agent", sub.RunID, cursor(sub.Run), 0)
	if err != nil || !delta.Finished || !delta.Archived || len(delta.Attempts) != 1 || delta.Cursor != cursor(archived.Run) {
		t.Fatalf("wrong archive delta: %+v err=%v", delta, err)
	}
}

func TestArchivedPromotionOffersOnlyCurrentIdleRollback(t *testing.T) {
	for _, tc := range []struct {
		name       string
		stable     string
		busy, want bool
	}{
		{"after independent check", "promoted", false, true},
		{"newer promotion", "newer", false, false},
		{"active run", "promoted", true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			now, db := origin, memory()
			e := testEngine(t, db, &driver{}, &now)
			source := v.Run{ID: "promoted", Target: target, State: v.Completed, EndedAt: &now,
				Release: &v.ReleaseRecord{PromotedAt: &now, Result: "Promoted", Stable: &v.VersionRef{RunID: "previous"}}}
			fixtureRecord(t, db, store.Runs, source.ID, v.RunRef{ID: source.ID, Target: target}, source)
			head := &v.Run{ID: "check", Target: target, State: v.Running}
			if !tc.busy {
				head.State, head.EndedAt = v.Completed, &now
			}
			fixtureRecord(t, db, store.Targets, target.ID(), target, v.TargetState{Run: head, Application: &v.ApplicationState{Stable: &v.VersionRef{RunID: tc.stable}}})
			snap, err := e.Context(t.Context(), "agent", source.ID, "summary")
			if err != nil {
				t.Fatal(err)
			}
			actions := snap["actions"].([]invocation)
			if !tc.want && len(actions) == 0 {
				return
			}
			if !tc.want || len(actions) != 1 || actions[0].Tool != "release_rollback" || actions[0].Arguments["sourceRunId"] != source.ID || actions[0].Arguments["target"] != target {
				t.Fatalf("want rollback=%v, got %v", tc.want, actions)
			}
		})
	}
}

type unavailableHistory struct{ store.Store }

func (s unavailableHistory) Get(ctx context.Context, kind, name string) (store.Record, error) {
	if kind == store.Runs && name == "older" {
		return store.Record{}, interrupted
	}
	return s.Store.Get(ctx, kind, name)
}

func TestReleaseHistoryBoundaries(t *testing.T) {
	now, db := origin, memory()
	e := testEngine(t, db, &driver{}, &now)
	fixtureRecord(t, db, store.Applications, applicationName(target), managedApp(), nil)
	head := &v.Run{ID: "current", Target: target, Release: &v.ReleaseRecord{Parent: "older", Result: "InProgress"}}
	fixtureRecord(t, db, store.Targets, target.ID(), target, v.TargetState{Run: head, Application: &v.ApplicationState{LastRelease: head.ID}})
	ctx := t.Context()
	first, err := e.ReleaseHistory(ctx, "agent", target, "", 1)
	if err != nil || first["next"] != head.ID {
		t.Fatal(first, err)
	}
	_, err = e.ReleaseHistory(ctx, "agent", target, head.ID, 1)
	checkError(t, err, "HISTORY_INCOMPLETE")
	e.DB = unavailableHistory{db}
	for _, cursor := range []string{head.ID, "older"} {
		if _, err = e.ReleaseHistory(ctx, "agent", target, cursor, 1); !errors.Is(err, interrupted) {
			t.Fatalf("backend failure became a cursor error: %v", err)
		}
	}
	e.DB = db
	other := v.Target{Namespace: "shop", App: "shipping"}
	fixtureRecord(t, db, store.Runs, "foreign", v.RunRef{ID: "foreign", Target: other}, v.Run{ID: "foreign", Target: other, Release: &v.ReleaseRecord{}, EndedAt: &now})
	_, err = e.ReleaseHistory(ctx, "agent", target, "foreign", 2)
	checkError(t, err, "INVALID_PAGE")
	older := v.Run{ID: "older", Target: target, Release: &v.ReleaseRecord{Result: "InProgress"}}
	fixtureRecord(t, db, store.Runs, older.ID, v.RunRef{ID: older.ID, Target: target}, older)
	// An unfinished archive must not appear alongside the active release.
	_, err = e.ReleaseHistory(ctx, "agent", target, "", 2)
	checkError(t, err, "HISTORY_INCOMPLETE")
	row, err := db.Get(ctx, store.Runs, older.ID)
	if err != nil {
		t.Fatal(err)
	}
	older.Release.Parent, older.EndedAt = head.ID, &now
	if _, err = db.Update(ctx, store.Runs, row, older); err != nil {
		t.Fatal(err)
	}
	_, err = e.ReleaseHistory(ctx, "agent", target, "", 2)
	checkError(t, err, "HISTORY_INCOMPLETE")
}

func TestWarmRunReadsRecheckTargetAndPolicy(t *testing.T) {
	ctx, db := t.Context(), memory()
	rule := v.Rule{Subjects: []string{"agent"}, Namespaces: []string{target.Namespace}, Apps: []string{target.App}, Actions: []string{"read"}}
	fixtureRecord(t, db, store.Policies, "team", v.Policy{Rules: []v.Rule{rule}}, nil)
	r := &v.Run{ID: "run-poll", Target: target, Subject: "agent", State: v.Running, Sequence: 3, Revision: 1}
	fixtureRecord(t, db, store.Runs, r.ID, v.RunRef{ID: r.ID, Target: target, Subject: r.Subject}, r)
	fixtureRecord(t, db, store.Targets, target.ID(), target, v.TargetState{Run: r})
	meter := &countedStore{Store: db}
	e := New(meter, policy.Engine{DB: meter}, &driver{})
	start, err := e.Changes(ctx, "agent", r.ID, "", 0)
	if err != nil || start.Cursor != cursor(r) {
		t.Fatal(start, err)
	}
	// The canonical record advances, while the projection still has sequence 3.
	row, err := db.Get(ctx, store.Targets, target.ID())
	if err != nil {
		t.Fatal(err)
	}
	r.State, r.Sequence = v.Completed, 4
	r.EndedAt = &origin
	if _, err = db.Update(ctx, store.Targets, row, v.TargetState{Run: r}); err != nil {
		t.Fatal(err)
	}
	meter.gets, meter.lists = 0, 0
	next, err := e.Changes(ctx, "agent", r.ID, start.Cursor, 0)
	if err != nil || !next.Finished || !next.Changed || next.Cursor != cursor(r) || meter.gets != 1 || meter.lists != 1 {
		t.Fatalf("warm read: %+v gets=%d lists=%d err=%v", next, meter.gets, meter.lists, err)
	}
	grant, err := db.Get(ctx, store.Policies, "team")
	if err != nil {
		t.Fatal(err)
	}
	if err = db.Delete(ctx, store.Policies, grant); err != nil {
		t.Fatal(err)
	}
	_, err = e.Changes(ctx, "agent", r.ID, next.Cursor, 0)
	checkError(t, err, "FORBIDDEN")
	_, err = e.Context(ctx, "agent", r.ID, "summary")
	checkError(t, err, "FORBIDDEN")
}
