package controller

import (
	"context"
	"errors"
	"testing"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/store"
)

// Interleave a sweep with a request POST before the record becomes visible.
type reconcileBeforeCreate struct {
	store.Store
	sweep func(context.Context)
}

func (db *reconcileBeforeCreate) Create(ctx context.Context, kind, name string, spec any) (store.Record, error) {
	if kind == store.Requests {
		db.sweep(ctx)
	}
	return db.Store.Create(ctx, kind, name, spec)
}

func TestRequestLostCreateReplyAfterEarlySweep(t *testing.T) {
	ctx, now, d := t.Context(), origin, &driver{}
	db := &reconcileBeforeCreate{Store: &interruptDB{Store: memory(), stage: "request"}}
	e := testEngine(t, db, d, &now)
	db.sweep = e.Tick
	id := key(now, "lost-create")
	if _, err := e.Submit(ctx, "agent", id, once(v.Action{Type: "observe", Name: "orders"})); !errors.Is(err, interrupted) {
		t.Fatalf("expected a lost create reply, got %v", err)
	}
	// No client lookup or leader restart should be needed to resume.
	ticks(t, e, 4)
	out, err := e.Request(ctx, "agent", id)
	if err != nil || out.CommandState != "Applied" || out.RunState != v.Completed || d.dispatches != 1 {
		t.Fatalf("command=%q run=%q dispatches=%d err=%v", out.CommandState, out.RunState, d.dispatches, err)
	}
}

func TestRequestStalePendingSnapshotAfterCompletion(t *testing.T) {
	ctx, now, d := t.Context(), origin, &driver{}
	db := &interruptDB{Store: memory(), stage: "request"}
	e := testEngine(t, db, d, &now)
	id := key(now, "stale-pending")
	cmd := once(v.Action{Type: "image", Name: "orders", Image: "example/orders:2"})
	if _, err := e.Submit(ctx, "agent", id, cmd); !errors.Is(err, interrupted) {
		t.Fatal(err)
	}
	// A reconciler can read this snapshot before waiting for the target
	// lock. Let another pass finish the entire operation before it resumes.
	stale, err := db.Get(ctx, store.Requests, v.RequestName("agent", id))
	if err != nil {
		t.Fatal(err)
	}
	ticks(t, e, 4)
	first, err := e.Request(ctx, "agent", id)
	if err != nil || first.RunState != v.Completed || d.dispatches != 1 {
		t.Fatalf("initial run=%q dispatches=%d err=%v", first.RunState, d.dispatches, err)
	}
	_, processErr := e.process(ctx, stale, true)
	ticks(t, e, 4)
	replay, err := e.Submit(ctx, "agent", id, cmd)
	if processErr != nil || err != nil || !replay.Replayed || replay.RunID != first.RunID || replay.RunState != v.Completed || d.dispatches != 1 {
		t.Fatalf("reconcile=%v replay=%v run=%q state=%q dispatches=%d err=%v", processErr, replay.Replayed, replay.RunID, replay.RunState, d.dispatches, err)
	}
}
