package controller

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/executor"
	"agentcd/internal/store"
)

// A pre-existing Service can have a large selector even though a workflow only
// supplies a short track name. Model dispatch and inverse snapshots at CR size.
type largeChanges struct {
	driver
	writes, undos int
}

func (d *largeChanges) Prepare(_ context.Context, task *executor.Task) error {
	if task.Undo != nil {
		task.Op.Change = &v.Change{Resource: task.Undo.Resource, UID: "service", Marker: task.Op.ID,
			Before: task.Undo.After, After: task.Undo.Before}
		return nil
	}
	fields := v.Patch{"selector": strings.Repeat("a", 7500)}
	task.Op.Change = &v.Change{Resource: task.Action.Resource(), UID: "service", Marker: task.Op.ID, Before: fields, After: fields}
	return nil
}

func (d *largeChanges) Execute(_ context.Context, task *executor.Task, _ bool) {
	if task.Undo != nil {
		d.undos++
	} else {
		d.writes++
	}
	executor.Succeed(&task.Op, map[string]any{"uid": "service"})
}

func TestLargeSnapshotsPreserveRollbackCapacity(t *testing.T) {
	now := origin
	d := &largeChanges{}
	e := testEngine(t, memory(), d, &now)
	plan := v.Plan{}
	for i := range v.MaxSteps {
		plan.Steps = append(plan.Steps, v.Step{ID: fmt.Sprintf("change%d", i), OnFailure: "rollback",
			Action: v.Action{Type: "service", Name: "orders", Port: 8080, Track: "stable"}})
	}
	out := seedPlan(t, e, key(now, "large"), target, plan)
	for range 110 {
		ticks(t, e, 1)
		if len(e.active) == 0 {
			break
		}
	}
	end, err := e.readRun(t.Context(), out.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if d.writes == 0 || d.writes >= len(plan.Steps) || d.undos != d.writes || end.State != v.Completed || end.Restore == nil || end.Restore.State != v.Completed {
		t.Fatalf("writes=%d inverses=%d state=%s rollback=%+v", d.writes, d.undos, end.State, end.Restore)
	}
	failed := end.Steps[d.writes]
	if failed.Sent || failed.Code != "STATE_LIMIT" || failed.Change != nil {
		t.Fatalf("expected rejection before side effect, got %s (dispatched=%t)", failed.Code, failed.Sent)
	}
}

type pagedStore struct {
	*memDB
	pages int
}

func (db *pagedStore) List(ctx context.Context, kind string) ([]store.Record, error) {
	if kind == store.Requests || kind == store.Runs || kind == store.Targets {
		return nil, errors.New("full scan materialized all release records")
	}
	return db.memDB.List(ctx, kind)
}
func (db *pagedStore) Walk(ctx context.Context, kind string, visit func(store.Record) error) error {
	rows, err := db.memDB.List(ctx, kind)
	if err != nil {
		return err
	}
	slices.SortFunc(rows, func(a, b store.Record) int { return strings.Compare(b.Name, a.Name) })
	for i, row := range rows {
		if i%13 == 0 {
			db.pages++
		}
		if err = visit(row); err != nil {
			return err
		}
	}
	return nil
}

func TestStartupSweepAndPagesDoNotRetainFullHistory(t *testing.T) {
	now := origin
	db := &pagedStore{memDB: memory()}
	seed := testEngine(t, db.memDB, &driver{}, &now)
	var expected []string
	for i := 0; i < 39; i++ {
		r := applyCommand(t, seed, key(now, fmt.Sprintf("history-%d", i)), once(v.Action{Type: "observe", Name: "orders"}))
		ticks(t, seed, 3)
		expected = append(expected, r.RunID)
	}
	active := applyCommand(t, seed, key(now, "held"), once(v.Action{Type: "decision"}))
	ticks(t, seed, 2)
	latest, err := seed.Run(t.Context(), "agent", active.RunID)
	if err != nil {
		t.Fatal(err)
	}
	expected = append(expected, latest.RunID)
	slices.Sort(expected)
	now = now.Add(31 * 24 * time.Hour)
	e := testEngine(t, db, &driver{}, &now)
	if err = e.Collect(t.Context()); err != nil {
		t.Fatal(err)
	}
	held, err := e.List(t.Context(), "agent", store.Requests, "", 10, nil)
	if err != nil || len(held.Items) != 1 || held.Items[0].RunID != active.RunID {
		t.Fatal("sweep lost active command or retained completed ones", err)
	}
	var cursor string
	var seen []string
	for range 10 {
		page, err := e.List(t.Context(), "agent", store.Runs, cursor, 7, &target)
		if err != nil {
			t.Fatal(err)
		}
		for _, row := range page.Items {
			seen = append(seen, row.RunID)
		}
		if page.Next == "" {
			break
		}
		cursor = page.Next
	}
	if !slices.Equal(seen, expected) || db.pages < 3 {
		t.Fatalf("expected all %d records in order across pages, got %d", len(expected), len(seen))
	}
}

// Receipt time and the store's key order disagree. A tied group crosses
// the page boundary, and the most recent rows are outside the caller's scope.
func TestRecentRequestsPageAfterFiltering(t *testing.T) {
	now := origin
	db := &pagedStore{memDB: memory()}
	e := testEngine(t, db, &driver{}, &now)
	e.Policy = scopedInbox{}
	var tied []string
	for i, id := range []string{"first", "second", "third", "fourth", "fifth", "newest", "elsewhere", "private", "other"} {
		req := v.Request{ID: id, Subject: "agent", Target: target, Received: now, ExternalTaskID: "deploy/shop"}
		if i >= 5 {
			req.Received = now.Add(time.Duration(i) * time.Second)
		}
		switch id {
		case "elsewhere":
			req.ExternalTaskID = "unrelated"
		case "private":
			req.Target.App = "private"
		case "other":
			req.Subject = "backup"
		case "newest":
		default:
			tied = append(tied, id)
		}
		fixtureRecord(t, db, store.Requests, v.RequestName(req.Subject, id), req, v.RequestState{State: "Applied"})
	}
	slices.SortFunc(tied, func(a, b string) int { return strings.Compare(v.RequestName("agent", a), v.RequestName("agent", b)) })
	want := append([]string{"newest"}, tied...)
	var after string
	for i := 0; i < len(want); i += 2 {
		page, err := e.ListByTask(t.Context(), "agent", store.Requests, after, 2, nil, "recent", "deploy/shop")
		if err != nil {
			t.Fatal(err)
		}
		if len(page.Items) != 2 || page.Items[0].RequestID != want[i] || page.Items[1].RequestID != want[i+1] || (page.Next == "") != (i+2 == len(want)) {
			t.Fatalf("want requests %v, got %+v", want[i:i+2], page)
		}
		after = page.Next
	}
}

// Large independent actions are valid during a delegated restore, provided
// they leave room for the exact inverse sequence already promised to the run.
func TestDelegatedWorkCannotConsumePendingRestoreSpace(t *testing.T) {
	t.Run("current", func(t *testing.T) { checkDelegatedCapacity(t, false) })
	t.Run("archived", func(t *testing.T) { checkDelegatedCapacity(t, true) })
}

func checkDelegatedCapacity(t *testing.T, archived bool) {
	now := origin
	db, d := memory(), &largeChanges{}
	e := testEngine(t, db, d, &now)
	change := v.Action{Type: "service", Name: "orders", Port: 8080, Track: "stable"}
	plan := v.Plan{}
	for i := range 20 {
		plan.Steps = append(plan.Steps, v.Step{ID: fmt.Sprintf("change%d", i), Action: change})
	}
	plan.Steps = append(plan.Steps, v.Step{ID: "gate", Action: v.Action{Type: "decision"}})
	r := seedPlan(t, e, key(now, "twenty"), target, plan)
	ticks(t, e, 23)
	current := func() v.Response {
		t.Helper()
		out, err := e.Run(t.Context(), "agent", r.RunID)
		if err != nil {
			t.Fatal(err)
		}
		return out
	}
	if d.writes != 20 || current().RunState != v.WaitingDecision {
		t.Fatal("did not reach rollback boundary")
	}
	if archived {
		decision := v.Input{RunID: r.RunID, BaseRevision: r.Revision, Epoch: r.Epoch, Decision: "continue", StepID: "gate", Iteration: 1}
		applyCommand(t, e, key(now, "continue"), v.Command{Kind: "decide", Input: decision})
		ticks(t, e, 2)
		r = applyCommand(t, e, key(now, "archive"), once(v.Action{Type: "rollback", SourceRunID: r.RunID}))
	} else {
		applyCommand(t, e, key(now, "restore"), ctrl(current(), "rollback"))
	}
	ticks(t, e, 1)
	applyCommand(t, e, key(now, "take"), ctrl(current(), "takeover"))
	ticks(t, e, 1)
	held := current()
	if held.Run.Control.Mode != v.Delegated || d.undos != 1 {
		t.Fatal("restore did not pause after one inverse")
	}
	extra := change
	extra.Name = "other"
	rejected := false
	for i := 0; i < 30; i++ {
		op, err := e.Submit(t.Context(), "agent", key(now, fmt.Sprintf("extra-%d", i)), v.Command{Kind: "operation", Input: v.Input{RunID: r.RunID, BaseRevision: held.Revision, Epoch: held.Epoch, Action: &extra}})
		if err != nil {
			checkError(t, err, "STATE_LIMIT")
			rejected = true
			break
		}
		ticks(t, e, 1)
		a := current().Run.Find(op.OperationID)
		if a.Code == "STATE_LIMIT" && !a.Sent {
			rejected = true
			break
		}
		if a.State != v.Succeeded {
			t.Fatalf("unexpected delegated result %s %s", a.State, a.Code)
		}
	}
	held = current()
	back := ctrl(held, "handback")
	back.Input.ResumeAt = &v.Position{StepID: "rollback", Iteration: held.Run.Restore.Cursor + 1}
	applyCommand(t, e, key(now, "return"), back)
	e = testEngine(t, db, d, &now)
	ticks(t, e, 24)
	out := current()
	t.Logf("accepted %d independent writes, protected %d/20 inverses", d.writes-20, d.undos)
	if !rejected || d.writes <= 20 || d.undos != 20 || out.RunState != v.Completed {
		t.Fatalf("after %d manual writes, rejected=%t, restore=%s inverses=%d/20", d.writes-20, rejected, out.RunState, d.undos)
	}
}
