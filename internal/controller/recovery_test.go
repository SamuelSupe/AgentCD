package controller

import (
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/executor"
	"agentcd/internal/store"
)

var interrupted = errors.New("simulated interruption after successful persistent write")
var boundaries = []string{"request", "revision", "target", "archive", "receipt", "dispatch", "effect"}

// interruptDB drops the reply after the real storage method returns. Tests
// discard the controller immediately, preserving only the durable records.
type interruptDB struct {
	store.Store
	stage   string
	stopped atomic.Bool
}

func (db *interruptDB) cut(name string) error {
	if db.stage == name && db.stopped.CompareAndSwap(false, true) {
		return interrupted
	}
	return nil
}
func (db *interruptDB) Create(ctx context.Context, kind, name string, value any) (store.Record, error) {
	row, err := db.Store.Create(ctx, kind, name, value)
	if err == nil {
		if kind == store.Requests {
			err = db.cut("request")
		}
		if kind == store.Revisions {
			err = db.cut("revision")
		}
	}
	return row, err
}
func (db *interruptDB) Update(ctx context.Context, kind string, row store.Record, value any) (store.Record, error) {
	if kind == store.Targets && db.stage == "clear-receipt" && value.(v.TargetState).Pending == nil && db.stopped.CompareAndSwap(false, true) {
		return store.Record{}, store.Conflict
	}
	out, err := db.Store.Update(ctx, kind, row, value)
	if err != nil {
		return out, err
	}
	switch kind {
	case store.Targets:
		state := value.(v.TargetState)
		if state.Pending != nil {
			err = db.cut("target")
		}
		if state.Run != nil && len(state.Run.Steps) > 0 && state.Run.Steps[0].Sent {
			err = db.cut("dispatch")
		}
	case store.Runs:
		err = db.cut("archive")
	case store.Requests:
		err = db.cut("receipt")
	}
	return out, err
}

type interruptDriver struct {
	executor.Driver
	db     *interruptDB
	cancel context.CancelFunc
}

type interruptedWork struct {
	*executor.Kubernetes
	action string
	cut    bool
}

func (d *interruptedWork) Execute(ctx context.Context, task *executor.Task, recovering bool) {
	if !recovering && task.Action.Type == d.action {
		d.cut = true
		return // Sent persisted, but the leader went away before the first write.
	}
	d.Kubernetes.Execute(ctx, task, recovering)
}

func restartAtDispatch(t *testing.T, e *Engine, action string) *Engine {
	t.Helper()
	d := &interruptedWork{Kubernetes: e.Driver.(*executor.Kubernetes), action: action}
	e.Driver = d
	for i := 0; i < 8 && !d.cut; i++ {
		ticks(t, e, 1)
	}
	if !d.cut {
		t.Fatalf("did not reach %s dispatch", action)
	}
	next := New(e.DB, e.Policy, d.Kubernetes)
	next.Clock, next.Human, next.BundleFetcher = e.Clock, e.Human, e.BundleFetcher
	if err := next.Recover(t.Context()); err != nil {
		t.Fatal(err)
	}
	next.Ready.Store(true)
	return next
}

func (d *interruptDriver) Execute(ctx context.Context, task *executor.Task, recovering bool) {
	d.Driver.Execute(ctx, task, recovering)
	if d.db.cut("effect") != nil {
		d.cancel()
	}
}

func exerciseBoundary(t *testing.T, db store.Store, d executor.Driver, stage string, cmd v.Command, now time.Time) v.Response {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	faults := &interruptDB{Store: db, stage: stage}
	cut := &interruptDriver{Driver: d, db: faults, cancel: cancel}
	e := testEngine(t, faults, cut, &now)
	id := key(now, "lost-"+stage)
	_, err := e.Submit(ctx, "agent", id, cmd)
	if slices.Contains([]string{"dispatch", "effect"}, stage) {
		if err != nil {
			t.Fatal(err)
		}
		e.Tick(ctx)
		e.workers.Wait()
	} else if !errors.Is(err, interrupted) {
		t.Fatalf("expected interruption after %s, got %v", stage, err)
	}
	if !faults.stopped.Load() {
		t.Fatal("interruption point was not exercised")
	}
	cancel()
	// Recovery must not depend on the caller resending its command.
	recovered := testEngine(t, db, d, &now)
	ticks(t, recovered, 4)
	found, err := recovered.Request(t.Context(), "agent", id)
	if err != nil {
		t.Fatal(err)
	}
	if len(found.Run.Steps) != 1 {
		t.Fatalf("unexpected operation count: %d", len(found.Run.Steps))
	}
	after := applyCommand(t, recovered, id, cmd)
	if !after.Replayed || found.RunID != after.RunID || found.Run.Steps[0].ID != after.Run.Steps[0].ID {
		t.Fatal("lost stable request, run, or operation identifier")
	}
	return after
}
func TestInterruptedCommits(t *testing.T) {
	for _, stage := range boundaries {
		t.Run(stage, func(t *testing.T) {
			db, d := memory(), &driver{unknown: stage == "dispatch"}
			out := exerciseBoundary(t, db, d, stage, once(v.Action{Type: "restart", Name: "orders"}), origin)
			if stage == "dispatch" {
				if d.dispatches != 0 || out.Run.Steps[0].State != v.Unknown || out.RunState != v.Paused {
					t.Fatal("unproven dispatch must be blocked")
				}
			} else if out.RunState != v.Completed || d.dispatches != 1 {
				t.Fatalf("state %s, dispatches %d", out.RunState, d.dispatches)
			}
			for _, kind := range []string{store.Runs, store.Revisions, store.Requests} {
				rows, _ := db.List(t.Context(), kind)
				if len(rows) != 1 {
					t.Fatalf("unexpected %s count %d", kind, len(rows))
				}
			}
		})
	}
}

func TestPendingJobCannotChangeTemplateAfterAdmission(t *testing.T) {
	now := origin
	db, d := memory(), &driver{}
	e := testEngine(t, db, d, &now)
	e.Policy = testJobs("echo first")
	cmd := once(v.Action{Type: "job", Template: "verify"})
	id := key(now, "check")
	out := applyCommand(t, e, id, cmd)
	e.Policy = testJobs("echo changed")
	ticks(t, e, 3)
	replay := applyCommand(t, e, id, cmd)
	if !replay.Replayed || replay.RunID != out.RunID || d.dispatches != 0 || replay.Run.Steps[0].Code != "TEMPLATE_CHANGED" || replay.Run.Steps[0].Sent {
		t.Fatal("queued job changed before dispatch", replay.Run)
	}
}
