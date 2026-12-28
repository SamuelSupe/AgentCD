package controller

import (
	"context"
	"errors"
	"testing"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/executor"
	"agentcd/internal/store"
)

func TestReceiptDoesNotAdvanceRunCursor(t *testing.T) {
	ctx := t.Context()
	now := origin
	db := memory()
	e := testEngine(t, db, &driver{}, &now)
	response := applyCommand(t, e, key(now, "observation"), once(v.Action{Type: "observe", Name: "orders"}))
	ticks(t, e, 1)
	row, state, err := e.target(ctx, target, false)
	if err != nil {
		t.Fatal(err)
	}
	// A freshly constructed operation uses a native integer. Decoding the
	// persisted JSON result into map[string]any yields a float64.
	state.Run.Steps[0].Result["replicas"] = int64(3)
	state.Pending = &v.Receipt{Name: v.RequestName("agent", response.RequestID), Result: v.RequestState{State: "Applied", Revision: 1}}
	row, err = e.save(ctx, row, &state)
	if err != nil {
		t.Fatal(err)
	}
	token := cursor(state.Run)
	wake, release := e.watch(state.Run.ID)
	defer release()
	if _, err = e.project(ctx, row, &state); err != nil {
		t.Fatal(err)
	}
	projection, err := db.Get(ctx, store.Runs, state.Run.ID)
	if err != nil {
		t.Fatal(err)
	}
	var projected v.Run
	if err = projection.Decode(nil, &projected); err != nil {
		t.Fatal(err)
	}
	_, committed, err := e.target(ctx, target, false)
	if err != nil {
		t.Fatal(err)
	}
	if committed.Pending != nil || cursor(&projected) != token || cursor(committed.Run) != token {
		t.Fatalf("commit=%s projection=%s after receipt=%s pending=%v", token, cursor(&projected), cursor(committed.Run), committed.Pending)
	}
	select {
	case <-wake:
		t.Fatal("receipt-only write woke a run waiter")
	default:
	}
}

// Each wake should run only the signalled app. A timer sweep must still be
// able to expire an unrelated waiting decision without any incoming traffic.
func TestWakeCoalescesTargetsAndKeepsDeadlines(t *testing.T) {
	ctx, now := t.Context(), origin
	meter := &countedStore{Store: memory()}
	e := testEngine(t, meter, &driver{}, &now)
	other := v.Target{Namespace: "shop", App: "shipping"}
	start := func(app v.Target) string {
		cmd := once(v.Action{Type: "decision"})
		cmd.Input.Target = &app
		cmd.Input.Timeout = 5
		return applyCommand(t, e, key(now, app.App), cmd).RunID
	}
	first, second := start(target), start(other)
	e.reconcile(ctx, false)
	for _, id := range []string{first, second} {
		run, err := e.readRun(ctx, id)
		if err != nil || run.State != v.WaitingDecision {
			t.Fatalf("run %s was not woken: %v, %v", id, run, err)
		}
	}
	meter.gets, meter.writes = 0, 0
	e.queueTarget(target.ID())
	e.queueTarget(target.ID())
	e.reconcile(ctx, false)
	if meter.gets != 1 || meter.writes != 0 {
		t.Fatalf("one idle wake: %d reads, %d writes", meter.gets, meter.writes)
	}
	now = now.Add(5 * time.Second)
	e.Tick(ctx)
	for _, id := range []string{first, second} {
		run, err := e.readRun(ctx, id)
		if err != nil || !run.Finished() || run.Steps[0].Code != "TIMEOUT" {
			t.Fatalf("run %s missed its deadline: %v %v", id, run, err)
		}
	}
}

func TestIdleTargetRecoversAuxiliaryReceipt(t *testing.T) {
	for _, stage := range []string{"receipt", "clear-receipt"} {
		t.Run(stage, func(t *testing.T) {
			e, _, _ := patrolFixture(t, "approval")
			exerciseIdleReceipt(t, e, target, stage)
			view, err := e.Inspect(t.Context(), "agent", target)
			if err != nil || view.Status != "Drifted" || !view.Allowed {
				t.Fatalf("patrol did not resume: status=%q blocked=%q err=%v", view.Status, view.Blocked, err)
			}
		})
	}
}

func exerciseIdleReceipt(t *testing.T, e *Engine, app v.Target, stage string) {
	t.Helper()
	ctx := t.Context()
	db := &interruptDB{Store: e.DB, stage: stage}
	e.DB = db
	id := key(e.now(), "subscribe")
	cmd := v.Command{Kind: "subscribe", Input: v.Input{Target: &app, Subscription: "deployments"}}
	if _, err := e.Submit(ctx, "agent", id, cmd); err == nil || !db.stopped.Load() {
		t.Fatalf("storage fault missed: %v", err)
	}
	// A subscription has no active workflow to drive projection.
	ticks(t, e, 3)
	out := applyCommand(t, e, id, cmd)
	_, s, err := e.target(ctx, app, false)
	if err != nil || !out.Replayed || out.CommandState != "Applied" || s.Pending != nil || len(s.Feed.Subscriptions) != 1 {
		t.Fatalf("replay=%v state=%s subscriptions=%d pending=%v err=%v", out.Replayed, out.CommandState, len(s.Feed.Subscriptions), s.Pending != nil, err)
	}
}

func TestLostCommitReplyResumesWithoutRestart(t *testing.T) {
	for _, stage := range []string{"request", "revision", "target", "archive", "receipt"} {
		t.Run(stage, func(t *testing.T) {
			now := origin
			db, d := &interruptDB{Store: memory(), stage: stage}, &driver{}
			e := testEngine(t, db, d, &now)
			id := key(now, stage)
			if _, err := e.Submit(t.Context(), "agent", id, once(v.Action{Type: "observe", Name: "orders"})); !errors.Is(err, interrupted) {
				t.Fatal(err)
			}
			ticks(t, e, 4)
			out, err := e.Request(t.Context(), "agent", id)
			if err != nil || out.CommandState != "Applied" || out.RunState != v.Completed || d.dispatches != 1 {
				t.Fatalf("state=%q result=%q dispatches=%d err=%v", out.CommandState, out.RunState, d.dispatches, err)
			}
			_, st, err := e.target(t.Context(), target, false)
			if err != nil || st.Pending != nil {
				t.Fatal("unrepaired receipt", st.Pending, err)
			}
		})
	}
}

// An executor can leave a dispatch inconclusive. Reattaching immediately on
// every worker exit would create an unbounded retry loop between timer ticks.
type deferredResult struct {
	driver
	calls int
}

func (d *deferredResult) Execute(_ context.Context, task *executor.Task, recovering bool) {
	d.calls++
	if recovering {
		executor.Succeed(&task.Op, map[string]any{"verified": true})
	}
}

func TestUnconfirmedDispatchWaitsForSweep(t *testing.T) {
	now, d := origin, &deferredResult{}
	e := testEngine(t, memory(), d, &now)
	out := applyCommand(t, e, key(now, "once"), once(v.Action{Type: "observe", Name: "orders"}))
	for range 3 {
		e.reconcile(t.Context(), false)
		e.workers.Wait()
	}
	if d.calls != 1 {
		t.Fatalf("dispatched %d times without a timer", d.calls)
	}
	ticks(t, e, 1)
	e.reconcile(t.Context(), false)
	e.workers.Wait()
	done, err := e.Run(t.Context(), "agent", out.RunID)
	if err != nil || done.RunState != v.Completed || d.calls != 2 || len(done.Run.Steps) != 1 {
		t.Fatalf("result=%s calls=%d err=%v", done.RunState, d.calls, err)
	}
}

type gateBatch struct {
	*countedStore
	versionRead func()
}

func (b *gateBatch) TargetVersions(ctx context.Context, names []string) (store.TargetIndex, error) {
	out := map[string]store.Record{}
	for _, name := range names {
		row, err := b.Store.Get(ctx, store.Targets, name)
		if errors.Is(err, store.NotFound) {
			continue
		}
		if err != nil {
			return store.TargetIndex{}, err
		}
		out[name] = row
	}
	if b.versionRead != nil {
		b.versionRead()
	}
	return store.TargetIndex{Versions: out, Complete: true}, nil
}

func TestBatchDoesNotMaskGateDecisionOrDeadline(t *testing.T) {
	now := origin
	meter := &gateBatch{countedStore: &countedStore{Store: memory()}}
	e := testEngine(t, meter, &driver{}, &now)
	var first string
	for i := range 20 {
		app := v.Target{Namespace: "shop", App: "app-" + string(rune('a'+i))}
		cmd := once(v.Action{Type: "decision"})
		cmd.Input.Target = &app
		cmd.Input.Timeout = 8
		id := applyCommand(t, e, key(now, app.App), cmd).RunID
		if i == 0 {
			first = id
		}
	}
	e.Tick(t.Context())
	meter.gets = 0
	meter.versionRead = func() {}
	e.Tick(t.Context())
	if meter.gets != 0 {
		t.Fatalf("unchanged batch needed %d full reads", meter.gets)
	}
	meter.versionRead = func() {
		data, err := e.Run(t.Context(), "agent", first)
		if err != nil {
			t.Fatal(err)
		}
		a := data.Run.Steps[0]
		applyCommand(t, e, key(now, "mid-list"), v.Command{Kind: "decide", Input: v.Input{RunID: first, BaseRevision: data.Revision, Epoch: data.Epoch, StepID: a.StepID, Iteration: 1, Decision: "continue"}})
		now = now.Add(8 * time.Second)
	}
	e.Tick(t.Context())
	rows, err := meter.List(t.Context(), store.Runs)
	if err != nil || len(rows) != 20 {
		t.Fatal(len(rows), err)
	}
	for _, item := range rows {
		var run v.Run
		if err := item.Decode(nil, &run); err != nil {
			t.Fatal(err)
		}
		if !run.Finished() || (run.ID == first && run.State != v.Completed) || (run.ID != first && run.Steps[0].Code != "TIMEOUT") {
			t.Fatalf("stale scheduling for %s: %+v", run.ID, run.Steps)
		}
	}
}
