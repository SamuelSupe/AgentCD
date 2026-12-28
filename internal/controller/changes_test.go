package controller

import (
	"context"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/policy"
)

func TestRunContextDeltaAfterRestart(t *testing.T) {
	ctx := t.Context()
	now := origin
	db, d := memory(), &driver{}
	e := testEngine(t, db, d, &now)
	rid := seedPlan(t, e, key(now, "release"), target, v.Plan{Steps: []v.Step{{ID: "done", Action: v.Action{Type: "observe", Name: "orders"}}, {ID: "review", Action: v.Action{Type: "decision"}}}}).RunID
	ticks(t, e, 4)
	snap, err := e.Context(ctx, "agent", rid, "summary")
	if err != nil || snap["runState"] != v.WaitingDecision {
		t.Fatal(snap, err)
	}
	acts := snap["actions"].([]invocation)
	if !slices.ContainsFunc(acts, func(x invocation) bool {
		return x.Tool == "run_decide" && x.Arguments["stepId"] == "review" && x.Arguments["iteration"] == 1
	}) {
		t.Fatal(acts)
	}
	other, err := e.Context(ctx, "backup", rid, "summary")
	if err != nil || slices.ContainsFunc(other["actions"].([]invocation), func(x invocation) bool { return x.Tool == "run_decide" }) {
		t.Fatal(other, err)
	}
	token := snap["cursor"].(string)
	no, err := e.Changes(ctx, "agent", rid, token, 10*time.Millisecond)
	if err != nil || no.Changed || !no.TimedOut || len(no.Events) != 0 {
		t.Fatal(no, err)
	}
	decision := v.Command{Kind: "decide", Input: v.Input{RunID: rid, BaseRevision: 1, Epoch: 1, StepID: "review", Iteration: 1, Decision: "continue", Reason: "smoke passed", EvidenceRefs: []string{"check-42"}}}
	applyCommand(t, e, key(now, "answer"), decision)
	ticks(t, e, 2)
	e = testEngine(t, db, d, &now)
	delta, err := e.Changes(ctx, "backup", rid, token, 0)
	if err != nil || !delta.Finished || !delta.Changed || len(delta.Attempts) != 1 || len(delta.Events) != 1 {
		t.Fatal(delta, err)
	}
	f := delta.Attempts[0]
	if f.Step != "review" || f.DecidedBy != "agent" || f.Reason != "smoke passed" || !slices.Equal(f.EvidenceRefs, []string{"check-42"}) {
		t.Fatal(f)
	}
	_, err = e.Changes(ctx, "agent", rid, "other.1.false", 0)
	checkError(t, err, "INVALID_CURSOR")
	_, err = e.Context(ctx, "unknown", rid, "summary")
	checkError(t, err, "FORBIDDEN")
	applyCommand(t, e, key(now, "next"), once(v.Action{Type: "decision"}))
	retired, err := e.Changes(ctx, "agent", rid, delta.Cursor, time.Second)
	if err != nil || !retired.Changed || !retired.Archived || len(retired.Attempts) != 0 {
		t.Fatal(retired, err)
	}
}

type revocableRead struct {
	allow
	denied  atomic.Bool
	checked chan struct{}
}

func (a *revocableRead) Check(ctx context.Context, who string, t v.Target, action v.Action) (policy.Grant, error) {
	if action.Type == "read" && who == "backup" {
		if a.denied.Load() {
			return policy.Grant{}, v.Err(403, "FORBIDDEN", "read revoked")
		}
		select {
		case a.checked <- struct{}{}:
		default:
		}
	}
	return a.allow.Check(ctx, who, t, action)
}
func TestWaitRechecksReadAndExpiresMissingHistory(t *testing.T) {
	now := origin
	ctx := t.Context()
	e := testEngine(t, memory(), &driver{}, &now)
	auth := &revocableRead{checked: make(chan struct{}, 1)}
	e.Policy = auth
	sub := applyCommand(t, e, key(now, "start"), once(v.Action{Type: "decision"}))
	ch := make(chan error, 1)
	go func() { _, err := e.Changes(ctx, "backup", sub.RunID, cursor(sub.Run), 5*time.Second); ch <- err }()
	select {
	case <-auth.checked:
	case <-time.After(time.Second):
		t.Fatal("never began waiting")
	}
	auth.denied.Store(true)
	ticks(t, e, 1)
	select {
	case err := <-ch:
		checkError(t, err, "FORBIDDEN")
	case <-time.After(time.Second):
		t.Fatal("wait missed update")
	}
	rec, state, err := e.target(ctx, target, false)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 130; i++ {
		state.Run.Event(now, "agent", "renew", "", "")
		rec, err = e.save(ctx, rec, &state)
		if err != nil {
			t.Fatal(err)
		}
	}
	_, err = e.Changes(ctx, "agent", sub.RunID, cursor(sub.Run), 0)
	checkError(t, err, "CURSOR_EXPIRED")
}

func TestMilestoneWatchCoalescesAndRechecks(t *testing.T) {
	ctx, now := t.Context(), origin
	e := testEngine(t, memory(), &driver{}, &now)
	sub := seedPlan(t, e, key(now, "watch"), target, v.Plan{Steps: []v.Step{
		{ID: "probe", Action: v.Action{Type: "observe", Name: "orders"}},
		{ID: "review", Action: v.Action{Type: "decision"}},
	}})
	tok := cursor(sub.Run)
	ticks(t, e, 4)
	// No event has matched "finished" yet. Even a timeout must preserve
	// everything changed since the original cursor.
	idle, err := e.Watch(ctx, "agent", sub.RunID, tok, 20*time.Millisecond, "finished")
	if err != nil || !idle.TimedOut || !idle.Changed || idle.Reason != "timeout" || len(idle.Attempts) != 2 || idle.State != v.WaitingDecision {
		t.Fatal(idle, err)
	}
	gate, err := e.Watch(ctx, "agent", sub.RunID, idle.Cursor, time.Second, "decision")
	if err != nil || gate.TimedOut || gate.Changed || gate.Reason != "decision" || gate.Outcome == nil || !gate.Outcome.RequiresAction {
		t.Fatal(gate, err)
	}
	auth := &revocableRead{checked: make(chan struct{}, 1)}
	e.Policy = auth
	ch := make(chan error, 1)
	go func() {
		_, err := e.Watch(ctx, "backup", sub.RunID, idle.Cursor, 5*time.Second, "finished")
		ch <- err
	}()
	select {
	case <-auth.checked:
	case <-time.After(time.Second):
		t.Fatal("watch never read the gate")
	}
	auth.denied.Store(true)
	applyCommand(t, e, key(now, "answer"), v.Command{Kind: "decide", Input: v.Input{RunID: sub.RunID, BaseRevision: 1, Epoch: 1, StepID: "review", Iteration: 1, Decision: "continue"}})
	ticks(t, e, 2)
	select {
	case err := <-ch:
		checkError(t, err, "FORBIDDEN")
	case <-time.After(time.Second):
		t.Fatal("watch failed to reauthorize after commit")
	}
	done, err := e.Watch(ctx, "agent", sub.RunID, idle.Cursor, time.Second, "intervention")
	if err != nil || done.Reason != "finished" || done.TimedOut || !done.Finished || len(done.Attempts) != 1 || done.Attempts[0].Step != "review" || len(e.watchers) != 0 {
		t.Fatal(done, err)
	}
}
