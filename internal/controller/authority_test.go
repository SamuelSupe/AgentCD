package controller

import (
	"context"
	"slices"
	"testing"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/policy"
	"agentcd/internal/workflow"
)

type denyActions map[string]bool

func (p denyActions) Check(ctx context.Context, who string, target v.Target, a v.Action) (policy.Grant, error) {
	if p[a.Type] {
		return policy.Grant{}, v.Err(403, "FORBIDDEN", "revoked %s", a.Type)
	}
	return allow{}.Check(ctx, who, target, a)
}

func TestCorrectionRequiresCurrentAuthority(t *testing.T) {
	now := origin
	d := &driver{}
	e := testEngine(t, memory(), d, &now)
	r := applyCommand(t, e, key(now, "run"), once(v.Action{Type: "decision"}))
	ticks(t, e, 1)
	if _, err := e.Submit(t.Context(), "backup", key(now, "take"), ctrl(r, "takeover")); err != nil {
		t.Fatal(err)
	}
	ticks(t, e, 1)
	held, err := e.Run(t.Context(), "backup", r.RunID)
	if err != nil {
		t.Fatal(err)
	}
	claim := coordinateCommand(held, "claim")
	claim.Input.LeaseSeconds = 5
	held, err = e.Submit(t.Context(), "backup", key(now, "claim"), claim)
	if err != nil {
		t.Fatal(err)
	}
	d.unknown = true
	c := v.Command{Kind: "operation", Input: v.Input{RunID: r.RunID, Epoch: held.Epoch, BaseRevision: held.Revision, Action: &v.Action{Type: "restart", Name: "orders"}}}
	op, err := e.Submit(t.Context(), "backup", key(now, "uncertain"), c)
	if err != nil {
		t.Fatal(err)
	}
	ticks(t, e, 2)
	now = now.Add(6 * time.Second)
	ticks(t, e, 1)
	current, err := e.Run(t.Context(), "backup", r.RunID)
	if err != nil || !slices.Contains(current.Next, "resolve") || slices.Contains(current.Next, "run_coordinate") {
		t.Fatal("lost resolver after claim expiry", err, current.Next)
	}
	seen, err := e.Run(t.Context(), "agent", r.RunID)
	if err != nil || len(seen.Blockers) != 1 {
		t.Fatal("missing unresolved effect", err)
	}
	if slices.Contains(seen.Next, "resolve") {
		t.Error("former holder was offered resolve")
	}
	resolve := ctrl(seen, "resolve")
	resolve.Input.OperationID = op.OperationID
	resolve.Input.Evidence = "ticket://orders-42"
	resolve.Input.Resolution = v.Succeeded
	_, err = e.Submit(t.Context(), "agent", key(now, "stale-evidence"), resolve)
	checkError(t, err, "CONTROL_CHANGED")
	fixed, err := e.Submit(t.Context(), "backup", key(now, "authorized-evidence"), resolve)
	if err != nil {
		t.Fatal(err)
	}
	attempt := fixed.Run.Find(op.OperationID)
	if attempt == nil || attempt.State != v.Succeeded || attempt.Evidence != resolve.Input.Evidence || attempt.Code != "" || attempt.Message != "" {
		t.Fatalf("confirmed operation still reports an unknown result: %+v", attempt)
	}
}

func TestClaimReplacementRecheckedAfterRestart(t *testing.T) {
	for _, mode := range []string{v.Managed, v.Suspended} {
		t.Run(mode, func(t *testing.T) {
			ctx, now, db := t.Context(), origin, memory()
			e := testEngine(t, db, &driver{}, &now)
			r := applyCommand(t, e, key(now, "run"), once(v.Action{Type: "decision"}))
			ticks(t, e, 1)
			if mode == v.Suspended {
				applyCommand(t, e, key(now, "pause"), ctrl(r, "pause"))
				ticks(t, e, 1)
			}
			current, err := e.Run(ctx, "agent", r.RunID)
			if err != nil || current.Run.Control.Mode != mode {
				t.Fatal(err, current)
			}
			held := applyCommand(t, e, key(now, "claim"), coordinateCommand(current, "claim"))
			if _, err = e.Submit(ctx, "backup", key(now, "replace"), ctrl(held, "takeover")); err != nil {
				t.Fatal(err)
			}
			e = New(db, denyActions{"replace": true}, &driver{})
			e.Clock = func() time.Time { return now }
			if err = e.Recover(ctx); err != nil {
				t.Fatal(err)
			}
			ticks(t, e, 2)
			run, err := e.readRun(ctx, r.RunID)
			if err != nil {
				t.Fatal(err)
			}
			if run.Control.Mode != v.Suspended || run.Control.Holder != "agent" {
				t.Fatalf("invalidated replacement should suspend under original controller: %+v", run.Control)
			}
		})
	}
}

func TestRecheckHandoffPermissions(t *testing.T) {
	for _, revoked := range []string{"replace", "handback", "control", "read"} {
		t.Run(revoked, func(t *testing.T) {
			now := origin
			db := memory()
			e := testEngine(t, db, &driver{}, &now)
			r := applyCommand(t, e, key(now, "run"), once(v.Action{Type: "decision"}))
			ticks(t, e, 1)
			applyCommand(t, e, key(now, "take"), ctrl(r, "takeover"))
			ticks(t, e, 1)
			held, err := e.Run(t.Context(), "agent", r.RunID)
			if err != nil {
				t.Fatal(err)
			}
			if revoked == "replace" {
				_, err = e.Submit(t.Context(), "backup", key(now, "replace"), ctrl(held, "takeover"))
				if err != nil {
					t.Fatal(err)
				}
			} else {
				hand := ctrl(held, "handback")
				hand.Input.ResumeAt = &v.Position{StepID: "operation", Iteration: 1}
				applyCommand(t, e, key(now, "handback"), hand)
			}
			e = New(db, denyActions{revoked: true}, &driver{})
			e.Clock = func() time.Time { return now }
			if err = e.Recover(t.Context()); err != nil {
				t.Fatal(err)
			}
			ticks(t, e, 2)
			r2, err := e.readRun(t.Context(), r.RunID)
			if err != nil {
				t.Fatal(err)
			}
			if r2.Control.Mode != v.Suspended || r2.Control.Holder == "backup" {
				t.Fatalf("revoked %s, got %+v", revoked, r2.Control)
			}
		})
	}
}

func TestLimitedHolderCanReturnStandaloneRun(t *testing.T) {
	now := origin
	e := testEngine(t, memory(), &driver{}, &now)
	e.Policy = denyActions{"submit": true}
	r := applyCommand(t, e, key(now, "run"), once(v.Action{Type: "decision"}))
	ticks(t, e, 1)
	applyCommand(t, e, key(now, "take"), ctrl(r, "takeover"))
	ticks(t, e, 1)
	held, err := e.Run(t.Context(), "agent", r.RunID)
	if err != nil {
		t.Fatal(err)
	}
	hand := ctrl(held, "handback")
	hand.Input.ResumeAt = &v.Position{StepID: "operation", Iteration: 1}
	applyCommand(t, e, key(now, "back"), hand)
	ticks(t, e, 2)
	out, err := e.Run(t.Context(), "agent", r.RunID)
	if err != nil || out.RunState != v.WaitingDecision || out.Run.Control.Mode != v.Managed {
		t.Fatal("unexpected submit requirement on an admitted standalone run", out.Run.Control, err)
	}
	e.Policy = denyActions{"control": true}
	out, err = e.Run(t.Context(), "agent", r.RunID)
	if err != nil || slices.Contains(out.Next, "takeover") || slices.Contains(out.Next, "cancel") {
		t.Fatal("suggested a denied control change", out.Next, err)
	}
}

func TestRollbackControlBoundaries(t *testing.T) {
	ctx := t.Context()
	now := origin
	e := testEngine(t, memory(), &driver{}, &now)
	s := v.Step{ID: "gate", Action: v.Action{Type: "decision"}}
	r := &v.Run{ID: "run", Subject: "agent", Target: target, Revision: 1, Plan: v.Plan{Steps: []v.Step{s}}, State: v.Running, Control: v.Control{Mode: v.Managed, Epoch: 1, Holder: "agent"}}
	r.Steps = []v.Attempt{workflow.Start(r, s, 1, 1, 1, "agent", now), {StepID: "update", Operation: v.Operation{ID: "original", State: v.Succeeded, Change: &v.Change{Resource: v.Resource{Kind: "Deployment", Name: "orders"}, UID: "uid"}}}}
	// A gate reviewer may decide and roll back without arbitrary control.
	for _, tc := range []struct {
		denied denyActions
		want   bool
		gate   bool
	}{
		{denyActions{"control": true}, true, true},
		{denyActions{"decide": true}, true, false},
		{denyActions{"control": true, "decide": true}, false, false},
		{denyActions{"rollback": true}, false, false},
	} {
		var d v.Response
		e.describe(ctx, tc.denied, "agent", r, &d)
		seen := 0
		for _, a := range e.actions(ctx, tc.denied, "agent", r, d.Next) {
			if a.Tool != "release_rollback" {
				continue
			}
			seen++
			_, isGate := a.Arguments["stepId"]
			if isGate != tc.gate || isGate && (a.Arguments["stepId"] != "gate" || a.Arguments["iteration"] != 1) {
				t.Fatalf("wrong rollback for revoked %v: %+v", tc.denied, a)
			}
		}
		if (seen == 1) != tc.want || seen > 1 {
			t.Fatalf("revoked %v, rollback actions %d: %v", tc.denied, seen, d.Next)
		}
	}
	req := v.Request{Subject: "agent", Command: v.Command{Kind: "operation", Input: v.Input{RunID: r.ID, BaseRevision: 1, Epoch: 1, Action: &v.Action{Type: "rollback"}}}}
	change := func(r *v.Run, req v.Request) error {
		return e.transition(ctx, &v.TargetState{Run: r}, req, &v.RequestState{})
	}
	copyRun := clone(*r)
	checkError(t, change(&copyRun, req), "CONTROL_REQUIRED")
	r.Restore = &v.Restore{State: v.Running, Actor: "agent", Operations: []string{"original"}}
	req.Command = v.Command{Kind: "decide", Input: v.Input{RunID: r.ID, BaseRevision: 1, Epoch: 1, Decision: "stop", StepID: "gate", Iteration: 1}}
	checkError(t, change(r, req), "ROLLBACK_ACTIVE")
	req.Command = v.Command{Kind: "control", Input: v.Input{RunID: r.ID, BaseRevision: 1, Epoch: 1, Control: "cancel"}}
	if err := change(r, req); err != nil {
		t.Fatal(err)
	}
	if err := e.completeHandoff(ctx, r, now); err != nil {
		t.Fatal(err)
	}
	if !r.Finished() || r.State != v.Cancelled || r.Restore.State != v.Cancelled {
		t.Fatalf("inconsistent terminal rollback: run=%s rollback=%s", r.State, r.Restore.State)
	}
}

func TestResolveFailureContinuesFailurePolicy(t *testing.T) {
	now := origin
	d := &driver{unknown: true}
	e := testEngine(t, memory(), d, &now)
	r := applyCommand(t, e, key(now, "run"), once(v.Action{Type: "observe", Name: "orders"}))
	ticks(t, e, 3)
	pending, err := e.Run(t.Context(), "agent", r.RunID)
	if err != nil || pending.Run.Control.Mode != v.Suspended {
		t.Fatal("not suspended", err)
	}
	confirm := ctrl(pending, "resolve")
	confirm.Input.OperationID = pending.Blockers[0]
	confirm.Input.Resolution = v.Failed
	confirm.Input.Evidence = "ticket://case-14"
	resolved := applyCommand(t, e, key(now, "resolve"), confirm)
	resume := ctrl(resolved, "resume")
	resume.Input.ResumeAt = &v.Position{StepID: "operation", Iteration: 1}
	applyCommand(t, e, key(now, "resume"), resume)
	ticks(t, e, 2)
	answer, err := e.Run(t.Context(), "agent", r.RunID)
	if err != nil || answer.RunState != v.Failed || d.dispatches != 1 {
		t.Fatalf("resolved failure ran again or stalled: %s/%d err=%v", answer.RunState, d.dispatches, err)
	}
}

func TestExpiredHolderCanBeReplacedWhileWaitingForEvidence(t *testing.T) {
	now := origin
	db, d := memory(), &driver{unknown: true}
	e := testEngine(t, db, d, &now)
	cmd := once(v.Action{Type: "decision"})
	r := applyCommand(t, e, key(now, "run"), cmd)
	ticks(t, e, 1)
	take := ctrl(r, "takeover")
	take.Input.LeaseSeconds = 1
	applyCommand(t, e, key(now, "take"), take)
	ticks(t, e, 1)
	held, err := e.Run(t.Context(), "agent", r.RunID)
	if err != nil {
		t.Fatal(err)
	}
	manual := v.Command{Kind: "operation", Input: v.Input{RunID: r.RunID, BaseRevision: held.Revision, Epoch: held.Epoch, Action: &v.Action{Type: "restart", Name: "orders"}}}
	uncertain := applyCommand(t, e, key(now, "work"), manual)
	ticks(t, e, 1)
	now = now.Add(2 * time.Second)
	ticks(t, e, 1)
	expired, err := e.Run(t.Context(), "backup", r.RunID)
	if err != nil || expired.Run.Control.Mode != v.Draining || len(expired.Blockers) != 1 {
		t.Fatal("expiry did not block on the unknown operation", err)
	}
	late := ctrl(expired, "resolve")
	late.Input.OperationID = uncertain.OperationID
	late.Input.Resolution, late.Input.Evidence = v.Failed, "ticket://expired-holder"
	_, err = e.Submit(t.Context(), "agent", key(now, "after-expiry"), late)
	checkError(t, err, "CONTROL_CHANGED")
	{
		e.Policy = denyActions{"resolve": true}
		_, err = e.Submit(t.Context(), "agent", key(now, "no-receipts"), ctrl(expired, "takeover"))
		checkError(t, err, "FORBIDDEN")
		e.Policy = allow{}
		applyCommand(t, e, key(now, "first-nominee"), ctrl(expired, "takeover"))
		e.Policy = denyActions{"replace": true}
		_, err = e.Submit(t.Context(), "backup", key(now, "no-replacement"), ctrl(expired, "takeover"))
		checkError(t, err, "FORBIDDEN")
	}
	e.Policy = onlySubject("backup")
	pending, err := e.Submit(t.Context(), "backup", key(now, "replace"), ctrl(expired, "takeover"))
	if err != nil {
		t.Fatal("no path for an authorized successor to supply evidence", err)
	}
	if !slices.Contains(expired.Next, "takeover") || pending.Run.Control.Mode != v.Draining || pending.Epoch != held.Epoch {
		t.Fatal("successor received control before evidence")
	}
	_, err = e.Submit(t.Context(), "backup", key(now, "early"), manual)
	checkError(t, err, "CONTROL_CHANGED")
	e = New(db, onlySubject("backup"), d)
	e.Clock = func() time.Time { return now }
	if err = e.Recover(t.Context()); err != nil {
		t.Fatal(err)
	}
	e.Ready.Store(true)
	resolve := ctrl(pending, "resolve")
	resolve.Input.OperationID = uncertain.OperationID
	resolve.Input.Resolution = v.Failed
	resolve.Input.Evidence = "ticket://confirmed-rejected"
	if _, err = e.Submit(t.Context(), "backup", key(now, "evidence"), resolve); err != nil {
		t.Fatal(err)
	}
	ticks(t, e, 2)
	done, err := e.Run(t.Context(), "backup", r.RunID)
	if err != nil || done.Run.Control.Holder != "backup" || done.Run.Control.Mode != v.Delegated || done.Epoch != held.Epoch+1 || d.dispatches != 1 {
		t.Fatal("handoff did not finish once", err)
	}
	_, status, err := e.target(t.Context(), target, false)
	if err != nil {
		t.Fatal(err)
	}
	var transitions []string
	for _, event := range status.Feed.Tail {
		if event.OperationID == uncertain.OperationID || event.Type == "run.lease_expired" {
			if event.Type == "operation.completed" && (event.Status != v.Failed || event.Code != "CONFIRMED_FAILED") {
				t.Fatal("completion still asks for a receipt", event)
			}
			transitions = append(transitions, event.Type)
		}
	}
	if !slices.Equal(transitions, []string{"operation.resolution_required", "run.lease_expired", "operation.completed"}) {
		t.Fatal("recovery or deferred takeover lost or duplicated events", transitions)
	}
}

type onlySubject string

func (p onlySubject) Check(ctx context.Context, who string, target v.Target, a v.Action) (policy.Grant, error) {
	if who != string(p) {
		return policy.Grant{}, v.Err(403, "FORBIDDEN", "revoked holder")
	}
	return allow{}.Check(ctx, who, target, a)
}

func TestGrantRevokedWhilePreparingOperation(t *testing.T) {
	now := origin
	d := &blockedPrepare{waiting: make(chan struct{}), proceed: make(chan struct{})}
	e := testEngine(t, memory(), d, &now)
	r := applyCommand(t, e, key(now, "automatic"), once(v.Action{Type: "restart", Name: "orders"}))
	e.Tick(t.Context())
	<-d.waiting
	e.Policy = denyActions{"restart": true}
	close(d.proceed)
	e.workers.Wait()
	ticks(t, e, 2)
	out, err := e.Run(t.Context(), "agent", r.RunID)
	if err != nil || out.RunState != v.Failed || d.dispatches != 0 || out.Run.Steps[0].Sent || out.Run.Steps[0].Code != "FORBIDDEN" {
		t.Fatalf("dispatch despite revoked permission: state=%s dispatches=%d err=%v", out.RunState, d.dispatches, err)
	}
}

func TestGateRollbackRequiresRecordedEffects(t *testing.T) {
	now := origin
	e := testEngine(t, memory(), &driver{}, &now)
	ticket := applyCommand(t, e, key(now, "gate"), once(v.Action{Type: "decision"}))
	ticks(t, e, 2)
	req := v.Command{Kind: "decide", Input: v.Input{RunID: ticket.RunID, StepID: "operation", Iteration: 1, BaseRevision: ticket.Revision, Epoch: ticket.Epoch, Decision: "rollback"}}
	_, err := e.Submit(t.Context(), "agent", key(now, "rollback"), req)
	checkError(t, err, "NO_ROLLBACK")
	gate, err := e.Run(t.Context(), "agent", ticket.RunID)
	if err != nil || gate.RunState != v.WaitingDecision || gate.Run.Steps[0].State != v.Waiting || gate.Epoch != ticket.Epoch {
		t.Fatalf("rejected rollback consumed the decision: %+v %v", gate, err)
	}
}
