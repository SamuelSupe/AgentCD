package controller

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/executor"
	"agentcd/internal/store"
	"agentcd/internal/workflow"
)

type blockedPrepare struct {
	driver
	once             sync.Once
	waiting, proceed chan struct{}
}

func (d *blockedPrepare) Prepare(ctx context.Context, _ *executor.Task) error {
	d.once.Do(func() {
		close(d.waiting)
		select {
		case <-ctx.Done():
		case <-d.proceed:
		}
	})
	return ctx.Err()
}

func ctrl(r v.Response, action string) v.Command {
	return v.Command{Kind: "control", Input: v.Input{RunID: r.RunID, BaseRevision: r.Revision, Epoch: r.Epoch, Control: action}}
}

func TestHandoffFencesPreparedWrite(t *testing.T) {
	now := origin
	d := &blockedPrepare{waiting: make(chan struct{}), proceed: make(chan struct{})}
	e := testEngine(t, memory(), d, &now)
	r := applyCommand(t, e, key(now, "automatic"), once(v.Action{Type: "restart", Name: "orders"}))
	e.Tick(t.Context())
	<-d.waiting
	take := applyCommand(t, e, key(now, "take"), ctrl(r, "takeover"))
	close(d.proceed)
	e.workers.Wait()
	ticks(t, e, 2)
	held, err := e.Run(t.Context(), "agent", r.RunID)
	if err != nil || held.Run.Control.Mode != v.Delegated || d.dispatches != 0 || held.Run.Steps[0].Sent {
		t.Fatalf("take=%s, controller=%s, dispatched after freeze=%d, err=%v", take.Run.Control.Mode, held.Run.Control.Mode, d.dispatches, err)
	}
	back := ctrl(held, "handback")
	back.Input.ResumeAt = &v.Position{StepID: "operation", Iteration: 1}
	applyCommand(t, e, key(now, "return"), back)
	ticks(t, e, 3)
	done, err := e.Run(t.Context(), "agent", r.RunID)
	if err != nil || done.RunState != v.Completed || d.dispatches != 1 || len(done.Run.Steps) != 1 || done.Run.Steps[0].ID != held.Run.Steps[0].ID {
		t.Fatal("handback did not resume the original reservation exactly once", err)
	}
}

func TestRecoveryFencesUnsentDelegatedCommand(t *testing.T) {
	for _, mode := range []string{"handback", "expiry", "checkpoint", "claim"} {
		t.Run(mode, func(t *testing.T) {
			now := origin
			db, d := memory(), &driver{}
			claimFirst := mode == "claim"
			e := testEngine(t, db, d, &now)
			r := applyCommand(t, e, key(now, "run"), once(v.Action{Type: "decision"}))
			ticks(t, e, 1)
			take := ctrl(r, "takeover")
			take.Input.LeaseSeconds = 5
			if claimFirst {
				take.Input.LeaseSeconds = 60
			}
			applyCommand(t, e, key(now, "take"), take)
			ticks(t, e, 1)
			held, err := e.Run(t.Context(), "agent", r.RunID)
			if err != nil {
				t.Fatal(err)
			}
			if claimFirst {
				claim := coordinateCommand(held, "claim")
				claim.Input.LeaseSeconds = 5
				held = applyCommand(t, e, key(now, "claim"), claim)
			}
			in := v.Input{RunID: r.RunID, BaseRevision: held.Revision, Epoch: held.Epoch, Action: &v.Action{Type: "restart", Name: "orders"}}
			manual := applyCommand(t, e, key(now, "manual"), v.Command{Kind: "operation", Input: in})
			var recovery store.Store = db
			switch mode {
			case "expiry":
				now = now.Add(6 * time.Second)
			case "checkpoint", "claim":
				recovery = &slowDispatchReceipt{Store: db, delay: func(context.Context, time.Time) error {
					now = now.Add(5 * time.Second)
					return nil
				}}
			case "handback":
				back := ctrl(held, "handback")
				back.Input.ResumeAt = &v.Position{StepID: "operation", Iteration: 1}
				applyCommand(t, e, key(now, "back"), back)
			}
			e = testEngine(t, recovery, d, &now)
			ticks(t, e, 4)
			if slow, ok := recovery.(*slowDispatchReceipt); ok && !slow.delayed {
				t.Fatal("expected a committed dispatch marker before expiry")
			}
			out, err := e.Run(t.Context(), "agent", r.RunID)
			if err != nil {
				t.Fatal(err)
			}
			step := out.Run.Find(manual.OperationID)
			if step == nil || len(out.Blockers) != 0 {
				t.Fatal("manual operation missing or blocked", out.Blockers)
			}
			if d.dispatches != 0 || step.State != v.Cancelled || step.Sent || step.Code != "NOT_DISPATCHED" {
				t.Fatalf("post-%s delegated write dispatches=%d blockers=%v step=%+v", mode, d.dispatches, out.Blockers, step)
			}
		})
	}
}

func TestLeaseExpiresDuringControlChecks(t *testing.T) {
	for _, command := range []string{"handback", "renew"} {
		t.Run(command, func(t *testing.T) {
			ctx, now := t.Context(), origin
			e := testEngine(t, memory(), &driver{}, &now)
			r := applyCommand(t, e, key(now, "run"), once(v.Action{Type: "decision"}))
			ticks(t, e, 1)
			take := ctrl(r, "takeover")
			take.Input.LeaseSeconds = 5
			applyCommand(t, e, key(now, "take"), take)
			e.Policy = &delayedGrant{Access: e.Policy, actor: "agent", action: "takeover", advance: func() { now = now.Add(6 * time.Second) }}
			ticks(t, e, 1)
			held, err := e.Run(ctx, "agent", r.RunID)
			if err != nil {
				t.Fatal(err)
			}
			if until := held.Run.Control.LeaseUntil; until == nil || !until.Equal(now.Add(5*time.Second)) {
				t.Fatalf("received a shortened delegation at %s: %v", now, until)
			}
			action := "decision"
			if command == "renew" {
				held = applyCommand(t, e, key(now, "claim"), coordinateCommand(held, "claim"))
				action = "coordinate"
			}
			change := ctrl(held, command)
			if command == "handback" {
				change.Input.ResumeAt = &v.Position{StepID: "operation", Iteration: 1}
			}
			e.Policy = &delayedGrant{Access: e.Policy, actor: "agent", action: action, advance: func() { now = now.Add(5 * time.Second) }}
			_, err = e.Submit(ctx, "agent", key(now, "late"), change)
			checkError(t, err, "CONTROL_CHANGED")
			ticks(t, e, 2)
			out, err := e.Run(ctx, "agent", r.RunID)
			if err != nil || out.Run.Control.Mode != v.Suspended || out.Run.Control.Holder != "" {
				t.Fatal("expired delegate changed the disconnect outcome", err, out)
			}
		})
	}
}

func TestRenewedControlDoesNotUsePreviousRetryIdentity(t *testing.T) {
	now := origin
	s := v.Step{ID: "retry", Retries: 1, Action: v.Action{Type: "observe", Name: "orders"}}
	r := &v.Run{ID: "run", Revision: 1, Plan: v.Plan{Steps: []v.Step{s}}, Control: v.Control{Mode: v.Managed, Holder: "backup", Epoch: 3}}
	a := workflow.Start(r, s, 1, 1, 1, "agent", now)
	a.State = v.Failed
	a.Retryable = true
	workflow.Finish(&a, s, now)
	r.Steps = []v.Attempt{a}
	workflow.Advance(r, now.Add(2*time.Second), func(*v.Attempt) v.Step { return s })
	if len(r.Steps) != 2 || r.Steps[1].Actor != "backup" || r.Steps[1].Revision != 1 || r.Steps[1].Epoch != 3 {
		t.Fatalf("retry used stale authority: %+v", r.Steps[len(r.Steps)-1])
	}
}

func TestClockRollbackKeepsAcceptedCommands(t *testing.T) {
	now := origin
	db := memory()
	e := testEngine(t, db, &driver{}, &now)
	accepted := applyCommand(t, e, key(now, "retained"), once(v.Action{Type: "observe", Name: "orders"}))
	ticks(t, e, 3)
	if err := e.Collect(t.Context()); err != nil {
		t.Fatal(err)
	}
	cutoff, err := e.cutoff(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	now = now.Add(-2 * time.Hour)
	recovered := testEngine(t, db, &driver{}, &now)
	if err := recovered.Collect(t.Context()); err != nil {
		t.Fatal("clock rollback prevents startup", err)
	}
	if after, err := recovered.cutoff(t.Context()); err != nil || !after.Equal(cutoff) {
		t.Fatal("retention watermark regressed", after, err)
	}
	if _, err := recovered.Request(t.Context(), "agent", accepted.RequestID); err != nil {
		t.Fatal("accepted ID invalidated", err)
	}
	_, err = recovered.Submit(t.Context(), "agent", key(origin, "new-future"), once(v.Action{Type: "observe", Name: "orders"}))
	checkError(t, err, "REQUEST_ID_INVALID")
}

type rejectProjection struct {
	store.Store
	outage bool
}

func (db *rejectProjection) Update(ctx context.Context, kind string, row store.Record, value any) (store.Record, error) {
	if kind == store.Runs && db.outage {
		return row, errors.New("simulated projection outage")
	}
	return db.Store.Update(ctx, kind, row, value)
}

func TestRepairIdleRunProjection(t *testing.T) {
	for _, restart := range []bool{true, false} {
		now := origin
		db := &rejectProjection{Store: memory()}
		e := testEngine(t, db, &driver{}, &now)
		r := applyCommand(t, e, key(now, "wait"), once(v.Action{Type: "decision"}))
		db.outage = true
		ticks(t, e, 1)
		db.outage = false
		if restart {
			e = testEngine(t, db, &driver{}, &now)
		}
		ticks(t, e, 3)
		row, err := db.Get(t.Context(), store.Runs, r.RunID)
		if err != nil {
			t.Fatal(err)
		}
		var projection v.Run
		if err = row.Decode(nil, &projection); err != nil {
			t.Fatal(err)
		}
		if projection.State != v.WaitingDecision || len(projection.Steps) != 1 {
			t.Errorf("restart=%t, projection=%s steps=%d, expected durable decision", restart, projection.State, len(projection.Steps))
		}
	}
}

// Delay the selected dispatch receipt after storage commits it, before the worker sends the change.
type slowDispatchReceipt struct {
	store.Store
	delay   func(context.Context, time.Time) error
	delayed bool
}

func (db *slowDispatchReceipt) Update(ctx context.Context, kind string, row store.Record, status any) (store.Record, error) {
	out, err := db.Store.Update(ctx, kind, row, status)
	if err != nil || kind != store.Targets || db.delayed {
		return out, err
	}
	r := status.(v.TargetState).Run
	if r == nil || len(r.Steps) == 0 {
		return out, nil
	}
	last := r.Steps[len(r.Steps)-1]
	if !last.Sent || last.Deadline == nil {
		return out, nil
	}
	db.delayed = true
	return out, db.delay(ctx, *last.Deadline)
}

func TestManagedWindowClosesWhileRecordingDispatch(t *testing.T) {
	ctx, now, db := t.Context(), origin.Add(59*time.Second), memory()
	app := managedApp()
	app.Strategy, app.Route, app.Percentages, app.Risk.MaxStepPercent = "blueGreen", nil, nil, 100
	app.Approval = v.ApprovalPolicy{Mode: "autonomous", StartUTC: "09:00", EndUTC: "10:01"}
	fixtureRecord(t, db, store.Applications, applicationName(target), app, nil)
	slow := &slowDispatchReceipt{Store: db, delay: func(context.Context, time.Time) error {
		now = now.Add(time.Second)
		return nil
	}}
	e := managedEngine(t, slow, &now)
	plan, err := e.ReleasePlan(ctx, "agent", target, "v1")
	if err != nil || !plan.Allowed {
		t.Fatal(err, plan.Findings)
	}
	r := applyCommand(t, e, key(now, "launch"), v.Command{Kind: "release", Input: v.Input{
		Target: &target, ReleaseVersion: "v1", PreviewDigest: plan.PreviewDigest}})
	ticks(t, e, 1)
	seen, err := e.Run(ctx, "agent", r.RunID)
	if err != nil || !slow.delayed || len(seen.Run.Steps) == 0 {
		t.Fatal("did not exercise dispatch", err, seen)
	}
	op := seen.Run.Steps[0]
	if sent := e.Driver.(*appDriver).dispatches; sent != 0 || op.Sent || op.Code != "WINDOW_CLOSED" {
		t.Fatalf("window closed before first write: dispatches=%d sent=%v code=%s", sent, op.Sent, op.Code)
	}
}

func TestDeadlineWhilePreparingJob(t *testing.T) {
	now := origin
	db := memory()
	d := &blockedPrepare{waiting: make(chan struct{}), proceed: make(chan struct{})}
	e := testEngine(t, db, d, &now)
	cmd := once(v.Action{Type: "job", Template: "verify"})
	e.Policy = testJobs("echo hello")
	cmd.Input.Timeout = 2
	keyID := key(now, "expired-before-send")
	res := applyCommand(t, e, keyID, cmd)
	e.Tick(t.Context())
	<-d.waiting
	now = now.Add(2 * time.Second)
	close(d.proceed)
	e.workers.Wait()
	e = testEngine(t, db, d, &now)
	ticks(t, e, 3)
	seen := applyCommand(t, e, keyID, cmd)
	step := seen.Run.Steps[0]
	if d.dispatches != 0 || step.Sent || step.Code != "TIMEOUT" || seen.RunState != v.Failed || !seen.Replayed || seen.RunID != res.RunID {
		t.Fatalf("after preparation, restart and replay: dispatches=%d sent=%v state=%s code=%s", d.dispatches, step.Sent, seen.RunState, step.Code)
	}
}
