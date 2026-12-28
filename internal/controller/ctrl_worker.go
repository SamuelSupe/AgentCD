package controller

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/executor"
	"agentcd/internal/policy"
	"agentcd/internal/store"
	"agentcd/internal/workflow"
)

var staleWorker = errors.New("attempt is no longer active")

const recheckInterval = 5 * time.Second

type workItem struct {
	Release          *v.ReleaseRecord
	Baselines        []v.Baseline
	PrepareErr       error
	Target           v.Target
	RunID            string
	Attempt          v.Attempt
	Step             v.Step
	Undo, DrainRoute *v.Change
	Expected         *v.Run
	Protect          *v.Availability
}

func (e *Engine) worker(ctx context.Context, w workItem) bool {
	id, task := w.Attempt.ID, &executor.Task{Release: w.Release, Target: w.Target, Actor: w.Attempt.Actor, Action: w.Step.Action, Baselines: w.Baselines, Undo: w.Undo, Expected: w.Expected, Op: w.Attempt.Operation, Protect: w.Protect, DrainRoute: w.DrainRoute}
	ctx, endOp := e.Telemetry.Operation(ctx, w.RunID, task.Action.Type, task.Op.Sent)
	defer func() { endOp(task.Op.State) }()
	recovering, sentCommitted, needAbandon, workCtx := task.Op.Sent, task.Op.Sent, false, ctx
	fail := func(err error) {
		if err != nil {
			executor.Fail(&task.Op, err)
		}
	}
	task.Checkpoint = func(op v.Operation) (bool, error) {
		cancel, saved, err := e.cPersist(ctx, w, op, false)
		sentCommitted = sentCommitted || saved
		return cancel, err
	}
	if task.Op.Deadline != nil && task.Action.Type != "job" {
		var cancel context.CancelFunc
		workCtx, cancel = context.WithTimeout(ctx, task.Op.Deadline.Sub(e.now()))
		defer cancel()
		if task.Action.ReadOnly() {
			e.cMu(func() { e.cancels[id] = cancel })
		}
	}
	switch {
	case w.PrepareErr != nil && (!recovering || task.Action.ReadOnly()):
		executor.Fail(&task.Op, w.PrepareErr)
	case recovering && task.Action.ReadOnly():
		fail(e.authorizeTask(workCtx, task))
	case !recovering && !e.stopExpired(ctx, task, true):
		if err := e.prepare(workCtx, task); err != nil {
			executor.Fail(&task.Op, err)
		} else if !e.stopExpired(ctx, task, true) {
			task.Op.Sent = true
			if cancel, err := task.Checkpoint(task.Op); err != nil {
				fault := cErrClient(err)
				if !sentCommitted && (errors.Is(err, store.Conflict) || errors.Is(err, staleWorker) || fault != nil) {
					task.Abandon(ctx)
				}
				if fault == nil {
					return false
				}
				task.Op.Sent, task.Op.Change = false, cTern(fault.Code == "STATE_LIMIT", nil, task.Op.Change)
				executor.Fail(&task.Op, err)
			} else if cancel {
				needAbandon = sentCommitted
				if !sentCommitted {
					task.Abandon(ctx)
				}
				cancelUnsent(&task.Op)
			} else if e.stopExpired(ctx, task, false) {
				needAbandon = true
			}
		}
	}
	if task.Op.State == v.Started && ctx.Err() == nil {
		slog.Info("operation", "run", w.RunID, "step", w.Attempt.StepID, "operation", id, "revision", w.Attempt.Revision, "epoch", w.Attempt.Epoch, "recovering", recovering)
		e.Driver.Execute(cTern(recovering && task.Op.Change != nil, ctx, workCtx), task, recovering)
	}
	if ctx.Err() != nil || task.Op.State == v.Started {
		return false
	}
	if v.Size(task.Op.Result) > v.MaxResult {
		task.Op.Result = map[string]any{"omitted": true, "reason": "result exceeds structured output limit"}
	}
	for ctx.Err() == nil {
		if _, _, err := e.cPersist(ctx, w, task.Op, true); err == nil {
			if needAbandon {
				task.Abandon(ctx)
			}
			slog.Info("operation recorded", "run", w.RunID, "operation", id, "state", task.Op.State, "code", task.Op.Code)
			return true
		} else if errors.Is(err, staleWorker) {
			return false
		} else {
			slog.Warn("operation checkpoint failed", "operation", id, "error", safe(err))
		}
		select {
		case <-ctx.Done():
			return false
		case <-time.After(350 * time.Millisecond):
		}
	}
	return false
}
func (e *Engine) stopExpired(ctx context.Context, task *executor.Task, abandonNow bool) bool {
	now, reason := e.now(), error(nil)
	if task.Op.Deadline != nil && !now.Before(*task.Op.Deadline) {
		reason = context.DeadlineExceeded
	} else if task.Release != nil && task.Undo == nil && !task.Action.ReadOnly() && !task.Release.ApprovalPolicy.Open(now) {
		reason = v.Err(409, "WINDOW_CLOSED", "change window closed before dispatch")
	} else {
		return false
	}
	if abandonNow {
		task.Abandon(ctx)
	}
	task.Op.Sent, task.Op.Change, task.Op.Job = false, nil, nil
	executor.Fail(&task.Op, reason)
	return true
}
func (e *Engine) prepare(ctx context.Context, t *executor.Task) (err error) {
	defer cCatch(&err)
	cThrow(e.authorizeTask(ctx, t))
	if t.Expected != nil && t.Expected.Restore != nil {
		cThrow(e.Driver.Verify(ctx, t.Expected))
	}
	cThrow(e.Driver.Prepare(ctx, t))
	if !t.Action.ReadOnly() {
		if err = e.authorizeTask(ctx, t); err != nil {
			t.Abandon(ctx)
			t.Op.Change = nil
		}
	}
	return err
}
func (e *Engine) authorizeTask(ctx context.Context, t *executor.Task) (err error) {
	defer cCatch(&err)
	cThrow(ctx.Err())
	auth := cTry(policy.Snapshot(ctx, e.Policy))
	e.cCheckReleaseTask(ctx, auth, t)
	grant := cTry(auth.Check(ctx, t.Actor, t.Target, t.Action))
	cErr(t.Action.Type == "job" && (grant.Job == nil || v.Digest(grant.Job) != t.Op.TemplateDigest), 409, "TEMPLATE_CHANGED", "registered Job changed since admission; inspect and submit a new request")
	cThrow(e.trafficGate(ctx, t, grant.TrafficGate))
	if t.Undo != nil {
		cThrow(policy.CheckRestore(ctx, auth, t.Actor, t.Target, t.Undo))
	}
	t.Grant, t.Op.PolicyVersion = grant, grant.Version
	if t.Op.Job != nil {
		t.Op.Job.RequireEvidence = t.Op.Job.RequireEvidence || grant.RequireEvidence
	}
	return nil
}
func (e *Engine) cPersist(ctx context.Context, w workItem, op v.Operation, final bool) (cancel, saved bool, err error) {
	err = e.cLockedRun(ctx, w.Target, w.RunID, func(rec store.Record, state *v.TargetState, r *v.Run) {
		cReq(r == nil || r.Control.Epoch != w.Attempt.Epoch, staleWorker)
		if state.Pending != nil {
			rec = cTry(e.project(ctx, rec, state))
		}
		a := r.Find(op.ID)
		cReq(a == nil || a.State != v.Started || a.Epoch != w.Attempt.Epoch, staleWorker)
		cancel = r.Control.Handoff != nil && r.Control.Handoff.CancelActive
		if !a.Sent && !canDispatch(r, a, e.now()) {
			if final {
				freezeAttempt(r, a, e.now())
				e.cCommit(ctx, rec, state)
			}
			cancel = true
			return
		}
		if !final && v.Digest(a.Operation) == v.Digest(op) {
			return
		}
		if !final && !a.Sent && !a.Manual && a.UndoOf == "" {
			cThrow(executor.CheckPreimage(r, op.Change))
		}
		initial := !a.Sent
		a.Operation = op
		if final {
			a.OnFailure = cTern(op.Code == "RESOURCE_DRIFT" && !a.Manual && a.UndoOf == "", "pause", a.OnFailure)
			workflow.Finish(a, w.Step, e.now())
			if a.State == v.Unknown {
				r.Event(e.now(), a.Actor, "unknown", "", a.ID)
			}
			e.cCommit(ctx, rec, state)
			return
		}
		if initial {
			cThrow(e.checkCapacity(ctx, *state))
		}
		cTry(e.save(ctx, rec, state))
		saved, cancel = initial, cancel || initial && a.Manual && !canDispatch(r, a, e.now())
	})
	return cancel, saved, err
}
func canDispatch(r *v.Run, a *v.Attempt, now time.Time) bool {
	if r.Finished() || r.Control.Epoch != a.Epoch || r.Control.Holder != a.Actor {
		return false
	}
	if !a.Manual {
		return r.Control.Mode == v.Managed
	}
	return !protectionDue(r, now) && r.Control.Mode == v.Delegated && r.Control.LeaseUntil != nil && now.Before(*r.Control.LeaseUntil) && (r.Control.Assignment == nil || assigned(r.Control, now) && r.Control.Assignment.Owner == a.Actor)
}
func cancelUnsent(op *v.Operation) {
	op.Sent, op.Change, op.Job, op.State, op.Code, op.Message = false, nil, nil, v.Cancelled, "NOT_DISPATCHED", "control changed before dispatch"
}
func freezeAttempt(r *v.Run, a *v.Attempt, now time.Time) {
	if h := r.Control.Handoff; a.Manual || h != nil && (h.CancelActive || cIn(h.To, "cancel", "rollback", "recovery")) {
		cancelUnsent(&a.Operation)
		a.EndedAt = &now
		return
	}
	a.State = v.Ready
}
func (e *Engine) item(ctx context.Context, r *v.Run, a *v.Attempt) (w workItem, err error) {
	defer cCatch(&err)
	step := cTry(e.step(ctx, r, a))
	w = workItem{Release: r.Release, Target: r.Target, RunID: r.ID, Attempt: clone(*a), Step: step, Protect: r.Plan.Protect, Baselines: executor.PendingBaselines(r)}
	if a.UndoOf != "" {
		source := cTry(e.restoreSource(ctx, r))
		w.Protect = cTern(source.Plan.Protect != nil, source.Plan.Protect, w.Protect)
		kind, opID := "", w.Attempt.UndoOf
		if k, id, ok := strings.Cut(opID, ":"); ok {
			kind, opID = k, id
		}
		orig := source.Operation(opID)
		cReq(orig == nil || orig.Change == nil, errors.New("missing rollback source"))
		switch {
		case kind == "endpoints" && w.Protect != nil:
			w.Step.Action = v.Action{Type: "endpoints", Name: orig.Change.Resource.Name, MinReady: w.Protect.MinReady}
		case kind == "ready":
			w.Step.Action = v.Action{Type: "ready", Name: orig.Change.Resource.Name}
		case kind == "drain":
			cReq(orig.Change.Drain == nil, errors.New("missing rollback drain settings"))
			p := cLastStep(r.Steps, func(p *v.Attempt) bool { return p.UndoOf == orig.ID && p.State == v.Succeeded && p.Change != nil })
			cReq(p == nil, errors.New("missing restored route before drain"))
			w.Step.Action, w.DrainRoute = v.Action{Type: "drain", Seconds: orig.Change.Drain.Seconds, Track: "candidate"}, clone(p.Change)
		default:
			if w.Undo = clone(orig.Change); w.Undo.Resource.Kind == "HTTPRoute" {
				w.Undo, w.PrepareErr = workflow.RouteUndo(source, orig)
			}
		}
		w.Expected = &v.Run{Target: r.Target, Restore: &v.Restore{State: v.Running}}
		for _, prev := range r.Steps {
			if prev.UndoOf != "" && prev.State == v.Succeeded {
				w.Expected.Steps = append(w.Expected.Steps, prev)
			}
		}
	} else if !a.Manual {
		if cIn(a.Type, "ready", "routeReady") {
			w.Expected = &v.Run{Target: r.Target, Steps: r.Steps}
		} else if cIn(a.Type, "service", "ingress", "traffic") {
			if gates := workflow.RouteReadiness(r, a.StepID); len(gates) > 0 {
				w.Expected = &v.Run{Target: r.Target, Steps: gates}
			}
		}
		if step.Action.Type == "drain" {
			if p := cLastStep(r.Steps, func(p *v.Attempt) bool { return p.State == v.Succeeded && p.Change != nil && p.Change.Drain != nil }); p != nil {
				w.DrainRoute = clone(p.Change)
			}
		}
	}
	return w, nil
}
func recheckable(a *v.Attempt) bool {
	return a.State == v.Unknown && a.Sent && a.Code != "EVIDENCE_REQUIRED" && (a.Change != nil || a.Job != nil)
}
func (e *Engine) probe(ctx context.Context, w workItem) v.Operation {
	task := &executor.Task{Target: w.Target, Actor: w.Attempt.Actor, Action: w.Step.Action, Undo: w.Undo, Op: clone(w.Attempt.Operation), ProbeOnly: true}
	task.Op.State, task.Op.EndedAt, task.Op.Code, task.Op.Message = v.Started, nil, "", ""
	e.Driver.Execute(ctx, task, true)
	return task.Op
}
func recordProbe(r *v.Run, a *v.Attempt, step v.Step, op v.Operation, now time.Time) bool {
	if a.State == v.Unknown && op.State == v.Unknown {
		if op.EndedAt = a.EndedAt; v.Digest(op) == v.Digest(a.Operation) {
			return false
		}
	}
	prev := a.State
	a.Operation = op
	if a.State != v.Started && !(prev == v.Unknown && a.State == v.Unknown) {
		workflow.Finish(a, step, now)
	}
	if prev != a.State {
		r.Event(now, a.Actor, "recovered", "", a.ID+" "+a.State)
		slog.Info("recovered dispatch", "run", r.ID, "operation", a.ID, "state", a.State)
	}
	return true
}
func (e *Engine) scheduleProbe(ctx context.Context, r *v.Run, a *v.Attempt, now time.Time) {
	skip := false
	e.cMu(func() {
		skip = e.running[a.ID] || now.Before(e.nextProbe[a.ID]) || a.EndedAt != nil && now.Before(a.EndedAt.Add(recheckInterval))
	})
	if skip {
		return
	}
	w := cTry(e.item(ctx, r, a))
	e.cSpawn(a.ID, w.Target.ID(), now.Add(recheckInterval), func() (bool, time.Time) {
		deadline, cancel := context.WithTimeout(ctx, 8*time.Second)
		defer cancel()
		op := e.probe(deadline, w)
		if deadline.Err() != nil {
			return false, time.Time{}
		}
		err := e.cLockedRun(ctx, w.Target, w.RunID, func(rec store.Record, state *v.TargetState, cur *v.Run) {
			if cur == nil || cur.Finished() {
				return
			}
			if att := cur.Find(op.ID); att != nil && recheckable(att) && v.Digest(att.Operation) == v.Digest(w.Attempt.Operation) {
				if state.Pending != nil {
					rec = cTry(e.project(ctx, rec, state))
				}
				if recordProbe(cur, att, w.Step, op, e.now()) {
					e.cCommit(ctx, rec, state)
				}
			}
		})
		cLogErr(ctx, err, "observation checkpoint failed", "operation", op.ID)
		return err == nil, time.Time{}
	})
}
func (e *Engine) resolve(ctx context.Context, r *v.Run, in v.Input, actor string) (err error) {
	defer cCatch(&err)
	cInv(len(strings.TrimSpace(in.Evidence)) < 4 || len(in.Evidence) > 512 || !cIn(in.Resolution, v.Succeeded, v.Failed), "resolve requires a bounded evidence reference and Succeeded or Failed")
	step := r.Find(in.OperationID)
	cConf(step == nil || r.Finished(), r, "OPERATION_NOT_FOUND", "no such active operation")
	cConf(step.UndoOf == "" && !step.Manual && (workflow.Index(r.Plan, step.StepID) < 0 || workflow.Latest(r, step.StepID) != step || r.Restore != nil && step.State != v.Unknown) || step.State != v.Unknown, r, "NOT_RESOLVABLE", "operation is superseded or not awaiting resolution")
	a := &step.Operation
	if a.Job != nil && a.Sent {
		cConf(!cTry(e.Driver.Stopped(ctx, r.Target, *a)), r, "STILL_RUNNING", "the previous Job has no terminal evidence")
	}
	if a.Change != nil {
		w := cTry(e.item(ctx, r, step))
		cConf(!a.Sent, r, "UNVERIFIED_RESULT", "no durable dispatch for this write")
		proof := e.probe(ctx, w)
		cThrow(ctx.Err())
		switch {
		case proof.State == v.Succeeded:
			cConf(in.Resolution != v.Succeeded, r, "UNVERIFIED_RESULT", "the original write has been confirmed")
			*a = proof
		case in.Resolution == v.Succeeded || a.Change.Remove && in.Resolution != v.Failed:
			cConf(true, r, "UNVERIFIED_RESULT", "operation identity, managed fields or completed removal cannot be verified")
		case a.Change.Remove:
			cConf(!cTry(e.Driver.Stopped(ctx, r.Target, *a)), r, "STILL_RUNNING", "removal has not stopped or object identity changed")
		}
	}
	now := e.now()
	a.Evidence, a.State, a.Code, a.Message, a.EndedAt, a.Retryable, step.RetryAt = in.Evidence, in.Resolution, cTern(in.Resolution == v.Failed, "CONFIRMED_FAILED", ""), cTern(in.Resolution == v.Failed, "Operation failure confirmed by evidence", ""), &now, false, nil
	r.Event(now, actor, "resolved", "", a.ID+" "+in.Resolution)
	return nil
}
