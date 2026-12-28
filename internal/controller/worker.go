package controller

import (
	"context"
	"errors"
	"log/slog"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/executor"
	"agentcd/internal/policy"
	"agentcd/internal/workflow"
)

func (e *Engine) worker(ctx context.Context, w workItem) {
	id := w.Attempt.ID
	committed := false
	defer func() {
		e.mu.Lock()
		delete(e.running, id)
		delete(e.cancels, id)
		// A failed checkpoint or an inconclusive recovery must wait for
		// the next sweep, not immediately dispatch another worker.
		if committed {
			e.queueTarget(w.Target.ID())
		}
		e.mu.Unlock()
		e.workers.Done()
	}()
	task := &executor.Task{Release: w.Release, Target: w.Target, Actor: w.Attempt.Actor, Action: w.Step.Action, Baselines: w.Baselines, Undo: w.Undo, Expected: w.Expected, Op: w.Attempt.Operation, Protect: w.Protect, DrainRoute: w.DrainRoute}
	ctx, endOperation := e.Telemetry.Operation(ctx, w.RunID, task.Action.Type, task.Op.Sent)
	defer func() { endOperation(task.Op.State) }()
	task.Checkpoint = func(op v.Operation) (bool, error) { return e.persist(ctx, w, op, false) }
	workCtx := ctx
	if task.Op.Deadline != nil && task.Action.Type != "job" {
		var cancel context.CancelFunc
		workCtx, cancel = context.WithTimeout(ctx, task.Op.Deadline.Sub(e.now()))
		defer cancel()
		if task.Action.ReadOnly() {
			e.mu.Lock()
			e.cancels[id] = cancel
			e.mu.Unlock()
		}
	}
	recovering := task.Op.Sent
	if recovering && task.Action.ReadOnly() && w.PrepareErr != nil {
		executor.Fail(&task.Op, w.PrepareErr)
	} else if recovering && task.Action.ReadOnly() {
		if err := e.authorizeTask(workCtx, task); err != nil {
			executor.Fail(&task.Op, err)
		}
	}
	if !recovering && w.PrepareErr != nil {
		executor.Fail(&task.Op, w.PrepareErr)
	} else if !recovering && !e.stopExpired(ctx, task) {
		if err := e.prepare(workCtx, task); err != nil {
			executor.Fail(&task.Op, err)
		} else if !e.stopExpired(ctx, task) {
			task.Op.Sent = true
			cancel, err := task.Checkpoint(task.Op)
			if err != nil || cancel {
				task.Abandon(ctx)
			}
			if err != nil {
				var fault *v.Error
				if !errors.As(err, &fault) || fault.Status >= 500 {
					return
				}
				task.Op.Sent = false
				if fault.Code == "STATE_LIMIT" {
					task.Op.Change = nil
				}
				executor.Fail(&task.Op, err)
			} else if cancel {
				cancelUnsent(&task.Op)
			} else {
				e.stopExpired(ctx, task)
			}
		}
	}
	if task.Op.State == v.Started && ctx.Err() == nil {
		slog.Info("operation", "run", w.RunID, "step", w.Attempt.StepID, "operation", id, "revision", w.Attempt.Revision, "epoch", w.Attempt.Epoch, "recovering", recovering)
		// After an ambiguous dispatch, do not let an elapsed deadline prevent
		// read-only verification of the original mutation.
		if recovering && task.Op.Change != nil {
			workCtx = ctx
		}
		e.Driver.Execute(workCtx, task, recovering)
	}
	if ctx.Err() != nil || task.Op.State == v.Started {
		return
	}
	if v.Size(task.Op.Result) > v.MaxResult {
		task.Op.Result = map[string]any{"omitted": true, "reason": "result exceeds structured output limit"}
	}
	for ctx.Err() == nil {
		_, err := e.persist(ctx, w, task.Op, true)
		if err == nil {
			committed = true
			slog.Info("operation recorded", "run", w.RunID, "operation", id, "state", task.Op.State, "code", task.Op.Code)
			return
		}
		if errors.Is(err, staleWorker) {
			return
		}
		slog.Warn("operation checkpoint failed", "operation", id, "error", safe(err))
		select {
		case <-ctx.Done():
			return
		case <-time.After(350 * time.Millisecond):
		}
	}
}

// Preparation and the durable dispatch checkpoint can each outlast the
// attempt. Only the worker that has not entered Execute knows no effect was
// issued. A recovered intent must still be reconciled even past its deadline.
func (e *Engine) stopExpired(ctx context.Context, task *executor.Task) bool {
	now := e.now()
	var reason error
	switch {
	case task.Op.Deadline != nil && !now.Before(*task.Op.Deadline):
		reason = context.DeadlineExceeded
	case task.Release != nil && task.Undo == nil && !task.Action.ReadOnly() && !task.Release.ApprovalPolicy.Open(now):
		reason = v.Err(409, "WINDOW_CLOSED", "change window closed before dispatch")
	default:
		return false
	}
	task.Abandon(ctx)
	task.Op.Sent, task.Op.Change, task.Op.Job = false, nil, nil
	executor.Fail(&task.Op, reason)
	return true
}

func (e *Engine) prepare(ctx context.Context, t *executor.Task) error {
	if err := e.authorizeTask(ctx, t); err != nil {
		return err
	}
	if t.Expected != nil && t.Expected.Restore != nil {
		if err := e.Driver.Verify(ctx, t.Expected); err != nil {
			return err
		}
	}
	if err := e.Driver.Prepare(ctx, t); err != nil {
		return err
	}
	// Reading the preimage and claiming a resource can span a policy
	// change. Refresh the grant before committing the dispatch intent.
	if !t.Action.ReadOnly() {
		if err := e.authorizeTask(ctx, t); err != nil {
			t.Abandon(ctx)
			t.Op.Change = nil
			return err
		}
	}
	return nil
}

func (e *Engine) authorizeTask(ctx context.Context, t *executor.Task) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	auth, err := policy.Snapshot(ctx, e.Policy)
	if err != nil {
		return err
	}
	if err := e.checkReleaseTask(ctx, auth, t); err != nil {
		return err
	}
	grant, err := auth.Check(ctx, t.Actor, t.Target, t.Action)
	if err != nil {
		return err
	}
	if t.Action.Type == "job" && (grant.Job == nil || v.Digest(grant.Job) != t.Op.TemplateDigest) {
		return v.Err(409, "TEMPLATE_CHANGED", "registered Job changed since admission; inspect and submit a new request")
	}
	if err := e.trafficGate(ctx, t, grant.TrafficGate); err != nil {
		return err
	}
	if t.Undo != nil {
		if err = policy.CheckRestore(ctx, auth, t.Actor, t.Target, t.Undo); err != nil {
			return err
		}
	}
	t.Grant = grant
	t.Op.PolicyVersion = grant.Version
	if j := t.Op.Job; j != nil {
		j.RequireEvidence = j.RequireEvidence || grant.RequireEvidence
	}
	return nil
}

var staleWorker = errors.New("attempt is no longer active")

func (e *Engine) persist(ctx context.Context, w workItem, op v.Operation, final bool) (bool, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	rec, state, err := e.target(ctx, w.Target, false)
	if err != nil {
		return false, err
	}
	r := state.Run
	if r == nil || r.ID != w.RunID || r.Control.Epoch != w.Attempt.Epoch {
		return false, staleWorker
	}
	if state.Pending != nil {
		if rec, err = e.project(ctx, rec, &state); err != nil {
			return false, err
		}
	}
	a := r.Find(op.ID)
	if a == nil || a.State != v.Started || a.Epoch != w.Attempt.Epoch {
		return false, staleWorker
	}
	cancel := r.Control.Handoff != nil && r.Control.Handoff.CancelActive
	if !a.Sent && !canDispatch(r, a, e.now()) {
		if !final {
			return true, nil
		}
		freezeAttempt(r, a, e.now())
		rec, err = e.save(ctx, rec, &state)
		if err == nil {
			_, err = e.project(ctx, rec, &state)
		}
		return true, err
	}
	if !final && v.Digest(a.Operation) == v.Digest(op) {
		return cancel, nil
	}
	if !final && !a.Sent && !a.Manual && a.UndoOf == "" {
		if err := executor.CheckPreimage(r, op.Change); err != nil {
			return false, err
		}
	}
	initial := !a.Sent
	a.Operation = op
	if final {
		if op.Code == "RESOURCE_DRIFT" && !a.Manual && a.UndoOf == "" {
			a.OnFailure = "pause"
		}
		workflow.Finish(a, w.Step, e.now())
		if a.State == v.Unknown {
			r.Event(e.now(), a.Actor, "unknown", "", a.ID)
		}
	} else if initial {
		if err = e.checkCapacity(ctx, state); err != nil {
			return cancel, err
		}
	}
	rec, err = e.save(ctx, rec, &state)
	if err == nil && final {
		_, err = e.project(ctx, rec, &state)
	}
	// Only this worker knows the recorded intent has not yet been sent.
	// A manual lease can expire while the checkpoint is being committed.
	if err == nil && initial && !final && a.Manual && !canDispatch(r, a, e.now()) {
		return true, nil
	}
	return cancel, err
}

// A reservation alone is not permission to send an external write. Dispatch
// and a change of control compete on the same target version.
func canDispatch(r *v.Run, a *v.Attempt, now time.Time) bool {
	if r.Finished() || r.Control.Epoch != a.Epoch || r.Control.Holder != a.Actor {
		return false
	}
	if a.Manual {
		return !protectionDue(r, now) && r.Control.Mode == v.Delegated && r.Control.LeaseUntil != nil && now.Before(*r.Control.LeaseUntil) &&
			(r.Control.Assignment == nil || assigned(r.Control, now) && r.Control.Assignment.Owner == a.Actor)
	}
	return r.Control.Mode == v.Managed
}

func cancelUnsent(op *v.Operation) {
	op.Sent, op.Change, op.Job = false, nil, nil
	op.State, op.Code = v.Cancelled, "NOT_DISPATCHED"
	op.Message = "control changed before dispatch"
}

func freezeAttempt(r *v.Run, a *v.Attempt, now time.Time) {
	h := r.Control.Handoff
	if a.Manual || (h != nil && (h.CancelActive || h.To == "cancel" || h.To == "rollback" || h.To == "recovery")) {
		cancelUnsent(&a.Operation)
		a.EndedAt = &now
		return
	}
	a.State = v.Ready
}
