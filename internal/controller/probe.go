package controller

import (
	"context"
	"log/slog"
	"slices"
	"strings"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/executor"
	"agentcd/internal/workflow"
)

func recheckable(a *v.Attempt) bool {
	if a.State != v.Unknown || !a.Sent || a.Code == "EVIDENCE_REQUIRED" {
		return false
	}
	return a.Change != nil || a.Job != nil
}

// Probe consumes only durable evidence. A missing Job cannot authorize a replacement.
func (e *Engine) probe(ctx context.Context, w workItem) v.Operation {
	task := &executor.Task{Target: w.Target, Actor: w.Attempt.Actor, Action: w.Step.Action, Undo: w.Undo, Op: clone(w.Attempt.Operation), ProbeOnly: true}
	task.Op.State, task.Op.EndedAt, task.Op.Code, task.Op.Message = v.Started, nil, "", ""
	e.Driver.Execute(ctx, task, true)
	return task.Op
}

func recordProbe(r *v.Run, a *v.Attempt, step v.Step, op v.Operation, now time.Time) bool {
	if a.State == v.Unknown && op.State == v.Unknown {
		// A transient observation failure does not age out previously
		// recorded evidence or move the initial interruption timestamp.
		op.EndedAt = a.EndedAt
		if v.Digest(op) == v.Digest(a.Operation) {
			return false
		}
	}
	previous := a.State
	a.Operation = op
	if a.State != v.Started && !(previous == v.Unknown && a.State == v.Unknown) {
		workflow.Finish(a, step, now)
	}
	if previous != a.State {
		r.Event(now, a.Actor, "recovered", "", a.ID+" "+a.State)
		slog.Info("recovered dispatch", "run", r.ID, "operation", a.ID, "state", a.State)
	}
	return true
}

const recheckInterval = 5 * time.Second

func (e *Engine) scheduleProbe(ctx context.Context, r *v.Run, a *v.Attempt, now time.Time) error {
	if e.running[a.ID] || now.Before(e.nextProbe[a.ID]) || a.EndedAt != nil && now.Before(a.EndedAt.Add(recheckInterval)) {
		return nil
	}
	w, err := e.item(ctx, r, a)
	if err != nil {
		return err
	}
	e.running[a.ID] = true
	e.nextProbe[a.ID] = now.Add(recheckInterval)
	e.workers.Add(1)
	go func() {
		defer e.workers.Done()
		deadline, cancel := context.WithTimeout(ctx, 8*time.Second)
		defer cancel()
		op := e.probe(deadline, w)
		// API observations run without the controller lock. A newer explicit
		// resolution or a different run always wins over this old observation.
		e.mu.Lock()
		defer e.mu.Unlock()
		delete(e.running, w.Attempt.ID)
		if deadline.Err() != nil {
			return
		}
		if err := e.commitProbe(ctx, w, op); err != nil && ctx.Err() == nil {
			slog.Warn("observation checkpoint failed", "operation", op.ID, "error", safe(err))
		}
	}()
	return nil
}

func (e *Engine) commitProbe(ctx context.Context, w workItem, op v.Operation) error {
	rec, state, err := e.target(ctx, w.Target, false)
	if err != nil {
		return err
	}
	r := state.Run
	if r == nil || r.ID != w.RunID || r.Finished() {
		return nil
	}
	a := r.Find(op.ID)
	if a == nil || !recheckable(a) || v.Digest(a.Operation) != v.Digest(w.Attempt.Operation) {
		return nil
	}
	if state.Pending != nil {
		rec, err = e.project(ctx, rec, &state)
		if err != nil {
			return err
		}
	}
	if !recordProbe(r, a, w.Step, op, e.now()) {
		return nil
	}
	rec, err = e.save(ctx, rec, &state)
	if err != nil {
		return err
	}
	_, err = e.project(ctx, rec, &state)
	e.queueTarget(rec.Name)
	return err
}

func (e *Engine) resolve(ctx context.Context, r *v.Run, in v.Input, actor string) error {
	if len(strings.TrimSpace(in.Evidence)) < 4 || len(in.Evidence) > 512 || !slices.Contains([]string{v.Succeeded, v.Failed}, in.Resolution) {
		return workflow.Invalid("resolve requires a bounded evidence reference and Succeeded or Failed")
	}
	step := r.Find(in.OperationID)
	if step == nil || r.Finished() {
		return conflict(r, "OPERATION_NOT_FOUND", "no such active operation")
	}
	a := &step.Operation
	if step.UndoOf == "" && !step.Manual && (workflow.Index(r.Plan, step.StepID) < 0 || workflow.Latest(r, step.StepID) != step || r.Restore != nil && step.State != v.Unknown) {
		return conflict(r, "NOT_RESOLVABLE", "the step has already been superseded")
	}
	if a.State != v.Unknown {
		return conflict(r, "NOT_RESOLVABLE", "operation is not awaiting resolution")
	}
	if a.Job != nil && a.Sent {
		stopped, err := e.Driver.Stopped(ctx, r.Target, *a)
		if err != nil {
			return err
		}
		if !stopped {
			return conflict(r, "STILL_RUNNING", "the previous Job has no terminal evidence")
		}
	}
	if a.Change != nil && a.State == v.Unknown {
		// Matching field values alone do not establish who wrote them.
		w, err := e.item(ctx, r, step)
		if err != nil {
			return err
		}
		if !a.Sent {
			return conflict(r, "UNVERIFIED_RESULT", "no durable dispatch for this write")
		}
		proof := e.probe(ctx, w)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if proof.State == v.Succeeded {
			if in.Resolution != v.Succeeded {
				return conflict(r, "UNVERIFIED_RESULT", "the original write has been confirmed")
			}
			*a = proof
		} else if in.Resolution == v.Succeeded || a.Change.Remove && in.Resolution != v.Failed {
			return conflict(r, "UNVERIFIED_RESULT", "operation identity, managed fields or completed removal cannot be verified")
		} else if a.Change.Remove {
			stopped, err := e.Driver.Stopped(ctx, r.Target, *a)
			if err != nil {
				return err
			}
			if !stopped {
				return conflict(r, "STILL_RUNNING", "removal has not stopped or object identity changed")
			}
		}
	}
	now := e.now()
	a.Evidence = in.Evidence
	a.State = in.Resolution
	// Retain the original uncertainty on the resolution-required event.
	// The current attempt and completion event describe the confirmed result.
	a.Code, a.Message = "", ""
	if a.State == v.Failed {
		a.Code, a.Message = "CONFIRMED_FAILED", "Operation failure confirmed by evidence"
	}
	a.EndedAt = &now
	a.Retryable = false
	step.RetryAt = nil
	r.Event(now, actor, "resolved", "", a.ID+" "+in.Resolution)
	return nil
}
