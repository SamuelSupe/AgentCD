package controller

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/store"
	"agentcd/internal/workflow"
)

// Only park a fully reconciled, ordinary decision gate. Keep reading the
// resource version on each sweep, never cache an authorization or a run.
type targetSchedule struct {
	needsProjection bool
	uid, version    string
	deadline        time.Time
}

func (slot targetSchedule) parked(row store.Record, now time.Time) bool {
	return slot.version != "" && slot.uid == row.UID && slot.version == row.Version &&
		(slot.deadline.IsZero() || now.Before(slot.deadline))
}

func decisionGate(row store.Record, r *v.Run) targetSchedule {
	if r.State != v.WaitingDecision || r.Control.Mode != v.Managed || r.Control.Handoff != nil ||
		r.Restore != nil {
		return targetSchedule{}
	}
	var next targetSchedule
	if a := r.Control.Assignment; a != nil && (a.Status == "Claimed" || a.Status == "Offered") {
		next.deadline = a.Until
	}
	for i := range r.Steps {
		a := &r.Steps[i]
		switch a.State {
		case v.Started, v.Unknown, v.Ready:
			return targetSchedule{}
		case v.Waiting:
			if a.Type != "decision" {
				return targetSchedule{}
			}
			next.uid, next.version = row.UID, row.Version
			if a.Deadline != nil && (next.deadline.IsZero() || a.Deadline.Before(next.deadline)) {
				next.deadline = *a.Deadline
			}
		}
	}
	return next
}

// Tick performs a full sweep, including timers and ambiguous writes.
func (e *Engine) Tick(ctx context.Context) { e.reconcile(ctx, true) }

func (e *Engine) reconcile(ctx context.Context, full bool) {
	if e.Telemetry.HasMetrics() {
		defer e.Telemetry.Reconcile(ctx, time.Now(), full)
	}
	e.mu.Lock()
	e.Telemetry.Queues(ctx, len(e.active), len(e.pending), len(e.waiting), len(e.running), len(e.dirty))
	pending := slices.Sorted(maps.Keys(e.pending))
	var targets, idle []string
	if full {
		now := e.now()
		for _, id := range slices.Sorted(maps.Keys(e.active)) {
			slot := e.active[id]
			if slot.version != "" && !e.dirty[id] && (slot.deadline.IsZero() || now.Before(slot.deadline)) {
				idle = append(idle, id)
			} else {
				targets = append(targets, id)
			}
		}
	} else {
		targets = slices.Sorted(maps.Keys(e.dirty))
	}
	clear(e.dirty)
	e.mu.Unlock()
	for _, key := range pending {
		if ctx.Err() != nil {
			return
		}
		e.mu.Lock()
		row, err := e.DB.Get(ctx, store.Requests, key)
		if errors.Is(err, store.NotFound) {
			delete(e.pending, key)
		} else if err == nil {
			_, err = e.process(ctx, row)
		}
		e.mu.Unlock()
		if err != nil && !errors.Is(err, store.NotFound) {
			e.Telemetry.ReconcileError(ctx, "command")
			slog.Warn("request reconciliation", "key", key, "error", safe(err))
		}
	}
	e.tickTargets(ctx, targets)
	// Read metadata outside the admission lock. Recheck the whole batch
	// with one lock acquisition so thousands of parked gates don't queue
	// behind thousands of concurrent submissions. A later change wakes us.
	if versions := store.IndexTargets(ctx, e.DB, idle).Versions; len(versions) > 0 {
		e.mu.Lock()
		now := e.now()
		idle = slices.DeleteFunc(idle, func(id string) bool {
			row, ok := versions[id]
			return ok && e.active[id].parked(row, now)
		})
		e.mu.Unlock()
	}
	e.tickTargets(ctx, idle)
}

func (e *Engine) tickTargets(ctx context.Context, targets []string) {
	for _, id := range targets {
		if ctx.Err() != nil {
			return
		}
		e.mu.Lock()
		err := e.tick(ctx, id)
		e.mu.Unlock()
		if err != nil && ctx.Err() == nil {
			e.Telemetry.ReconcileError(ctx, "target")
			slog.Warn("target reconciliation", "target", id, "error", safe(err))
		}
	}
}

func (e *Engine) tick(ctx context.Context, id string) error {
	row, err := e.DB.Get(ctx, store.Targets, id)
	if err != nil {
		return err
	}
	now := e.now()
	slot := e.active[id]
	if slot.parked(row, now) {
		return nil
	}
	var state v.TargetState
	if err = row.Decode(nil, &state); err != nil {
		return err
	}
	ctx = e.Telemetry.Resume(ctx, state.TraceParent)
	r := state.Run
	if r == nil {
		delete(e.waiting, id)
		delete(e.active, id)
		return nil
	}
	if state.Pending != nil || slot.needsProjection || r.Finished() {
		if row, err = e.project(ctx, row, &state); err != nil {
			return err
		}
	}
	if r.Finished() {
		e.retire(r, id)
		return nil
	}
	if r.Repair != nil {
		e.scheduleRepair(ctx, r, now)
		return nil
	}
	before := v.Digest(r)
	if err := e.advanceRun(ctx, r, now); err != nil {
		return err
	}
	if before != v.Digest(r) {
		row, err = e.save(ctx, row, &state)
		if err != nil {
			return err
		}
		if _, err = e.project(ctx, row, &state); err != nil {
			return err
		}
		if r.Finished() {
			e.retire(r, id)
			return nil
		}
		slog.Info("target advanced", "run", r.ID, "revision", r.Revision, "epoch", r.Control.Epoch, "mode", r.Control.Mode, "state", r.State)
	}
	e.active[id] = decisionGate(row, r)
	return e.dispatchAttempts(ctx, r, now)
}

func (e *Engine) advanceRun(ctx context.Context, r *v.Run, now time.Time) error {
	expireAssignment(r, now)
	expireDelegation(r, now)
	for i := range r.Steps {
		a := &r.Steps[i]
		if a.State == v.Started && !a.Sent && !e.running[a.ID] && !canDispatch(r, a, now) {
			freezeAttempt(r, a, now)
		}
	}
	e.checkProtection(r, now)
	e.guardRelease(r, now)
	if r.Control.Mode == v.Draining && len(r.Blockers()) == 0 {
		if err := e.completeHandoff(ctx, r, now); err != nil {
			var fault *v.Error
			if !errors.As(err, &fault) || fault.Status >= 500 {
				return err
			}
			suspend(r, now, fault.Error())
		}
	}

	if r.Control.Mode == v.Managed && !r.Finished() {
		if r.Restore != nil {
			advanceRestore(r, now)
		} else if err := e.advancePlan(ctx, r, now); err != nil {
			return err
		}
	}
	return e.verifyRelease(ctx, r, now)
}

func (e *Engine) advancePlan(ctx context.Context, r *v.Run, now time.Time) error {
	var invalid error
	lookup := func(a *v.Attempt) v.Step {
		s, err := e.step(ctx, r, a)
		if err != nil {
			invalid = err
		}
		return s
	}
	// One target status write can reserve several disjoint attempts.
	for range workflow.MaxParallel {
		if !workflow.Advance(r, now, lookup) || invalid != nil || r.Control.Mode != v.Managed || r.Finished() {
			break
		}
	}
	return invalid
}

// Dispatch only after the target's new attempts have been committed.
func (e *Engine) dispatchAttempts(ctx context.Context, r *v.Run, now time.Time) error {
	for i := range r.Steps {
		a := &r.Steps[i]
		if recheckable(a) {
			if err := e.scheduleProbe(ctx, r, a, now); err != nil {
				return err
			}
			continue
		}
		delete(e.nextProbe, a.ID)
		if a.State != v.Started {
			continue
		}
		if e.running[a.ID] {
			if cancel := e.cancels[a.ID]; cancel != nil && r.Control.Handoff != nil && r.Control.Handoff.CancelActive {
				cancel()
			}
			continue
		}
		work, err := e.item(ctx, r, a)
		if err != nil {
			return err
		}
		e.running[a.ID] = true
		e.workers.Add(1)
		go e.worker(ctx, work)
	}
	return nil
}

func (e *Engine) retire(r *v.Run, id string) {
	delete(e.waiting, id)
	delete(e.active, id)
	delete(e.dirty, id)
	delete(e.nextProbe, r.ID)
	for _, a := range r.Steps {
		delete(e.nextProbe, a.ID)
	}
	for _, name := range r.Revisions {
		e.revisions.Remove(name)
	}
}

func advanceRestore(r *v.Run, now time.Time) {
	x := r.Restore
	if x.State != v.Running {
		return
	}
	for i := len(r.Steps) - 1; i >= 0; i-- {
		a := &r.Steps[i]
		if a.UndoOf == "" {
			continue
		}
		if x.Cursor < len(x.Operations) && a.UndoOf == x.Operations[x.Cursor] {
			switch a.State {
			case v.Started:
				return
			case v.Ready:
				a.Actor, a.Epoch, a.State = x.Actor, r.Control.Epoch, v.Started
				return
			case v.Unknown:
				suspend(r, now, "rollback result unknown: "+a.ID)
				return
			case v.Succeeded:
				x.Cursor++
			default:
				if a.ID != x.RetryOf {
					x.State = v.Failed
					workflow.End(r, v.Failed, now)
					return
				}
			}
		}
		break
	}
	if x.Cursor >= len(x.Operations) {
		x.State = v.Completed
		workflow.End(r, v.Completed, now)
		return
	}
	x.RetryOf = ""
	name := fmt.Sprintf("__restore_%d_%d", x.Cursor, len(r.Steps))
	next := workflow.Start(r, v.Step{ID: name, Action: v.Action{Type: "rollback"}, Timeout: 300}, 1, 1, r.Revision, x.Actor, now)
	next.UndoOf = x.Operations[x.Cursor]
	if strings.HasPrefix(next.UndoOf, "endpoints:") {
		next.Type = "endpoints"
	} else if strings.HasPrefix(next.UndoOf, "ready:") {
		next.Type = "ready"
	} else if strings.HasPrefix(next.UndoOf, "drain:") {
		next.Type = "drain"
	}
	r.Steps = append(r.Steps, next)
}
