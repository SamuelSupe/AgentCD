package controller

import (
	"context"
	"errors"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/store"
)

// Recover repairs command projections before a fresh command may be accepted.
// In-flight operations have durable dispatch markers and are reattached by Tick.
func (e *Engine) Recover(ctx context.Context) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	err := store.Walk(ctx, e.DB, store.Targets, func(row store.Record) error {
		return e.indexRecoveredTarget(ctx, row)
	})
	if err != nil {
		return err
	}
	err = store.Walk(ctx, e.DB, store.Requests, func(row store.Record) error {
		var s v.RequestState
		if err := row.Decode(nil, &s); err != nil {
			return err
		}
		if s.State == "" || s.State == "Pending" {
			e.pending[row.Name] = true
			if _, err := e.process(ctx, row); err != nil {
				var problem *v.Error
				if !errors.As(err, &problem) || problem.Status >= 500 {
					return err
				}
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	for name := range e.active {
		if err = e.recoverTarget(ctx, name); err != nil {
			return err
		}
		e.dirty[name] = true
	}
	if err = e.recoverClaims(ctx); err != nil {
		return err
	}
	e.notify()
	return nil
}

// Before admitting commands, probe every dispatch with possible side effects.
// Long-running Jobs are reattached without waiting for the script to finish.
func (e *Engine) recoverTarget(ctx context.Context, name string) error {
	row, err := e.DB.Get(ctx, store.Targets, name)
	if err != nil {
		return err
	}
	var state v.TargetState
	if err = row.Decode(nil, &state); err != nil {
		return err
	}
	r := state.Run
	if r == nil || r.Finished() || r.Repair != nil {
		return nil
	}
	before := v.Digest(r)
	now := e.now()
	expireDelegation(r, now)
	for i := range r.Steps {
		a := &r.Steps[i]
		if (a.State != v.Started || !a.Sent) && !recheckable(a) {
			continue
		}
		w, err := e.item(ctx, r, a)
		if err != nil {
			return err
		}
		if w.Step.Action.ReadOnly() {
			continue
		}
		op := e.probe(ctx, w)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		recordProbe(r, a, w.Step, op, now)
		if recheckable(a) {
			e.nextProbe[a.ID] = now.Add(recheckInterval)
		}
	}
	if before == v.Digest(r) {
		return nil
	}
	row, err = e.save(ctx, row, &state)
	if err != nil {
		return err
	}
	_, err = e.project(ctx, row, &state)
	return err
}

func (e *Engine) indexRecoveredTarget(ctx context.Context, row store.Record) error {
	if row.Name == watermark {
		var mark v.TargetState
		if err := row.Decode(nil, &mark); err != nil {
			return err
		}
		if mark.RestoredAt != nil && mark.RestoredAt.After(e.RestoreFloor) {
			e.RestoreFloor = *mark.RestoredAt
		}
		return nil
	}
	var state v.TargetState
	if err := row.Decode(nil, &state); err != nil {
		return err
	}
	e.trackDelivery(row.Name, &state.Feed)
	if standardLane.due(&state.Feed) || incidentLane.due(&state.Feed) {
		var t v.Target
		if err := row.Decode(&t, nil); err != nil || t.ID() != row.Name {
			return errors.New("invalid event target")
		}
		e.queueDeliveries(t, &state.Feed)
	}
	if len(state.AdoptionClaims) > 0 {
		var err error
		if row, err = e.clearAdoption(ctx, row, &state); err != nil {
			return err
		}
	}
	if state.Run != nil || state.Pending != nil {
		if _, err := e.project(ctx, row, &state); err != nil {
			return err
		}
	}
	if state.Run == nil || state.Run.Finished() {
		return nil
	}
	e.active[row.Name] = targetSchedule{}
	e.trackGate(row.Name, state.Run)
	for i := range state.Run.Steps {
		a := &state.Run.Steps[i]
		if a.State == v.Started || a.State == v.Waiting || a.State == v.Ready {
			if _, err := e.step(ctx, state.Run, a); err != nil {
				return err
			}
		}
	}
	return nil
}
