package controller

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/store"
	"agentcd/internal/workflow"
)

func (e *Engine) target(ctx context.Context, t v.Target, create bool) (store.Record, v.TargetState, error) {
	var state v.TargetState
	rec, err := e.DB.Get(ctx, store.Targets, t.ID())
	if create && errors.Is(err, store.NotFound) {
		rec, err = store.Ensure(ctx, e.DB, store.Targets, t.ID(), t)
	}
	if err != nil {
		return rec, state, err
	}
	err = decodeTarget(rec, t, &state)
	if err == nil && state.Run != nil && state.Run.Target != t {
		err = errors.New("current run target mismatch")
	}
	return rec, state, err
}

func decodeTarget(rec store.Record, t v.Target, status any) error {
	var actual v.Target
	if err := rec.Decode(&actual, status); err != nil {
		return err
	}
	if actual != t {
		return errors.New("target identity mismatch")
	}
	return nil
}

func (e *Engine) save(ctx context.Context, rec store.Record, state *v.TargetState) (store.Record, error) {
	var before v.TargetState
	if err := rec.Decode(nil, &before); err != nil {
		return rec, err
	}
	if state.Run != nil {
		armProtection(state.Run, e.now())
	}
	if err := commitRelease(before.Run, state); err != nil {
		return rec, err
	}
	recordExternalEffects(before.Run, state)
	recordConclusion(state, e.now())
	changed := stampChanges(before.Run, state.Run)
	if changed {
		if err := e.recordTransitions(ctx, before.Run, state); err != nil {
			return rec, err
		}
	}
	// The target may commit even when the response is lost. Keep it in
	// reconciliation until its WorkflowRun has caught up, including idle gates.
	if state.Run != nil {
		e.active[rec.Name] = targetSchedule{needsProjection: true}
	}
	updated, err := e.updateTarget(ctx, rec, *state, before.Feed.Sequence)
	if err == nil {
		e.trackGate(rec.Name, state.Run)
		e.Telemetry.Committed(ctx, before.Run, state.Run)
	}
	if err == nil && changed {
		e.broadcast(state.Run.ID)
		if before.Run != nil && before.Run.ID != state.Run.ID {
			e.broadcast(before.Run.ID)
		}
	}
	return updated, err
}

func (e *Engine) trackGate(id string, r *v.Run) {
	if !e.Telemetry.HasMetrics() {
		return
	}
	if r != nil && !r.Finished() && r.State == v.WaitingDecision {
		e.waiting[id] = true
	} else {
		delete(e.waiting, id)
	}
}

// project never removes the target receipt until both derived records are
// durable. Repeated projection after an ambiguous status update is harmless.
func (e *Engine) project(ctx context.Context, rec store.Record, state *v.TargetState) (store.Record, error) {
	run := state.Run
	auxiliary := state.Pending != nil && state.Pending.CatalogRun != nil
	if auxiliary {
		run = state.Pending.CatalogRun
	}
	if run == nil {
		return rec, nil
	}
	if state.Pending != nil && run.Release != nil && run.Release.Result == "Adopted" {
		if err := e.confirmAdoption(ctx, run); err != nil {
			return rec, err
		}
	}
	ref := v.RunRef{ID: run.ID, Target: run.Target, Subject: run.Subject}
	row, err := e.DB.Get(ctx, store.Runs, run.ID)
	if errors.Is(err, store.NotFound) {
		row, err = store.Ensure(ctx, e.DB, store.Runs, run.ID, ref)
	}
	if err != nil {
		return rec, err
	}
	var owner v.RunRef
	if err = row.Decode(&owner, nil); err != nil {
		return rec, err
	}
	if owner != ref {
		return rec, errors.New("run identity mismatch")
	}
	e.runTargets.Add(run.ID, run.Target)
	if err = e.projectRun(ctx, row, run); err != nil {
		return rec, err
	}
	// Include the equal projection path. A lost status response can leave a
	// committed incident without an enqueue in this process.
	if run.Release != nil && run.Release.Incident != nil && run.Release.Candidate.RunID == run.ID {
		if _, ok := e.announced.Get(run.ID); !ok {
			e.notifyIncident(run)
			e.announced.Add(run.ID, true)
		}
	}
	if receipt := state.Pending; receipt != nil {
		req, err := e.DB.Get(ctx, store.Requests, receipt.Name)
		if err != nil {
			return rec, err
		}
		var prior v.RequestState
		if err = req.Decode(nil, &prior); err != nil {
			return rec, err
		}
		switch prior.State {
		case "", "Pending":
			if _, err = e.DB.Update(ctx, store.Requests, req, receipt.Result); err != nil {
				return rec, err
			}
		case "Applied":
			if prior != receipt.Result {
				return rec, errors.New("inconsistent command receipt")
			}
		default:
			return rec, errors.New("unexpected command receipt state")
		}
		// Only the receipt changes. Re-stamping the just-saved run can see
		// int vs float64 or nil vs empty slices after a JSON round trip.
		cleared := *state
		cleared.Pending = nil
		updated, err := e.DB.Update(ctx, store.Targets, rec, cleared)
		if err != nil {
			return rec, err
		}
		delete(e.pending, req.Name)
		state.Pending = nil
		rec = updated
	}
	if _, active := e.active[rec.Name]; active && !auxiliary {
		e.active[rec.Name] = targetSchedule{}
	}
	return rec, nil
}

// A Kubernetes API server can reorder object keys. Compare normalized JSON
// when necessary so a valid projection is neither rewritten nor renotified.
func (e *Engine) projectRun(ctx context.Context, row store.Record, run *v.Run) error {
	want, err := json.Marshal(run)
	if err != nil {
		return err
	}
	if bytes.Equal(row.Status, want) {
		return nil
	}
	var recorded v.Run
	if err = row.Decode(nil, &recorded); err == nil && recorded.Sequence == run.Sequence {
		got, err := json.Marshal(&recorded)
		if err != nil {
			return err
		}
		if bytes.Equal(got, want) {
			return nil
		}
	}
	if _, err = e.DB.Update(ctx, store.Runs, row, run); err != nil {
		return err
	}
	return nil
}

// The WorkflowRun CRD makes spec immutable. Only remember the address.
// Every read still loads the authoritative state and checks permissions.
func (e *Engine) runTarget(ctx context.Context, id string) (v.Target, error) {
	if !workflow.Name(id) {
		return v.Target{}, v.Err(400, "INVALID_RUN", "invalid run ID")
	}
	if target, ok := e.runTargets.Get(id); ok {
		return target.(v.Target), nil
	}
	row, err := e.DB.Get(ctx, store.Runs, id)
	if err != nil {
		return v.Target{}, err
	}
	var ref v.RunRef
	if err = row.Decode(&ref, nil); err != nil {
		return v.Target{}, err
	}
	if ref.ID != id || workflow.Target(ref.Target) != nil {
		return v.Target{}, errors.New("run reference mismatch")
	}
	e.runTargets.Add(id, ref.Target)
	return ref.Target, nil
}

func (e *Engine) readRun(ctx context.Context, id string) (*v.Run, error) {
	t, err := e.runTarget(ctx, id)
	if err != nil {
		return nil, err
	}
	return e.runAt(ctx, t, id)
}

func (e *Engine) runAt(ctx context.Context, t v.Target, id string) (*v.Run, error) {
	_, state, err := e.target(ctx, t, false)
	if err != nil {
		return nil, err
	}
	if r := state.Run; r != nil && r.ID == id {
		return r, nil
	}
	return e.archivedRun(ctx, t, id)
}

// Read the archive after observing a different head. The original lookup
// may predate the final commit if a new run started between the two reads.
func (e *Engine) archivedRun(ctx context.Context, t v.Target, id string) (*v.Run, error) {
	row, err := e.DB.Get(ctx, store.Runs, id)
	if err != nil {
		return nil, err
	}
	var ref v.RunRef
	var r v.Run
	if err = row.Decode(&ref, &r); err != nil {
		return nil, err
	}
	if r.ID != id || !r.Finished() {
		return nil, store.NotFound
	}
	if ref.ID != id || ref.Target != t || r.Target != t || ref.Subject != r.Subject {
		return nil, errors.New("archived run identity mismatch")
	}
	r.Archived = true
	return &r, nil
}
