package controller

import (
	"context"
	"errors"
	"strings"

	v "agentcd/api/v1alpha1"
)

// Reserve room for in-flight results, handoff receipts and the inverse of every
// mutation that might have reached the target. A small forward change can have
// a large preimage. Accounting only for the current CR can strand rollback.
func (e *Engine) checkCapacity(ctx context.Context, state v.TargetState) error {
	const finishMargin = 64 << 10
	remaining := maxState - finishMargin - v.Size(state)
	if r := state.Run; r != nil {
		if r.Restore == nil {
			remaining -= forwardReserve(r)
		} else if r.Control.Mode == v.Delegated {
			// The rollback already owns a fixed sequence. Independent actions
			// must leave room for the unfinished suffix, even after a restart.
			source, err := e.restoreSource(ctx, r)
			if err != nil {
				return err
			}
			reserve, err := restoreReserve(r, source)
			if err != nil {
				return err
			}
			remaining -= reserve
		}
	}
	if remaining < 0 {
		return v.Err(422, "STATE_LIMIT", "insufficient space for durable operation and rollback evidence")
	}
	return nil
}

const envelope = 2048

func forwardReserve(r *v.Run) int {
	bytes := 0
	if r.Release != nil && r.Release.Strategy == "canary" {
		bytes += v.MaxResult + envelope
	}
	readiness := make(map[v.Resource]bool)
	reserve := func(op *v.Operation) {
		c := op.Change
		if c == nil || (op.State != v.Started && op.State != v.Succeeded && op.State != v.Unknown) {
			return
		}
		// The inverse includes the same snapshot and a new operation envelope.
		bytes += v.Size(c) + envelope
		if c.Drain != nil {
			bytes += v.MaxResult + envelope
		}
		if c.Resource.Kind == "Deployment" && !c.Created && !readiness[c.Resource] {
			readiness[c.Resource] = true
			bytes += v.MaxResult + envelope
		}
	}
	for i := range r.Steps {
		a := &r.Steps[i]
		reserve(&a.Operation)
	}
	return bytes
}

func (e *Engine) restoreSource(ctx context.Context, r *v.Run) (*v.Run, error) {
	if r.Restore == nil || r.Restore.SourceRunID == "" {
		return r, nil
	}
	return e.archivedRun(ctx, r.Target, r.Restore.SourceRunID)
}

func restoreReserve(r, source *v.Run) (int, error) {
	x := r.Restore
	if x.Cursor < 0 || x.Cursor > len(x.Operations) {
		return 0, errors.New("invalid rollback cursor")
	}
	done := map[string]bool{}
	for _, a := range r.Steps {
		if a.UndoOf != "" && a.State == v.Succeeded {
			done[a.UndoOf] = true
		}
	}
	bytes := 0
	for _, ref := range x.Operations[x.Cursor:] {
		if done[ref] {
			continue
		}
		if strings.HasPrefix(ref, "ready:") || strings.HasPrefix(ref, "drain:") || strings.HasPrefix(ref, "endpoints:") {
			bytes += v.MaxResult + envelope
			continue
		}
		op := source.Operation(ref)
		if op == nil || op.Change == nil {
			return 0, errors.New("missing rollback source")
		}
		bytes += v.Size(op.Change) + envelope
	}
	return bytes, nil
}
