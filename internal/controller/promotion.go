package controller

import (
	"context"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/executor"
)

// Enforce the traffic limit at dispatch as well as preview. A decision in
// another run, or one before a more recent route change, cannot be reused.
func (e *Engine) trafficGate(ctx context.Context, t *executor.Task, g *v.TrafficGate) error {
	tr := t.Action.Traffic
	if g == nil || tr == nil || tr.Percent == nil || *tr.Percent <= g.AfterPercent || t.Undo != nil {
		return nil
	}
	_, state, err := e.target(ctx, t.Target, false)
	if err != nil {
		return err
	}
	r := state.Run
	if r == nil || r.Operation(t.Op.ID) == nil {
		return staleWorker
	}
	approved := false
	for i := len(r.Steps) - 1; i >= 0; i-- {
		a := &r.Steps[i]
		if a.ID == t.Op.ID || a.Manual || a.UndoOf != "" || a.State != v.Succeeded {
			continue
		}
		if a.Type == "decision" {
			approved = continued(a)
		}
		if a.Type != "traffic" || a.Change == nil || a.Change.Resource != t.Action.Resource() {
			continue
		}
		if !approved || r.Release == nil {
			break
		}
		if t.Op.Change != nil && (a.Change.UID != t.Op.Change.UID || v.Digest(a.Change.After) != v.Digest(t.Op.Change.Before)) {
			return conflict(r, "RESOURCE_DRIFT", "route no longer matches the approved stage")
		}
		return nil
	}
	return conflict(r, "GATE_REQUIRED", "the preceding HTTPRoute stage needs an external decision")
}
