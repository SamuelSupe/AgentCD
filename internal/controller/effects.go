package controller

import (
	"slices"

	v "agentcd/api/v1alpha1"
)

// The effect declaration is frozen with the dispatch checkpoint. Record
// even failed/unknown outcomes because external changes can be partial.
// At most three effect types times two reversibility classes survive in
// target status. Reconciliation updates the latest receipt, not the count.
func recordExternalEffects(before *v.Run, state *v.TargetState) {
	r := state.Run
	if r == nil {
		return
	}
	for i := range r.Steps {
		a := &r.Steps[i]
		if !trackedEffect(a) {
			continue
		}
		if before != nil && before.ID == r.ID {
			if prev := before.Find(a.ID); prev != nil && prev.State == a.State && prev.Sent && prev.Evidence == a.Evidence {
				continue
			}
		}
		state.RollbackLimits = updateLimit(state.RollbackLimits, r.ID, a)
		if r.Release != nil {
			r.Release.RollbackLimits = slices.Clone(state.RollbackLimits)
		}
	}
}

// A standalone operation has no release record. Its compact command and
// context still describe the effects of this run, never a newer target head.
func runLimits(r *v.Run) []v.RollbackLimit {
	if r.Release != nil {
		return r.Release.RollbackLimits
	}
	var limits []v.RollbackLimit
	for i := range r.Steps {
		a := &r.Steps[i]
		if trackedEffect(a) {
			limits = updateLimit(limits, r.ID, a)
		}
	}
	return limits
}

func trackedEffect(a *v.Attempt) bool {
	return a.Job != nil && a.Sent && a.Job.Effect.Type != "" && a.Job.Effect.Type != "none" && (a.State == v.Unknown || operationTerminal(a.State))
}

func updateLimit(limits []v.RollbackLimit, run string, a *v.Attempt) []v.RollbackLimit {
	x := a.Job.Effect
	idx := slices.IndexFunc(limits, func(l v.RollbackLimit) bool { return l.Type == x.Type && l.Reversibility == x.Reversibility })
	if idx < 0 {
		idx = len(limits)
		limits = append(limits, v.RollbackLimit{Type: x.Type, Reversibility: x.Reversibility})
	}
	limit := &limits[idx]
	if limit.OperationID != a.ID {
		limit.Count++
	}
	limit.RunID, limit.OperationID, limit.Template, limit.Status, limit.ReceiptRecorded = run, a.ID, a.Job.Template, a.State, a.Evidence != ""
	return limits
}
