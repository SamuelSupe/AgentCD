package controller

import (
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/workflow"
)

func seconds(n int) time.Duration { return time.Duration(n) * time.Second }

func protecting(r *v.Run) bool {
	if r.Release == nil || r.Release.Incident != nil || r.Restore != nil || r.Finished() {
		return false
	}
	h := r.Control.Handoff
	return h == nil || h.To != "rollback"
}

// The waiting attempt owns its deadline even while suspended or delegated.
// Outside a gate, a controlled hold after public routing also needs a bound.
func armProtection(r *v.Run, now time.Time) {
	if !protecting(r) {
		return
	}
	rel := r.Release
	var routed string
	for i := len(r.Steps) - 1; i >= 0; i-- {
		a := &r.Steps[i]
		if a.Manual || a.UndoOf != "" {
			continue
		}
		if a.Type == "decision" && a.State == v.Waiting && a.Deadline != nil {
			if p := rel.Protection; p == nil || p.Phase != "review" || p.StepID != a.StepID {
				rel.Protection = &v.Protection{Phase: "review", StepID: a.StepID, StartedAt: a.StartedAt, Deadline: *a.Deadline}
				r.Event(now, "agentcd", "reviewRequired", "", a.StepID+" until "+a.Deadline.Format(time.RFC3339Nano))
			}
			return
		}
		if routed == "" && a.State == v.Succeeded && (a.Type == "traffic" || a.StepID == "switch") {
			routed = a.StepID
		}
	}
	if r.Control.Mode == v.Managed || routed == "" {
		rel.Protection = nil
	} else if p := rel.Protection; p == nil || p.Phase != "hold" {
		until := now.Add(seconds(rel.Risk.DecisionTimeoutSeconds))
		rel.Protection = &v.Protection{Phase: "hold", StepID: routed, StartedAt: now, Deadline: until}
		r.Event(now, "agentcd", "trafficHeld", "", routed+" until "+until.Format(time.RFC3339Nano))
	}
}

func protectionDue(r *v.Run, now time.Time) bool {
	return protecting(r) && r.Release.Protection != nil && !now.Before(r.Release.Protection.Deadline)
}

func (e *Engine) checkProtection(r *v.Run, now time.Time) {
	if !protectionDue(r, now) {
		return
	}
	p := r.Release.Protection
	if p.Phase == "review" {
		a := workflow.Latest(r, p.StepID)
		if a == nil || a.State != v.Waiting {
			return
		}
		a.State, a.Code, a.EndedAt = v.Failed, "DECISION_TIMEOUT", &now
	}
	e.trip(r, now, p.StepID, "DECISION_TIMEOUT", "release decision or controlled hold exceeded its deadline")
}
