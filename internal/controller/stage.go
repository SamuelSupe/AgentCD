package controller

import (
	v "agentcd/api/v1alpha1"
	"agentcd/internal/workflow"
)

// Report the applied configuration and Kubernetes acknowledgement for the
// open gate. A configured weight makes no assertion about served requests.
func stageContext(out map[string]any, r *v.Run) {
	rel := r.Release
	if rel == nil || r.Restore != nil || r.Finished() || rel.Incident != nil {
		return
	}
	for _, gate := range r.Steps {
		if gate.Type != "decision" || gate.State != v.Waiting || gate.Manual {
			continue
		}
		i := workflow.Index(r.Plan, gate.StepID)
		if i < 1 {
			return
		}
		ready := workflow.Latest(r, r.Plan.Steps[i-1].ID)
		if !workflow.Done(ready) || ready.EndedAt == nil {
			return
		}
		weight := 100
		stage := rel.Strategy
		if rel.Stable == nil {
			stage = "bootstrap"
		} else if stage == "canary" {
			if i < 2 {
				return
			}
			tr := r.Plan.Steps[i-2].Action.Traffic
			if tr == nil || tr.Percent == nil {
				return
			}
			weight = *tr.Percent
		}
		out["stage"], out["configuredTrafficPercent"] = stage, weight
		out["decisionDeadline"] = gate.Deadline
		out["stageReadyAt"] = ready.EndedAt
		if ready.Type == "routeReady" {
			out["routeAcceptedAt"] = ready.EndedAt
		}
		return
	}
}
