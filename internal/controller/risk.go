package controller

import (
	"log/slog"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/workflow"
)

func (e *Engine) notifyIncident(r *v.Run) {
	i := r.Release.Incident
	slog.Warn("release incident recorded", "run", r.ID, "target", r.Target.String(), "step", i.StepID, "code", i.Code, "action", i.Action, "openedAt", i.At)
	if e.Notice != nil {
		e.Notice(r.ID)
	}
}

// Only execution failures and the durable decision clock can trip a release.
// Resolve in-flight writes through the usual handoff before starting recovery.
func (e *Engine) trip(r *v.Run, now time.Time, step, code, reason string) {
	if !protecting(r) {
		return
	}
	action := r.Release.Risk.OnBreach
	if code == "DECISION_TIMEOUT" {
		action = r.Release.Risk.OnDecisionTimeout
	}
	if len(workflow.RestoreOrder(r)) == 0 {
		action = "pause"
	}
	r.Release.Incident = &v.Incident{Action: action, StepID: step, At: now, Code: code, Reason: reason}
	r.Release.Result = "Blocked"
	r.Event(now, "agentcd", "circuitOpened", "", code+" on "+step)
	r.History[len(r.History)-1].Reason = reason
	to := v.Suspended
	if action == "rollback" {
		to = "rollback"
	}
	workflow.Drain(r, to, r.Subject, "circuit opened: "+code)
	r.State = v.Paused
}

func (e *Engine) guardRelease(r *v.Run, now time.Time) {
	if !protecting(r) {
		return
	}
	for i := len(r.Steps) - 1; i >= 0; i-- {
		a := &r.Steps[i]
		if a.Manual || a.UndoOf != "" {
			continue
		}
		if a.State == v.Failed && a.RetryAt == nil {
			e.trip(r, now, a.StepID, "STEP_FAILED", a.Code+" "+a.Message)
		}
		return
	}
}
