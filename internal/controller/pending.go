package controller

import (
	"context"
	"errors"
	"strings"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/contract"
	"agentcd/internal/store"
	"agentcd/internal/workflow"
)

// Pending is a live projection, never a second queue. Acknowledging a delivery
// cannot discharge a gate, an outstanding effect or a recovery obligation.
func (e *Engine) Pending(ctx context.Context, who string, target *v.Target, after string, limit int) (map[string]any, error) {
	if limit == 0 {
		limit = 20
	}
	ns, app, _ := strings.Cut(after, ".")
	if limit < 1 || limit > contract.MaxPageSize || after != "" && (target != nil || workflow.Target(v.Target{Namespace: ns, App: app}) != nil) {
		return nil, v.Err(400, "INVALID_PAGE", "pending work uses a fleet target cursor only")
	}
	if target == nil {
		return e.inboxPage(ctx, who, "", after, limit, "pending")
	}
	if err := workflow.Target(*target); err != nil {
		return nil, err
	}
	if err := e.readable(ctx, who, *target); err != nil {
		return nil, err
	}
	if _, err := e.authorize(ctx, who, *target, "subscribe"); err != nil {
		return nil, err
	}
	items := []map[string]any{}
	_, s, err := e.target(ctx, *target, false)
	if err != nil && !errors.Is(err, store.NotFound) {
		return nil, err
	}
	if pending := e.pendingWork(&s); len(pending) > 0 {
		items = append(items, map[string]any{"target": *target, "pending": pending})
	}
	return map[string]any{"items": items}, nil
}

func (e *Engine) pendingWork(s *v.TargetState) []v.PendingWork {
	var out []v.PendingWork
	// A later healthy inspection can clear failed repair work without
	// rewriting the failed run's immutable conclusion.
	if s.Run == nil || s.Run.Repair == nil || !s.Run.Finished() || s.FailedRepair != "" {
		out = runWork(s.Run, e.now())
		for i := range out {
			out[i].ExternalTaskID = s.Run.ExternalTaskID
		}
	}
	if a := s.Approval; a != nil {
		if status := approvalStatus(a, e.now()); status == "Pending" || status == "Approved" {
			out = append(out, v.PendingWork{Type: "approval", Status: status, Digest: a.Digest, Deadline: &a.Deadline})
		}
	}
	if app := s.Application; app != nil {
		if id := app.RecoveryRun; id != "" && (s.Run == nil || id != s.Run.ID) {
			out = append(out, v.PendingWork{Type: "recovery", RunID: id, Status: "RecoveryRequired"})
		}
		if x := s.Inspection; x != nil && app.Generation == x.Generation && app.Mode == "active" && x.Mode != "ignore" && (s.Run == nil || s.Run.Finished()) {
			switch {
			case s.OpenDrift != "" || x.Status == "Drifted":
				out = append(out, v.PendingWork{Type: "drift", Digest: s.OpenDrift, Status: x.Status, RunID: x.StableRunID, Code: x.Blocked})
			case x.Status == "Unhealthy" || x.Status == "Unknown":
				out = append(out, v.PendingWork{Type: "health", Status: x.Status, RunID: x.StableRunID, Code: x.Blocked})
			}
		}
	}
	return out
}

func runWork(r *v.Run, now time.Time) []v.PendingWork {
	var out []v.PendingWork
	if r == nil {
		return out
	}
	if r.Finished() {
		if r.Release != nil && r.Release.Result == "RecoveryRequired" || r.Restore != nil && r.Restore.State == v.Failed || r.Repair != nil && r.State != v.Completed {
			out = append(out, v.PendingWork{Type: "recovery", RunID: r.ID, Status: "RecoveryRequired"})
		}
		return out
	}
	for i := range r.Steps {
		a := &r.Steps[i]
		if a.State == v.Unknown {
			out = append(out, v.PendingWork{Type: "resolution", RunID: r.ID, OperationID: a.ID, StepID: a.StepID, Iteration: a.Iteration, Status: a.State, Code: a.Code})
		}
	}
	if len(out) > 0 {
		return out
	}
	// In delegated mode the holder must wait for its submitted operation
	// before the next handback or independent write can be offered.
	if r.Control.Mode == v.Delegated && len(r.Blockers()) > 0 {
		return out
	}
	if r.Control.Mode == v.Suspended || r.Control.Mode == v.Delegated {
		work := v.PendingWork{Type: "intervention", RunID: r.ID, Status: r.Control.Mode, Deadline: r.Control.LeaseUntil}
		if r.Release != nil && r.Release.Protection != nil && r.Release.Incident == nil && (work.Deadline == nil || r.Release.Protection.Deadline.Before(*work.Deadline)) {
			work.Deadline = &r.Release.Protection.Deadline
		}
		if r.Control.Reason == "delegation expired" || r.Control.LeaseUntil != nil && !now.Before(*r.Control.LeaseUntil) {
			work.Code = "LEASE_EXPIRED"
		}
		return append(out, work)
	}
	if r.Control.Mode == v.Draining || r.Restore != nil || r.Release != nil && r.Release.Incident != nil {
		return out
	}
	for i := range r.Steps {
		a := &r.Steps[i]
		if !openDecision(a, now) {
			continue
		}
		out = append(out, v.PendingWork{Type: "decision", RunID: r.ID, StepID: a.StepID, Iteration: a.Iteration, Status: a.State, Deadline: a.Deadline})
	}
	return out
}
