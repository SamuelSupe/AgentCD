package controller

import (
	"context"
	"slices"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/policy"
	"agentcd/internal/workflow"
)

func controlPermission(in v.Input) string {
	if in.Control != "" {
		return in.Control
	}
	switch in.Decision {
	case "rollback", "takeover":
		return in.Decision
	case "stop":
		return "cancel"
	}
	return ""
}

// Keep the exact admission path with the drain request. A takeover, a
// decision and an automatic recovery may all have the same destination.
func beginHandoff(r *v.Run, req v.Request, to, reason string) {
	in := req.Command.Input
	required := []string{req.Command.Kind}
	if name := controlPermission(in); name != "" {
		required = append(required, name)
	}
	if req.Command.Kind == "operation" && to == "rollback" {
		required = append(required, "rollback")
	}
	if in.CancelActive {
		required = append(required, "cancelActive")
	}
	workflow.Drain(r, to, req.Subject, reason)
	h := r.Control.Handoff
	h.Required = required
	h.CancelActive = in.CancelActive
	h.LeaseSeconds = in.LeaseSeconds
}

func handoffGrant(ctx context.Context, auth policy.Access, r *v.Run) (policy.Grant, error) {
	h := r.Control.Handoff
	required := h.Required
	if len(required) == 0 {
		// Only automatic recovery and suspension have no caller command.
		switch h.To {
		case "rollback":
			required = []string{"rollback"}
		case v.Suspended:
			// Read access is checked below for every handoff.
		default:
			return policy.Grant{}, workflow.Invalid("missing handoff authority")
		}
	}
	var grant policy.Grant
	var err error
	for _, action := range append([]string{"read"}, required...) {
		grant, err = auth.Check(ctx, h.Subject, r.Target, v.Action{Type: action})
		if err != nil {
			return grant, err
		}
	}
	return grant, nil
}

// An expired lease with an unresolved operation must still admit an authorized resolver.
// Nominating a successor never itself transfers control or clears a blocker.
func expiryTakeover(r *v.Run, actor string) ([]string, bool) {
	h := r.Control.Handoff
	if r.Control.Mode != v.Draining || h == nil {
		return nil, false
	}
	unknown := slices.ContainsFunc(r.Steps, func(a v.Attempt) bool { return a.State == v.Unknown })
	switch h.Reason {
	case "delegation expired":
		if unknown {
			return []string{"resolve"}, true
		}
		return nil, h.To == v.Suspended
	case "takeover after expiry":
		if unknown && h.To == v.Delegated && h.Subject != actor {
			return []string{"resolve", "replace"}, true
		}
	}
	return nil, false
}

func authorizedResolver(r *v.Run, actor string) bool {
	if r.Control.Mode == v.Draining {
		h := r.Control.Handoff
		if h == nil || h.Reason == "delegation expired" {
			return false
		}
		return h.Subject == actor || r.Control.Holder == actor
	}
	return r.Control.Holder == actor
}

// Recheck the cursor and all remaining permissions both before and after draining.
func (e *Engine) checkResume(ctx context.Context, auth policy.Access, actor string, r *v.Run, at *v.Position) error {
	if err := checkResumePosition(r, at); err != nil {
		return err
	}
	return e.checkRemaining(ctx, auth, actor, r)
}

func checkResumePosition(r *v.Run, at *v.Position) error {
	if r.Restore == nil {
		return workflow.CheckResume(r, at)
	}
	if at == nil || at.StepID != "rollback" || at.Iteration != r.Restore.Cursor+1 {
		return workflow.Invalid("resume the rollback at its recorded next item")
	}
	return nil
}

func (e *Engine) checkRemaining(ctx context.Context, auth policy.Access, actor string, r *v.Run) error {
	if r.Restore != nil {
		_, err := auth.Check(ctx, actor, r.Target, v.Action{Type: "rollback"})
		return err
	}
	remaining := v.Plan{Protect: r.Plan.Protect}
	for _, s := range r.Plan.Steps {
		a := workflow.Latest(r, s.ID)
		if workflow.Done(a) {
			continue
		}
		if a != nil && (a.State == v.Ready || a.RetryAt != nil) {
			pinned, err := e.step(ctx, r, a)
			if err != nil {
				return err
			}
			remaining.Steps = append(remaining.Steps, pinned)
			continue
		}
		remaining.Steps = append(remaining.Steps, s)
	}
	return policy.CheckPlan(ctx, auth, actor, r.Target, remaining)
}
