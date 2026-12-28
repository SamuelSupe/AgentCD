package controller

import (
	"context"
	"slices"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/workflow"
)

func conflict(r *v.Run, code, why string) *v.Error {
	p := v.Err(409, code, "%s", why)
	if r != nil {
		p.Revision = r.Revision
		p.Epoch = r.Control.Epoch
		if code == "REVISION_CONFLICT" {
			p.CurrentPlan = &r.Plan
		}
	}
	return p
}

func (e *Engine) transition(ctx context.Context, state *v.TargetState, req v.Request, result *v.RequestState) error {
	c := req.Command
	in := c.Input
	r := state.Run
	actor := req.Subject
	now := e.now()
	if in.Action != nil && in.Action.Type == "job" && state.Application != nil && state.Application.Mode != "active" {
		return v.Err(409, "APP_INACTIVE", "template Jobs require an active application")
	}
	if in.RunID == "" {
		return e.startRun(ctx, state, req, now)
	}
	if r == nil || r.ID != in.RunID {
		return conflict(r, "RUN_INACTIVE", "run is no longer current for this target")
	}
	if r.Repair != nil {
		return conflict(r, "MANAGED_REPAIR", "a stable repair cannot be revised or redirected")
	}
	if in.BaseRevision != r.Revision {
		return conflict(r, "REVISION_CONFLICT", "baseRevision does not match the active plan")
	}
	if in.Epoch != r.Control.Epoch {
		return conflict(r, "CONTROL_CHANGED", "controlEpoch has changed")
	}
	if r.Release != nil {
		if err := releaseCommand(r, in); err != nil {
			return err
		}
	}
	// Renew and drain replace the lease on r. Keep the original authority
	// until all policy, evidence and remaining-plan checks have finished.
	prior := r.Control
	checkLease := func(at time.Time) error {
		if protectionDue(r, at) && in.Control != "resolve" && in.Control != "rollback" && c.Kind != "vote" {
			e.queueTarget(r.Target.ID())
			return conflict(r, "DECISION_STALE", "release decision or hold deadline elapsed")
		}
		if prior.Mode == v.Delegated && prior.LeaseUntil != nil && !at.Before(*prior.LeaseUntil) {
			e.queueTarget(r.Target.ID())
			return conflict(r, "CONTROL_CHANGED", "delegation expired")
		}
		return nil
	}
	if err := checkLease(now); err != nil {
		return err
	}
	if c.Kind == "vote" {
		return e.reviewGate(ctx, r, req)
	}
	if c.Kind == "coordinate" {
		return e.coordinate(ctx, r, req)
	}
	// Resolving an unknown outcome cannot wait for a new claim: such
	// outcomes block claims. The current resolver and resolve grant are
	// independently checked below, including after a lease expires.
	requireClaim := prior.Assignment != nil && !r.Finished() && prior.Mode != v.Draining &&
		in.Control != "resolve" && in.Control != "takeover" && in.Control != "rollback" &&
		in.Decision != "rollback" && (in.Action == nil || in.Action.Type != "rollback")
	if requireClaim {
		if !assigned(prior, now) || prior.Assignment.Owner != actor {
			return conflict(r, "ASSIGNMENT_CHANGED", "claim this run first or request an authorized takeover")
		}
		if _, err := e.authorize(ctx, actor, r.Target, "coordinate"); err != nil {
			return err
		}
	}
	if err := e.controlRun(ctx, r, req, result); err != nil {
		return err
	}
	now = e.now()
	if err := checkLease(now); err != nil {
		return err
	}
	if requireClaim && !assigned(prior, now) {
		return conflict(r, "ASSIGNMENT_CHANGED", "claim expired during command checks")
	}
	return nil
}

func (e *Engine) controlRun(ctx context.Context, r *v.Run, req v.Request, result *v.RequestState) error {
	c, actor, now := req.Command, req.Subject, e.now()
	in, ctrl := c.Input, &r.Control
	if in.Control == "resolve" {
		if !authorizedResolver(r, actor) {
			return conflict(r, "CONTROL_CHANGED", "the caller cannot resolve this operation")
		}
		if h := ctrl.Handoff; h != nil && h.To == v.Delegated && h.Subject == actor && ctrl.Holder != actor {
			if _, err := handoffGrant(ctx, e.Policy, r); err != nil {
				return err
			}
		}
		return e.resolve(ctx, r, in, actor)
	}
	if ctrl.Mode == v.Draining {
		if extra, ok := expiryTakeover(r, actor); in.Control == "takeover" && ok {
			for _, action := range extra {
				if _, err := e.authorize(ctx, actor, r.Target, action); err != nil {
					return err
				}
			}
			ctrl.Holder = ""
			beginHandoff(r, req, v.Delegated, "takeover after expiry")
			ctrl.Handoff.Required = append(ctrl.Handoff.Required, extra...)
			return nil
		}
		return conflict(r, "CONTROL_CHANGED", "handoff is in progress")
	}
	rollback := in.Control == "rollback" || (in.Action != nil && in.Action.Type == "rollback")
	if r.Finished() && !rollback {
		return conflict(r, "RUN_FINISHED", "run has ended")
	}
	if ctrl.Holder != actor && in.Control != "takeover" {
		return conflict(r, "CONTROL_CHANGED", "the caller is not the current controller")
	}
	if c.Kind == "operation" && ctrl.Mode != v.Delegated {
		return conflict(r, "CONTROL_REQUIRED", "take over the run before submitting an independent operation")
	}
	if r.Restore != nil && r.Restore.State == v.Running && c.Kind != "operation" && !slices.Contains([]string{"takeover", "pause", "cancel", "handback", "resume", "renew"}, in.Control) {
		return conflict(r, "ROLLBACK_ACTIVE", "rollback is already active")
	}
	if rollback {
		return requestRollback(r, req)
	}
	switch c.Kind {
	case "operation":
		return startManual(r, req, result, now)
	case "decide":
		return e.applyDecision(ctx, r, req, now)
	}
	return e.applyControl(ctx, r, req, now)
}

func (e *Engine) applyControl(ctx context.Context, r *v.Run, req v.Request, now time.Time) error {
	in, ctrl, actor := req.Command.Input, &r.Control, req.Subject
	switch in.Control {
	case "takeover":
		if ctrl.Mode == v.Delegated && actor == ctrl.Holder {
			return conflict(r, "CONTROL_CHANGED", "already delegated, use renew")
		}
		// Capture the requirement before draining changes the control mode.
		replace := ctrl.Mode == v.Delegated || assigned(*ctrl, now) && ctrl.Assignment.Owner != actor
		if replace {
			if _, err := e.authorize(ctx, actor, r.Target, "replace"); err != nil {
				return err
			}
		}
		beginHandoff(r, req, v.Delegated, "takeover")
		if replace {
			ctrl.Handoff.Required = append(ctrl.Handoff.Required, "replace")
		}
	case "renew":
		if ctrl.Mode != v.Delegated {
			return conflict(r, "CONTROL_CHANGED", "no live delegation to renew")
		}
		until := now.Add(lease(in.LeaseSeconds))
		ctrl.LeaseUntil = &until
	case "pause", "cancel":
		to := v.Suspended
		if in.Control == "cancel" {
			to = "cancel"
		}
		beginHandoff(r, req, to, in.Control)
	case "handback", "resume":
		if (in.Control == "handback" && ctrl.Mode != v.Delegated) || (in.Control == "resume" && ctrl.Mode != v.Suspended) {
			return conflict(r, "CONTROL_CHANGED", "not in the required mode for "+in.Control)
		}
		if err := e.checkResume(ctx, e.Policy, actor, r, in.ResumeAt); err != nil {
			return err
		}
		beginHandoff(r, req, v.Managed, in.Control)
		ctrl.Handoff.ResumeAt = in.ResumeAt
	default:
		return workflow.Invalid("unknown control")
	}
	return nil
}

func requestRollback(r *v.Run, req v.Request) error {
	if r.Release != nil && r.Restore == nil && r.Release.PromotedAt != nil && r.Finished() {
		if r.Release.Stable == nil {
			return conflict(r, "NO_PREVIOUS_VERSION", "bootstrap has no previous stable version")
		}
		// A reversal must be a new history entry. Reopening the original
		// promotion would overwrite the result attached to its request ID.
		return conflict(r, "RELEASE_PROMOTED", "use release_rollback with target and sourceRunId="+r.ID)
	}
	if r.Restore != nil && r.Restore.State != v.Failed {
		return conflict(r, "ROLLBACK_ACTIVE", "a rollback is already active or complete")
	}
	if r.Restore == nil && len(workflow.RestoreOrder(r)) == 0 {
		return conflict(r, "NO_ROLLBACK", "there are no recorded application changes to restore")
	}
	r.EndedAt = nil
	r.State = v.Running
	beginHandoff(r, req, "rollback", "requested rollback")
	return nil
}
