package controller

import (
	"context"
	"slices"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/policy"
	"agentcd/internal/workflow"
)

func (e *Engine) preflight(ctx context.Context, req *v.Request) error {
	c := req.Command
	in := c.Input
	if err := validateCommand(c); err != nil {
		return err
	}
	if in.RunID == "" {
		if in.Target == nil || (e.auxiliary(c.Kind) == nil && !slices.Contains([]string{"operation", "release", "manage", "adopt", "repair"}, c.Kind)) {
			return workflow.Invalid("target or runId required")
		}
		req.Target = *in.Target
		if err := workflow.Target(req.Target); err != nil {
			return err
		}
		req.RunID = "run-" + v.RequestName(req.Subject, req.ID)[4:]
	} else {
		r, err := e.readRun(ctx, in.RunID)
		if err != nil {
			return err
		}
		req.Target, req.ExternalTaskID = r.Target, r.ExternalTaskID
		if in.Target != nil && *in.Target != r.Target {
			return workflow.Invalid("target differs from existing run")
		}
	}
	grant, _, err := e.authorizeCommand(ctx, *req)
	if err != nil {
		return err
	}
	if in.Action != nil && in.Action.Type == "job" {
		if grant.Job == nil {
			return v.Err(403, "FORBIDDEN", "missing Job template")
		}
		req.TemplateDigest = v.Digest(grant.Job)
	}
	return nil
}

// Take a new policy snapshot on each call, including replay of pending requests.
// Return the action grant for pinning the Job template at admission.
func (e *Engine) authorizeCommand(ctx context.Context, req v.Request) (policy.Grant, string, error) {
	auth, err := e.readAccess(ctx, req.Subject, req.Target)
	if err != nil {
		return policy.Grant{}, "", err
	}
	action := v.Action{Type: req.Command.Kind}
	if action.Type == "inboxAck" || action.Type == "unsubscribe" {
		action.Type = "subscribe"
	}
	if action.Type == "review" || action.Type == "vote" {
		action.Type = "approve"
		if req.Command.Input.Mode == "withdraw" {
			action.Type = "propose"
		}
	}
	if action.Type == "register" {
		action.Image = req.Command.Input.Image
	}
	grant, err := auth.Check(ctx, req.Subject, req.Target, action)
	if err != nil {
		return policy.Grant{}, "", err
	}

	in := req.Command.Input
	var actionGrant policy.Grant
	if in.Action != nil {
		if err := workflow.Action(*in.Action); err != nil {
			return actionGrant, "", err
		}
		actionGrant, err = auth.Check(ctx, req.Subject, req.Target, *in.Action)
		if err != nil {
			return actionGrant, "", err
		}
	}
	if in.CancelActive {
		if _, err = auth.Check(ctx, req.Subject, req.Target, v.Action{Type: "cancelActive"}); err != nil {
			return actionGrant, "", err
		}
	}
	if name := controlPermission(in); name != "" {
		_, err = auth.Check(ctx, req.Subject, req.Target, v.Action{Type: name})
	}
	return actionGrant, grant.Version, err
}
