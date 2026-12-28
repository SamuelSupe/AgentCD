package controller

import (
	"context"
	"errors"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/store"
	"agentcd/internal/workflow"
)

func (e *Engine) startRun(ctx context.Context, state *v.TargetState, req v.Request, now time.Time) error {
	c, actor, r := req.Command, req.Subject, state.Run
	in := c.Input
	if r != nil && !r.Finished() {
		return conflict(r, "TARGET_BUSY", "the target already has an active run")
	}
	epoch := int64(1)
	if r != nil {
		epoch = r.Control.Epoch + 1
	}
	state.TraceParent = req.TraceParent
	r = &v.Run{ID: req.RunID, ExternalTaskID: in.ExternalTaskID, Subject: actor, Target: req.Target, State: "Queued", Created: now,
		Control: v.Control{Mode: v.Managed, Epoch: epoch, Holder: actor}}
	switch c.Kind {
	case "repair":
		return e.startRepair(ctx, req, state, r)
	case "release":
		return e.startRelease(ctx, req, state, r)
	case "adopt":
		return e.adopt(ctx, req, state, r)
	case "manage":
		return e.manageApplication(ctx, req, state, r)
	}
	return e.startOperation(ctx, state, req, r)
}

func (e *Engine) startOperation(ctx context.Context, state *v.TargetState, req v.Request, r *v.Run) error {
	in := req.Command.Input
	managed, err := e.managedTarget(ctx, req.Target, state)
	if err != nil {
		return err
	}
	if in.Action == nil {
		return workflow.Invalid("a standalone action is required")
	}
	if managed && requiresManagedPlan(*in.Action) {
		return v.Err(409, "MANAGED_APPLICATION", "use release_plan and release_submit for managed writes")
	}
	if state.Application != nil && state.Application.RecoveryRun != "" && in.Action.SourceRunID == "" {
		return v.Err(409, "RECOVERY_REQUIRED", "resolve the previous release first")
	}
	plan := v.Plan{Steps: []v.Step{{ID: "operation", Action: *in.Action, Timeout: in.Timeout, TemplateDigest: req.TemplateDigest}}}

	if in.Action.SourceRunID != "" {
		if err := e.startHistoricalRollback(ctx, state, r, in.Action.SourceRunID, managed); err != nil {
			return err
		}
	}
	state.Run = r
	return e.setPlan(ctx, r, plan, req.Subject)
}

func (e *Engine) startHistoricalRollback(ctx context.Context, state *v.TargetState, r *v.Run, sourceID string, managed bool) error {
	source, err := e.readRun(ctx, sourceID)
	if errors.Is(err, store.NotFound) {
		return v.Err(404, "NOT_FOUND", "rollback source not found")
	}
	if err != nil {
		return err
	}
	if source.Target != r.Target {
		return v.Err(403, "FORBIDDEN", "rollback source belongs to a different application")
	}
	if !source.Finished() || source.Restore != nil || len(source.Blockers()) > 0 {
		return conflict(source, "NO_ROLLBACK", "source run has pending effects or has already entered rollback")
	}
	if managed || source.Release != nil {
		if err = prepareHistoricalRestore(state, r, source); err != nil {
			return err
		}
		// An arbitrarily long chain of reversals can cross retention.
		// Do not install a head whose original run no longer exists.
		if ref := source.Release.Stable; ref != nil && state.Application.Stable != nil && state.Application.Stable.RunID == source.ID {
			previous, err := e.archivedRun(ctx, r.Target, ref.RunID)
			if errors.Is(err, store.NotFound) {
				return conflict(source, "ROLLBACK_EXPIRED", "previous stable run is no longer retained")
			}
			if err != nil {
				return err
			}
			if previous.Release == nil || v.Digest(previous.Release.Candidate) != v.Digest(*ref) {
				return conflict(source, "HISTORY_INCOMPLETE", "previous stable identity is inconsistent")
			}
		}
	}
	ops := workflow.RestoreOrder(source)
	if len(ops) == 0 {
		return conflict(source, "NO_ROLLBACK", "no recorded managed writes to restore")
	}
	r.Restore = &v.Restore{StartedAt: r.Created, SourceRunID: source.ID, Operations: ops, Actor: r.Subject, State: v.Running}
	r.State = v.Running
	return nil
}

func startManual(r *v.Run, req v.Request, result *v.RequestState, now time.Time) error {
	in, actor := req.Command.Input, req.Subject
	if len(r.Blockers()) != 0 {
		return conflict(r, "TARGET_BUSY", "a delegated operation is still in flight")
	}
	if len(r.Steps) >= workflow.MaxAttemptHistory {
		return workflow.Invalid("manual operation history limit reached")
	}
	// Two successive holders may legitimately use the same request ID.
	requestName := v.RequestName(actor, req.ID)
	id := "__manual_" + requestName[4:24]
	step := v.Step{ID: id, Action: *in.Action, Timeout: in.Timeout, TemplateDigest: req.TemplateDigest}
	a := workflow.Start(r, step, 1, 1, r.Revision, actor, now)
	a.Manual = true
	a.RequestName = requestName
	r.Steps = append(r.Steps, a)
	result.OperationID = a.ID
	return nil
}
