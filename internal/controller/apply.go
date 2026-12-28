package controller

import (
	"context"
	"errors"
	"log/slog"
	"strings"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/store"
	"agentcd/internal/workflow"
)

func (e *Engine) process(ctx context.Context, row store.Record) (v.RequestState, error) {
	var req v.Request
	var result v.RequestState
	if err := row.Decode(&req, &result); err != nil {
		return result, err
	}
	if result.State == "Applied" {
		// Writing the request result and clearing the target receipt are two
		// commits. An idle target has no workflow tick to finish the latter.
		rec, state, err := e.target(ctx, req.Target, false)
		if err != nil {
			return result, err
		}
		if state.Pending != nil && state.Pending.Name == row.Name {
			_, err = e.project(ctx, rec, &state)
			return result, err
		}
	}
	if result.State == "Applied" || result.State == "Rejected" {
		delete(e.pending, row.Name)
		return result, nil
	}
	if req.Digest != v.Digest(req.Command) || row.Name != v.RequestName(req.Subject, req.ID) {
		return result, errors.New("request integrity mismatch")
	}
	rec, state, err := e.target(ctx, req.Target, true)
	if err != nil {
		return result, err
	}
	if len(state.AdoptionClaims) > 0 {
		if rec, err = e.clearAdoption(ctx, rec, &state); err != nil {
			return result, err
		}
	}
	if state.Pending != nil {
		same := state.Pending.Name == row.Name
		result = state.Pending.Result
		if rec, err = e.project(ctx, rec, &state); err != nil {
			return result, err
		}
		if same {
			return result, nil
		}
	}
	result = v.RequestState{State: "Applied"}
	ctx = e.Telemetry.Resume(ctx, req.TraceParent)
	prior := state.Feed.Sequence
	var catalogRun *v.Run
	_, policyVersion, err := e.authorizeCommand(ctx, req)
	if err == nil {
		auxiliary := e.auxiliary(req.Command.Kind)
		if state.Run != nil && req.Command.Input.RunID == "" && (state.Run.Finished() || auxiliary != nil && e.active[rec.Name].needsProjection) {
			if rec, err = e.project(ctx, rec, &state); err != nil {
				return result, err
			}
		}
		if auxiliary != nil {
			catalogRun, err = auxiliary(ctx, req, &state)
		} else {
			err = e.transition(ctx, &state, req, &result)
		}
	}
	if err == nil {
		// Only a gate decision can use the smaller recovery reserve.
		if req.Command.Input.Decision == "" {
			err = e.checkCapacity(ctx, state)
		} else if v.Size(state) > maxState-(8<<10) {
			err = v.Err(422, "STATE_LIMIT", "not enough room for additional recovery records")
		}
	}
	if err == nil && req.Command.Kind == "adopt" {
		rec, err = e.reserveAdoption(ctx, rec, state.Run)
	}
	if err != nil {
		return e.rejectCommand(ctx, row, req, result, err)
	}
	r := state.Run
	if catalogRun != nil {
		r = catalogRun
	}
	result.Revision = r.Revision
	e.recordCommand(r, req, policyVersion)
	state.Pending = &v.Receipt{Name: row.Name, Result: result, CatalogRun: catalogRun}
	if catalogRun != nil {
		rec, err = e.updateTarget(ctx, rec, state, prior)
		if err == nil {
			e.Telemetry.Committed(ctx, nil, catalogRun)
		}
	} else {
		rec, err = e.save(ctx, rec, &state)
	}
	if err != nil {
		return result, err
	}
	if _, err = e.project(ctx, rec, &state); err != nil {
		return result, err
	}
	slog.Info("command applied", "request", req.ID, "run", r.ID, "revision", r.Revision, "epoch", r.Control.Epoch, "mode", r.Control.Mode)
	e.queueTarget(rec.Name)
	return result, nil
}

// Auxiliary commands commit an audit run in the receipt without replacing the
// active target run. Use the same dispatch table when projecting before a write.
type auxiliaryHandler func(context.Context, v.Request, *v.TargetState) (*v.Run, error)

func (e *Engine) auxiliary(kind string) auxiliaryHandler {
	switch kind {
	case "register":
		return e.registration
	case "propose", "review":
		return e.reviewProposal
	case "inboxAck":
		return e.ackInbox
	case "delivery":
		return e.controlDelivery
	case "subscribe", "unsubscribe":
		return e.changeSubscription
	}
	return nil
}

func (e *Engine) rejectCommand(ctx context.Context, row store.Record, req v.Request, result v.RequestState, err error) (v.RequestState, error) {
	var fault *v.Error
	if !errors.As(err, &fault) || fault.Status >= 500 {
		return result, err
	}
	fault.RequestID = req.ID
	result = v.RequestState{State: "Rejected", Error: fault}
	if _, err = e.DB.Update(ctx, store.Requests, row, result); err != nil {
		return result, err
	}
	delete(e.pending, row.Name)
	slog.Info("command rejected", "request", req.ID, "code", fault.Code, "run", req.RunID)
	return result, fault
}

func (e *Engine) recordCommand(r *v.Run, req v.Request, policyVersion string) {
	in := req.Command.Input
	var detail string
	switch req.Command.Kind {
	case "coordinate":
		detail = strings.TrimSpace(in.Mode + " " + in.Assignee)
	case "delivery":
		detail = strings.Join([]string{in.Mode, in.EventID, in.FromRoute, in.ToRoute}, " ")
	default:
		detail = in.Control + in.Decision + in.Mode + in.ReleaseVersion + in.Subscription
	}
	r.Event(e.now(), req.Subject, req.Command.Kind, req.ID, detail)
	event := &r.History[len(r.History)-1]
	event.PolicyVersion = policyVersion
	event.Reason, event.EvidenceRefs = in.Reason, in.EvidenceRefs
}

func newAuditRun(req v.Request) *v.Run {
	return &v.Run{
		ID: req.RunID, Subject: req.Subject, Target: req.Target, Created: req.Received,
		Plan:    v.Plan{Steps: []v.Step{}},
		Control: v.Control{Mode: v.Managed, Epoch: 1, Holder: req.Subject},
	}
}

func (e *Engine) auditRun(req v.Request) *v.Run {
	r := newAuditRun(req)
	workflow.End(r, v.Completed, e.now())
	return r
}
