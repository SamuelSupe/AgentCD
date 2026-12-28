package controller

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/bits"
	"regexp"
	"slices"
	"strings"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/contract"
	"agentcd/internal/policy"
	"agentcd/internal/store"
	"agentcd/internal/workflow"
)

const envelope = 2048

var (
	externalTaskPattern = regexp.MustCompile(contract.ExternalTaskPattern)
	previewPattern      = regexp.MustCompile("^[0-9a-f]{64}$")
	cFieldNames         = strings.Fields("externalTaskId lane approvalDigest assignee reconcileDigest eventId fromRoute toRoute subscription eventTypes cursor image releaseVersion mode appDigest businessVerdict previewDigest reason evidenceRefs target action runId baseRevision controlEpoch stepId iteration decision control leaseSeconds resumeAt cancelActive operationId resolution evidence timeoutSeconds")
	cAllowedMask        = func() map[string]uint64 {
		out := map[string]uint64{}
		for _, op := range contract.Operations {
			for _, f := range contract.CommandFields(op.Kind) {
				if i := slices.Index(cFieldNames, f); i >= 0 && op.Kind != "" {
					out[op.Kind] |= 1 << uint(i)
				}
			}
		}
		return out
	}()
)

func validateCommand(c v.Command) (err error) {
	defer cCatch(&err)
	allowed, in := cAllowedMask[c.Kind], c.Input
	cInv(allowed == 0, "unknown command")
	var present uint64
	for i, ok := range [35]bool{in.ExternalTaskID != "", in.Lane != "", in.ApprovalDigest != "", in.Assignee != "", in.ReconcileDigest != "", in.EventID != "", in.FromRoute != "", in.ToRoute != "", in.Subscription != "", len(in.EventTypes) > 0, in.Cursor != "", in.Image != "", in.ReleaseVersion != "", in.Mode != "", in.AppDigest != "", in.BusinessVerdict != "", in.PreviewDigest != "", in.Reason != "", len(in.EvidenceRefs) > 0, in.Target != nil, in.Action != nil, in.RunID != "", in.BaseRevision != 0, in.Epoch != 0, in.StepID != "", in.Iteration != 0, in.Decision != "", in.Control != "", in.LeaseSeconds != 0, in.ResumeAt != nil, in.CancelActive, in.OperationID != "", in.Resolution != "", in.Evidence != "", in.Timeout != 0} {
		if ok {
			present |= 1 << uint(i)
		}
	}
	if extra := present &^ allowed; extra != 0 {
		return workflow.Invalid("unexpected field %s for %s", cFieldNames[bits.TrailingZeros64(extra)], c.Kind)
	}
	cInv(in.ExternalTaskID != "" && (!externalTaskPattern.MatchString(in.ExternalTaskID) || in.RunID != "" || !cIn(c.Kind, "release", "operation")) || len(in.Reason) > 512 || len(in.EvidenceRefs) > 8 || v.Size(in.EvidenceRefs) > 1024 || slices.ContainsFunc(in.EvidenceRefs, func(ref string) bool { return len(ref) > 256 || cBlank(ref) || strings.ContainsAny(ref, "\r\n\x00") }), "invalid externalTaskId, reason or evidenceRefs")
	cInv(in.ApprovalDigest != "" && !cHex(in.ApprovalDigest) || cIn(c.Kind, "repair", "adopt", "release") && !cHex(in.PreviewDigest) || cIn(c.Kind, "adopt", "register", "release") && !workflow.Version(in.ReleaseVersion) || cIn(c.Kind, "repair", "adopt", "manage", "propose", "review", "vote", "coordinate") && cBlank(in.Reason), "invalid digest, releaseVersion or missing reason")
	switch c.Kind {
	case "propose", "review", "vote":
		cInv(c.Kind == "propose" && (!cIn(in.Mode, "release", "repair", "adopt") || !cHex(in.PreviewDigest) || len(in.EvidenceRefs) == 0 || (in.Mode == "repair") != (in.ReleaseVersion == "") || in.Mode != "repair" && !workflow.Version(in.ReleaseVersion)) || c.Kind != "propose" && (!cHex(in.ApprovalDigest) || !cIn(in.Mode, "approve", "reject") && !(c.Kind == "review" && in.Mode == "withdraw")) || c.Kind == "vote" && (in.BaseRevision < 1 || in.Epoch < 1 || in.RunID == "" || in.StepID == "" || in.Iteration < 1 || len(in.EvidenceRefs) == 0), "invalid review input")
		return nil
	case "coordinate":
		cInv(in.RunID == "" || in.BaseRevision < 1 || in.Epoch < 1 || !cIn(in.Mode, "claim", "renew", "offer", "accept", "withdraw", "release") || in.Mode == "offer" && (len(in.Assignee) > 253 || cBlank(in.Assignee) || strings.ContainsAny(in.Assignee, " \r\n\t\x00")) || in.Mode != "offer" && in.Assignee != "" || in.LeaseSeconds != 0 && (in.LeaseSeconds < 5 || in.LeaseSeconds > 3600 || !cIn(in.Mode, "claim", "renew", "accept")), "invalid coordination request")
		return nil
	case "delivery":
		return validateDelivery(in)
	case "subscribe", "unsubscribe":
		cInv(!(c.Kind == "unsubscribe" && in.Subscription == inboxName) && !workflow.Name(in.Subscription) || len(in.Cursor) > 80 || slices.ContainsFunc(in.EventTypes, func(k string) bool { return !slices.Contains(v.EventTypes, k) }), "invalid subscription or eventTypes")
		for i, k := range in.EventTypes {
			cInv(slices.Contains(in.EventTypes[:i], k), "repeated event type")
		}
	case "inboxAck":
		cInv(in.Cursor == "" || len(in.Cursor) > 80 || in.Subscription != "" && !workflow.Name(in.Subscription) || in.ReconcileDigest != "" && !cHex(in.ReconcileDigest), "invalid inboxAck")
	case "register":
		cInv(len(in.Image) > 326 || !policy.PinnedImage(in.Image), "registration requires a SHA-256 pinned image")
	case "manage":
		cInv(!cIn(in.Mode, "active", "suspended", "archived") || !cHex(in.AppDigest), "manage requires mode and appDigest")
	case "operation":
		cInv(in.Action == nil || in.Timeout < 0 || in.Timeout > 86400 || in.RunID == "" && (in.Epoch != 0 || in.BaseRevision != 0) || in.Action.Type == "rollback" && ((in.RunID == "") == (in.Action.SourceRunID == "") || in.Action.SourceRunID != "" && !workflow.Name(in.Action.SourceRunID)) || in.RunID != "" && cIn(in.Action.Type, "decision", "wait"), "invalid operation input")
	case "control":
		cInv(!cIn(in.Control, "pause", "resume", "takeover", "renew", "handback", "cancel", "rollback", "resolve") || in.ResumeAt != nil && !cIn(in.Control, "handback", "resume") || in.CancelActive && !cIn(in.Control, "takeover", "pause", "cancel", "handback", "rollback") || (in.OperationID != "" || in.Resolution != "" || in.Evidence != "") && in.Control != "resolve", "invalid control input")
	case "decide":
		cInv(in.StepID == "" || in.Iteration < 1 || !cIn(in.Decision, "continue", "takeover", "rollback", "stop"), "invalid decision input")
	}
	cInv(in.BusinessVerdict != "" && (!cIn(in.BusinessVerdict, "Passed", "Failed", "Inconclusive") || cBlank(in.Reason) || len(in.EvidenceRefs) == 0 || in.Decision == "" || (in.Decision == "continue") != (in.BusinessVerdict == "Passed") || in.Decision == "takeover") || in.LeaseSeconds < 0 || in.LeaseSeconds > 86400 || in.LeaseSeconds != 0 && !cIn(in.Control, "renew", "takeover") && in.Decision != "takeover", "invalid verdict or leaseSeconds")
	return nil
}

// Command submission, replay, admission, and durable application.

func (e *Engine) Submit(ctx context.Context, who, id string, c v.Command) (out v.Response, failure error) {
	ctx, finished := e.Telemetry.Command(ctx, c.Kind)
	defer func() { finished(out, failure) }()
	defer cCatch(&failure)
	cErr(who == "", 401, "UNAUTHENTICATED", "authenticated identity required")
	cErr(!e.Ready.Load(), 503, "RECOVERING", "service is recovering")
	cErr(id == "", 400, "REQUEST_ID_REQUIRED", "Idempotency-Key is required")
	raw, _ := json.Marshal(c)
	cReq(len(raw) > v.MaxCommand, v.Err(413, "COMMAND_TOO_LARGE", "command exceeds %d bytes", v.MaxCommand))
	sum := sha256.Sum256(raw)
	name, digest := v.RequestName(who, id), hex.EncodeToString(sum[:])
	proof, proofErr := e.artifactProof(ctx, who, name, c)
	if row, ok := cTry2(e.cGetOpt(ctx, store.Requests, name)); ok {
		return e.replay(ctx, who, row, digest)
	}
	now := e.now()
	req := v.Request{ExternalTaskID: c.Input.ExternalTaskID, ArtifactProof: proof, TraceParent: e.Telemetry.Parent(ctx), ID: id, Subject: who, Digest: digest, Command: c, Received: now, Expires: cTry(e.validNewID(ctx, id, now)), RunID: c.Input.RunID}
	cThrow(validateCommand(c))
	if in := c.Input; in.RunID == "" {
		cInv(in.Target == nil || e.auxiliary(c.Kind) == nil && !cIn(c.Kind, "operation", "release", "manage", "adopt", "repair"), "target or runId required")
		req.Target, req.RunID = *in.Target, "run-"+name[4:]
		cThrow(workflow.Target(req.Target))
	} else {
		r := cTry(e.readRun(ctx, in.RunID))
		req.Target, req.ExternalTaskID = r.Target, r.ExternalTaskID
		cInv(in.Target != nil && *in.Target != r.Target, "target differs from existing run")
	}
	grant, _ := cTry2(e.authorizeCommand(ctx, req))
	if c.Input.Action != nil && c.Input.Action.Type == "job" {
		cErr(grant.Job == nil, 403, "FORBIDDEN", "missing Job template")
		req.TemplateDigest = v.Digest(grant.Job)
	}
	cThrow(proofErr)
	unlock := e.lockTarget(req.Target)
	defer func() {
		if unlock != nil {
			unlock()
		}
	}()
	e.cMu(func() { e.pending[name] = true; e.notify() })
	row, cerr := e.DB.Create(ctx, store.Requests, name, req)
	if errors.Is(cerr, store.Conflict) {
		unlock()
		unlock = nil
		return e.replay(ctx, who, cTry(e.DB.Get(ctx, store.Requests, name)), digest)
	}
	cThrow(cerr)
	slog.Info("request recorded", "request", id, "run", req.RunID, "kind", c.Kind, "target", req.Target.String())
	state := cTry(e.cProcess(ctx, row, false))
	unlock()
	unlock = nil
	auth, _ := policy.Snapshot(ctx, e.Policy)
	return e.requestResult(ctx, auth, req, state, false)
}
func (e *Engine) replay(ctx context.Context, who string, row store.Record, digest string) (out v.Response, err error) {
	defer cCatch(&err)
	var req v.Request
	var state v.RequestState
	cThrow(row.Decode(&req, &state))
	cReq(who != req.Subject, store.NotFound)
	auth := cTry(e.readAccess(ctx, who, req.Target))
	cErr(digest != "" && req.Digest != digest, 409, "REQUEST_ID_CONFLICT", "the request ID already identifies different input")
	if cIn(state.State, "", "Pending") {
		state.State = "Pending"
		e.cMu(func() { e.pending[row.Name] = true; e.notify() })
	}
	cReq(state.Error != nil, state.Error)
	return e.requestResult(ctx, auth, req, state, true)
}
func (e *Engine) Request(ctx context.Context, who, id string) (out v.Response, err error) {
	defer cCatch(&err)
	ctx = store.Polling(ctx)
	if row, ok := cTry2(e.cGetOpt(ctx, store.Requests, v.RequestName(who, id))); ok {
		return e.replay(ctx, who, row, "")
	}
	cTry(e.validNewID(ctx, id, e.now()))
	return out, store.NotFound
}
func (e *Engine) requestResult(ctx context.Context, auth policy.Access, req v.Request, s v.RequestState, replayed bool) (v.Response, error) {
	out := v.Response{ExternalTaskID: req.ExternalTaskID, RequestID: req.ID, Expires: &req.Expires, RunID: req.RunID, Replayed: replayed, CommandState: s.State, OperationID: s.OperationID, Next: []string{"request_get"}}
	r, err := e.runAt(ctx, req.Target, req.RunID)
	if errors.Is(err, store.NotFound) && s.State == "Pending" {
		return out, nil
	}
	if err == nil {
		e.describe(ctx, auth, req.Subject, r, &out)
	}
	return out, err
}
func (e *Engine) authorizeCommand(ctx context.Context, req v.Request) (actionGrant policy.Grant, ver string, err error) {
	defer cCatch(&err)
	auth, in, action := cTry(e.readAccess(ctx, req.Subject, req.Target)), req.Command.Input, v.Action{Type: req.Command.Kind}
	if m := map[string]string{"inboxAck": "subscribe", "unsubscribe": "subscribe", "review": "approve", "vote": "approve"}[action.Type]; m != "" {
		action.Type = cTern(in.Mode == "withdraw", "propose", m)
	} else if action.Type == "register" {
		action.Image = in.Image
	}
	grant := cTry(auth.Check(ctx, req.Subject, req.Target, action))
	if in.Action != nil {
		cThrow(workflow.Action(*in.Action))
		actionGrant = cTry(auth.Check(ctx, req.Subject, req.Target, *in.Action))
	}
	cTry(cCheckPerms(ctx, auth, req.Subject, req.Target, cTern(in.CancelActive, "cancelActive", ""), controlPermission(in)))
	return actionGrant, grant.Version, nil
}
func (e *Engine) cProcess(ctx context.Context, row store.Record, lock bool) (result v.RequestState, err error) {
	defer cCatch(&err)
	var req v.Request
	cThrow(row.Decode(&req, &result))
	if lock {
		defer e.lockTarget(req.Target)()
	}
	if cIn(result.State, "Applied", "Rejected") {
		if result.State == "Applied" {
			if rec, state := cTry2(e.target(ctx, req.Target, false)); state.Pending != nil && state.Pending.Name == row.Name {
				cTry(e.project(ctx, rec, &state))
				return result, nil
			}
		}
		e.cMu(func() { delete(e.pending, row.Name) })
		return result, nil
	}
	cReq(req.Digest != v.Digest(req.Command) || row.Name != v.RequestName(req.Subject, req.ID), errors.New("request integrity mismatch"))
	rec, state := cTry2(e.target(ctx, req.Target, true))
	if len(state.AdoptionClaims) > 0 {
		rec = cTry(e.clearAdoption(ctx, rec, &state))
	}
	if state.Pending != nil {
		same, res := state.Pending.Name == row.Name, state.Pending.Result
		rec = cTry(e.project(ctx, rec, &state))
		if same {
			return res, nil
		}
	}
	result, ctx, prior := v.RequestState{State: "Applied"}, e.Telemetry.Resume(ctx, req.TraceParent), state.Feed.Sequence
	var catalogRun *v.Run
	_, policyVersion, applyErr := e.authorizeCommand(ctx, req)
	if applyErr == nil {
		aux, needsProj := e.auxiliary(req.Command.Kind), false
		e.cMu(func() { needsProj = e.active[rec.Name].needsProjection })
		if state.Run != nil && req.Command.Input.RunID == "" && (state.Run.Finished() || aux != nil && needsProj) {
			rec = cTry(e.project(ctx, rec, &state))
		}
		if aux != nil {
			catalogRun, applyErr = aux(ctx, req, &state)
		} else {
			applyErr = e.transition(ctx, &state, req, &result)
		}
	}
	if applyErr == nil {
		if req.Command.Input.Decision != "" {
			if v.Size(state) > maxState-(8<<10) {
				applyErr = v.Err(422, "STATE_LIMIT", "not enough room for additional recovery records")
			}
		} else if applyErr = e.checkCapacity(ctx, state); applyErr == nil && req.Command.Kind == "adopt" {
			rec, applyErr = e.reserveAdoption(ctx, rec, state.Run)
		}
	}
	if applyErr != nil {
		fault := cErrClient(applyErr)
		cReq(fault == nil, applyErr)
		fault.RequestID, result = req.ID, v.RequestState{State: "Rejected", Error: fault}
		cTry(e.DB.Update(ctx, store.Requests, row, result))
		e.cMu(func() { delete(e.pending, row.Name) })
		slog.Info("command rejected", "request", req.ID, "code", fault.Code, "run", req.RunID)
		return result, fault
	}
	r, in := cTern(catalogRun != nil, catalogRun, state.Run), req.Command.Input
	result.Revision = r.Revision
	detail := cTern(req.Command.Kind == "coordinate", strings.TrimSpace(in.Mode+" "+in.Assignee), cTern(req.Command.Kind == "delivery", strings.Join([]string{in.Mode, in.EventID, in.FromRoute, in.ToRoute}, " "), in.Control+in.Decision+in.Mode+in.ReleaseVersion+in.Subscription))
	r.Event(e.now(), req.Subject, req.Command.Kind, req.ID, detail)
	ev := &r.History[len(r.History)-1]
	ev.PolicyVersion, ev.Reason, ev.EvidenceRefs, state.Pending = policyVersion, in.Reason, in.EvidenceRefs, &v.Receipt{Name: row.Name, Result: result, CatalogRun: catalogRun}
	if catalogRun != nil {
		rec = cTry(e.updateTarget(ctx, rec, state, prior))
		e.Telemetry.Committed(ctx, nil, catalogRun)
	} else {
		rec = cTry(e.save(ctx, rec, &state))
	}
	cTry(e.project(ctx, rec, &state))
	slog.Info("command applied", "request", req.ID, "run", r.ID, "revision", r.Revision, "epoch", r.Control.Epoch, "mode", r.Control.Mode)
	e.queueTarget(rec.Name)
	return result, nil
}
func (e *Engine) auxiliary(kind string) func(context.Context, v.Request, *v.TargetState) (*v.Run, error) {
	return map[string]func(context.Context, v.Request, *v.TargetState) (*v.Run, error){
		"register": e.registration, "propose": e.reviewProposal, "review": e.reviewProposal,
		"inboxAck": e.ackInbox, "delivery": e.controlDelivery, "subscribe": e.changeSubscription, "unsubscribe": e.changeSubscription,
	}[kind]
}
func newAuditRun(req v.Request) *v.Run {
	return &v.Run{ID: req.RunID, Subject: req.Subject, Target: req.Target, Created: req.Received, Plan: v.Plan{Steps: []v.Step{}}, Control: v.Control{Mode: v.Managed, Epoch: 1, Holder: req.Subject}}
}
func (e *Engine) auditRun(req v.Request) *v.Run {
	r := newAuditRun(req)
	workflow.End(r, v.Completed, e.now())
	return r
}

// Run startup, control, handoffs, authority, and coordination.

func conflict(r *v.Run, code, why string) *v.Error {
	p := v.Err(409, code, "%s", why)
	if r != nil {
		p.Revision, p.Epoch = r.Revision, r.Control.Epoch
		if code == "REVISION_CONFLICT" {
			p.CurrentPlan = &r.Plan
		}
	}
	return p
}
func cApprovalConflict(r *v.Run, actor string) {
	cErr(r.Restore == nil && r.Release != nil && r.Release.Approval != nil && hasVoted(r.Release.Approval.Votes, actor), 403, "SELF_APPROVAL", "a reviewer cannot become the executor of the same release")
}
func (e *Engine) transition(ctx context.Context, state *v.TargetState, req v.Request, result *v.RequestState) (err error) {
	defer cCatch(&err)
	c, in, r, actor, now := req.Command, req.Command.Input, state.Run, req.Subject, e.now()
	cErr(in.Action != nil && in.Action.Type == "job" && state.Application != nil && state.Application.Mode != "active", 409, "APP_INACTIVE", "template Jobs require an active application")
	if in.RunID == "" {
		cConf(r != nil && !r.Finished(), r, "TARGET_BUSY", "the target already has an active run")
		epoch := int64(1)
		if r != nil {
			epoch = r.Control.Epoch + 1
		}
		state.TraceParent, r = req.TraceParent, &v.Run{ID: req.RunID, ExternalTaskID: in.ExternalTaskID, Subject: actor, Target: req.Target, State: "Queued", Created: now, Control: v.Control{Mode: v.Managed, Epoch: epoch, Holder: actor}}
		switch c.Kind {
		case "repair":
			e.cStartRepair(ctx, req, state, r)
		case "release":
			e.cStartRelease(ctx, req, state, r)
		case "adopt":
			cThrow(e.adopt(ctx, req, state, r))
		case "manage":
			e.cManageApp(ctx, req, state, r)
		default:
			_, appExists := cTry2(e.cGetOpt(ctx, store.Applications, applicationName(req.Target)))
			managed := state.Application != nil || appExists
			cInv(in.Action == nil, "a standalone action is required")
			cErr(managed && requiresManagedPlan(*in.Action), 409, "MANAGED_APPLICATION", "use release_plan and release_submit for managed writes")
			cErr(state.Application != nil && state.Application.RecoveryRun != "" && in.Action.SourceRunID == "", 409, "RECOVERY_REQUIRED", "resolve the previous release first")
			if in.Action.SourceRunID != "" {
				source, rerr := e.readRun(ctx, in.Action.SourceRunID)
				cErr(errors.Is(rerr, store.NotFound), 404, "NOT_FOUND", "rollback source not found")
				cThrow(rerr)
				cErr(source.Target != r.Target, 403, "FORBIDDEN", "rollback source belongs to a different application")
				cConf(!source.Finished() || source.Restore != nil || len(source.Blockers()) > 0, source, "NO_ROLLBACK", "source run has pending effects or has already entered rollback")
				if managed || source.Release != nil {
					cThrow(prepareHistoricalRestore(state, r, source))
					if ref := source.Release.Stable; ref != nil && state.Application.Stable != nil && state.Application.Stable.RunID == source.ID {
						prev, aerr := e.archivedRun(ctx, r.Target, ref.RunID)
						cConf(errors.Is(aerr, store.NotFound), source, "ROLLBACK_EXPIRED", "previous stable run is no longer retained")
						cThrow(aerr)
						cConf(prev.Release == nil || v.Digest(prev.Release.Candidate) != v.Digest(*ref), source, "HISTORY_INCOMPLETE", "previous stable identity is inconsistent")
					}
				}
				ops := workflow.RestoreOrder(source)
				cConf(len(ops) == 0, source, "NO_ROLLBACK", "no recorded managed writes to restore")
				r.Restore, r.State = &v.Restore{StartedAt: r.Created, SourceRunID: source.ID, Operations: ops, Actor: r.Subject, State: v.Running}, v.Running
			}
			state.Run = r
			cThrow(e.setPlan(ctx, r, v.Plan{Steps: []v.Step{{ID: "operation", Action: *in.Action, Timeout: in.Timeout, TemplateDigest: req.TemplateDigest}}}, actor))
		}
		return nil
	}
	cConf(r == nil || r.ID != in.RunID, r, "RUN_INACTIVE", "run is no longer current for this target")
	cConf(r.Repair != nil, r, "MANAGED_REPAIR", "a stable repair cannot be revised or redirected")
	cConf(in.BaseRevision != r.Revision, r, "REVISION_CONFLICT", "baseRevision does not match the active plan")
	cConf(in.Epoch != r.Control.Epoch, r, "CONTROL_CHANGED", "controlEpoch has changed")
	if r.Release != nil {
		cThrow(releaseCommand(r, in))
	}
	prior := r.Control
	checkLease := func(at time.Time) {
		if code := cFirst(cRule{protectionDue(r, at) && !cIn(in.Control, "resolve", "rollback") && c.Kind != "vote", "DECISION_STALE"}, cRule{prior.Mode == v.Delegated && prior.LeaseUntil != nil && !at.Before(*prior.LeaseUntil), "CONTROL_CHANGED"}); code != "" {
			e.queueTarget(r.Target.ID())
			cConf(true, r, code, "release decision, hold or delegation deadline elapsed")
		}
	}
	checkLease(now)
	if c.Kind == "vote" {
		return e.reviewGate(ctx, r, req)
	}
	if c.Kind == "coordinate" {
		return e.coordinate(ctx, r, req)
	}
	requireClaim := prior.Assignment != nil && canCoordinate(r) && !cIn(in.Control, "resolve", "takeover", "rollback") && in.Decision != "rollback" && (in.Action == nil || in.Action.Type != "rollback")
	if requireClaim {
		cConf(!assigned(prior, now) || prior.Assignment.Owner != actor, r, "ASSIGNMENT_CHANGED", "claim this run first or request an authorized takeover")
		cTry(e.authorize(ctx, actor, r.Target, "coordinate"))
	}
	ctrl, rollback := &r.Control, in.Control == "rollback" || in.Action != nil && in.Action.Type == "rollback"
	if in.Control == "resolve" {
		cConf(!authorizedResolver(r, actor), r, "CONTROL_CHANGED", "the caller cannot resolve this operation")
		if h := ctrl.Handoff; h != nil && h.To == v.Delegated && h.Subject == actor && ctrl.Holder != actor {
			cTry(handoffGrant(ctx, e.Policy, r))
		}
		cThrow(e.resolve(ctx, r, in, actor))
	} else if ctrl.Mode == v.Draining {
		extra, ok := expiryTakeover(r, actor)
		cConf(in.Control != "takeover" || !ok, r, "CONTROL_CHANGED", "handoff is in progress")
		cApprovalConflict(r, actor)
		cTry(cCheckPerms(ctx, e.Policy, actor, r.Target, extra...))
		ctrl.Holder = ""
		beginHandoff(r, req, v.Delegated, "takeover after expiry", extra...)
	} else {
		cConf(r.Finished() && !rollback, r, "RUN_FINISHED", "run has ended")
		cConf(ctrl.Holder != actor && in.Control != "takeover", r, "CONTROL_CHANGED", "the caller is not the current controller")
		cConf(c.Kind == "operation" && ctrl.Mode != v.Delegated, r, "CONTROL_REQUIRED", "take over the run before submitting an independent operation")
		cConf(r.Restore != nil && r.Restore.State == v.Running && c.Kind != "operation" && !cIn(in.Control, "takeover", "pause", "cancel", "handback", "resume", "renew"), r, "ROLLBACK_ACTIVE", "rollback is already active")
		switch {
		case rollback:
			if r.Release != nil && r.Restore == nil && r.Release.PromotedAt != nil && r.Finished() {
				cConf(r.Release.Stable == nil, r, "NO_PREVIOUS_VERSION", "bootstrap has no previous stable version")
				cConf(true, r, "RELEASE_PROMOTED", "use release_rollback with target and sourceRunId="+r.ID)
			}
			cConf(r.Restore != nil && r.Restore.State != v.Failed, r, "ROLLBACK_ACTIVE", "a rollback is already active or complete")
			cConf(r.Restore == nil && len(workflow.RestoreOrder(r)) == 0, r, "NO_ROLLBACK", "there are no recorded application changes to restore")
			r.EndedAt, r.State = nil, v.Running
			beginHandoff(r, req, "rollback", "requested rollback")
		case c.Kind == "operation":
			cConf(len(r.Blockers()) != 0, r, "TARGET_BUSY", "a delegated operation is still in flight")
			cInv(len(r.Steps) >= workflow.MaxAttemptHistory, "manual operation history limit reached")
			requestName := v.RequestName(actor, req.ID)
			a := workflow.Start(r, v.Step{ID: "__manual_" + requestName[4:24], Action: *in.Action, Timeout: in.Timeout, TemplateDigest: req.TemplateDigest}, 1, 1, r.Revision, actor, now)
			a.Manual, a.RequestName = true, requestName
			r.Steps, result.OperationID = append(r.Steps, a), a.ID
		case c.Kind == "decide":
			e.cApplyDecision(ctx, r, req, now)
		case in.Control == "takeover":
			cConf(ctrl.Mode == v.Delegated && actor == ctrl.Holder, r, "CONTROL_CHANGED", "already delegated, use renew")
			cApprovalConflict(r, actor)
			replace := cTern(ctrl.Mode == v.Delegated || assigned(*ctrl, now) && ctrl.Assignment.Owner != actor, "replace", "")
			cTry(cCheckPerms(ctx, e.Policy, actor, r.Target, replace))
			beginHandoff(r, req, v.Delegated, "takeover", replace)
		case in.Control == "renew":
			cConf(ctrl.Mode != v.Delegated, r, "CONTROL_CHANGED", "no live delegation to renew")
			until := now.Add(lease(in.LeaseSeconds))
			ctrl.LeaseUntil = &until
		case cIn(in.Control, "pause", "cancel"):
			beginHandoff(r, req, cTern(in.Control == "cancel", "cancel", v.Suspended), in.Control)
		case cIn(in.Control, "handback", "resume"):
			cConf(in.Control == "handback" && ctrl.Mode != v.Delegated || in.Control == "resume" && ctrl.Mode != v.Suspended, r, "CONTROL_CHANGED", "not in the required mode for "+in.Control)
			cApprovalConflict(r, actor)
			cThrow(checkResumePosition(r, in.ResumeAt))
			cThrow(e.checkRemaining(ctx, e.Policy, actor, r))
			beginHandoff(r, req, v.Managed, in.Control)
			ctrl.Handoff.ResumeAt = in.ResumeAt
		default:
			cInv(true, "unknown control")
		}
	}
	now = e.now()
	checkLease(now)
	cConf(requireClaim && !assigned(prior, now), r, "ASSIGNMENT_CHANGED", "claim expired during command checks")
	return nil
}
func lease(n int) time.Duration { return seconds(cTern(n == 0, 300, n)) }
func expireDelegation(r *v.Run, now time.Time) bool {
	if r.Control.Mode != v.Delegated || r.Control.LeaseUntil == nil || now.Before(*r.Control.LeaseUntil) {
		return false
	}
	r.Control.Holder = ""
	workflow.Drain(r, v.Suspended, r.Subject, "delegation expired")
	r.Event(now, r.Subject, "leaseExpired", "", v.Suspended)
	return true
}
func suspend(r *v.Run, now time.Time, why string) {
	holder := cTern(r.Control.Handoff != nil && r.Control.Handoff.Reason == "delegation expired", "", r.Control.Holder)
	r.Control, r.State = v.Control{Mode: v.Suspended, Epoch: r.Control.Epoch + 1, Holder: holder, Reason: why}, v.Paused
	r.Event(now, holder, "suspended", "", why)
}
func (e *Engine) completeHandoff(ctx context.Context, r *v.Run, now time.Time) error {
	_, err := e.cCompleteHandoff(ctx, r, now)
	return err
}
func (e *Engine) cCompleteHandoff(ctx context.Context, r *v.Run, now time.Time) (done bool, err error) {
	defer cCatch(&err)
	h := r.Control.Handoff
	cReq(h == nil, errors.New("missing handoff"))
	if h.Revision != r.Revision {
		suspend(r, now, "plan changed while draining")
		return true, nil
	}
	if len(r.Blockers()) > 0 {
		return false, nil
	}
	auth := cTry(policy.Snapshot(ctx, e.Policy))
	grant := cTry(handoffGrant(ctx, auth, r))
	control := v.Control{Mode: h.To, Epoch: r.Control.Epoch + 1, Holder: h.Subject, PolicyVersion: grant.Version}
	switch h.To {
	case v.Managed:
		cApprovalConflict(r, h.Subject)
		cThrow(checkResumePosition(r, h.ResumeAt))
		cThrow(e.checkRemaining(ctx, auth, h.Subject, r))
		cThrow(e.Driver.Verify(ctx, r))
		if r.Restore != nil {
			r.Restore.Actor = h.Subject
		}
		r.State = v.Running
	case v.Delegated:
		cApprovalConflict(r, h.Subject)
		now = e.now()
		until := now.Add(lease(h.LeaseSeconds))
		control.LeaseUntil, r.State = &until, v.Paused
	case v.Suspended:
		control.Holder, control.Reason, r.State = cTern(h.Reason == "delegation expired", "", control.Holder), h.Reason, v.Paused
	case "cancel":
		if r.Restore != nil {
			r.Restore.State = v.Cancelled
		}
		control.Mode = v.Managed
		workflow.End(r, v.Cancelled, now)
	case "rollback":
		if r.Restore != nil {
			if r.Restore.State == v.Failed {
				if a := cLastStep(r.Steps, func(a *v.Attempt) bool { return a.UndoOf != "" }); a != nil {
					r.Restore.RetryOf = a.ID
				}
			}
			r.Restore.State, r.Restore.Actor = v.Running, h.Subject
		} else {
			ops := workflow.RestoreOrder(r)
			cErr(len(ops) == 0, 409, "NO_ROLLBACK", "no recorded managed writes to restore")
			r.Restore = &v.Restore{StartedAt: now, Operations: ops, Actor: h.Subject, State: v.Running}
		}
		if r.Release != nil {
			r.Release.Result = "Restoring"
		}
		control.Mode, r.State, r.EndedAt = v.Managed, v.Running, nil
	default:
		return false, fmt.Errorf("invalid handoff mode %q", h.To)
	}
	r.Control = control
	detail := h.Reason
	if h.ResumeAt != nil {
		detail += fmt.Sprintf(" at %s/%d", h.ResumeAt.StepID, h.ResumeAt.Iteration)
	}
	r.Event(now, h.Subject, "handoff", "", detail)
	return true, nil
}
func controlPermission(in v.Input) string {
	return cTern(in.Control != "", in.Control, map[string]string{"rollback": "rollback", "takeover": "takeover", "stop": "cancel"}[in.Decision])
}
func beginHandoff(r *v.Run, req v.Request, to, reason string, extra ...string) {
	in, required := req.Command.Input, []string{req.Command.Kind}
	for _, perm := range append([]string{controlPermission(in), cTern(req.Command.Kind == "operation" && to == "rollback", "rollback", ""), cTern(in.CancelActive, "cancelActive", "")}, extra...) {
		if perm != "" {
			required = append(required, perm)
		}
	}
	workflow.Drain(r, to, req.Subject, reason)
	r.Control.Handoff.Required, r.Control.Handoff.CancelActive, r.Control.Handoff.LeaseSeconds = required, in.CancelActive, in.LeaseSeconds
}
func handoffGrant(ctx context.Context, auth policy.Access, r *v.Run) (policy.Grant, error) {
	h, required := r.Control.Handoff, r.Control.Handoff.Required
	if len(required) == 0 && h.To == "rollback" {
		required = []string{"rollback"}
	} else if len(required) == 0 && h.To != v.Suspended {
		return policy.Grant{}, workflow.Invalid("missing handoff authority")
	}
	return cCheckPerms(ctx, auth, h.Subject, r.Target, append([]string{"read"}, required...)...)
}
func expiryTakeover(r *v.Run, actor string) ([]string, bool) {
	h := r.Control.Handoff
	if r.Control.Mode != v.Draining || h == nil {
		return nil, false
	}
	unknown := slices.ContainsFunc(r.Steps, func(a v.Attempt) bool { return a.State == v.Unknown })
	if h.Reason == "delegation expired" {
		return cTern(unknown, []string{"resolve"}, nil), unknown || h.To == v.Suspended
	}
	if unknown && h.Subject != actor && r.Control.Holder != actor {
		return []string{"resolve", "replace"}, true
	}
	return nil, false
}
func authorizedResolver(r *v.Run, actor string) bool {
	if r.Control.Mode == v.Draining {
		return r.Control.Handoff != nil && r.Control.Handoff.Reason != "delegation expired" && (r.Control.Handoff.Subject == actor || r.Control.Holder == actor)
	}
	return r.Control.Holder == actor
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
func (e *Engine) checkRemaining(ctx context.Context, auth policy.Access, actor string, r *v.Run) (err error) {
	defer cCatch(&err)
	if r.Restore != nil {
		cTry(auth.Check(ctx, actor, r.Target, v.Action{Type: "rollback"}))
		return nil
	}
	remaining := v.Plan{Protect: r.Plan.Protect}
	for _, s := range r.Plan.Steps {
		if a := workflow.Latest(r, s.ID); !workflow.Done(a) {
			if a != nil && (a.State == v.Ready || a.RetryAt != nil) {
				s = cTry(e.step(ctx, r, a))
			}
			remaining.Steps = append(remaining.Steps, s)
		}
	}
	return policy.CheckPlan(ctx, auth, actor, r.Target, remaining)
}
func canCoordinate(r *v.Run) bool {
	return !r.Finished() && r.Repair == nil && r.Control.Handoff == nil && len(r.Blockers()) == 0 && (cIn(r.Control.Mode, v.Suspended, v.Delegated) || r.Control.Mode == v.Managed && r.State == v.WaitingDecision)
}
func assigned(c v.Control, now time.Time) bool {
	return c.Assignment != nil && cIn(c.Assignment.Status, "Claimed", "Offered") && now.Before(c.Assignment.Until)
}
func coordinationChoices(r *v.Run, who string, now time.Time) []string {
	c := r.Control
	if !canCoordinate(r) || c.Mode == v.Delegated && (c.LeaseUntil == nil || !now.Before(*c.LeaseUntil)) {
		return nil
	}
	if !assigned(c, now) {
		return cTern(c.Mode != v.Delegated || c.Holder == who, []string{"claim"}, nil)
	}
	if a := c.Assignment; a.Owner == who {
		return cTern(a.OfferedTo != "", []string{"withdraw", "release"}, []string{"offer", "renew", "release"})
	} else if a.OfferedTo == who {
		return []string{"accept"}
	}
	return nil
}
func (e *Engine) coordinatorAccess(ctx context.Context, auth policy.Access, who string, r *v.Run) (err error) {
	defer cCatch(&err)
	cApprovalConflict(r, who)
	cTry(cCheckPerms(ctx, auth, who, r.Target, "read", "coordinate", "control", "takeover", cTern(r.Control.Mode == v.Managed, "decide", ""), cTern(r.Release != nil, "release", "")))
	return e.checkRemaining(ctx, auth, who, r)
}
func (e *Engine) coordinate(ctx context.Context, r *v.Run, req v.Request) (err error) {
	defer cCatch(&err)
	in, who, c, a := req.Command.Input, req.Subject, &r.Control, r.Control.Assignment
	check := func(now time.Time) {
		cConf(!slices.Contains(coordinationChoices(r, who, now), in.Mode), r, "ASSIGNMENT_CHANGED", "run is busy or the assignment, offer or lease has changed")
	}
	now := e.now()
	check(now)
	switch in.Mode {
	case "claim", "accept", "renew":
		auth := cTry(policy.Snapshot(ctx, e.Policy))
		cThrow(e.coordinatorAccess(ctx, auth, who, r))
		grant := cTry(auth.Check(ctx, who, r.Target, v.Action{Type: "coordinate"}))
		if in.Mode == "accept" {
			cTry(auth.Check(ctx, a.Owner, r.Target, v.Action{Type: "coordinate"}))
		}
		now = e.now()
		check(now)
		until := now.Add(lease(in.LeaseSeconds))
		if c.Mode == v.Delegated && c.LeaseUntil.Before(until) {
			until = *c.LeaseUntil
		}
		c.Holder, c.PolicyVersion, c.Assignment = who, grant.Version, &v.Assignment{Owner: who, Status: "Claimed", Until: until, Reason: in.Reason}
	case "offer":
		cInv(who == in.Assignee, "offer must name a different recipient")
		cErr(e.coordinatorAccess(ctx, cTry(policy.Snapshot(ctx, e.Policy)), in.Assignee, r) != nil, 403, "ASSIGNEE_INELIGIBLE", "recipient cannot operate the remaining plan")
		check(e.now())
		a.OfferedTo, a.Status, a.Reason = in.Assignee, "Offered", in.Reason
	case "withdraw":
		a.OfferedTo, a.Status, a.Reason = "", "Claimed", in.Reason
	case "release":
		a.OfferedTo, a.Status, a.Reason, a.Until = "", "Released", in.Reason, now
	}
	c.Epoch++
	return nil
}

// Capacity reserve and external effects accounting.

func (e *Engine) checkCapacity(ctx context.Context, state v.TargetState) (err error) {
	defer cCatch(&err)
	remaining := maxState - (64 << 10) - v.Size(state)
	if r := state.Run; r != nil && r.Restore == nil {
		remaining -= cTern(r.Release != nil && r.Release.Strategy == "canary", v.MaxResult+envelope, 0)
		readiness := map[v.Resource]bool{}
		for i := range r.Steps {
			if op := &r.Steps[i].Operation; op.Change != nil && cIn(op.State, v.Started, v.Succeeded, v.Unknown) {
				remaining -= v.Size(op.Change) + envelope + cTern(op.Change.Drain != nil, v.MaxResult+envelope, 0)
				if op.Change.Resource.Kind == "Deployment" && !op.Change.Created && !readiness[op.Change.Resource] {
					readiness[op.Change.Resource] = true
					remaining -= v.MaxResult + envelope
				}
			}
		}
	} else if r != nil && r.Control.Mode == v.Delegated {
		source, x, done := cTry(e.restoreSource(ctx, r)), r.Restore, map[string]bool{}
		cReq(x.Cursor < 0 || x.Cursor > len(x.Operations), errors.New("invalid rollback cursor"))
		for _, a := range r.Steps {
			if a.UndoOf != "" && a.State == v.Succeeded {
				done[a.UndoOf] = true
			}
		}
		for _, ref := range x.Operations[x.Cursor:] {
			if done[ref] {
				continue
			}
			if prefix, _, ok := strings.Cut(ref, ":"); ok && cIn(prefix, "ready", "drain", "endpoints") {
				remaining -= v.MaxResult + envelope
			} else {
				op := source.Operation(ref)
				cReq(op == nil || op.Change == nil, errors.New("missing rollback source"))
				remaining -= v.Size(op.Change) + envelope
			}
		}
	}
	cErr(remaining < 0, 422, "STATE_LIMIT", "insufficient space for durable operation and rollback evidence")
	return nil
}
func (e *Engine) restoreSource(ctx context.Context, r *v.Run) (*v.Run, error) {
	if r.Restore == nil || r.Restore.SourceRunID == "" {
		return r, nil
	}
	return e.archivedRun(ctx, r.Target, r.Restore.SourceRunID)
}
func trackedEffect(a *v.Attempt) bool {
	return a.Job != nil && a.Sent && a.Job.Effect.Type != "" && a.Job.Effect.Type != "none" && (a.State == v.Unknown || operationTerminal(a.State))
}
func updateLimit(limits []v.RollbackLimit, run string, a *v.Attempt) []v.RollbackLimit {
	x := a.Job.Effect
	idx := slices.IndexFunc(limits, func(l v.RollbackLimit) bool { return l.Type == x.Type && l.Reversibility == x.Reversibility })
	if idx < 0 {
		idx, limits = len(limits), append(limits, v.RollbackLimit{Type: x.Type, Reversibility: x.Reversibility})
	}
	limit := &limits[idx]
	limit.Count += cTern[int64](limit.OperationID != a.ID, 1, 0)
	limit.RunID, limit.OperationID, limit.Template, limit.Status, limit.ReceiptRecorded = run, a.ID, a.Job.Template, a.State, a.Evidence != ""
	return limits
}
func runLimits(r *v.Run) (limits []v.RollbackLimit) {
	if r.Release != nil {
		return r.Release.RollbackLimits
	}
	for i := range r.Steps {
		if a := &r.Steps[i]; trackedEffect(a) {
			limits = updateLimit(limits, r.ID, a)
		}
	}
	return limits
}
