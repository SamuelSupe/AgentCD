package controller

import (
	"context"
	"slices"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/policy"
	"agentcd/internal/workflow"
)

func approvalLife(p v.ApprovalPolicy) time.Duration {
	return cTern(p.TTLSeconds == 0, 15*time.Minute, seconds(p.TTLSeconds))
}
func approvalStatus(a *v.Approval, now time.Time) string {
	if a == nil {
		return "None"
	}
	return cTern(cIn(a.Status, "Pending", "Approved") && !now.Before(a.Deadline), "Expired", a.Status)
}
func hasVoted(votes []v.Vote, who string) bool {
	return slices.ContainsFunc(votes, func(vote v.Vote) bool { return vote.Reviewer == who })
}
func independentOf(r *v.Run, who string) bool { return who != r.Subject && who != r.Control.Holder }
func cGateRejected(a *v.Attempt) bool {
	return a.Review != nil && a.Review.Status == "Rejected" && a.Review.StepID == a.StepID && a.Review.Iteration == a.Iteration
}
func (e *Engine) cCastVote(ctx context.Context, t v.Target, req v.Request, votes *[]v.Vote, status *string, required int, verify, recheck func(time.Time)) {
	in := req.Command.Input
	if in.Mode == "approve" {
		verify(e.now())
	}
	grant := cTry(e.authorize(ctx, req.Subject, t, "approve"))
	now := e.now()
	recheck(now)
	*votes = append(*votes, v.Vote{Reviewer: req.Subject, At: now, Mode: in.Mode, Reason: in.Reason, EvidenceRefs: cTern(req.Command.Kind == "vote", in.EvidenceRefs, nil), PolicyVersion: grant.Version})
	*status = cTern(in.Mode == "reject", "Rejected", cTern(len(*votes) == required, "Approved", *status))
}
func (e *Engine) Approval(ctx context.Context, who string, t v.Target) (out map[string]any, err error) {
	defer cCatch(&err)
	s, now := cTry(e.retainedState(ctx, who, t)), e.now()
	app, _ := cTry2(e.appSpec(ctx, t))
	p, status := app.Approval, approvalStatus(s.Approval, now)
	out = map[string]any{"target": t, "policy": p, "required": p.Required(), "windowOpen": p.Open(now), "status": status}
	if a := s.Approval; a != nil {
		_, aErr := e.authorize(ctx, who, t, "approve")
		_, pErr := e.authorize(ctx, who, t, "propose")
		out["proposal"], out["canReview"], out["canWithdraw"] = a, status == "Pending" && a.Subject != who && !hasVoted(a.Votes, who) && aErr == nil, a.Subject == who && cIn(status, "Pending", "Approved") && pErr == nil
	}
	return out, nil
}
func (e *Engine) describeProposal(ctx context.Context, p *v.Proposal, s *v.TargetState) {
	cErr(s.Run != nil && !s.Run.Finished(), 409, "TARGET_BUSY", "review needs an idle target")
	g := cTry(cTry(e.readAccess(ctx, p.Subject, p.Target)).Check(ctx, p.Subject, p.Target, v.Action{Type: "propose"}))
	app, digest := cTry2(e.appSpec(ctx, p.Target))
	p.PolicyVersion, p.Policy, p.Changes = g.Version, app.Approval, []v.ChangeSummary{}
	cErr(p.Policy.Required() == 0, 409, "APPROVAL_NOT_REQUIRED", "this target does not require independent review")
	preview := ""
	switch p.Scope {
	case "release":
		plan := e.cReleasePlan(ctx, p.Subject, p.Target, p.ReleaseVersion, nil)
		cErr(!plan.Allowed, 409, "PREVIEW_STALE", "release preview is blocked")
		preview, p.Image, p.ConfigDigest = plan.PreviewDigest, plan.Release.Candidate.Image, plan.Release.Candidate.ConfigDigest
		for _, x := range plan.Impacts {
			if x.Effect != "read" && x.Resource != "" {
				p.Changes = append(p.Changes, v.ChangeSummary{Resource: x.Resource, Effect: x.Effect, UID: x.UID})
			}
		}
	case "adopt":
		plan, _ := e.cAdoptionPlan(ctx, p.Subject, p.Target, p.ReleaseVersion)
		preview, p.Image, p.ConfigDigest = plan.PreviewDigest, plan.Stable.Image, plan.Stable.ConfigDigest
		for _, x := range plan.Stable.Adopted.Resources {
			p.Changes = append(p.Changes, v.ChangeSummary{Resource: x.Resource.String(), Effect: "adopt", UID: x.UID})
		}
	case "repair":
		view, _ := cTry2(e.inspect(ctx, p.Subject, app, digest, s))
		cErr(!view.Allowed, 409, "PREVIEW_STALE", "repair preview is no longer actionable")
		preview, p.Image, p.ConfigDigest = view.PreviewDigest, s.Application.Stable.Image, s.Application.Stable.ConfigDigest
		for _, d := range driftFields(view) {
			p.Changes = append(p.Changes, v.ChangeSummary{Resource: d.Resource.String(), Effect: "repair", UID: d.UID, Fields: []string{d.Field}})
		}
	}
	cErr(preview == "" || preview != p.PreviewDigest, 409, "PREVIEW_STALE", "inspect the current change and submit a new proposal")
}
func (e *Engine) reviewProposal(ctx context.Context, req v.Request, s *v.TargetState) (out *v.Run, err error) {
	defer cCatch(&err)
	in, a, event := req.Command.Input, s.Approval, "approval.reviewed"
	status := approvalStatus(a, e.now())
	if req.Command.Kind == "propose" {
		cErr(cIn(status, "Pending", "Approved"), 409, "APPROVAL_PENDING", "withdraw, reject or consume the current proposal first")
		x := v.Proposal{ID: req.RunID, Target: req.Target, Subject: req.Subject, Scope: in.Mode, ReleaseVersion: in.ReleaseVersion, PreviewDigest: in.PreviewDigest, EvidenceRefs: in.EvidenceRefs, Reason: in.Reason}
		e.describeProposal(ctx, &x, s)
		x.CreatedAt = e.now()
		x.Deadline = x.CreatedAt.Add(approvalLife(x.Policy))
		a = &v.Approval{Proposal: x, Digest: v.Digest(x), Status: "Pending"}
		s.Approval, event = a, "approval.requested"
	} else {
		cErr(a == nil || !cIn(status, "Pending", "Approved") || a.Digest != in.ApprovalDigest || a.Digest != v.Digest(a.Proposal), 409, "APPROVAL_STALE", "refresh approval_get and inspect the current proposal")
		if in.Mode == "withdraw" {
			cErr(req.Subject != a.Subject, 403, "FORBIDDEN", "only the proposer may withdraw")
			a.Status = "Withdrawn"
		} else {
			cErr(req.Subject == a.Subject, 403, "SELF_APPROVAL", "the proposer cannot review this change")
			cErr(a.Status != "Pending" || hasVoted(a.Votes, req.Subject), 409, "ALREADY_REVIEWED", "each reviewer may vote once on a pending proposal")
			e.cCastVote(ctx, req.Target, req, &a.Votes, &a.Status, a.Policy.Required(), func(time.Time) {
				cur := a.Proposal
				e.describeProposal(ctx, &cur, s)
				cErr(v.Digest(cur) != a.Digest || !e.now().Before(a.Deadline), 409, "APPROVAL_STALE", "the authorization, change or expiry has changed")
			}, func(at time.Time) {
				cErr(!at.Before(a.Deadline), 409, "APPROVAL_STALE", "proposal expired during review")
			})
		}
	}
	cThrow(e.emit(ctx, req.Target, &s.Feed, v.DeliveryEvent{Type: event, RunID: req.RunID, Version: a.ReleaseVersion, Digest: a.Digest, Status: a.Status, Deadline: &a.Deadline}))
	r := e.auditRun(req)
	r.Approval = a
	return r, nil
}
func cVerifyVotes(ctx context.Context, auth policy.Access, t v.Target, actor string, required int, votes []v.Vote) {
	cErr(len(votes) != required, 409, "APPROVAL_REQUIRED", "missing independent reviews")
	for i, vote := range votes {
		cErr(vote.Mode != "approve" || vote.Reviewer == actor || hasVoted(votes[:i], vote.Reviewer), 409, "APPROVAL_REQUIRED", "reviewers must be distinct from the executor")
		g, gerr := cCheckPerms(ctx, auth, vote.Reviewer, t, "read", "approve")
		cErr(gerr != nil || g.Version != vote.PolicyVersion, 409, "APPROVAL_STALE", "reviewer authorization changed")
	}
}
func (e *Engine) consumeApproval(ctx context.Context, p v.ApprovalPolicy, req v.Request, s *v.TargetState) (a *v.Approval, err error) {
	defer cCatch(&err)
	in, now := req.Command.Input, e.now()
	cErr(!p.Open(now), 409, "WINDOW_CLOSED", "outside the configured UTC change window")
	if p.Required() == 0 {
		cErr(in.ApprovalDigest != "", 409, "APPROVAL_STALE", "policy no longer requires a signed proposal")
		cErr(p.Mode == "evidence" && (len(in.EvidenceRefs) == 0 || cBlank(in.Reason)), 409, "EVIDENCE_REQUIRED", "attach a reason and evidence references for this change")
		return nil, checkProofTime(req.ArtifactProof, now)
	}
	a = s.Approval
	cErr(in.ApprovalDigest == "" || a == nil || a.Status != "Approved", 409, "APPROVAL_REQUIRED", "obtain independent review using approval_request")
	cErr(approvalStatus(a, now) != "Approved" || a.Digest != in.ApprovalDigest || a.Digest != v.Digest(a.Proposal) || a.Subject != req.Subject || a.Target != req.Target || a.Policy != p || a.Scope != req.Command.Kind || a.PreviewDigest != in.PreviewDigest || a.ReleaseVersion != in.ReleaseVersion, 409, "APPROVAL_STALE", "approval does not cover this exact live change and identity")
	auth := cTry(policy.Snapshot(ctx, e.Policy))
	g, gerr := auth.Check(ctx, a.Subject, a.Target, v.Action{Type: "propose"})
	cErr(gerr != nil || g.Version != a.PolicyVersion, 409, "APPROVAL_STALE", "proposer authority changed")
	cVerifyVotes(ctx, auth, a.Target, a.Subject, p.Required(), a.Votes)
	now = e.now()
	cErr(!now.Before(a.Deadline), 409, "APPROVAL_STALE", "proposal expired while verifying the votes")
	cErr(!p.Open(now), 409, "WINDOW_CLOSED", "change window closed while verifying the votes")
	cThrow(checkProofTime(req.ArtifactProof, now))
	a.Status, a.ConsumedBy = "Consumed", req.RunID
	return a, nil
}
func (e *Engine) cForwardApproval(ctx context.Context, auth policy.Access, t v.Target, who string, p v.ApprovalPolicy, a *v.Approval) {
	cErr(!p.Open(e.now()), 409, "WINDOW_CLOSED", "change window closed before dispatch")
	if p.Required() > 0 {
		cErr(a == nil || a.Status != "Consumed" || a.Policy != p || a.Target != t || v.Digest(a.Proposal) != a.Digest, 409, "APPROVAL_STALE", "missing or changed approval")
		cVerifyVotes(ctx, auth, t, who, p.Required(), a.Votes)
	}
}
func (e *Engine) gateReview(r *v.Run, a *v.Attempt) *v.GateReview {
	if a == nil || a.State != v.Waiting || a.Type != "decision" || r.Release == nil || r.Release.ApprovalPolicy.Required() == 0 || r.Restore != nil || r.Finished() || r.Control.Mode != v.Managed {
		return nil
	}
	p, now := r.Release.ApprovalPolicy, e.now()
	g := v.GateReview{StepID: a.StepID, Iteration: a.Iteration, Required: p.Required(), Status: "Pending", Deadline: a.Deadline, Digest: v.Digest([]any{r.Target, r.ID, r.Subject, r.Revision, r.Control.Epoch, r.Control.Holder, r.Release.ApplicationDigest, r.Release.Generation, r.Release.Candidate.ArtifactDigest, a.ID, a.Iteration, a.Deadline})}
	if cGateRejected(a) {
		g.Votes, g.Status = a.Review.Votes, "Rejected"
		return &g
	}
	if a.Review != nil && a.Review.Digest == g.Digest {
		g.Votes, g.Status = a.Review.Votes, a.Review.Status
	}
	if s := cFirst(cRule{g.Deadline != nil && !now.Before(*g.Deadline) || len(g.Votes) > 0 && !now.Before(g.Votes[0].At.Add(approvalLife(p))), "Expired"}, cRule{r.Release.Incident != nil, "Blocked"}); s != "" {
		g.Status = s
	}
	return &g
}
func (e *Engine) gateReviews(r *v.Run) []v.GateReview {
	out := []v.GateReview{}
	for i := range r.Steps {
		if g := e.gateReview(r, &r.Steps[i]); g != nil {
			out = append(out, *g)
		}
	}
	return out
}
func (e *Engine) reviewGate(ctx context.Context, r *v.Run, req v.Request) (err error) {
	defer cCatch(&err)
	in, a, now := req.Command.Input, workflow.Latest(r, req.Command.Input.StepID), e.now()
	cErr(!independentOf(r, req.Subject), 403, "SELF_APPROVAL", "the proposer and active controller cannot review this gate")
	e.checkProtection(r, now)
	g := e.gateReview(r, a)
	canReset := func(cur *v.GateReview, at time.Time) bool {
		return cur != nil && cur.Status == "Expired" && (cur.Deadline == nil || at.Before(*cur.Deadline)) && r.Release.Incident == nil && !cGateRejected(a)
	}
	reset := canReset(g, now)
	if reset {
		g.Votes, g.Status = nil, "Pending"
	}
	cConf(g == nil || g.Status != "Pending" || g.Iteration != in.Iteration || g.Digest != in.ApprovalDigest || cGateRejected(a), r, "APPROVAL_STALE", "review the current waiting gate and approval digest")
	cConf(hasVoted(g.Votes, req.Subject), r, "ALREADY_REVIEWED", "each reviewer votes once per gate")
	e.cCastVote(ctx, r.Target, req, &g.Votes, &g.Status, g.Required, func(time.Time) { e.cVerifyGateSite(ctx, r) }, func(at time.Time) {
		e.checkProtection(r, at)
		cur := e.gateReview(r, a)
		cConf(cur == nil || cur.Digest != g.Digest || cGateRejected(a) || cur.Status != "Pending" && !(reset && canReset(cur, at)), r, "APPROVAL_STALE", "gate changed during review")
	})
	a.Review = g
	return nil
}
func (e *Engine) cVerifyGateSite(ctx context.Context, r *v.Run) {
	_, digest, aerr := e.appSpec(ctx, r.Target)
	cConf(aerr != nil || digest != r.Release.ApplicationDigest, r, "APP_STALE", "the application policy or declaration changed")
	cThrow(e.Driver.Verify(ctx, r))
	cThrow(cDriver[applicationDriver](e.Driver, 503, "EXECUTOR_UNAVAILABLE", "release verification is unavailable").VerifyGate(ctx, r))
}
func (e *Engine) cApplyDecision(ctx context.Context, r *v.Run, req v.Request, now time.Time) {
	in, a := req.Command.Input, workflow.Latest(r, req.Command.Input.StepID)
	cConf(r.Control.Mode != v.Managed, r, "CONTROL_CHANGED", "decision requires managed control")
	cConf(a == nil || a.State != v.Waiting || a.Type != "decision" || a.Iteration != in.Iteration || a.Deadline != nil && !now.Before(*a.Deadline), r, "DECISION_STALE", "the specified decision is not waiting or deadline elapsed")
	cConf(in.Decision == "rollback" && len(workflow.RestoreOrder(r)) == 0, r, "NO_ROLLBACK", "there are no recorded application changes to restore")
	step := cTry(e.step(ctx, r, a))
	if in.Decision == "continue" && r.Release != nil {
		p := r.Release.ApprovalPolicy
		cConf(!p.Open(e.now()), r, "WINDOW_CLOSED", "forward progress is outside the configured UTC window")
		e.cVerifyGateSite(ctx, r)
		if p.Required() > 0 {
			auth := cTry(policy.Snapshot(ctx, e.Policy))
			e.cForwardApproval(ctx, auth, r.Target, r.Control.Holder, p, r.Release.Approval)
			cConf(cGateRejected(a) || a.Review == nil || a.Review.Status != "Approved", r, "APPROVAL_REQUIRED", "obtain current independent gate reviews before continuing")
			cVerifyVotes(ctx, auth, r.Target, r.Control.Holder, p.Required(), a.Review.Votes)
			e.checkProtection(r, e.now())
			g := e.gateReview(r, a)
			cConf(r.Release.Incident != nil, r, "CIRCUIT_OPEN", "protection tripped during review")
			cConf(g == nil || g.Status != "Approved", r, "APPROVAL_REQUIRED", "obtain current independent gate reviews before continuing")
		}
		cConf(!p.Open(e.now()), r, "WINDOW_CLOSED", "change window closed during verification")
	}
	now = e.now()
	cConf(a.Deadline != nil && !now.Before(*a.Deadline), r, "DECISION_STALE", "decision deadline elapsed")
	a.BusinessVerdict, a.Decision, a.DecidedBy, a.DecisionReason, a.EvidenceRefs, a.State = in.BusinessVerdict, in.Decision, req.Subject, in.Reason, in.EvidenceRefs, v.Succeeded
	workflow.Finish(a, step, now)
	if in.Decision == "continue" {
		r.Control.Assignment, r.State = nil, v.Running
	} else if to := map[string]string{"takeover": v.Delegated, "rollback": "rollback", "stop": "cancel"}[in.Decision]; to != "" {
		beginHandoff(r, req, to, "decision")
	}
}
