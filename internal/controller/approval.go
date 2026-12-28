package controller

import (
	"context"
	"slices"
	"strings"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/policy"
	"agentcd/internal/workflow"
)

func validateReview(c v.Command) error {
	in := c.Input
	if strings.TrimSpace(in.Reason) == "" {
		return workflow.Invalid("a review requires a reason")
	}
	if c.Kind == "propose" {
		if !slices.Contains([]string{"release", "repair", "adopt"}, in.Mode) || !previewPattern.MatchString(in.PreviewDigest) || len(in.EvidenceRefs) == 0 ||
			in.Mode == "repair" && in.ReleaseVersion != "" || in.Mode != "repair" && !workflow.Version(in.ReleaseVersion) {
			return workflow.Invalid("supply release, repair or adopt with previewDigest, evidenceRefs and releaseVersion except for repair")
		}
		return nil
	}
	if !previewPattern.MatchString(in.ApprovalDigest) || in.Mode != "reject" && in.Mode != "approve" && !(c.Kind == "review" && in.Mode == "withdraw") {
		return workflow.Invalid("review the exact approvalDigest with approve, reject or a proposal withdrawal")
	}
	if c.Kind == "vote" && (in.BaseRevision < 1 || in.Epoch < 1 || in.RunID == "" || in.StepID == "" || in.Iteration < 1 || len(in.EvidenceRefs) == 0) {
		return workflow.Invalid("review requires current run, epoch, revision, step, iteration and external evidence reference")
	}
	return nil
}

func approvalLife(p v.ApprovalPolicy) time.Duration {
	if p.TTLSeconds == 0 {
		return 15 * time.Minute
	}
	return seconds(p.TTLSeconds)
}

func approvalStatus(a *v.Approval, now time.Time) string {
	if a == nil {
		return "None"
	}
	if (a.Status == "Pending" || a.Status == "Approved") && !now.Before(a.Deadline) {
		return "Expired"
	}
	return a.Status
}

func (e *Engine) Approval(ctx context.Context, who string, t v.Target) (map[string]any, error) {
	s, err := e.retainedState(ctx, who, t)
	if err != nil {
		return nil, err
	}
	app, _, err := e.appSpec(ctx, t)
	if err != nil {
		return nil, err
	}
	p := app.Approval
	now := e.now()
	status := approvalStatus(s.Approval, now)
	out := map[string]any{"target": t, "policy": p, "required": p.Required(), "windowOpen": p.Open(now), "status": status}
	if a := s.Approval; a != nil {
		out["proposal"] = a
		_, err = e.authorize(ctx, who, t, "approve")
		out["canReview"] = status == "Pending" && err == nil && a.Subject != who && !hasVoted(a.Votes, who)
		out["canWithdraw"] = false
		if a.Subject == who && (status == "Pending" || status == "Approved") {
			_, err = e.authorize(ctx, who, t, "propose")
			out["canWithdraw"] = err == nil
		}
	}
	return out, nil
}

func hasVoted(votes []v.Vote, who string) bool {
	return slices.ContainsFunc(votes, func(vote v.Vote) bool { return vote.Reviewer == who })
}

// Rebuild as the proposer. Reviewers need no permission to deploy, acquire a
// binding, or read arbitrary configuration or scripts to assess the change.
func (e *Engine) describeProposal(ctx context.Context, p *v.Proposal, s *v.TargetState) error {
	if s.Run != nil && !s.Run.Finished() {
		return v.Err(409, "TARGET_BUSY", "review needs an idle target")
	}
	auth, err := e.readAccess(ctx, p.Subject, p.Target)
	if err != nil {
		return err
	}
	g, err := auth.Check(ctx, p.Subject, p.Target, v.Action{Type: "propose"})
	if err != nil {
		return err
	}
	p.PolicyVersion = g.Version
	app, digest, err := e.appSpec(ctx, p.Target)
	if err != nil {
		return err
	}
	p.Policy = app.Approval
	if p.Policy.Required() == 0 {
		return v.Err(409, "APPROVAL_NOT_REQUIRED", "this target does not require independent review")
	}
	p.Changes = []v.ChangeSummary{}
	preview := ""
	switch p.Scope {
	case "release":
		plan, err := e.releasePlan(ctx, p.Subject, p.Target, p.ReleaseVersion, nil)
		if err != nil {
			return err
		}
		if !plan.Allowed {
			return v.Err(409, "PREVIEW_STALE", "release preview is blocked")
		}
		preview = plan.PreviewDigest
		p.Image, p.ConfigDigest = plan.Release.Candidate.Image, plan.Release.Candidate.ConfigDigest
		for _, x := range plan.Impacts {
			if x.Effect != "read" && x.Resource != "" {
				p.Changes = append(p.Changes, v.ChangeSummary{Resource: x.Resource, Effect: x.Effect, UID: x.UID})
			}
		}
	case "adopt":
		plan, _, err := e.adoptionPlan(ctx, p.Subject, p.Target, p.ReleaseVersion)
		if err != nil {
			return err
		}
		preview = plan.PreviewDigest
		p.Image, p.ConfigDigest = plan.Stable.Image, plan.Stable.ConfigDigest
		for _, x := range plan.Stable.Adopted.Resources {
			p.Changes = append(p.Changes, v.ChangeSummary{Resource: x.Resource.String(), Effect: "adopt", UID: x.UID})
		}
	case "repair":
		view, _, err := e.inspect(ctx, p.Subject, app, digest, s)
		if err != nil {
			return err
		}
		if !view.Allowed {
			return v.Err(409, "PREVIEW_STALE", "repair preview is no longer actionable")
		}
		preview = view.PreviewDigest
		p.Image, p.ConfigDigest = s.Application.Stable.Image, s.Application.Stable.ConfigDigest
		for _, d := range driftFields(view) {
			p.Changes = append(p.Changes, v.ChangeSummary{Resource: d.Resource.String(), Effect: "repair", UID: d.UID, Fields: []string{d.Field}})
		}
	}
	if preview == "" || preview != p.PreviewDigest {
		return v.Err(409, "PREVIEW_STALE", "inspect the current change and submit a new proposal")
	}
	return nil
}

func (e *Engine) reviewProposal(ctx context.Context, req v.Request, s *v.TargetState) (*v.Run, error) {
	in, now := req.Command.Input, e.now()
	a := s.Approval
	status := approvalStatus(a, now)
	event := "approval.reviewed"
	if req.Command.Kind == "propose" {
		if status == "Pending" || status == "Approved" {
			return nil, v.Err(409, "APPROVAL_PENDING", "withdraw, reject or consume the current proposal first")
		}
		x := v.Proposal{ID: req.RunID, Target: req.Target, Subject: req.Subject, Scope: in.Mode, ReleaseVersion: in.ReleaseVersion, PreviewDigest: in.PreviewDigest, EvidenceRefs: in.EvidenceRefs, Reason: in.Reason}
		if err := e.describeProposal(ctx, &x, s); err != nil {
			return nil, err
		}
		x.CreatedAt = e.now()
		x.Deadline = x.CreatedAt.Add(approvalLife(x.Policy))
		a = &v.Approval{Proposal: x, Digest: v.Digest(x), Status: "Pending"}
		s.Approval = a
		event = "approval.requested"
	} else {
		if a == nil || !slices.Contains([]string{"Pending", "Approved"}, status) || a.Digest != in.ApprovalDigest || a.Digest != v.Digest(a.Proposal) {
			return nil, v.Err(409, "APPROVAL_STALE", "refresh approval_get and inspect the current proposal")
		}
		if in.Mode == "withdraw" {
			if req.Subject != a.Subject {
				return nil, v.Err(403, "FORBIDDEN", "only the proposer may withdraw")
			}
			a.Status = "Withdrawn"
		} else {
			if req.Subject == a.Subject {
				return nil, v.Err(403, "SELF_APPROVAL", "the proposer cannot review this change")
			}
			if a.Status != "Pending" || hasVoted(a.Votes, req.Subject) {
				return nil, v.Err(409, "ALREADY_REVIEWED", "each reviewer may vote once on a pending proposal")
			}
			if in.Mode == "approve" {
				current := a.Proposal
				if err := e.describeProposal(ctx, &current, s); err != nil {
					return nil, err
				}
				if v.Digest(current) != a.Digest || !e.now().Before(a.Deadline) {
					return nil, v.Err(409, "APPROVAL_STALE", "the authorization, change or expiry has changed")
				}
			}
			g, err := e.authorize(ctx, req.Subject, req.Target, "approve")
			if err != nil {
				return nil, err
			}
			at := e.now()
			if !at.Before(a.Deadline) {
				return nil, v.Err(409, "APPROVAL_STALE", "proposal expired during review")
			}
			a.Votes = append(a.Votes, v.Vote{Reviewer: req.Subject, Mode: in.Mode, Reason: in.Reason, At: at, PolicyVersion: g.Version})
			if in.Mode == "reject" {
				a.Status = "Rejected"
			} else if len(a.Votes) == a.Policy.Required() {
				a.Status = "Approved"
			}
		}
	}
	if err := e.emit(ctx, req.Target, &s.Feed, v.DeliveryEvent{Type: event, RunID: req.RunID, Version: a.ReleaseVersion, Digest: a.Digest, Status: a.Status, Deadline: &a.Deadline}); err != nil {
		return nil, err
	}
	r := e.auditRun(req)
	r.Approval = a
	return r, nil
}

func verifyVotes(ctx context.Context, auth policy.Access, t v.Target, actor string, required int, votes []v.Vote) error {
	if len(votes) != required {
		return v.Err(409, "APPROVAL_REQUIRED", "missing independent reviews")
	}
	for i, vote := range votes {
		if vote.Mode != "approve" || vote.Reviewer == actor || hasVoted(votes[:i], vote.Reviewer) {
			return v.Err(409, "APPROVAL_REQUIRED", "reviewers must be distinct from the executor")
		}
		for _, kind := range []string{"read", "approve"} {
			g, err := auth.Check(ctx, vote.Reviewer, t, v.Action{Type: kind})
			if err != nil || kind == "approve" && g.Version != vote.PolicyVersion {
				return v.Err(409, "APPROVAL_STALE", "reviewer authorization changed")
			}
		}
	}
	return nil
}

func (e *Engine) consumeApproval(ctx context.Context, p v.ApprovalPolicy, req v.Request, s *v.TargetState) (*v.Approval, error) {
	in, now := req.Command.Input, e.now()
	if !p.Open(now) {
		return nil, v.Err(409, "WINDOW_CLOSED", "outside the configured UTC change window")
	}
	if p.Required() == 0 {
		if in.ApprovalDigest != "" {
			return nil, v.Err(409, "APPROVAL_STALE", "policy no longer requires a signed proposal")
		}
		if p.Mode == "evidence" && (len(in.EvidenceRefs) == 0 || strings.TrimSpace(in.Reason) == "") {
			return nil, v.Err(409, "EVIDENCE_REQUIRED", "attach a reason and evidence references for this change")
		}
		return nil, checkProofTime(req.ArtifactProof, now)
	}
	a := s.Approval
	if in.ApprovalDigest == "" || a == nil || a.Status != "Approved" {
		return nil, v.Err(409, "APPROVAL_REQUIRED", "obtain independent review using approval_request")
	}
	if approvalStatus(a, now) != "Approved" || a.Digest != in.ApprovalDigest || a.Digest != v.Digest(a.Proposal) || a.Subject != req.Subject || a.Target != req.Target || a.Policy != p || a.Scope != req.Command.Kind || a.PreviewDigest != in.PreviewDigest || a.ReleaseVersion != in.ReleaseVersion {
		return nil, v.Err(409, "APPROVAL_STALE", "approval does not cover this exact live change and identity")
	}
	auth, err := policy.Snapshot(ctx, e.Policy)
	if err != nil {
		return nil, err
	}
	g, err := auth.Check(ctx, a.Subject, a.Target, v.Action{Type: "propose"})
	if err != nil || g.Version != a.PolicyVersion {
		return nil, v.Err(409, "APPROVAL_STALE", "proposer authority changed")
	}
	if err = verifyVotes(ctx, auth, a.Target, a.Subject, p.Required(), a.Votes); err != nil {
		return nil, err
	}
	// The authorization snapshot can take long enough to cross either bound.
	now = e.now()
	if !now.Before(a.Deadline) {
		return nil, v.Err(409, "APPROVAL_STALE", "proposal expired while verifying the votes")
	}
	if !p.Open(now) {
		return nil, v.Err(409, "WINDOW_CLOSED", "change window closed while verifying the votes")
	}
	if err = checkProofTime(req.ArtifactProof, now); err != nil {
		return nil, err
	}
	a.Status, a.ConsumedBy = "Consumed", req.RunID
	return a, nil
}

// Undo operations are always governed by their own restore permissions.
// Closing a window or revoking a vote cannot disable emergency restoration.
func (e *Engine) forwardApproval(ctx context.Context, auth policy.Access, t v.Target, who string, p v.ApprovalPolicy, a *v.Approval) error {
	if !p.Open(e.now()) {
		return v.Err(409, "WINDOW_CLOSED", "change window closed before dispatch")
	}
	if p.Required() == 0 {
		return nil
	}
	if a == nil || a.Status != "Consumed" || a.Policy != p || a.Target != t || v.Digest(a.Proposal) != a.Digest {
		return v.Err(409, "APPROVAL_STALE", "missing or changed approval")
	}
	return verifyVotes(ctx, auth, t, who, p.Required(), a.Votes)
}
