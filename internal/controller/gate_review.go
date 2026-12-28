package controller

import (
	"context"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/policy"
	"agentcd/internal/workflow"
)

// Reviews bind to this immutable release and gate, including the current
// controller epoch. External references are audit records, never fetched.
func (e *Engine) gateReview(r *v.Run, a *v.Attempt) *v.GateReview {
	if a == nil || a.State != v.Waiting || a.Type != "decision" || r.Release == nil || r.Release.ApprovalPolicy.Required() == 0 || r.Restore != nil || r.Finished() || r.Control.Mode != v.Managed {
		return nil
	}
	p := r.Release.ApprovalPolicy
	g := v.GateReview{StepID: a.StepID, Iteration: a.Iteration, Required: p.Required(), Status: "Pending", Deadline: a.Deadline}
	g.Digest = v.Digest([]any{r.Target, r.ID, r.Subject, r.Revision, r.Control.Epoch, r.Control.Holder, r.Release.ApplicationDigest, r.Release.Generation, r.Release.Candidate.ArtifactDigest, a.ID, a.Iteration, a.Deadline})
	if a.Review != nil && a.Review.Digest == g.Digest {
		g.Votes = a.Review.Votes
		g.Status = a.Review.Status
	}
	now := e.now()
	if g.Deadline != nil && !now.Before(*g.Deadline) {
		g.Status = "Expired"
	} else if r.Release.Incident != nil {
		g.Status = "Blocked"
	} else if len(g.Votes) > 0 && !now.Before(g.Votes[0].At.Add(approvalLife(p))) {
		g.Status = "Expired"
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

func independentOf(r *v.Run, who string) bool {
	return who != r.Subject && who != r.Control.Holder
}

func (e *Engine) reviewGate(ctx context.Context, r *v.Run, req v.Request) error {
	in := req.Command.Input
	a := workflow.Latest(r, in.StepID)
	if !independentOf(r, req.Subject) {
		return v.Err(403, "SELF_APPROVAL", "the proposer and active controller cannot review this gate")
	}
	e.checkProtection(r, e.now())
	g := e.gateReview(r, a)
	if g == nil || g.Status != "Pending" || g.Iteration != in.Iteration || g.Digest != in.ApprovalDigest {
		return conflict(r, "APPROVAL_STALE", "review the current waiting gate and approval digest")
	}
	if hasVoted(g.Votes, req.Subject) {
		return conflict(r, "ALREADY_REVIEWED", "each reviewer votes once per gate")
	}
	if in.Mode == "approve" {
		if err := e.verifyGateSite(ctx, r); err != nil {
			return err
		}
	}
	grant, err := e.authorize(ctx, req.Subject, r.Target, "approve")
	if err != nil {
		return err
	}
	e.checkProtection(r, e.now())
	if current := e.gateReview(r, a); current == nil || current.Status != "Pending" || current.Digest != g.Digest {
		return conflict(r, "APPROVAL_STALE", "gate changed during review")
	}
	g.Votes = append(g.Votes, v.Vote{Reviewer: req.Subject, At: e.now(), Mode: in.Mode, Reason: in.Reason, EvidenceRefs: in.EvidenceRefs, PolicyVersion: grant.Version})
	if in.Mode == "reject" {
		g.Status = "Rejected"
	} else if len(g.Votes) == g.Required {
		g.Status = "Approved"
	}
	a.Review = g
	return nil
}

func (e *Engine) verifyGateSite(ctx context.Context, r *v.Run) error {
	_, digest, err := e.appSpec(ctx, r.Target)
	if err != nil || digest != r.Release.ApplicationDigest {
		return conflict(r, "APP_STALE", "the application policy or declaration changed")
	}
	if err = e.Driver.Verify(ctx, r); err != nil {
		return err
	}
	driver, ok := e.Driver.(applicationDriver)
	if !ok {
		return v.Err(503, "EXECUTOR_UNAVAILABLE", "release verification is unavailable")
	}
	return driver.VerifyGate(ctx, r)
}

func (e *Engine) approveContinuation(ctx context.Context, r *v.Run, a *v.Attempt) error {
	if r.Release == nil {
		return nil
	}
	p := r.Release.ApprovalPolicy
	if !p.Open(e.now()) {
		return conflict(r, "WINDOW_CLOSED", "forward progress is outside the configured UTC window")
	}
	if err := e.verifyGateSite(ctx, r); err != nil {
		return err
	}
	if p.Required() == 0 {
		if !p.Open(e.now()) {
			return conflict(r, "WINDOW_CLOSED", "change window closed during verification")
		}
		return nil
	}
	auth, err := policy.Snapshot(ctx, e.Policy)
	if err != nil {
		return err
	}
	if err = e.forwardApproval(ctx, auth, r.Target, r.Control.Holder, p, r.Release.Approval); err != nil {
		return err
	}
	if a.Review == nil || a.Review.Status != "Approved" {
		return conflict(r, "APPROVAL_REQUIRED", "obtain current independent gate reviews before continuing")
	}
	if err = verifyVotes(ctx, auth, r.Target, r.Control.Holder, p.Required(), a.Review.Votes); err != nil {
		return err
	}
	e.checkProtection(r, e.now())
	if r.Release.Incident != nil {
		return conflict(r, "CIRCUIT_OPEN", "protection tripped during review")
	}
	if g := e.gateReview(r, a); g == nil || g.Status != "Approved" {
		return conflict(r, "APPROVAL_REQUIRED", "obtain current independent gate reviews before continuing")
	}
	if !p.Open(e.now()) {
		return conflict(r, "WINDOW_CLOSED", "change window closed during review")
	}
	return nil
}

func (e *Engine) applyDecision(ctx context.Context, r *v.Run, req v.Request, now time.Time) error {
	in, actor := req.Command.Input, req.Subject
	if r.Control.Mode != v.Managed {
		return conflict(r, "CONTROL_CHANGED", "decision requires managed control")
	}
	a := workflow.Latest(r, in.StepID)
	if a == nil || a.State != v.Waiting || a.Type != "decision" || a.Iteration != in.Iteration {
		return conflict(r, "DECISION_STALE", "the specified decision is not waiting")
	}
	checkTime := func(at time.Time) error {
		if a.Deadline != nil && !at.Before(*a.Deadline) {
			return conflict(r, "DECISION_STALE", "decision deadline elapsed")
		}
		return nil
	}
	if err := checkTime(now); err != nil {
		return err
	}
	if in.Decision == "rollback" && len(workflow.RestoreOrder(r)) == 0 {
		return conflict(r, "NO_ROLLBACK", "there are no recorded application changes to restore")
	}
	step, err := e.step(ctx, r, a)
	if err != nil {
		return err
	}
	if in.Decision == "continue" {
		if err = e.approveContinuation(ctx, r, a); err != nil {
			return err
		}
	}
	now = e.now()
	if err = checkTime(now); err != nil {
		return err
	}
	a.BusinessVerdict = in.BusinessVerdict
	a.Decision = in.Decision
	a.DecidedBy, a.DecisionReason, a.EvidenceRefs = actor, in.Reason, in.EvidenceRefs
	a.State = v.Succeeded
	workflow.Finish(a, step, now)
	switch in.Decision {
	case "continue":
		r.State = v.Running
	case "takeover":
		beginHandoff(r, req, v.Delegated, "decision")
	case "rollback":
		beginHandoff(r, req, "rollback", "decision")
	case "stop":
		beginHandoff(r, req, "cancel", "decision")
	}
	return nil
}
