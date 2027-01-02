package controller

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"strconv"
	"strings"
	"time"

	v "agentcd/api/v1alpha1"
	ct "agentcd/internal/contract"
	"agentcd/internal/notification"
	"agentcd/internal/policy"
	"agentcd/internal/store"
	"agentcd/internal/workflow"
)

// isHuman evaluates whether subject is a verified human principal.
// Hard security invariant: empty, anonymous, ServiceAccount usernames
// ("system:serviceaccount:" case-insensitive), and ServiceAccount groups
// ("system:serviceaccounts" / "system:serviceaccounts:*") are ALWAYS non-human.
func (e *Engine) isHuman(ctx context.Context, subject string) bool {
	trimmed := strings.TrimSpace(subject)
	if v.IsNonHumanSubject(trimmed) {
		return false
	}
	if p, ok := v.PrincipalFromContext(ctx); ok && strings.TrimSpace(p.Subject) == trimmed {
		if hasServiceAccountGroup(p.Groups) {
			return false
		}
		if p.PrincipalClass != "" {
			return p.IsHuman
		}
		if p.IsHuman {
			return true
		}
		return e.Human.IsHuman(trimmed, p.Groups)
	}
	return e.Human.IsHuman(trimmed, nil)
}

func hasServiceAccountGroup(groups []string) bool {
	for _, g := range groups {
		lg := strings.ToLower(strings.TrimSpace(g))
		if lg == "system:serviceaccounts" || strings.HasPrefix(lg, "system:serviceaccounts:") {
			return true
		}
	}
	return false
}

func (e *Engine) requireHuman(ctx context.Context, subject string, required bool, msg string) {
	fail(required && !e.isHuman(ctx, subject), 403, v.CodeHumanApprovalRequired, "%s", msg)
}

func isAIDraftedProposal(a *v.Approval) bool {
	return a != nil && a.Policy.RequireHuman && !a.SubjectIsHuman
}

func isAIDraftedRelease(r *v.Run) bool {
	return r != nil && r.Release != nil && isAIDraftedProposal(r.Release.Approval)
}

// targetApprovalPolicy looks up the configured ApprovalPolicy for a target,
// checking DeliveryApplication first and ManifestBundle second.
// Non-NotFound errors (transient store failures or invalid declarations) are
// returned so callers fail closed rather than bypassing requireHuman.
func (e *Engine) targetApprovalPolicy(ctx context.Context, t v.Target) (v.ApprovalPolicy, bool, error) {
	name := applicationName(t)
	appRow, appRowErr := e.DB.Get(ctx, store.Applications, name)
	if appRowErr != nil && !errors.Is(appRowErr, store.NotFound) {
		return v.ApprovalPolicy{}, false, appRowErr
	}
	bndRow, bndRowErr := e.DB.Get(ctx, store.Bundles, name)
	if bndRowErr != nil && !errors.Is(bndRowErr, store.NotFound) {
		return v.ApprovalPolicy{}, false, bndRowErr
	}
	if appRowErr == nil && bndRowErr == nil {
		return v.ApprovalPolicy{}, false, v.Err(409, v.CodeOwnershipConflict, "%s is declared as both a DeliveryApplication and a ManifestBundle", t)
	}
	if appRowErr == nil {
		ent, err := e.decodeAppEnt(appRow, t)
		if err != nil {
			return v.ApprovalPolicy{}, false, err
		}
		return ent.spec.Approval, true, nil
	}
	if bndRowErr == nil {
		ent, err := e.decodeBundleEnt(bndRow, t)
		if err != nil {
			return v.ApprovalPolicy{}, false, err
		}
		return ent.spec.Approval, true, nil
	}
	return v.ApprovalPolicy{}, false, nil
}

func (e *Engine) runApprovalPolicy(ctx context.Context, r *v.Run) (v.ApprovalPolicy, error) {
	if r != nil {
		if r.Release != nil {
			return r.Release.ApprovalPolicy, nil
		}
		if r.Bundle != nil {
			return r.Bundle.ApprovalPolicy, nil
		}
		if r.Approval != nil {
			return r.Approval.Policy, nil
		}
		p, ok, err := e.targetApprovalPolicy(ctx, r.Target)
		if err != nil {
			return v.ApprovalPolicy{}, err
		}
		if ok {
			return p, nil
		}
	}
	return v.ApprovalPolicy{}, nil
}

func isReadOnlyDiagnosticJob(grant policy.Grant, action *v.Action) bool {
	return action != nil && action.Type == "job" && grant.Job != nil && grant.Job.ReadOnly
}

// enforceHumanCommand enforces approval.requireHuman=true at admission and execution boundaries.
// Non-human callers (including any system:serviceaccount:) are permitted only for read-only
// diagnostic jobs, proposal drafting (propose), withdrawal of own drafts, non-binding gate
// assessments (run_review mode=assess), and read/catalog/inbox operations.
func (e *Engine) enforceHumanCommand(ctx context.Context, reqRow v.Request, actionGrant policy.Grant, existingRun *v.Run) {
	if e.isHuman(ctx, reqRow.Subject) {
		return
	}
	kind, inp, who := reqRow.Command.Kind, reqRow.Command.Input, reqRow.Subject
	switch kind {
	case "propose", "register", "bundleRegister", "inboxAck", "subscribe", "unsubscribe", "delivery", "notifyControl":
		return
	case "review":
		if inp.Mode == "withdraw" {
			return
		}
		if p, ok := ct.Must2(e.targetApprovalPolicy(ctx, reqRow.Target)); ok && p.RequireHuman {
			e.requireHuman(ctx, who, true, "human identity required to approve or reject this proposal")
		}
	case "vote":
		if inp.Mode == "assess" {
			return
		}
		p := ct.Must(e.runApprovalPolicy(ctx, existingRun))
		if !p.RequireHuman {
			if tp, ok := ct.Must2(e.targetApprovalPolicy(ctx, reqRow.Target)); ok {
				p = tp
			}
		}
		e.requireHuman(ctx, who, p.RequireHuman, "human identity required to approve or reject this gate")
	case "decide", "control", "coordinate":
		p := ct.Must(e.runApprovalPolicy(ctx, existingRun))
		if !p.RequireHuman {
			if tp, ok := ct.Must2(e.targetApprovalPolicy(ctx, reqRow.Target)); ok {
				p = tp
			}
		}
		e.requireHuman(ctx, who, p.RequireHuman, "human identity required for "+kind+" on a human-gated target")
	case "environment":
		e.requireHuman(ctx, who, inp.EnvironmentAction != "provision", "removing an application requires a human identity")
	case "bundleSubmit", "bundleRollback":
		if inp.Prune {
			e.requireHuman(ctx, who, true, "human identity required for "+kind+" with prune=true")
		}
		if p, ok := ct.Must2(e.targetApprovalPolicy(ctx, reqRow.Target)); ok && p.RequireHuman {
			e.requireHuman(ctx, who, true, "human identity required for "+kind+" on this target")
		}
	case "release", "adopt", "repair", "rebaseline", reconcileTemplate, "manage", "bundleAdopt", "bundleRepair":
		if p, ok := ct.Must2(e.targetApprovalPolicy(ctx, reqRow.Target)); ok && p.RequireHuman {
			e.requireHuman(ctx, who, true, "human identity required for "+kind+" on this target")
		}
	case "operation":
		if isReadOnlyDiagnosticJob(actionGrant, inp.Action) {
			return
		}
		if inp.Action != nil && inp.Action.Type == "rollback" && inp.Action.SourceRunID != "" {
			src, rerr := e.readRun(ctx, inp.Action.SourceRunID)
			if rerr != nil {
				if !errors.Is(rerr, store.NotFound) {
					ct.Check(rerr)
				}
			} else if src.Target == reqRow.Target && ct.Must(e.runApprovalPolicy(ctx, src)).RequireHuman {
				e.requireHuman(ctx, who, true, "human identity required to roll back a human-gated run")
			}
		}
		if existingRun != nil && ct.Must(e.runApprovalPolicy(ctx, existingRun)).RequireHuman {
			e.requireHuman(ctx, who, true, "human identity required for mutating operations on a human-gated run")
		}
		if p, ok := ct.Must2(e.targetApprovalPolicy(ctx, reqRow.Target)); ok && p.RequireHuman {
			e.requireHuman(ctx, who, true, "human identity required for mutating operations on this target")
		}
	}
}

// isZeroWriteProposer reports whether caller is a non-human proposer drafting a
// preview/proposal for a target whose ApprovalPolicy requires human execution.
func (e *Engine) isZeroWriteProposer(ctx context.Context, auth policy.Access, who string, t v.Target, p v.ApprovalPolicy) bool {
	return p.RequireHuman && !e.isHuman(ctx, who) && canAct(ctx, auth, who, t, "propose")
}

// lookupTargetJobTemplate locates a registered JobTemplate for target across ReleasePolicy
// records when a zero-write AI proposer drafts a proposal or previews lifecycle hooks.
func (e *Engine) lookupTargetJobTemplate(ctx context.Context, auth policy.Access, who string, t v.Target, name string) (*v.JobTemplate, error) {
	if g, err := auth.Check(ctx, who, t, v.Action{Type: "job", Template: name}); err == nil && g.Job != nil {
		return g.Job, nil
	}
	if e.DB == nil {
		return nil, v.Err(403, "FORBIDDEN", "job template %q not available for %s", name, t)
	}
	rows, err := e.DB.List(ctx, store.Policies)
	if err != nil {
		return nil, err
	}
	var found *v.JobTemplate
	var foundDigest string
	matchList := func(list []string, val string) bool {
		return slices.Contains(list, "*") || slices.Contains(list, val)
	}
	for _, row := range rows {
		var pol v.Policy
		if ct.Strict(row.Spec, &pol) != nil {
			continue
		}
		for _, r := range pol.Rules {
			if !matchList(r.Namespaces, t.Namespace) || !matchList(r.Apps, t.App) || !matchList(r.Actions, "job") {
				continue
			}
			for i := range r.Jobs {
				j := r.Jobs[i]
				if j.Name != name || j.BoundTarget != nil && *j.BoundTarget != t {
					continue
				}
				dig := v.Digest(j)
				if found != nil && foundDigest != dig {
					return nil, v.Err(409, "TEMPLATE_CONFLICT", "conflicting definitions for job template %q", name)
				}
				cp := j
				found, foundDigest = &cp, dig
			}
		}
	}
	if found == nil {
		return nil, v.Err(404, "TEMPLATE_NOT_FOUND", "registered job template %q not found for %s", name, t)
	}
	return found, nil
}

// describeOperationProposal fills in control-plane ground-truth fields for
// approval_request(mode="operation") so humans review exact template digests and JobEffects.
func (e *Engine) describeOperationProposal(ctx context.Context, auth policy.Access, p *v.Proposal, s *v.TargetState, appFound, bundleFound bool) string {
	var op v.Action
	switch {
	case p.Operation != nil:
		op = *p.Operation
		if p.OperationTemplate != "" {
			fail(op.Type != "job" || op.Template != p.OperationTemplate, 422, "INVALID_PLAN", "operationTemplate and action must match")
		}
	case p.OperationTemplate != "":
		op = v.Action{Type: "job", Template: p.OperationTemplate}
		p.Operation = &op
	default:
		fail(true, 422, "INVALID_PLAN", "operation proposal requires operationTemplate or action")
	}
	ct.Check(workflow.Action(op))
	fail(appFound && requiresManagedPlan(op), 409, "MANAGED_APPLICATION", "managed applications only accept registered job templates for Day-2 operations")
	fail(bundleFound && requiresManagedPlan(op), 409, "BUNDLE_TARGET", "manifest bundles only accept registered job templates for Day-2 operations")
	if op.Type == "job" {
		tpl := ct.Must(e.lookupTargetJobTemplate(ctx, auth, p.Subject, p.Target, op.Template))
		effect := policy.JobEffect(*tpl)
		tplDigest := v.Digest(tpl)
		p.OperationTemplate, p.Image = op.Template, tpl.Image
		fields := []string{"template:" + op.Template, "effect:" + effect.Type, "reversibility:" + effect.Reversibility, "verification:" + effect.Verification}
		if tpl.ReadOnly {
			fields = append(fields, "readOnly:true")
		}
		if effect.Instructions != "" {
			fields = append(fields, "receipt:"+effect.Instructions)
		}
		p.Changes = append(p.Changes, v.ChangeSummary{
			Resource: "JobTemplate/" + op.Template,
			Effect:   effect.Type + "/" + effect.Reversibility + "/" + effect.Verification,
			UID:      tplDigest[:16],
			Fields:   fields,
		})
		preview := v.Digest([]any{"operation", p.Target, op, tplDigest, effect})
		if p.PreviewDigest == "" {
			p.PreviewDigest = preview
		}
		return preview
	}
	res := op.Resource()
	p.Changes = append(p.Changes, v.ChangeSummary{
		Resource: cmp.Or(res.String(), op.Type),
		Effect:   op.Type,
	})
	preview := v.Digest([]any{"operation", p.Target, op})
	if p.PreviewDigest == "" {
		p.PreviewDigest = preview
	}
	return preview
}

// verifyHumanVotes enforces human identity and distinctness invariants on recorded votes.
func verifyHumanVotes(ctx context.Context, auth policy.Access, t v.Target, actor string, p v.ApprovalPolicy, subject string, aiDrafted bool, votes []v.Vote) {
	if !p.RequireHuman {
		verifyVotes(ctx, auth, t, actor, p.Required(), votes)
		return
	}
	fail(v.IsServiceAccountSubject(actor) || strings.TrimSpace(actor) == "", 403, v.CodeHumanApprovalRequired, "human identity required for execution")
	fail(len(votes) != p.Required(), 409, "APPROVAL_REQUIRED", "missing independent human reviews")
	for i, vote := range votes {
		fail(vote.Mode != "approve", 409, "APPROVAL_REQUIRED", "approval requires approve votes")
		fail(!vote.IsHuman || v.IsServiceAccountSubject(vote.Reviewer), 403, v.CodeHumanApprovalRequired, "all approval votes must come from verified humans")
		fail(hasVoted(votes[:i], vote.Reviewer), 409, "APPROVAL_REQUIRED", "reviewers must be distinct")
		fail(vote.Reviewer == subject, 403, "SELF_APPROVAL", "proposer cannot approve their own proposal")
		if !aiDrafted {
			fail(vote.Reviewer == actor, 409, "APPROVAL_REQUIRED", "reviewers must be distinct from the executor")
		}
		g, gerr := checkPerms(ctx, auth, vote.Reviewer, t, "read", "approve")
		fail(gerr != nil || g.Version != vote.PolicyVersion, 409, "APPROVAL_STALE", "reviewer authorization changed")
	}
	if aiDrafted && p.Required() > 1 {
		// In dual mode on an AI-drafted proposal, there must be at least 2 distinct humans
		// (already guaranteed by len(votes) == 2 and distinctness above, and at least one != actor).
		other := slices.ContainsFunc(votes, func(vt v.Vote) bool { return vt.Reviewer != actor })
		fail(!other, 403, "SELF_APPROVAL", "dual mode requires a second distinct human reviewer")
	}
}

// verifyOperationProposal re-verifies the live JobTemplate digest and JobEffect
// against the proposal's PreviewDigest so modified scripts/images cannot execute
// under a stale approval regardless of whether the proposer was human or AI.
func (e *Engine) verifyOperationProposal(ctx context.Context, auth policy.Access, who string, reqRow v.Request, a *v.Approval) {
	inp := reqRow.Command.Input
	fail(inp.Action == nil || a.Operation == nil || v.Digest(*a.Operation) != v.Digest(*inp.Action), 409, "APPROVAL_STALE", "operation does not match the reviewed proposal")
	if inp.Action.Type == "job" {
		g := ct.Must(auth.Check(ctx, who, reqRow.Target, *inp.Action))
		fail(g.Job == nil, 403, "FORBIDDEN", "missing Job template")
		wantPrev := v.Digest([]any{"operation", reqRow.Target, *inp.Action, v.Digest(g.Job), policy.JobEffect(*g.Job)})
		fail(a.PreviewDigest != wantPrev, 409, "APPROVAL_STALE", "registered Job template changed since proposal")
	} else {
		wantPrev := v.Digest([]any{"operation", reqRow.Target, *inp.Action})
		fail(a.PreviewDigest != wantPrev, 409, "APPROVAL_STALE", "operation preview changed since proposal")
	}
	fail(inp.PreviewDigest != "" && a.PreviewDigest != inp.PreviewDigest, 409, "APPROVAL_STALE", "approval previewDigest mismatch")
}

// consumeHumanProposal handles single-step (independent) and two-human (dual)
// consumption of an AI-drafted proposal under approval.requireHuman=true.
func (e *Engine) consumeHumanProposal(ctx context.Context, p v.ApprovalPolicy, reqRow v.Request, a *v.Approval, now time.Time, expectedScope string) {
	inp, who := reqRow.Command.Input, reqRow.Subject
	e.requireHuman(ctx, who, true, "human identity required to consume an AI-drafted proposal")
	st := approvalStatus(a, now)
	fail(a == nil || !ct.OneOf(st, "Pending", "Approved"), 409, "APPROVAL_REQUIRED", "obtain an active proposal using approval_request")
	fail(a.Digest != inp.ApprovalDigest || a.Digest != v.Digest(a.Proposal) || a.Target != reqRow.Target || a.Policy != p || a.Scope != expectedScope, 409, "APPROVAL_STALE", "approval does not cover this exact live change and identity")
	auth := ct.Must(policy.Snapshot(ctx, e.Policy))
	switch expectedScope {
	case "release", "adopt", "rebaseline", reconcileTemplate:
		fail(a.ReleaseVersion != inp.ReleaseVersion, 409, "APPROVAL_STALE", "approval releaseVersion mismatch")
		fail(inp.PreviewDigest != "" && a.PreviewDigest != inp.PreviewDigest, 409, "APPROVAL_STALE", "approval previewDigest mismatch")
		fail(ct.OneOf(expectedScope, "rebaseline", reconcileTemplate) && (a.Reason != inp.Reason || !slices.Equal(a.EvidenceRefs, inp.EvidenceRefs)), 409, "APPROVAL_STALE", "reason and evidence must match the reviewed baseline")
	case "repair":
		fail(a.PreviewDigest != inp.PreviewDigest, 409, "APPROVAL_STALE", "approval previewDigest mismatch")
	case "bundle", "bundleAdopt", "bundleRollback":
		fail(a.BundleVersion != inp.BundleVersion || a.PreviewDigest != inp.PreviewDigest, 409, "APPROVAL_STALE", "approval does not cover this bundle preview")
	case "bundleRepair", "bundleUninstall":
		fail(a.PreviewDigest != inp.PreviewDigest, 409, "APPROVAL_STALE", "approval does not cover this bundle repair preview")
	case "operation":
		e.verifyOperationProposal(ctx, auth, who, reqRow, a)
	}
	g, gerr := auth.Check(ctx, a.Subject, a.Target, v.Action{Type: "propose"})
	fail(gerr != nil || g.Version != a.PolicyVersion, 409, "APPROVAL_STALE", "proposer authority changed")
	// Re-verify all prior votes are valid, distinct, human, and unrevoked.
	for i, vote := range a.Votes {
		fail(vote.Mode != "approve", 409, "APPROVAL_REQUIRED", "proposal was not approved")
		fail(!vote.IsHuman || v.IsServiceAccountSubject(vote.Reviewer), 403, v.CodeHumanApprovalRequired, "all approval votes must come from verified humans")
		fail(hasVoted(a.Votes[:i], vote.Reviewer) || vote.Reviewer == a.Subject, 409, "APPROVAL_REQUIRED", "invalid proposal votes")
		vg, verr := checkPerms(ctx, auth, vote.Reviewer, a.Target, "read", "approve")
		fail(verr != nil || vg.Version != vote.PolicyVersion, 409, "APPROVAL_STALE", "reviewer authorization changed")
	}
	// Single-step human consumption:
	// - independent (Required == 1): 0 prior votes + authorized human submitter -> 1 human total (single step!).
	// - dual (Required == 2): 1 prior human vote + distinct authorized human submitter -> 2 distinct humans!
	if len(a.Votes) < p.Required() {
		fail(hasVoted(a.Votes, who), 403, "SELF_APPROVAL", "the same human cannot both review and consume a dual-approval proposal")
		fail(len(a.Votes)+1 < p.Required(), 409, "APPROVAL_REQUIRED", "dual approval requires an independent human review before submission")
		hg, herr := checkPerms(ctx, auth, who, a.Target, "read", "approve")
		fail(herr != nil, 403, "FORBIDDEN", "single-step human consumption requires approve permission")
		a.Votes = append(a.Votes, v.Vote{
			Reviewer:      who,
			IsHuman:       true,
			Mode:          "approve",
			Reason:        cmp.Or(strings.TrimSpace(inp.Reason), "single-step human approval on submission"),
			PolicyVersion: hg.Version,
			At:            e.now(),
		})
	} else {
		verifyHumanVotes(ctx, auth, a.Target, who, p, a.Subject, true, a.Votes)
	}
	now = e.now()
	failAny(!now.Before(a.Deadline), 409, "APPROVAL_STALE", "proposal expired while verifying approvals", !p.Open(now), 409, "WINDOW_CLOSED", "change window closed while verifying approvals")
	checkProofTime(reqRow.ArtifactProof, now)
	a.Status, a.ConsumedBy = "Consumed", reqRow.RunID
}

// gateReviewForAssess returns the GateReview for a waiting decision step so
// run_review(mode="assess") can attach bounded AI assessments even when
// ApprovalPolicy.Required() == 0, while reusing the exact gateReview digest when Required() > 0.
func (e *Engine) gateReviewForAssess(r *v.Run, a *v.Attempt) *v.GateReview {
	if g := e.gateReview(r, a); g != nil {
		return g
	}
	if a == nil || a.State != v.Waiting || a.Type != "decision" || r.Restore != nil || r.Finished() || r.Control.Mode != v.Managed {
		return nil
	}
	dig := v.Digest([]any{r.Target, r.ID, r.Subject, r.Revision, r.Control.Epoch, r.Control.Holder, a.ID, a.Iteration, a.Deadline})
	g := v.GateReview{StepID: a.StepID, Iteration: a.Iteration, Status: "Advisory", Deadline: a.Deadline, Digest: dig}
	if a.Review != nil && a.Review.Digest == dig {
		g.Assessments = slices.Clone(a.Review.Assessments)
	}
	return &g
}

// assessGate appends a bounded, non-binding AI diagnostic assessment to GateReview.Assessments.
// Hard invariants: NEVER counts toward vote quorum, NEVER changes gate status, NEVER advances
// workflow state, and NEVER extends decisionDeadline.
func (e *Engine) assessGate(ctx context.Context, r *v.Run, reqRow v.Request) (err error) {
	defer ct.Catch(&err)
	inp, a, now := reqRow.Command.Input, workflow.Latest(r, reqRow.Command.Input.StepID), e.now()
	e.checkProtection(r, now)
	confAny(r,
		r.Release != nil && r.Release.Incident != nil, "CIRCUIT_OPEN", "cannot assess gate while circuit is open",
		gateRejected(a), "APPROVAL_STALE", "cannot assess a rejected gate",
		a == nil || a.State != v.Waiting || a.Type != "decision" || a.Iteration != inp.Iteration || a.Deadline != nil && !now.Before(*a.Deadline), "DECISION_STALE", "the specified gate is not waiting or its deadline elapsed",
		r.Control.Mode != v.Managed || r.Restore != nil || r.Finished(), "CONTROL_CHANGED", "assessment requires an active waiting gate",
	)
	g := e.gateReviewForAssess(r, a)
	conf(g == nil, r, "DECISION_STALE", "no active gate review for this step")
	conf(inp.ApprovalDigest != "" && inp.ApprovalDigest != g.Digest, r, "APPROVAL_STALE", "assessment approvalDigest does not match current waiting gate")
	fail(len(g.Assessments) >= v.MaxAssessmentsPerGate, 409, "ASSESSMENT_LIMIT", "at most %d assessments may be recorded per gate", v.MaxAssessmentsPerGate)
	summary := cmp.Or(strings.TrimSpace(inp.Summary), strings.TrimSpace(inp.Reason))
	inv(summary == "" || len(summary) > v.MaxAssessmentSummary, "assessment summary must be 1..512 bytes")
	g.Assessments = append(g.Assessments, v.Assessment{
		Subject:        reqRow.Subject,
		Recommendation: inp.Recommendation,
		Summary:        summary,
		EvidenceRefs:   slices.Clone(inp.EvidenceRefs),
		At:             now,
	})
	// Preserve existing Votes, Status, Required, Digest, and Deadline untouched!
	a.Review = g
	return nil
}

// verifyGateDecisionApproval validates gate votes for run_decide(decision="continue"),
// supporting single-step human decide (independent) and 2-human review+decide (dual)
// on AI-drafted proposals when approval.requireHuman=true.
func (e *Engine) verifyGateDecisionApproval(ctx context.Context, auth policy.Access, r *v.Run, a *v.Attempt, actor string) {
	p := r.Release.ApprovalPolicy
	if p.Required() == 0 {
		return
	}
	e.forwardApproval(ctx, auth, r.Target, r.Control.Holder, p, r.Release.Approval)
	if !p.RequireHuman {
		conf(gateRejected(a) || a.Review == nil || a.Review.Status != "Approved", r, "APPROVAL_REQUIRED", "obtain current independent gate reviews before continuing")
		verifyVotes(ctx, auth, r.Target, r.Control.Holder, p.Required(), a.Review.Votes)
		e.checkProtection(r, e.now())
		g := e.gateReview(r, a)
		confAny(r, r.Release.Incident != nil, "CIRCUIT_OPEN", "protection tripped during review", g == nil || g.Status != "Approved", "APPROVAL_REQUIRED", "obtain current independent gate reviews before continuing")
		return
	}
	e.requireHuman(ctx, actor, true, "human identity required to decide this gate")
	conf(gateRejected(a), r, "APPROVAL_REJECTED", "this gate was rejected by a reviewer")
	g := e.gateReview(r, a)
	confAny(r, r.Release.Incident != nil, "CIRCUIT_OPEN", "protection tripped during review", g == nil, "APPROVAL_STALE", "gate is no longer open for review")
	aiDrafted := isAIDraftedRelease(r)
	if !aiDrafted {
		conf(g.Status != "Approved", r, "APPROVAL_REQUIRED", "obtain current independent human gate reviews before continuing")
		verifyHumanVotes(ctx, auth, r.Target, actor, p, r.Subject, false, g.Votes)
		e.checkProtection(r, e.now())
		g2 := e.gateReview(r, a)
		confAny(r, r.Release.Incident != nil, "CIRCUIT_OPEN", "protection tripped during review", g2 == nil || g2.Status != "Approved", "APPROVAL_REQUIRED", "obtain current independent human gate reviews before continuing")
		return
	}
	// AI-drafted release with requireHuman=true:
	// - independent (Required == 1): 1 authorized human can directly call run_decide (no double-click!).
	// - dual (Required == 2): Human A votes approve on the gate, distinct Human B calls run_decide.
	now := e.now()
	ttl := ct.Pick(p.TTLSeconds == 0, 15*time.Minute, seconds(p.TTLSeconds))
	validVotes := g.Votes
	if len(validVotes) > 0 && !now.Before(validVotes[0].At.Add(ttl)) {
		validVotes = nil
	}
	for i, vote := range validVotes {
		fail(vote.Mode != "approve", 409, "APPROVAL_REQUIRED", "gate approval requires approve votes")
		fail(!vote.IsHuman || v.IsServiceAccountSubject(vote.Reviewer), 403, v.CodeHumanApprovalRequired, "gate votes must come from verified humans")
		fail(hasVoted(validVotes[:i], vote.Reviewer), 409, "APPROVAL_REQUIRED", "gate reviewers must be distinct")
		vg, verr := checkPerms(ctx, auth, vote.Reviewer, r.Target, "read", "approve")
		fail(verr != nil || vg.Version != vote.PolicyVersion, 409, "APPROVAL_STALE", "gate reviewer authorization changed")
	}
	if len(validVotes) < p.Required() {
		fail(hasVoted(validVotes, actor), 403, "SELF_APPROVAL", "in dual mode the same human cannot both review and decide the same gate")
		conf(len(validVotes)+1 < p.Required(), r, "APPROVAL_REQUIRED", "dual mode requires an independent human gate vote before continuing")
		_, herr := checkPerms(ctx, auth, actor, r.Target, "read", "approve")
		fail(herr != nil, 403, "FORBIDDEN", "direct human gate decision requires approve permission")
	}
	e.checkProtection(r, e.now())
	g2 := e.gateReview(r, a)
	confAny(r, r.Release.Incident != nil, "CIRCUIT_OPEN", "protection tripped during review", g2 == nil || g2.Digest != g.Digest || gateRejected(a), "APPROVAL_STALE", "gate changed during decision")
}

// humanCanDirectDecide reports whether an authorized human may directly invoke run_decide
// on a waiting gate of a human-gated AI-drafted release without first taking over Holder.
func (e *Engine) humanCanDirectDecide(ctx context.Context, r *v.Run, actor string) bool {
	return r != nil && r.Control.Mode == v.Managed && isAIDraftedRelease(r) && r.Release.ApprovalPolicy.RequireHuman && e.isHuman(ctx, actor)
}

// humanKillSwitch checks if an authorized human pause should immediately preempt an active
// Agent lease, assignment, or non-human controller holder.
func (e *Engine) humanKillSwitch(ctx context.Context, r *v.Run, reqRow v.Request, now time.Time) bool {
	inp, actor, ctrl := reqRow.Command.Input, reqRow.Subject, &r.Control
	if reqRow.Command.Kind != "control" || inp.Control != "pause" || !e.isHuman(ctx, actor) {
		return false
	}
	// Never clobber an active drain (such as rollback or cancel handoff).
	if ctrl.Mode == v.Draining {
		return false
	}
	foreignAssignment := assigned(*ctrl, now) && ctrl.Assignment.Owner != actor
	preempts := ctrl.Mode == v.Delegated || foreignAssignment || (ctrl.Mode == v.Managed && ctrl.Holder != actor)
	if !preempts {
		return false
	}
	reason := cmp.Or(strings.TrimSpace(inp.Reason), "human kill switch pause")
	// Immediately revoke any active Agent lease or claim assignment.
	ctrl.LeaseUntil = nil
	ctrl.Assignment = nil
	ctrl.Holder = actor
	for i := range r.Steps {
		if st := &r.Steps[i]; st.State == v.Started && !st.Sent {
			freezeAttempt(r, st, now)
		}
	}
	r.Event(now, actor, "humanKillSwitch", reqRow.ID, reason)
	if len(r.Blockers()) == 0 {
		ctrl.Mode, ctrl.Epoch, ctrl.Handoff, ctrl.Reason, r.State = v.Suspended, ctrl.Epoch+1, nil, reason, v.Paused
		return true
	}
	// Do NOT increment ctrl.Epoch while blockers are still draining: dispatched
	// attempts must finish persisting their terminal state under the current
	// epoch, after which runHandoff advances ctrl.Epoch and suspends the run.
	beginHandoff(r, reqRow, v.Suspended, reason)
	ctrl.Handoff.CancelActive = true
	return true
}

// buildAuditTrail extracts the structured proposedBy / assessedBy / approvedBy / decidedBy
// governance chain from a run for run_context and audit reporting.
func buildAuditTrail(r *v.Run) M {
	if r == nil {
		return nil
	}
	var proposedBy string
	var assessedBy, approvedBy, decidedBy []string
	addUnique := func(dst *[]string, s string) {
		if s != "" && !slices.Contains(*dst, s) {
			*dst = append(*dst, s)
		}
	}
	collectApproval := func(a *v.Approval) {
		if a == nil {
			return
		}
		if proposedBy == "" {
			proposedBy = a.Subject
		}
		for _, vt := range a.Votes {
			if vt.Mode == "approve" {
				addUnique(&approvedBy, vt.Reviewer)
			}
		}
	}
	collectApproval(r.Approval)
	if r.Release != nil {
		collectApproval(r.Release.Approval)
	}
	if r.Bundle != nil {
		collectApproval(r.Bundle.Approval)
	}
	if proposedBy == "" {
		proposedBy = r.Subject
	}
	if r.Approval != nil || r.Release != nil && r.Release.Approval != nil || r.Bundle != nil && r.Bundle.Approval != nil {
		addUnique(&decidedBy, r.Subject)
	}
	for i := range r.Steps {
		st := &r.Steps[i]
		if st.DecidedBy != "" {
			addUnique(&decidedBy, st.DecidedBy)
		}
		if st.Review != nil {
			for _, as := range st.Review.Assessments {
				addUnique(&assessedBy, as.Subject)
			}
			for _, vt := range st.Review.Votes {
				if vt.Mode == "approve" {
					addUnique(&approvedBy, vt.Reviewer)
				}
			}
		}
	}
	trail := M{"proposedBy": proposedBy}
	if len(assessedBy) > 0 {
		trail["assessedBy"] = assessedBy
	}
	if len(approvedBy) > 0 {
		trail["approvedBy"] = approvedBy
	}
	if len(decidedBy) > 0 {
		trail["decidedBy"] = decidedBy
	}
	return trail
}

// buildDualPanelContext populates strictly separated immutable Control-Plane Ground Truth
// (Panel 1) and advisory AI Agent Assessment (Panel 2) for human-gated notification events.
func buildDualPanelContext(s *v.TargetState, ev v.DeliveryEvent, now time.Time) (*notification.GroundTruthPanel, *notification.AIAssessmentPanel) {
	if s == nil || !ct.OneOf(ev.Type, "approval.requested", "release.waiting_decision", "operation.waiting_decision", "run.assessed") {
		return nil, nil
	}
	gt := &notification.GroundTruthPanel{Deadline: ev.Deadline}
	var ai *notification.AIAssessmentPanel
	setWindow := func(p v.ApprovalPolicy) {
		gt.RequireHuman = p.RequireHuman
		if p.StartUTC != "" || p.EndUTC != "" {
			open := p.Open(now)
			gt.WindowStartUTC, gt.WindowEndUTC, gt.WindowOpen = p.StartUTC, p.EndUTC, &open
		}
	}
	if ev.Type == "approval.requested" && s.Approval != nil && (ev.Digest == "" || s.Approval.Digest == ev.Digest) {
		a := s.Approval
		gt.ExactDigest = cmp.Or(a.BundleDigest, a.Image, a.Digest)
		gt.Deadline = &a.Deadline
		setWindow(a.Policy)
		for _, c := range a.Changes {
			if gt.TargetUID == "" && c.UID != "" {
				gt.TargetUID = c.UID
			}
			if gt.Resource == "" && c.Resource != "" {
				gt.Resource = c.Resource
			}
			entry := strings.TrimSpace(c.Effect + " " + c.Resource)
			if len(c.Fields) > 0 {
				entry += " (" + strings.Join(c.Fields, ",") + ")"
			}
			if entry != "" {
				gt.DiffSummary = append(gt.DiffSummary, entry)
			}
		}
		if !a.SubjectIsHuman && a.Reason != "" {
			ai = &notification.AIAssessmentPanel{
				Subject:      a.Subject,
				Summary:      a.Reason,
				EvidenceRefs: slices.Clone(a.EvidenceRefs),
				At:           a.CreatedAt.UTC().Format(time.RFC3339),
			}
		}
		return gt, ai
	}
	if r := s.Run; r != nil && (ev.RunID == "" || r.ID == ev.RunID) {
		if rel := r.Release; rel != nil {
			gt.WorkloadKind = cmp.Or(rel.WorkloadKind, v.WorkloadDeployment)
			gt.Resource = releaseResourceLabel(rel)
			gt.DataCompatibility = rel.DataCompatibility
			gt.ExactDigest = cmp.Or(rel.Candidate.Image, rel.Candidate.ArtifactDigest)
			setWindow(rel.ApprovalPolicy)
			for _, hs := range buildHookSummaries(r) {
				if hs.State == "Pending" || hs.State == "Skipped" {
					continue
				}
				var strMetrics map[string]string
				if len(hs.Metrics) > 0 {
					strMetrics = make(map[string]string, len(hs.Metrics))
					for k, val := range hs.Metrics {
						strMetrics[k] = strconv.FormatFloat(val, 'f', -1, 64)
					}
				}
				gt.HookEvidence = append(gt.HookEvidence, notification.HookSnapshot{
					Stage:    hs.Stage,
					Template: hs.Template,
					Outcome:  cmp.Or(hs.Outcome, hs.State),
					Summary:  hs.Summary,
					Metrics:  strMetrics,
				})
			}
		} else if br := r.Bundle; br != nil {
			gt.WorkloadKind = "ManifestBundle"
			gt.ExactDigest = br.Candidate.Digest
			setWindow(br.ApprovalPolicy)
		} else if r.Approval != nil {
			gt.ExactDigest = cmp.Or(r.Approval.Image, r.Approval.Digest)
			setWindow(r.Approval.Policy)
		}
		if ev.StepID != "" {
			if a := workflow.Latest(r, ev.StepID); a != nil {
				if a.Deadline != nil {
					gt.Deadline = a.Deadline
				}
				if a.Review != nil && len(a.Review.Assessments) > 0 {
					last := a.Review.Assessments[len(a.Review.Assessments)-1]
					ai = &notification.AIAssessmentPanel{
						Subject:        last.Subject,
						Recommendation: last.Recommendation,
						Summary:        last.Summary,
						EvidenceRefs:   slices.Clone(last.EvidenceRefs),
						At:             last.At.UTC().Format(time.RFC3339),
					}
				}
			}
		}
		for i := len(r.Steps) - 1; i >= 0; i-- {
			if ch := r.Steps[i].Change; ch != nil && ch.UID != "" {
				gt.TargetUID = ch.UID
				break
			}
		}
		return gt, ai
	}
	return gt, ai
}
