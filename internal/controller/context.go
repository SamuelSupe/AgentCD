package controller

import (
	"context"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/policy"
	"agentcd/internal/workflow"
)

// Compact facts deliberately omit raw plans, scripts, field snapshots and logs.
type attemptFact struct {
	Effect          *v.JobEffect `json:"effect,omitempty"`
	Template        string       `json:"template,omitempty"`
	BusinessVerdict string       `json:"businessVerdict,omitempty"`
	PolicyVersion   string       `json:"policyVersion,omitempty"`
	ID              string       `json:"operationId"`
	Step            string       `json:"stepId"`
	Action          string       `json:"type"`
	Actor           string       `json:"actor"`
	State           string       `json:"state"`
	Iteration       int          `json:"iteration"`
	Attempt         int          `json:"attempt"`
	Revision        int          `json:"revision"`
	Epoch           int64        `json:"controlEpoch"`
	Manual          bool         `json:"manual,omitempty"`
	Dispatched      bool         `json:"dispatched,omitempty"`
	Resource        string       `json:"resource,omitempty"`
	Code            string       `json:"code,omitempty"`
	Message         string       `json:"message,omitempty"`
	RetryAt         *time.Time   `json:"retryAt,omitempty"`
	Deadline        *time.Time   `json:"deadline,omitempty"`
	UndoOf          string       `json:"undoOf,omitempty"`
	Evidence        string       `json:"evidence,omitempty"`
	Decision        string       `json:"decision,omitempty"`
	DecidedBy       string       `json:"decidedBy,omitempty"`
	Reason          string       `json:"reason,omitempty"`
	EvidenceRefs    []string     `json:"evidenceRefs,omitempty"`
}

func fact(a v.Attempt) attemptFact {
	f := attemptFact{ID: a.ID, Step: a.StepID, Action: a.Type, Actor: a.Actor, State: a.State, Iteration: a.Iteration, Attempt: a.Number, Revision: a.Revision, Epoch: a.Epoch, Manual: a.Manual, Dispatched: a.Sent, Code: a.Code, Message: a.Message, RetryAt: a.RetryAt, Deadline: a.Deadline, UndoOf: a.UndoOf, Evidence: a.Evidence, Decision: a.Decision, DecidedBy: a.DecidedBy, Reason: a.DecisionReason, EvidenceRefs: a.EvidenceRefs}
	f.BusinessVerdict, f.PolicyVersion = a.BusinessVerdict, a.PolicyVersion
	if a.Job != nil {
		f.Effect = &a.Job.Effect
		f.Template = a.Job.Template
	}
	if a.Change != nil {
		f.Resource = a.Change.Resource.String()
	}
	return f
}

type diagnosis struct {
	Code        string `json:"code"`
	OperationID string `json:"operationId,omitempty"`
	Detail      string `json:"detail,omitempty"`
	Recovery    string `json:"recovery"`
}

func (e *Engine) explain(r *v.Run) []diagnosis {
	issues := []diagnosis{}
	if r.Repair != nil && r.Repair.Error != "" {
		issues = append(issues, diagnosis{Code: r.Repair.Error, Detail: "Stable verification did not complete.", Recovery: "Use app_repair with mode=preview. Check current ownership and authorization before approving another repair."})
	}
	if r.Release != nil && r.Release.Incident != nil {
		incident := r.Release.Incident
		issues = append(issues, diagnosis{Code: incident.Code, Detail: incident.Reason, Recovery: "Inspect release.incident and rollback progress, then verify the stable version with app_inspect (view=live)."})
	}
	for i := range r.Steps {
		a := &r.Steps[i]
		if a.UndoOf == "" && !a.Manual && workflow.Latest(r, a.StepID) != a {
			continue
		}
		d := diagnosis{OperationID: a.ID, Code: a.Code, Detail: a.Message}
		switch {
		case a.State == v.Unknown:
			d.Recovery = "Verify the original operation before resolving. Do not resend a possibly applied write."
		case a.State == v.Waiting && a.Type == "decision":
			if r.Restore != nil || r.Release != nil && r.Release.Incident != nil {
				continue
			}
			d.Code = "DECISION_REQUIRED"
			d.Recovery = "Check external evidence for this stage and answer the current decision before its deadline."
			if r.Release != nil && !r.Release.ApprovalPolicy.Open(e.now()) {
				d.Code, d.Recovery = "WINDOW_CLOSED", "Check the UTC window and original deadline. Use an authorized rollback if the release cannot wait."
			} else if g := e.gateReview(r, a); g != nil && g.Status != "Approved" {
				switch g.Status {
				case "Pending":
					d.Code, d.Recovery = "APPROVAL_REQUIRED", "Inspect run_context.reviews and collect independent votes on this gate before continuing."
				case "Rejected":
					d.Code, d.Recovery = "APPROVAL_REJECTED", "Read the review reason. Keep traffic unchanged and consider rollback before the deadline."
				default:
					d.Code, d.Recovery = "APPROVAL_STALE", "Refresh the review. The original deadline still applies."
				}
			}
		case a.RetryAt != nil && !r.Finished():
			d.Recovery = "A retry is already scheduled. Wait for its outcome."
		case a.State == v.Failed || a.State == v.Cancelled && a.Sent:
			if d.Code == "" {
				d.Code = a.State
			}
			d.Recovery = "Inspect the operation and target before continuing."
			switch {
			case a.Code == "RESOURCE_DRIFT":
				d.Recovery = "Compare app_inspect with the saved fields, reconcile the conflict and resume or retry rollback."
			case a.UndoOf != "":
				d.Recovery = "Correct the failed rollback item and retry rollback. Its completed prefix is retained."
			case a.Job != nil:
				d.Recovery = "Check external logs and the effect receipt. A Job exit alone may not confirm completion."
			case a.Code == "FORBIDDEN":
				d.Recovery = "Review the current actor's effective grant for this action and resource."
			}
		default:
			continue
		}
		issues = append(issues, d)
	}
	if r.Finished() {
		return issues
	}
	switch r.Control.Mode {
	case v.Draining:
		issues = append(issues, diagnosis{Code: "DRAINING", Detail: r.Control.Reason, Recovery: "Wait for in-flight operations or resolve unknown outcomes before the next writer takes over."})
	case v.Delegated:
		issues = append(issues, diagnosis{Code: "DELEGATED", Detail: r.Control.Holder, Recovery: "The holder can operate, renew or hand back using this control epoch."})
	case v.Suspended:
		recovery := "Resolve blockers, then select a permitted resume position or request takeover."
		if r.Release != nil && r.Release.Incident != nil && r.Restore == nil {
			recovery = "The circuit is open. Roll back recorded changes, or cancel if no changes were made."
		}
		issues = append(issues, diagnosis{Code: "SUSPENDED", Detail: r.Control.Reason, Recovery: recovery})
	}
	return issues
}

// Context exposes different projections of one authorized snapshot. Action
// templates remain hints. Submit checks the actor, epoch and revision again.
func (e *Engine) Context(ctx context.Context, who, id, view string) (map[string]any, error) {
	d, auth, err := e.runView(ctx, who, id)
	if err != nil {
		return nil, err
	}
	return e.contextView(ctx, auth, who, view, d)
}

func (e *Engine) WaitContext(ctx context.Context, who, id, view, after string, wait time.Duration, until string) (map[string]any, error) {
	if view != "" && view != "summary" && view != "full" {
		return nil, v.Err(400, "INVALID_ARGUMENT", "unknown context view")
	}
	if after == "" && wait == 0 && until == "" {
		return e.Context(ctx, who, id, view)
	}
	r, wake, err := e.awaitSnapshot(ctx, who, id, after, wait, until, true)
	if err != nil {
		return nil, err
	}
	auth, err := e.readAccess(ctx, who, r.Target)
	if err != nil {
		return nil, err
	}
	var d v.Response
	e.describe(ctx, auth, who, r, &d)
	out, err := e.contextView(ctx, auth, who, view, d)
	if err != nil {
		return nil, err
	}
	out["reason"], out["timedOut"], out["changed"] = wake.Reason, wake.TimedOut, wake.Changed
	return out, nil
}

func (e *Engine) contextView(ctx context.Context, auth policy.Access, who, view string, d v.Response) (map[string]any, error) {
	r := d.Run
	out := map[string]any{"cluster": e.Cluster, "runId": r.ID, "target": r.Target, "runState": r.State, "appliedRevision": r.Revision, "controlEpoch": r.Control.Epoch, "control": r.Control, "cursor": cursor(r), "finished": r.Finished(), "archived": r.Archived}
	if r.Release != nil {
		out["release"] = compactRelease(r.Release)
		stageContext(out, r)
		out["reviews"] = e.gateReviews(r)
		if view == "full" {
			out["release"] = r.Release
		}
	} else if limits := runLimits(r); len(limits) > 0 {
		out["rollbackLimits"] = limits
	}
	if r.Repair != nil && view == "full" {
		out["repair"] = r.Repair
	}
	if r.Restore != nil {
		reverse := *r.Restore
		if view != "full" {
			reverse.Operations = nil
		}
		out["rollback"] = &reverse
	}
	out["issues"] = e.explain(r)
	out["actions"] = e.actions(ctx, auth, who, r, d.Next)
	if view == "full" {
		out["run"] = r
		out["nextActions"] = d.Next
		out["activeSteps"] = d.Active
	} else if view != "" && view != "summary" {
		return nil, v.Err(400, "INVALID_ARGUMENT", "unknown context view")
	}
	blockers := d.Blockers
	if blockers == nil {
		blockers = []string{}
	}
	out["blockingOperations"] = blockers
	if len(blockers) > 0 || len(r.Steps) > 0 {
		var facts []attemptFact
		for i, a := range r.Steps {
			if a.State == v.Unknown || a.State == v.Started || a.State == v.Waiting || a.Manual && i == len(r.Steps)-1 || a.Job != nil && i == len(r.Steps)-1 {
				facts = append(facts, fact(a))
			}
		}
		if len(facts) != 0 {
			out["attempts"] = facts
		}
	}
	out["outcome"] = deliveryOutcome(r, e.now())
	if r.ExternalTaskID != "" {
		out["externalTaskId"] = r.ExternalTaskID
	}
	out["caller"] = who
	out["submittedBy"] = r.Subject
	if view != "full" {
		remaining := []string{}
		if !r.Finished() && r.Restore == nil {
			for _, step := range r.Plan.Steps {
				if !workflow.Done(workflow.Latest(r, step.ID)) {
					remaining = append(remaining, step.ID)
				}
			}
		}
		out["remainingSteps"] = remaining
		return out, nil
	}
	out["createdAt"] = r.Created
	pending := []map[string]any{}
	if !r.Finished() && r.Restore == nil {
		for i, s := range r.Plan.Steps {
			a := workflow.Latest(r, s.ID)
			if workflow.Done(a) {
				continue
			}
			p := map[string]any{"stepId": s.ID, "type": s.Action.Type, "needs": workflow.Needs(r.Plan, i)}
			if res := s.Action.Resource(); res.Kind != "" {
				p["resource"] = res.String()
			}
			if a != nil {
				p["iteration"] = a.Iteration
				p["state"] = a.State
				if a.Deadline != nil {
					p["deadline"] = a.Deadline
				}
			}
			pending = append(pending, p)
		}
	}
	out["remaining"] = pending
	out["recentEvents"] = append([]v.Record{}, r.History[max(0, len(r.History)-8):]...)
	recent := []attemptFact{}
	for i, a := range r.Steps {
		if i >= len(r.Steps)-8 || a.State == v.Started || a.State == v.Unknown || a.State == v.Waiting || a.RetryAt != nil {
			recent = append(recent, fact(a))
		}
	}
	out["attempts"] = recent
	// Keep an exhaustive, compact list of confirmed writes even when the
	// detailed attempt has already left the recent window.
	applied := []map[string]any{}
	for _, a := range r.Steps {
		record := func(op v.Operation) {
			if op.Change == nil || op.State != v.Succeeded {
				return
			}
			applied = append(applied, map[string]any{"operationId": op.ID, "stepId": a.StepID, "type": op.Type, "resource": op.Change.Resource.String(), "uid": op.Change.UID, "removed": op.Change.Remove, "undoOf": a.UndoOf})
		}
		record(a.Operation)
	}
	out["appliedChanges"] = applied
	out["assessmentHistory"] = assessmentHistory(r)
	if r.Plan.Protect != nil {
		out["protect"] = r.Plan.Protect
	}
	return out, nil
}

// Report the individual assessments without turning an earlier gate
// verdict into a second, potentially contradictory delivery conclusion.
func assessmentHistory(r *v.Run) []map[string]any {
	history := []map[string]any{}
	for _, a := range r.Steps {
		if a.BusinessVerdict != "" {
			history = append(history, map[string]any{"stepId": a.StepID, "iteration": a.Iteration, "reportedBy": a.DecidedBy, "at": a.EndedAt, "verdict": a.BusinessVerdict, "reason": a.DecisionReason, "evidenceRefs": a.EvidenceRefs})
		}
	}
	return history
}

// The summary carries stage identifiers and constraints for an external reviewer.
func compactRelease(rel *v.ReleaseRecord) map[string]any {
	m := map[string]any{"result": rel.Result, "strategy": rel.Strategy, "candidate": map[string]any{"version": rel.Candidate.Version, "artifactDigest": rel.Candidate.ArtifactDigest, "deployment": rel.Candidate.Slot.Deployment, "track": rel.Candidate.Slot.Track}}
	if rel.Stable != nil {
		m["stable"] = map[string]any{"version": rel.Stable.Version, "artifactDigest": rel.Stable.ArtifactDigest, "deployment": rel.Stable.Slot.Deployment, "track": rel.Stable.Slot.Track}
	}
	if p := rel.Protection; p != nil {
		m["protection"] = p
	}
	if inc := rel.Incident; inc != nil {
		m["incident"] = inc
	}
	if len(rel.RollbackLimits) > 0 {
		m["rollbackLimits"] = rel.RollbackLimits
	}
	if rel.FinalOutcome == nil {
		m["risk"] = rel.Risk
	}
	return m
}
