package controller

import (
	"time"

	v "agentcd/api/v1alpha1"
)

// Kubernetes verification and external business judgments are independent.
func deliveryOutcome(r *v.Run, now time.Time) v.DeliveryOutcome {
	if r.Finished() && r.Release != nil && r.Release.FinalOutcome != nil {
		return *r.Release.FinalOutcome
	}
	out := v.DeliveryOutcome{DeliveryOutcome: "InProgress", BusinessVerdict: "NotEvaluated", ExternalTaskID: r.ExternalTaskID, Recovery: "NotRequired", ResourceVerification: "NotVerified", RequiresAction: len(runWork(r, now)) > 0}
	if r.Finished() {
		out.DeliveryOutcome = r.State
		out.DurationSeconds = max(0, int64(r.EndedAt.Sub(r.Created)/time.Second))
	}
	if r.Restore != nil {
		out.RollbackScope = v.RollbackScope
		out.Recovery = r.Restore.State
		if r.Restore.State == v.Completed && r.Finished() && r.State == v.Completed {
			out.Recovery = v.Succeeded
			out.DeliveryOutcome = "Restored"
		} else if r.Restore.State == v.Completed {
			out.Recovery = v.Running
		}
	}
	if r.Repair != nil {
		out.RequestedVersion = r.Repair.Preview.StableVersion
		if r.State == v.Completed && r.Finished() {
			out.ResourceVerification = "Passed"
			out.DeliveryOutcome = "Repaired"
			out.StableVersion = out.RequestedVersion
		}
	}
	for _, limit := range runLimits(r) {
		out.RollbackScope = v.RollbackScope
		if !limit.ReceiptRecorded || r.Restore != nil {
			out.ExternalReviewRequired = true
		}
	}
	rel := r.Release
	if rel == nil {
		return out
	}
	out.RollbackScope = v.RollbackScope
	out.RequestedVersion = rel.Candidate.Version
	if rel.Stable != nil {
		out.PreviousVersion, out.StableVersion = rel.Stable.Version, rel.Stable.Version
	}
	if rel.PromotedAt != nil && rel.Result != "Restored" {
		out.StableVersion = rel.Candidate.Version
	}
	if r.Restore != nil && r.Restore.SourceRunID != "" {
		out.PreviousVersion, out.RequestedVersion = rel.Candidate.Version, out.StableVersion
		if rel.Result != "Restored" {
			out.StableVersion = rel.Candidate.Version
		}
	}
	if rel.Result != "" {
		out.DeliveryOutcome = rel.Result
	}
	if rel.Incident != nil {
		out.Circuit = rel.Incident.Code
	}
	// Intermediate approvals authorize only their own stage. An external
	// rejection survives rollback, even when resource recovery succeeds.
	for _, a := range r.Steps {
		if a.Type != "decision" || a.State != v.Succeeded || a.BusinessVerdict == "" {
			continue
		}
		if a.BusinessVerdict == "Passed" && (a.StepID != "review100" || a.Decision != "continue") {
			continue
		}
		out.BusinessVerdict, out.VerdictSource = a.BusinessVerdict, "ExternalAgent"
	}
	switch rel.Result {
	case "Promoted":
		if r.Finished() && r.State == v.Completed && r.Restore == nil && rel.Incident == nil {
			out.ResourceVerification = "Passed"
		}
	case "Adopted":
		out.StableVersion = rel.Candidate.Version
		if r.Finished() {
			out.ResourceVerification = "Passed"
		}
	case "Restored":
		if out.Recovery == v.Succeeded {
			out.ResourceVerification = "Passed"
		}
	case "RecoveryRequired":
		out.RequiresAction = true
		if r.Restore == nil {
			out.Recovery = "Required"
		}
	}
	return out
}

func recordConclusion(state *v.TargetState, now time.Time) {
	r := state.Run
	if r == nil || r.Release == nil {
		return
	}
	rel := r.Release
	if !r.Finished() {
		rel.FinalOutcome = nil
		return
	}
	if rel.FinalOutcome != nil {
		return
	}
	outcome := deliveryOutcome(r, now)
	if state.Application != nil {
		outcome.StableVersion = ""
		if stable := state.Application.Stable; stable != nil {
			outcome.StableVersion = stable.Version
		}
	}
	rel.FinalOutcome = &outcome
}

// CompactReceipt projects a command result without serializing a full plan,
// field snapshots or the history of previous commands.
func (e *Engine) CompactReceipt(reply v.Response) v.Response {
	if r := reply.Run; r != nil {
		reply.Cursor, reply.ExternalTaskID = cursor(r), r.ExternalTaskID
		reply.Archived, reply.Mode, reply.LeaseUntil = r.Archived, r.Control.Mode, r.Control.LeaseUntil
		finished := r.Finished()
		reply.Finished = &finished
		outcome := deliveryOutcome(r, e.now())
		reply.Outcome = &outcome
		reply.RollbackLimits = runLimits(r)
	}
	reply.Run, reply.Next, reply.Active, reply.Blockers = nil, nil, nil, nil
	return reply
}
