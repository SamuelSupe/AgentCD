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

func validateCoordination(in v.Input) error {
	if in.RunID == "" || in.BaseRevision < 1 || in.Epoch < 1 || strings.TrimSpace(in.Reason) == "" || !slices.Contains([]string{"claim", "renew", "offer", "accept", "withdraw", "release"}, in.Mode) {
		return workflow.Invalid("run coordination requires current run, revision, epoch, mode and reason")
	}
	if in.Mode == "offer" {
		if len(in.Assignee) > 253 || strings.TrimSpace(in.Assignee) == "" || strings.ContainsAny(in.Assignee, " \r\n\t\x00") {
			return workflow.Invalid("offer requires the exact recipient identity")
		}
	} else if in.Assignee != "" {
		return workflow.Invalid("assignee only applies to offer")
	}
	if in.LeaseSeconds != 0 && (in.LeaseSeconds < 5 || in.LeaseSeconds > 3600 || !slices.Contains([]string{"claim", "renew", "accept"}, in.Mode)) {
		return workflow.Invalid("claim, renew or accept may set a 5..3600 second lease")
	}
	return nil
}

// An assignment serializes human/agent decisions. It never interrupts an
// active side effect or extends a workflow, protection or delegation deadline.
func canCoordinate(r *v.Run) bool {
	return !r.Finished() && r.Repair == nil && r.Control.Handoff == nil && len(r.Blockers()) == 0 &&
		(r.Control.Mode == v.Suspended || r.Control.Mode == v.Delegated || r.Control.Mode == v.Managed && r.State == v.WaitingDecision)
}

func assigned(c v.Control, now time.Time) bool {
	a := c.Assignment
	return a != nil && (a.Status == "Claimed" || a.Status == "Offered") && now.Before(a.Until)
}

func coordinationChoices(r *v.Run, who string, now time.Time) []string {
	if !canCoordinate(r) {
		return nil
	}
	c := r.Control
	if c.Mode == v.Delegated && (c.LeaseUntil == nil || !now.Before(*c.LeaseUntil)) {
		return nil
	}
	if !assigned(c, now) {
		if c.Mode != v.Delegated || c.Holder == who {
			return []string{"claim"}
		}
		return nil
	}
	a := c.Assignment
	if a.Owner == who {
		if a.OfferedTo != "" {
			return []string{"withdraw", "release"}
		}
		return []string{"offer", "renew", "release"}
	}
	if a.OfferedTo == who {
		return []string{"accept"}
	}
	return nil
}

func (e *Engine) coordinatorAccess(ctx context.Context, auth policy.Access, who string, r *v.Run) error {
	if r.Restore == nil && r.Release != nil && r.Release.Approval != nil && hasVoted(r.Release.Approval.Votes, who) {
		return v.Err(403, "SELF_APPROVAL", "a reviewer cannot become the executor of the same release")
	}
	required := []string{"read", "coordinate", "control", "takeover"}
	if r.Control.Mode == v.Managed {
		required = append(required, "decide")
	}
	if r.Release != nil {
		required = append(required, "release")
	}
	for _, kind := range required {
		if _, err := auth.Check(ctx, who, r.Target, v.Action{Type: kind}); err != nil {
			return err
		}
	}
	return e.checkRemaining(ctx, auth, who, r)
}

func (e *Engine) coordinate(ctx context.Context, r *v.Run, req v.Request) error {
	in, who := req.Command.Input, req.Subject
	check := func(now time.Time) error {
		if !slices.Contains(coordinationChoices(r, who, now), in.Mode) {
			return conflict(r, "ASSIGNMENT_CHANGED", "run is busy or the assignment, offer or lease has changed")
		}
		return nil
	}
	now := e.now()
	if err := check(now); err != nil {
		return err
	}
	c := &r.Control
	a := c.Assignment
	switch in.Mode {
	case "claim", "accept", "renew":
		auth, err := policy.Snapshot(ctx, e.Policy)
		if err != nil {
			return err
		}
		if err = e.coordinatorAccess(ctx, auth, who, r); err != nil {
			return err
		}
		grant, err := auth.Check(ctx, who, r.Target, v.Action{Type: "coordinate"})
		if err != nil {
			return err
		}
		if in.Mode == "accept" {
			if _, err = auth.Check(ctx, a.Owner, r.Target, v.Action{Type: "coordinate"}); err != nil {
				return err
			}
		}
		// Policy and remaining-plan reads may outlast the previous lease.
		now = e.now()
		if err = check(now); err != nil {
			return err
		}
		until := now.Add(lease(in.LeaseSeconds))
		if c.Mode == v.Delegated && c.LeaseUntil.Before(until) {
			until = *c.LeaseUntil
		}
		c.Holder, c.PolicyVersion = who, grant.Version
		c.Assignment = &v.Assignment{Owner: who, Status: "Claimed", Until: until, Reason: in.Reason}
	case "offer":
		if who == in.Assignee {
			return workflow.Invalid("offer must name a different recipient")
		}
		auth, err := policy.Snapshot(ctx, e.Policy)
		if err != nil {
			return err
		}
		if err = e.coordinatorAccess(ctx, auth, in.Assignee, r); err != nil {
			return v.Err(403, "ASSIGNEE_INELIGIBLE", "recipient cannot operate the remaining plan")
		}
		if err = check(e.now()); err != nil {
			return err
		}
		a.OfferedTo, a.Status, a.Reason = in.Assignee, "Offered", in.Reason
	case "withdraw":
		a.OfferedTo, a.Status, a.Reason = "", "Claimed", in.Reason
	case "release":
		a.OfferedTo, a.Status, a.Reason, a.Until = "", "Released", in.Reason, now
	}
	c.Epoch++
	return nil
}

func expireAssignment(r *v.Run, now time.Time) {
	a := r.Control.Assignment
	if a == nil || (a.Status != "Offered" && a.Status != "Claimed") || now.Before(a.Until) || !canCoordinate(r) {
		return
	}
	a.Status, a.OfferedTo = "Expired", ""
	r.Control.Epoch++
	r.Event(now, "agentcd", "assignmentExpired", "", a.Owner)
}
