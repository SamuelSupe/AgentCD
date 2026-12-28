package controller

import (
	"context"
	"slices"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/policy"
	"agentcd/internal/workflow"
)

func openDecision(a *v.Attempt, now time.Time) bool {
	return a.State == v.Waiting && a.Type == "decision" && (a.Deadline == nil || now.Before(*a.Deadline))
}

type runOptions struct {
	out     *v.Response
	allowed func(action string) bool
}

func (o runOptions) add(tool string, permissions ...string) {
	for _, action := range permissions {
		if !o.allowed(action) {
			return
		}
	}
	o.out.Next = append(o.out.Next, tool)
}

func (o runOptions) control(name string) { o.add(name, "control", name) }

func (e *Engine) describe(ctx context.Context, auth policy.Access, who string, r *v.Run, out *v.Response) {
	out.RunID, out.ExternalTaskID = r.ID, r.ExternalTaskID
	out.Revision = r.Revision
	out.Epoch = r.Control.Epoch
	out.RunState = r.State
	// Older targets may have a nil slice before the first scheduling pass.
	// Emit an iterable list for every entry point without rewriting the CR.
	if r.Steps == nil {
		snapshot := *r
		snapshot.Steps = []v.Attempt{}
		r = &snapshot
	}
	out.Run = r
	out.Next = []string{"run_context", "app_inspect"}
	if r.Repair != nil {
		out.Next = append(out.Next, "app_repair")
		return
	}
	out.Blockers = r.Blockers()
	now := e.now()
	waiting, unresolved := false, false
	for i := range r.Steps {
		s := &r.Steps[i]
		if s.State == v.Started || s.State == v.Waiting {
			out.Active = append(out.Active, s.StepID)
		}
		if openDecision(s, now) {
			waiting = true
		}
		if s.State == v.Unknown {
			unresolved = true
		}
	}
	if auth == nil || protectionDue(r, now) && !unresolved {
		return
	}
	options := runOptions{out: out, allowed: func(action string) bool {
		_, err := auth.Check(ctx, who, r.Target, v.Action{Type: action})
		return err == nil
	}}
	if r.Finished() {
		e.finishedOptions(ctx, who, r, options)
		return
	}
	mode := r.Control.Mode
	if mode == v.Delegated && r.Control.LeaseUntil != nil && !now.Before(*r.Control.LeaseUntil) {
		return
	}
	if waiting && r.Release != nil && independentOf(r, who) && r.Release.ApprovalPolicy.Required() > 0 {
		for _, g := range e.gateReviews(r) {
			if g.Status == "Pending" && !hasVoted(g.Votes, who) {
				options.add("run_review", "approve")
				break
			}
		}
	}
	if choices := coordinationChoices(r, who, now); len(choices) > 0 {
		if slices.Contains(choices, "release") || e.coordinatorAccess(ctx, auth, who, r) == nil {
			options.add("run_coordinate", "coordinate")
		}
	}
	if unresolved && authorizedResolver(r, who) {
		options.control("resolve")
	}
	if a := r.Control.Assignment; a != nil && mode != v.Draining {
		live := assigned(r.Control, now)
		canCoordinate := options.allowed("coordinate")
		if !live || a.Owner != who || !canCoordinate {
			if live && a.Owner != who || mode == v.Delegated && r.Control.Holder != who {
				options.add("takeover", "control", "takeover", "replace")
			} else if mode != v.Delegated {
				options.control("takeover")
			}
			if r.Control.Holder == who && r.Restore == nil && len(workflow.RestoreOrder(r)) > 0 {
				options.add("release_rollback", "control", "rollback")
			}
			return
		}
	}
	if mode == v.Draining {
		if extra, ok := expiryTakeover(r, who); ok {
			options.add("takeover", append([]string{"control", "takeover"}, extra...)...)
		}
		return
	}
	if mode != v.Delegated {
		options.control("takeover")
	}
	if r.Control.Holder != who {
		if mode == v.Delegated {
			options.add("takeover", "control", "takeover", "replace")
		}
		return
	}
	options.holder(r, waiting)
}

func (e *Engine) finishedOptions(ctx context.Context, who string, r *v.Run, options runOptions) {
	if r.Release != nil && r.Release.PromotedAt != nil && r.Restore == nil {
		if r.Release.Stable == nil {
			return
		}
		if r.Archived {
			// An independent check changes the run head, not the stable release.
			_, state, err := e.target(ctx, r.Target, false)
			if err != nil || state.Run != nil && !state.Run.Finished() || checkHistoricalRestore(state.Application, r) != nil {
				return
			}
		}
		options.add("release_rollback", "operation", "rollback")
		return
	}
	if r.Archived {
		return
	}
	if r.Control.Holder == who && ((r.Restore == nil && len(workflow.RestoreOrder(r)) > 0) || (r.Restore != nil && r.Restore.State == v.Failed)) {
		options.add("release_rollback", "control", "rollback")
	}
}

func (o runOptions) holder(r *v.Run, waiting bool) {
	if r.Release == nil || r.Restore == nil || r.Restore.State != v.Running {
		o.control("cancel")
	}
	blocked := r.Release != nil && r.Release.Incident != nil && r.Restore == nil
	switch r.Control.Mode {
	case v.Managed:
		if waiting && r.Restore == nil && !blocked {
			o.add("run_decide", "decide")
		}
		o.control("pause")
	case v.Delegated:
		if len(o.out.Blockers) == 0 && len(r.Steps) < workflow.MaxAttemptHistory {
			o.add("operation_submit", "operation")
		}
		o.control("renew")
		if !blocked {
			o.control("handback")
		}
		o.control("pause")
	case v.Suspended:
		if !blocked {
			o.control("resume")
		}
	}
	if r.Restore == nil && len(workflow.RestoreOrder(r)) > 0 {
		if slices.Contains(o.out.Next, "run_decide") {
			o.add("release_rollback", "decide", "rollback")
		} else {
			o.add("release_rollback", "control", "rollback")
		}
	}
}
