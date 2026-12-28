package workflow

import (
	"fmt"
	"slices"
	"time"

	v "agentcd/api/v1alpha1"
)

const (
	// MaxParallel bounds in-flight managed attempts and the size of one scheduling pass.
	MaxParallel = 8
	// Manual operations and managed retries share the same recorded history.
	MaxAttemptHistory = v.MaxAttempts + 32
)

func Latest(r *v.Run, step string) *v.Attempt {
	for i := len(r.Steps) - 1; i >= 0; i-- {
		a := &r.Steps[i]
		if !a.Manual && a.UndoOf == "" && a.StepID == step {
			return a
		}
	}
	return nil
}
func Done(a *v.Attempt) bool { return a != nil && a.State == v.Succeeded }
func dependenciesDone(r *v.Run, i int) bool {
	for _, id := range Needs(r.Plan, i) {
		j := Index(r.Plan, id)
		if j < 0 || !Done(Latest(r, id)) {
			return false
		}
	}
	return true
}
func operationID(r *v.Run, s string, it, attempt int) string {
	return "op-" + v.Hash(fmt.Sprintf("%s/%s/%d/%d", r.ID, s, it, attempt))[:36]
}
func Start(r *v.Run, step v.Step, it, number, rev int, actor string, now time.Time) v.Attempt {
	a := v.Attempt{
		Operation: v.Operation{ID: operationID(r, step.ID, it, number), Type: step.Action.Type, TemplateDigest: step.TemplateDigest, State: v.Started, StartedAt: now},
		StepID:    step.ID, Iteration: it, Number: number, Revision: rev, Epoch: r.Control.Epoch, Actor: actor, OnFailure: step.OnFailure,
	}
	timeout := step.Timeout
	if timeout == 0 {
		switch step.Action.Type {
		case "decision", "wait":
		case "drain":
			timeout = step.Action.Seconds + 30
		case "job", "ready", "routeReady", "endpoints":
			timeout = 300
		default:
			timeout = 30
		}
	}
	if timeout > 0 {
		deadline := now.Add(time.Duration(timeout) * time.Second)
		a.Deadline = &deadline
	}
	if a.Type == "decision" || a.Type == "wait" {
		a.State = v.Waiting
	}
	return a
}

func Finish(a *v.Attempt, step v.Step, now time.Time) {
	a.EndedAt = &now
	a.RetryAt = nil
	if a.State == v.Failed && len(step.RetryOn) > 0 {
		// A script can have side effects before it exits. Only allow another
		// attempt when the caller expressly opted into this terminal outcome.
		stoppedJob := a.Job != nil && a.Job.Stopped && !a.Job.RequireEvidence && (a.Code == "JOB_FAILED" || a.Code == "TIMEOUT")
		a.Retryable = slices.Contains(step.RetryOn, a.Code) && (a.Retryable || stoppedJob)
	}
	if a.State == v.Failed && a.Retryable && a.Number <= step.Retries {
		delay := time.Duration(max(1, step.Backoff)) * time.Second << (a.Number - 1)
		retryAt := now.Add(delay)
		a.RetryAt = &retryAt
	}
}

func End(r *v.Run, state string, now time.Time) {
	r.State = state
	r.EndedAt = &now
	for i := range r.Steps {
		a := &r.Steps[i]
		if a.State == v.Waiting || a.State == v.Ready {
			a.State = v.Cancelled
			a.EndedAt = &now
		}
	}
}

func conflict(r *v.Run, act v.Action, lookup func(*v.Attempt) v.Step) bool {
	if act.Type == "wait" || act.Type == "decision" {
		return false
	}
	for i := range r.Steps {
		a := &r.Steps[i]
		if a.State != v.Started && a.State != v.Unknown {
			continue
		}
		if a.Manual || a.UndoOf != "" {
			return true
		}
		other := lookup(a).Action
		if act.Exclusive() || other.Exclusive() {
			return true
		}
		if act.Resource() == other.Resource() && (!act.ReadOnly() || !other.ReadOnly()) {
			return true
		}
	}
	return false
}

// Advance makes at most one dispatch decision. The caller must persist the
// changed run before executing an attempt. The lookup uses the pinned revision.
func Advance(r *v.Run, now time.Time, lookup func(*v.Attempt) v.Step) bool {
	if r.Finished() || r.Control.Mode != v.Managed || r.Restore != nil {
		return false
	}
	changed := false
	active, complete := 0, 0
	waiting, timed := false, false
	var stop *v.Attempt
	for _, s := range r.Plan.Steps {
		a := Latest(r, s.ID)
		if a == nil {
			continue
		}
		if a.State == v.Waiting && finishWaiting(a, lookup(a), now) {
			changed = true
		}
		// A timer or pending retry can still advance without a decision.
		if (a.State == v.Waiting && a.Type != "decision") || a.RetryAt != nil {
			timed = true
		}
		switch {
		case Done(a):
			complete++
		case a.State == v.Started:
			active++
		case a.State == v.Waiting && a.Type == "decision":
			waiting = true
		case a.State == v.Unknown:
			r.Control.Mode = v.Suspended
			r.Control.Reason = "operation result unknown: " + a.ID
			r.State = v.Paused
			return true
		case (a.State == v.Failed || a.State == v.Cancelled) && a.RetryAt == nil:
			if stop == nil {
				stop = a
			}
		}
	}
	if stop != nil {
		if active != 0 {
			return changed
		}
		switch stop.OnFailure {
		case "pause":
			r.State = v.Paused
			r.Control.Mode = v.Suspended
			r.Control.Reason = "step failed: " + stop.StepID
		case "rollback":
			Drain(r, "rollback", r.Control.Holder, "step failed: "+stop.StepID)
		default:
			End(r, v.Failed, now)
		}
		return true
	}
	if complete == len(r.Plan.Steps) {
		End(r, v.Completed, now)
		return true
	}
	if active < MaxParallel && startNext(r, now, lookup) {
		return true
	}
	state := v.Running
	if waiting && active == 0 && !timed {
		state = v.WaitingDecision
	}
	if r.State != state {
		r.State = state
		changed = true
	}
	return changed
}

func finishWaiting(a *v.Attempt, pinned v.Step, now time.Time) bool {
	due := a.StartedAt.Add(time.Duration(pinned.Action.Seconds) * time.Second)
	switch {
	case a.Type == "wait" && !now.Before(due) && (a.Deadline == nil || !due.After(*a.Deadline)):
		a.State = v.Succeeded
	case a.Deadline != nil && !now.Before(*a.Deadline):
		a.State, a.Code, a.Retryable = v.Failed, "TIMEOUT", true
	default:
		return false
	}
	Finish(a, pinned, now)
	return true
}

// Both a frozen attempt and a scheduled retry use their pinned step. A
// frozen attempt resumes in place, while a retry gets a new operation ID.
func startNext(r *v.Run, now time.Time, lookup func(*v.Attempt) v.Step) bool {
	for i, s := range r.Plan.Steps {
		if !dependenciesDone(r, i) {
			continue
		}
		latest := Latest(r, s.ID)
		rev, it, number, actor := r.Revision, 1, 1, r.Control.Holder
		if latest != nil {
			if Done(latest) {
				continue
			}
			if latest.State != v.Ready {
				if latest.RetryAt == nil || now.Before(*latest.RetryAt) {
					continue
				}
				rev, it, number = latest.Revision, latest.Iteration, latest.Number+1
			}
			s = lookup(latest)
		}
		if conflict(r, s.Action, lookup) {
			continue
		}
		if latest != nil && latest.State == v.Ready {
			latest.Actor, latest.Epoch, latest.State = actor, r.Control.Epoch, v.Started
			r.State = v.Running
			return true
		}
		if len(r.Steps) >= MaxAttemptHistory {
			r.Control.Mode = v.Suspended
			r.Control.Reason = "attempt history limit"
			r.State = v.Paused
			return true
		}
		a := Start(r, s, it, number, rev, actor, now)
		if a.Type == "rollback" && a.State == v.Started {
			a.State = v.Succeeded
			a.EndedAt = &now
			Drain(r, "rollback", actor, "workflow requested rollback")
		}
		r.Steps = append(r.Steps, a)
		r.State = v.Running
		return true
	}
	return false
}

func Drain(r *v.Run, to, actor, reason string) {
	r.Control.Mode = v.Draining
	r.Control.Handoff = &v.Handoff{To: to, Subject: actor, Revision: r.Revision, Reason: reason}
	r.Control.LeaseUntil = nil
	r.Control.Reason = reason
}

// RouteReadiness returns only successful checks on the route's dependency
// paths. A later explicit workload write supersedes an earlier observation.
func RouteReadiness(r *v.Run, stepID string) []v.Attempt {
	parents := map[string]bool{stepID: true}
	for i := Index(r.Plan, stepID); i >= 0; i-- {
		if parents[r.Plan.Steps[i].ID] {
			for _, dep := range Needs(r.Plan, i) {
				parents[dep] = true
			}
		}
	}
	var checks []v.Attempt
	seen := map[string]bool{}
	for i := len(r.Steps) - 1; i >= 0; i-- {
		a := &r.Steps[i]
		op := &a.Operation
		if op.State == v.Succeeded && op.Change != nil && op.Change.Resource.Kind == "Deployment" {
			seen[op.Change.Resource.Name] = true
		}
		if a.Type != "ready" || a.State != v.Succeeded || !parents[a.StepID] || Latest(r, a.StepID) != a {
			continue
		}
		name, _ := a.Result["name"].(string)
		if !seen[name] {
			checks = append(checks, *a)
			seen[name] = true
		}
	}
	return checks
}
