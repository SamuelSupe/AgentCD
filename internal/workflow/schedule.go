package workflow

import (
	"fmt"
	"slices"
	"time"

	v "agentcd/api/v1alpha1"
)

const (
	MaxParallel       = 8
	MaxAttemptHistory = v.MaxAttempts + 32
)

func Latest(r *v.Run, step string) *v.Attempt {
	for i := len(r.Steps) - 1; i >= 0; i-- {
		if a := &r.Steps[i]; !a.Manual && a.UndoOf == "" && a.StepID == step {
			return a
		}
	}
	return nil
}
func Done(a *v.Attempt) bool { return a != nil && a.State == v.Succeeded }
func stepDeadline(step v.Step, now time.Time) *time.Time {
	t := step.Timeout
	if t == 0 {
		switch step.Action.Type {
		case "decision", "wait":
		case "drain":
			t = step.Action.Seconds + 30
		case "job", "ready", "routeReady", "endpoints":
			t = 300
		default:
			t = 30
		}
	}
	if t <= 0 {
		return nil
	}
	d := now.Add(time.Duration(t) * time.Second)
	return &d
}
func Start(r *v.Run, step v.Step, it, number, rev int, actor string, now time.Time) v.Attempt {
	a := v.Attempt{
		Operation: v.Operation{
			ID: "op-" + v.Hash(fmt.Sprintf("%s/%s/%d/%d", r.ID, step.ID, it, number))[:36], Type: step.Action.Type,
			TemplateDigest: step.TemplateDigest, State: v.Started, StartedAt: now, Deadline: stepDeadline(step, now),
		},
		StepID: step.ID, Iteration: it, Number: number, Revision: rev, Epoch: r.Control.Epoch, Actor: actor, OnFailure: step.OnFailure,
	}
	if a.Type == "decision" || a.Type == "wait" {
		a.State = v.Waiting
	}
	return a
}
func Finish(a *v.Attempt, step v.Step, now time.Time) {
	a.EndedAt, a.RetryAt = &now, nil
	if a.State == v.Failed && len(step.RetryOn) > 0 {
		a.Retryable = slices.Contains(step.RetryOn, a.Code) && (a.Retryable || a.Job != nil && a.Job.Stopped && !a.Job.RequireEvidence && (a.Code == "JOB_FAILED" || a.Code == "TIMEOUT"))
	}
	if a.State == v.Failed && a.Retryable && a.Number <= step.Retries {
		retryAt := now.Add(time.Duration(max(1, step.Backoff)) * time.Second << (a.Number - 1))
		a.RetryAt = &retryAt
	}
}
func End(r *v.Run, state string, now time.Time) {
	r.State, r.EndedAt = state, &now
	for i := range r.Steps {
		if a := &r.Steps[i]; a.State == v.Waiting || a.State == v.Ready {
			a.State, a.EndedAt = v.Cancelled, &now
		}
	}
}
func Advance(r *v.Run, now time.Time, lookup func(*v.Attempt) v.Step) bool {
	if r.Finished() || r.Control.Mode != v.Managed || r.Restore != nil {
		return false
	}
	n := len(r.Plan.Steps)
	var latest [v.MaxSteps]*v.Attempt
	var activeOps []*v.Attempt
	stepAt := func(id string, hint int) int {
		if hint >= 0 && hint < n && r.Plan.Steps[hint].ID == id {
			return hint
		}
		return Index(r.Plan, id)
	}
	for i := len(r.Steps) - 1; i >= 0; i-- {
		a := &r.Steps[i]
		if a.State == v.Started || a.State == v.Unknown {
			activeOps = append(activeOps, a)
		}
		if !a.Manual && a.UndoOf == "" {
			if j := stepAt(a.StepID, i); j >= 0 && latest[j] == nil {
				latest[j] = a
			}
		}
	}
	changed, active, complete, waiting, timed := false, 0, 0, false, false
	var stop *v.Attempt
	for i := range n {
		a := latest[i]
		if a == nil {
			continue
		}
		if a.State == v.Waiting {
			pinned := lookup(a)
			if due := a.StartedAt.Add(time.Duration(pinned.Action.Seconds) * time.Second); a.Type == "wait" && !now.Before(due) && (a.Deadline == nil || !due.After(*a.Deadline)) {
				a.State, changed = v.Succeeded, true
				Finish(a, pinned, now)
			} else if a.Deadline != nil && !now.Before(*a.Deadline) {
				a.State, a.Code, a.Retryable, changed = v.Failed, "TIMEOUT", true, true
				Finish(a, pinned, now)
			}
		}
		timed = timed || a.State == v.Waiting && a.Type != "decision" || a.RetryAt != nil
		switch {
		case Done(a):
			complete++
		case a.State == v.Started:
			active++
		case a.State == v.Waiting && a.Type == "decision":
			waiting = true
		case a.State == v.Unknown:
			r.Control.Mode, r.Control.Reason, r.State = v.Suspended, "operation result unknown: "+a.ID, v.Paused
			return true
		case (a.State == v.Failed || a.State == v.Cancelled) && a.RetryAt == nil && stop == nil:
			stop = a
		}
	}
	if stop != nil {
		if active != 0 {
			return changed
		}
		switch stop.OnFailure {
		case "pause":
			r.State, r.Control.Mode, r.Control.Reason = v.Paused, v.Suspended, "step failed: "+stop.StepID
		case "rollback":
			Drain(r, "rollback", r.Control.Holder, "step failed: "+stop.StepID)
		default:
			End(r, v.Failed, now)
		}
		return true
	}
	if complete == n {
		End(r, v.Completed, now)
		return true
	}
	if active < MaxParallel {
		var activeActs []v.Action
		nonManaged := false
		for _, a := range activeOps {
			if a.Manual || a.UndoOf != "" {
				nonManaged = true
				break
			}
			activeActs = append(activeActs, lookup(a).Action)
		}
		for i, s := range r.Plan.Steps {
			if s.Needs == nil {
				if i > 0 && !Done(latest[i-1]) {
					continue
				}
			} else if slices.ContainsFunc(s.Needs, func(id string) bool { j := stepAt(id, -1); return j < 0 || !Done(latest[j]) }) {
				continue
			}
			cur, rev, it, num, actor := latest[i], r.Revision, 1, 1, r.Control.Holder
			if cur != nil {
				if Done(cur) || cur.State != v.Ready && (cur.RetryAt == nil || now.Before(*cur.RetryAt)) {
					continue
				}
				if cur.State != v.Ready {
					rev, it, num = cur.Revision, cur.Iteration, cur.Number+1
				}
				s = lookup(cur)
			}
			if act := s.Action; act.Type != "wait" && act.Type != "decision" && (nonManaged || slices.ContainsFunc(activeActs, func(o v.Action) bool {
				return act.Exclusive() || o.Exclusive() || act.Resource() == o.Resource() && (!act.ReadOnly() || !o.ReadOnly())
			})) {
				continue
			}
			if cur != nil && cur.State == v.Ready {
				cur.Actor, cur.Epoch, cur.State, cur.StartedAt, cur.Deadline, r.State = actor, r.Control.Epoch, v.Started, now, stepDeadline(s, now), v.Running
				return true
			}
			if len(r.Steps) >= MaxAttemptHistory {
				r.Control.Mode, r.Control.Reason, r.State = v.Suspended, "attempt history limit", v.Paused
				return true
			}
			a := Start(r, s, it, num, rev, actor, now)
			if a.Type == "rollback" && a.State == v.Started {
				a.State, a.EndedAt = v.Succeeded, &now
				Drain(r, "rollback", actor, "workflow requested rollback")
			}
			r.Steps, r.State = append(r.Steps, a), v.Running
			return true
		}
	}
	state := v.Running
	if waiting && active == 0 && !timed {
		state = v.WaitingDecision
	}
	if r.State != state {
		r.State, changed = state, true
	}
	return changed
}
func Drain(r *v.Run, to, actor, reason string) {
	r.Control.Mode, r.Control.LeaseUntil, r.Control.Reason = v.Draining, nil, reason
	r.Control.Handoff = &v.Handoff{To: to, Subject: actor, Revision: r.Revision, Reason: reason}
}
func RouteReadiness(r *v.Run, stepID string) (checks []v.Attempt) {
	parents, seen := map[string]bool{stepID: true}, map[string]bool{}
	for i := Index(r.Plan, stepID); i >= 0; i-- {
		if parents[r.Plan.Steps[i].ID] {
			for _, dep := range Needs(r.Plan, i) {
				parents[dep] = true
			}
		}
	}
	for i := len(r.Steps) - 1; i >= 0; i-- {
		a := &r.Steps[i]
		if a.State == v.Succeeded && a.Change != nil && a.Change.Resource.Kind == "Deployment" {
			seen[a.Change.Resource.Name] = true
		}
		if a.Type == "ready" && a.State == v.Succeeded && parents[a.StepID] && Latest(r, a.StepID) == a {
			if name, _ := a.Result["name"].(string); !seen[name] {
				checks, seen[name] = append(checks, *a), true
			}
		}
	}
	return checks
}
func HasRestorableWrite(r *v.Run) bool {
	if r == nil {
		return false
	}
	for i := range r.Steps {
		if a := &r.Steps[i]; a.UndoOf == "" && a.State == v.Succeeded && a.Change != nil {
			switch a.Change.Resource.Kind {
			case "ConfigMap", "Deployment", "HTTPRoute", "Service", "Ingress":
				return true
			}
		}
	}
	return false
}
func RestoreOrder(r *v.Run) (result []string) {
	var ops []*v.Operation
	created, candidate := map[string]bool{}, map[string]bool{}
	for i := len(r.Steps) - 1; i >= 0; i-- {
		if a := &r.Steps[i]; a.UndoOf == "" && a.State == v.Succeeded && a.Change != nil {
			op := &a.Operation
			ops = append(ops, op)
			if op.Change.Resource.Kind == "Deployment" {
				created[op.Change.UID] = created[op.Change.UID] || op.Change.Created
				candidate[op.Change.UID] = candidate[op.Change.UID] || r.Plan.Protect != nil && op.Type == "deploy"
			}
		}
	}
	restoreWorkloads := func(afterSwitch bool) {
		checked := map[string]bool{}
		var ready []string
		for _, op := range ops {
			if c := op.Change; c.Resource.Kind == "Deployment" && !c.Created && candidate[c.UID] == afterSwitch {
				result = append(result, op.ID)
				if !created[c.UID] && !checked[c.UID] {
					checked[c.UID], ready = true, append(ready, "ready:"+op.ID)
				}
			}
		}
		result = append(result, ready...)
	}
	var promoted string
	if r.Release != nil && r.Release.Strategy == "canary" {
		if a := Latest(r, "promote"); Done(a) && a.Change != nil && !a.Change.Created {
			promoted = a.ID
			result = append(result, promoted, "endpoints:"+promoted)
		}
	}
	routed := map[string]bool{}
	for _, kind := range []string{"ConfigMap", "Deployment", "HTTPRoute", "Service", "Ingress"} {
		if kind == "Deployment" {
			restoreWorkloads(false)
			continue
		}
		for _, op := range ops {
			if c := op.Change; op.ID != promoted && c.Resource.Kind == kind && (!c.Created || kind == "ConfigMap") && (kind != "HTTPRoute" || !routed[c.UID]) {
				routed[c.UID] = routed[c.UID] || kind == "HTTPRoute"
				result = append(result, op.ID)
				if c.Drain != nil {
					result = append(result, "drain:"+op.ID)
				}
			}
		}
	}
	restoreWorkloads(true)
	for _, kind := range []string{"HTTPRoute", "Ingress", "Service", "Deployment"} {
		for _, op := range ops {
			if op.Change.Created && op.Change.Resource.Kind == kind {
				result = append(result, op.ID)
			}
		}
	}
	return result
}
func RouteUndo(r *v.Run, op *v.Operation) (*v.Change, error) {
	if op == nil || op.Change == nil {
		return nil, Invalid("missing route change")
	}
	undo := *op.Change
	if undo.Resource.Kind != "HTTPRoute" || undo.Created {
		return &undo, nil
	}
	var first, last *v.Change
	for i := range r.Steps {
		if a, c := &r.Steps[i], r.Steps[i].Change; a.UndoOf == "" && c != nil && a.State == v.Succeeded && c.Resource == undo.Resource && c.UID == undo.UID {
			if last != nil && v.Digest(last.After) != v.Digest(c.Before) {
				return nil, v.Err(409, "RESOURCE_DRIFT", "non-contiguous HTTPRoute history")
			}
			if !c.Created && first == nil {
				first = c
			}
			if last = c; a.ID == op.ID {
				break
			}
		}
	}
	if first == nil {
		return nil, Invalid("unknown route preimage")
	}
	undo.Before = first.Before
	return &undo, nil
}
