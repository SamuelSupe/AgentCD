package controller

import (
	"context"
	"errors"
	"fmt"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/policy"
	"agentcd/internal/workflow"
)

func lease(seconds int) time.Duration {
	if seconds == 0 {
		seconds = 300
	}
	return time.Duration(seconds) * time.Second
}

func expireDelegation(r *v.Run, now time.Time) {
	if r.Control.Mode != v.Delegated || r.Control.LeaseUntil == nil || now.Before(*r.Control.LeaseUntil) {
		return
	}
	r.Control.Holder = ""
	workflow.Drain(r, v.Suspended, r.Subject, "delegation expired")
	r.Event(now, r.Subject, "leaseExpired", "", v.Suspended)
}

func suspend(r *v.Run, now time.Time, why string) {
	holder := r.Control.Holder
	if h := r.Control.Handoff; h != nil && h.Reason == "delegation expired" {
		holder = ""
	}
	r.Control = v.Control{Mode: v.Suspended, Epoch: r.Control.Epoch + 1, Holder: holder, Reason: why}
	r.State = v.Paused
	r.Event(now, holder, "suspended", "", why)
}

// completeHandoff is called only after all outstanding writes have a terminal
// result. A failed recheck leaves the target suspended, never partially managed.
func (e *Engine) completeHandoff(ctx context.Context, r *v.Run, now time.Time) error {
	h := r.Control.Handoff
	if h == nil {
		return errors.New("missing handoff")
	}
	if h.Revision != r.Revision {
		suspend(r, now, "plan changed while draining")
		return nil
	}
	if len(r.Blockers()) > 0 {
		return nil
	}
	auth, err := policy.Snapshot(ctx, e.Policy)
	if err != nil {
		return err
	}
	grant, err := handoffGrant(ctx, auth, r)
	if err != nil {
		return err
	}
	control := v.Control{Mode: h.To, Epoch: r.Control.Epoch + 1, Holder: h.Subject, PolicyVersion: grant.Version}
	switch h.To {
	case v.Managed:
		if err := e.checkResume(ctx, auth, h.Subject, r, h.ResumeAt); err != nil {
			return err
		}
		if err = e.Driver.Verify(ctx, r); err != nil {
			return err
		}
		if r.Restore != nil {
			r.Restore.Actor = h.Subject
		}
		r.State = v.Running
	case v.Delegated:
		// The new holder gets the configured lease only after revalidation.
		now = e.now()
		until := now.Add(lease(h.LeaseSeconds))
		control.LeaseUntil = &until
		r.State = v.Paused
	case v.Suspended:
		if h.Reason == "delegation expired" {
			control.Holder = ""
		}
		control.Reason = h.Reason
		r.State = v.Paused
	case "cancel":
		if r.Restore != nil {
			r.Restore.State = v.Cancelled
		}
		control.Mode = v.Managed
		workflow.End(r, v.Cancelled, now)
	case "rollback":
		if err := resumeRollback(r, h.Subject, now); err != nil {
			return err
		}
		control.Mode = v.Managed
		r.State = v.Running
		r.EndedAt = nil
	default:
		return fmt.Errorf("invalid handoff mode %q", h.To)
	}
	r.Control = control
	detail := h.Reason
	if h.ResumeAt != nil {
		detail += fmt.Sprintf(" at %s/%d", h.ResumeAt.StepID, h.ResumeAt.Iteration)
	}
	r.Event(now, h.Subject, "handoff", "", detail)
	return nil
}

func resumeRollback(r *v.Run, actor string, now time.Time) error {
	if r.Restore != nil {
		// Expiry during a delegated rollback must preserve its source and
		// cursor, including a rollback of an archived run.
		if r.Restore.State == v.Failed {
			for i := len(r.Steps) - 1; i >= 0; i-- {
				if r.Steps[i].UndoOf != "" {
					r.Restore.RetryOf = r.Steps[i].ID
					break
				}
			}
		}
		r.Restore.State = v.Running
		r.Restore.Actor = actor
	} else {
		ops := workflow.RestoreOrder(r)
		if len(ops) == 0 {
			return v.Err(409, "NO_ROLLBACK", "no recorded managed writes to restore")
		}
		r.Restore = &v.Restore{StartedAt: now, Operations: ops, Actor: actor, State: v.Running}
	}
	if r.Release != nil {
		r.Release.Result = "Restoring"
	}
	return nil
}
