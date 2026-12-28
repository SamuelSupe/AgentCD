// Package executor dispatches one durable attempt. A recovered attempt with
// Sent=true must only be observed, never blindly issued again.
package executor

import (
	"context"
	"errors"
	"log/slog"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/policy"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
)

type Task struct {
	Release   *v.ReleaseRecord
	Baselines []v.Baseline
	Target    v.Target
	Actor     string
	Action    v.Action
	Undo      *v.Change
	// Expected contains prior writes for readiness or a rollback prefix.
	Expected   *v.Run
	Protect    *v.Availability
	DrainRoute *v.Change
	Grant      policy.Grant
	Op         v.Operation
	// ProbeOnly performs one recovery observation without starting a new action.
	ProbeOnly bool
	// Checkpoint persists evidence such as a Job UID and returns the cancellation intent.
	Checkpoint func(v.Operation) (bool, error)
	discard    func(context.Context) error
}

// Abandon releases only an unused reservation. A dispatch whose outcome is
// ambiguous must retain ownership until its effect has been established.
func (t *Task) Abandon(ctx context.Context) {
	if t.discard != nil {
		// The attempt itself may have timed out. Give the version-guarded
		// release its own short deadline so it can still free an unused name.
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if err := t.discard(cleanup); err != nil {
			slog.Warn("unused resource claim retained", "operation", t.Op.ID)
		}
		t.discard = nil
	}
}

type BoundResource struct {
	v.Binding
	UID string
}

// Inspection describes one read of a target. Its checks can reuse the same
// workload objects. Mutating operations always use the driver's fresh checks.
type Inspection interface {
	Live() any
	Verify(context.Context, *v.Run) error
	CheckStable(context.Context, v.Application, v.VersionRef) error
}

type Driver interface {
	Prepare(context.Context, *Task) error
	Execute(context.Context, *Task, bool)
	Observe(context.Context, v.Target, []BoundResource) (Inspection, error)
	Stopped(context.Context, v.Target, v.Operation) (bool, error)
	Verify(context.Context, *v.Run) error
}

func Fail(op *v.Operation, err error) {
	op.State = v.Failed
	var fault *v.Error
	switch {
	case errors.As(err, &fault):
		op.Code = fault.Code
		op.Message = fault.Message
		op.Retryable = fault.Retryable
	case errors.Is(err, context.Canceled):
		op.State, op.Code, op.Message = v.Cancelled, "CANCELLED", "operation cancelled"
		op.Retryable = false
	case errors.Is(err, context.DeadlineExceeded):
		op.Code = "TIMEOUT"
		op.Message = "operation deadline exceeded"
		op.Retryable = true
	case apierrors.IsNotFound(err):
		op.Code = "NOT_FOUND"
		op.Message = "resource not found"
		op.Retryable = true
	case apierrors.IsForbidden(err), apierrors.IsUnauthorized(err):
		op.Code = "FORBIDDEN"
		op.Message = "Kubernetes denied the operation"
	case apierrors.IsConflict(err), apierrors.IsAlreadyExists(err):
		op.Code = "RESOURCE_CONFLICT"
		op.Message = "resource changed concurrently"
	case apierrors.IsInvalid(err), apierrors.IsBadRequest(err):
		op.Code = "INVALID_RESOURCE"
		op.Message = "Kubernetes rejected the resource definition"
	default:
		op.Code = "EXECUTOR_UNAVAILABLE"
		op.Message = "executor unavailable"
		op.Retryable = true
	}
}
func Unknown(op *v.Operation, reason string) {
	op.State = v.Unknown
	op.Code = "RESULT_UNKNOWN"
	op.Message = reason
	op.Retryable = false
}
func Succeed(op *v.Operation, facts map[string]any) {
	op.State = v.Succeeded
	op.Code = ""
	op.Message = ""
	op.Retryable = false
	op.Result = facts
}
func definitive(err error) bool {
	return apierrors.IsConflict(err) || apierrors.IsInvalid(err) || apierrors.IsAlreadyExists(err) || apierrors.IsForbidden(err) || apierrors.IsUnauthorized(err) || apierrors.IsBadRequest(err) || apierrors.IsNotFound(err) || apierrors.IsTooManyRequests(err)
}
func until(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}
