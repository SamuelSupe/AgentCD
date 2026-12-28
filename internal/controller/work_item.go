package controller

import (
	"context"
	"errors"
	"strings"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/executor"
	"agentcd/internal/workflow"
)

type workItem struct {
	Release    *v.ReleaseRecord
	Baselines  []v.Baseline
	PrepareErr error
	Target     v.Target
	RunID      string
	Attempt    v.Attempt
	Step       v.Step
	Undo       *v.Change
	Expected   *v.Run
	Protect    *v.Availability
	DrainRoute *v.Change
}

func (e *Engine) item(ctx context.Context, r *v.Run, a *v.Attempt) (workItem, error) {
	step, err := e.step(ctx, r, a)
	if err != nil {
		return workItem{}, err
	}

	item := workItem{
		Release: r.Release, Target: r.Target, RunID: r.ID,
		Attempt: clone(*a), Step: step, Protect: r.Plan.Protect,
		Baselines: executor.PendingBaselines(r),
	}
	if a.UndoOf != "" {
		if err := e.prepareUndo(ctx, r, &item); err != nil {
			return workItem{}, err
		}
		return item, nil
	}
	if a.Manual {
		return item, nil
	}
	if a.Type == "ready" || a.Type == "routeReady" {
		// Only the named workload gates this branch. An unrelated parallel
		// resource must not be an implicit readiness dependency.
		item.Expected = &v.Run{Target: r.Target, Steps: r.Steps}
	} else if a.Type == "service" || a.Type == "ingress" || a.Type == "traffic" {
		if gates := workflow.RouteReadiness(r, a.StepID); len(gates) > 0 {
			item.Expected = &v.Run{Target: r.Target, Steps: gates}
		}
	}
	if step.Action.Type == "drain" {
		for i := len(r.Steps) - 1; i >= 0; i-- {
			prior := r.Steps[i]
			if prior.State == v.Succeeded && prior.Change != nil && prior.Change.Drain != nil {
				item.DrainRoute = clone(prior.Change)
				break
			}
		}
	}
	return item, nil
}

func (e *Engine) prepareUndo(ctx context.Context, r *v.Run, item *workItem) error {
	source, err := e.restoreSource(ctx, r)
	if err != nil {
		return err
	}
	if source.Plan.Protect != nil {
		item.Protect = source.Plan.Protect
	}
	kind, operation, typed := strings.Cut(item.Attempt.UndoOf, ":")
	if !typed {
		kind, operation = "", item.Attempt.UndoOf
	}
	original := source.Operation(operation)
	if original == nil || original.Change == nil {
		return errors.New("missing rollback source")
	}
	switch {
	case kind == "endpoints" && item.Protect != nil:
		item.Step.Action = v.Action{Type: "endpoints", Name: original.Change.Resource.Name, MinReady: item.Protect.MinReady}
	case kind == "ready":
		item.Step.Action = v.Action{Type: "ready", Name: original.Change.Resource.Name}
	case kind == "drain":
		d := original.Change.Drain
		if d == nil {
			return errors.New("missing rollback drain settings")
		}
		item.Step.Action = v.Action{Type: "drain", Seconds: d.Seconds, Track: "candidate"}
		for i := len(r.Steps) - 1; i >= 0; i-- {
			prior := r.Steps[i]
			if prior.UndoOf == original.ID && prior.State == v.Succeeded && prior.Change != nil {
				item.DrainRoute = clone(prior.Change)
				break
			}
		}
		if item.DrainRoute == nil {
			return errors.New("missing restored route before drain")
		}
	default:
		item.Undo = clone(original.Change)
		if item.Undo.Resource.Kind == "HTTPRoute" {
			// A discontinuous route history is a terminal item conflict.
			// Persist it on the rollback attempt instead of wedging the scheduler.
			item.Undo, item.PrepareErr = workflow.RouteUndo(source, original)
		}
	}
	// Validate the completed prefix only. Unprocessed items are checked
	// against their own preimages when their turn arrives.
	item.Expected = &v.Run{Target: r.Target, Restore: &v.Restore{State: v.Running}}
	for _, previous := range r.Steps {
		if previous.UndoOf != "" && previous.State == v.Succeeded {
			item.Expected.Steps = append(item.Expected.Steps, previous)
		}
	}
	return nil
}
