package controller

import (
	"context"
	"errors"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/executor"
	"agentcd/internal/policy"
	"agentcd/internal/store"
	"agentcd/internal/workflow"
)

func (e *Engine) Run(ctx context.Context, who, id string) (v.Response, error) {
	out, _, err := e.runView(ctx, who, id)
	return out, err
}

// Only reveal archive existence after checking current read access.
// Internal execution must continue to require the original run.
func (e *Engine) requestedRun(ctx context.Context, who, id string) (*v.Run, error) {
	r, err := e.readRun(ctx, id)
	if err != nil {
		return nil, e.runReadError(ctx, who, id, err)
	}
	return r, nil
}

func (e *Engine) runReadError(ctx context.Context, who, id string, err error) error {
	if !errors.Is(err, store.NotFound) {
		return err
	}
	row, err := e.DB.Get(ctx, store.Archives, summaryName(id))
	if err != nil {
		return err
	}
	var a v.Archive
	if row.Decode(&a, nil) != nil || a.Kind != "run" || a.Run == nil || a.Run.ID != id || workflow.Target(a.Target) != nil {
		return store.NotFound
	}
	if err = e.readable(ctx, who, a.Target); err != nil {
		return err
	}
	return v.Err(410, "RUN_ARCHIVED", "full run expired, read the summary with archive_list for %s/%s", a.Target.Namespace, a.Target.App)
}

func (e *Engine) runView(ctx context.Context, who, id string) (v.Response, policy.Access, error) {
	ctx = store.Polling(ctx)
	r, err := e.requestedRun(ctx, who, id)
	if err != nil {
		return v.Response{}, nil, err
	}
	auth, err := e.readAccess(ctx, who, r.Target)
	if err != nil {
		return v.Response{}, nil, err
	}
	var out v.Response
	e.describe(ctx, auth, who, r, &out)
	return out, auth, nil
}
func (e *Engine) Revision(ctx context.Context, who, id string, n int) (v.Revision, error) {
	r, err := e.requestedRun(ctx, who, id)
	if err != nil {
		return v.Revision{}, err
	}
	if err = e.readable(ctx, who, r.Target); err != nil {
		return v.Revision{}, err
	}
	if n <= 0 || n > len(r.Revisions) {
		return v.Revision{}, store.NotFound
	}
	return e.revision(ctx, r.Revisions[n-1])
}

func (e *Engine) Target(ctx context.Context, who string, t v.Target) (map[string]any, error) {
	if err := workflow.Target(t); err != nil {
		return nil, err
	}
	auth, err := e.readAccess(ctx, who, t)
	if err != nil {
		return nil, err
	}
	_, state, err := e.target(ctx, t, false)
	if err != nil && !errors.Is(err, store.NotFound) {
		return nil, err
	}
	out, _, err := e.liveTarget(ctx, t, state.Run)
	if err != nil {
		return nil, err
	}
	if state.Run != nil {
		var desc v.Response
		e.describe(ctx, auth, who, state.Run, &desc)
		desc.Run = nil
		out["current"] = desc
	}
	permitted := []string{}
	for _, name := range []string{"submit", "operation", "logs", "takeover", "rollback"} {
		if _, err = auth.Check(ctx, who, t, v.Action{Type: name}); err == nil {
			permitted = append(permitted, name)
		}
	}
	out["allowedActions"] = permitted
	return out, nil
}

// Read each binding and its UID from the same list snapshot. Live workload
// UIDs are still checked against that snapshot by the executor.
func (e *Engine) liveTarget(ctx context.Context, t v.Target, run *v.Run) (map[string]any, executor.Inspection, error) {
	var bindings []executor.BoundResource
	err := store.Walk(ctx, e.DB, store.Bindings, func(row store.Record) error {
		var b v.Binding
		if err := row.Decode(&b, nil); err != nil {
			return err
		}
		if b.Target != t {
			return nil
		}
		if row.Name != b.Resource.BindingName(t.Namespace) {
			return errors.New("binding identity mismatch")
		}
		var state v.BindingState
		if err := row.Decode(nil, &state); err != nil {
			return err
		}
		bindings = append(bindings, executor.BoundResource{Binding: b, UID: state.UID})
		return nil
	})
	if err != nil {
		return nil, nil, err
	}
	inspection, err := e.Driver.Observe(ctx, t, bindings)
	if err != nil {
		return nil, nil, err
	}
	out := map[string]any{"target": t, "live": inspection.Live()}
	if run != nil {
		if err = inspection.Verify(ctx, run); err != nil {
			var fault *v.Error
			if !errors.As(err, &fault) {
				return nil, nil, err
			}
			out["drift"] = fault
		}
	}
	return out, inspection, nil
}
