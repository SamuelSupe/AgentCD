package controller

import (
	"context"
	"errors"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/store"
)

// Run only during leader recovery, before any Prepare can race us.
// Confirmed and retired UIDs represent durable ownership, including on the
// previous release. An empty binding can still protect a lost response.
func (e *Engine) recoverClaims(ctx context.Context) error {
	rows, err := e.DB.List(ctx, store.Bindings)
	if err != nil {
		return err
	}
	for _, row := range rows {
		var b v.Binding
		var grant v.BindingState
		if err = row.Decode(&b, &grant); err != nil {
			return err
		}
		if grant.UID != "" || grant.RetiredUID != "" || row.Name != b.Resource.BindingName(b.Target.Namespace) {
			continue
		}
		_, state, err := e.target(ctx, b.Target, false)
		if errors.Is(err, store.NotFound) {
			continue
		}
		if err != nil {
			return err
		}
		if state.Run == nil || retainedEffect(state.Run, b.Resource) {
			continue
		}
		if err = e.DB.Delete(ctx, store.Bindings, row); err != nil && !errors.Is(err, store.NotFound) {
			return err
		}
	}
	return nil
}

func retainedEffect(r *v.Run, resource v.Resource) bool {
	needs := func(op *v.Operation) bool {
		return op.Sent && op.Change != nil && op.Change.Resource == resource &&
			(op.State == v.Started || op.State == v.Unknown || op.State == v.Succeeded)
	}
	for i := range r.Steps {
		a := &r.Steps[i]
		if needs(&a.Operation) {
			return true
		}
	}
	return false
}
