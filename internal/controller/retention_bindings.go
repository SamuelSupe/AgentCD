package controller

import (
	"context"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/store"
)

type retirementDriver interface {
	ConfigUsers(context.Context, v.Target) (map[string]bool, error)
	RetireBinding(context.Context, v.Binding, v.BindingState) (bool, error)
}

func (s *sweep) reserveApplication(st *v.TargetState) {
	app := s.app
	for _, slot := range app.Slots {
		s.used[v.Resource{Kind: "Deployment", Name: slot.Deployment}] = true
	}
	for _, name := range []string{app.Service, app.PreviewService} {
		s.used[v.Resource{Kind: "Service", Name: name}] = true
	}
	if app.Route != nil {
		s.used[v.Resource{Kind: "HTTPRoute", Name: app.Route.Name}] = true
	}
	for _, a := range app.Versions {
		s.protected.configs[a.ConfigMap] = true
	}
	for _, a := range st.Catalog {
		s.protected.configs[a.ConfigMap] = true
	}
	if st.Run != nil {
		for _, res := range runResources(st.Run) {
			s.used[res] = true
		}
	}
}

func (s *sweep) retireBindings(ctx context.Context, st *v.TargetState) error {
	driver, ok := s.engine.Driver.(retirementDriver)
	if !ok {
		return nil
	}
	s.reserveApplication(st)
	now := s.engine.now()
	var users map[string]bool
	for _, b := range s.inventory.bindings {
		state, res := b.state, b.spec.Resource
		if state.Original != nil {
			continue
		}
		protected := s.used[res] || res.Kind == "ConfigMap" && (s.protected.configs[res.Name] || s.configUsers.other(s.app.Target, res.Name))
		switch {
		case state.RetiredUID != "" && state.UID == "":
			if protected {
				continue
			}
		case res.Kind == "ConfigMap" && state.Config != nil && state.UID != "" && state.RetiredUID == "":
			proof := state.Config
			if !s.policy.CleanConfigs || proof.Created.IsZero() || proof.Created.AddDate(0, 0, s.policy.HistoryDays).After(now) || s.protected.runs[proof.RunID] {
				protected = true
			}
			if !protected {
				if users == nil {
					var err error
					users, err = driver.ConfigUsers(ctx, s.app.Target)
					if err != nil {
						return err
					}
				}
				protected = users[res.Name]
			}
			// Require two successful, separated inventories. A new reference
			// clears the first observation. Absence after a lost delete reply
			// is also verified by the driver before releasing the binding.
			if protected && proof.CleanupAfter.IsZero() {
				continue
			}
			if protected || proof.CleanupAfter.IsZero() {
				proof.CleanupAfter = time.Time{}
				if !protected {
					proof.CleanupAfter = now.Add(time.Hour)
				}
				if err := s.mutate(ctx, func() error {
					_, err := s.engine.DB.Update(ctx, store.Bindings, b.row, state)
					return err
				}); err != nil {
					return err
				}
				continue
			}
			if proof.CleanupAfter.After(now) {
				continue
			}
		default:
			continue
		}
		if err := s.mutate(ctx, func() error {
			current, err := s.engine.DB.Get(ctx, store.Bindings, b.row.Name)
			if err != nil {
				return err
			}
			if !sameRecord(b.row, current) {
				return errRescan
			}
			gone, err := driver.RetireBinding(ctx, b.spec, state)
			if err != nil || !gone {
				return err
			}
			return s.engine.removeRecord(ctx, store.Bindings, b.row)
		}); err != nil {
			return err
		}
	}
	return nil
}
