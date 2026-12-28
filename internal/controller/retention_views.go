package controller

import (
	"context"
	"errors"
	"maps"
	"slices"
	"strings"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/contract"
	"agentcd/internal/store"
	"agentcd/internal/workflow"
)

func (e *Engine) retainedState(ctx context.Context, who string, t v.Target) (v.TargetState, error) {
	if err := workflow.Target(t); err != nil {
		return v.TargetState{}, err
	}
	if err := e.readable(ctx, who, t); err != nil {
		return v.TargetState{}, err
	}
	_, s, err := e.target(ctx, t, false)
	if errors.Is(err, store.NotFound) {
		return v.TargetState{}, nil
	}
	return s, err
}

func (e *Engine) RetentionStatus(ctx context.Context, who string, t v.Target) (map[string]any, error) {
	s, err := e.retainedState(ctx, who, t)
	if err != nil {
		return nil, err
	}
	app, _, err := e.maintenanceApp(ctx, t)
	if err != nil {
		return nil, err
	}
	p := workflow.EffectiveRetention(app.Retention)
	refs, err := e.references(ctx, t, &s)
	if err != nil {
		return nil, err
	}
	occupied := len(s.Catalog)
	size := v.Size(s)
	warning := occupied*100 >= p.KeepVersions*p.WarnPercent || len(app.Versions)*100 >= workflow.MaxVersions*p.WarnPercent || size*100 >= maxState*p.WarnPercent
	runs, summaries := 0, 0
	if err = store.Walk(ctx, e.DB, store.Runs, func(row store.Record) error {
		var ref v.RunRef
		if err := row.Decode(&ref, nil); err != nil {
			return err
		}
		if ref.Target == t {
			runs++
		}
		return nil
	}); err != nil {
		return nil, err
	}
	if err = store.Walk(ctx, e.DB, store.Archives, func(row store.Record) error {
		if !strings.HasPrefix(row.Name, "history-") {
			return nil
		}
		var a v.Archive
		if err := row.Decode(&a, nil); err != nil {
			return err
		}
		if a.Target == t && a.Run != nil {
			summaries++
		}
		return nil
	}); err != nil {
		return nil, err
	}
	d := s.Feed.Webhook.Delivery
	return map[string]any{
		"target": t, "policy": p, "warning": warning, "stateBytes": size, "stateLimit": maxState,
		"versions": map[string]any{"declared": len(app.Versions), "registered": occupied, "archivedIdentities": s.PinHistory.Count, "protected": slices.Sorted(maps.Keys(refs.versions)), "remaining": max(0, p.KeepVersions-occupied), "limit": workflow.MaxVersions},
		"events":   map[string]any{"floor": s.Feed.Floor, "latestSequence": s.Feed.Sequence, "retained": s.Feed.Sequence - s.Feed.Floor, "subscriptions": len(s.Feed.Subscriptions), "webhookPending": s.Feed.Webhook.Pending + s.Feed.Incidents.Pending, "deadLetters": s.Feed.Webhook.DeadCount + s.Feed.Incidents.DeadCount, "incidentDelivery": s.Feed.Incidents.Delivery, "delivery": d},
		"history":  map[string]any{"runs": runs, "archived": summaries, "truncated": s.HistoryFloor != ""},
	}, nil
}

func (e *Engine) Archives(ctx context.Context, who string, t v.Target, category, after string, limit int) (map[string]any, error) {
	s, err := e.retainedState(ctx, who, t)
	if err != nil {
		return nil, err
	}
	if limit == 0 {
		limit = 30
	}
	if limit < 1 || limit > contract.MaxPageSize || category != "runs" && category != "pins" || after != "" && (category == "runs" && !workflow.Name(after) || category == "pins" && !workflow.Version(after)) {
		return nil, v.Err(400, "INVALID_PAGE", "expected a runs or pins category with a valid cursor and page size")
	}
	out := map[string]any{"target": t, "category": category}
	if category == "pins" {
		ix, err := e.pinIndex(ctx, t, s.PinHistory)
		if err != nil {
			return nil, err
		}
		for _, r := range s.Catalog {
			delete(ix.pins, r.Version)
		}
		items := make([]v.Registration, 0, limit)
		for _, key := range slices.Sorted(maps.Keys(ix.pins)) {
			if key <= after {
				continue
			}
			if len(items) == limit {
				out["next"] = items[len(items)-1].Version
				break
			}
			items = append(items, ix.pins[key])
		}
		out["items"] = items
		return out, nil
	}
	page := newOrderedPage(after, limit, func(x v.RunSummary) string { return x.ID })
	err = store.Walk(ctx, e.DB, store.Archives, func(row store.Record) error {
		if !strings.HasPrefix(row.Name, "history-") || row.Name <= summaryName(after) {
			return nil
		}
		var a v.Archive
		if err := row.Decode(&a, nil); err != nil {
			return err
		}
		if a.Target != t {
			return nil
		}
		if a.Kind != "run" || a.Run == nil || summaryName(a.Run.ID) != row.Name {
			return errors.New("invalid run archive")
		}
		page.add(*a.Run)
		return nil
	})
	if err != nil {
		return nil, err
	}
	items, next := page.result()
	if next != "" {
		out["next"] = next
	}
	out["items"] = items
	return out, nil
}

func (e *Engine) archivedRelease(ctx context.Context, t v.Target, id string) (*releaseView, error) {
	row, err := e.DB.Get(ctx, store.Archives, summaryName(id))
	if err != nil {
		return nil, err
	}
	var a v.Archive
	if err = row.Decode(&a, nil); err != nil {
		return nil, err
	}
	r := a.Run
	if a.Kind != "run" || a.Target != t || r == nil || r.ID != id || r.Release == nil || r.Ended.IsZero() {
		return nil, store.NotFound
	}
	return &releaseView{ExternalTaskID: r.ExternalTaskID, RunRef: v.RunRef{ID: id, Subject: r.Subject, Target: t}, Created: r.Created, EndedAt: &r.Ended, State: r.State, Release: r.Release, Restore: r.Restore}, nil
}
