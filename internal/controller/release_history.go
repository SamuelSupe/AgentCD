package controller

import (
	"context"
	"errors"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/contract"
	"agentcd/internal/store"
	"agentcd/internal/workflow"
)

// Release history does not need plans, operation snapshots, or event logs.
type releaseView struct {
	ExternalTaskID string `json:"externalTaskId,omitempty"`
	v.RunRef
	State   string           `json:"runState"`
	Created time.Time        `json:"createdAt"`
	EndedAt *time.Time       `json:"endedAt"`
	Release *v.ReleaseRecord `json:"release"`
	Restore *v.Restore       `json:"rollback"`
}

// The target snapshot owns the current release. Older runs have already
// been projected before the controller could move the head.
func (e *Engine) historyEntry(ctx context.Context, a *application, id string) (*releaseView, error) {
	if !workflow.Name(id) {
		return nil, store.NotFound
	}
	t := a.spec.Target
	var r releaseView
	if a.current != nil && a.current.ID == id {
		r = *a.current
	} else {
		row, err := e.DB.Get(ctx, store.Runs, id)
		if errors.Is(err, store.NotFound) {
			return e.archivedRelease(ctx, t, id)
		}
		if err != nil {
			return nil, err
		}
		var ref v.RunRef
		if err = row.Decode(&ref, &r); err != nil {
			return nil, err
		}
		if ref.Target != t || ref.ID != id {
			return nil, store.NotFound
		}
		if r.RunRef != ref || r.EndedAt == nil {
			return nil, v.Err(409, "HISTORY_INCOMPLETE", "inconsistent archived release")
		}
	}
	if r.ID != id || r.Target != t || r.Release == nil {
		return nil, store.NotFound
	}
	return &r, nil
}

// Follow the immutable release links. Unrelated workflows, other tenants and
// management requests never have to be scanned to page through history.
func (e *Engine) ReleaseHistory(ctx context.Context, who string, t v.Target, after string, limit int) (map[string]any, error) {
	a, err := e.application(ctx, who, t)
	if err != nil {
		return nil, err
	}
	if limit == 0 {
		limit = 30
	}
	if limit < 1 || limit > contract.MaxPageSize {
		return nil, v.Err(400, "INVALID_PAGE", "invalid page size")
	}
	id := a.state.LastRelease
	seen := make(map[string]bool, limit+1)
	if after != "" {
		r, err := e.historyEntry(ctx, &a, after)
		if errors.Is(err, store.NotFound) {
			return nil, v.Err(400, "INVALID_PAGE", "invalid release cursor")
		}
		if err != nil {
			return nil, err
		}
		seen[after] = true
		id = r.Release.Parent
	}
	items := []map[string]any{}
	out := map[string]any{}
	for id != "" && id != a.historyFloor && len(items) < limit {
		r, err := e.historyEntry(ctx, &a, id)
		if errors.Is(err, store.NotFound) {
			return nil, v.Err(409, "HISTORY_INCOMPLETE", "inconsistent application release reference")
		}
		if err != nil {
			return nil, err
		}
		rel := r.Release
		seen[id] = true
		if seen[rel.Parent] {
			return nil, v.Err(409, "HISTORY_INCOMPLETE", "cyclic application release reference")
		}
		item := map[string]any{"runId": id, "runState": r.State, "createdAt": r.Created, "endedAt": r.EndedAt, "result": rel.Result, "candidate": rel.Candidate, "from": rel.Stable, "promotedAt": rel.PromotedAt, "restoredAt": rel.RestoredAt}
		if r.ExternalTaskID != "" {
			item["externalTaskId"] = r.ExternalTaskID
		}
		if rel.FinalOutcome != nil {
			item["outcome"] = rel.FinalOutcome
		}
		if len(rel.RollbackLimits) > 0 {
			item["rollbackLimits"] = rel.RollbackLimits
			item["rollbackScope"] = v.RollbackScope
		}
		switch rel.Result {
		case "Adopted", "Promoted":
			item["effectiveVersion"] = rel.Candidate.Version
		case "Restored":
			if rel.Stable != nil {
				item["effectiveVersion"] = rel.Stable.Version
			}
		}
		if r.Restore != nil && r.Restore.SourceRunID != "" {
			item["from"] = rel.Candidate
			item["restoredTarget"] = rel.Stable
		}
		if rel.Incident != nil {
			item["incident"] = rel.Incident
		}
		if rel.Protection != nil {
			item["protection"] = rel.Protection
		}
		if r.Restore != nil {
			item["rollback"] = r.Restore
		}
		items = append(items, item)
		if len(items) == limit && rel.Parent != "" && rel.Parent != a.historyFloor {
			out["next"] = id
		}
		id = rel.Parent
	}
	if id != "" && id == a.historyFloor {
		out["truncated"] = true
	}
	out["items"] = items
	out["state"] = a.state
	out["target"] = t
	return out, nil
}
