package controller

import (
	"context"
	"slices"
	"sort"
	"strings"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/contract"
	"agentcd/internal/workflow"
)

// Cache only validated listing fields. Configuration, release state, grants
// and live registry status never enter this shared snapshot.
type artifactListing struct {
	inactive int
	rows     []artifactRow
}

type artifactRow struct {
	version, image, digest string
	replicas               int
	origin, runID          string
	registeredAt           time.Time
}

func (e *Engine) artifactListing(a *application) (artifactListing, error) {
	rev := revisionOf(a.digest, a.targetRecord)
	if rev.valid() {
		if cached, ok := e.artifactPages.Get(rev); ok {
			return cached.(artifactListing), nil
		}
	}
	if err := a.attachCatalog(a.catalog); err != nil {
		return artifactListing{}, err
	}
	byName := make(map[string]v.Registration, len(a.catalog))
	for _, item := range a.catalog {
		byName[item.Version] = item
	}
	list := artifactListing{inactive: len(byName), rows: make([]artifactRow, 0, len(a.spec.Versions))}
	for _, art := range a.spec.Versions {
		row := artifactRow{version: art.Version, image: art.Image, replicas: art.Replicas}
		if item, ok := byName[art.Version]; ok {
			list.inactive--
			row.digest, row.origin, row.runID, row.registeredAt = item.ArtifactDigest, item.Origin, item.RunID, item.At
		} else {
			row.digest = v.Digest(art)
		}
		list.rows = append(list.rows, row)
	}
	slices.SortFunc(list.rows, func(l, r artifactRow) int { return strings.Compare(l.version, r.version) })
	if rev.valid() {
		e.artifactPages.Add(rev, list)
	}
	return list, nil
}

func (e *Engine) Artifacts(ctx context.Context, who string, t v.Target, after string, limit int) (map[string]any, error) {
	a, err := e.applicationHead(ctx, who, t)
	if err != nil {
		return nil, err
	}
	list, err := e.artifactListing(&a)
	if err != nil {
		return nil, err
	}
	if limit == 0 {
		limit = 30
	}
	if limit < 1 || limit > contract.MaxPageSize || after != "" && !workflow.Version(after) {
		return nil, v.Err(400, "INVALID_PAGE", "invalid artifact cursor or page size")
	}
	out := map[string]any{"target": t, "inactivePins": list.inactive, "total": len(list.rows)}
	if e.Registry != nil {
		if status, ok := e.Registry.Status(t); ok {
			out["sync"] = status
		}
	}
	start := sort.Search(len(list.rows), func(i int) bool { return list.rows[i].version > after })
	end := min(start+limit, len(list.rows))
	items := make([]map[string]any, 0, end-start)
	for _, art := range list.rows[start:end] {
		row := map[string]any{"version": art.version, "image": art.image, "replicas": art.replicas, "artifactDigest": art.digest, "origin": "declaration"}
		if art.origin != "" {
			row["origin"] = art.origin
			row["registeredAt"] = art.registeredAt
			if art.runID != "" {
				row["runId"] = art.runID
			}
		}
		items = append(items, row)
	}
	if end < len(list.rows) {
		out["next"] = list.rows[end-1].version
	}
	out["items"] = items
	return out, nil
}
