package controller

import (
	"context"
	"errors"
	"slices"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/store"
	"agentcd/internal/workflow"
)

// The active catalog is a working set. The immutable ledger remains the
// authority for identity after a version ages out or stops matching a filter.
type pinIndex struct {
	pins    map[string]v.Registration
	configs map[string]string
	pages   map[string]bool
}

func (e *Engine) pinIndex(ctx context.Context, t v.Target, h v.PinHistory) (*pinIndex, error) {
	ix := &pinIndex{map[string]v.Registration{}, map[string]string{}, map[string]bool{}}
	add := func(list []v.Registration) error {
		for _, r := range list {
			if _, ok := ix.pins[r.Version]; ok || !workflow.Version(r.Version) || !workflow.SHA256Digest(r.Digest) || !previewPattern.MatchString(r.ArtifactDigest) {
				return errors.New("invalid archived artifact identity")
			}
			if r.ConfigMap != "" {
				if ix.configs[r.ConfigMap] != "" {
					return errors.New("duplicate archived config identity")
				}
				ix.configs[r.ConfigMap] = r.Version
			}
			ix.pins[r.Version] = r
		}
		return nil
	}
	if err := add(h.Tail); err != nil {
		return nil, err
	}
	for key := h.Head; key != ""; {
		if ix.pages[key] || len(ix.pins)+pageEntries > h.Count {
			return nil, errors.New("inconsistent pin ledger")
		}
		ix.pages[key] = true
		var page v.Archive
		if cached, ok := e.pinBlocks.Get(key); ok {
			page = cached.(v.Archive)
		} else {
			var err error
			if page, err = e.page(ctx, t, "pins", key); err != nil {
				return nil, err
			}
			e.pinBlocks.Add(key, page)
		}
		if page.Target != t || len(page.Pins) != pageEntries {
			return nil, errors.New("inconsistent pin page")
		}
		if err := add(page.Pins); err != nil {
			return nil, err
		}
		key = page.Previous
	}
	if len(ix.pins) != h.Count {
		return nil, errors.New("incomplete pin ledger")
	}
	return ix, nil
}
func (ix *pinIndex) validate(app v.Application) error {
	for _, a := range app.Versions {
		if x, ok := ix.pins[a.Version]; ok && x.ArtifactDigest != v.Digest(a) {
			return v.Err(409, "ARTIFACT_CONFLICT", "version %s differs from its archived pin", a.Version)
		}
		if other := ix.configs[a.ConfigMap]; other != "" && other != a.Version {
			return v.Err(409, "ARTIFACT_CONFLICT", "configuration belongs to archived version %s", other)
		}
	}
	return nil
}

func (e *Engine) archivePin(ctx context.Context, t v.Target, h *v.PinHistory, ix *pinIndex, x v.Registration) error {
	if old, ok := ix.pins[x.Version]; ok {
		if old.ArtifactDigest != x.ArtifactDigest || old.Digest != x.Digest {
			return errors.New("archived version mismatch")
		}
		return nil
	}
	ix.pins[x.Version] = x
	h.Tail = append(h.Tail, x)
	h.Count++
	if len(h.Tail) == pageEntries {
		head, err := e.seal(ctx, v.Archive{Kind: "pins", Target: t, Pins: h.Tail, Previous: h.Head})
		if err != nil {
			return err
		}
		ix.pages[head] = true
		h.Head, h.Tail = head, nil
	}
	return nil
}

type references struct {
	versions, configs, runs map[string]bool
}

func (p *references) version(x *v.VersionRef) {
	if x == nil {
		return
	}
	p.versions[x.Version] = true
	if x.RunID != "" {
		p.runs[x.RunID] = true
	}
	if x.ConfigMap != "" {
		p.configs[x.ConfigMap] = true
	}
}
func (p *references) run(r *v.Run) {
	if r == nil {
		return
	}
	p.runs[r.ID] = true
	if r.Release != nil {
		p.version(&r.Release.Candidate)
		p.version(r.Release.Stable)
	}
	if r.Restore != nil {
		if id := r.Restore.SourceRunID; id != "" {
			p.runs[id] = true
		}
	}
}
func (e *Engine) references(ctx context.Context, t v.Target, s *v.TargetState) (references, error) {
	p := references{map[string]bool{}, map[string]bool{}, map[string]bool{}}
	if a := s.Approval; a != nil && (a.Status == "Pending" || a.Status == "Approved") && e.now().Before(a.Deadline) {
		p.runs[a.ID] = true
		if a.ReleaseVersion != "" {
			p.versions[a.ReleaseVersion] = true
		}
	}
	if r := s.Run; r != nil {
		p.runs[r.ID] = true
		if !r.Finished() || r.Control.Mode == v.Draining || len(r.Blockers()) != 0 {
			p.run(r)
		}
	}
	if s.Pending != nil {
		p.run(s.Pending.CatalogRun)
	}
	if a := s.Application; a != nil {
		p.version(a.Stable)
		p.version(a.Previous)
		if a.LastRelease != "" {
			p.runs[a.LastRelease] = true
		}
		// After v3 -> v2, Previous is v3. Reversing the current stable v2
		// needs the v1 reference held by its original promotion as well.
		ids := []string{a.RecoveryRun}
		if a.Stable != nil {
			ids = append(ids, a.Stable.RunID)
		}
		// A rollback can make Previous the next stable head. Preserve
		// its own reversal point before the current rollback starts.
		if a.Previous != nil {
			ids = append(ids, a.Previous.RunID)
		}
		seen := map[string]bool{}
		for _, id := range ids {
			if id == "" || seen[id] {
				continue
			}
			seen[id] = true
			r := s.Run
			if r == nil || r.ID != id {
				var err error
				r, err = e.archivedRun(ctx, t, id)
				if err != nil {
					return p, err
				}
			}
			p.run(r)
		}
	}
	return p, nil
}

// While a command awaits admission after an ambiguous write, leave its
// requested release pin available even before there is a materialized run.
// Called under the same lock that owns pending.
func (e *Engine) pendingPins(ctx context.Context, t v.Target, p *references) error {
	for name := range e.pending {
		row, err := e.DB.Get(ctx, store.Requests, name)
		if errors.Is(err, store.NotFound) {
			continue
		}
		if err != nil {
			return err
		}
		var req v.Request
		if err = row.Decode(&req, nil); err != nil {
			return err
		}
		if req.Target == t {
			p.runs[req.RunID] = true
			if in := req.Command.Input; in.ReleaseVersion != "" && req.Command.Kind != "register" {
				p.versions[in.ReleaseVersion] = true
			}
		}
	}
	return nil
}

func (e *Engine) trimCatalog(ctx context.Context, app v.Application, state *v.TargetState, ix *pinIndex) (bool, error) {
	protected, err := e.references(ctx, app.Target, state)
	if err != nil {
		return false, err
	}
	if err = e.pendingPins(ctx, app.Target, &protected); err != nil {
		return false, err
	}
	return e.trimReferenced(ctx, app, state, ix, protected)
}

func (e *Engine) trimReferenced(ctx context.Context, app v.Application, state *v.TargetState, ix *pinIndex, protected references) (bool, error) {
	p := workflow.EffectiveRetention(app.Retention)
	var err error
	var template workflow.ArtifactTemplate
	if app.ArtifactSource != nil {
		template, err = workflow.Template(app.ArtifactSource)
		if err != nil {
			return false, err
		}
	}
	budget := p.KeepVersions
	for _, item := range state.Catalog {
		if protected.versions[item.Version] {
			budget--
		}
	}
	// A protected set may temporarily exceed the policy. Keep room for a
	// new candidate without evicting any rollback reference.
	budget = max(1, budget)
	now := e.now()
	keep := make([]v.Registration, 0, min(len(state.Catalog), p.KeepVersions+8))
	for i := len(state.Catalog) - 1; i >= 0; i-- {
		item := state.Catalog[i]
		if protected.versions[item.Version] {
			keep = append(keep, item)
			continue
		}
		recent := p.VersionDays == 0 || item.At.AddDate(0, 0, p.VersionDays).After(now)
		if recent && budget > 0 {
			a, err := template.Expand(item.Version, item.Digest)
			if err == nil && v.Digest(a) == item.ArtifactDigest {
				keep = append(keep, item)
				budget--
				continue
			}
		}
		if err = e.archivePin(ctx, app.Target, &state.PinHistory, ix, item); err != nil {
			return false, err
		}
	}
	if len(keep) > workflow.MaxVersions {
		return false, v.Err(409, "CATALOG_FULL", "all slots needed by protected versions")
	}
	slices.Reverse(keep)
	warning := len(keep)*100 >= p.KeepVersions*p.WarnPercent || len(app.Versions)*100 >= workflow.MaxVersions*p.WarnPercent
	changed := len(keep) != len(state.Catalog) || state.CapacityWarning != warning
	state.Catalog = keep
	if warning && !state.CapacityWarning {
		if err = e.emit(ctx, app.Target, &state.Feed, v.DeliveryEvent{Type: "application.capacity_warning", Status: "ArtifactCatalog"}); err != nil {
			return false, err
		}
	}
	state.CapacityWarning = warning
	return changed, nil
}

func (e *Engine) catalogChanges(ctx context.Context, app v.Application, s *v.TargetState, ix *pinIndex, first int) error {
	for _, x := range s.Catalog[first:] {
		if err := e.emit(ctx, app.Target, &s.Feed, v.DeliveryEvent{Type: "artifact.registered", At: x.At, RunID: x.RunID, Version: x.Version, Digest: x.Digest, Status: x.Origin}); err != nil {
			return err
		}
	}
	if _, err := e.trimCatalog(ctx, app, s, ix); err != nil {
		return err
	}
	a := application{spec: app}
	return a.attachCatalog(s.Catalog)
}
