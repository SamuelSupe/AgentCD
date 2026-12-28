package controller

import (
	"context"
	"errors"
	"maps"
	"slices"
	"strings"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/store"
	"agentcd/internal/workflow"
)

// Static declaration, topology and policy digests must not depend on a
// registry poll. The selected, expanded artifact is part of the preview.
func (a *application) attachCatalog(records []v.Registration) error {
	a.catalog = records
	if len(records) == 0 {
		return nil
	}
	var template workflow.ArtifactTemplate
	var err error
	if a.spec.ArtifactSource != nil {
		if template, err = workflow.Template(a.spec.ArtifactSource); err != nil {
			return err
		}
	}
	declared := make(map[string]string, len(a.spec.Versions))
	for _, art := range a.spec.Versions {
		declared[art.Version] = v.Digest(art)
	}
	for _, item := range records {
		if id, ok := declared[item.Version]; ok {
			if id != item.ArtifactDigest {
				return v.Err(409, "ARTIFACT_CONFLICT", "version %s has conflicting definitions", item.Version)
			}
			continue
		}
		if a.spec.ArtifactSource == nil {
			continue
		}
		// A filter change may hide a version. Re-enable it only when the
		// complete expanded artifact still matches its original fingerprint.
		art, err := template.Expand(item.Version, item.Digest)
		if err != nil || v.Digest(art) != item.ArtifactDigest {
			continue
		}
		a.spec.Versions = append(a.spec.Versions, art)
	}
	return workflow.Application(a.spec)
}

// Record a compact pin rather than copying the operator's configuration into
// every row. Never silently evict versions needed for a future rollback.
func registerPin(app v.Application, template workflow.ArtifactTemplate, ix *pinIndex, state *v.TargetState, version, image, origin, run string, now time.Time) (bool, error) {
	src := app.ArtifactSource
	if state.Application != nil && state.Application.Mode != "active" {
		return false, v.Err(409, "APP_INACTIVE", "registration is disabled while the application is inactive")
	}
	digest, ok := strings.CutPrefix(image, src.Repository+"@")
	if !ok {
		return false, v.Err(422, "ARTIFACT_REJECTED", "image must be pinned to the configured repository")
	}
	art, err := template.Expand(version, digest)
	if err != nil {
		return false, err
	}
	identity := v.Digest(art)
	if old, exists := ix.pins[version]; exists {
		if old.ArtifactDigest != identity || old.Digest != digest {
			return false, v.Err(409, "ARTIFACT_CONFLICT", "version %s differs from its archived pin", version)
		}
		if origin == "registry" {
			return false, nil
		}
	}
	if other := ix.configs[art.ConfigMap]; other != "" && other != version {
		return false, v.Err(409, "ARTIFACT_CONFLICT", "configuration was assigned to version %s", other)
	}
	for _, x := range state.Catalog {
		if art.ConfigMap != "" && x.ConfigMap == art.ConfigMap && version != x.Version {
			return false, v.Err(409, "ARTIFACT_CONFLICT", "ConfigMap is already assigned to %s", x.Version)
		}
		if x.Version == version {
			if x.ArtifactDigest == identity && x.Digest == digest {
				return false, nil
			}
			return false, v.Err(409, "ARTIFACT_CONFLICT", "version %s is already pinned to another artifact or template", version)
		}
	}
	for _, x := range app.Versions {
		if x.Version == version {
			if v.Digest(x) == identity {
				return false, nil
			}
			return false, v.Err(409, "ARTIFACT_CONFLICT", "version %s is already declared", version)
		}
		if art.ConfigMap != "" && x.ConfigMap == art.ConfigMap {
			return false, v.Err(409, "ARTIFACT_CONFLICT", "ConfigMap is already assigned to version %s", x.Version)
		}
	}
	state.Catalog = append(state.Catalog, v.Registration{Version: version, ConfigMap: art.ConfigMap, Digest: digest, Origin: origin, At: now, RunID: run, ArtifactDigest: identity})
	return true, nil
}

// Registration gets an independent, immediately completed audit run. It must
// not replace an active release, alter its control epoch or advance a gate.
func (e *Engine) registration(ctx context.Context, req v.Request, state *v.TargetState) (*v.Run, error) {
	app, _, err := e.appSpec(ctx, req.Target)
	if err != nil {
		return nil, err
	}
	template, err := workflow.Template(app.ArtifactSource)
	if err != nil {
		return nil, err
	}
	in := req.Command.Input
	ix, err := e.pinIndex(ctx, req.Target, state.PinHistory)
	if err != nil {
		return nil, err
	}
	if err = ix.validate(app); err != nil {
		return nil, err
	}
	first := len(state.Catalog)
	added, err := registerPin(app, template, ix, state, in.ReleaseVersion, in.Image, "ci", req.RunID, e.now())
	if err != nil {
		return nil, err
	}
	if err = e.catalogChanges(ctx, app, state, ix, first); err != nil {
		return nil, err
	}
	r := newAuditRun(req)
	status := "alreadyRegistered"
	if added {
		status = "artifactRegistered"
	}
	r.Event(e.now(), req.Subject, status, req.ID, in.Image)
	workflow.End(r, v.Completed, e.now())
	return r, nil
}

// catalogRevision identifies the validated declaration and the exact persisted
// target. Every lookup still checks both current records in the store.
type catalogRevision struct {
	declaration, uid, version string
}

func revisionOf(appDigest string, rec store.Record) catalogRevision {
	return catalogRevision{appDigest, rec.UID, rec.Version}
}

func (r catalogRevision) valid() bool {
	return r.declaration != "" && r.uid != "" && r.version != ""
}

type registryCheck struct {
	revision catalogRevision
	source   string
	pins     map[string]string
}

// A repeated, previously successful no-op needs no controller lock. A changed
// declaration, target or input must take the normal serialized mutation path.
func (e *Engine) previouslySynced(ctx context.Context, t v.Target, source string, pins map[string]string) (bool, error) {
	cached, ok := e.registryChecks.Get(t)
	if !ok {
		return false, nil
	}
	check := cached.(registryCheck)
	if check.source != source || !maps.Equal(check.pins, pins) {
		return false, nil
	}
	_, digest, err := e.appSpec(ctx, t)
	if err != nil {
		return false, err
	}
	rec, err := e.DB.Get(ctx, store.Targets, t.ID())
	if err == nil && check.revision == revisionOf(digest, rec) {
		return true, ctx.Err()
	}
	if err != nil && !errors.Is(err, store.NotFound) {
		return false, err
	}
	e.registryChecks.Remove(t)
	return false, nil
}

// SyncArtifacts merges against the current declaration without touching the
// executing run. Registry reads always finish before entering this method.
func (e *Engine) SyncArtifacts(ctx context.Context, t v.Target, src v.ArtifactSource, pins map[string]string) (int, int, error) {
	if len(pins) == 0 {
		return 0, 0, nil
	}
	source := v.Digest(src)
	if synced, err := e.previouslySynced(ctx, t, source, pins); err != nil || synced {
		return 0, 0, err
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return 0, 0, err
	}
	app, appDigest, err := e.appSpec(ctx, t)
	if err != nil {
		return 0, 0, err
	}
	if app.ArtifactSource == nil || v.Digest(app.ArtifactSource) != source {
		return 0, 0, v.Err(409, "SOURCE_CHANGED", "registry configuration changed")
	}
	rec, state, err := e.target(ctx, t, true)
	if err != nil {
		return 0, 0, err
	}
	if state.Pending != nil || len(state.AdoptionClaims) != 0 {
		return 0, 0, v.Err(409, "COMMAND_PENDING", "wait for command projection")
	}
	template, err := workflow.Template(app.ArtifactSource)
	if err != nil {
		return 0, 0, err
	}
	ix, err := e.pinIndex(ctx, t, state.PinHistory)
	if err != nil {
		return 0, 0, err
	}
	if err = ix.validate(app); err != nil {
		return 0, 0, err
	}
	first := len(state.Catalog)
	prior := state.Feed.Sequence
	added, rejected := 0, 0
	now := e.now()
	for _, tag := range slices.Sorted(maps.Keys(pins)) {
		ok, err := registerPin(app, template, ix, &state, tag, src.Repository+"@"+pins[tag], "registry", "", now)
		if err != nil {
			rejected++
			continue
		}
		if ok {
			added++
		}
	}
	if added == 0 {
		// An executing run changes the target version frequently. Avoid extra
		// reads on the next scan while its state is advancing.
		if rev := revisionOf(appDigest, rec); rejected == 0 && rev.valid() && (state.Run == nil || state.Run.EndedAt != nil) {
			e.registryChecks.Add(t, registryCheck{rev, source, maps.Clone(pins)})
		}
		return 0, rejected, nil
	}
	if err = e.catalogChanges(ctx, app, &state, ix, first); err != nil {
		return 0, rejected, err
	}
	if v.Size(state) > maxState-(8<<10) {
		return 0, rejected, v.Err(422, "STATE_LIMIT", "not enough room for artifact pins")
	}
	if err = e.checkCapacity(ctx, state); err != nil {
		return 0, rejected, err
	}
	if _, err = e.updateTarget(ctx, rec, state, prior); err != nil {
		return 0, rejected, err
	}
	return added, rejected, nil
}

func (e *Engine) Source(ctx context.Context, t v.Target) (*v.ArtifactSource, error) {
	app, _, err := e.appSpec(ctx, t)
	return app.ArtifactSource, err
}
