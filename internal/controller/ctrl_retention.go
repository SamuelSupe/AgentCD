package controller

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/notification"
	"agentcd/internal/store"
	"agentcd/internal/workflow"
)

// Fast artifact digest, source equality, and pin-prefix cache.
func vArtifactDigest(a v.Artifact) string {
	var buf [512]byte
	b, ok := buf[:0], true
	put := func(pre, s string) {
		for i := range len(s) {
			c := s[i]
			ok = ok && c >= 0x20 && c < 0x7f && c != '"' && c != '\\' && c != '<' && c != '>' && c != '&'
		}
		b = append(append(append(append(b, pre...), '"'), s...), '"')
	}
	put(`{"version":`, a.Version)
	put(`,"image":`, a.Image)
	b = strconv.AppendInt(append(b, `,"replicas":`...), int64(a.Replicas), 10)
	if a.ConfigMap != "" {
		put(`,"configMap":`, a.ConfigMap)
	}
	if len(a.Config) > 0 {
		b = append(b, `,"config":{`...)
		for i, k := range slices.Sorted(maps.Keys(a.Config)) {
			put(vIf(i > 0, ",", ""), k)
			put(":", a.Config[k])
		}
		b = append(b, '}')
	}
	if !ok {
		return v.Digest(a)
	}
	sum := sha256.Sum256(append(b, '}'))
	return hex.EncodeToString(sum[:])
}
func vSameSource(a, b v.ArtifactSource) bool {
	return a.Repository == b.Repository && a.TagPattern == b.TagPattern && a.Replicas == b.Replicas && a.ConfigMap == b.ConfigMap && maps.Equal(a.Config, b.Config)
}

var vPinPrefixCache vVerCache[*pinIndex]

// Artifact catalog, O(N) pin registration, and cache-first listing.
func (a *application) attachCatalog(records []v.Registration) (err error) {
	defer vCatch(&err)
	a.catalog = records
	if len(records) == 0 {
		return nil
	}
	var tmpl workflow.ArtifactTemplate
	if a.spec.ArtifactSource != nil {
		tmpl = vOK(workflow.Template(a.spec.ArtifactSource))
	}
	n := len(a.spec.Versions) + len(records)
	seen, configs := make(map[string]string, n), make(map[string]bool, n)
	vEach(a.spec.Versions, func(art v.Artifact) {
		seen[art.Version] = vArtifactDigest(art)
		vMark(configs, art.ConfigMap)
	})
	added := 0
	for _, item := range records {
		if id, ok := seen[item.Version]; ok {
			vNeed(id != "", workflow.Invalid("invalid or duplicate artifact %q", item.Version))
			vNeed(id == item.ArtifactDigest, v.Err(409, "ARTIFACT_CONFLICT", "version %s has conflicting definitions", item.Version))
		} else if a.spec.ArtifactSource != nil {
			if art, eerr := tmpl.Expand(item.Version, item.Digest); eerr == nil && vArtifactDigest(art) == item.ArtifactDigest {
				vNeed(art.ConfigMap == "" || !configs[art.ConfigMap], workflow.Invalid("use a distinct immutable ConfigMap per version"))
				seen[art.Version], a.spec.Versions, added = "", append(a.spec.Versions, art), added+1
				vMark(configs, art.ConfigMap)
			}
		}
	}
	if a.digest == "" {
		return workflow.Application(a.spec)
	}
	vNeed(len(a.spec.Versions) <= 2*workflow.MaxVersions, workflow.Invalid("supply authorized versions or an artifact source within the catalog limits"))
	vEach(a.spec.Versions[len(a.spec.Versions)-added:], func(art v.Artifact) {
		vNeed(art.Replicas >= a.spec.MinReady, workflow.Invalid("invalid or duplicate artifact %q", art.Version))
		vNeed((art.ConfigMap != "") == (a.spec.Versions[0].ConfigMap != ""), workflow.Invalid("use versioned configuration for all artifacts or for none"))
	})
	return nil
}
func (e *Engine) vPinRegistrar(ctx context.Context, t v.Target, app v.Application, state *v.TargetState, now time.Time) (*pinIndex, func(version, image, origin, run string) bool) {
	tmpl, ix := vOK(workflow.Template(app.ArtifactSource)), vOK(e.pinIndex(ctx, t, state.PinHistory))
	ix.vValidate(app)
	cfg := make(map[string]string, len(ix.configs)+len(app.Versions)+len(state.Catalog)+8)
	ver := make(map[string][2]string, len(app.Versions)+len(state.Catalog)+8)
	maps.Copy(cfg, ix.configs)
	vEach(app.Versions, func(x v.Artifact) {
		ver[x.Version] = [2]string{vArtifactDigest(x)}
		vSetStr(cfg, x.ConfigMap, x.Version)
	})
	vEach(state.Catalog, func(x v.Registration) {
		ver[x.Version] = [2]string{x.ArtifactDigest, x.Digest}
		vSetStr(cfg, x.ConfigMap, x.Version)
	})
	return ix, func(version, image, origin, run string) bool {
		vNeed(state.Application == nil || state.Application.Mode == "active", v.Err(409, "APP_INACTIVE", "registration is disabled while the application is inactive"))
		digest, ok := strings.CutPrefix(image, app.ArtifactSource.Repository+"@")
		vNeed(ok, v.Err(422, "ARTIFACT_REJECTED", "image must be pinned to the configured repository"))
		art := vOK(tmpl.Expand(version, digest))
		id := vArtifactDigest(art)
		if old, exists := ix.pins[version]; exists {
			vNeed(old.ArtifactDigest == id && old.Digest == digest, v.Err(409, "ARTIFACT_CONFLICT", "version %s differs from its archived pin", version))
			if origin == "registry" {
				return false
			}
		}
		vNeed(art.ConfigMap == "" || cfg[art.ConfigMap] == "" || cfg[art.ConfigMap] == version, v.Err(409, "ARTIFACT_CONFLICT", "ConfigMap is already assigned to %s", cfg[art.ConfigMap]))
		if old, exists := ver[version]; exists {
			vNeed(old[0] == id && (old[1] == "" || old[1] == digest), v.Err(409, "ARTIFACT_CONFLICT", "version %s is already pinned to another artifact", version))
			return false
		}
		state.Catalog = append(state.Catalog, v.Registration{Version: version, ConfigMap: art.ConfigMap, Digest: digest, Origin: origin, At: now, RunID: run, ArtifactDigest: id})
		ver[version] = [2]string{id, digest}
		vSetStr(cfg, art.ConfigMap, version)
		return true
	}
}
func (e *Engine) registration(ctx context.Context, req v.Request, state *v.TargetState) (r *v.Run, err error) {
	defer vCatch(&err)
	app, digest := vOK2(e.appSpec(ctx, req.Target))
	now, in, first := e.now(), req.Command.Input, len(state.Catalog)
	ix, reg := e.vPinRegistrar(ctx, req.Target, app, state, now)
	added := reg(in.ReleaseVersion, in.Image, "ci", req.RunID)
	e.vCatalogChanges(ctx, app, digest, state, ix, first)
	r = newAuditRun(req)
	r.Event(now, req.Subject, vIf(added, "artifactRegistered", "alreadyRegistered"), req.ID, in.Image)
	workflow.End(r, v.Completed, now)
	return r, nil
}

type vCatRev [3]string

func vRev(decl string, r store.Record) vCatRev { return vCatRev{decl, r.UID, r.Version} }
func (r vCatRev) ok() bool                     { return r[0] != "" && r[1] != "" && r[2] != "" }

type registryCheck struct {
	rev  vCatRev
	src  v.ArtifactSource
	pins map[string]string
}

func (e *Engine) previouslySynced(ctx context.Context, t v.Target, src v.ArtifactSource, pins map[string]string) (bool, error) {
	if cached, ok := e.registryChecks.Get(t); ok {
		check := cached.(registryCheck)
		if vSameSource(check.src, src) && maps.Equal(check.pins, pins) {
			_, digest, err := e.appSpec(ctx, t)
			if err != nil {
				return false, err
			}
			rec, err := e.DB.Get(ctx, store.Targets, t.ID())
			if err == nil && check.rev == vRev(digest, rec) {
				return true, ctx.Err()
			}
			if err != nil && !errors.Is(err, store.NotFound) {
				return false, err
			}
			e.registryChecks.Remove(t)
		}
	}
	return false, nil
}
func (e *Engine) SyncArtifacts(ctx context.Context, t v.Target, src v.ArtifactSource, pins map[string]string) (added, rejected int, err error) {
	if len(pins) == 0 {
		return 0, 0, nil
	}
	if synced, serr := e.previouslySynced(ctx, t, src, pins); serr != nil || synced {
		return 0, 0, serr
	}
	defer vCatch(&err)
	defer e.lockTarget(t)()
	vDo(ctx.Err())
	app, appDigest := vOK2(e.appSpec(ctx, t))
	vNeed(app.ArtifactSource != nil && vSameSource(*app.ArtifactSource, src), v.Err(409, "SOURCE_CHANGED", "registry configuration changed"))
	rec, state := vOK2(e.target(ctx, t, true))
	vNeed(state.Pending == nil && len(state.AdoptionClaims) == 0, v.Err(409, "COMMAND_PENDING", "wait for command projection"))
	first, prior := len(state.Catalog), state.Feed.Sequence
	ix, reg := e.vPinRegistrar(ctx, t, app, &state, e.now())
	for _, tag := range slices.Sorted(maps.Keys(pins)) {
		var ok bool
		if vTry(func() { ok = reg(tag, src.Repository+"@"+pins[tag], "registry", "") }) != nil {
			rejected++
		} else if ok {
			added++
		}
	}
	if added == 0 {
		if rev := vRev(appDigest, rec); rejected == 0 && rev.ok() && (state.Run == nil || state.Run.EndedAt != nil) {
			cp := src
			cp.Config = maps.Clone(src.Config)
			e.registryChecks.Add(t, registryCheck{rev, cp, maps.Clone(pins)})
		}
		return 0, rejected, nil
	}
	e.vCatalogChanges(ctx, app, appDigest, &state, ix, first)
	vNeed(v.Size(state) <= maxState-(8<<10), v.Err(422, "STATE_LIMIT", "not enough room for artifact pins"))
	vDo(e.checkCapacity(ctx, state))
	vOK(e.updateTarget(ctx, rec, state, prior))
	return added, rejected, nil
}
func (e *Engine) Source(ctx context.Context, t v.Target) (*v.ArtifactSource, error) {
	app, _, err := e.appSpec(ctx, t)
	return app.ArtifactSource, err
}

type artifactRow struct {
	version, image, digest, origin, runID string
	replicas                              int
	registeredAt                          time.Time
}
type artifactListing struct {
	inactive int
	rows     []artifactRow
}

func (e *Engine) Artifacts(ctx context.Context, who string, t v.Target, after string, limit int) (out vM, err error) {
	defer vCatch(&err)
	vDo(workflow.Target(t))
	vOK(e.readAccess(ctx, who, t))
	spec, digest, aerr := e.appSpec(ctx, t)
	vNeed(!errors.Is(aerr, store.NotFound), v.Err(404, "APP_NOT_FOUND", "no application is registered for %s", t))
	vDo(aerr)
	rec, terr := e.DB.Get(ctx, store.Targets, t.ID())
	hasTarget := vNoNF(terr)
	rev := vIf(hasTarget, vRev(digest, rec), vCatRev{})
	var list artifactListing
	hit := false
	if rev.ok() {
		if cached, ok := e.artifactPages.Get(rev); ok {
			if string(rec.Spec) != `{"namespace":"`+t.Namespace+`","app":"`+t.App+`"}` {
				vNeed(vDecSpec[v.Target](rec) == t, errors.New("target identity mismatch"))
			}
			list, hit = cached.(artifactListing), true
		}
	}
	if !hit {
		a := application{spec: spec, digest: digest, state: v.ApplicationState{Mode: "active"}}
		if hasTarget {
			e.vApplyTargetRec(ctx, &a, rec)
		}
		vDo(a.attachCatalog(a.catalog))
		byName := make(map[string]v.Registration, len(a.catalog))
		vEach(a.catalog, func(item v.Registration) { byName[item.Version] = item })
		list = artifactListing{inactive: len(byName), rows: make([]artifactRow, 0, len(a.spec.Versions))}
		for _, art := range a.spec.Versions {
			row := artifactRow{version: art.Version, image: art.Image, replicas: art.Replicas}
			if item, ok := byName[art.Version]; ok {
				list.inactive--
				row.digest, row.origin, row.runID, row.registeredAt = item.ArtifactDigest, item.Origin, item.RunID, item.At
			} else {
				row.digest = vArtifactDigest(art)
			}
			list.rows = append(list.rows, row)
		}
		slices.SortFunc(list.rows, func(l, r artifactRow) int { return strings.Compare(l.version, r.version) })
		if rev.ok() {
			e.artifactPages.Add(rev, list)
		}
	}
	limit = vPageArgs(limit, 30, 0, after == "" || workflow.Version(after), "invalid artifact cursor or page size")
	out = vM{"target": t, "inactivePins": list.inactive, "total": len(list.rows)}
	if e.Registry != nil {
		if status, ok := e.Registry.Status(t); ok {
			out["sync"] = status
		}
	}
	start := sort.Search(len(list.rows), func(i int) bool { return list.rows[i].version > after })
	end := min(start+limit, len(list.rows))
	items, next := make([]vM, 0, end-start), ""
	for _, art := range list.rows[start:end] {
		row := vM{"version": art.version, "image": art.image, "replicas": art.replicas, "artifactDigest": art.digest, "origin": vIf(art.origin != "", art.origin, "declaration")}
		if art.origin != "" {
			row["registeredAt"] = art.registeredAt
			vOpt(row, "runId", art.runID)
		}
		items = append(items, row)
	}
	if end < len(list.rows) {
		next = list.rows[end-1].version
	}
	return vPageOut(out, items, next), nil
}

// Pin ledger, protected references, and catalog trimming.
type pinIndex struct {
	pins    map[string]v.Registration
	configs map[string]string
	pages   map[string]bool
}

func (ix *pinIndex) vAddPins(list []v.Registration) {
	for _, r := range list {
		_, dup := ix.pins[r.Version]
		vNeed(!dup && workflow.Version(r.Version) && workflow.SHA256Digest(r.Digest) && previewPattern.MatchString(r.ArtifactDigest), errors.New("invalid archived artifact identity"))
		vNeed(r.ConfigMap == "" || ix.configs[r.ConfigMap] == "", errors.New("duplicate archived config identity"))
		vSetStr(ix.configs, r.ConfigMap, r.Version)
		ix.pins[r.Version] = r
	}
}
func (e *Engine) pinIndex(ctx context.Context, t v.Target, h v.PinHistory) (ix *pinIndex, err error) {
	defer vCatch(&err)
	ix = &pinIndex{map[string]v.Registration{}, map[string]string{}, map[string]bool{}}
	if h.Head != "" {
		pk := vRecKey{eng: e, name: t.ID(), uid: h.Head}
		prefix, ok := vPinPrefixCache.get(pk, nil, nil)
		if !ok {
			prefix = &pinIndex{map[string]v.Registration{}, map[string]string{}, map[string]bool{}}
			for key := h.Head; key != ""; {
				vNeed(!prefix.pages[key] && len(prefix.pins)+pageEntries <= h.Count, errors.New("inconsistent pin ledger"))
				prefix.pages[key] = true
				var pg v.Archive
				if cached, hit := e.pinBlocks.Get(key); hit {
					pg = cached.(v.Archive)
				} else {
					pg = vOK(e.page(ctx, t, "pins", key))
					e.pinBlocks.Add(key, pg)
				}
				vNeed(pg.Target == t && len(pg.Pins) == pageEntries, errors.New("inconsistent pin page"))
				prefix.vAddPins(pg.Pins)
				key = pg.Previous
			}
			vPinPrefixCache.put(pk, nil, nil, prefix)
		}
		ix.pins, ix.configs, ix.pages = maps.Clone(prefix.pins), maps.Clone(prefix.configs), maps.Clone(prefix.pages)
	}
	ix.vAddPins(h.Tail)
	vNeed(len(ix.pins) == h.Count, errors.New("incomplete pin ledger"))
	return ix, nil
}
func (ix *pinIndex) vValidate(app v.Application) {
	for _, a := range app.Versions {
		x, ok := ix.pins[a.Version]
		vNeed(!ok || x.ArtifactDigest == vArtifactDigest(a), v.Err(409, "ARTIFACT_CONFLICT", "version %s differs from its archived pin", a.Version))
		vNeed(ix.configs[a.ConfigMap] == "" || ix.configs[a.ConfigMap] == a.Version, v.Err(409, "ARTIFACT_CONFLICT", "configuration belongs to archived version %s", ix.configs[a.ConfigMap]))
	}
}

type vRefSet struct{ versions, configs, runs map[string]bool }

func (e *Engine) vRefs(ctx context.Context, t v.Target, s *v.TargetState) vRefSet {
	p, seen := vRefSet{map[string]bool{}, map[string]bool{}, map[string]bool{}}, map[string]bool{"": true}
	addVer := func(x *v.VersionRef) {
		if x != nil {
			p.versions[x.Version] = true
			vMark(p.runs, x.RunID)
			vMark(p.configs, x.ConfigMap)
		}
	}
	addRun := func(r *v.Run) {
		if r != nil {
			p.runs[r.ID] = true
			if r.Release != nil {
				addVer(&r.Release.Candidate)
				addVer(r.Release.Stable)
			}
			if r.Restore != nil {
				vMark(p.runs, r.Restore.SourceRunID)
			}
		}
	}
	load := func(id string) {
		if !seen[id] {
			seen[id] = true
			if s.Run != nil && s.Run.ID == id {
				addRun(s.Run)
			} else {
				addRun(vOK(e.archivedRun(ctx, t, id)))
			}
		}
	}
	if a := s.Approval; a != nil && (a.Status == "Pending" || a.Status == "Approved") && e.now().Before(a.Deadline) {
		p.runs[a.ID] = true
		vMark(p.versions, a.ReleaseVersion)
	}
	if r := s.Run; r != nil {
		p.runs[r.ID] = true
		if !r.Finished() || r.Control.Mode == v.Draining || len(r.Blockers()) != 0 {
			addRun(r)
		}
	}
	if s.Pending != nil {
		addRun(s.Pending.CatalogRun)
	}
	if a := s.Application; a != nil {
		vMark(p.runs, a.LastRelease)
		load(a.RecoveryRun)
		for _, x := range [2]*v.VersionRef{a.Stable, a.Previous} {
			if x != nil {
				addVer(x)
				load(x.RunID)
			}
		}
	}
	return p
}
func (e *Engine) vTrimReferenced(ctx context.Context, app v.Application, state *v.TargetState, ix *pinIndex, protected vRefSet) bool {
	p := workflow.EffectiveRetention(app.Retention)
	var tmpl workflow.ArtifactTemplate
	if app.ArtifactSource != nil {
		tmpl = vOK(workflow.Template(app.ArtifactSource))
	}
	budget := p.KeepVersions
	vEach(state.Catalog, func(item v.Registration) { budget -= vIf(protected.versions[item.Version], 1, 0) })
	budget, now, keep := max(1, budget), e.now(), make([]v.Registration, 0, min(len(state.Catalog), p.KeepVersions+8))
	for i := len(state.Catalog) - 1; i >= 0; i-- {
		item := state.Catalog[i]
		if protected.versions[item.Version] {
			keep = append(keep, item)
			continue
		}
		if (p.VersionDays == 0 || item.At.AddDate(0, 0, p.VersionDays).After(now)) && budget > 0 {
			if a, eerr := tmpl.Expand(item.Version, item.Digest); eerr == nil && vArtifactDigest(a) == item.ArtifactDigest {
				keep, budget = append(keep, item), budget-1
				continue
			}
		}
		if old, ok := ix.pins[item.Version]; ok {
			vNeed(old.ArtifactDigest == item.ArtifactDigest && old.Digest == item.Digest, errors.New("archived version mismatch"))
		} else {
			h := &state.PinHistory
			ix.pins[item.Version], h.Tail, h.Count = item, append(h.Tail, item), h.Count+1
			if len(h.Tail) == pageEntries {
				head := e.vSeal(ctx, "", v.Archive{Kind: "pins", Target: app.Target, Pins: h.Tail, Previous: h.Head}).Name
				ix.pages[head], h.Head, h.Tail = true, head, nil
			}
		}
	}
	vNeed(len(keep) <= workflow.MaxVersions, v.Err(409, "CATALOG_FULL", "all slots needed by protected versions"))
	slices.Reverse(keep)
	warning := len(keep)*100 >= p.KeepVersions*p.WarnPercent || len(app.Versions)*100 >= workflow.MaxVersions*p.WarnPercent
	changed := len(keep) != len(state.Catalog) || state.CapacityWarning != warning
	state.Catalog = keep
	if warning && !state.CapacityWarning {
		vDo(e.emit(ctx, app.Target, &state.Feed, v.DeliveryEvent{Type: "application.capacity_warning", Status: "ArtifactCatalog"}))
	}
	state.CapacityWarning = warning
	return changed
}
func (e *Engine) vCatalogChanges(ctx context.Context, app v.Application, digest string, s *v.TargetState, ix *pinIndex, first int) {
	vEach(s.Catalog[first:], func(x v.Registration) {
		vDo(e.emit(ctx, app.Target, &s.Feed, v.DeliveryEvent{Type: "artifact.registered", At: x.At, RunID: x.RunID, Version: x.Version, Digest: x.Digest, Status: x.Origin}))
	})
	protected := e.vRefs(ctx, app.Target, s)
	var pending []string
	e.cMu(func() { pending = slices.Collect(maps.Keys(e.pending)) })
	for _, name := range pending {
		if row, gerr := e.DB.Get(ctx, store.Requests, name); vNoNF(gerr) {
			if req := vDecSpec[v.Request](row); req.Target == app.Target {
				protected.runs[req.RunID] = true
				vMark(protected.versions, vIf(req.Command.Kind != "register", req.Command.Input.ReleaseVersion, ""))
			}
		}
	}
	e.vTrimReferenced(ctx, app, s, ix, protected)
	a := application{spec: app, digest: digest}
	vDo(a.attachCatalog(s.Catalog))
}

// Retention inventory, compaction sweep, and binding retirement.
var errRescan = errors.New("target changed during retention scan")

type retirementDriver interface {
	ConfigUsers(context.Context, v.Target) (map[string]bool, error)
	RetireBinding(context.Context, v.Binding, v.BindingState) (bool, error)
}
type historyItem struct {
	row            store.Record
	ended          time.Time
	held, incident bool
	resources      []v.Resource
}
type bindingItem struct {
	row   store.Record
	spec  v.Binding
	state v.BindingState
}
type targetInventory struct {
	snapshot        store.Record
	runs, summaries map[string]historyItem
	pages           []store.Record
	notices         map[string]store.Record
	bindings        []bindingItem
	requests        map[string]bool
	parents         map[string]string
	pending         bool
}
type configConsumers map[string]v.Target

func (c configConsumers) reserve(t v.Target, name string) {
	if name != "" {
		key := t.Namespace + "/" + name
		old, ok := c[key]
		c[key] = vIf(ok && old != t, v.Target{}, t)
	}
}
func vMeta(row store.Record) store.Record { row.Spec, row.Status = nil, nil; return row }
func summaryName(id string) string        { return "history-" + id }
func sameRecord(a, b store.Record) bool {
	return a.UID == b.UID && a.Version == b.Version && a.Name == b.Name
}

type vRetRun struct {
	v.RunRef
	EndedAt *time.Time       `json:"endedAt"`
	Control v.Control        `json:"control"`
	Release *v.ReleaseRecord `json:"release"`
	Restore *v.Restore       `json:"rollback"`
	Plan    v.Plan           `json:"plan"`
	Steps   []struct {
		State  string    `json:"state"`
		Change *v.Change `json:"change"`
	} `json:"steps"`
}

func vRunRes(rel *v.ReleaseRecord, plan v.Plan, n int, chAt func(int) *v.Change) []v.Resource {
	used := map[v.Resource]bool{}
	cfg := func(name string) {
		if name != "" {
			used[v.Resource{Kind: "ConfigMap", Name: name}] = true
		}
	}
	if rel != nil {
		cfg(rel.Candidate.ConfigMap)
		if rel.Stable != nil {
			cfg(rel.Stable.ConfigMap)
		}
	}
	for _, s := range plan.Steps {
		cfg(s.Action.ConfigMap)
		if res := s.Action.Resource(); res.Kind != "" {
			used[res] = true
		}
	}
	for i := range n {
		if ch := chAt(i); ch != nil {
			used[ch.Resource] = true
			for _, fields := range [2]v.Patch{ch.Before, ch.After} {
				sources, _ := fields["envFrom"].([]any)
				for _, entry := range sources {
					src, _ := entry.(vM)
					ref, _ := src["configMapRef"].(vM)
					name, _ := ref["name"].(string)
					cfg(name)
				}
			}
		}
	}
	return slices.Collect(maps.Keys(used))
}
func vRunResources(r *v.Run) []v.Resource {
	return vRunRes(r.Release, r.Plan, len(r.Steps), func(i int) *v.Change { return r.Steps[i].Change })
}
func (e *Engine) maintenanceLoop(ctx context.Context) {
	interval, timer := vIf(e.MaintenanceInterval > 0, e.MaintenanceInterval, time.Hour), time.NewTimer(0)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
			if err := e.Compact(ctx); err != nil && ctx.Err() == nil {
				slog.Warn("history maintenance deferred", "error", safe(err))
			}
			timer.Reset(interval)
		}
	}
}
func (e *Engine) Compact(ctx context.Context) (result error) {
	started := time.Now()
	defer func() { e.Telemetry.Sweep(ctx, started, result == nil) }()
	targets, revisions, owners, configUsers := map[v.Target]*targetInventory{}, map[string][]store.Record{}, map[string]bool{}, configConsumers{}
	targetOf := func(t v.Target) *targetInventory {
		if targets[t] == nil {
			targets[t] = &targetInventory{runs: map[string]historyItem{}, summaries: map[string]historyItem{}, requests: map[string]bool{}, notices: map[string]store.Record{}, parents: map[string]string{}}
		}
		return targets[t]
	}
	reserveRes := func(t v.Target, res []v.Resource) {
		vEach(res, func(r v.Resource) {
			if r.Kind == "ConfigMap" {
				configUsers.reserve(t, r.Name)
			}
		})
	}
	for _, kind := range []string{store.Applications, store.Revisions, store.Archives, store.Targets, store.Requests, store.Runs, store.Notices, store.Bindings} {
		if err := e.vWalk(ctx, kind, func(row store.Record) {
			bad := fmt.Errorf("cannot validate %s %s for retention", kind, row.Name)
			switch kind {
			case store.Applications:
				app := vDecSpecOK[v.Application](row, bad)
				vNeed(applicationName(app.Target) == row.Name, bad)
				vEach(app.Versions, func(item v.Artifact) { configUsers.reserve(app.Target, item.ConfigMap) })
			case store.Revisions:
				rev := vDecSpecOK[v.Revision](row, bad)
				vNeed(v.RevisionName(rev.RunID, rev.Number, v.Digest(rev)) == row.Name, bad)
				revisions[rev.RunID] = append(revisions[rev.RunID], vMeta(row))
			case store.Archives:
				a := vDecSpecOK[v.Archive](row, bad)
				x := targetOf(a.Target)
				if a.Kind == "pins" || a.Kind == "events" || a.Kind == "dead" {
					vNeed(pageName(a) == row.Name, bad)
					x.pages = append(x.pages, vMeta(row))
					return
				}
				vNeed(a.Kind == "run" && a.Run != nil && summaryName(a.Run.ID) == row.Name && !a.Run.Ended.IsZero() && previewPattern.MatchString(a.Run.Digest), bad)
				if a.Run.Release != nil {
					x.parents[a.Run.ID] = a.Run.Release.Parent
				}
				x.summaries[a.Run.ID] = historyItem{row: vMeta(row), ended: a.Run.Ended}
			case store.Targets:
				if row.Name == watermark {
					return
				}
				t, s := vDecOK[v.Target, v.TargetState](row, bad)
				vNeed(t.ID() == row.Name, bad)
				if s.Run != nil {
					owners[s.Run.ID] = true
					reserveRes(t, vRunResources(s.Run))
				}
				if s.Application != nil {
					for _, ref := range [2]*v.VersionRef{s.Application.Stable, s.Application.Previous} {
						if ref != nil {
							configUsers.reserve(t, ref.ConfigMap)
						}
					}
				}
				vEach(s.Catalog, func(pin v.Registration) { configUsers.reserve(t, pin.ConfigMap) })
				targetOf(t).snapshot = vMeta(row)
			case store.Requests:
				req, status := vDecOK[v.Request, v.RequestState](row, bad)
				if status.State == "Rejected" {
					return
				}
				x := targetOf(req.Target)
				x.requests[req.RunID], owners[req.RunID] = true, true
				if status.State != "Applied" {
					x.pending = true
					if a := req.Command.Input.Action; a != nil {
						configUsers.reserve(req.Target, a.ConfigMap)
						if res := a.Resource(); res.Kind == "ConfigMap" {
							configUsers.reserve(req.Target, res.Name)
						}
						vMark(x.requests, a.SourceRunID)
					}
				}
			case store.Runs:
				ref, run := vDecOK[v.RunRef, vRetRun](row, bad)
				vNeed(ref.ID == row.Name && (run.ID == "" || run.RunRef == ref), bad)
				owners[ref.ID] = true
				x, item, blocked := targetOf(ref.Target), historyItem{row: vMeta(row), held: true}, false
				for k := range run.Steps {
					blocked = blocked || run.Steps[k].State == v.Started || run.Steps[k].State == v.Unknown
				}
				if run.EndedAt != nil {
					item.ended, item.held = *run.EndedAt, run.Control.Mode == v.Draining || blocked || run.Restore != nil && run.Restore.State == v.Running
				}
				if rel := run.Release; rel != nil {
					x.parents[ref.ID], item.incident = rel.Parent, rel.Incident != nil && rel.Candidate.RunID == ref.ID
				}
				if item.held && run.Restore != nil {
					x.requests[run.Restore.SourceRunID] = true
				}
				item.resources = vRunRes(run.Release, run.Plan, len(run.Steps), func(k int) *v.Change { return run.Steps[k].Change })
				reserveRes(ref.Target, item.resources)
				x.runs[ref.ID] = item
			case store.Notices:
				n, s := vDecOK[notification.Notice, notification.Status](row, bad)
				vNeed(n.RunID == row.Name, bad)
				if s.Phase == "Delivered" && s.Event.Delivered != nil {
					targetOf(n.Target).notices[n.RunID] = vMeta(row)
				} else {
					targetOf(n.Target).requests[n.RunID] = true
				}
			case store.Bindings:
				spec, st := vDecOK[v.Binding, v.BindingState](row, bad)
				vNeed(spec.Resource.BindingName(spec.Target.Namespace) == row.Name, bad)
				targetOf(spec.Target).bindings = append(targetOf(spec.Target).bindings, bindingItem{row, spec, st})
			}
		}); err != nil {
			return err
		}
	}
	var first error
	for t, inv := range targets {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if inv.snapshot.Name != "" && !inv.pending {
			if err := e.vCompactTarget(ctx, t, inv, revisions, configUsers); err != nil && !errors.Is(err, errRescan) {
				slog.Warn("target maintenance deferred", "target", t, "error", safe(err))
				first = vIf(first == nil, err, first)
			}
		}
	}
	for id, rows := range revisions {
		if !owners[id] {
			err := vTry(func() {
				e.globalMu.Lock()
				defer e.globalMu.Unlock()
				var hasPending bool
				e.cMu(func() { hasPending = len(e.pending) > 0 })
				if !hasPending {
					vDo(e.stillLeader(ctx))
					if _, gerr := e.DB.Get(ctx, store.Runs, id); errors.Is(gerr, store.NotFound) {
						vEach(rows, func(row store.Record) { e.vRm(ctx, store.Revisions, row) })
					} else {
						vDo(gerr)
					}
				}
			})
			first = vIf(first == nil, err, first)
		}
	}
	return first
}
func (e *Engine) stillLeader(ctx context.Context) error {
	if ctx.Err() != nil || e.CheckLeader == nil {
		return ctx.Err()
	}
	return e.CheckLeader(ctx)
}
func (e *Engine) vRm(ctx context.Context, kind string, row store.Record) {
	if vNoNF(e.DB.Delete(ctx, kind, row)) {
		e.Telemetry.Removed(ctx, kind)
	}
}
func (e *Engine) maintenanceApp(ctx context.Context, t v.Target) (v.Application, string, error) {
	a, digest, err := e.appSpec(ctx, t)
	if errors.Is(err, store.NotFound) {
		return v.Application{Target: t}, "", nil
	}
	return a, digest, err
}
func (e *Engine) vCompactTarget(ctx context.Context, t v.Target, x *targetInventory, revisions map[string][]store.Record, configUsers configConsumers) (err error) {
	defer vCatch(&err)
	snapshot := x.snapshot
	rec, state := vOK2(e.target(ctx, t, false))
	vNeed(sameRecord(rec, snapshot) && state.Pending == nil && len(state.AdoptionClaims) == 0, errRescan)
	app, digest := vOK2(e.maintenanceApp(ctx, t))
	vNeed(digest != "" || state.Application == nil && len(state.Catalog) == 0, errRescan)
	pol, protected, used := workflow.EffectiveRetention(app.Retention), e.vRefs(ctx, t, &state), map[v.Resource]bool{}
	maps.Copy(protected.runs, x.requests)
	ix := vOK(e.pinIndex(ctx, t, state.PinHistory))
	ix.vValidate(app)
	mutate := func(fn func()) {
		defer e.lockTarget(t)()
		vDo(e.stillLeader(ctx))
		vNeed(sameRecord(vOK(e.DB.Get(ctx, store.Targets, snapshot.Name)), snapshot), errRescan)
		_, dig := vOK2(e.maintenanceApp(ctx, app.Target))
		vNeed(dig == digest, errRescan)
		var pending []string
		e.cMu(func() { pending = slices.Collect(maps.Keys(e.pending)) })
		for _, name := range pending {
			row, gerr := e.DB.Get(ctx, store.Requests, name)
			vNeed(gerr == nil && vDecSpecOK[v.Request](row, errRescan).Target != app.Target, errRescan)
		}
		fn()
	}
	rm := func(kind string, row store.Record) { mutate(func() { e.vRm(ctx, kind, row) }) }
	now, expire := e.now(), map[string]bool{}
	for id, h := range x.summaries {
		if _, live := x.runs[id]; !live && !protected.runs[id] && !h.ended.AddDate(0, 0, pol.ArchiveDays).After(now) {
			expire[id] = true
		}
	}
	floor := state.HistoryFloor
	if state.Application != nil && len(expire) > 0 {
		seen := map[string]bool{}
		for id := state.Application.LastRelease; id != "" && id != floor; {
			if expire[id] {
				floor = id
				break
			}
			parent, ok := x.parents[id]
			vNeed(ok && !seen[id], errors.New("incomplete or cyclic release history"))
			seen[id], id = true, parent
		}
	}
	// BUG-22 (STAB-06): evict dead-letter pages older than ArchiveDays when no replay is active.
	var drop [laneCount][2]int64
	deadEvicted := false
	for lane := range laneCount {
		q := lane.state(&state.Feed)
		if q.Replay != nil && !q.Replay.Done {
			continue
		}
		for i := range q.Pages {
			items := e.vDeadPage(ctx, t, q, i)
			if slices.ContainsFunc(items, func(d v.DeadLetter) bool { return d.FailedAt.AddDate(0, 0, pol.ArchiveDays).After(now) }) {
				break
			}
			drop[lane][0], drop[lane][1], deadEvicted = drop[lane][0]+1, drop[lane][1]+int64(len(items)), true
		}
	}
	staticWarn := len(app.Versions)*100 >= workflow.MaxVersions*pol.WarnPercent
	if digest != "" && (len(state.Catalog) > 0 || state.CapacityWarning != staticWarn) || floor != state.HistoryFloor || deadEvicted {
		mutate(func() {
			prior, changed := state.Feed.Sequence, false
			if digest != "" {
				changed = e.vTrimReferenced(ctx, app, &state, ix, protected)
			}
			for lane := range laneCount {
				if drop[lane][0] > 0 {
					q := lane.state(&state.Feed)
					q.Pages, q.DeadCount, changed = q.Pages[drop[lane][0]:], q.DeadCount-drop[lane][1], true
				}
			}
			if changed || floor != state.HistoryFloor {
				state.HistoryFloor = floor
				snapshot = vOK(e.updateTarget(ctx, rec, state, prior))
			}
		})
	}
	vEach(state.Feed.Pages, func(k v.EventPage) { ix.pages[k.Name] = true })
	for lane := range laneCount {
		vEach(lane.state(&state.Feed).Pages, func(k v.DeadPage) { ix.pages[k.Name] = true })
	}
	vEach(x.pages, func(pg store.Record) {
		if !ix.pages[pg.Name] {
			rm(store.Archives, pg)
		}
	})
	ids := slices.SortedFunc(maps.Keys(x.runs), func(a, b string) int {
		if cmp := x.runs[b].ended.Compare(x.runs[a].ended); cmp != 0 {
			return cmp
		}
		return strings.Compare(b, a)
	})
	for i, id := range ids {
		item := x.runs[id]
		if i < pol.KeepRuns || protected.runs[id] || item.held || item.ended.IsZero() || item.ended.AddDate(0, 0, pol.HistoryDays).After(now) || item.incident && x.notices[id].Name == "" {
			vEach(item.resources, func(res v.Resource) { used[res] = true })
			continue
		}
		row := vOK(e.DB.Get(ctx, store.Runs, id))
		vNeed(sameRecord(row, item.row), errRescan)
		var r v.Run
		vDo(row.Decode(nil, &r))
		vNeed(r.Finished() && r.ID == id && r.Target == app.Target && len(r.Blockers()) == 0 && r.Control.Mode != v.Draining, errRescan)
		sum := v.RunSummary{ID: r.ID, ExternalTaskID: r.ExternalTaskID, Subject: r.Subject, Kind: "workflow", State: r.State, Created: r.Created, Ended: *r.EndedAt, Digest: v.Digest(&r), Revision: r.Revision, Revisions: r.Revisions}
		if r.Revision == 0 && len(r.History) > 0 {
			sum.Kind = r.History[len(r.History)-1].Event
		}
		if r.Release != nil {
			rel := *r.Release
			rel.Protection = nil
			sum.Kind, sum.Release = "release", &rel
		}
		if r.Restore != nil {
			sum.Kind, sum.Restore = "rollback", vSlimRestore(r.Restore)
		}
		sum.Kind = vIf(r.Repair != nil, "repair", sum.Kind)
		vEach(vRunResources(&r), func(res v.Resource) { vAddIf(&sum.Configs, res.Kind == "ConfigMap", res.Name) })
		slices.Sort(sum.Configs)
		archived := e.vSeal(ctx, summaryName(id), v.Archive{Kind: "run", Target: r.Target, Run: &sum})
		mutate(func() {
			vNeed(sameRecord(vOK(e.DB.Get(ctx, store.Archives, archived.Name)), archived), errRescan)
			e.vRm(ctx, store.Runs, row)
		})
		e.runTargets.Remove(id)
		vEach(revisions[id], func(rev store.Record) { rm(store.Revisions, rev) })
		delete(x.runs, id)
	}
	for id, row := range x.notices {
		if _, ok := x.runs[id]; !ok && !protected.runs[id] {
			rm(store.Notices, row)
		}
	}
	for id := range expire {
		rm(store.Archives, x.summaries[id].row)
	}
	driver, ok := e.Driver.(retirementDriver)
	if !ok || state.Run != nil && (!state.Run.Finished() || len(state.Run.Blockers()) > 0 || state.Run.Control.Mode == v.Draining) || state.Application != nil && state.Application.RecoveryRun != "" {
		return nil
	}
	vEach(app.Slots, func(slot v.Slot) { used[v.Resource{Kind: "Deployment", Name: slot.Deployment}] = true })
	used[v.Resource{Kind: "Service", Name: app.Service}], used[v.Resource{Kind: "Service", Name: app.PreviewService}] = true, true
	if app.Route != nil {
		used[v.Resource{Kind: "HTTPRoute", Name: app.Route.Name}] = true
	}
	vEach(app.Versions, func(a v.Artifact) { protected.configs[a.ConfigMap] = true })
	vEach(state.Catalog, func(a v.Registration) { protected.configs[a.ConfigMap] = true })
	if state.Run != nil {
		vEach(vRunResources(state.Run), func(res v.Resource) { used[res] = true })
	}
	var users map[string]bool
	for _, b := range x.bindings {
		bs, res := b.state, b.spec.Resource
		if bs.Original != nil {
			continue
		}
		u, hasOwner := configUsers[app.Target.Namespace+"/"+res.Name]
		prot := used[res] || res.Kind == "ConfigMap" && (protected.configs[res.Name] || hasOwner && u != app.Target)
		switch {
		case bs.RetiredUID != "" && bs.UID == "":
			if prot {
				continue
			}
		case res.Kind == "ConfigMap" && bs.Config != nil && bs.UID != "" && bs.RetiredUID == "":
			p := bs.Config
			prot = prot || !pol.CleanConfigs || p.Created.IsZero() || p.Created.AddDate(0, 0, pol.HistoryDays).After(now) || protected.runs[p.RunID]
			if !prot && users == nil {
				users = vOK(driver.ConfigUsers(ctx, app.Target))
			}
			if prot = prot || users[res.Name]; prot || p.CleanupAfter.IsZero() || p.CleanupAfter.After(now) {
				if prot != p.CleanupAfter.IsZero() {
					p.CleanupAfter = vIf(prot, time.Time{}, now.Add(time.Hour))
					mutate(func() { vOK(e.DB.Update(ctx, store.Bindings, b.row, bs)) })
				}
				continue
			}
		default:
			continue
		}
		mutate(func() {
			vNeed(sameRecord(b.row, vOK(e.DB.Get(ctx, store.Bindings, b.row.Name))), errRescan)
			if vOK(driver.RetireBinding(ctx, b.spec, bs)) {
				e.vRm(ctx, store.Bindings, b.row)
			}
		})
	}
	return nil
}

// Retention views and request GC.
func (e *Engine) retainedState(ctx context.Context, who string, t v.Target) (s v.TargetState, err error) {
	defer vCatch(&err)
	_, s = e.vTargetRead(ctx, who, t)
	return s, nil
}
func (e *Engine) RetentionStatus(ctx context.Context, who string, t v.Target) (out vM, err error) {
	defer vCatch(&err)
	_, s := e.vTargetRead(ctx, who, t)
	app, _ := vOK2(e.maintenanceApp(ctx, t))
	p, refs := workflow.EffectiveRetention(app.Retention), e.vRefs(ctx, t, &s)
	occ, size, runs, summaries := len(s.Catalog), v.Size(s), 0, 0
	warning := occ*100 >= p.KeepVersions*p.WarnPercent || len(app.Versions)*100 >= workflow.MaxVersions*p.WarnPercent || size*100 >= maxState*p.WarnPercent
	vDo(e.vWalk(ctx, store.Runs, func(row store.Record) { runs += vIf(vDecSpec[v.RunRef](row).Target == t, 1, 0) }))
	vDo(e.vWalk(ctx, store.Archives, func(row store.Record) {
		if strings.HasPrefix(row.Name, "history-") {
			a := vDecSpec[v.Archive](row)
			summaries += vIf(a.Target == t && a.Run != nil, 1, 0)
		}
	}))
	return vM{
		"target": t, "policy": p, "warning": warning, "stateBytes": size, "stateLimit": maxState,
		"versions": vM{"declared": len(app.Versions), "registered": occ, "archivedIdentities": s.PinHistory.Count, "protected": slices.Sorted(maps.Keys(refs.versions)), "remaining": max(0, p.KeepVersions-occ), "limit": workflow.MaxVersions},
		"events":   vM{"floor": s.Feed.Floor, "latestSequence": s.Feed.Sequence, "retained": s.Feed.Sequence - s.Feed.Floor, "subscriptions": len(s.Feed.Subscriptions), "webhookPending": s.Feed.Webhook.Pending + s.Feed.Incidents.Pending, "deadLetters": s.Feed.Webhook.DeadCount + s.Feed.Incidents.DeadCount, "incidentDelivery": s.Feed.Incidents.Delivery, "delivery": s.Feed.Webhook.Delivery},
		"history":  vM{"runs": runs, "archived": summaries, "truncated": s.HistoryFloor != ""},
	}, nil
}
func (e *Engine) Archives(ctx context.Context, who string, t v.Target, category, after string, limit int) (out vM, err error) {
	defer vCatch(&err)
	_, s := e.vTargetRead(ctx, who, t)
	limit = vPageArgs(limit, 30, 0, (category == "runs" || category == "pins") && (after == "" || category == "runs" && workflow.Name(after) || category == "pins" && workflow.Version(after)), "expected a runs or pins category with a valid cursor and page size")
	out = vM{"target": t, "category": category}
	if category == "pins" {
		ix := vOK(e.pinIndex(ctx, t, s.PinHistory))
		vEach(s.Catalog, func(r v.Registration) { delete(ix.pins, r.Version) })
		items, next := make([]v.Registration, 0, limit), ""
		for _, key := range slices.Sorted(maps.Keys(ix.pins)) {
			if key <= after {
				continue
			}
			if len(items) == limit {
				next = items[len(items)-1].Version
				break
			}
			items = append(items, ix.pins[key])
		}
		return vPageOut(out, items, next), nil
	}
	items, next := vWalkPage(e, ctx, store.Archives, after, limit, func(x v.RunSummary) string { return x.ID }, func(row store.Record, p *orderedPage[v.RunSummary]) {
		if !strings.HasPrefix(row.Name, "history-") || row.Name <= summaryName(after) {
			return
		}
		if a := vDecSpec[v.Archive](row); a.Target == t {
			vNeed(a.Kind == "run" && a.Run != nil && summaryName(a.Run.ID) == row.Name, errors.New("invalid run archive"))
			p.add(*a.Run)
		}
	})
	return vPageOut(out, items, next), nil
}
func (e *Engine) archivedRelease(ctx context.Context, t v.Target, id string) (rv *releaseView, err error) {
	defer vCatch(&err)
	a := vDecSpec[v.Archive](vOK(e.DB.Get(ctx, store.Archives, summaryName(id))))
	r := a.Run
	vNeed(a.Kind == "run" && a.Target == t && r != nil && r.ID == id && r.Release != nil && !r.Ended.IsZero(), store.NotFound)
	return &releaseView{ExternalTaskID: r.ExternalTaskID, RunRef: v.RunRef{ID: id, Subject: r.Subject, Target: t}, Created: r.Created, EndedAt: &r.Ended, State: r.State, Release: r.Release, Restore: r.Restore}, nil
}

const maxIDSkew = 5 * time.Minute

var keyPattern = regexp.MustCompile(`^[0-9]{8}T[0-9]{6}Z-[A-Za-z0-9][a-zA-Z0-9._-]{0,95}$`)

func (e *Engine) tagAt(ts time.Time) string {
	return vIf(e.RestoreFloor.IsZero() || ts.After(e.RestoreFloor.Add(maxIDSkew)), "", "dr"+v.Hash(e.RestoreFloor.UTC().Format(time.RFC3339Nano))[:24]+"-")
}
func (e *Engine) RequestIDTag() string {
	return vIf(e.RestoreFloor.IsZero(), "", e.tagAt(e.now().Truncate(time.Second)))
}
func vReqTime(id string, now time.Time) time.Time {
	vNeed(id != "", v.Err(400, "REQUEST_ID_REQUIRED", "Idempotency-Key is required"))
	vNeed(keyPattern.MatchString(id), v.Err(400, "REQUEST_ID_INVALID", "expected UTC timestamp and unique suffix, e.g. 20261226T073000Z-orders-01"))
	ts, err := time.Parse(v.TimeLayout, id[:len(v.TimeLayout)])
	vNeed(err == nil && !ts.After(now.Add(maxIDSkew)), v.Err(400, "REQUEST_ID_INVALID", "invalid timestamp or more than five minutes in the future"))
	return ts
}
func (e *Engine) cutoff(ctx context.Context) (t time.Time, err error) {
	defer vCatch(&err)
	if rec, gerr := e.DB.Get(ctx, store.Targets, watermark); vNoNF(gerr) {
		var s v.TargetState
		vDo(rec.Decode(nil, &s))
		if s.Cutoff != nil {
			t = *s.Cutoff
		}
	}
	return t, nil
}
func (e *Engine) validNewID(ctx context.Context, id string, now time.Time) (expires time.Time, err error) {
	defer vCatch(&err)
	ts, cut := vReqTime(id, now), vOK(e.cutoff(ctx))
	expires = ts.Add(e.Retention)
	vNeed(expires.After(now) && ts.After(cut) && strings.HasPrefix(id[len(v.TimeLayout)+1:], e.tagAt(ts)), v.Err(410, "REQUEST_ID_EXPIRED", "request ID expired, inspect existing runs and do not issue a replacement automatically"))
	return expires, nil
}
func (e *Engine) Collect(ctx context.Context) (err error) {
	defer vCatch(&err)
	now := e.now()
	var cutoff time.Time
	func() {
		defer e.lockTargetID(watermark)()
		cutoff = vIf(e.RestoreFloor.After(now.Add(-e.Retention)), e.RestoreFloor, now.Add(-e.Retention))
		mark := vOK(store.Ensure(ctx, e.DB, store.Targets, watermark, v.Target{Namespace: "agentcd", App: "retention"}))
		var cur v.TargetState
		vDo(mark.Decode(nil, &cur))
		adv := !e.RestoreFloor.IsZero() && (cur.RestoredAt == nil || cur.RestoredAt.Before(e.RestoreFloor))
		if cur.Cutoff != nil && !cur.Cutoff.Before(cutoff) {
			cutoff = *cur.Cutoff
			if !adv {
				return
			}
		}
		if adv {
			at := e.RestoreFloor
			cur.RestoredAt = &at
		}
		cur.Cutoff = &cutoff
		vOK(e.DB.Update(ctx, store.Targets, mark, cur))
	}()
	return e.vWalk(ctx, store.Requests, func(row store.Record) {
		req, status := vDec[v.Request, v.RequestState](row)
		if (status.State != "Applied" && status.State != "Rejected") || req.Expires.After(now) || vReqTime(req.ID, req.Received).After(cutoff) {
			return
		}
		func() {
			defer e.lockTarget(req.Target)()
			// BUG-20 (STAB-05): treat a deleted/absent target as idle instead of aborting Collect.
			_, state, terr := e.target(ctx, req.Target, false)
			vNoNF(terr)
			r := state.Run
			if state.Pending != nil && state.Pending.Name == row.Name || r != nil && r.ID == req.RunID && (!r.Finished() || len(r.Blockers()) != 0 || r.Control.Mode == v.Draining) {
				return
			}
			vNoNF(e.DB.Delete(ctx, store.Requests, row))
		}()
	})
}
