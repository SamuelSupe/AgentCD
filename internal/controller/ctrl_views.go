package controller

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/contract"
	"agentcd/internal/executor"
	"agentcd/internal/policy"
	"agentcd/internal/store"
	"agentcd/internal/workflow"
)

type vM = map[string]any

// Package-internal error unwind (stdlib encoding/json idiom); never escapes a defer vCatch boundary.
type vStop struct{ err error }

func vCatch(err *error) {
	if r := recover(); r != nil {
		if s, ok := r.(vStop); ok {
			*err = s.err
			return
		}
		panic(r)
	}
}
func vTry(fn func()) (err error)                { defer vCatch(&err); fn(); return nil }
func vOK[T any](val T, err error) T             { vDo(err); return val }
func vOK2[A, B any](a A, b B, err error) (A, B) { vDo(err); return a, b }
func vDo(err error)                             { vNeed(err == nil, err) }
func vNeed(ok bool, err error) {
	if !ok {
		panic(vStop{err})
	}
}
func vNoNF(err error) bool {
	vNeed(err == nil || errors.Is(err, store.NotFound), err)
	return err == nil
}
func vIf[T any](cond bool, a, b T) T {
	if cond {
		return a
	}
	return b
}
func vPut(m vM, ok bool, k string, val any) {
	if ok {
		m[k] = val
	}
}
func vSetStr[V any](m map[string]V, k string, val V) {
	if k != "" {
		m[k] = val
	}
}
func vMark(m map[string]bool, ks ...string) {
	for _, k := range ks {
		vSetStr(m, k, true)
	}
}
func vAddIf[T any](s *[]T, ok bool, x T) {
	if ok {
		*s = append(*s, x)
	}
}
func vEach[T any](s []T, fn func(T)) {
	for _, x := range s {
		fn(x)
	}
}
func vOpt(m vM, kv ...any) {
	for i := 0; i < len(kv); i += 2 {
		if val := kv[i+1]; val != nil {
			if s, ok := val.(string); ok {
				vPut(m, s != "", kv[i].(string), s)
			} else if rv := reflect.ValueOf(val); !((rv.Kind() == reflect.Pointer || rv.Kind() == reflect.Map) && rv.IsNil() || rv.Kind() == reflect.Slice && rv.Len() == 0) {
				m[kv[i].(string)] = val
			}
		}
	}
}
func vArg(base vM, kv ...any) vM {
	m := maps.Clone(base)
	for i := 0; i < len(kv); i += 2 {
		m[kv[i].(string)] = kv[i+1]
	}
	return m
}
func vDecSpec[S any](row store.Record) (s S) { vDo(row.Decode(&s, nil)); return }
func vDecSpecOK[S any](row store.Record, err error) (s S) {
	vNeed(row.Decode(&s, nil) == nil, err)
	return
}
func vDec[S, T any](row store.Record) (s S, t T) { vDo(row.Decode(&s, &t)); return }
func vDecOK[S, T any](row store.Record, err error) (s S, t T) {
	vNeed(row.Decode(&s, &t) == nil, err)
	return
}
func vValidTargetCursor(s string) bool {
	ns, app, ok := strings.Cut(s, ".")
	return ok && workflow.Target(v.Target{Namespace: ns, App: app}) == nil
}
func vPageArgs(limit, def int, wait time.Duration, ok bool, msg string) int {
	limit = vIf(limit == 0, def, limit)
	vNeed(ok && limit >= 1 && limit <= contract.MaxPageSize && wait >= 0 && wait <= 30*time.Second, v.Err(400, "INVALID_PAGE", "%s", msg))
	return limit
}
func vPageOut(out vM, items any, next string) vM {
	out["items"] = items
	vOpt(out, "next", next)
	return out
}
func vSlimRestore(rb *v.Restore) *v.Restore {
	if rb == nil {
		return nil
	}
	cp := *rb
	cp.Operations = nil
	return &cp
}
func vCan(ctx context.Context, auth policy.Access, who string, t v.Target, act string) bool {
	_, err := auth.Check(ctx, who, t, v.Action{Type: act})
	return err == nil
}
func vCanTarget(ctx context.Context, auth policy.Access, who string, t v.Target, actions ...string) bool {
	for _, a := range actions {
		if _, err := auth.Check(ctx, who, t, v.Action{Type: a}); err != nil {
			var f *v.Error
			vNeed(errors.As(err, &f) && f.Status == 403, err)
			return false
		}
	}
	return true
}
func vAllowed(ctx context.Context, auth policy.Access, who string, t v.Target, actions string) []string {
	out := []string{}
	vEach(strings.Fields(actions), func(k string) { vAddIf(&out, vCan(ctx, auth, who, t, k), k) })
	return out
}
func vInv(tool string, args vM, req, choices string) invocation {
	it := invocation{Tool: tool, Arguments: args, Required: strings.Fields(req), Choices: strings.Fields(choices)}
	if role := contract.ToolRole(tool); role != "core" {
		it.RequiresRole = role
	}
	return it
}
func (e *Engine) vLocked(fn func()) {
	e.mu.Lock()
	defer e.mu.Unlock()
	fn()
}

type orderedPage[T any] struct {
	after string
	limit int
	key   func(T) string
	items []T
}

func (p *orderedPage[T]) accepts(k string) bool {
	return k > p.after && (len(p.items) <= p.limit || k < p.key(p.items[p.limit]))
}
func (p *orderedPage[T]) add(item T) {
	if k := p.key(item); p.accepts(k) {
		p.items = p.items[:min(len(p.items), p.limit)]
		i, _ := slices.BinarySearchFunc(p.items, k, func(x T, s string) int { return strings.Compare(p.key(x), s) })
		p.items = slices.Insert(p.items, i, item)
	}
}
func (p *orderedPage[T]) result() ([]T, string) {
	if len(p.items) <= p.limit {
		return p.items, ""
	}
	return p.items[:p.limit], p.key(p.items[p.limit-1])
}
func (e *Engine) vWalk(ctx context.Context, kind string, fn func(store.Record)) error {
	return store.Walk(ctx, e.DB, kind, func(row store.Record) error { return vTry(func() { fn(row) }) })
}
func vWalkPage[T any](e *Engine, ctx context.Context, kind, after string, limit int, key func(T) string, fn func(store.Record, *orderedPage[T])) ([]T, string) {
	p := orderedPage[T]{after, limit, key, make([]T, 0, limit+1)}
	vDo(e.vWalk(ctx, kind, func(row store.Record) { fn(row, &p) }))
	return p.result()
}
func (e *Engine) vPollWait(ctx context.Context, key string, wait, step time.Duration, probe func(context.Context, bool) (bool, error)) error {
	ctx = store.Polling(ctx)
	if wait == 0 {
		_, err := probe(ctx, true)
		return err
	}
	for deadline := time.Now().Add(wait); ; {
		ch, done := e.watch(key)
		left := time.Until(deadline)
		stop, err := probe(ctx, left <= 0)
		if err != nil || stop || left <= 0 {
			done()
			return err
		}
		t := time.NewTimer(min(left, step))
		select {
		case <-ctx.Done():
			err = ctx.Err()
		case <-t.C:
		case <-ch:
		}
		t.Stop()
		done()
		if err != nil {
			return err
		}
	}
}

// Bounded version-keyed raw-byte-verified decode caches.
type vRecKey struct {
	eng            *Engine
	name, uid, ver string
}
type vCacheEnt[T any] struct {
	spec, status []byte
	val          T
}
type vVerCache[T any] struct {
	mu    sync.RWMutex
	items map[vRecKey]vCacheEnt[T]
}

func (c *vVerCache[T]) get(k vRecKey, spec, status []byte) (z T, ok bool) {
	c.mu.RLock()
	it, hit := c.items[k]
	c.mu.RUnlock()
	if hit && bytes.Equal(it.spec, spec) && bytes.Equal(it.status, status) {
		return it.val, true
	}
	return z, false
}
func (c *vVerCache[T]) put(k vRecKey, spec, status []byte, val T) {
	c.mu.Lock()
	if len(c.items) >= 256 || c.items == nil {
		c.items = make(map[vRecKey]vCacheEnt[T], 256)
	}
	c.items[k] = vCacheEnt[T]{bytes.Clone(spec), bytes.Clone(status), val}
	c.mu.Unlock()
}

type vTargetSnap struct {
	target  v.Target
	state   v.TargetState
	runView *releaseView
	appDig  atomic.Pointer[[2]string]
}
type vAppEnt struct {
	spec                 v.Application
	digest, activeDigest string
}

var (
	vAppCache     vVerCache[vAppEnt]
	vTargetCache  vVerCache[*vTargetSnap]
	vRunViewCache vVerCache[releaseView]
)

func vKey(e *Engine, r store.Record) vRecKey { return vRecKey{e, r.Name, r.UID, r.Version} }

// Applications, targets, queries, and release history.
type applicationDriver interface {
	VerifyGate(context.Context, *v.Run) error
	ReuseConfig(context.Context, v.Target, v.Artifact) (bool, error)
	CheckStable(context.Context, v.Application, v.VersionRef) error
	GatewayStatus(context.Context, v.Target, string) error
}
type application struct {
	limits                             []v.RollbackLimit
	historyFloor, digest, cachedDigest string
	catalog                            []v.Registration
	spec                               v.Application
	state                              v.ApplicationState
	current                            *releaseView
	targetRecord                       store.Record
	snap                               *vTargetSnap
	auth                               policy.Access
}

func applicationName(t v.Target) string { return t.Namespace + "." + t.App }
func (e *Engine) appSpec(ctx context.Context, t v.Target) (v.Application, string, error) {
	row, err := e.DB.Get(ctx, store.Applications, applicationName(t))
	if err != nil {
		return v.Application{}, "", err
	}
	return e.vDecodeApp(row, t)
}
func (e *Engine) vDecodeApp(row store.Record, t v.Target) (v.Application, string, error) {
	k := vKey(e, row)
	if c, ok := vAppCache.get(k, row.Spec, nil); ok && c.spec.Target == t {
		return c.spec, c.digest, nil
	}
	var app v.Application
	if contract.Strict(row.Spec, &app) != nil || app.Target != t {
		return v.Application{}, "", v.Err(422, "INVALID_APPLICATION", "invalid application declaration for %s", t)
	}
	if len(app.Versions) > workflow.MaxVersions {
		return v.Application{}, "", workflow.Invalid("too many static versions")
	}
	if err := workflow.Application(app); err != nil {
		return v.Application{}, "", err
	}
	app.Risk = workflow.EffectiveRisk(app)
	app.Versions, app.Slots, app.Percentages = slices.Clip(app.Versions), slices.Clip(app.Slots), slices.Clip(app.Percentages)
	dig := v.Digest([]any{row.UID, app})
	vAppCache.put(k, row.Spec, nil, vAppEnt{app, dig, v.Digest([]any{dig, v.ApplicationState{Mode: "active"}})})
	return app, dig, nil
}
func (e *Engine) vTargetSnap(rec store.Record, t v.Target) *vTargetSnap {
	k := vKey(e, rec)
	if c, ok := vTargetCache.get(k, rec.Spec, rec.Status); ok {
		vNeed(c.target == t, errors.New("target identity mismatch"))
		return c
	}
	var st v.TargetState
	vDo(decodeTarget(rec, t, &st))
	st.RollbackLimits, st.Catalog = slices.Clip(st.RollbackLimits), slices.Clip(st.Catalog)
	snap := &vTargetSnap{target: t, state: st}
	if r := st.Run; r != nil {
		vNeed(r.Target == t, errors.New("current run target mismatch"))
		snap.runView = &releaseView{r.ExternalTaskID, v.RunRef{ID: r.ID, Target: r.Target, Subject: r.Subject}, r.State, r.Revision, r.Created, r.EndedAt, r.Release, r.Restore}
	}
	vTargetCache.put(k, rec.Spec, rec.Status, snap)
	return snap
}
func (e *Engine) application(ctx context.Context, who string, t v.Target) (application, error) {
	a, err := e.applicationHead(ctx, who, t)
	if err == nil {
		err = a.attachCatalog(a.catalog)
	}
	return a, err
}
func (e *Engine) applicationHead(ctx context.Context, who string, t v.Target) (a application, err error) {
	defer vCatch(&err)
	vDo(workflow.Target(t))
	a.auth = vOK(e.readAccess(ctx, who, t))
	a.spec, a.digest, err = e.appSpec(ctx, t)
	vNeed(!errors.Is(err, store.NotFound), v.Err(404, "APP_NOT_FOUND", "no application is registered for %s", t))
	vDo(err)
	return a, e.loadApplicationState(ctx, &a, store.TargetIndex{})
}
func (e *Engine) vApplyTargetRec(ctx context.Context, a *application, rec store.Record) {
	snap := e.vTargetSnap(rec, a.spec.Target)
	st := &snap.state
	if st.Application != nil {
		a.state = *st.Application
	}
	if st.PinHistory.Count != 0 && len(a.spec.Versions) > 0 {
		vOK(e.pinIndex(ctx, a.spec.Target, st.PinHistory)).vValidate(a.spec)
	}
	a.limits, a.historyFloor, a.catalog, a.targetRecord, a.current, a.snap = st.RollbackLimits, st.HistoryFloor, st.Catalog, rec, snap.runView, snap
	if a.digest != "" {
		if p := snap.appDig.Load(); p != nil && p[0] == a.digest {
			a.cachedDigest = p[1]
		} else {
			a.cachedDigest = v.Digest([]any{a.digest, a.state})
			snap.appDig.Store(&[2]string{a.digest, a.cachedDigest})
		}
	}
}
func (e *Engine) loadApplicationState(ctx context.Context, a *application, index store.TargetIndex) (err error) {
	defer vCatch(&err)
	id := a.spec.Target.ID()
	a.state.Mode = "active"
	if _, ok := index.Versions[id]; !index.Complete || ok {
		if rec, gerr := e.DB.Get(ctx, store.Targets, id); vNoNF(gerr) {
			e.vApplyTargetRec(ctx, a, rec)
		}
	}
	return nil
}
func (a *application) busy() bool       { return a.current != nil && a.current.EndedAt == nil }
func (a application) appDigest() string { return v.Digest([]any{a.digest, a.state}) }
func (a application) idleSlot() v.Slot {
	return vIf(a.state.Stable != nil && a.state.Stable.Slot == a.spec.Slots[0], a.spec.Slots[1], a.spec.Slots[0])
}
func (a *application) summary() vM {
	out := vM{"target": a.spec.Target, "state": a.state, "appDigest": vIf(a.cachedDigest != "", a.cachedDigest, a.appDigest()), "strategy": a.spec.Strategy, "nextSlot": a.idleSlot()}
	vPut(out, len(a.limits) > 0, "rollbackScope", v.RollbackScope)
	vOpt(out, "rollbackLimits", a.limits)
	if a.busy() {
		out["activeRunId"], out["runState"] = a.current.ID, a.current.State
		if a.current.Release != nil {
			vOpt(out, "protection", a.current.Release.Protection)
		}
	}
	return out
}
func (e *Engine) vTargetRead(ctx context.Context, who string, t v.Target, extra ...string) (policy.Access, v.TargetState) {
	vDo(workflow.Target(t))
	auth := vOK(e.readAccess(ctx, who, t))
	vEach(extra, func(act string) { vOK(auth.Check(ctx, who, t, v.Action{Type: act})) })
	_, s, terr := e.target(ctx, t, false)
	vNoNF(terr)
	return auth, s
}
func (e *Engine) Applications(ctx context.Context, who, after string, limit int) (out vM, err error) {
	defer vCatch(&err)
	limit, auth := vPageArgs(limit, 30, 0, true, "invalid page size"), vOK(policy.Snapshot(ctx, e.Policy))
	type cand struct {
		target v.Target
		row    store.Record
	}
	selected, next := vWalkPage(e, ctx, store.Applications, after, limit, func(c cand) string { return c.row.Name }, func(row store.Record, p *orderedPage[cand]) {
		ns, app, ok := strings.Cut(row.Name, ".")
		t := v.Target{Namespace: ns, App: app}
		if p.accepts(row.Name) && ok && workflow.Target(t) == nil && vCanTarget(ctx, auth, who, t, "read") {
			p.add(cand{t, row})
		}
	})
	names := make([]string, len(selected))
	for i, c := range selected {
		names[i] = c.target.ID()
	}
	index, items := store.IndexTargets(ctx, e.DB, names), make([]vM, 0, len(selected))
	for _, c := range selected {
		spec, digest, derr := e.vDecodeApp(c.row, c.target)
		if derr != nil {
			var f *v.Error
			vNeed(errors.As(derr, &f) && f.Status == 422, derr)
			items = append(items, vM{"target": c.target, "error": f})
			continue
		}
		a := application{spec: spec, digest: digest}
		if ca, ok := vAppCache.get(vKey(e, c.row), c.row.Spec, nil); ok {
			a.cachedDigest = ca.activeDigest
		}
		vDo(e.loadApplicationState(ctx, &a, index))
		items = append(items, a.summary())
	}
	return vPageOut(vM{}, items, next), nil
}
func (e *Engine) ApplicationView(ctx context.Context, who string, t v.Target, view string) (out vM, err error) {
	if view == "diagnosis" {
		return e.Diagnose(ctx, who, t)
	}
	defer vCatch(&err)
	a, all := vOK(e.application(ctx, who, t)), view == "" || view == "all"
	vNeed(all || view == "summary" || view == "permissions" || view == "live", v.Err(400, "INVALID_ARGUMENT", "unknown application view"))
	out, app := a.summary(), a.spec
	out["artifactPolicy"], out["approval"], out["windowOpen"] = app.ArtifactPolicy, app.Approval, app.Approval.Open(e.now())
	if all || view == "summary" {
		app.Versions = slices.Clone(app.Versions)
		for i := range app.Versions {
			app.Versions[i].Config = nil
		}
		if app.ArtifactSource != nil {
			src := *app.ArtifactSource
			src.Config, app.ArtifactSource = nil, &src
		}
		out["application"] = app
		if !all {
			return out, nil
		}
	}
	out["risk"] = app.Risk
	if all || view == "permissions" {
		allowed := vAllowed(ctx, a.auth, who, t, "read subscribe propose approve coordinate delivery repair register adopt manage release submit decide control takeover handback pause resume cancel rollback rollbackCreated operation")
		has := func(k string) bool { return slices.Contains(allowed, k) }
		out["grants"], out["managedPlan"], out["canSubscribe"], out["rules"] = allowed, true, has("subscribe"), vOK(policy.Describe(a.auth, who, t))
		out["constraints"] = "Use release_plan and release_submit. No direct workload writes, gate skipping or plan replacement. Exact resource and restore permissions are checked by release_plan."
		out["patrol"], out["retention"] = workflow.EffectivePatrol(app.Patrol), workflow.EffectiveRetention(app.Retention)
		out["canRegister"], out["canAdoptPlan"], out["canPlan"] = a.state.Mode == "active" && app.ArtifactSource != nil && has("register"), a.canAdopt() && has("adopt"), a.state.Mode == "active" && a.state.RecoveryRun == "" && !a.busy() && has("submit") && has("release")
		if !all {
			return out, nil
		}
	}
	var st v.TargetState
	if a.snap != nil {
		st = a.snap.state
	}
	live, insp := vOK2(e.liveTarget(ctx, t, st.Run))
	vPut(out, st.Readiness != nil && st.Readiness.Generation == a.state.Generation, "lastReadiness", st.Readiness)
	vPut(out, st.Inspection != nil && st.Application != nil && st.Inspection.Generation == st.Application.Generation, "lastInspection", st.Inspection)
	out["live"], out["slots"], out["service"], out["previewService"] = live["live"], app.Slots, app.Service, app.PreviewService
	cands := vOK(e.adoptionCandidates(ctx, who, a))
	vOpt(out, "drift", live["drift"])
	vPut(out, cands != nil, "adoptionCandidates", cands)
	d, ok := e.Driver.(applicationDriver)
	vNeed(ok, v.Err(422, "UNSUPPORTED_EXECUTOR", "application inspection requires a lifecycle executor"))
	check := func(key, issue string, cerr error) {
		out[key] = cerr == nil
		vPut(out, cerr != nil, issue, safe(cerr))
	}
	if app.Route != nil {
		out["route"] = app.Route
		check("gatewayReady", "gatewayIssue", d.GatewayStatus(ctx, t, app.Route.Gateway))
	}
	if a.state.Stable != nil && !a.busy() {
		check("stableVerified", "stableIssue", insp.CheckStable(ctx, app, *a.state.Stable))
	}
	if all {
		out["diagnosis"] = vOK(e.diagnose(ctx, who, t, a.auth, st, a.spec, a.digest, nil))
	}
	return out, nil
}
func (e *Engine) Run(ctx context.Context, who, id string) (out v.Response, err error) {
	defer vCatch(&err)
	r := e.vReadRun(store.Polling(ctx), who, id, false)
	e.describe(ctx, vOK(e.readAccess(ctx, who, r.Target)), who, r, &out)
	return out, nil
}
func (e *Engine) runReadError(ctx context.Context, who, id string, err error) (out error) {
	if !errors.Is(err, store.NotFound) {
		return err
	}
	defer vCatch(&out)
	a := vDecSpecOK[v.Archive](vOK(e.DB.Get(ctx, store.Archives, summaryName(id))), store.NotFound)
	vNeed(a.Kind == "run" && a.Run != nil && a.Run.ID == id && workflow.Target(a.Target) == nil, store.NotFound)
	vDo(e.readable(ctx, who, a.Target))
	return v.Err(410, "RUN_ARCHIVED", "full run expired, read the summary with archive_list for %s/%s", a.Target.Namespace, a.Target.App)
}
func (e *Engine) vReadRun(ctx context.Context, who, id string, readOnly bool) *v.Run {
	var r *v.Run
	var err error
	if !readOnly {
		r, err = e.readRun(ctx, id)
	} else if t, terr := e.runTarget(ctx, id); terr != nil {
		err = terr
	} else if row, gerr := e.DB.Get(ctx, store.Targets, t.ID()); gerr != nil {
		err = gerr
	} else if snap := e.vTargetSnap(row, t); snap.state.Run != nil && snap.state.Run.ID == id {
		return snap.state.Run
	} else {
		r, err = e.archivedRun(ctx, t, id)
	}
	if err != nil {
		vDo(e.runReadError(ctx, who, id, err))
	}
	return r
}
func (e *Engine) Revision(ctx context.Context, who, id string, n int) (rev v.Revision, err error) {
	defer vCatch(&err)
	r := e.vReadRun(ctx, who, id, false)
	vDo(e.readable(ctx, who, r.Target))
	vNeed(n > 0 && n <= len(r.Revisions), store.NotFound)
	return e.revision(ctx, r.Revisions[n-1])
}
func (e *Engine) Target(ctx context.Context, who string, t v.Target) (out vM, err error) {
	defer vCatch(&err)
	auth, st := e.vTargetRead(ctx, who, t)
	out, _ = vOK2(e.liveTarget(ctx, t, st.Run))
	if st.Run != nil {
		var desc v.Response
		e.describe(ctx, auth, who, st.Run, &desc)
		desc.Run = nil
		out["current"] = desc
	}
	out["allowedActions"] = vAllowed(ctx, auth, who, t, "submit operation logs takeover rollback")
	return out, nil
}
func (e *Engine) liveTarget(ctx context.Context, t v.Target, run *v.Run) (out vM, insp executor.Inspection, err error) {
	defer vCatch(&err)
	var bindings []executor.BoundResource
	vDo(e.vWalk(ctx, store.Bindings, func(row store.Record) {
		if b := vDecSpec[v.Binding](row); b.Target == t {
			vNeed(row.Name == b.Resource.BindingName(t.Namespace), errors.New("binding identity mismatch"))
			var st v.BindingState
			vDo(row.Decode(nil, &st))
			bindings = append(bindings, executor.BoundResource{Binding: b, UID: st.UID})
		}
	}))
	insp = vOK(e.Driver.Observe(ctx, t, bindings))
	out = vM{"target": t, "live": insp.Live()}
	if run != nil {
		if verr := insp.Verify(ctx, run); verr != nil {
			var f *v.Error
			vNeed(errors.As(verr, &f), verr)
			out["drift"] = f
		}
	}
	return out, insp, nil
}

type releaseView struct {
	ExternalTaskID string `json:"externalTaskId,omitempty"`
	v.RunRef
	State    string           `json:"runState"`
	Revision int              `json:"appliedRevision,omitempty"`
	Created  time.Time        `json:"createdAt"`
	EndedAt  *time.Time       `json:"endedAt"`
	Release  *v.ReleaseRecord `json:"release"`
	Restore  *v.Restore       `json:"rollback"`
}

func (e *Engine) historyEntry(ctx context.Context, a *application, id string) (res *releaseView, err error) {
	defer vCatch(&err)
	vNeed(workflow.Name(id), store.NotFound)
	t := a.spec.Target
	var r releaseView
	if a.current != nil && a.current.ID == id {
		r = *a.current
	} else {
		row, gerr := e.DB.Get(ctx, store.Runs, id)
		if errors.Is(gerr, store.NotFound) {
			return e.archivedRelease(ctx, t, id)
		}
		k := vKey(e, vOK(row, gerr))
		if c, ok := vRunViewCache.get(k, row.Spec, row.Status); ok {
			r = c
		} else {
			var ref v.RunRef
			ref, r = vDec[v.RunRef, releaseView](row)
			vNeed(ref.Target == t && ref.ID == id, store.NotFound)
			vNeed(r.RunRef == ref && r.EndedAt != nil, v.Err(409, "HISTORY_INCOMPLETE", "inconsistent archived release"))
			vRunViewCache.put(k, row.Spec, row.Status, r)
		}
	}
	vNeed(r.ID == id && r.Target == t && r.Release != nil, store.NotFound)
	return &r, nil
}
func (e *Engine) ReleaseHistory(ctx context.Context, who string, t v.Target, after string, limit int) (out vM, err error) {
	defer vCatch(&err)
	a, limit := vOK(e.application(ctx, who, t)), vPageArgs(limit, 30, 0, true, "invalid page size")
	id, seen := a.state.LastRelease, make(map[string]bool, limit+1)
	if after != "" {
		r, herr := e.historyEntry(ctx, &a, after)
		vNeed(!errors.Is(herr, store.NotFound), v.Err(400, "INVALID_PAGE", "invalid release cursor"))
		seen[after], id = true, vOK(r, herr).Release.Parent
	}
	items, next := []vM{}, ""
	for id != "" && id != a.historyFloor && len(items) < limit {
		r, herr := e.historyEntry(ctx, &a, id)
		vNeed(!errors.Is(herr, store.NotFound), v.Err(409, "HISTORY_INCOMPLETE", "inconsistent application release reference"))
		rel := vOK(r, herr).Release
		seen[id] = true
		vNeed(!seen[rel.Parent], v.Err(409, "HISTORY_INCOMPLETE", "cyclic application release reference"))
		item := vM{"runId": id, "runState": r.State, "createdAt": r.Created, "endedAt": r.EndedAt, "result": rel.Result, "candidate": rel.Candidate, "from": rel.Stable, "promotedAt": rel.PromotedAt, "restoredAt": rel.RestoredAt}
		vOpt(item, "externalTaskId", r.ExternalTaskID, "outcome", rel.FinalOutcome, "rollbackLimits", rel.RollbackLimits, "incident", rel.Incident, "protection", rel.Protection, "rollback", r.Restore)
		vPut(item, len(rel.RollbackLimits) > 0, "rollbackScope", v.RollbackScope)
		vPut(item, rel.Result == "Adopted" || rel.Result == "Promoted", "effectiveVersion", rel.Candidate.Version)
		if rel.Result == "Restored" && rel.Stable != nil {
			item["effectiveVersion"] = rel.Stable.Version
		}
		if r.Restore != nil && r.Restore.SourceRunID != "" {
			item["from"], item["restoredTarget"] = rel.Candidate, rel.Stable
		}
		items = append(items, item)
		next, id = vIf(len(items) == limit && rel.Parent != "" && rel.Parent != a.historyFloor, id, next), rel.Parent
	}
	out = vPageOut(vM{"state": a.state, "target": t}, items, next)
	vPut(out, id != "" && id == a.historyFloor, "truncated", true)
	return out, nil
}

// Single-pass run action engine unifying describe, actions, context, diagnose, and actionable.
type choiceInput struct {
	Required []string `json:"required"`
}
type invocation struct {
	RequiresRole string                 `json:"requiresRole,omitempty"`
	Inputs       map[string]choiceInput `json:"choiceInputs,omitempty"`
	Tool         string                 `json:"tool"`
	Arguments    vM                     `json:"arguments"`
	Required     []string               `json:"required,omitempty"`
	Choices      []string               `json:"choices,omitempty"`
}

func openDecision(a *v.Attempt, now time.Time) bool {
	return a.State == v.Waiting && a.Type == "decision" && (a.Deadline == nil || now.Before(*a.Deadline))
}
func vHasRestore(r *v.Run) bool {
	return slices.ContainsFunc(r.Steps, func(a v.Attempt) bool {
		return a.UndoOf == "" && a.State == v.Succeeded && a.Change != nil && strings.Contains(" ConfigMap Deployment HTTPRoute Service Ingress ", " "+a.Change.Resource.Kind+" ")
	})
}
func (e *Engine) describe(ctx context.Context, auth policy.Access, who string, r *v.Run, out *v.Response) {
	e.vRunActions(ctx, auth, who, r, out, false)
}
func (e *Engine) actions(ctx context.Context, auth policy.Access, who string, r *v.Run, _ []string) []invocation {
	return e.vRunActions(ctx, auth, who, r, nil, true)
}
func (e *Engine) vRunActions(ctx context.Context, auth policy.Access, who string, r *v.Run, out *v.Response, wantInv bool) (inv []invocation) {
	if out == nil {
		out = &v.Response{}
	}
	if r.Steps == nil {
		cp := *r
		cp.Steps = []v.Attempt{}
		r = &cp
	}
	out.RunID, out.ExternalTaskID, out.Revision, out.Epoch, out.RunState, out.Run, out.Next = r.ID, r.ExternalTaskID, r.Revision, r.Control.Epoch, r.State, r, []string{"run_context", "app_inspect"}
	base := vM{"runId": r.ID, "baseRevision": r.Revision, "controlEpoch": r.Control.Epoch}
	push := func(tool string, args vM, req, choices string) { inv = append(inv, vInv(tool, args, req, choices)) }
	if r.Repair != nil {
		out.Next = append(out.Next, "app_repair")
		vAddIf(&inv, wantInv, vInv("app_repair", vM{"target": r.Target, "mode": "preview"}, "", ""))
		return inv
	}
	out.Blockers = r.Blockers()
	now := e.now()
	var openDec []*v.Attempt
	var unknownIDs []string
	for i := range r.Steps {
		s := &r.Steps[i]
		vAddIf(&out.Active, s.State == v.Started || s.State == v.Waiting, s.StepID)
		vAddIf(&openDec, openDecision(s, now), s)
		vAddIf(&unknownIDs, s.State == v.Unknown, s.ID)
	}
	waiting, unresolved := len(openDec) > 0, len(unknownIDs) > 0
	if auth == nil || protectionDue(r, now) && !unresolved {
		return inv
	}
	can := func(act string) bool { return vCan(ctx, auth, who, r.Target, act) }
	add := func(ok bool, name, perms string) bool {
		if !ok || slices.ContainsFunc(strings.Fields(perms), func(p string) bool { return !can(p) }) {
			return false
		}
		out.Next = append(out.Next, name)
		return true
	}
	addRB := func(ok bool, args vM, perms string) {
		if add(ok, "release_rollback", perms) && wantInv {
			push("release_rollback", args, "", "")
		}
	}
	ctrl := func(ok bool, name string, extra ...string) {
		if !add(ok, name, "control "+name+" "+strings.Join(extra, " ")) || !wantInv {
			return
		}
		if name != "resume" && name != "handback" {
			push("run_control", vArg(base, "control", name), "", "")
			return
		}
		addPos := func(id string, iter int) {
			p := v.Position{StepID: id, Iteration: iter}
			vAddIf(&inv, checkResumePosition(r, &p) == nil, vInv("run_control", vArg(base, "control", name, "resumeAt", p), "", ""))
		}
		if r.Restore != nil {
			addPos("rollback", r.Restore.Cursor+1)
			return
		}
		vEach(r.Plan.Steps, func(s v.Step) { addPos(s.ID, 1) })
		addPos("$end", 1)
	}
	if r.Finished() {
		if r.Release != nil && r.Release.PromotedAt != nil && r.Restore == nil {
			ok := r.Release.Stable != nil
			if ok && r.Archived {
				_, st, err := e.target(ctx, r.Target, false)
				ok = err == nil && (st.Run == nil || st.Run.Finished()) && checkHistoricalRestore(st.Application, r) == nil
			}
			addRB(ok, vM{"target": r.Target, "sourceRunId": r.ID}, "operation rollback")
		} else {
			addRB(!r.Archived && r.Control.Holder == who && (r.Restore == nil && vHasRestore(r) || r.Restore != nil && r.Restore.State == v.Failed), vArg(base), "control rollback")
		}
		return inv
	}
	mode := r.Control.Mode
	if mode == v.Delegated && r.Control.LeaseUntil != nil && !now.Before(*r.Control.LeaseUntil) {
		return inv
	}
	if waiting && r.Release != nil && independentOf(r, who) && r.Release.ApprovalPolicy.Required() > 0 && can("approve") {
		var open []v.GateReview
		vEach(e.gateReviews(r), func(g v.GateReview) {
			vAddIf(&open, g.Status == "Pending" && !hasVoted(g.Votes, who) || g.Status == "Expired" && (g.Deadline == nil || now.Before(*g.Deadline)) && r.Release.Incident == nil, g)
		})
		if add(len(open) > 0, "run_review", "") && wantInv {
			vEach(open, func(g v.GateReview) {
				push("run_review", vArg(base, "stepId", g.StepID, "iteration", g.Iteration, "approvalDigest", g.Digest), "mode reason evidenceRefs", "approve reject")
			})
		}
	}
	if choices := coordinationChoices(r, who, now); len(choices) > 0 && add(slices.Contains(choices, "release") || e.coordinatorAccess(ctx, auth, who, r) == nil, "run_coordinate", "coordinate") && wantInv {
		it := vInv("run_coordinate", vArg(base), "mode reason", "")
		it.Choices = choices
		if slices.Contains(choices, "offer") {
			it.Inputs = map[string]choiceInput{"offer": {Required: []string{"assignee"}}}
		}
		inv = append(inv, it)
	}
	if add(unresolved && authorizedResolver(r, who), "resolve", "control resolve") && wantInv {
		vEach(unknownIDs, func(id string) {
			push("run_control", vArg(base, "control", "resolve", "operationId", id), "resolution evidence", v.Succeeded+" "+v.Failed)
		})
	}
	if mode == v.Draining {
		extra, ok := expiryTakeover(r, who)
		ctrl(ok, "takeover", extra...)
		return inv
	}
	if a := r.Control.Assignment; a != nil {
		if live := assigned(r.Control, now); !live || a.Owner != who || !can("coordinate") {
			rep := live && a.Owner != who || mode == v.Delegated && r.Control.Holder != who
			ctrl(rep || mode != v.Delegated, "takeover", vIf(rep, "replace", ""))
			addRB(r.Control.Holder == who && r.Restore == nil && vHasRestore(r), vArg(base), "control rollback")
			return inv
		}
	}
	ctrl(mode != v.Delegated, "takeover")
	if r.Control.Holder != who {
		ctrl(mode == v.Delegated, "takeover", "replace")
		return inv
	}
	ctrl(r.Release == nil || r.Restore == nil || r.Restore.State != v.Running, "cancel")
	blocked, hasDecide := r.Release != nil && r.Release.Incident != nil && r.Restore == nil, false
	switch mode {
	case v.Managed:
		if hasDecide = add(waiting && r.Restore == nil && !blocked, "run_decide", "decide"); hasDecide && wantInv {
			var alts []string
			vAddIf(&alts, r.Release == nil && can("takeover"), "takeover")
			vAddIf(&alts, can("cancel"), "stop")
			vEach(openDec, func(a *v.Attempt) {
				ch := slices.Clone(alts)
				if g := e.gateReview(r, a); (g == nil || g.Status == "Approved") && (r.Release == nil || r.Release.Incident == nil && r.Release.ApprovalPolicy.Open(now)) {
					ch = append([]string{"continue"}, ch...)
				}
				if len(ch) > 0 {
					it := vInv("run_decide", vArg(base, "stepId", a.StepID, "iteration", a.Iteration), "decision", "")
					it.Choices, it.Inputs = ch, make(map[string]choiceInput, len(ch))
					vEach(ch, func(c string) {
						it.Inputs[c] = choiceInput{Required: vIf(c == "continue" && r.Release != nil, []string{"reason", "evidenceRefs"}, []string{})}
					})
					inv = append(inv, it)
				}
			})
		}
		ctrl(true, "pause")
	case v.Delegated:
		if add(len(out.Blockers) == 0 && len(r.Steps) < workflow.MaxAttemptHistory, "operation_submit", "operation") && wantInv {
			push("operation_submit", vArg(base), "action", "")
		}
		ctrl(true, "renew")
		ctrl(!blocked, "handback")
		ctrl(true, "pause")
	case v.Suspended:
		ctrl(!blocked, "resume")
	}
	if r.Restore == nil && vHasRestore(r) && add(true, "release_rollback", vIf(hasDecide, "decide rollback", "control rollback")) && wantInv {
		if !hasDecide {
			push("release_rollback", vArg(base), "", "")
		} else {
			vEach(openDec, func(a *v.Attempt) {
				push("release_rollback", vArg(base, "stepId", a.StepID, "iteration", a.Iteration), "", "")
			})
		}
	}
	return inv
}

// Attempt facts, diagnosis, context, outcome, pending, and actionable projections.
type attemptFact struct {
	Effect          *v.JobEffect `json:"effect,omitempty"`
	Template        string       `json:"template,omitempty"`
	BusinessVerdict string       `json:"businessVerdict,omitempty"`
	PolicyVersion   string       `json:"policyVersion,omitempty"`
	ID              string       `json:"operationId"`
	Step            string       `json:"stepId"`
	Action          string       `json:"type"`
	Actor           string       `json:"actor"`
	State           string       `json:"state"`
	Iteration       int          `json:"iteration"`
	Attempt         int          `json:"attempt"`
	Revision        int          `json:"revision"`
	Epoch           int64        `json:"controlEpoch"`
	Manual          bool         `json:"manual,omitempty"`
	Dispatched      bool         `json:"dispatched,omitempty"`
	Resource        string       `json:"resource,omitempty"`
	Code            string       `json:"code,omitempty"`
	Message         string       `json:"message,omitempty"`
	RetryAt         *time.Time   `json:"retryAt,omitempty"`
	Deadline        *time.Time   `json:"deadline,omitempty"`
	UndoOf          string       `json:"undoOf,omitempty"`
	Evidence        string       `json:"evidence,omitempty"`
	Decision        string       `json:"decision,omitempty"`
	DecidedBy       string       `json:"decidedBy,omitempty"`
	Reason          string       `json:"reason,omitempty"`
	EvidenceRefs    []string     `json:"evidenceRefs,omitempty"`
}

func vFact(a v.Attempt) attemptFact {
	f := attemptFact{
		BusinessVerdict: a.BusinessVerdict, PolicyVersion: a.PolicyVersion, ID: a.ID, Step: a.StepID, Action: a.Type, Actor: a.Actor, State: a.State,
		Iteration: a.Iteration, Attempt: a.Number, Revision: a.Revision, Epoch: a.Epoch, Manual: a.Manual, Dispatched: a.Sent, Code: a.Code, Message: a.Message,
		RetryAt: a.RetryAt, Deadline: a.Deadline, UndoOf: a.UndoOf, Evidence: a.Evidence, Decision: a.Decision, DecidedBy: a.DecidedBy, Reason: a.DecisionReason, EvidenceRefs: a.EvidenceRefs,
	}
	if a.Job != nil {
		f.Effect, f.Template = &a.Job.Effect, a.Job.Template
	}
	if a.Change != nil {
		f.Resource = a.Change.Resource.String()
	}
	return f
}

type diagnosis struct {
	Code        string `json:"code"`
	OperationID string `json:"operationId,omitempty"`
	Detail      string `json:"detail,omitempty"`
	Recovery    string `json:"recovery"`
}

func (e *Engine) explain(r *v.Run) []diagnosis {
	issues := []diagnosis{}
	if r.Repair != nil && r.Repair.Error != "" {
		issues = append(issues, diagnosis{Code: r.Repair.Error, Detail: "Stable verification did not complete.", Recovery: "Use app_repair with mode=preview. Check current ownership and authorization before approving another repair."})
	}
	if r.Release != nil && r.Release.Incident != nil {
		issues = append(issues, diagnosis{Code: r.Release.Incident.Code, Detail: r.Release.Incident.Reason, Recovery: "Inspect release.incident and rollback progress, then verify the stable version with app_inspect (view=live)."})
	}
	for i := range r.Steps {
		a := &r.Steps[i]
		if a.UndoOf == "" && !a.Manual && workflow.Latest(r, a.StepID) != a {
			continue
		}
		d := diagnosis{OperationID: a.ID, Code: a.Code, Detail: a.Message}
		switch {
		case a.State == v.Unknown:
			d.Recovery = "Verify the original operation before resolving. Do not resend a possibly applied write."
		case a.State == v.Waiting && a.Type == "decision":
			if r.Restore != nil || r.Release != nil && r.Release.Incident != nil {
				continue
			}
			d.Code, d.Recovery = "DECISION_REQUIRED", "Check external evidence for this stage and answer the current decision before its deadline."
			if r.Release != nil && !r.Release.ApprovalPolicy.Open(e.now()) {
				d.Code, d.Recovery = "WINDOW_CLOSED", "Check the UTC window and original deadline. Use an authorized rollback if the release cannot wait."
			} else if g := e.gateReview(r, a); g != nil && g.Status != "Approved" {
				p := map[string][2]string{"Pending": {"APPROVAL_REQUIRED", "Inspect run_context.reviews and collect independent votes on this gate before continuing."}, "Rejected": {"APPROVAL_REJECTED", "Read the review reason. Keep traffic unchanged and consider rollback before the deadline."}}[g.Status]
				d.Code, d.Recovery = vIf(p[0] != "", p[0], "APPROVAL_STALE"), vIf(p[1] != "", p[1], "Refresh the review. The original deadline still applies.")
			}
		case a.RetryAt != nil && !r.Finished():
			d.Recovery = "A retry is already scheduled. Wait for its outcome."
		case a.State == v.Failed || a.State == v.Cancelled && a.Sent:
			d.Code = vIf(d.Code != "", d.Code, a.State)
			d.Recovery = vIf(a.Code == "RESOURCE_DRIFT", "Compare app_inspect with the saved fields, reconcile the conflict and resume or retry rollback.",
				vIf(a.UndoOf != "", "Correct the failed rollback item and retry rollback. Its completed prefix is retained.",
					vIf(a.Job != nil, "Check external logs and the effect receipt. A Job exit alone may not confirm completion.",
						vIf(a.Code == "FORBIDDEN", "Review the current actor's effective grant for this action and resource.", "Inspect the operation and target before continuing."))))
		default:
			continue
		}
		issues = append(issues, d)
	}
	if !r.Finished() {
		d, ok := map[string]diagnosis{
			v.Draining:  {Code: "DRAINING", Detail: r.Control.Reason, Recovery: "Wait for in-flight operations or resolve unknown outcomes before the next writer takes over."},
			v.Delegated: {Code: "DELEGATED", Detail: r.Control.Holder, Recovery: "The holder can operate, renew or hand back using this control epoch."},
			v.Suspended: {Code: "SUSPENDED", Detail: r.Control.Reason, Recovery: vIf(r.Release != nil && r.Release.Incident != nil && r.Restore == nil, "The circuit is open. Roll back recorded changes, or cancel if no changes were made.", "Resolve blockers, then select a permitted resume position or request takeover.")},
		}[r.Control.Mode]
		vAddIf(&issues, ok, d)
	}
	return issues
}
func stageContext(out vM, r *v.Run) {
	rel := r.Release
	if rel == nil || r.Restore != nil || r.Finished() || rel.Incident != nil {
		return
	}
	for _, gate := range r.Steps {
		if gate.Type != "decision" || gate.State != v.Waiting || gate.Manual {
			continue
		}
		i := workflow.Index(r.Plan, gate.StepID)
		if i < 1 {
			return
		}
		ready, weight, stage := workflow.Latest(r, r.Plan.Steps[i-1].ID), 100, vIf(rel.Stable == nil, "bootstrap", rel.Strategy)
		if !workflow.Done(ready) || ready.EndedAt == nil || stage == "canary" && (i < 2 || r.Plan.Steps[i-2].Action.Traffic == nil || r.Plan.Steps[i-2].Action.Traffic.Percent == nil) {
			return
		}
		if stage == "canary" {
			weight = *r.Plan.Steps[i-2].Action.Traffic.Percent
		}
		out["stage"], out["configuredTrafficPercent"], out["decisionDeadline"], out["stageReadyAt"] = stage, weight, gate.Deadline, ready.EndedAt
		vPut(out, ready.Type == "routeReady", "routeAcceptedAt", ready.EndedAt)
		return
	}
}
func (e *Engine) Context(ctx context.Context, who, id, view string) (out vM, err error) {
	defer vCatch(&err)
	vNeed(view == "" || view == "summary" || view == "full", v.Err(400, "INVALID_ARGUMENT", "unknown context view"))
	r := e.vReadRun(store.Polling(ctx), who, id, view != "full")
	return e.vContextView(ctx, vOK(e.readAccess(ctx, who, r.Target)), who, view, r), nil
}
func (e *Engine) WaitContext(ctx context.Context, who, id, view, after string, wait time.Duration, until string) (out vM, err error) {
	defer vCatch(&err)
	vNeed(view == "" || view == "summary" || view == "full", v.Err(400, "INVALID_ARGUMENT", "unknown context view"))
	if after == "" && wait == 0 && until == "" {
		return e.Context(ctx, who, id, view)
	}
	r, wake := vOK2(e.awaitSnapshot(ctx, who, id, after, wait, until, true))
	out = e.vContextView(ctx, vOK(e.readAccess(ctx, who, r.Target)), who, view, r)
	out["reason"], out["timedOut"], out["changed"] = wake.Reason, wake.TimedOut, wake.Changed
	return out, nil
}
func (e *Engine) vContextView(ctx context.Context, auth policy.Access, who, view string, r *v.Run) vM {
	var d v.Response
	inv, full := e.vRunActions(ctx, auth, who, r, &d, true), view == "full"
	r = d.Run
	out := vM{
		"cluster": e.Cluster, "runId": r.ID, "target": r.Target, "runState": r.State, "appliedRevision": r.Revision, "controlEpoch": r.Control.Epoch,
		"control": r.Control, "cursor": cursor(r), "finished": r.Finished(), "archived": r.Archived, "issues": e.explain(r), "actions": inv,
		"outcome": deliveryOutcome(r, e.now()), "caller": who, "submittedBy": r.Subject, "blockingOperations": vIf(d.Blockers != nil, d.Blockers, []string{}),
	}
	vOpt(out, "externalTaskId", r.ExternalTaskID, "rollback", vIf(full, r.Restore, vSlimRestore(r.Restore)))
	if rel := r.Release; rel != nil {
		ref := func(x v.VersionRef) vM {
			return vM{"version": x.Version, "artifactDigest": x.ArtifactDigest, "deployment": x.Slot.Deployment, "track": x.Slot.Track}
		}
		m := vM{"result": rel.Result, "strategy": rel.Strategy, "candidate": ref(rel.Candidate)}
		if rel.Stable != nil {
			m["stable"] = ref(*rel.Stable)
		}
		vOpt(m, "protection", rel.Protection, "incident", rel.Incident, "rollbackLimits", rel.RollbackLimits)
		vPut(m, rel.FinalOutcome == nil, "risk", rel.Risk)
		out["release"], out["reviews"] = vIf[any](full, rel, m), e.gateReviews(r)
		stageContext(out, r)
	} else {
		vOpt(out, "rollbackLimits", runLimits(r))
	}
	vPut(out, r.Repair != nil && full, "repair", r.Repair)
	facts, applied, assessments := vIf[[]attemptFact](full, []attemptFact{}, nil), []vM{}, []vM{}
	for i, a := range r.Steps {
		keep := a.State == v.Unknown || a.State == v.Started || a.State == v.Waiting
		if !full {
			vAddIf(&facts, keep || (a.Manual || a.Job != nil) && i == len(r.Steps)-1, vFact(a))
			continue
		}
		vAddIf(&facts, keep || i >= len(r.Steps)-8 || a.RetryAt != nil, vFact(a))
		if a.Change != nil && a.State == v.Succeeded {
			applied = append(applied, vM{"operationId": a.ID, "stepId": a.StepID, "type": a.Type, "resource": a.Change.Resource.String(), "uid": a.Change.UID, "removed": a.Change.Remove, "undoOf": a.UndoOf})
		}
		vAddIf(&assessments, a.BusinessVerdict != "", vM{"stepId": a.StepID, "iteration": a.Iteration, "reportedBy": a.DecidedBy, "at": a.EndedAt, "verdict": a.BusinessVerdict, "reason": a.DecisionReason, "evidenceRefs": a.EvidenceRefs})
	}
	remIDs, pending := []string{}, []vM{}
	if !r.Finished() && r.Restore == nil {
		for i, s := range r.Plan.Steps {
			if a := workflow.Latest(r, s.ID); !workflow.Done(a) {
				if !full {
					remIDs = append(remIDs, s.ID)
					continue
				}
				p := vM{"stepId": s.ID, "type": s.Action.Type, "needs": workflow.Needs(r.Plan, i)}
				vPut(p, s.Action.Resource().Kind != "", "resource", s.Action.Resource().String())
				if a != nil {
					p["iteration"], p["state"] = a.Iteration, a.State
					vOpt(p, "deadline", a.Deadline)
				}
				pending = append(pending, p)
			}
		}
	}
	if !full {
		vOpt(out, "attempts", facts)
		out["remainingSteps"] = remIDs
		return out
	}
	out["run"], out["nextActions"], out["activeSteps"], out["createdAt"] = r, d.Next, d.Active, r.Created
	out["remaining"], out["recentEvents"] = pending, append([]v.Record{}, r.History[max(0, len(r.History)-8):]...)
	out["attempts"], out["appliedChanges"], out["assessmentHistory"] = facts, applied, assessments
	vOpt(out, "protect", r.Plan.Protect)
	return out
}
func waitingSteps(r *v.Run) []attemptFact {
	steps := []attemptFact{}
	vEach(r.Steps, func(a v.Attempt) { vAddIf(&steps, a.State == v.Waiting && a.Type == "decision", vFact(a)) })
	return steps
}
func (e *Engine) Diagnose(ctx context.Context, who string, t v.Target) (out vM, err error) {
	defer vCatch(&err)
	auth, s := e.vTargetRead(ctx, who, t)
	spec, dig, aerr := e.appSpec(ctx, t)
	return e.diagnose(ctx, who, t, auth, s, spec, dig, aerr)
}
func (e *Engine) diagnose(ctx context.Context, who string, t v.Target, auth policy.Access, s v.TargetState, spec v.Application, digest string, err error) (vM, error) {
	out, tArgs := vM{"target": t, "checkedAt": e.now(), "latestSequence": s.Feed.Sequence}, vM{"namespace": t.Namespace, "app": t.App}
	issues, acts := []diagnosis{}, []invocation{}
	add := func(ok bool, code, why, tool string, args vM) {
		if ok {
			issues = append(issues, diagnosis{Code: code, Recovery: why})
			vAddIf(&acts, tool != "", vInv(tool, vIf(args != nil, args, tArgs), "", ""))
		}
	}
	if r := s.Run; r != nil {
		run := vM{
			"runId": r.ID, "runState": r.State, "finished": r.Finished(), "revision": r.Revision, "control": r.Control, "submittedBy": r.Subject,
			"outcome": deliveryOutcome(r, e.now()), "cursor": cursor(r), "waiting": waitingSteps(r), "blockingOperations": r.Blockers(),
			"recentEvents": r.History[max(0, len(r.History)-5):], "reviews": e.gateReviews(r),
		}
		vOpt(run, "externalTaskId", r.ExternalTaskID, "rollback", r.Restore)
		if x := r.Release; x != nil {
			run["version"], run["result"] = x.Candidate.Version, x.Result
			if x.Incident != nil {
				run["incident"] = *x.Incident
			}
			vOpt(run, "protection", x.Protection)
		}
		out["run"], issues, acts = run, append(issues, e.explain(r)...), append(acts, e.vRunActions(ctx, auth, who, r, nil, true)...)
	}
	if a := s.Approval; a != nil {
		st := approvalStatus(a, e.now())
		out["approvalStatus"] = vM{"status": st, "proposal": a}
		add(st == "Pending", "APPROVAL_PENDING", "Check independent votes and expiry before issuing a managed change.", "approval_get", nil)
	}
	if s.Application != nil {
		out["application"] = s.Application
		add(s.Application.RecoveryRun != "", "RECOVERY_REQUIRED", "Inspect the recovery run and outstanding effects. Do not submit a new version.", "run_context", vM{"runId": s.Application.RecoveryRun})
	}
	add(s.CapacityWarning, "CAPACITY_WARNING", "Review protected versions and storage capacity.", "retention_status", nil)
	if vCan(ctx, auth, who, t, "delivery") {
		q, p := &s.Feed.Webhook, &s.Feed.Incidents
		out["delivery"] = vM{"pending": q.Pending + p.Pending, "deadCount": q.DeadCount + p.DeadCount, "lastError": q.Delivery.LastError, "incidentLastError": p.Delivery.LastError}
		add(p.DeadCount != 0 || p.Delivery.LastError != "", "DELIVERY_DEGRADED", "Check incident delivery and confirm receiver deduplication before retrying.", "webhook_status", vArg(tArgs, "lane", "incident"))
		add(q.DeadCount != 0 || q.Delivery.LastError != "", "DELIVERY_DEGRADED", "Check standard delivery and confirm receiver deduplication before retrying.", "webhook_status", vArg(tArgs, "lane", "standard"))
	}
	if errors.Is(err, store.NotFound) && s.Application == nil {
		out["managed"] = false
	} else if err != nil {
		add(true, "DECLARATION_UNAVAILABLE", "Check the application declaration and authorization.", "app_inspect", nil)
	} else {
		out["managed"] = true
		view, _, ierr := e.inspect(ctx, who, spec, digest, &s)
		out["inspection"] = view
		drifted := ierr == nil && (view.Status == "Drifted" || view.Status == "Unhealthy")
		add(ierr != nil, "OBSERVATION_UNAVAILABLE", "Refresh the live deployment, service and routing evidence.", "app_inspect", nil)
		add(drifted, "STABLE_DRIFT", "Inspect the current repair preview and the blocked reason. Recheck health after any repair.", "app_repair", vM{"mode": "preview", "target": t})
		add(ierr == nil && !drifted && view.Blocked == "NO_STABLE_VERSION", "NO_STABLE_VERSION", "Check the catalog or inspect an adoption baseline.", "app_inspect", nil)
		if s.Application != nil && s.Application.Stable != nil {
			if inspectable(&s) == "" {
				if report, rerr := e.checkArtifacts(ctx, application{spec: spec, digest: digest, state: *s.Application}, ""); rerr != nil {
					add(true, "READINESS_UNKNOWN", "Recheck registry access, versioned configuration and rollback snapshots.", "rollback_readiness", nil)
				} else {
					out["readiness"] = report
					add(!report.Ready, "ARTIFACT_UNAVAILABLE", "Check each image and config status before relying on a fresh pull.", "rollback_readiness", nil)
				}
			} else if s.Readiness != nil && s.Readiness.Generation == s.Application.Generation {
				out["lastReadiness"] = s.Readiness
			}
		}
	}
	out["issues"], out["actions"] = issues, acts
	_, err = e.readAccess(ctx, who, t)
	return vIf(err == nil, out, nil), err
}
func deliveryOutcome(r *v.Run, now time.Time) v.DeliveryOutcome {
	if r.Finished() && r.Release != nil && r.Release.FinalOutcome != nil {
		return *r.Release.FinalOutcome
	}
	out := v.DeliveryOutcome{DeliveryOutcome: "InProgress", BusinessVerdict: "NotEvaluated", ExternalTaskID: r.ExternalTaskID, Recovery: "NotRequired", ResourceVerification: "NotVerified", RequiresAction: len(runWork(r, now)) > 0}
	if r.Finished() {
		out.DeliveryOutcome, out.DurationSeconds = r.State, max(0, int64(r.EndedAt.Sub(r.Created)/time.Second))
	}
	if r.Restore != nil {
		out.RollbackScope, out.Recovery = v.RollbackScope, r.Restore.State
		if r.Restore.State == v.Completed {
			out.Recovery = vIf(r.Finished() && r.State == v.Completed, v.Succeeded, v.Running)
			out.DeliveryOutcome = vIf(out.Recovery == v.Succeeded, "Restored", out.DeliveryOutcome)
		}
	}
	if r.Repair != nil {
		out.RequestedVersion = r.Repair.Preview.StableVersion
		if r.State == v.Completed && r.Finished() {
			out.ResourceVerification, out.DeliveryOutcome, out.StableVersion = "Passed", "Repaired", out.RequestedVersion
		}
	}
	vEach(runLimits(r), func(l v.RollbackLimit) {
		out.RollbackScope, out.ExternalReviewRequired = v.RollbackScope, out.ExternalReviewRequired || !l.ReceiptRecorded || r.Restore != nil
	})
	rel := r.Release
	if rel == nil {
		return out
	}
	out.RollbackScope, out.RequestedVersion, out.DeliveryOutcome = v.RollbackScope, rel.Candidate.Version, vIf(rel.Result != "", rel.Result, out.DeliveryOutcome)
	if rel.Stable != nil {
		out.PreviousVersion, out.StableVersion = rel.Stable.Version, rel.Stable.Version
	}
	out.StableVersion = vIf(rel.PromotedAt != nil && rel.Result != "Restored" || rel.Result == "Adopted", rel.Candidate.Version, out.StableVersion)
	if r.Restore != nil && r.Restore.SourceRunID != "" {
		out.PreviousVersion, out.RequestedVersion, out.StableVersion = rel.Candidate.Version, out.StableVersion, vIf(rel.Result != "Restored", rel.Candidate.Version, out.StableVersion)
	}
	if rel.Incident != nil {
		out.Circuit = rel.Incident.Code
	}
	vEach(r.Steps, func(a v.Attempt) {
		if a.Type == "decision" && a.State == v.Succeeded && a.BusinessVerdict != "" && (a.BusinessVerdict != "Passed" || a.StepID == "review100" && a.Decision == "continue") {
			out.BusinessVerdict, out.VerdictSource = a.BusinessVerdict, "ExternalAgent"
		}
	})
	passed := rel.Result == "Promoted" && r.Finished() && r.State == v.Completed && r.Restore == nil && rel.Incident == nil || rel.Result == "Adopted" && r.Finished() || rel.Result == "Restored" && out.Recovery == v.Succeeded
	out.ResourceVerification = vIf(passed, "Passed", out.ResourceVerification)
	if rel.Result == "RecoveryRequired" {
		out.RequiresAction, out.Recovery = true, vIf(r.Restore == nil, "Required", out.Recovery)
	}
	return out
}
func recordConclusion(state *v.TargetState, now time.Time) {
	if r := state.Run; r != nil && r.Release != nil {
		if !r.Finished() {
			r.Release.FinalOutcome = nil
		} else if r.Release.FinalOutcome == nil {
			o := deliveryOutcome(r, now)
			if state.Application != nil {
				o.StableVersion = ""
				if state.Application.Stable != nil {
					o.StableVersion = state.Application.Stable.Version
				}
			}
			r.Release.FinalOutcome = &o
		}
	}
}
func (e *Engine) CompactReceipt(reply v.Response) v.Response {
	if r := reply.Run; r != nil {
		finished, outcome := r.Finished(), deliveryOutcome(r, e.now())
		reply.Cursor, reply.ExternalTaskID, reply.Archived, reply.Mode, reply.LeaseUntil = cursor(r), r.ExternalTaskID, r.Archived, r.Control.Mode, r.Control.LeaseUntil
		reply.Finished, reply.Outcome, reply.RollbackLimits = &finished, &outcome, runLimits(r)
	}
	reply.Run, reply.Next, reply.Active, reply.Blockers = nil, nil, nil, nil
	return reply
}

// Pending and actionable fleet projections.
func (e *Engine) Pending(ctx context.Context, who string, t *v.Target, after string, limit int) (vM, error) {
	return e.vWorkQuery(ctx, who, t, after, limit, 0, "pending")
}
func (e *Engine) Actionable(ctx context.Context, who string, t *v.Target, after string, limit int, wait time.Duration) (vM, error) {
	return e.vWorkQuery(ctx, who, t, after, limit, wait, "actionable")
}
func (e *Engine) vWorkFor(ctx context.Context, auth policy.Access, who string, t v.Target, s *v.TargetState, view string) []v.PendingWork {
	if view == "actionable" {
		return e.actionable(ctx, auth, who, t, s)
	}
	return e.pendingWork(s)
}
func (e *Engine) vWorkQuery(ctx context.Context, who string, t *v.Target, after string, limit int, wait time.Duration, view string) (out vM, err error) {
	defer vCatch(&err)
	curOK := after == ""
	if !curOK && t == nil {
		if view == "pending" {
			curOK = vValidTargetCursor(after)
		} else if p := strings.SplitN(after, "-", 4); len(p) == 4 && p[0] == "act" && len(p[1]) == 1 && p[1] >= "0" && p[1] <= "3" && len(p[2]) == 19 {
			stamp, serr := strconv.ParseInt(p[2], 10, 64)
			curOK = serr == nil && stamp >= 0 && vValidTargetCursor(p[3])
		}
	}
	limit = vPageArgs(limit, 20, wait, curOK, vIf(view == "actionable", "use an actionable fleet cursor, a valid page size and at most 30 seconds", "pending work uses a fleet target cursor only"))
	if t != nil {
		vDo(workflow.Target(*t))
	}
	read := func(ctx context.Context) (vM, error) {
		if t == nil {
			return e.inboxPage(ctx, who, "", after, limit, view)
		}
		items := []vM{}
		rerr := vTry(func() {
			auth, s := e.vTargetRead(ctx, who, *t, "subscribe")
			work := e.vWorkFor(ctx, auth, who, *t, &s, view)
			vAddIf(&items, len(work) > 0, vM{"target": *t, "pending": work})
		})
		return vIf[vM](rerr == nil, vM{"items": items}, nil), rerr
	}
	if view == "actionable" {
		return e.waitInbox(ctx, after, wait, read)
	}
	return read(ctx)
}
func (e *Engine) pendingWork(s *v.TargetState) (out []v.PendingWork) {
	now := e.now()
	if s.Run == nil || s.Run.Repair == nil || !s.Run.Finished() || s.FailedRepair != "" {
		out = runWork(s.Run, now)
		for i := range out {
			out[i].ExternalTaskID = s.Run.ExternalTaskID
		}
	}
	if a := s.Approval; a != nil {
		st := approvalStatus(a, now)
		vAddIf(&out, st == "Pending" || st == "Approved", v.PendingWork{Type: "approval", Status: st, Digest: a.Digest, Deadline: &a.Deadline})
	}
	if app := s.Application; app != nil {
		vAddIf(&out, app.RecoveryRun != "" && (s.Run == nil || app.RecoveryRun != s.Run.ID), v.PendingWork{Type: "recovery", RunID: app.RecoveryRun, Status: "RecoveryRequired"})
		if x := s.Inspection; x != nil && app.Generation == x.Generation && app.Mode == "active" && x.Mode != "ignore" && (s.Run == nil || s.Run.Finished()) {
			if s.OpenDrift != "" || x.Status == "Drifted" {
				out = append(out, v.PendingWork{Type: "drift", Digest: s.OpenDrift, Status: x.Status, RunID: x.StableRunID, Code: x.Blocked})
			} else if x.Status == "Unhealthy" || x.Status == "Unknown" {
				out = append(out, v.PendingWork{Type: "health", Status: x.Status, RunID: x.StableRunID, Code: x.Blocked})
			}
		}
	}
	return out
}
func runWork(r *v.Run, now time.Time) (out []v.PendingWork) {
	if r == nil {
		return nil
	}
	if r.Finished() {
		vAddIf(&out, r.Release != nil && r.Release.Result == "RecoveryRequired" || r.Restore != nil && r.Restore.State == v.Failed || r.Repair != nil && r.State != v.Completed, v.PendingWork{Type: "recovery", RunID: r.ID, Status: "RecoveryRequired"})
		return out
	}
	vEach(r.Steps, func(a v.Attempt) {
		vAddIf(&out, a.State == v.Unknown, v.PendingWork{Type: "resolution", RunID: r.ID, OperationID: a.ID, StepID: a.StepID, Iteration: a.Iteration, Status: a.State, Code: a.Code})
	})
	if len(out) > 0 || r.Control.Mode == v.Delegated && len(r.Blockers()) > 0 {
		return out
	}
	if r.Control.Mode == v.Suspended || r.Control.Mode == v.Delegated {
		work := v.PendingWork{Type: "intervention", RunID: r.ID, Status: r.Control.Mode, Deadline: r.Control.LeaseUntil, Code: vIf(r.Control.Reason == "delegation expired" || r.Control.LeaseUntil != nil && !now.Before(*r.Control.LeaseUntil), "LEASE_EXPIRED", "")}
		if r.Release != nil && r.Release.Protection != nil && r.Release.Incident == nil && (work.Deadline == nil || r.Release.Protection.Deadline.Before(*work.Deadline)) {
			work.Deadline = &r.Release.Protection.Deadline
		}
		return append(out, work)
	}
	if r.Control.Mode == v.Draining || r.Restore != nil || r.Release != nil && r.Release.Incident != nil {
		return out
	}
	vEach(r.Steps, func(a v.Attempt) {
		vAddIf(&out, openDecision(&a, now), v.PendingWork{Type: "decision", RunID: r.ID, StepID: a.StepID, Iteration: a.Iteration, Status: a.State, Deadline: a.Deadline})
	})
	return out
}
func workKey(w v.PendingWork, t v.Target) string {
	pri, ok := map[string]int{"resolution": 0, "recovery": 0, "intervention": 1, "offer": 1, "drift": 3}[w.Type]
	stamp := int64(1<<63 - 1)
	if w.Deadline != nil {
		stamp = w.Deadline.UnixNano()
	}
	return fmt.Sprintf("act-%d-%019d-%s", vIf(ok, pri, 2), stamp, applicationName(t))
}
func (e *Engine) actionable(ctx context.Context, auth policy.Access, who string, t v.Target, s *v.TargetState) (out []v.PendingWork) {
	can := func(k string) bool { return vCan(ctx, auth, who, t, k) }
	add := func(w v.PendingWork, tool, act string) {
		w.Tool, w.Action = tool, act
		if role := contract.ToolRole(tool); role != "core" {
			w.RequiresRole = role
		}
		out = append(out, w)
	}
	r, now := s.Run, e.now()
	var choices []invocation
	for _, w := range e.pendingWork(s) {
		if w.Type == "approval" {
			a := s.Approval
			if w.Status == "Pending" && a.Subject != who && !hasVoted(a.Votes, who) && can("approve") {
				add(w, "approval_review", "review")
			} else if tool := map[string]string{"release": "release_submit", "adopt": "app_adopt", "repair": "app_repair"}[a.Scope]; tool != "" && w.Status == "Approved" && a.Subject == who && can(a.Scope) && (a.Scope != "release" || can("submit")) && a.Policy.Open(now) {
				add(w, tool, "apply")
			}
			continue
		}
		if w.Type == "drift" || w.Type != "health" && r != nil && r.ID == w.RunID && r.Repair != nil {
			if (w.Type != "drift" || s.Inspection != nil && (s.Inspection.Mode == "approval" || s.Inspection.Mode == "auto")) && can("repair") {
				add(w, "app_repair", "preview")
			}
			continue
		}
		if w.Type == "health" || r == nil || r.ID != w.RunID {
			continue
		}
		if choices == nil {
			choices = e.vRunActions(ctx, auth, who, r, nil, true)
		}
		pick := func(tool, mode, act string) bool {
			ok := slices.ContainsFunc(choices, func(a invocation) bool {
				return a.Tool == tool && (mode == "" || a.Arguments["control"] == mode || slices.Contains(a.Choices, mode))
			})
			if ok && act != "" {
				add(w, tool, act)
			}
			return ok
		}
		switch {
		case w.Type == "resolution":
			pick("run_control", "resolve", "resolve")
		case w.Type == "decision" && pick("run_review", "", ""):
			w.Type = "review"
			add(w, "run_review", "review")
		case assigned(r.Control, now) && r.Control.Assignment.Owner != who:
			if a := r.Control.Assignment; a.OfferedTo == who && pick("run_coordinate", "accept", "") {
				w.Type, w.Deadline = "offer", vIf(w.Deadline == nil || a.Until.Before(*w.Deadline), &a.Until, w.Deadline)
				add(w, "run_coordinate", "accept")
			}
		case r.Control.Holder != who || r.Control.Assignment != nil && !assigned(r.Control, now):
			pick("run_coordinate", "claim", "claim")
		case w.Type == "decision" && pick("run_decide", "continue", "decide"):
		case w.Type == "decision" && pick("release_rollback", "", ""):
			if g := e.gateReview(r, workflow.Latest(r, w.StepID)); g == nil || g.Status != "Pending" {
				add(w, "release_rollback", "rollback")
			}
		default:
			_ = pick("run_control", "handback", "handback") || pick("run_control", "resume", "resume") || pick("release_rollback", "", "rollback")
		}
	}
	slices.SortStableFunc(out, func(a, b v.PendingWork) int { return strings.Compare(workKey(a, t), workKey(b, t)) })
	return out
}

// Run and request discovery listings.
type Summary struct {
	ExternalTaskID string     `json:"externalTaskId,omitempty"`
	RunID          string     `json:"runId"`
	RequestID      string     `json:"requestId,omitempty"`
	Kind           string     `json:"kind,omitempty"`
	Digest         string     `json:"digest,omitempty"`
	OperationID    string     `json:"operationId,omitempty"`
	RunState       string     `json:"runState,omitempty"`
	Target         v.Target   `json:"target"`
	Created        time.Time  `json:"createdAt"`
	Expires        *time.Time `json:"expiresAt,omitempty"`
	State          string     `json:"state"`
	Revision       int        `json:"appliedRevision,omitempty"`
	Cursor         string     `json:"-"`
}
type Page struct {
	Items []Summary `json:"items"`
	Next  string    `json:"next,omitempty"`
}

func (e *Engine) List(ctx context.Context, who, kind, after string, limit int, t *v.Target) (Page, error) {
	return e.ListByTask(ctx, who, kind, after, limit, t, "", "")
}
func (e *Engine) ListView(ctx context.Context, who, kind, after string, limit int, t *v.Target, view string) (Page, error) {
	return e.ListByTask(ctx, who, kind, after, limit, t, view, "")
}
func (e *Engine) ListByTask(ctx context.Context, who, kind, after string, limit int, t *v.Target, view, external string) (res Page, err error) {
	defer vCatch(&err)
	vNeed(external == "" || externalTaskPattern.MatchString(external), v.Err(400, "INVALID_ARGUMENT", "invalid externalTaskId"))
	vNeed(view == "" || kind == store.Requests && (view == "unresolved" || view == "recent"), v.Err(400, "INVALID_ARGUMENT", "unknown request view"))
	if view != "" && after != "" {
		_, e1 := strconv.ParseUint(vIf(len(after) == 63, after[:18], ""), 10, 64)
		_, e2 := hex.DecodeString(vIf(len(after) == 63, after[23:], "z"))
		vNeed(len(after) == 63 && after[18:23] == ".req-" && e1 == nil && e2 == nil, v.Err(400, "INVALID_PAGE", "use the returned request cursor"))
	}
	res = Page{Items: []Summary{}}
	vNeed(kind == store.Runs || kind == store.Requests, store.NotFound)
	limit, auth := vPageArgs(limit, 30, 0, true, "limit must be in 1..100"), vOK(policy.Snapshot(ctx, e.Policy))
	allowed := map[v.Target]bool{}
	var active map[v.Target]*vTargetSnap
	res.Items, res.Next = vWalkPage(e, ctx, kind, after, limit, func(s Summary) string { return s.Cursor }, func(row store.Record, p *orderedPage[Summary]) {
		if view == "" && !p.accepts(row.Name) {
			return
		}
		var item Summary
		if kind == store.Requests {
			req, st := vDec[v.Request, v.RequestState](row)
			if req.Subject != who {
				return
			}
			cur := vIf(view != "", strconv.FormatInt(999999999999999999-req.Received.UnixMicro(), 10)+"."+row.Name, row.Name)
			item = Summary{ExternalTaskID: req.ExternalTaskID, RunID: req.RunID, RequestID: req.ID, Kind: req.Command.Kind, Digest: req.Digest, OperationID: st.OperationID, Target: req.Target, Created: req.Received, Expires: &req.Expires, State: vIf(st.State != "", st.State, "Pending"), Cursor: cur}
		} else {
			var run releaseView
			vDo(row.Decode(nil, &run))
			if run.ID == "" {
				return
			}
			item = Summary{ExternalTaskID: run.ExternalTaskID, RunID: run.ID, Target: run.Target, Created: run.Created, State: run.State, Revision: run.Revision, Cursor: row.Name}
		}
		if view != "" && !p.accepts(item.Cursor) || external != "" && item.ExternalTaskID != external || t != nil && item.Target != *t {
			return
		}
		if _, seen := allowed[item.Target]; !seen {
			allowed[item.Target] = vCanTarget(ctx, auth, who, item.Target, "read")
		}
		if !allowed[item.Target] {
			return
		}
		if view == "unresolved" && item.State != "Pending" {
			if item.State != "Applied" || item.RunID == "" {
				return
			}
			if active == nil {
				active = map[v.Target]*vTargetSnap{}
				visit := func(r store.Record) {
					if r.Name != watermark {
						rt := vDecSpec[v.Target](r)
						vNeed(r.Name == rt.ID() && (t == nil || rt == *t), errors.New("target identity mismatch"))
						active[rt] = e.vTargetSnap(r, rt)
					}
				}
				if t == nil {
					vDo(e.vWalk(ctx, store.Targets, visit))
				} else if r, gerr := e.DB.Get(ctx, store.Targets, t.ID()); vNoNF(gerr) {
					visit(r)
				}
			}
			snap := active[item.Target]
			if snap == nil {
				return
			}
			if r := snap.state.Run; r != nil && r.ID == item.RunID && (!r.Finished() || r.Restore != nil && r.Restore.State == v.Failed || r.Repair != nil && snap.state.FailedRepair != "") {
				item.RunState = r.State
			} else if snap.state.Application != nil && snap.state.Application.RecoveryRun == item.RunID {
				item.RunState = "RecoveryRequired"
			} else {
				return
			}
		}
		p.add(item)
	})
	return res, nil
}

// Fast typed change stamping, watches, cursors, and streaming.
func vTimeEq(a, b *time.Time) bool      { return a == b || a != nil && b != nil && a.Equal(*b) }
func vPtrEq[T comparable](a, b *T) bool { return a == b || a != nil && b != nil && *a == *b }
func vValEq(a, b any) bool {
	switch a.(type) {
	case string, bool, float64, int, int64, nil:
		return a == b
	}
	return reflect.DeepEqual(a, b)
}
func vAttemptEq(a, b *v.Attempt) bool {
	if a.ID != b.ID || a.StepID != b.StepID || a.Type != b.Type || a.State != b.State || a.Iteration != b.Iteration || a.Number != b.Number || a.Revision != b.Revision || a.Epoch != b.Epoch || a.ChangedAt != b.ChangedAt || a.Actor != b.Actor || a.Manual != b.Manual || a.Sent != b.Sent || a.Retryable != b.Retryable || a.Code != b.Code || a.Message != b.Message || a.Evidence != b.Evidence || a.PolicyVersion != b.PolicyVersion || a.TemplateDigest != b.TemplateDigest || a.ObservedUID != b.ObservedUID || a.RequestName != b.RequestName || a.UndoOf != b.UndoOf || a.OnFailure != b.OnFailure || a.Decision != b.Decision || a.DecidedBy != b.DecidedBy || a.DecisionReason != b.DecisionReason || a.BusinessVerdict != b.BusinessVerdict || !a.StartedAt.Equal(b.StartedAt) || !vTimeEq(a.EndedAt, b.EndedAt) || !vTimeEq(a.Deadline, b.Deadline) || !vTimeEq(a.RetryAt, b.RetryAt) || !slices.Equal(a.EvidenceRefs, b.EvidenceRefs) || !maps.EqualFunc(a.Result, b.Result, vValEq) || (a.Change == nil) != (b.Change == nil) || (a.Job == nil) != (b.Job == nil) || (a.Review == nil) != (b.Review == nil) {
		return false
	}
	if ac, bc := a.Change, b.Change; ac != nil && (ac.Resource != bc.Resource || ac.UID != bc.UID || ac.ResourceVersion != bc.ResourceVersion || ac.Created != bc.Created || ac.Container != bc.Container || ac.Remove != bc.Remove || ac.CreatedDigest != bc.CreatedDigest || ac.Marker != bc.Marker || !vPtrEq(ac.Drain, bc.Drain) || !maps.EqualFunc(ac.Before, bc.Before, vValEq) || !maps.EqualFunc(ac.After, bc.After, vValEq)) {
		return false
	}
	if aj, bj := a.Job, b.Job; aj != nil && (aj.Effect != bj.Effect || aj.Name != bj.Name || aj.UID != bj.UID || aj.ScriptDigest != bj.ScriptDigest || aj.Template != bj.Template || aj.Interpreter != bj.Interpreter || aj.Direct != bj.Direct || aj.Image != bj.Image || aj.Identity != bj.Identity || aj.Pod != bj.Pod || aj.PodUID != bj.PodUID || !vPtrEq(aj.ExitCode, bj.ExitCode) || aj.CancelRequested != bj.CancelRequested || aj.Stopped != bj.Stopped || aj.Terminal != bj.Terminal || aj.PodsObserved != bj.PodsObserved || aj.CancelError != bj.CancelError || aj.RequireEvidence != bj.RequireEvidence || !vTimeEq(aj.LastObserved, bj.LastObserved)) {
		return false
	}
	return a.Review == nil || reflect.DeepEqual(a.Review, b.Review)
}
func stampChanges(old, r *v.Run) bool {
	if r == nil {
		return false
	}
	if old == nil || old.ID != r.ID {
		r.Sequence = 1
		for i := range r.Steps {
			r.Steps[i].ChangedAt = 1
		}
		return true
	}
	changed := len(old.Steps) != len(r.Steps) || old.State != r.State || old.Revision != r.Revision || old.Sequence != r.Sequence || old.Control.Epoch != r.Control.Epoch || old.Control.Mode != r.Control.Mode || old.Control.Holder != r.Control.Holder || len(old.History) != len(r.History) || (old.EndedAt == nil) != (r.EndedAt == nil)
	for i := range r.Steps {
		if i >= len(old.Steps) || !vAttemptEq(&old.Steps[i], &r.Steps[i]) {
			changed, r.Steps[i].ChangedAt = true, old.Sequence+1
		}
	}
	if !changed {
		oa, ob := *old, *r
		oa.Steps, ob.Steps = nil, nil
		if reflect.DeepEqual(&oa, &ob) {
			return false
		}
	}
	r.Sequence = old.Sequence + 1
	return true
}

type runWatch struct {
	changed chan struct{}
	count   int
}

func (e *Engine) watch(id string) (<-chan struct{}, func()) {
	e.watchMu.Lock()
	defer e.watchMu.Unlock()
	if e.watchers == nil {
		e.watchers = map[string]*runWatch{}
	}
	w := e.watchers[id]
	if w == nil {
		w = &runWatch{changed: make(chan struct{})}
		e.watchers[id] = w
	}
	w.count++
	return w.changed, func() {
		e.watchMu.Lock()
		defer e.watchMu.Unlock()
		if w.count--; w.count == 0 && e.watchers[id] == w {
			delete(e.watchers, id)
		}
	}
}
func (e *Engine) broadcast(id string) {
	e.watchMu.Lock()
	defer e.watchMu.Unlock()
	if w := e.watchers[id]; w != nil {
		close(w.changed)
		delete(e.watchers, id)
	}
}
func cursor(r *v.Run) string { return fmt.Sprintf("%s.%d.%t", r.ID, r.Sequence, r.Archived) }
func parseCursor(r *v.Run, token string) int64 {
	if token == "" {
		return -1
	}
	p, invalid := strings.Split(token, "."), v.Err(400, "INVALID_CURSOR", "cursor must come from the same run")
	vNeed(len(p) == 3 && p[0] == r.ID && (p[2] == "false" || p[2] == "true" && r.Archived), invalid)
	n, err := strconv.ParseInt(p[1], 10, 64)
	vNeed(err == nil && n >= 0 && n <= r.Sequence && strconv.FormatInt(n, 10) == p[1], invalid)
	vNeed(n >= r.HistoryFloor, v.Err(410, "CURSOR_EXPIRED", "control history rotated, reload run_context before continuing"))
	return n
}

type Delta struct {
	ExternalTaskID string             `json:"externalTaskId,omitempty"`
	Reason         string             `json:"reason"`
	Outcome        *v.DeliveryOutcome `json:"outcome,omitempty"`
	RunID          string             `json:"runId"`
	Cursor         string             `json:"cursor"`
	Changed        bool               `json:"changed"`
	TimedOut       bool               `json:"timedOut"`
	Finished       bool               `json:"finished"`
	Archived       bool               `json:"archived,omitempty"`
	State          string             `json:"runState"`
	Revision       int                `json:"appliedRevision"`
	Epoch          int64              `json:"controlEpoch"`
	Control        *v.Control         `json:"control,omitempty"`
	Events         []v.Record         `json:"events"`
	Attempts       []attemptFact      `json:"attempts"`
	Rollback       *v.Restore         `json:"rollback,omitempty"`
}

func (e *Engine) Changes(ctx context.Context, who, id, after string, wait time.Duration) (Delta, error) {
	return e.Watch(ctx, who, id, after, wait, "")
}
func (e *Engine) Watch(ctx context.Context, who, id, after string, wait time.Duration, until string) (Delta, error) {
	_, d, err := e.awaitSnapshot(ctx, who, id, after, wait, until, false)
	return d, err
}
func (e *Engine) awaitSnapshot(ctx context.Context, who, id, after string, wait time.Duration, until string, full bool) (finalRun *v.Run, finalOut Delta, err error) {
	defer vCatch(&err)
	vNeed(contract.ValidUntil(until), v.Err(400, "INVALID_ARGUMENT", "unknown watch condition"))
	vNeed(wait >= 0 && wait <= 30*time.Second, v.Err(400, "INVALID_WAIT", "wait must be at most 30 seconds"))
	filtered, ctx := until != "" && until != "change", store.Polling(ctx)
	if _, terr := e.runTarget(ctx, id); terr != nil {
		vDo(e.runReadError(ctx, who, id, terr))
	}
	readOnly := !full && !filtered && (after != "" || wait > 0)
	vDo(e.vPollWait(ctx, id, wait, 3*time.Second, func(ctx context.Context, final bool) (stop bool, perr error) {
		defer vCatch(&perr)
		r := e.vReadRun(ctx, who, id, readOnly)
		vDo(e.readable(ctx, who, r.Target))
		if after == "" && wait > 0 {
			after = cursor(r)
		}
		seq, cur := parseCursor(r, after), cursor(r)
		out := Delta{RunID: id, ExternalTaskID: r.ExternalTaskID, Cursor: cur, Changed: cur != after, Finished: r.Finished(), Archived: r.Archived, State: r.State, Revision: r.Revision, Epoch: r.Control.Epoch, Reason: "unchanged", Events: []v.Record{}, Attempts: []attemptFact{}}
		if r.Finished() {
			out.Reason = "finished"
		} else if !filtered && out.Changed {
			out.Reason = "change"
		} else if filtered {
			for _, work := range runWork(r, e.now()) {
				if kind := vIf(work.Type == "decision", "decision", "intervention"); until == "action" || until == kind {
					out.Reason = kind
					break
				}
			}
		}
		if out.Reason == "unchanged" && !final {
			return false, nil
		}
		if wait > 0 && out.Reason == "unchanged" {
			out.TimedOut, out.Reason = true, "timeout"
		}
		if !full {
			if filtered || out.Changed || r.Finished() {
				outcome := deliveryOutcome(r, e.now())
				out.Outcome = &outcome
			}
			if out.Changed {
				out.Control, out.Rollback = &r.Control, vSlimRestore(r.Restore)
				vEach(r.Steps, func(s v.Attempt) { vAddIf(&out.Attempts, s.ChangedAt > seq, vFact(s)) })
				vEach(r.History, func(ev v.Record) { vAddIf(&out.Events, ev.Sequence > seq, ev) })
			}
		}
		finalRun, finalOut = r, out
		return true, nil
	}))
	return finalRun, finalOut, nil
}
