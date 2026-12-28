package controller

import (
	"context"
	"errors"
	"slices"
	"strings"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/contract"
	"agentcd/internal/policy"
	"agentcd/internal/store"
	"agentcd/internal/workflow"
)

type applicationDriver interface {
	VerifyGate(context.Context, *v.Run) error
	ReuseConfig(context.Context, v.Target, v.Artifact) (bool, error)
	CheckStable(context.Context, v.Application, v.VersionRef) error
	GatewayStatus(context.Context, v.Target, string) error
}

type application struct {
	limits       []v.RollbackLimit
	historyFloor string
	catalog      []v.Registration
	spec         v.Application
	digest       string
	state        v.ApplicationState
	current      *releaseView
	targetRecord store.Record
	auth         policy.Access
}

func applicationName(t v.Target) string { return t.Namespace + "." + t.App }
func (e *Engine) appSpec(ctx context.Context, t v.Target) (v.Application, string, error) {
	row, err := e.DB.Get(ctx, store.Applications, applicationName(t))
	if err != nil {
		return v.Application{}, "", err
	}
	return decodeApp(row, t)
}

func decodeApp(row store.Record, t v.Target) (v.Application, string, error) {
	var app v.Application
	if contract.Strict(row.Spec, &app) != nil || app.Target != t {
		return app, "", v.Err(422, "INVALID_APPLICATION", "invalid application declaration for %s", t)
	}
	if len(app.Versions) > workflow.MaxVersions {
		return app, "", workflow.Invalid("too many static versions")
	}
	if err := workflow.Application(app); err != nil {
		return app, "", err
	}
	app.Risk = workflow.EffectiveRisk(app)
	return app, v.Digest([]any{row.UID, app}), nil
}
func (e *Engine) application(ctx context.Context, who string, t v.Target) (application, error) {
	a, err := e.applicationHead(ctx, who, t)
	if err == nil {
		err = a.attachCatalog(a.catalog)
	}
	return a, err
}

func (e *Engine) applicationHead(ctx context.Context, who string, t v.Target) (application, error) {
	var a application
	if err := workflow.Target(t); err != nil {
		return a, err
	}
	var err error
	a.auth, err = e.readAccess(ctx, who, t)
	if err != nil {
		return a, err
	}
	a.spec, a.digest, err = e.appSpec(ctx, t)
	if errors.Is(err, store.NotFound) {
		return a, v.Err(404, "APP_NOT_FOUND", "no application is registered for %s", t)
	}
	if err != nil {
		return a, err
	}
	err = e.loadApplicationState(ctx, &a, store.TargetIndex{})
	return a, err
}

// Read just the head on list, describe, history and planning paths. Environment
// inspection can decode the complete run from this same target snapshot.
func (e *Engine) loadApplicationState(ctx context.Context, a *application, index store.TargetIndex) error {
	t := a.spec.Target
	a.state.Mode = "active"
	id := t.ID()
	if _, present := index.Versions[id]; index.Complete && !present {
		return nil
	}
	rec, err := e.DB.Get(ctx, store.Targets, id)
	if errors.Is(err, store.NotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	var st struct {
		RollbackLimits []v.RollbackLimit   `json:"rollbackLimits"`
		HistoryFloor   string              `json:"historyFloor"`
		PinHistory     v.PinHistory        `json:"pinHistory"`
		Catalog        []v.Registration    `json:"catalog,omitempty"`
		Application    *v.ApplicationState `json:"application"`
		Run            *releaseView        `json:"run"`
	}
	if err = decodeTarget(rec, t, &st); err != nil {
		return err
	}
	if st.Run != nil && st.Run.Target != t {
		return errors.New("current run target mismatch")
	}
	if st.Application != nil {
		a.state = *st.Application
	}
	if st.PinHistory.Count != 0 && len(a.spec.Versions) > 0 {
		ix, err := e.pinIndex(ctx, t, st.PinHistory)
		if err != nil {
			return err
		}
		if err = ix.validate(a.spec); err != nil {
			return err
		}
	}
	a.limits = st.RollbackLimits
	a.historyFloor = st.HistoryFloor
	a.catalog = st.Catalog
	a.targetRecord = rec
	a.current = st.Run
	return nil
}
func (a *application) busy() bool { return a.current != nil && a.current.EndedAt == nil }

func (a application) appDigest() string { return v.Digest([]any{a.digest, a.state}) }
func (a application) idleSlot() v.Slot {
	if a.state.Stable != nil && a.state.Stable.Slot == a.spec.Slots[0] {
		return a.spec.Slots[1]
	}
	return a.spec.Slots[0]
}
func (a *application) summary() map[string]any {
	r := a.current
	out := map[string]any{"target": a.spec.Target, "state": a.state, "appDigest": a.appDigest(), "strategy": a.spec.Strategy, "nextSlot": a.idleSlot()}
	if len(a.limits) > 0 {
		out["rollbackScope"] = v.RollbackScope
		out["rollbackLimits"] = a.limits
	}
	if a.busy() {
		out["activeRunId"] = r.ID
		out["runState"] = r.State
		if r.Release != nil && r.Release.Protection != nil {
			out["protection"] = r.Release.Protection
		}
	}
	return out
}

func (e *Engine) Applications(ctx context.Context, who, after string, limit int) (map[string]any, error) {
	if limit == 0 {
		limit = 30
	}
	if limit < 1 || limit > contract.MaxPageSize {
		return nil, v.Err(400, "INVALID_PAGE", "invalid page size")
	}
	auth, err := policy.Snapshot(ctx, e.Policy)
	if err != nil {
		return nil, err
	}
	type candidate struct {
		target v.Target
		row    store.Record
	}
	page := newOrderedPage(after, limit, func(c candidate) string { return c.row.Name })
	err = store.Walk(ctx, e.DB, store.Applications, func(row store.Record) error {
		if !page.accepts(row.Name) {
			return nil
		}
		ns, app, ok := strings.Cut(row.Name, ".")
		if !ok {
			return nil
		}
		t := v.Target{Namespace: ns, App: app}
		if workflow.Target(t) != nil {
			return nil
		}
		if _, err := auth.Check(ctx, who, t, v.Action{Type: "read"}); err != nil {
			var denied *v.Error
			if errors.As(err, &denied) && denied.Status == 403 {
				return nil
			}
			return err
		}
		page.add(candidate{target: t, row: row})
		return nil
	})
	if err != nil {
		return nil, err
	}
	out := map[string]any{}
	selected, next := page.result()
	if next != "" {
		out["next"] = next
	}
	items := make([]map[string]any, 0, len(selected))
	// Catalogs often contain many declarations that have never been
	// released. Avoid one 404 per declaration, only on this read-only path.
	names := make([]string, len(selected))
	for i, c := range selected {
		names[i] = c.target.ID()
	}
	index := store.IndexTargets(ctx, e.DB, names)
	for _, c := range selected {
		t := c.target
		spec, digest, err := decodeApp(c.row, t)
		if err != nil {
			var fault *v.Error
			if errors.As(err, &fault) && fault.Status == 422 {
				items = append(items, map[string]any{"target": t, "error": fault})
				continue
			}
			return nil, err
		}
		a := application{spec: spec, digest: digest}
		if err = e.loadApplicationState(ctx, &a, index); err != nil {
			return nil, err
		}
		items = append(items, a.summary())
	}
	out["items"] = items
	return out, nil
}

func (e *Engine) ApplicationView(ctx context.Context, who string, t v.Target, view string) (map[string]any, error) {
	if view == "diagnosis" {
		return e.Diagnose(ctx, who, t)
	}
	a, err := e.application(ctx, who, t)
	if err != nil {
		return nil, err
	}
	out := a.summary()
	all := view == "" || view == "all"
	if !all && view != "summary" && view != "permissions" && view != "live" {
		return nil, v.Err(400, "INVALID_ARGUMENT", "unknown application view")
	}
	app := a.spec
	out["artifactPolicy"] = app.ArtifactPolicy
	out["approval"] = app.Approval
	out["windowOpen"] = app.Approval.Open(e.now())
	if all || view == "summary" {
		app.Versions = slices.Clone(app.Versions)
		// Expose only references and digests. Values are part of the authorized plan.
		for i := range app.Versions {
			app.Versions[i].Config = nil
		}
		if app.ArtifactSource != nil {
			src := *app.ArtifactSource
			src.Config = nil
			app.ArtifactSource = &src
		}
		out["application"] = app
		if !all {
			return out, nil
		}
	}
	auth := a.auth
	out["risk"] = app.Risk
	if all || view == "permissions" {
		allowed := []string{}
		for _, kind := range []string{"read", "subscribe", "propose", "approve", "coordinate", "delivery", "repair", "register", "adopt", "manage", "release", "submit", "decide", "control", "takeover", "handback", "pause", "resume", "cancel", "rollback", "rollbackCreated", "operation"} {
			if _, err = auth.Check(ctx, who, t, v.Action{Type: kind}); err == nil {
				allowed = append(allowed, kind)
			}
		}
		out["grants"] = allowed
		out["managedPlan"] = true
		out["constraints"] = "Use release_plan and release_submit. No direct workload writes, gate skipping or plan replacement. Exact resource and restore permissions are checked by release_plan."
		out["canSubscribe"] = slices.Contains(allowed, "subscribe")
		out["patrol"] = workflow.EffectivePatrol(app.Patrol)
		out["retention"] = workflow.EffectiveRetention(app.Retention)
		out["canRegister"] = a.state.Mode == "active" && app.ArtifactSource != nil && slices.Contains(allowed, "register")
		out["canAdoptPlan"] = a.canAdopt() && slices.Contains(allowed, "adopt")
		out["canPlan"] = a.state.Mode == "active" && a.state.RecoveryRun == "" && !a.busy() && slices.Contains(allowed, "submit") && slices.Contains(allowed, "release")
		out["rules"], err = policy.Describe(auth, who, t)
		if err != nil || !all {
			return out, err
		}
	}
	var status v.TargetState
	if err = a.targetRecord.Decode(nil, &status); err != nil {
		return nil, err
	}
	live, inspection, err := e.liveTarget(ctx, t, status.Run)
	if err != nil {
		return nil, err
	}
	if status.Readiness != nil && status.Readiness.Generation == a.state.Generation {
		out["lastReadiness"] = status.Readiness
	}
	if status.Inspection != nil && status.Application != nil && status.Inspection.Generation == status.Application.Generation {
		out["lastInspection"] = status.Inspection
	}
	out["live"] = live["live"]
	candidates, err := e.adoptionCandidates(ctx, who, a)
	if err != nil {
		return nil, err
	}
	if candidates != nil {
		out["adoptionCandidates"] = candidates
	}
	out["slots"], out["service"], out["previewService"] = app.Slots, app.Service, app.PreviewService
	if drift, ok := live["drift"]; ok {
		out["drift"] = drift
	}
	d, ok := e.Driver.(applicationDriver)
	if !ok {
		return nil, v.Err(422, "UNSUPPORTED_EXECUTOR", "application inspection requires a lifecycle executor")
	}
	if app.Route != nil {
		out["route"] = app.Route
		err = d.GatewayStatus(ctx, t, app.Route.Gateway)
		out["gatewayReady"] = err == nil
		if err != nil {
			out["gatewayIssue"] = safe(err)
		}
	}
	if a.state.Stable != nil && !a.busy() {
		err = inspection.CheckStable(ctx, app, *a.state.Stable)
		out["stableVerified"] = err == nil
		if err != nil {
			out["stableIssue"] = safe(err)
		}
	}
	if all {
		out["diagnosis"], err = e.diagnose(ctx, who, t, a.auth, status, a.spec, a.digest, nil)
		if err != nil {
			return nil, err
		}
	}
	return out, nil
}
