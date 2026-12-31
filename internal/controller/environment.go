package controller

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"slices"

	v "agentcd/api/v1alpha1"
	ct "agentcd/internal/contract"
	"agentcd/internal/policy"
	"agentcd/internal/store"
	"agentcd/internal/workflow"
)

type environmentDriver interface {
	EnvironmentObject(context.Context, v.Target, v.EnvironmentResource, bool) (string, error)
	EnvironmentRetentions(context.Context, v.Target, []v.EnvironmentResource) (map[v.Resource]bool, error)
}

type environmentAdmission interface {
	PreviewApplication(context.Context, string, json.RawMessage, store.Record) error
}

func environmentDigest(p v.EnvironmentPreview, actor string) string {
	p.PreviewDigest = ""
	// The proposer and human executor must review the same immutable inventory.
	// Their individual policy versions are checked again at consumption.
	if p.Action == "bundleUninstall" {
		actor, p.PolicyVersion = "", ""
	}
	return v.Digest([]any{actor, p})
}

func (e *Engine) environmentState(ctx context.Context, t v.Target, action string, s v.TargetState) string {
	removingBundle := ct.OneOf(action, "bundleDetach", "bundleUninstall")
	if !removingBundle {
		_, bundle := ct.Must2(e.getOpt(ctx, store.Bundles, bundleName(t)))
		fail(bundle || s.Bundle != nil, 409, "BUNDLE_TARGET", "select bundleDetach or bundleUninstall for a ManifestBundle")
	}
	reviewing := action == "bundleUninstall" && s.Approval != nil && s.Approval.Scope == action
	fail(s.Run != nil && (!s.Run.Finished() || len(s.Run.Blockers()) != 0 || s.Run.Control.Mode == v.Draining) ||
		!reviewing && ct.OneOf(approvalStatus(s.Approval, e.now()), "Pending", "Approved") || len(s.AdoptionClaims) != 0,
		409, "TARGET_BUSY", "finish active work and pending reviews first")
	if removingBundle {
		e.checkBundleTarget(ctx, t, &s)
		return v.Digest([]any{s.Bundle, s.Catalog})
	}
	if action == "provision" {
		fail(s.Application != nil || len(s.Catalog) != 0, 409, "APP_EXISTS", "target has application state")
	} else {
		fail(s.Application == nil || s.Application.Mode != "archived" || s.Application.RecoveryRun != "",
			409, "ARCHIVE_REQUIRED", "finish recovery and archive the application first")
	}
	return v.Digest([]any{s.Application, s.Catalog, s.Approval})
}

// EnvironmentPlan reads a policy snapshot and returns only identities and
// digests. Templates and live Kubernetes payloads stay in the control namespace.
func (e *Engine) EnvironmentPlan(ctx context.Context, actor string, in v.Input) (p v.EnvironmentPreview, err error) {
	defer ct.Catch(&err)
	inv(in.Target == nil, "target required")
	t := *in.Target
	ct.Check(workflow.Target(t))
	auth := ct.Must(e.readAccess(ctx, actor, t))
	action := in.EnvironmentAction
	g, grantErr := auth.Check(ctx, actor, t, v.Action{Type: action})
	if grantErr != nil && action == "bundleUninstall" && in.Mode == "preview" {
		g, grantErr = auth.Check(ctx, actor, t, v.Action{Type: "propose"})
	}
	ct.Check(grantErr)
	_, s, err := e.target(ctx, t, false)
	if !errors.Is(err, store.NotFound) {
		ct.Check(err)
	}
	p = v.EnvironmentPreview{Target: t, Action: action, Template: in.EnvironmentTemplate, Allowed: true,
		PolicyVersion: g.Version, StateDigest: e.environmentState(ctx, t, action, s), Resources: []v.EnvironmentResource{}}
	if ct.OneOf(action, "bundleDetach", "bundleUninstall") {
		e.planBundleExit(ctx, &p, s.Bundle)
		p.PreviewDigest = environmentDigest(p, actor)
		return p, nil
	}
	row, exists := ct.Must2(e.getOpt(ctx, store.Applications, applicationName(t)))
	var declaration json.RawMessage
	if action == "provision" {
		fail(exists, 409, "APP_EXISTS", "application already exists")
		app, ver := ct.Must2(policy.EnvironmentApplication(auth, actor, t, p.Template))
		declaration = app
		p.ApplicationDigest, p.PolicyVersion = v.Digest(app), ver
	} else {
		fail(!exists, 404, "NOT_FOUND", "application declaration not found")
		fail(row.DeletionBlocked, 409, "RESOURCE_BUSY", "declaration has a finalizer, owner or pending deletion")
		app := ct.Must(e.decodeAppEnt(row, t))
		fail(action == "uninstall" && app.spec.Autoscaling != nil, 409, "AUTOSCALER_ACTIVE", "detach or retire the external autoscaler first")
		p.DeclarationUID, p.ApplicationDigest = row.UID, app.digest
	}
	if db, ok := e.DB.(environmentAdmission); ok {
		ct.Check(db.PreviewApplication(ctx, applicationName(t), declaration, row))
	}
	ct.Check(e.walk(ctx, store.Bindings, func(rec store.Record) {
		b, bs := dec[v.Binding, v.BindingState](rec)
		if b.Target != t {
			return
		}
		fail(action == "provision", 409, "OWNERSHIP_CONFLICT", "target still has resource bindings")
		fail(rec.DeletionBlocked, 409, "RESOURCE_BUSY", "binding has a finalizer, owner or pending deletion")
		r := b.Resource
		fail(rec.UID == "" || rec.Name != r.BindingName(t.Namespace), 409, "OWNERSHIP_CONFLICT", "inconsistent binding for %s", r)
		item := v.EnvironmentResource{Resource: r, BindingUID: rec.UID, BindingDigest: v.Digest(bs), UID: bs.UID, Operation: "retain"}
		if action == "uninstall" && bs.Created && bs.UID != "" && ct.OneOf(r.Kind, "Deployment", "Service", "HTTPRoute", "Ingress", "ConfigMap") {
			item.Operation = "delete"
			item.LiveDigest = e.environmentObject(ctx, auth, actor, t, item, false)
			if item.LiveDigest == "" {
				item.Operation = "absent"
			}
		}
		p.Resources = append(p.Resources, item)
	}))
	if action == "uninstall" {
		retain := e.environmentRetentions(ctx, t, p.Resources)
		for i, item := range p.Resources {
			if retain[item.Resource] {
				p.Resources[i].Operation = "retain"
			}
		}
	}
	order := map[string]int{"HTTPRoute": 1, "Ingress": 1, "Service": 2, "Deployment": 3, "ConfigMap": 4}
	slices.SortFunc(p.Resources, func(a, b v.EnvironmentResource) int {
		return cmp.Or(cmp.Compare(order[a.Resource.Kind], order[b.Resource.Kind]), cmp.Compare(a.Resource.Kind, b.Resource.Kind), cmp.Compare(a.Resource.Name, b.Resource.Name))
	})
	fail(v.Size(p) > 128<<10, 422, "STATE_LIMIT", "environment inventory too large")
	p.PreviewDigest = environmentDigest(p, actor)
	return p, nil
}

func (e *Engine) environmentRetentions(ctx context.Context, t v.Target, items []v.EnvironmentResource) map[v.Resource]bool {
	if !slices.ContainsFunc(items, func(i v.EnvironmentResource) bool { return i.Operation == "delete" }) {
		return nil
	}
	d, ok := e.Driver.(environmentDriver)
	fail(!ok, 422, "UNSUPPORTED", "the driver does not support uninstall")
	return ct.Must(d.EnvironmentRetentions(ctx, t, items))
}

func (e *Engine) environmentObject(ctx context.Context, auth policy.Access, actor string, t v.Target, item v.EnvironmentResource, remove bool) string {
	ct.Must(auth.Check(ctx, actor, t, v.Action{Type: "uninstall", ResourceKind: item.Resource.Kind, Name: item.Resource.Name}))
	d, ok := e.Driver.(environmentDriver)
	fail(!ok, 422, "UNSUPPORTED", "the driver does not support uninstall")
	return ct.Must(d.EnvironmentObject(ctx, t, item, remove))
}

func (e *Engine) transitionEnvironment(ctx context.Context, s *v.TargetState, req v.Request, r *v.Run) {
	p, in := req.Environment, req.Command.Input
	fail(p == nil || p.Target != req.Target || p.Action != in.EnvironmentAction || p.Template != in.EnvironmentTemplate ||
		!p.Allowed || p.PreviewDigest != in.PreviewDigest || environmentDigest(*p, req.Subject) != in.PreviewDigest ||
		e.environmentState(ctx, req.Target, p.Action, *s) != p.StateDigest, 409, "PREVIEW_STALE", "environment changed since preview")
	// Keep the event stream, audit history and recovery cutoffs across recycling.
	if p.Action == "bundleUninstall" {
		fail(p.BundleApproval == nil || !p.BundleApproval.RequireHuman || p.BundleApproval.Required() == 0, 409, "APPROVAL_REQUIRED", "bundle uninstall requires human review")
		r.Approval = ct.Must(e.consumeApproval(ctx, *p.BundleApproval, req, s))
	}
	s.Bundle = nil
	s.Application, s.Approval, s.Catalog, s.Readiness, s.IdleSlot, s.Inspection = nil, nil, nil, nil, nil, nil
	s.OpenDrift, s.FailedRepair, s.CapacityWarning = "", "", false
	s.PinHistory, s.ExternalPins = v.PinHistory{}, nil
	s.Run, r.Plan.Steps = r, []v.Step{}
	r.Event(e.now(), req.Subject, p.Action, req.ID, p.PreviewDigest)
	workflow.End(r, v.Completed, e.now())
}

// The reviewed inventory lives on the immutable ChangeRequest. After a crash
// an already removed object or binding is a no-op. A replacement is never
// inferred to belong to the same operation just because its name matches.
func (e *Engine) commitEnvironment(ctx context.Context, req v.Request, prior v.TargetState) {
	p, t, actor := req.Environment, req.Target, req.Subject
	auth := ct.Must(e.readAccess(ctx, actor, t))
	name := applicationName(t)
	fail(e.environmentState(ctx, t, p.Action, prior) != p.StateDigest, 409, "PREVIEW_STALE", "target state changed")
	if ct.OneOf(p.Action, "bundleDetach", "bundleUninstall") {
		e.commitBundleExit(ctx, auth, actor, *p)
		return
	}
	if p.Action == "provision" {
		app, ver := ct.Must2(policy.EnvironmentApplication(auth, actor, t, p.Template))
		fail(ver != p.PolicyVersion || v.Digest(app) != p.ApplicationDigest, 409, "PREVIEW_STALE", "template changed")
		ct.Check(e.walk(ctx, store.Bindings, func(rec store.Record) {
			var b v.Binding
			ct.Check(rec.Decode(&b, nil))
			fail(b.Target == t, 409, "OWNERSHIP_CONFLICT", "target has outstanding bindings")
		}))
		// Admission can materialize defaults such as decisionTimeoutSeconds.
		// A retry after a lost target write must compare effective declarations.
		if row, exists := ct.Must2(e.getOpt(ctx, store.Applications, name)); exists {
			var intended v.Application
			ct.Check(ct.Strict(app, &intended))
			intended.Risk = workflow.EffectiveRisk(intended)
			live := ct.Must(e.decodeAppEnt(row, t))
			fail(row.DeletionBlocked || v.Digest(intended) != v.Digest(live.spec), 409, "APP_EXISTS", "application already has another declaration")
			return
		}
		ct.Must(e.DB.Create(ctx, store.Applications, name, app))
		return
	}
	grant := ct.Must(auth.Check(ctx, actor, t, v.Action{Type: p.Action}))
	fail(grant.Version != p.PolicyVersion, 409, "PREVIEW_STALE", "environment authorization changed")
	row, exists := ct.Must2(e.getOpt(ctx, store.Applications, name))
	if exists {
		fail(row.DeletionBlocked || row.UID != p.DeclarationUID || ct.Must(e.decodeAppEnt(row, t)).digest != p.ApplicationDigest,
			409, "PREVIEW_STALE", "application changed since preview")
		if db, ok := e.DB.(environmentAdmission); ok {
			ct.Check(db.PreviewApplication(ctx, name, nil, row))
		}
	}
	records := make(map[string]store.Record)
	ct.Check(e.walk(ctx, store.Bindings, func(rec store.Record) {
		var b v.Binding
		ct.Check(rec.Decode(&b, nil))
		if b.Target == t {
			records[rec.Name] = rec
		}
	}))
	release := []store.Record{}
	var remove []v.EnvironmentResource
	for _, item := range p.Resources {
		key := item.Resource.BindingName(t.Namespace)
		rec, ok := records[key]
		if !ok {
			if item.Operation == "delete" || item.Operation == "absent" {
				fail(e.environmentObject(ctx, auth, actor, t, item, false) != "", 409, "PREVIEW_STALE", "binding missing for live %s", item.Resource)
			}
			continue
		}
		delete(records, key)
		b, bs := dec[v.Binding, v.BindingState](rec)
		fail(!exists || rec.DeletionBlocked || rec.UID != item.BindingUID || b.Resource != item.Resource || v.Digest(bs) != item.BindingDigest,
			409, "PREVIEW_STALE", "resource binding changed for %s", item.Resource)
		release = append(release, rec)
		if item.Operation == "delete" || item.Operation == "absent" {
			digest := e.environmentObject(ctx, auth, actor, t, item, false)
			fail(digest != "" && digest != item.LiveDigest, 409, "PREVIEW_STALE", "live resource changed for %s", item.Resource)
			if digest != "" {
				remove = append(remove, item)
			}
		}
	}
	fail(len(records) != 0, 409, "PREVIEW_STALE", "new bindings since preview")
	recheck := slices.Clone(remove)
	haveRemove := make(map[v.Resource]bool, len(remove))
	for _, item := range remove {
		haveRemove[item.Resource] = true
	}
	for _, item := range p.Resources {
		if item.Operation == "retain" && item.Resource.Kind == "Service" ||
			item.Operation == "delete" && item.Resource.Kind == "Deployment" && !haveRemove[item.Resource] {
			recheck = append(recheck, item)
		}
	}
	fail(len(e.environmentRetentions(ctx, t, recheck)) != 0, 409, "PREVIEW_STALE", "a remaining workload now references a configuration")
	slices.SortStableFunc(remove, func(a, b v.EnvironmentResource) int {
		rank := func(kind string) int {
			if kind == "ConfigMap" {
				return 1
			}
			return 0
		}
		return cmp.Compare(rank(a.Resource.Kind), rank(b.Resource.Kind))
	})
	for _, item := range remove {
		e.environmentObject(ctx, auth, actor, t, item, true)
	}
	for _, rec := range release {
		noNF(e.DB.Delete(ctx, store.Bindings, rec))
	}
	if exists {
		noNF(e.DB.Delete(ctx, store.Applications, row))
	}
}
