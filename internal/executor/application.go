package executor

import (
	"context"
	"errors"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/store"
	"agentcd/internal/workflow"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
)

// VerifyGate rechecks the exact ready generation and the currently routed
// backends. A decision can arrive long after the original acknowledgement.
func (k *Kubernetes) VerifyGate(ctx context.Context, r *v.Run) error {
	ready := workflow.Latest(r, "ready")
	if !workflow.Done(ready) {
		return v.Err(409, "NOT_READY", "candidate readiness is missing")
	}
	if err := k.verifyReadiness(ctx, &v.Run{Target: r.Target, Steps: []v.Attempt{*ready}}); err != nil {
		return err
	}
	for i := len(r.Steps) - 1; i >= 0; i-- {
		a := &r.Steps[i]
		if a.Manual || a.UndoOf != "" || a.State != v.Succeeded || (a.Type != "traffic" && a.StepID != "switch") {
			continue
		}
		j := workflow.Index(r.Plan, a.StepID)
		if j < 0 || a.Change == nil {
			break
		}
		task := &Task{Target: r.Target, Action: r.Plan.Steps[j].Action, DrainRoute: a.Change, Protect: r.Plan.Protect, Baselines: PendingBaselines(r)}
		ok, err := k.routeReadyNow(ctx, task)
		if err != nil {
			return err
		}
		if !ok {
			return v.Err(409, "NOT_READY", "routing or backend readiness changed while waiting")
		}
		return nil
	}
	return v.Err(409, "NOT_READY", "no applied route for the waiting decision")
}

// Only the UID claimed by this application may be reused on a later release.
func (k *Kubernetes) owned(ctx context.Context, t v.Target, res v.Resource, o *obj) error {
	row, err := k.DB.Get(ctx, store.Bindings, res.BindingName(t.Namespace))
	if err != nil && !errors.Is(err, store.NotFound) {
		return err
	}
	var b v.Binding
	var state v.BindingState
	if err != nil || row.Decode(&b, &state) != nil || b.Target != t || b.Resource != res || state.UID == "" || state.UID != string(o.GetUID()) || o.GetDeletionTimestamp() != nil {
		return drift(res, "object is not the original managed resource")
	}
	return nil
}

func matchesConfig(o *obj, digest string) bool {
	return o.Object["immutable"] == true && o.Object["binaryData"] == nil && v.Digest(o.Object["data"]) == digest
}

// VerifyConfig checks rollback references without exposing their contents.
func (k *Kubernetes) VerifyConfig(ctx context.Context, t v.Target, ref v.VersionRef) string {
	res := v.Resource{Kind: "ConfigMap", Name: ref.ConfigMap}
	o, err := k.get(ctx, t, res)
	if apierrors.IsNotFound(err) {
		return "CONFIG_MISSING"
	}
	if err != nil {
		return "CONFIG_UNAVAILABLE"
	}
	if k.owned(ctx, t, res, o) != nil {
		return "CONFIG_OWNERSHIP_CHANGED"
	}
	if !matchesConfig(o, ref.ConfigDigest) {
		return "CONFIG_MISMATCH"
	}
	return "Available"
}

func (k *Kubernetes) ReuseConfig(ctx context.Context, t v.Target, art v.Artifact) (bool, error) {
	if art.ConfigMap == "" {
		return false, nil
	}
	res := v.Resource{Kind: "ConfigMap", Name: art.ConfigMap}
	o, err := k.get(ctx, t, res)
	if apierrors.IsNotFound(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if err = k.owned(ctx, t, res, o); err != nil {
		return false, err
	}
	if !matchesConfig(o, v.Digest(art.Config)) {
		return false, drift(res, "registered config differs from the retained immutable version")
	}
	return true, nil
}

func (k *Kubernetes) GatewayStatus(ctx context.Context, t v.Target, name string) error {
	return k.gatewayReady(ctx, t, name)
}

func (k *Kubernetes) CheckStable(ctx context.Context, app v.Application, ref v.VersionRef) error {
	view := workloadView{Kubernetes: k}
	return view.CheckStable(ctx, app, ref)
}

func (k *workloadView) stableResource(ctx context.Context, t v.Target, res v.Resource, missing string) (*obj, error) {
	o, err := k.get(ctx, t, res)
	if apierrors.IsNotFound(err) {
		return nil, drift(res, missing)
	}
	if err != nil {
		return nil, err
	}
	if err = k.owned(ctx, t, res, o); err != nil {
		return nil, err
	}
	return o, nil
}

func (k *workloadView) CheckStable(ctx context.Context, app v.Application, ref v.VersionRef) error {
	if ref.Adopted != nil {
		return k.Kubernetes.checkOriginal(ctx, app, ref, nil)
	}
	t := app.Target
	for _, a := range workflow.StableActions(app, ref)[:2] {
		res := a.Resource()
		o, err := k.stableResource(ctx, t, res, "stable resource disappeared")
		if err != nil {
			return err
		}
		want, err := desired(o, t, a, "", false)
		if err != nil {
			return err
		}
		if err = compare(o, a.Container, want); err != nil {
			return err
		}
		if a.Type == "deploy" && deploymentFacts(o)["ready"] != true {
			return drift(res, "stable Deployment is not ready")
		}
		if a.Type == "service" {
			if err = k.readyService(ctx, t, o, app.MinReady); err != nil {
				return err
			}
		}
	}
	if ref.ConfigMap != "" {
		res := v.Resource{Kind: "ConfigMap", Name: ref.ConfigMap}
		cfg, err := k.stableResource(ctx, t, res, "stable config disappeared")
		if err != nil {
			return err
		}
		if !matchesConfig(cfg, ref.ConfigDigest) {
			return drift(res, "stable configuration changed")
		}
	}
	if rt := app.Route; rt != nil {
		res := v.Resource{Kind: "HTTPRoute", Name: rt.Name}
		route, err := k.stableResource(ctx, t, res, "stable route disappeared")
		if err != nil {
			return err
		}
		return stableRoute(app, route)
	}
	return nil
}

func stableRoute(app v.Application, route *obj) error {
	rt := app.Route
	res := v.Resource{Kind: "HTTPRoute", Name: rt.Name}
	zero := 0
	want, err := routePatch(nil, v.Action{Type: "traffic", Name: rt.Name, Port: app.PublicPort(), Host: rt.Host, Path: rt.Path, Traffic: &v.Traffic{Gateway: rt.Gateway, StableService: app.Service, CandidateService: app.PreviewService, Percent: &zero}}, true)
	if err != nil {
		return err
	}
	got, err := values(route, "", want)
	if err != nil {
		return err
	}
	if !routeAccepted(route) || !sameBaseline(got, want) {
		return drift(res, "expected an accepted route to the official Service")
	}
	return nil
}
