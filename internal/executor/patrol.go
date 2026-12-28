package executor

import (
	"context"
	"errors"
	"slices"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/workflow"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func (k *Kubernetes) ObserveStable(ctx context.Context, app v.Application, ref v.VersionRef) (v.Inspection, error) {
	x, err := k.observeStable(ctx, app, ref)
	return x.Inspection, err
}

// A check is scoped to one stable version and one observation pass. The
// correction plan and the reported differences use the same live objects.
type stableCheck struct {
	k   *Kubernetes
	app v.Application
	ref v.VersionRef
	observation
}

func (k *Kubernetes) observeStable(ctx context.Context, app v.Application, ref v.VersionRef) (observation, error) {
	x := stableCheck{k: k, app: app, ref: ref}
	x.Inspection = v.Inspection{Status: "Healthy", Health: "Healthy", Differences: []v.Difference{}}
	x.gateway = true
	if ref.ConfigMap != "" {
		if err := x.checkConfig(ctx); err != nil {
			return x.observation, err
		}
	}
	for _, a := range workflow.StableActions(app, ref) {
		o, err := x.load(ctx, a.Resource())
		if err != nil {
			return x.observation, err
		}
		if o != nil {
			if err := x.checkAction(ctx, a, o); err != nil {
				return x.observation, err
			}
		}
	}
	if x.Status == "Healthy" && x.Health != "Healthy" {
		x.Status = x.Health
	}
	return x.observation, nil
}

func (x *stableCheck) load(ctx context.Context, res v.Resource) (*obj, error) {
	t := x.app.Target
	live, err := x.k.get(ctx, t, res)
	if apierrors.IsNotFound(err) {
		x.add(res, nil, "presence", "present", "missing", false, false)
		x.Health = "Unhealthy"
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if err = x.k.owned(ctx, t, res, live); err != nil {
		var fault *v.Error
		if !errors.As(err, &fault) || fault.Code != "RESOURCE_DRIFT" {
			return nil, err
		}
		x.add(res, live, "ownership", "bound UID", "missing or replaced", false, false)
		x.Health = "Unhealthy"
		return nil, nil
	}
	if metav1.GetControllerOf(live) != nil || live.GetLabels()[appLabel] != "" && live.GetLabels()[appLabel] != t.App {
		x.add(res, live, "ownership", "managed", "foreign controller or label", false, false)
	}
	if x.ref.Adopted != nil {
		current := baseline(res, live)
		if !slices.Contains(x.ref.Adopted.Resources, current) {
			x.add(res, live, "adoptedFingerprint", "confirmed baseline", current.Digest, false, false)
		}
	}
	return live, nil
}

func (x *stableCheck) checkConfig(ctx context.Context) error {
	res := v.Resource{Kind: "ConfigMap", Name: x.ref.ConfigMap}
	cfg, err := x.load(ctx, res)
	if err != nil {
		return err
	}
	if cfg != nil {
		if cfg.Object["immutable"] != true {
			x.add(res, cfg, "immutable", true, false, false, false)
		}
		d := v.Digest(cfg.Object["data"])
		if cfg.Object["binaryData"] != nil {
			d = v.Digest([]any{cfg.Object["data"], cfg.Object["binaryData"]})
		}
		if d != x.ref.ConfigDigest {
			x.add(res, cfg, "configDigest", x.ref.ConfigDigest, d, false, false)
		}
	}
	return nil
}

func (x *stableCheck) checkAction(ctx context.Context, a v.Action, o *obj) error {
	app, ref, res := x.app, x.ref, a.Resource()
	switch a.Type {
	case "deploy":
		x.checkDeployment(a, o)
	case "service":
		if ref.Adopted == nil && (textAt(o, "spec", "type") != "ClusterIP" || textAt(o, "spec", "clusterIP") == "None" || field(o, "spec", "publishNotReadyAddresses") == true) {
			x.add(res, o, "routing", "ready ClusterIP", "unsupported service", false, false)
		}
		if ref.Adopted != nil {
			if err := x.k.checkOriginal(ctx, app, ref, &x.observation); err == nil {
				x.serving = true
			} else {
				var fault *v.Error
				if !errors.As(err, &fault) && !apierrors.IsNotFound(err) {
					return err
				}
				x.add(res, o, "adoptedReadiness", "confirmed", "unverified", false, true)
			}
			return nil
		}
	case "traffic":
		if !routeAccepted(o) {
			x.add(res, o, "accepted", true, false, false, true)
		}
		if err := x.k.gatewayReady(ctx, app.Target, app.Route.Gateway); err != nil {
			var fault *v.Error
			if !errors.As(err, &fault) {
				return err
			}
			x.gateway = false
			x.add(v.Resource{Kind: "Gateway", Name: app.Route.Gateway}, nil, "programmed", true, false, false, true)
		}
	}
	return x.compareAction(ctx, a, o)
}

func (x *stableCheck) checkDeployment(a v.Action, o *obj) {
	app, ref, res := x.app, x.ref, a.Resource()
	x.deployment = o
	replicas := int(integer(o, "spec", "replicas"))
	x.ObservedReplicas = &replicas
	if c, err := containerMap(o, a.Container); err == nil {
		x.ObservedImage, _ = c["image"].(string)
		if len(x.ObservedImage) > 384 {
			x.ObservedImage = displayField("image", x.ObservedImage)
		}
		x.ObservedConfig = unprefixedConfig(c)
		if x.ObservedImage == ref.Image && x.ObservedConfig == ref.ConfigMap {
			x.ObservedVersion = ref.Version
		}
		if ref.Adopted == nil {
			entries, _ := c["envFrom"].([]any)
			for _, raw := range entries {
				entry, _ := raw.(M)
				if entry["configMapRef"] != nil && ref.ConfigMap == "" || entry["secretRef"] != nil && app.Secret == "" {
					x.add(res, o, "extraConfiguration", "none", "unmanaged reference", false, false)
					break
				}
			}
		}
	}
	x.ready = deploymentFacts(o)["ready"] == true && field(o, "spec", "paused") != true && integer(o, "spec", "replicas") >= int64(app.MinReady)
	if !x.ready {
		x.add(res, o, "readiness", "ready", "not ready", false, true)
	}
	if field(o, "spec", "paused") == true {
		x.add(res, o, "paused", false, true, false, false)
	}
}

func (x *stableCheck) compareAction(ctx context.Context, a v.Action, o *obj) error {
	t, ref, res := x.app.Target, x.ref, a.Resource()
	// Build route intent independently of live fields. Only a dedicated,
	// in-scope route is eligible for rewriting its backend weights.
	want, err := desired(o, t, a, "", a.Type == "traffic")
	if err != nil {
		x.add(res, o, "definition", "stable fields", "ambiguous or unsupported", false, false)
		return nil
	}
	if ref.Adopted != nil && a.Type == "deploy" {
		delete(want, "track")
		delete(want, "application")
	}
	got, err := values(o, a.Container, want)
	if err != nil {
		x.add(res, o, "definition", "stable fields", "unsupported structure", false, false)
		return nil
	}
	if a.Type == "traffic" && sameBaseline(got, want) {
		return nil
	}
	changed := v.Patch{}
	for _, key := range differentFields(want, got) {
		repairable := ref.Adopted == nil
		switch key {
		case "rules":
			repairable = repairable && dedicatedRoute(o, a)
		case "hostnames", "parentRefs", "application":
			repairable = false
		}
		x.add(res, o, key, want[key], got[key], repairable, false)
		changed[key] = want[key]
	}
	if len(changed) > 0 {
		x.changes = append(x.changes, correction{o, a, changed})
	}

	if a.Type == "service" {
		selector, _ := want["selector"].(M)
		return x.checkEndpoints(ctx, res, o, selector, len(changed) == 0)
	}
	return nil
}

func (x *stableCheck) checkEndpoints(ctx context.Context, res v.Resource, o *obj, selector M, matches bool) error {
	app, ref, t := x.app, x.ref, x.app.Target
	if x.deployment != nil {
		pods, live, err := x.k.selectedPods(ctx, t, selector, string(x.deployment.GetUID()))
		if err == nil {
			x.runningPods(app, ref, pods, live)
			if matches {
				err = x.k.verifyEndpoints(ctx, t, o, app.MinReady, pods, app.Port)
			}
		}
		if err != nil {
			var fault *v.Error
			if !errors.As(err, &fault) {
				return err
			}
			if fault.Code == "FOREIGN_BACKEND" {
				x.add(res, o, "backendOwnership", "stable deployment", "unverified owners or ports", false, false)
			}
		} else if matches {
			x.serving = true
		}
	}
	if !x.serving {
		x.add(res, o, "endpoints", "ready stable backends", "unverified", false, true)
	}
	return nil
}
