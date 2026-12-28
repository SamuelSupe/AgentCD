package executor

import (
	"context"
	"time"

	v "agentcd/api/v1alpha1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
)

const gatewayGroup = "gateway.networking.k8s.io"

func routePatch(o *obj, a v.Action, creating bool) (v.Patch, error) {
	tr := a.Traffic
	parent := M{"name": tr.Gateway, "group": gatewayGroup, "kind": "Gateway"}
	patch := v.Patch{"hostnames": []any{a.Host}, "parentRefs": []any{parent}}
	if !creating {
		if err := compare(o, "", patch); err != nil {
			return nil, err
		}
		// Only take responsibility for a dedicated route. In particular, never
		// drop filters, unrelated matches, cross-namespace refs or other paths.
		if !dedicatedRoute(o, a) {
			return nil, v.Err(422, "UNSUPPORTED_RESOURCE", "expected a dedicated HTTPRoute for these Services, host and path")
		}
	}
	backend := func(s string, w int) any {
		return M{"group": "", "kind": "Service", "name": s, "port": int64(a.Port), "weight": int64(w)}
	}
	rule := func(h *v.HeaderMatch, weight int) any {
		match := M{"path": M{"type": "PathPrefix", "value": a.Path}}
		if h != nil {
			match["headers"] = []any{M{"type": "Exact", "name": h.Name, "value": h.Value}}
		}
		var refs []any
		if weight < 100 {
			refs = append(refs, backend(tr.StableService, 100-weight))
		}
		if weight > 0 {
			refs = append(refs, backend(tr.CandidateService, weight))
		}
		return M{"matches": []any{match}, "backendRefs": refs}
	}
	var rules []any
	if tr.Header != nil {
		rules = append(rules, rule(tr.Header, 100))
	}
	patch["rules"] = append(rules, rule(nil, *tr.Percent))
	return patch, nil
}

func dedicatedRoute(o *obj, a v.Action) bool {
	rules, _ := field(o, "spec", "rules").([]any)
	if len(rules) < 1 || len(rules) > 2 {
		return false
	}
	for i, entry := range rules {
		rule, _ := entry.(M)
		match, err := one(rule, "matches")
		if err != nil || len(rule) != 2 {
			return false
		}
		path, _ := match["path"].(M)
		if path["type"] != "PathPrefix" || path["value"] != a.Path {
			return false
		}
		if i == len(rules)-1 {
			if len(match) != 1 {
				return false
			}
		} else {
			h, err := one(match, "headers")
			if err != nil || h["type"] != "Exact" || len(match) != 2 {
				return false
			}
		}
		refs, _ := rule["backendRefs"].([]any)
		if len(refs) == 0 || len(refs) > 2 {
			return false
		}
		for _, raw := range refs {
			ref, _ := raw.(M)
			if len(ref) != 5 || ref["kind"] != "Service" || ref["group"] != "" || valueInt(ref["port"]) != a.Port || ref["weight"] == nil || (ref["name"] != a.Traffic.StableService && ref["name"] != a.Traffic.CandidateService) {
				return false
			}
		}
	}
	return true
}

func generationCondition(conditions any, kind string, generation int64) bool {
	list, _ := conditions.([]any)
	for _, item := range list {
		c, _ := item.(M)
		if c["type"] == kind && c["status"] == "True" && c["observedGeneration"] == generation {
			return true
		}
	}
	return false
}
func routeAccepted(o *obj) bool {
	parents, _ := field(o, "status", "parents").([]any)
	spec, _ := o.Object["spec"].(M)
	ref, err := one(spec, "parentRefs")
	if err != nil || o.GetDeletionTimestamp() != nil {
		return false
	}
	for _, raw := range parents {
		status, _ := raw.(M)
		p, _ := status["parentRef"].(M)
		if p["name"] == ref["name"] && (p["namespace"] == nil || p["namespace"] == o.GetNamespace()) &&
			generationCondition(status["conditions"], "Accepted", o.GetGeneration()) && generationCondition(status["conditions"], "ResolvedRefs", o.GetGeneration()) {
			return true
		}
	}
	return false
}
func (k *Kubernetes) gatewayReady(ctx context.Context, t v.Target, name string) error {
	o, err := k.get(ctx, t, v.Resource{Kind: "Gateway", Name: name})
	if apierrors.IsNotFound(err) || apierrors.IsForbidden(err) {
		return v.Err(422, "GATEWAY_UNAVAILABLE", "authorized Gateway %s and Gateway API v1 are required for weighted routing", name)
	}
	if err != nil {
		return err
	}
	if o.GetDeletionTimestamp() != nil || !generationCondition(field(o, "status", "conditions"), "Programmed", o.GetGeneration()) {
		return v.Err(409, "GATEWAY_NOT_READY", "Gateway %s has not programmed its current generation", name)
	}
	return nil
}

func (k *Kubernetes) routeReady(ctx context.Context, t *Task) {
	res := t.Action.Resource()
	bootstrap := t.Release != nil && t.Release.Stable == nil && t.Release.Strategy == "canary"
	var confirmedGeneration int64
	for {
		o, err := k.get(ctx, t.Target, res)
		if err != nil {
			Fail(&t.Op, err)
			return
		}
		if t.Op.ObservedUID != "" && t.Op.ObservedUID != string(o.GetUID()) {
			Fail(&t.Op, drift(res, "route was replaced"))
			return
		}
		if t.Expected != nil {
			for key, s := range managedFields(t.Expected) {
				if key.resource == res {
					if err = verifyFields(o, key, s); err != nil {
						Fail(&t.Op, err)
						return
					}
				}
			}
		}
		if routeAccepted(o) {
			// A new Gateway host can report Accepted before it starts serving.
			// Require the same generation on two checks before opening the
			// first decision gate. The external agent assesses served traffic.
			if bootstrap && confirmedGeneration != o.GetGeneration() {
				confirmedGeneration = o.GetGeneration()
				if !until(ctx, time.Second) {
					Fail(&t.Op, ctx.Err())
					return
				}
				continue
			}
			Succeed(&t.Op, M{"accepted": true, "resolvedRefs": true, "generation": o.GetGeneration(), "name": o.GetName(), "uid": string(o.GetUID())})
			return
		}
		confirmedGeneration = 0
		if !until(ctx, 200*time.Millisecond) {
			Fail(&t.Op, ctx.Err())
			return
		}
	}
}

func (k *Kubernetes) checkRouting(ctx context.Context, t *Task, c *v.Change) error {
	if err := k.checkBaseline(ctx, t); err != nil {
		return err
	}
	if t.Protect != nil && c.Resource.Kind == "Deployment" {
		svc, err := k.get(ctx, t.Target, v.Resource{Kind: "Service", Name: t.Protect.Service})
		if err != nil {
			return err
		}
		selector, _ := field(svc, "spec", "selector").(M)
		if t.Action.Type == "deploy" && t.Action.Track == selector[trackLabel] {
			return v.Err(409, "TRACK_ALREADY_LIVE", "candidate track already receives requests from the protected Service")
		}
		if !c.Created {
			o, err := k.get(ctx, t.Target, c.Resource)
			if err != nil {
				return err
			}
			after := c.After
			if c.Remove {
				after = v.Patch{"replicas": 0}
			}
			if threatens(selector, o, after, t.Protect.MinReady) {
				return v.Err(409, "AVAILABILITY_RISK", "cannot remove the protected Service's serving track or scale below the required capacity")
			}
		}
		if c.Remove || t.Undo == nil {
			if err = k.readyService(ctx, t.Target, svc, t.Protect.MinReady); err != nil {
				return err
			}
		}
	}
	if c.Remove {
		return nil
	}
	if c.Resource.Kind == "HTTPRoute" {
		parents, _ := c.After["parentRefs"].([]any)
		if len(parents) != 1 {
			return drift(c.Resource, "missing Gateway parent")
		}
		parent, _ := parents[0].(M)
		gateway, _ := parent["name"].(string)
		if err := k.gatewayReady(ctx, t.Target, gateway); err != nil {
			return err
		}
		rules, _ := c.After["rules"].([]any)
		checked := map[string]bool{}
		for _, entry := range rules {
			rule, _ := entry.(M)
			refs, _ := rule["backendRefs"].([]any)
			for _, raw := range refs {
				ref, _ := raw.(M)
				name, _ := ref["name"].(string)
				if checked[name] {
					continue
				}
				checked[name] = true
				svc, err := k.get(ctx, t.Target, v.Resource{Kind: "Service", Name: name})
				if err != nil {
					return err
				}
				if err = k.serviceBackend(ctx, svc, t.Target, valueInt(ref["port"])); err != nil {
					return err
				}
				if err = k.readyService(ctx, t.Target, svc, max(t.Action.MinReady, 1)); err != nil {
					return err
				}
			}
		}
		if len(checked) == 0 {
			return drift(c.Resource, "missing Service backends")
		}
		return nil
	}
	if c.Resource.Kind == "Service" {
		minimum := t.Action.MinReady
		if t.Protect != nil && t.Protect.Service == c.Resource.Name {
			minimum = max(minimum, t.Protect.MinReady)
		}
		if t.Undo != nil && t.Undo.Drain != nil {
			minimum = max(1, minimum)
		}
		if minimum > 0 {
			selector, _ := c.After["selector"].(M)
			pods, err := k.servicePods(ctx, t.Target, c.Resource, c.UID, selector)
			if err != nil {
				return err
			}
			if len(pods) < minimum {
				return v.Err(409, "INSUFFICIENT_BACKENDS", "Service %s would select %d ready Pods, need %d", c.Resource.Name, len(pods), minimum)
			}
		}
	}
	return nil
}
