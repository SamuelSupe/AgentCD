package executor

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	v "agentcd/api/v1alpha1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

const gatewayGroup = "gateway.networking.k8s.io"

var templateMetaKeys = map[string][2]string{"track": {"labels", trackLabel}, "application": {"labels", appLabel}, "restart": {"annotations", restartAnnotation}}

func initial(t v.Target, a v.Action) *obj {
	r := a.Resource()
	o := &obj{Object: M{"apiVersion": resources[r.Kind].GroupVersion().String(), "kind": r.Kind, "metadata": M{"name": r.Name, "namespace": t.Namespace, "labels": M{appLabel: t.App}}}}
	switch a.Type {
	case "deploy":
		o.Object["spec"] = M{
			"selector": M{"matchLabels": M{appLabel: t.App, instanceLabel: a.Name}},
			"template": M{"metadata": M{"labels": M{appLabel: t.App, instanceLabel: a.Name}}, "spec": M{
				"automountServiceAccountToken": false, "securityContext": M{"runAsNonRoot": true, "seccompProfile": M{"type": "RuntimeDefault"}},
				"containers": []any{M{
					"name": cmp.Or(a.Container, "app"), "imagePullPolicy": "IfNotPresent",
					"securityContext": M{"allowPrivilegeEscalation": false, "capabilities": M{"drop": []any{"ALL"}}},
					"ports":           []any{M{"name": "http", "containerPort": int64(a.Port), "protocol": "TCP"}},
					"readinessProbe":  M{"tcpSocket": M{"port": "http"}, "periodSeconds": int64(2), "timeoutSeconds": int64(1)},
				}},
			}},
		}
	case "traffic":
		o.Object["spec"] = M{}
	case "service":
		o.Object["spec"] = M{"type": "ClusterIP", "ports": []any{M{"name": "http", "protocol": "TCP"}}}
	case "ingress":
		o.Object["spec"] = M{"rules": []any{M{"http": M{"paths": []any{M{"pathType": "Prefix", "backend": M{"service": M{"port": M{}}}}}}}}}
	case "config":
		o.Object["immutable"], o.Object["data"] = true, canonical(a.Data)
	}
	return o
}
func desired(o *obj, t v.Target, a v.Action, id string, creating bool) (p v.Patch, err error) {
	defer catch(&err)
	p = v.Patch{}
	switch a.Type {
	case "deploy":
		p["track"], p["application"], p["image"], p["replicas"], p["containerPort"] = a.Track, t.App, a.Image, int64(*a.Replicas), int64(a.Port)
		if a.ConfigMap != "" || a.Secret != "" {
			p["envFrom"] = must(references(o, a))
		}
	case "configure":
		p["envFrom"] = must(references(o, a))
	case "scale":
		p["replicas"] = int64(*a.Replicas)
	case "image":
		p["image"] = a.Image
	case "restart":
		p["restart"] = id
	case "config":
		ensure(creating, v.Err(409, "CONFIG_VERSION_EXISTS", "use a new versioned ConfigMap name"))
		p["configDigest"] = v.Digest(a.Data)
	case "service":
		ensure(textAt(o, "spec", "type") == "" || textAt(o, "spec", "type") == "ClusterIP", v.Err(422, "UNSUPPORTED_RESOURCE", "service must be ClusterIP"))
		p["selector"], p["port"], p["targetPort"] = M{appLabel: t.App, trackLabel: a.Track}, int64(a.Port), int64(cmp.Or(a.TargetPort, a.Port))
	case "traffic":
		return routePatch(o, a, creating)
	case "ingress":
		p["host"], p["path"], p["service"], p["backendPort"] = a.Host, a.Path, a.Service, int64(a.Port)
		if a.Class != "" {
			p["class"] = a.Class
		}
	default:
		return nil, v.Err(422, "INVALID_ACTION", "unsupported resource operation")
	}
	return p, nil
}
func containerMap(o *obj, name string) (M, error) {
	containers := sliceAt(o, "spec", "template", "spec", "containers")
	for _, c := range containers {
		if m := as[M](c); name == "" && len(containers) == 1 || name != "" && m["name"] == name {
			return m, nil
		}
	}
	return nil, v.Err(422, "INVALID_CONTAINER", "specify an existing container on %s", o.GetName())
}
func references(o *obj, a v.Action) (refs []any, err error) {
	defer catch(&err)
	refs = append([]any(nil), at[[]any](must(containerMap(o, a.Container)), "envFrom")...)
	for _, src := range [][2]string{{"configMapRef", a.ConfigMap}, {"secretRef", a.Secret}} {
		if src[1] == "" {
			continue
		}
		idx := -1
		for i, f := range refs {
			if m := as[M](f); m[src[0]] != nil && (m["prefix"] == nil || m["prefix"] == "") {
				ensure(idx < 0, v.Err(422, "AMBIGUOUS_REFERENCE", "multiple unprefixed %s entries", src[0]))
				idx = i
			}
		}
		if idx == -1 {
			refs = append(refs, M{src[0]: M{"name": src[1]}})
		} else {
			entry := canonical(refs[idx]).(M)
			ref := at[M](entry, src[0])
			ensure(ref != nil, v.Err(422, "INVALID_REFERENCE", "malformed %s", src[0]))
			ref["name"], refs[idx] = src[1], entry
		}
	}
	return refs, nil
}
func one(m M, key string) (M, error) {
	if l := at[[]any](m, key); len(l) == 1 {
		if item := as[M](l[0]); item != nil {
			return item, nil
		}
	}
	return nil, v.Err(422, "UNSUPPORTED_RESOURCE", "expected a single valid %s entry", key)
}
func slot(o *obj, container, key string, write bool) (m M, attr string, err error) {
	defer catch(&err)
	spec := at[M](o.Object, "spec")
	ensure(spec != nil, v.Err(422, "UNSUPPORTED_RESOURCE", "missing spec"))
	if mk, ok := templateMetaKeys[key]; ok {
		meta := mapAt(o, "spec", "template", "metadata")
		if meta == nil && write {
			check(unstructured.SetNestedMap(o.Object, M{}, "spec", "template", "metadata"))
			meta = mapAt(o, "spec", "template", "metadata")
		}
		d := at[M](meta, mk[0])
		if d == nil && write {
			d = M{}
			meta[mk[0]] = d
		}
		return d, mk[1], nil
	}
	switch key {
	case "image", "envFrom", "containerPort":
		c := must(containerMap(o, container))
		if key == "containerPort" {
			c = must(one(c, "ports"))
		}
		return c, key, nil
	case "replicas", "selector", "rules", "parentRefs", "hostnames", "class":
		return spec, pick(key == "class", "ingressClassName", key), nil
	case "port", "targetPort":
		return must(one(spec, "ports")), key, nil
	case "host", "path", "service", "backendPort":
		rule := must(one(spec, "rules"))
		if key == "host" {
			return rule, key, nil
		}
		p := must(one(at[M](rule, "http"), "paths"))
		if key == "path" {
			return p, key, nil
		}
		svc := at[M](at[M](p, "backend"), "service")
		port := at[M](svc, "port")
		ensure(svc != nil && port != nil && port["name"] == nil, v.Err(422, "UNSUPPORTED_RESOURCE", "Ingress must use a numbered Service backend"))
		return pick(key == "service", svc, port), pick(key == "service", "name", "number"), nil
	}
	return nil, "", fmt.Errorf("unrecognized managed field %s", key)
}
func values(o *obj, container string, keys v.Patch) (out v.Patch, err error) {
	defer catch(&err)
	out = v.Patch{}
	for key := range keys {
		if key == "configDigest" {
			out[key] = v.Digest(o.Object["data"])
		} else {
			m, name, serr := slot(o, container, key, false)
			check(serr)
			out[key] = m[name]
		}
	}
	return out, nil
}
func apply(o *obj, container string, patch v.Patch) (err error) {
	defer catch(&err)
	for k, val := range patch {
		if k != "configDigest" {
			m, name, serr := slot(o, container, k, true)
			check(serr)
			if val == nil {
				delete(m, name)
			} else {
				m[name] = canonical(val)
			}
		}
	}
	return nil
}
func routePatch(o *obj, a v.Action, creating bool) (v.Patch, error) {
	tr := a.Traffic
	patch := v.Patch{"hostnames": []any{a.Host}, "parentRefs": []any{M{"name": tr.Gateway, "group": gatewayGroup, "kind": "Gateway"}}}
	if !creating {
		if err := compare(o, "", patch); err != nil {
			return nil, err
		}
		if !dedicatedRoute(o, a) {
			return nil, v.Err(422, "UNSUPPORTED_RESOURCE", "expected a dedicated HTTPRoute for these Services, host and path")
		}
	}
	rule := func(h *v.HeaderMatch, weight int) any {
		match := M{"path": M{"type": "PathPrefix", "value": a.Path}}
		if h != nil {
			match["headers"] = []any{M{"type": "Exact", "name": h.Name, "value": h.Value}}
		}
		var refs []any
		add := func(s string, w int) {
			refs = append(refs, M{"group": "", "kind": "Service", "name": s, "port": int64(a.Port), "weight": int64(w)})
		}
		if weight < 100 {
			add(tr.StableService, 100-weight)
		}
		if weight > 0 {
			add(tr.CandidateService, weight)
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
	rules := sliceAt(o, "spec", "rules")
	if len(rules) < 1 || len(rules) > 2 {
		return false
	}
	for i, entry := range rules {
		rule := as[M](entry)
		match, err := one(rule, "matches")
		if err != nil || len(rule) != 2 || at[M](match, "path")["type"] != "PathPrefix" || at[M](match, "path")["value"] != a.Path {
			return false
		}
		if i == len(rules)-1 {
			if len(match) != 1 {
				return false
			}
		} else if h, err := one(match, "headers"); err != nil || h["type"] != "Exact" || len(match) != 2 {
			return false
		}
		if refs := at[[]any](rule, "backendRefs"); len(refs) == 0 || len(refs) > 2 || slices.ContainsFunc(refs, func(raw any) bool {
			ref := as[M](raw)
			return len(ref) != 5 || ref["kind"] != "Service" || ref["group"] != "" || valueInt(ref["port"]) != a.Port || ref["weight"] == nil || ref["name"] != a.Traffic.StableService && ref["name"] != a.Traffic.CandidateService
		}) {
			return false
		}
	}
	return true
}
func generationCondition(conditions any, kind string, generation int64) bool {
	return slices.ContainsFunc(as[[]any](conditions), func(item any) bool {
		c := as[M](item)
		return c["type"] == kind && c["status"] == "True" && c["observedGeneration"] == generation
	})
}
func routeAccepted(o *obj) bool {
	ref, err := one(mapAt(o, "spec"), "parentRefs")
	return err == nil && o.GetDeletionTimestamp() == nil && slices.ContainsFunc(sliceAt(o, "status", "parents"), func(raw any) bool {
		st := as[M](raw)
		p := at[M](st, "parentRef")
		return p["name"] == ref["name"] && (p["namespace"] == nil || p["namespace"] == o.GetNamespace()) &&
			generationCondition(st["conditions"], "Accepted", o.GetGeneration()) && generationCondition(st["conditions"], "ResolvedRefs", o.GetGeneration())
	})
}
func (k *Kubernetes) GatewayStatus(ctx context.Context, t v.Target, name string) error {
	o, err := k.get(ctx, t, v.Resource{Kind: "Gateway", Name: name})
	if apierrors.IsNotFound(err) || apierrors.IsForbidden(err) {
		return v.Err(422, "GATEWAY_UNAVAILABLE", "authorized Gateway %s and Gateway API v1 are required for weighted routing", name)
	}
	if err == nil && (o.GetDeletionTimestamp() != nil || !generationCondition(field(o, "status", "conditions"), "Programmed", o.GetGeneration())) {
		return v.Err(409, "GATEWAY_NOT_READY", "Gateway %s has not programmed its current generation", name)
	}
	return err
}
func (k *Kubernetes) routeReady(ctx context.Context, t *Task) {
	runExec(ctx, t, func() (facts M) {
		res, bootstrap := t.Action.Resource(), t.Release != nil && t.Release.Stable == nil && t.Release.Strategy == "canary"
		var confirmedGen int64
		check(poll(ctx, 200*time.Millisecond, func() (bool, error) {
			o := must(k.get(ctx, t.Target, res))
			ensure(t.Op.ObservedUID == "" || t.Op.ObservedUID == string(o.GetUID()), drift(res, "route was replaced"))
			check(verifyExpected(o, res, t.Expected))
			if !routeAccepted(o) {
				confirmedGen = 0
				return false, nil
			}
			if bootstrap && confirmedGen != o.GetGeneration() {
				confirmedGen = o.GetGeneration()
				return false, pick[error](until(ctx, 800*time.Millisecond), nil, ctx.Err())
			}
			facts = M{"accepted": true, "resolvedRefs": true, "generation": o.GetGeneration(), "name": o.GetName(), "uid": string(o.GetUID())}
			return true, nil
		}))
		return facts
	})
}
func requiredReady(t *Task, svcName string) int {
	if t.Protect != nil && (svcName == "" || t.Protect.Service == svcName) {
		return max(1, t.Action.MinReady, t.Protect.MinReady)
	}
	return max(1, t.Action.MinReady)
}
func (k *Kubernetes) checkRouting(ctx context.Context, t *Task, c *v.Change) (err error) {
	defer catch(&err)
	check(k.checkBaseline(ctx, t))
	if t.Protect != nil && c.Resource.Kind == "Deployment" {
		svcRes := v.Resource{Kind: "Service", Name: t.Protect.Service}
		svc := must(k.get(ctx, t.Target, svcRes))
		sel := mapAt(svc, "spec", "selector")
		ensure(t.Action.Type != "deploy" || sel[trackLabel] == nil || t.Action.Track != sel[trackLabel], v.Err(409, "TRACK_ALREADY_LIVE", "candidate track already receives requests from the protected Service"))
		if !c.Created {
			o, adoptedUID := must(k.get(ctx, t.Target, c.Resource)), ""
			if sel[appLabel] != t.Target.App || sel[trackLabel] == nil {
				adoptedUID, _ = k.originalOwner(ctx, t.Target, svcRes, string(svc.GetUID()), sel)
			}
			ensure(!threatens(sel, o, pick(c.Remove, v.Patch{"replicas": 0}, c.After), t.Protect.MinReady, adoptedUID), v.Err(409, "AVAILABILITY_RISK", "cannot remove the protected Service's serving track or scale below the required capacity"))
		}
		if c.Remove || t.Undo == nil {
			check(k.readyService(ctx, t.Target, svc, t.Protect.MinReady))
		}
	}
	if c.Remove {
		return nil
	}
	switch c.Resource.Kind {
	case "HTTPRoute":
		parents := as[[]any](c.After["parentRefs"])
		ensure(len(parents) == 1, drift(c.Resource, "missing Gateway parent"))
		check(k.GatewayStatus(ctx, t.Target, at[string](as[M](parents[0]), "name")))
		checked := map[string]bool{}
		for _, entry := range as[[]any](c.After["rules"]) {
			for _, raw := range at[[]any](as[M](entry), "backendRefs") {
				ref := as[M](raw)
				if name := at[string](ref, "name"); !checked[name] {
					checked[name] = true
					svc := must(k.get(ctx, t.Target, v.Resource{Kind: "Service", Name: name}))
					check(k.serviceBackend(ctx, svc, t.Target, valueInt(ref["port"])))
					check(k.readyService(ctx, t.Target, svc, requiredReady(t, name)))
				}
			}
		}
		ensure(len(checked) > 0, drift(c.Resource, "missing Service backends"))
	case "Service":
		minimum := t.Action.MinReady
		if t.Protect != nil && t.Protect.Service == c.Resource.Name {
			minimum = max(minimum, t.Protect.MinReady)
		}
		if t.Undo != nil && t.Undo.Drain != nil {
			minimum = max(1, minimum)
		}
		if minimum > 0 {
			pods := must(k.servicePods(ctx, t.Target, c.Resource, c.UID, as[M](c.After["selector"])))
			ensure(len(pods) >= minimum, v.Err(409, "INSUFFICIENT_BACKENDS", "Service %s would select %d ready Pods, need %d", c.Resource.Name, len(pods), minimum))
		}
	}
	return nil
}
func referencesObject(a v.Action, r v.Resource) bool {
	return a.Resource() == r || r.Kind == "ConfigMap" && a.ConfigMap == r.Name ||
		r.Kind == "Service" && (a.Service == r.Name || a.Traffic != nil && (a.Traffic.StableService == r.Name || a.Traffic.CandidateService == r.Name)) ||
		r.Kind == "Gateway" && a.Traffic != nil && a.Traffic.Gateway == r.Name
}
func baseline(r v.Resource, o *obj) v.Baseline {
	if o == nil {
		return v.Baseline{Resource: r}
	}
	return v.Baseline{Resource: r, UID: string(o.GetUID()), Digest: v.Digest([]any{o.Object["spec"], o.Object["data"], o.Object["binaryData"], o.Object["immutable"], o.GetLabels()[appLabel]})}
}
func PendingBaselines(r *v.Run) (pending []v.Baseline) {
	if r.Restore != nil || len(r.Baselines) == 0 {
		return nil
	}
	written := map[v.Resource]bool{}
	for i := range r.Steps {
		if op := &r.Steps[i].Operation; op.State == v.Succeeded && op.Change != nil {
			written[op.Change.Resource] = true
		}
	}
	for _, b := range r.Baselines {
		if !written[b.Resource] {
			pending = append(pending, b)
		}
	}
	return pending
}
func (k *Kubernetes) checkBaseline(ctx context.Context, t *Task) error {
	for _, b := range t.Baselines {
		r := b.Resource
		if (t.Protect == nil || r.Kind != "Service" || r.Name != t.Protect.Service) && !referencesObject(t.Action, r) {
			continue
		}
		o, err := k.get(ctx, t.Target, r)
		if apierrors.IsNotFound(err) {
			if b.UID != "" {
				return drift(r, "previewed resource disappeared")
			}
			continue
		}
		if err != nil {
			return err
		}
		if o.GetDeletionTimestamp() != nil || baseline(r, o) != b {
			return drift(r, "resource changed since preview")
		}
	}
	return nil
}
func drift(r v.Resource, why string) error { return v.Err(409, "RESOURCE_DRIFT", "%s: %s", r, why) }
func differentFields(expected, got v.Patch) (changed []string) {
	for key, want := range expected {
		if !v.JSONEqual(want, got[key]) {
			changed = append(changed, key)
		}
	}
	slices.Sort(changed)
	return changed
}
func compare(o *obj, container string, expected v.Patch) error {
	got, err := values(o, container, expected)
	if err == nil {
		if changed := differentFields(expected, got); len(changed) > 0 {
			return drift(v.Resource{Kind: o.GetKind(), Name: o.GetName()}, "different managed fields: "+strings.Join(changed, ", "))
		}
	}
	return err
}

type (
	snapshot struct {
		uid     string
		values  v.Patch
		removed bool
	}
	managedKey struct {
		resource  v.Resource
		container string
	}
)

func fieldKey(c *v.Change, name string) managedKey {
	return pick(name == "image" || name == "envFrom" || name == "containerPort", managedKey{c.Resource, c.Container}, managedKey{resource: c.Resource})
}
func managedFields(r *v.Run) map[managedKey]snapshot {
	last := map[managedKey]snapshot{}
	for i := range r.Steps {
		op := &r.Steps[i].Operation
		if op.State != v.Succeeded || op.Change == nil {
			continue
		}
		c := op.Change
		if c.Remove {
			for idx := range last {
				if idx.resource == c.Resource {
					delete(last, idx)
				}
			}
			last[managedKey{resource: c.Resource}] = snapshot{uid: c.UID, removed: true}
			continue
		}
		if c.Created {
			delete(last, managedKey{resource: c.Resource})
		}
		for name, value := range c.After {
			idx := fieldKey(c, name)
			item := last[idx]
			if item.values == nil {
				item.values = v.Patch{}
			}
			item.uid, item.values[name] = c.UID, value
			last[idx] = item
		}
	}
	return last
}
func CheckPreimage(r *v.Run, c *v.Change) error {
	if c == nil || c.Created || len(c.Before) == 0 {
		return nil
	}
	for name, current := range c.Before {
		wantKey, seenUID := fieldKey(c, name), ""
		for i := len(r.Steps) - 1; i >= 0; i-- {
			op := &r.Steps[i].Operation
			if op.State != v.Succeeded || op.Change == nil || op.Change.Resource != c.Resource {
				continue
			}
			ch := op.Change
			if ch.Remove {
				if seenUID == "" && wantKey.container == "" && ch.UID != c.UID {
					return drift(c.Resource, "UID changed between steps")
				}
				break
			}
			if prev, found := ch.After[name]; found && fieldKey(ch, name) == wantKey {
				if cmp.Or(seenUID, ch.UID) != c.UID {
					return drift(c.Resource, "UID changed between steps")
				}
				if !v.JSONEqual(prev, current) {
					return drift(c.Resource, "changed between steps: "+name)
				}
				break
			}
			if seenUID == "" {
				for k := range ch.After {
					if fieldKey(ch, k) == wantKey {
						if seenUID = ch.UID; seenUID != c.UID {
							return drift(c.Resource, "UID changed between steps")
						}
						break
					}
				}
			}
			if ch.Created && wantKey.container == "" {
				break
			}
		}
	}
	return nil
}
func verifyFields(o *obj, idx managedKey, s snapshot) error {
	if s.removed || o.GetDeletionTimestamp() != nil || string(o.GetUID()) != s.uid {
		return drift(idx.resource, "object removed, deleting or UID changed")
	}
	return compare(o, idx.container, s.values)
}
func (k *Kubernetes) Verify(ctx context.Context, r *v.Run) error {
	return (&workloadView{Kubernetes: k}).Verify(ctx, r)
}
func (k *workloadView) Verify(ctx context.Context, r *v.Run) (err error) {
	defer catch(&err)
	ready := map[string]bool{}
	if r.Restore != nil && r.Restore.State == v.Running {
		for _, a := range r.Steps {
			if a.State == v.Succeeded && strings.HasPrefix(a.UndoOf, "ready:") {
				if uid := at[string](a.Result, "uid"); uid != "" {
					ready[uid] = true
				}
			}
		}
	}
	for idx, s := range managedFields(r) {
		o, gerr := k.get(ctx, r.Target, idx.resource)
		if apierrors.IsNotFound(gerr) {
			ensure(s.removed, drift(idx.resource, "object missing"))
			continue
		}
		check(gerr)
		check(verifyFields(o, idx, s))
		ensure(!ready[s.uid] || deploymentFacts(o)["ready"] == true, drift(idx.resource, "restored workload is no longer ready"))
	}
	return nil
}
