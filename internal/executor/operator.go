package executor

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"strings"
	"time"

	v "agentcd/api/v1alpha1"
	c "agentcd/internal/contract"
	"agentcd/internal/store"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
)

type gvrInfo struct {
	gvr        schema.GroupVersionResource
	namespaced bool
}

var wellKnownGVRs = map[schema.GroupVersionKind]gvrInfo{
	{Version: "v1", Kind: "Pod"}:                                                     {schema.GroupVersionResource{Version: "v1", Resource: "pods"}, true},
	{Version: "v1", Kind: "Service"}:                                                 {schema.GroupVersionResource{Version: "v1", Resource: "services"}, true},
	{Version: "v1", Kind: "ConfigMap"}:                                               {schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}, true},
	{Version: "v1", Kind: "ServiceAccount"}:                                          {schema.GroupVersionResource{Version: "v1", Resource: "serviceaccounts"}, true},
	{Version: "v1", Kind: "PersistentVolumeClaim"}:                                   {schema.GroupVersionResource{Version: "v1", Resource: "persistentvolumeclaims"}, true},
	{Version: "v1", Kind: "PersistentVolume"}:                                        {schema.GroupVersionResource{Version: "v1", Resource: "persistentvolumes"}, false},
	{Version: "v1", Kind: "Namespace"}:                                               {schema.GroupVersionResource{Version: "v1", Resource: "namespaces"}, false},
	{Version: "v1", Kind: "Node"}:                                                    {schema.GroupVersionResource{Version: "v1", Resource: "nodes"}, false},
	{Version: "v1", Kind: "Event"}:                                                   {schema.GroupVersionResource{Version: "v1", Resource: "events"}, true},
	{Version: "v1", Kind: "LimitRange"}:                                              {schema.GroupVersionResource{Version: "v1", Resource: "limitranges"}, true},
	{Version: "v1", Kind: "ResourceQuota"}:                                           {schema.GroupVersionResource{Version: "v1", Resource: "resourcequotas"}, true},
	{Group: "apps", Version: "v1", Kind: "Deployment"}:                               {schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"}, true},
	{Group: "apps", Version: "v1", Kind: "StatefulSet"}:                              {schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "statefulsets"}, true},
	{Group: "apps", Version: "v1", Kind: "DaemonSet"}:                                {schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "daemonsets"}, true},
	{Group: "apps", Version: "v1", Kind: "ReplicaSet"}:                               {schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "replicasets"}, true},
	{Group: "apps", Version: "v1", Kind: "ControllerRevision"}:                       {schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "controllerrevisions"}, true},
	{Group: "batch", Version: "v1", Kind: "Job"}:                                     {schema.GroupVersionResource{Group: "batch", Version: "v1", Resource: "jobs"}, true},
	{Group: "batch", Version: "v1", Kind: "CronJob"}:                                 {schema.GroupVersionResource{Group: "batch", Version: "v1", Resource: "cronjobs"}, true},
	{Group: "policy", Version: "v1", Kind: "PodDisruptionBudget"}:                    {schema.GroupVersionResource{Group: "policy", Version: "v1", Resource: "poddisruptionbudgets"}, true},
	{Group: "autoscaling", Version: "v2", Kind: "HorizontalPodAutoscaler"}:           {schema.GroupVersionResource{Group: "autoscaling", Version: "v2", Resource: "horizontalpodautoscalers"}, true},
	{Group: "autoscaling", Version: "v1", Kind: "HorizontalPodAutoscaler"}:           {schema.GroupVersionResource{Group: "autoscaling", Version: "v1", Resource: "horizontalpodautoscalers"}, true},
	{Group: "networking.k8s.io", Version: "v1", Kind: "NetworkPolicy"}:               {schema.GroupVersionResource{Group: "networking.k8s.io", Version: "v1", Resource: "networkpolicies"}, true},
	{Group: "networking.k8s.io", Version: "v1", Kind: "Ingress"}:                     {schema.GroupVersionResource{Group: "networking.k8s.io", Version: "v1", Resource: "ingresses"}, true},
	{Group: "networking.k8s.io", Version: "v1", Kind: "IngressClass"}:                {schema.GroupVersionResource{Group: "networking.k8s.io", Version: "v1", Resource: "ingressclasses"}, false},
	{Group: "rbac.authorization.k8s.io", Version: "v1", Kind: "Role"}:                {schema.GroupVersionResource{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "roles"}, true},
	{Group: "rbac.authorization.k8s.io", Version: "v1", Kind: "RoleBinding"}:         {schema.GroupVersionResource{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "rolebindings"}, true},
	{Group: "rbac.authorization.k8s.io", Version: "v1", Kind: "ClusterRole"}:         {schema.GroupVersionResource{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "clusterroles"}, false},
	{Group: "rbac.authorization.k8s.io", Version: "v1", Kind: "ClusterRoleBinding"}:  {schema.GroupVersionResource{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "clusterrolebindings"}, false},
	{Group: gatewayGroup, Version: "v1", Kind: "HTTPRoute"}:                          {schema.GroupVersionResource{Group: gatewayGroup, Version: "v1", Resource: "httproutes"}, true},
	{Group: gatewayGroup, Version: "v1", Kind: "Gateway"}:                            {schema.GroupVersionResource{Group: gatewayGroup, Version: "v1", Resource: "gateways"}, true},
	{Group: gatewayGroup, Version: "v1", Kind: "GRPCRoute"}:                          {schema.GroupVersionResource{Group: gatewayGroup, Version: "v1", Resource: "grpcroutes"}, true},
	{Group: gatewayGroup, Version: "v1", Kind: "ReferenceGrant"}:                     {schema.GroupVersionResource{Group: gatewayGroup, Version: "v1", Resource: "referencegrants"}, true},
	{Group: "discovery.k8s.io", Version: "v1", Kind: "EndpointSlice"}:                {schema.GroupVersionResource{Group: "discovery.k8s.io", Version: "v1", Resource: "endpointslices"}, true},
	{Group: "external-secrets.io", Version: "v1beta1", Kind: "ExternalSecret"}:       {schema.GroupVersionResource{Group: "external-secrets.io", Version: "v1beta1", Resource: "externalsecrets"}, true},
	{Group: "external-secrets.io", Version: "v1", Kind: "ExternalSecret"}:            {schema.GroupVersionResource{Group: "external-secrets.io", Version: "v1", Resource: "externalsecrets"}, true},
	{Group: "external-secrets.io", Version: "v1beta1", Kind: "SecretStore"}:          {schema.GroupVersionResource{Group: "external-secrets.io", Version: "v1beta1", Resource: "secretstores"}, true},
	{Group: "external-secrets.io", Version: "v1beta1", Kind: "ClusterSecretStore"}:   {schema.GroupVersionResource{Group: "external-secrets.io", Version: "v1beta1", Resource: "clustersecretstores"}, false},
	{Group: "apiextensions.k8s.io", Version: "v1", Kind: "CustomResourceDefinition"}: {schema.GroupVersionResource{Group: "apiextensions.k8s.io", Version: "v1", Resource: "customresourcedefinitions"}, false},
	{Group: "storage.k8s.io", Version: "v1", Kind: "StorageClass"}:                   {schema.GroupVersionResource{Group: "storage.k8s.io", Version: "v1", Resource: "storageclasses"}, false},
	{Group: "scheduling.k8s.io", Version: "v1", Kind: "PriorityClass"}:               {schema.GroupVersionResource{Group: "scheduling.k8s.io", Version: "v1", Resource: "priorityclasses"}, false},
}

// isProtectedKindOrResource checks the hard-coded deletion ban on PVC, PV, Namespace, and CRD.
func isProtectedKindOrResource(kind, resource string) bool {
	for _, s := range []string{strings.TrimSpace(kind), strings.TrimSpace(resource)} {
		switch strings.ToLower(s) {
		case "persistentvolumeclaim", "persistentvolumeclaims",
			"persistentvolume", "persistentvolumes",
			"namespace", "namespaces",
			"customresourcedefinition", "customresourcedefinitions":
			return true
		}
	}
	return v.IsProtectedBundleKind(strings.TrimSpace(kind))
}

// isForbiddenSecretGVK checks the hard-coded ban on v1/Secret and wildcards.
func isForbiddenSecretGVK(gvk schema.GroupVersionKind) bool {
	g, ver, k := strings.TrimSpace(gvk.Group), strings.TrimSpace(gvk.Version), strings.TrimSpace(gvk.Kind)
	if strings.Contains(g, "*") || strings.Contains(ver, "*") || strings.Contains(k, "*") {
		return true
	}
	if g == "" && (ver == "" || strings.EqualFold(ver, "v1")) && (strings.EqualFold(k, "Secret") || strings.EqualFold(k, "Secrets")) {
		return true
	}
	return v.IsForbiddenBundleGVK(v.GVK{Group: g, Version: ver, Kind: k})
}

func (k *Kubernetes) resolveGVR(gvk schema.GroupVersionKind) (schema.GroupVersionResource, bool, error) {
	if gvk.Version == "" || gvk.Kind == "" {
		return schema.GroupVersionResource{}, false, v.Err(422, v.CodeUnsupportedResource, "GVK requires version and kind")
	}
	if k.Mapper != nil {
		m, err := k.Mapper.RESTMapping(gvk.GroupKind(), gvk.Version)
		// A CRD may have become available after the discovery cache was populated.
		if resetter, ok := k.Mapper.(meta.ResettableRESTMapper); ok && meta.IsNoMatchError(err) {
			resetter.Reset()
			m, err = k.Mapper.RESTMapping(gvk.GroupKind(), gvk.Version)
		}
		if err != nil {
			if meta.IsNoMatchError(err) {
				return schema.GroupVersionResource{}, false, v.Err(422, v.CodeUnsupportedResource, "Kubernetes does not serve %s", gvk)
			}
			return schema.GroupVersionResource{}, false, err
		}
		if m == nil || m.Scope == nil || m.GroupVersionKind != gvk || m.Resource.GroupVersion() != gvk.GroupVersion() ||
			m.Resource.Resource == "" || !c.OneOf(m.Scope.Name(), meta.RESTScopeNameNamespace, meta.RESTScopeNameRoot) {
			return schema.GroupVersionResource{}, false, v.Err(422, v.CodeUnsupportedResource, "invalid discovery mapping for %s", gvk)
		}
		return m.Resource, m.Scope.Name() == meta.RESTScopeNameNamespace, nil
	}
	if info, ok := wellKnownGVRs[gvk]; ok {
		return info.gvr, info.namespaced, nil
	}
	return schema.GroupVersionResource{}, false, v.Err(422, v.CodeUnsupportedResource, "Kubernetes discovery is required for %s", gvk)
}

func (k *Kubernetes) dynamicClient(gvk schema.GroupVersionKind, namespace string) (dynamic.ResourceInterface, bool, error) {
	gvr, namespaced, err := k.resolveGVR(gvk)
	if err != nil {
		return nil, false, err
	}
	if namespaced != (namespace != "") {
		return nil, false, v.Err(422, v.CodeUnsupportedResource, "namespace does not match the discovered scope of %s", gvk)
	}
	if gvr.Group == "" && strings.EqualFold(gvr.Resource, "secrets") {
		return nil, false, v.Err(403, v.CodeUnsupportedResource, "v1/Secret is prohibited")
	}
	if namespaced {
		return k.Client.Resource(gvr).Namespace(namespace), true, nil
	}
	return k.Client.Resource(gvr), false, nil
}

func (k *Kubernetes) getGVK(ctx context.Context, gvk schema.GroupVersionKind, namespace, name string) (*obj, error) {
	cl, _, err := k.dynamicClient(gvk, namespace)
	if err != nil {
		return nil, err
	}
	return cl.Get(ctx, name, metav1.GetOptions{})
}

func crFieldManager(t v.Target) string {
	fm := "agentcd.io/operator:" + t.Namespace + "." + t.App
	if len(fm) <= 128 {
		return fm
	}
	return "agentcd.io/operator:" + v.Hash(t.String())[:40]
}

func parseCRGVK(apiVersion, resourceKind string) (schema.GroupVersionKind, error) {
	if strings.TrimSpace(apiVersion) == "" || strings.TrimSpace(resourceKind) == "" {
		return schema.GroupVersionKind{}, v.Err(422, "INVALID_ACTION", "CustomResource requires apiVersion and resourceKind")
	}
	gvk := schema.FromAPIVersionAndKind(strings.TrimSpace(apiVersion), strings.TrimSpace(resourceKind))
	if gvk.Version == "" || gvk.Kind == "" {
		return schema.GroupVersionKind{}, v.Err(422, "INVALID_ACTION", "invalid CustomResource apiVersion or resourceKind")
	}
	if isForbiddenSecretGVK(gvk) {
		return schema.GroupVersionKind{}, v.Err(403, v.CodeUnsupportedResource, "v1/Secret is forbidden for CustomResource operations")
	}
	if isProtectedKindOrResource(gvk.Kind, "") {
		return schema.GroupVersionKind{}, v.Err(403, v.CodeProtectedResource, "%s cannot be managed as a CustomResource", gvk.Kind)
	}
	return gvk, nil
}

func validPathSegment(seg string) bool {
	if seg == "" || len(seg) > 128 {
		return false
	}
	for i := 0; i < len(seg); i++ {
		ch := seg[i]
		ok := ch >= 'a' && ch <= 'z' || ch >= 'A' && ch <= 'Z' || ch >= '0' && ch <= '9' || ch == '-' || ch == '_'
		if !ok {
			return false
		}
	}
	return true
}

// parseWritePath parses a strict dot-separated write path anchored under .spec.
// Only spec.* fields are permitted in CustomResource Server-Side Apply patches.
func parseWritePath(raw string) ([]string, error) {
	s := strings.TrimPrefix(strings.TrimSpace(raw), ".")
	if s == "" {
		return nil, v.Err(422, "INVALID_ACTION", "empty managed field path")
	}
	parts := strings.Split(s, ".")
	if len(parts) < 2 || parts[0] != "spec" {
		return nil, v.Err(422, "INVALID_ACTION", "managed field path %q must be rooted under .spec", raw)
	}
	for _, seg := range parts {
		if !validPathSegment(seg) {
			return nil, v.Err(422, "INVALID_ACTION", "invalid segment %q in managed field path %q", seg, raw)
		}
	}
	return parts, nil
}

type readSegment struct {
	key       string
	filterKey string
	filterVal string
	hasFilter bool
}

// parseReadPath parses a dot-separated read path (optionally supporting list
// selector predicates such as .status.conditions[type=Ready].status).
func parseReadPath(raw string, requireStatus bool) ([]readSegment, error) {
	s := strings.TrimPrefix(strings.TrimSpace(raw), ".")
	if s == "" {
		return nil, v.Err(422, "INVALID_ACTION", "empty field path")
	}
	// A qualified condition type, such as example.org/Ready, contains
	// dots that belong to the selector value rather than a field path.
	var parts []string
	start, selector := 0, false
	for i, ch := range s {
		switch ch {
		case '[':
			selector = true
		case ']':
			selector = false
		case '.':
			if !selector {
				parts = append(parts, s[start:i])
				start = i + 1
			}
		}
	}
	parts = append(parts, s[start:])
	if len(parts) < 2 {
		return nil, v.Err(422, "INVALID_ACTION", "field path %q must have at least two segments", raw)
	}
	if requireStatus && parts[0] != "status" {
		return nil, v.Err(422, "INVALID_ACTION", "readiness path %q must be rooted under .status", raw)
	}
	if !requireStatus && parts[0] != "spec" && parts[0] != "status" {
		return nil, v.Err(422, "INVALID_ACTION", "field path %q must be rooted under .spec or .status", raw)
	}
	out := make([]readSegment, 0, len(parts))
	for _, part := range parts {
		if idx := strings.IndexByte(part, '['); idx >= 0 {
			if !strings.HasSuffix(part, "]") {
				return nil, v.Err(422, "INVALID_ACTION", "malformed selector in path %q", raw)
			}
			key := part[:idx]
			inner := part[idx+1 : len(part)-1]
			fk, fv, ok := strings.Cut(inner, "=")
			if !validPathSegment(key) || !validPathSegment(fk) || fv == "" || strings.ContainsAny(fv, "[]") || !ok {
				return nil, v.Err(422, "INVALID_ACTION", "invalid selector in path %q", raw)
			}
			out = append(out, readSegment{key: key, filterKey: fk, filterVal: fv, hasFilter: true})
			continue
		}
		if !validPathSegment(part) {
			return nil, v.Err(422, "INVALID_ACTION", "invalid segment %q in path %q", part, raw)
		}
		out = append(out, readSegment{key: part})
	}
	return out, nil
}

func evalReadPath(root M, raw string, requireStatus bool) (any, bool, error) {
	return evalReadPathAtGeneration(root, raw, requireStatus, 0)
}

func evalReadPathAtGeneration(root M, raw string, requireStatus bool, generation int64) (any, bool, error) {
	segs, err := parseReadPath(raw, requireStatus)
	if err != nil {
		return nil, false, err
	}
	var cur any = root
	for i, seg := range segs {
		m, ok := cur.(M)
		if !ok || m == nil {
			return nil, false, nil
		}
		// Named conditions and nested health objects can publish separate
		// generation counters. A fresh parent cannot vouch for a stale child.
		if i > 0 && generation > 0 {
			if raw, exists := m["observedGeneration"]; exists {
				if observed, ok := raw.(int64); !ok || observed < generation {
					return nil, false, nil
				}
			}
		}
		next, exists := m[seg.key]
		if !exists {
			return nil, false, nil
		}
		if seg.hasFilter {
			list, ok := next.([]any)
			if !ok {
				return nil, false, nil
			}
			matched := any(nil)
			for _, item := range list {
				if im := c.As[M](item); im != nil {
					if fv, ok := im[seg.filterKey]; ok && fv != nil && fmt.Sprint(fv) == seg.filterVal {
						matched = im
						break
					}
				}
			}
			if matched == nil {
				return nil, false, nil
			}
			cur = matched
		} else {
			cur = next
		}
	}
	return cur, true, nil
}

func readCRPath(o *obj, raw string) any {
	if o == nil {
		return nil
	}
	val, ok, err := evalReadPath(o.Object, raw, false)
	c.Check(err)
	if !ok {
		return nil
	}
	return canonical(val)
}

func setNestedWritePath(root M, segs []string, val any) {
	cur := root
	for i := 0; i < len(segs)-1; i++ {
		next := at[M](cur, segs[i])
		if next == nil {
			next = M{}
			cur[segs[i]] = next
		}
		cur = next
	}
	cur[segs[len(segs)-1]] = canonical(val)
}

func allowedCRWritePaths(mf *v.ManagedFieldsSpec) map[string][]string {
	c.Ensure(mf != nil && mf.PrimaryPath() != "", v.Err(422, "INVALID_ACTION", "crPatch requires managedFields.imagePath or managedFields.versionPath"))
	out := map[string][]string{}
	primary := mf.PrimaryPath()
	imgSegs := c.Must(parseWritePath(primary))
	out[primary] = imgSegs
	seen := map[string]bool{strings.Join(imgSegs, "."): true}
	addPath := func(raw string) {
		segs := c.Must(parseWritePath(raw))
		joined := strings.Join(segs, ".")
		for existing := range seen {
			c.Ensure(joined != existing && !strings.HasPrefix(joined, existing+".") && !strings.HasPrefix(existing, joined+"."),
				v.Err(422, "INVALID_ACTION", "managedFields paths must be distinct and non-overlapping"))
		}
		seen[joined] = true
		out[raw] = segs
	}
	if mf.ConfigPath != "" {
		addPath(mf.ConfigPath)
	}
	c.Ensure(len(seen)+len(mf.Fields) <= v.MaxCRManagedFields, v.Err(422, "INVALID_ACTION", "managedFields exceeds maximum path count"))
	for _, rule := range mf.Fields {
		addPath(rule.Path)
	}
	return out
}

func matchCRField(want, got any) bool {
	if wm, ok := want.(M); ok {
		gm, gok := got.(M)
		if !gok {
			// Every wanted key must be nil if the map is absent.
			for _, wv := range wm {
				if wv != nil {
					return false
				}
			}
			return true
		}
		for k, wv := range wm {
			if !v.JSONEqual(wv, gm[k]) {
				return false
			}
		}
		return true
	}
	return v.JSONEqual(want, got)
}

func compareCR(o *obj, expected v.Patch) {
	var changed []string
	for path, want := range expected {
		if path == "apiVersion" || path == "image" {
			continue
		}
		got := readCRPath(o, path)
		if !matchCRField(want, got) {
			changed = append(changed, path)
		}
	}
	if len(changed) > 0 {
		c.Check(drift(res(o.GetKind(), o.GetName()), "different managed CR fields: "+strings.Join(changed, ", ")))
	}
}

func (k *Kubernetes) prepareCRPatch(ctx context.Context, t *Task) {
	a := t.Action
	gvk := c.Must(parseCRGVK(a.APIVersion, a.ResourceKind))
	allowedPaths := allowedCRWritePaths(a.ManagedFields)
	r := a.Resource()
	o, err := k.getGVK(ctx, gvk, t.Target.Namespace, a.Name)
	c.Ensure(!apierrors.IsNotFound(err), apierrors.NewNotFound(schema.GroupResource{Group: gvk.Group, Resource: gvk.Kind}, a.Name))
	c.Check(err)
	c.Ensure(!del(o), drift(r, "deletion in progress"))
	c.Ensure(o.GetLabels()[appLabel] == "" || o.GetLabels()[appLabel] == t.Target.App, v.Err(409, v.CodeOwnershipConflict, "%s is labelled for a different app", r))
	for _, b := range t.Baselines {
		if b.Resource == r {
			c.Ensure(baseline(r, o) == b, drift(r, "CustomResource changed since preview"))
		}
	}

	ch := &v.Change{Resource: r, UID: uid(o), ResourceVersion: o.GetResourceVersion(), Marker: t.Op.ID}
	if old := t.Undo; old != nil {
		c.Ensure(!old.Created, drift(r, "CustomResource deletion is prohibited"))
		c.Ensure(old.UID == ch.UID, drift(r, "UID changed"))
		compareCR(o, old.After)
		for path := range old.Before {
			if path == "apiVersion" || path == "image" {
				continue
			}
			_, ok := allowedPaths[path]
			c.Ensure(ok, v.Err(403, v.CodeUnsupportedResource, "undo path %q is not in whitelisted managedFields", path))
		}
		ch.Before, ch.After = old.After, old.Before
	} else {
		primary := a.ManagedFields.PrimaryPath()
		oldImg := readCRPath(o, primary)
		ch.After = v.Patch{"apiVersion": a.APIVersion, "image": a.Image, primary: a.Image}
		ch.Before = v.Patch{"apiVersion": a.APIVersion, "image": oldImg, primary: oldImg}
		if a.ManagedFields.ConfigPath != "" && len(a.Data) > 0 {
			ch.After[a.ManagedFields.ConfigPath] = canonical(a.Data)
			liveCfg := c.As[M](readCRPath(o, a.ManagedFields.ConfigPath))
			beforeCfg := make(M, len(a.Data))
			for key := range a.Data {
				if liveCfg != nil {
					beforeCfg[key] = liveCfg[key]
				} else {
					beforeCfg[key] = nil
				}
			}
			ch.Before[a.ManagedFields.ConfigPath] = beforeCfg
		}
		if len(a.Fields) > 0 {
			ruleTypes := make(map[string]string, len(a.ManagedFields.Fields))
			for _, rf := range a.ManagedFields.Fields {
				ruleTypes[rf.Path] = cmp.Or(rf.Type, "scalar")
			}
			for path, rawVal := range a.Fields {
				typ, ok := ruleTypes[path]
				c.Ensure(ok, v.Err(403, v.CodeUnsupportedResource, "field path %q is not in whitelisted managedFields.fields", path))
				val := canonical(rawVal)
				if typ == "map" {
					mval, isMap := val.(M)
					c.Ensure(isMap && len(mval) > 0, v.Err(422, "INVALID_ACTION", "CustomResource map field %q requires a non-empty object", path))
					ch.After[path] = mval
					liveMap := c.As[M](readCRPath(o, path))
					beforeMap := make(M, len(mval))
					for key := range mval {
						if liveMap != nil {
							beforeMap[key] = liveMap[key]
						} else {
							beforeMap[key] = nil
						}
					}
					ch.Before[path] = beforeMap
				} else {
					ch.After[path] = val
					ch.Before[path] = readCRPath(o, path)
				}
			}
		}
	}
	c.Ensure(v.Size(ch) <= v.MaxSnapshot, v.Err(422, "SNAPSHOT_TOO_LARGE", "managed fields of %s exceed %d bytes", r, v.MaxSnapshot))
	t.Op.Change = ch
	claim, state := binding(ctx, k.DB, t.Target, ch, false, nil)
	c.SetIf(&t.discard, state.UID == "" && state.RetiredUID == "", func(ctx context.Context) error { return k.DB.Delete(ctx, store.Bindings, claim) })
}

func buildCRSSAPayload(a v.Action, live *obj, marker string, after v.Patch, allowedPaths map[string][]string) ([]byte, error) {
	patchObj := M{
		"apiVersion": a.APIVersion,
		"kind":       a.ResourceKind,
		"metadata": M{
			"name":            a.Name,
			"namespace":       live.GetNamespace(),
			"resourceVersion": live.GetResourceVersion(),
			"annotations":     M{opAnnotation: marker},
		},
	}
	for path, val := range after {
		if path == "apiVersion" || path == "image" {
			continue
		}
		segs, ok := allowedPaths[path]
		if !ok {
			return nil, v.Err(403, v.CodeUnsupportedResource, "field path %q is not in whitelisted managedFields", path)
		}
		if m, isMap := val.(M); isMap {
			nonNil := M{}
			for mk, mv := range m {
				if mv != nil {
					nonNil[mk] = mv
				}
			}
			if len(nonNil) > 0 {
				setNestedWritePath(patchObj, segs, nonNil)
			}
		} else if val != nil {
			setNestedWritePath(patchObj, segs, val)
		}
	}
	return json.Marshal(patchObj)
}

// SSA prunes keys omitted by their previous field manager. Keep our granular
// keys across every declared map path, and preserve the entire live value when
// replacing an atomic map, even on the first write to a map owned by another manager.
func crApplyFields(o *obj, manager string, fields *v.ManagedFieldsSpec, after v.Patch) v.Patch {
	primary := fields.PrimaryPath()
	scalarPaths := map[string]string{strings.TrimPrefix(primary, "."): primary}
	mapPaths := map[string]string{}
	if fields.ConfigPath != "" {
		mapPaths[strings.TrimPrefix(fields.ConfigPath, ".")] = fields.ConfigPath
	}
	for _, f := range fields.Fields {
		trimmed := strings.TrimPrefix(f.Path, ".")
		if f.Type == "map" {
			mapPaths[trimmed] = f.Path
		} else {
			scalarPaths[trimmed] = f.Path
		}
	}
	hasPrefix := func(prefix string) bool {
		dot := prefix + "."
		for p := range scalarPaths {
			if strings.HasPrefix(p, dot) {
				return true
			}
		}
		for p := range mapPaths {
			if strings.HasPrefix(p, dot) {
				return true
			}
		}
		return false
	}

	settings := make(map[string]M, len(mapPaths))
	scalars := map[string]any{}
	wholeMap := make(map[string]bool, len(mapPaths))
	granular := make(map[string]bool, len(mapPaths))
	var visit func(string, M, bool)
	visit = func(path string, owned M, ours bool) {
		if orig, isScalar := scalarPaths[path]; isScalar {
			if ours {
				if _, explicit := after[orig]; !explicit {
					if val := readCRPath(o, orig); val != nil {
						scalars[orig] = val
					}
				}
			}
			return
		}
		if orig, isMap := mapPaths[path]; isMap {
			if len(owned) == 0 {
				wholeMap[orig] = wholeMap[orig] || ours || after[orig] != nil
				return
			}
			granular[orig] = true
			if !ours {
				return
			}
			cur := settings[orig]
			if cur == nil {
				cur = M{}
				settings[orig] = cur
			}
			for key, val := range c.As[M](readCRPath(o, orig)) {
				if _, ok := owned["f:"+key]; ok {
					cur[key] = val
				}
			}
			return
		}
		if !hasPrefix(path) {
			c.Ensure(!ours, drift(res(o.GetKind(), o.GetName()), "previously managed CR field is outside the declared paths"))
			return
		}
		for name, children := range owned {
			if key, ok := strings.CutPrefix(name, "f:"); ok {
				visit(path+"."+key, c.As[M](children), ours)
			}
		}
	}
	hasMaps := len(mapPaths) > 0
	for _, raw := range sliceAt(o, "metadata", "managedFields") {
		entry := c.As[M](raw)
		ours := entry["manager"] == manager && entry["operation"] == "Apply"
		if entry["subresource"] == nil && (ours || hasMaps) {
			visit("spec", at[M](at[M](entry, "fieldsV1"), "f:spec"), ours)
		}
	}
	var patch v.Patch
	for orig, val := range scalars {
		if patch == nil {
			patch = maps.Clone(after)
		}
		patch[orig] = val
	}
	for _, orig := range mapPaths {
		cur := settings[orig]
		if wholeMap[orig] && !granular[orig] {
			cur = c.As[M](readCRPath(o, orig))
		}
		if len(cur) == 0 {
			continue
		}
		merged := maps.Clone(cur)
		maps.Copy(merged, c.As[M](after[orig]))
		if patch == nil {
			patch = maps.Clone(after)
		}
		patch[orig] = merged
	}
	if patch == nil {
		return after
	}
	return patch
}

func (k *Kubernetes) execCRPatch(ctx context.Context, t *Task, recovering bool) M {
	a, ch := t.Action, t.Op.Change
	ensureUnk(ch != nil, "missing durable change record")
	c.Ensure(!ch.Remove && !ch.Created, v.Err(403, v.CodeProtectedResource, "CustomResource creation or removal is prohibited in crPatch"))
	gvk := c.Must(parseCRGVK(a.APIVersion, a.ResourceKind))
	allowedPaths := allowedCRWritePaths(a.ManagedFields)
	cl, _, err := k.dynamicClient(gvk, t.Target.Namespace)
	c.Check(err)
	fm := crFieldManager(t.Target)

	var o *obj
	reconcile := recovering
	if !recovering {
		o = c.Must(cl.Get(ctx, a.Name, metav1.GetOptions{}))
		c.Ensure(uid(o) == ch.UID && !del(o), drift(ch.Resource, "UID changed or deletion in progress"))
		compareCR(o, ch.Before)
		prevGen, prevMarker, prevSpec := o.GetGeneration(), token(o), v.Digest(canonical(o.Object["spec"]))
		for attempt := 0; attempt < 3; attempt++ {
			if attempt > 0 {
				fresh, gerr := cl.Get(ctx, a.Name, metav1.GetOptions{})
				if gerr != nil || uid(fresh) != ch.UID || del(fresh) || fresh.GetGeneration() != prevGen || token(fresh) != prevMarker || v.Digest(canonical(fresh.Object["spec"])) != prevSpec || c.Try(func() { compareCR(fresh, ch.Before) }) != nil {
					break
				}
				o = fresh
			}
			after := crApplyFields(o, fm, a.ManagedFields, ch.After)
			// Bind the carried settings to this read so a concurrent operator
			// update cannot be overwritten by the forced apply.
			payload := c.Must(buildCRSSAPayload(a, o, t.Op.ID, after, allowedPaths))
			var patched *obj
			patched, err = cl.Patch(ctx, a.Name, types.ApplyPatchType, payload, metav1.PatchOptions{FieldManager: fm, Force: new(true)})
			if err == nil {
				o = patched
				break
			}
			if !apierrors.IsConflict(err) {
				break
			}
		}
		c.Ensure(err == nil || !definitive(err), err)
		reconcile = err != nil
	}
	t.discard = nil
	if reconcile {
		o, err = cl.Get(ctx, a.Name, metav1.GetOptions{})
		ensureUnk(err == nil && ch.Marker != "" && ch.Marker == t.Op.ID && !del(o) && token(o) == ch.Marker && (ch.UID == "" || uid(o) == ch.UID), "cannot verify the original CR SSA write by operation marker and UID")
	}
	ch.UID = uid(o)
	ensureUnk(token(o) == ch.Marker && c.Try(func() { compareCR(o, ch.After) }) == nil, "the observed CR managed fields or operation marker differ after SSA write")
	ensureUnk(c.Try(func() { binding(ctx, k.DB, t.Target, ch, true, nil) }) == nil, "CR SSA write observed, resource binding not confirmed")
	return M{
		"uid":             ch.UID,
		"resourceVersion": o.GetResourceVersion(),
		"generation":      o.GetGeneration(),
		"resource":        ch.Resource.String(),
		"apiVersion":      a.APIVersion,
		"fieldManager":    fm,
	}
}

func crReadinessOK(o *obj, wantImage string, spec *v.CRReadinessSpec) (string, bool, error) {
	if o == nil || del(o) {
		return "", false, nil
	}
	obsGen, hasObsGen, genErr := unstructured.NestedInt64(o.Object, "status", "observedGeneration")
	if genErr != nil {
		return "", false, nil
	}
	if hasObsGen && o.GetGeneration() > 0 && obsGen < o.GetGeneration() {
		return "", false, nil
	}
	obsImg := ""
	if spec != nil && spec.ImagePath != "" {
		val, found, err := evalReadPathAtGeneration(o.Object, spec.ImagePath, true, o.GetGeneration())
		if err != nil {
			return "", false, err
		}
		if !found || val == nil {
			return "", false, nil
		}
		switch val.(type) {
		case bool, string, int64, float64:
			obsImg = fmt.Sprint(val)
		default:
			return "", false, v.Err(422, "INVALID_RESOURCE", "readiness imagePath %s must select a scalar field", spec.ImagePath)
		}
		if wantImage != "" && obsImg != wantImage {
			return obsImg, false, nil
		}
	}
	if spec != nil {
		for _, cond := range spec.Conditions {
			val, found, err := evalReadPathAtGeneration(o.Object, cond.Path, true, o.GetGeneration())
			if err != nil {
				return obsImg, false, err
			}
			if !found || val == nil {
				return obsImg, false, nil
			}
			switch val.(type) {
			case bool, string, int64, float64:
				if fmt.Sprint(val) != cond.Equals {
					return obsImg, false, nil
				}
			default:
				return obsImg, false, v.Err(422, "INVALID_RESOURCE", "readiness condition %s must select a scalar field", cond.Path)
			}
		}
	}
	return obsImg, true, nil
}

func (k *Kubernetes) execCRReady(ctx context.Context, t *Task) {
	a := t.Action
	gvk := c.Must(parseCRGVK(a.APIVersion, a.ResourceKind))
	r := a.Resource()
	var result M
	poll(ctx, 500*time.Millisecond, &t.Op.Result, &result, func() bool {
		o := c.Must(k.getGVK(ctx, gvk, t.Target.Namespace, a.Name))
		c.Ensure(t.Op.ObservedUID == "" || uid(o) == t.Op.ObservedUID, drift(r, "CustomResource UID changed during readiness observation"))
		verifyExpected(o, r, t.Expected)
		obsImg, ok, err := crReadinessOK(o, a.Image, a.Readiness)
		c.Check(err)
		result = M{
			"name":          o.GetName(),
			"kind":          a.ResourceKind,
			"apiVersion":    a.APIVersion,
			"uid":           uid(o),
			"generation":    o.GetGeneration(),
			"observedImage": obsImg,
			"ready":         ok,
		}
		return ok
	})
	Succeed(&t.Op, result)
}

func (k *Kubernetes) crAdoptionCandidate(ctx context.Context, app v.Application) (*v.AdoptionCandidate, error) {
	if app.Workload == nil || app.Workload.ManagedFields == nil || app.Workload.ManagedFields.PrimaryPath() == "" {
		return nil, nil
	}
	gvk, err := parseCRGVK(app.Workload.APIVersion, app.Workload.ResourceKind)
	if err != nil {
		return nil, err
	}
	name := app.WorkloadName()
	o, gerr := k.getGVK(ctx, gvk, app.Target.Namespace, name)
	if apierrors.IsNotFound(gerr) {
		return nil, nil
	}
	if gerr != nil {
		return nil, gerr
	}
	if !unowned(o, app.Target.App) {
		return nil, nil
	}
	imgVal, found, err := evalReadPath(o.Object, app.Workload.ManagedFields.PrimaryPath(), false)
	if err != nil || !found {
		return nil, err
	}
	img := fmt.Sprint(imgVal)
	_, ready, rerr := crReadinessOK(o, img, app.Workload.Readiness)
	if rerr != nil {
		return nil, rerr
	}
	return &v.AdoptionCandidate{
		Slot:     v.Slot{Deployment: name, Track: "operator"},
		UID:      uid(o),
		Image:    img,
		Replicas: 1,
		Ready:    ready,
	}, nil
}

// The operator may default additional keys. Compare only the declared subset
// across configPath and managedFields.fields, and expose digests, never values.
func crSettingsDigests(o *obj, mf *v.ManagedFieldsSpec, config map[string]string, fields map[string]any) (string, string) {
	if len(config) == 0 && len(fields) == 0 {
		return "", ""
	}
	wantObj := M{}
	gotObj := M{}
	if len(config) > 0 && mf.ConfigPath != "" {
		live := c.As[M](readCRPath(o, mf.ConfigPath))
		selected := make(M, len(config))
		for key := range config {
			selected[key] = live[key]
		}
		wantObj[mf.ConfigPath] = canonical(config)
		gotObj[mf.ConfigPath] = selected
	}
	if len(fields) > 0 {
		ruleTypes := make(map[string]string, len(mf.Fields))
		for _, rf := range mf.Fields {
			ruleTypes[rf.Path] = cmp.Or(rf.Type, "scalar")
		}
		for path, rawWant := range fields {
			w := canonical(rawWant)
			wantObj[path] = w
			if ruleTypes[path] == "map" {
				wm := c.As[M](w)
				live := c.As[M](readCRPath(o, path))
				selected := make(M, len(wm))
				for key := range wm {
					selected[key] = live[key]
				}
				gotObj[path] = selected
			} else {
				gotObj[path] = readCRPath(o, path)
			}
		}
	}
	return v.Digest(wantObj), v.Digest(gotObj)
}

func stableCRConfig(o *obj, app v.Application, ref v.VersionRef) (string, string) {
	mf := app.Workload.ManagedFields
	if mf.ConfigPath == "" && len(mf.Fields) == 0 {
		return "", ""
	}
	for _, art := range app.Versions {
		if art.Version == ref.Version {
			if ref.ArtifactDigest != "" && v.Digest(art) != ref.ArtifactDigest {
				return ref.ArtifactDigest, "artifact changed"
			}
			return crSettingsDigests(o, mf, art.Config, art.Fields)
		}
	}
	// Patrol reads the declaration without the CI catalog. An image-only pin
	// needs no inline settings. A missing configured artifact cannot be proven.
	plain := v.Artifact{Version: ref.Version, Image: ref.Image, Replicas: ref.Replicas}
	if ref.ArtifactDigest == "" || v.Digest(plain) == ref.ArtifactDigest {
		return "", ""
	}
	if ref.Adopted != nil && ref.Replicas == 1 {
		plain.Replicas = 0 // Adoption defaults omitted replicas to one.
		if v.Digest(plain) == ref.ArtifactDigest {
			return "", ""
		}
	}
	return ref.ArtifactDigest, "artifact unavailable"
}

func (k *Kubernetes) inspectCRAdoption(ctx context.Context, app v.Application, version string) (ref v.VersionRef) {
	w := app.Workload
	c.Ensure(w != nil && w.ManagedFields != nil && w.ManagedFields.PrimaryPath() != "", adoptErr(res("CustomResource", app.WorkloadName()), "CustomResource workload requires managedFields.imagePath or managedFields.versionPath"))
	gvk := c.Must(parseCRGVK(w.APIVersion, w.ResourceKind))
	name := app.WorkloadName()
	r := res(w.ResourceKind, name)
	o, err := k.getGVK(ctx, gvk, app.Target.Namespace, name)
	c.Ensure(!apierrors.IsNotFound(err), adoptErr(r, "CustomResource not found"))
	c.Check(err)
	c.Ensure(unowned(o, app.Target.App) && uid(o) != "", adoptErr(r, "CustomResource is deleting, foreign-owned or labelled for another target"))

	imgVal := readCRPath(o, w.ManagedFields.PrimaryPath())
	img, ok := imgVal.(string)
	c.Ensure(ok && img != "", adoptErr(r, "CustomResource primary managed field is missing or non-string"))

	for _, art := range app.Versions {
		if (version == "" || art.Version == version) && art.Image == img {
			if want, got := crSettingsDigests(o, w.ManagedFields, art.Config, art.Fields); want != got {
				continue
			}
			c.Ensure(ref.Version == "", v.Err(409, "AMBIGUOUS_VERSION", "select the matching releaseVersion explicitly"))
			ref.Version, ref.Image, ref.Replicas, ref.ConfigMap, ref.ArtifactDigest, ref.ConfigDigest = art.Version, art.Image, cmp.Or(art.Replicas, 1), art.ConfigMap, v.Digest(art), c.Pick(art.ConfigMap != "", v.Digest(art.Config), "")
		}
	}
	c.Ensure(ref.Version != "", v.Err(409, "ARTIFACT_MISMATCH", "register a version matching the live CustomResource image and managed settings"))

	_, ready, rerr := crReadinessOK(o, ref.Image, w.Readiness)
	c.Check(rerr)
	c.Ensure(ready, adoptErr(r, "CustomResource readiness assertions are not satisfied"))

	ref.Slot = v.Slot{Deployment: name, Track: "operator"}
	ref.Adopted = &v.Adoption{Resources: []v.Baseline{baseline(r, o)}}
	return ref
}

func (k *workloadView) checkCRStable(ctx context.Context, app v.Application, ref v.VersionRef) {
	w := app.Workload
	c.Ensure(w != nil && w.ManagedFields != nil, drift(res("CustomResource", app.WorkloadName()), "missing CustomResource workload spec"))
	gvk := c.Must(parseCRGVK(w.APIVersion, w.ResourceKind))
	r := res(w.ResourceKind, app.WorkloadName())
	o, gerr := k.getGVK(ctx, gvk, app.Target.Namespace, r.Name)
	c.Ensure(!apierrors.IsNotFound(gerr), drift(r, "stable CustomResource disappeared"))
	c.Check(gerr)
	k.owned(ctx, app.Target, r, o)
	c.Ensure(unowned(o, app.Target.App), drift(r, "CustomResource has foreign controller or app label"))
	c.Ensure(readCRPath(o, w.ManagedFields.PrimaryPath()) == ref.Image, drift(r, "CustomResource managed image drifted"))
	want, got := stableCRConfig(o, app, ref)
	c.Ensure(want == got, drift(r, "CustomResource managed configuration drifted or cannot be verified"))
	_, ready, rerr := crReadinessOK(o, ref.Image, w.Readiness)
	c.Check(rerr)
	c.Ensure(ready, drift(r, "stable CustomResource readiness assertions failed"))
}

func (k *Kubernetes) observeCRStable(ctx context.Context, app v.Application, ref v.VersionRef) stableCheck {
	x := stableCheck{k: k, app: app, ref: ref, Inspection: v.Inspection{Status: "Healthy", Health: "Healthy", Differences: []v.Difference{}}, gateway: true}
	w := app.Workload
	if w == nil || w.ManagedFields == nil {
		x.Status, x.Health = "Drifted", "Unhealthy"
		return x
	}
	gvk, err := parseCRGVK(w.APIVersion, w.ResourceKind)
	c.Check(err)
	r := res(w.ResourceKind, app.WorkloadName())
	o, gerr := k.getGVK(ctx, gvk, app.Target.Namespace, r.Name)
	if apierrors.IsNotFound(gerr) {
		x.diff(true, r, nil, "presence", "present", "missing", false, false)
		x.Health = "Unhealthy"
		return x
	}
	c.Check(gerr)
	if err := c.Try(func() { k.owned(ctx, app.Target, r, o) }); err != nil {
		c.Ensure(isFault(err, "RESOURCE_DRIFT"), err)
		x.diff(true, r, o, "ownership", "bound UID", "missing or replaced", false, false)
		x.Health = "Unhealthy"
		return x
	}
	x.diff(!unowned(o, app.Target.App), r, o, "ownership", "managed", "foreign controller or label", false, false)
	primary := w.ManagedFields.PrimaryPath()
	gotImg := fmt.Sprint(readCRPath(o, primary))
	x.ObservedImage = c.Pick(len(gotImg) > 384, displayField("image", gotImg), gotImg)
	want, got := stableCRConfig(o, app, ref)
	x.ObservedVersion = c.Pick(gotImg == ref.Image && want == got, ref.Version, "")
	if gotImg != ref.Image {
		for _, art := range app.Versions {
			if art.Image != gotImg || art.Version == ref.Version {
				continue
			}
			if expected, actual := crSettingsDigests(o, w.ManagedFields, art.Config, art.Fields); expected != actual {
				continue
			}
			if x.ObservedVersion != "" {
				x.ObservedVersion = "" // Ambiguous matches cannot establish a version.
				break
			}
			x.ObservedVersion = art.Version
		}
	}
	x.diff(gotImg != ref.Image, r, o, primary, ref.Image, gotImg, false, false)
	x.diff(want != got, r, o, "managedConfig", want, got, false, false)
	_, ready, rerr := crReadinessOK(o, ref.Image, w.Readiness)
	c.Check(rerr)
	x.ready = ready
	x.diff(!ready, r, o, "readiness", "healthy", "not ready", false, true)
	x.Status = c.Pick(x.Status == "Healthy", x.Health, x.Status)
	return x
}

func (k *Kubernetes) verifyCRGate(ctx context.Context, r *v.Run) {
	var latestReady *v.Attempt
	for i := len(r.Steps) - 1; i >= 0; i-- {
		if a := &r.Steps[i]; !a.Manual && a.UndoOf == "" && a.State == v.Succeeded && a.Type == "crReady" {
			latestReady = a
			break
		}
	}
	c.Ensure(latestReady != nil, v.Err(409, "NOT_READY", "CustomResource readiness evidence is missing"))
	idx := len(r.Plan.Steps) - 1
	for ; idx >= 0; idx-- {
		if r.Plan.Steps[idx].ID == latestReady.StepID {
			break
		}
	}
	c.Ensure(idx >= 0, v.Err(409, "NOT_READY", "CustomResource readiness step not found in plan"))
	act := r.Plan.Steps[idx].Action
	gvk := c.Must(parseCRGVK(act.APIVersion, act.ResourceKind))
	o := c.Must(k.getGVK(ctx, gvk, r.Target.Namespace, act.Name))
	wantUID := at[string](latestReady.Result, "uid")
	c.Ensure(wantUID == "" || uid(o) == wantUID, drift(act.Resource(), "CustomResource UID changed while waiting at gate"))
	_, ok, err := crReadinessOK(o, act.Image, act.Readiness)
	c.Check(err)
	c.Ensure(ok, v.Err(409, "NOT_READY", "CustomResource readiness changed while waiting"))
}
