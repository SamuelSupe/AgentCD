package executor

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	v "agentcd/api/v1alpha1"
	c "agentcd/internal/contract"
	"agentcd/internal/store"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/util/csaupgrade"
	"k8s.io/client-go/util/retry"
)

type bundleKey struct {
	gvk       v.GVK
	namespace string
	name      string
}

// Versions of the same API resource share one Kubernetes object and UID.
func bundleIdentity(gvk v.GVK, ns, name string) bundleKey {
	gvk.Version = ""
	return bundleKey{gvk, ns, name}
}

func bundleFieldManager(b v.ManifestBundle) string {
	fm := b.FieldManager()
	if len(fm) <= 128 {
		return fm
	}
	return "agentcd.io/bundle:" + v.Hash(b.Target.String())[:40]
}

func bundleApplyTier(kind string) int {
	switch kind {
	case "Namespace", "CustomResourceDefinition":
		return 0
	case "ServiceAccount", "ClusterRole", "Role":
		return 1
	case "ClusterRoleBinding", "RoleBinding":
		return 2
	case "ConfigMap", "SecretStore", "ClusterSecretStore", "StorageClass", "PriorityClass", "ResourceQuota", "LimitRange":
		return 3
	case "ExternalSecret":
		return 4
	case "Service", "PodDisruptionBudget", "NetworkPolicy":
		return 5
	case "Gateway", "HTTPRoute", "GRPCRoute", "ReferenceGrant", "Ingress", "IngressClass":
		return 6
	default:
		return 7
	}
}

func bundleObjectDigest(o *obj) string {
	return bundleDigestWithRevision(o, false)
}

// Normalize allocations on disposable copies only. Keep the actual values in
// the applied inventory and compare any allocation requested by the manifest.
func normalizeBundleAllocations(manifest, result *obj) {
	switch result.GetAPIVersion() + "/" + result.GetKind() {
	case "v1/Service":
		spec := mapAt(result, "spec")
		if textAt(manifest, "spec", "clusterIP") == "" && len(sliceAt(manifest, "spec", "clusterIPs")) == 0 && spec["clusterIP"] != "None" {
			delete(spec, "clusterIP")
			delete(spec, "clusterIPs")
		}
		if integer(manifest, "spec", "healthCheckNodePort") == 0 {
			delete(spec, "healthCheckNodePort")
		}
		for _, raw := range sliceAt(result, "spec", "ports") {
			p := c.As[M](raw)
			for _, input := range sliceAt(manifest, "spec", "ports") {
				desired := c.As[M](input)
				if valueInt(p["port"]) == valueInt(desired["port"]) &&
					cmp.Or(at[string](p, "protocol"), "TCP") == cmp.Or(at[string](desired, "protocol"), "TCP") && valueInt(desired["nodePort"]) == 0 {
					delete(p, "nodePort")
					break
				}
			}
		}
	case "batch/v1/Job":
		if uid(result) == "" || field(result, "spec", "manualSelector") == true {
			return
		}
		for _, labels := range []M{mapAt(result, "metadata", "labels"), mapAt(result, "spec", "selector", "matchLabels"),
			mapAt(result, "spec", "template", "metadata", "labels")} {
			for _, key := range []string{"batch.kubernetes.io/controller-uid", "controller-uid"} {
				if labels[key] == uid(result) {
					labels[key] = "<job-uid>"
				}
			}
		}
	case "v1/Pod":
		for _, raw := range sliceAt(result, "spec", "volumes") {
			volume := c.As[M](raw)
			name := at[string](volume, "name")
			if !strings.HasPrefix(name, "kube-api-access-") || !isKubeAPIAccessVolume(volume) ||
				slices.ContainsFunc(sliceAt(manifest, "spec", "volumes"), func(v any) bool { return c.As[M](v)["name"] == name }) {
				continue
			}
			volume["name"] = "<service-account-volume>"
			for _, kind := range []string{"initContainers", "containers", "ephemeralContainers"} {
				for _, container := range sliceAt(result, "spec", kind) {
					for _, mount := range at[[]any](c.As[M](container), "volumeMounts") {
						if m := c.As[M](mount); m["name"] == name &&
							at[string](m, "mountPath") == "/var/run/secrets/kubernetes.io/serviceaccount" &&
							m["readOnly"] == true {
							m["name"] = volume["name"]
						}
					}
				}
			}
		}
	}
}

func isKubeAPIAccessVolume(volume M) bool {
	if len(volume) != 2 {
		return false
	}
	proj := at[M](volume, "projected")
	if proj == nil {
		return false
	}
	sources := at[[]any](proj, "sources")
	if len(sources) == 0 {
		return false
	}
	for _, rawSrc := range sources {
		src := c.As[M](rawSrc)
		if len(src) != 1 {
			return false
		}
		if _, ok := src["serviceAccountToken"]; ok {
			continue
		}
		if cm := at[M](src, "configMap"); cm != nil && at[string](cm, "name") == "kube-root-ca.crt" {
			continue
		}
		if da := at[M](src, "downwardAPI"); da != nil {
			items := at[[]any](da, "items")
			if len(items) == 0 {
				return false
			}
			ok := true
			for _, rawItem := range items {
				it := c.As[M](rawItem)
				if at[string](at[M](it, "fieldRef"), "fieldPath") != "metadata.namespace" {
					ok = false
					break
				}
			}
			if ok {
				continue
			}
		}
		return false
	}
	return true
}

func isDeferredQuantityPath(path string) bool {
	return strings.Contains(path, ".resources.limits.") ||
		strings.Contains(path, ".resources.requests.") ||
		strings.HasPrefix(path, ".spec.hard.") ||
		strings.HasPrefix(path, ".spec.limits[].") ||
		strings.Contains(path, ".spec.capacity.") ||
		strings.HasSuffix(path, ".emptyDir.sizeLimit") ||
		strings.Contains(path, ".spec.overhead.")
}

func isDeferredExactMapPath(path string) bool {
	return path == ".data" || path == ".binaryData" || path == ".stringData"
}

func isDeferredStrictEmptyMapPath(path string) bool {
	return isDeferredExactMapPath(path) ||
		strings.HasSuffix(path, ".podSelector") ||
		strings.HasSuffix(path, ".namespaceSelector") ||
		strings.HasSuffix(path, ".matchLabels") ||
		path == ".metadata.annotations" ||
		path == ".metadata.labels"
}

func isDeferredEmptyCollection(v any) bool {
	switch x := v.(type) {
	case map[string]any:
		return len(x) == 0
	case []any:
		return len(x) == 0
	default:
		return false
	}
}

func isPodServiceAccountVolume(item any) bool {
	m, ok := item.(map[string]any)
	return ok && m["name"] == "<service-account-volume>"
}

func toDeferredFloat(x any) (float64, bool) {
	switch n := x.(type) {
	case int:
		return float64(n), true
	case int32:
		return float64(n), true
	case int64:
		return float64(n), true
	case float64:
		return n, true
	case json.Number:
		f, err := n.Float64()
		return f, err == nil
	default:
		return 0, false
	}
}

func isFinalizerOnlyFieldsV1(raw []byte) bool {
	if len(raw) == 0 {
		return false
	}
	var root map[string]any
	if json.Unmarshal(raw, &root) != nil || len(root) == 0 {
		return false
	}
	for k, val := range root {
		if k != "f:metadata" {
			return false
		}
		meta, ok := val.(map[string]any)
		if !ok || len(meta) == 0 {
			return false
		}
		for mk := range meta {
			if mk != "f:finalizers" {
				return false
			}
		}
	}
	return true
}

func hasForeignDeferredManager(live *obj, fm string) bool {
	if live == nil {
		return false
	}
	for _, entry := range live.GetManagedFields() {
		if entry.Subresource == "" && entry.Manager != "" && entry.Manager != fm {
			if entry.FieldsV1 == nil || !isFinalizerOnlyFieldsV1(entry.FieldsV1.Raw) {
				return true
			}
		}
	}
	return false
}

func stripUndeclaredKeys(wantMap, gotMap M, keys ...string) {
	if gotMap == nil {
		return
	}
	for _, k := range keys {
		if _, declared := wantMap[k]; !declared {
			delete(gotMap, k)
		}
	}
}

func hasSecurityContextEscalation(sc any) bool {
	m, ok := sc.(map[string]any)
	if !ok || len(m) == 0 {
		return false
	}
	for k, val := range m {
		switch k {
		case "privileged", "allowPrivilegeEscalation":
			if b, ok := val.(bool); ok && b {
				return true
			}
		case "runAsNonRoot", "readOnlyRootFilesystem":
			if b, ok := val.(bool); ok && !b {
				return true
			}
		case "runAsUser":
			if f, ok := toDeferredFloat(val); ok && f == 0 {
				return true
			}
		case "capabilities":
			if cm, ok := val.(map[string]any); ok {
				if adds, ok := cm["add"].([]any); ok && len(adds) > 0 {
					return true
				}
			}
		case "procMount":
			if s, ok := val.(string); ok && s != "" && s != "Default" {
				return true
			}
		case "seLinuxOptions", "windowsOptions":
			if sm, ok := val.(map[string]any); ok && len(sm) > 0 {
				return true
			}
		case "seccompProfile":
			if sm, ok := val.(map[string]any); ok {
				if t, _ := sm["type"].(string); t == "Unconfined" {
					return true
				}
			}
		}
	}
	return false
}

func unexpectedDeferredKey(k string, gv any, path string, isPod bool) bool {
	if gv == nil || isDeferredEmptyCollection(gv) {
		return false
	}
	if strings.HasSuffix(path, ".securityContext") {
		return hasSecurityContextEscalation(map[string]any{k: gv})
	}
	if path == ".metadata" && k == "annotations" {
		return true
	}
	switch k {
	case "initContainers", "ephemeralContainers", "env", "envFrom", "command", "args",
		"externalIPs", "rules", "subjects", "roleRef":
		return true
	case "volumes", "volumeMounts":
		if isPod {
			if list, ok := gv.([]any); ok {
				for _, item := range list {
					if !isPodServiceAccountVolume(item) {
						return true
					}
				}
				return false
			}
		}
		return true
	case "hostNetwork", "hostPID", "hostIPC", "automountServiceAccountToken":
		b, ok := gv.(bool)
		return ok && b
	case "serviceAccountName", "serviceAccount":
		s, ok := gv.(string)
		if !ok || s == "" {
			return false
		}
		return !(isPod && s == "default")
	case "imagePullSecrets":
		return !isPod
	case "securityContext":
		return hasSecurityContextEscalation(gv)
	default:
		return false
	}
}

// deferredManifestPreserved strictly verifies that Kubernetes API defaulting
// did not mutate submitted values, append slice items (such as sidecars, RBAC
// rules or subjects), inject keys into data maps, inject security-sensitive
// fields, or turn explicitly empty restrictive maps/slices into non-empty ones,
// while tolerating semantic resource quantity canonicalization, omitempty empty
// collections, and normalized API allocations.
func deferredManifestPreserved(manifest, preview *obj) bool {
	if manifest == nil || preview == nil {
		return false
	}
	want := manifest.DeepCopy()
	norm := preview.DeepCopy()
	normalizeBundleAllocations(manifest, want)
	normalizeBundleAllocations(manifest, norm)
	stripUndeclaredKeys(mapAt(want, "metadata", "annotations"), mapAt(norm, "metadata", "annotations"), opAnnotation)
	if manifest.GetAPIVersion() == "apps/v1" && manifest.GetKind() == "Deployment" {
		stripUndeclaredKeys(mapAt(want, "metadata", "annotations"), mapAt(norm, "metadata", "annotations"), "deployment.kubernetes.io/revision")
	}
	if manifest.GetAPIVersion() == "batch/v1" && manifest.GetKind() == "Job" {
		jobLabels := []string{"batch.kubernetes.io/job-name", "job-name", "batch.kubernetes.io/controller-uid", "controller-uid"}
		stripUndeclaredKeys(mapAt(want, "metadata", "labels"), mapAt(norm, "metadata", "labels"), jobLabels...)
		stripUndeclaredKeys(mapAt(want, "spec", "selector", "matchLabels"), mapAt(norm, "spec", "selector", "matchLabels"), jobLabels...)
		stripUndeclaredKeys(mapAt(want, "spec", "template", "metadata", "labels"), mapAt(norm, "spec", "template", "metadata", "labels"), jobLabels...)
	}
	isPod := manifest.GetAPIVersion() == "v1" && manifest.GetKind() == "Pod"
	return matchDeferredValue(want.Object, norm.Object, "", isPod)
}

func matchDeferredValue(want, got any, path string, isPod bool) bool {
	if want == nil {
		return got == nil
	}
	switch w := want.(type) {
	case map[string]any:
		g, ok := got.(map[string]any)
		if !ok {
			return false
		}
		if len(w) == 0 && isDeferredStrictEmptyMapPath(path) {
			return len(g) == 0
		}
		if isDeferredExactMapPath(path) && len(g) != len(w) {
			return false
		}
		for k, wv := range w {
			gv, exists := g[k]
			if !exists {
				if isDeferredEmptyCollection(wv) {
					continue
				}
				return false
			}
			if !matchDeferredValue(wv, gv, path+"."+k, isPod) {
				return false
			}
		}
		for k, gv := range g {
			if _, declared := w[k]; !declared && unexpectedDeferredKey(k, gv, path, isPod) {
				return false
			}
		}
		return true
	case []any:
		g, ok := got.([]any)
		if !ok {
			return false
		}
		filtered := g
		if isPod && (path == ".spec.volumes" || strings.HasSuffix(path, ".volumeMounts")) {
			if !slices.ContainsFunc(w, isPodServiceAccountVolume) {
				filtered = make([]any, 0, len(g))
				for _, item := range g {
					if !isPodServiceAccountVolume(item) {
						filtered = append(filtered, item)
					}
				}
			}
		}
		if len(w) != len(filtered) {
			return false
		}
		for i := range w {
			if !matchDeferredValue(w[i], filtered[i], path+"[]", isPod) {
				return false
			}
		}
		return true
	case string:
		if g, ok := got.(string); ok {
			if w == g {
				return true
			}
			if w != "" && isDeferredQuantityPath(path) {
				q1, err1 := resource.ParseQuantity(w)
				q2, err2 := resource.ParseQuantity(g)
				return err1 == nil && err2 == nil && q1.Cmp(q2) == 0
			}
			return false
		}
		if _, okG := toDeferredFloat(got); okG && w != "" && isDeferredQuantityPath(path) {
			q1, err1 := resource.ParseQuantity(w)
			q2, err2 := resource.ParseQuantity(fmt.Sprint(got))
			return err1 == nil && err2 == nil && q1.Cmp(q2) == 0
		}
		return false
	case bool:
		g, ok := got.(bool)
		return ok && w == g
	default:
		if fa, okA := toDeferredFloat(want); okA {
			if fb, okB := toDeferredFloat(got); okB {
				return fa == fb
			}
			if gs, okG := got.(string); okG && isDeferredQuantityPath(path) {
				q1, err1 := resource.ParseQuantity(fmt.Sprint(want))
				q2, err2 := resource.ParseQuantity(gs)
				return err1 == nil && err2 == nil && q1.Cmp(q2) == 0
			}
			return false
		}
		return v.JSONEqual(want, got)
	}
}

func bundleReviewedDigest(o *obj, reviewed string) string {
	actual := bundleObjectDigest(o)
	if reviewed == "" || actual == reviewed || o == nil {
		return actual
	}
	// Earlier inventories omitted finalizers. A controller can also add its
	// own after admission. Never ignore a change to a recorded finalizer.
	if len(o.GetFinalizers()) > 0 {
		legacy := o.DeepCopy()
		legacy.SetFinalizers(nil)
		if bundleReviewedDigest(legacy, reviewed) == reviewed {
			return reviewed
		}
	}
	switch o.GetAPIVersion() + "/" + o.GetKind() {
	case "apps/v1/Deployment":
		// Older inventories included the Deployment controller's revision.
		if o.GetAnnotations()["deployment.kubernetes.io/revision"] != "" && bundleDigestWithRevision(o, true) == reviewed {
			return reviewed
		}
	case "v1/Pod":
		// The scheduler may assign a node after POST. Match the complete
		// unscheduled object, never a change to an explicitly chosen node.
		if textAt(o, "spec", "nodeName") != "" {
			before := o.DeepCopy()
			delete(mapAt(before, "spec"), "nodeName")
			if bundleObjectDigest(before) == reviewed {
				return reviewed
			}
		}
	}
	return actual
}

func bundleDigestWithRevision(o *obj, keepRevision bool) string {
	if o == nil {
		return ""
	}
	clean := make(M, len(o.Object))
	for key, val := range o.Object {
		if key == "status" {
			continue
		}
		if key == "metadata" {
			metaMap := M{
				"name":      o.GetName(),
				"namespace": o.GetNamespace(),
			}
			if lbls := o.GetLabels(); len(lbls) > 0 {
				metaMap["labels"] = lbls
			}
			if refs := o.GetOwnerReferences(); len(refs) != 0 {
				metaMap["ownerReferences"] = refs
			}
			finalizers := o.GetFinalizers()
			if del(o) {
				finalizers = slices.DeleteFunc(finalizers, func(f string) bool { return f == metav1.FinalizerDeleteDependents })
			}
			if len(finalizers) > 0 {
				slices.Sort(finalizers)
				metaMap["finalizers"] = finalizers
			}
			if anns := maps.Clone(o.GetAnnotations()); len(anns) > 0 {
				delete(anns, opAnnotation)
				delete(anns, "kubectl.kubernetes.io/last-applied-configuration")
				if !keepRevision && o.GetAPIVersion() == "apps/v1" && o.GetKind() == "Deployment" {
					delete(anns, "deployment.kubernetes.io/revision")
				}
				if len(anns) > 0 {
					metaMap["annotations"] = anns
				}
			}
			clean["metadata"] = metaMap
			continue
		}
		clean[key] = canonical(val)
	}
	return v.Digest(clean)
}

func gvkFromSchema(g schema.GroupVersionKind) v.GVK {
	return v.GVK{Group: g.Group, Version: g.Version, Kind: g.Kind}
}

func schemaFromGVK(g v.GVK) schema.GroupVersionKind {
	return schema.GroupVersionKind{Group: g.Group, Version: g.Version, Kind: g.Kind}
}

func bundleBindingNamespace(ns string) string {
	if ns == "" {
		return "_cluster"
	}
	return ns
}

func bundleBindingKey(gvk v.GVK, ns, name string) (v.Resource, string) {
	r := v.Resource{Kind: gvk.Kind, Name: name}
	return r, r.BindingName(bundleBindingNamespace(ns))
}

func isDefinitiveBundleErr(err error) bool {
	return definitive(err) || isFault(err)
}

type bundleUnknownErr struct{ err error }

func (e bundleUnknownErr) Error() string { return e.err.Error() }
func (e bundleUnknownErr) Unwrap() error { return e.err }

func wrapBundleUnknown(err error) error {
	if err == nil {
		return nil
	}
	return bundleUnknownErr{err: err}
}

func bundleDeclaredGVRs(manifests []*unstructured.Unstructured) map[schema.GroupVersionKind]gvrInfo {
	out := map[schema.GroupVersionKind]gvrInfo{}
	for _, raw := range manifests {
		if raw == nil {
			continue
		}
		gvk := raw.GroupVersionKind()
		if gvk.Group != "apiextensions.k8s.io" || gvk.Version != "v1" || gvk.Kind != "CustomResourceDefinition" {
			continue
		}
		group := textAt(raw, "spec", "group")
		scope := textAt(raw, "spec", "scope")
		kind := textAt(raw, "spec", "names", "kind")
		plural := textAt(raw, "spec", "names", "plural")
		if group == "" || kind == "" || plural == "" || !c.OneOf(scope, "Namespaced", "Cluster") {
			continue
		}
		namespaced := scope == "Namespaced"
		for _, item := range sliceAt(raw, "spec", "versions") {
			vm := c.As[M](item)
			verName := at[string](vm, "name")
			if verName == "" || vm["served"] != true {
				continue
			}
			out[schema.GroupVersionKind{Group: group, Version: verName, Kind: kind}] = gvrInfo{
				gvr:        schema.GroupVersionResource{Group: group, Version: verName, Resource: plural},
				namespaced: namespaced,
			}
		}
	}
	return out
}

func (k *Kubernetes) validateBundleManifests(bundle v.ManifestBundle, manifests []*unstructured.Unstructured) ([]*unstructured.Unstructured, error) {
	if len(manifests) == 0 {
		return nil, v.Err(422, "INVALID_RESOURCE", "ManifestBundle contains no manifests")
	}
	if len(manifests) > v.MaxBundleResources {
		return nil, v.Err(422, "INVALID_RESOURCE", "ManifestBundle exceeds maximum of %d resources (got %d)", v.MaxBundleResources, len(manifests))
	}
	if len(bundle.Scope.AllowedGVKs) == 0 || len(bundle.Scope.AllowedGVKs) > v.MaxBundleAllowedGVKs {
		return nil, v.Err(422, v.CodeUnsupportedResource, "ManifestBundle requires 1..%d explicit allowedGVKs", v.MaxBundleAllowedGVKs)
	}
	if len(bundle.Scope.Namespaces) > v.MaxBundleNamespaces {
		return nil, v.Err(422, "INVALID_RESOURCE", "ManifestBundle exceeds maximum of %d namespaces", v.MaxBundleNamespaces)
	}

	allowedGVKs := make(map[v.GVK]bool, len(bundle.Scope.AllowedGVKs))
	for _, g := range bundle.Scope.AllowedGVKs {
		sg := schemaFromGVK(g)
		if isForbiddenSecretGVK(sg) {
			return nil, v.Err(403, v.CodeUnsupportedResource, "FORBIDDEN: %s is prohibited in ManifestBundle allowedGVKs", g)
		}
		if g.Version == "" || g.Kind == "" {
			return nil, v.Err(422, v.CodeUnsupportedResource, "allowedGVK %s must specify version and kind", g)
		}
		allowedGVKs[g] = true
	}

	// ResourceBinding keys omit both group and version. Two such objects
	// cannot share a binding even when their API groups differ.
	seen := make(map[string]v.GVK, len(manifests))
	ordered := make([]*unstructured.Unstructured, 0, len(manifests))
	inBundleGVRs := bundleDeclaredGVRs(manifests)

	for i, raw := range manifests {
		if raw == nil {
			return nil, v.Err(422, "INVALID_RESOURCE", "manifest[%d] is nil", i)
		}
		gvk := raw.GroupVersionKind()
		if gvk.Version == "" || gvk.Kind == "" || raw.GetName() == "" {
			return nil, v.Err(422, "INVALID_RESOURCE", "manifest[%d] requires apiVersion, kind, and metadata.name", i)
		}
		// HARD-CODED SECURITY INVARIANT: NEVER read or write v1/Secret.
		if isForbiddenSecretGVK(gvk) {
			return nil, v.Err(403, v.CodeUnsupportedResource, "FORBIDDEN: v1/Secret cannot be read or written by ManifestBundle")
		}
		vg := gvkFromSchema(gvk)
		if !allowedGVKs[vg] {
			return nil, v.Err(403, v.CodeUnsupportedResource, "GVK %s is not in ManifestBundle allowedGVKs", vg)
		}
		if !unowned(raw, bundle.Target.App) {
			return nil, v.Err(409, v.CodeOwnershipConflict, "%s/%s must not declare another controller, app or deletion", gvk.Kind, raw.GetName())
		}
		gvr, namespaced, err := k.resolveGVR(gvk)
		if err != nil {
			if info, ok := inBundleGVRs[gvk]; ok && isFault(err, v.CodeUnsupportedResource) {
				gvr, namespaced, err = info.gvr, info.namespaced, nil
			} else {
				return nil, err
			}
		}
		if gvr.Group == "" && strings.EqualFold(gvr.Resource, "secrets") {
			return nil, v.Err(403, v.CodeUnsupportedResource, "FORBIDDEN: v1/Secret resource cannot be read or written by ManifestBundle")
		}

		cp := raw.DeepCopy()
		objNS := cp.GetNamespace()
		if namespaced {
			if objNS == "" {
				objNS = bundle.Target.Namespace
				cp.SetNamespace(objNS)
			}
			if !slices.Contains(bundle.Scope.Namespaces, objNS) {
				return nil, v.Err(403, "FORBIDDEN", "resource %s/%s in namespace %q is outside bundle scope.namespaces", vg.Kind, cp.GetName(), objNS)
			}
		} else {
			if objNS != "" {
				return nil, v.Err(422, "INVALID_RESOURCE", "cluster-scoped resource %s/%s must not set namespace", vg.Kind, cp.GetName())
			}
			if gvk.Group == "" && strings.EqualFold(gvk.Kind, "Namespace") && !slices.Contains(bundle.Scope.Namespaces, cp.GetName()) {
				return nil, v.Err(403, v.CodeUnsupportedResource, "Namespace %q is outside ManifestBundle scope.namespaces", cp.GetName())
			}
		}
		_, key := bundleBindingKey(vg, objNS, cp.GetName())
		if other, exists := seen[key]; exists {
			return nil, v.Err(422, "INVALID_RESOURCE", "%s and %s share a binding for %s/%s in ManifestBundle", other, vg, objNS, cp.GetName())
		}
		seen[key] = vg
		ordered = append(ordered, cp)
	}
	for _, check := range bundle.HealthChecks {
		_, key := bundleBindingKey(check.GVK, check.Namespace, check.Name)
		if !bundle.WaitReady || seen[key] != check.GVK || len(check.Conditions) == 0 {
			return nil, v.Err(422, "INVALID_RESOURCE", "health check requires waitReady and an object in this bundle: %s %s/%s", check.GVK, check.Namespace, check.Name)
		}
		for _, cond := range check.Conditions {
			if _, err := parseReadPath(cond.Path, true); err != nil {
				return nil, err
			}
		}
	}

	slices.SortFunc(ordered, func(a, b *unstructured.Unstructured) int {
		ga, gb := a.GroupVersionKind(), b.GroupVersionKind()
		return cmp.Or(
			cmp.Compare(bundleApplyTier(ga.Kind), bundleApplyTier(gb.Kind)),
			strings.Compare(a.GetNamespace(), b.GetNamespace()),
			strings.Compare(ga.Group, gb.Group),
			strings.Compare(ga.Version, gb.Version),
			strings.Compare(ga.Kind, gb.Kind),
			strings.Compare(a.GetName(), b.GetName()),
		)
	})
	return ordered, nil
}

type bundleBindingIndex struct {
	own       map[string]v.BindingState
	conflicts map[string]v.Target
}

func bundleBindingMatches(s v.BindingState, gvk v.GVK, ns string) bool {
	return s.BundleGVK.Kind == "" || s.BundleGVK.Group == gvk.Group && s.BundleGVK.Kind == gvk.Kind && s.BundleNamespace == ns
}

// A retained legacy binding may have left the worker's stable inventory.
// Recover only its identity, never permission to prune a retained object.
func (k *Kubernetes) canRecreateBundleObject(ctx context.Context, t v.Target, s v.BindingState, gvk v.GVK, ns, name string) (bool, error) {
	if s.UID == "" || s.BundleGVK.Kind != "" {
		return bundleBindingMatches(s, gvk, ns), nil
	}
	row, err := k.DB.Get(ctx, store.Targets, t.ID())
	if errors.Is(err, store.NotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	var target v.Target
	var state struct{ Bundle *v.BundleState }
	if err := row.Decode(&target, &state); err != nil || target != t || state.Bundle == nil {
		return false, err
	}
	for _, ref := range []*v.BundleVersionRef{state.Bundle.Stable, state.Bundle.Previous} {
		if ref == nil {
			continue
		}
		for _, d := range ref.Resources {
			if d.GVK.Kind == gvk.Kind && d.Namespace == ns && d.Name == name {
				return d.UID == s.UID && d.GVK.Group == gvk.Group && d.GVK.Version != "", nil
			}
		}
	}
	return false, nil
}

func (i bundleBindingIndex) check(gvk v.GVK, ns, name string) *v.Error {
	_, key := bundleBindingKey(gvk, ns, name)
	if owner, ok := i.conflicts[key]; ok {
		return v.Err(409, v.CodeOwnershipConflict, "%s/%s in namespace %q is already bound to %s", gvk.Kind, name, ns, owner)
	}
	if s := i.own[key]; !bundleBindingMatches(s, gvk, ns) {
		return v.Err(409, v.CodeOwnershipConflict, "%s/%s in namespace %q already binds %s", gvk.Kind, name, ns, s.BundleGVK)
	}
	return nil
}

func (k *Kubernetes) loadBundleBindings(ctx context.Context, target v.Target, previous []v.BundleManifestDigest) (bundleBindingIndex, error) {
	idx := bundleBindingIndex{
		own:       map[string]v.BindingState{},
		conflicts: map[string]v.Target{},
	}
	if k.DB == nil {
		return idx, nil
	}
	err := store.Walk(ctx, k.DB, store.Bindings, func(row store.Record) error {
		var b v.Binding
		var s v.BindingState
		if err := row.Decode(&b, &s); err != nil {
			return err
		}
		if b.Target == target {
			idx.own[row.Name] = s
		} else {
			idx.conflicts[row.Name] = b.Target
		}
		return nil
	})
	// A legacy binding without a stored GVK can be repaired after deletion
	// only when the inventory confirms the identity of its former UID.
	for _, d := range previous {
		_, key := bundleBindingKey(d.GVK, d.Namespace, d.Name)
		if s := idx.own[key]; s.BundleGVK.Kind == "" && s.UID != "" && s.UID == d.UID {
			s.BundleGVK, s.BundleNamespace = d.GVK, d.Namespace
			idx.own[key] = s
		}
	}
	return idx, err
}

func (k *Kubernetes) ssaPatchObject(ctx context.Context, o *unstructured.Unstructured, fieldManager string, dryRun bool, marker string) (*obj, error) {
	gvk := o.GroupVersionKind()
	if isForbiddenSecretGVK(gvk) {
		return nil, v.Err(403, v.CodeUnsupportedResource, "FORBIDDEN: v1/Secret cannot be written by ManifestBundle")
	}
	cl, _, err := k.dynamicClient(gvk, o.GetNamespace())
	if err != nil {
		return nil, err
	}

	cp := o.DeepCopy()
	if marker != "" {
		setMarker(cp, marker)
	}
	payload, err := json.Marshal(cp.Object)
	if err != nil {
		return nil, err
	}
	opts := metav1.PatchOptions{
		FieldManager: fieldManager,
		Force:        new(true),
	}
	if dryRun {
		opts.DryRun = []string{metav1.DryRunAll}
	}
	return cl.Patch(ctx, cp.GetName(), types.ApplyPatchType, payload, opts)
}

func (k *Kubernetes) getBundleObject(ctx context.Context, gvk schema.GroupVersionKind, namespace, name string) (*obj, error) {
	if isForbiddenSecretGVK(gvk) {
		return nil, v.Err(403, v.CodeUnsupportedResource, "FORBIDDEN: v1/Secret cannot be read by ManifestBundle")
	}
	cl, _, err := k.dynamicClient(gvk, namespace)
	if err != nil {
		return nil, err
	}
	o, gerr := cl.Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(gerr) {
		return nil, nil
	}
	return o, gerr
}

func (k *Kubernetes) validateBundlePruneTarget(bundle v.ManifestBundle, item v.BundleResourceDiff) (schema.GroupVersionResource, bool, error) {
	gvk := schemaFromGVK(item.GVK)
	if isForbiddenSecretGVK(gvk) {
		return schema.GroupVersionResource{}, false, v.Err(403, v.CodeUnsupportedResource, "FORBIDDEN: v1/Secret cannot be accessed or deleted by ManifestBundle")
	}
	if isProtectedKindOrResource(item.GVK.Kind, "") {
		return schema.GroupVersionResource{}, false, v.Err(403, v.CodeProtectedResource, "deletion of protected resource %s/%s is permanently prohibited", item.GVK.Kind, item.Name)
	}
	if strings.TrimSpace(item.Name) == "" || len(item.Name) > 253 || strings.ContainsAny(item.Name, " \t\r\n/\\\x00") || item.Name == "." || item.Name == ".." {
		return schema.GroupVersionResource{}, false, v.Err(422, "INVALID_RESOURCE", "invalid prune object name %q", item.Name)
	}
	if !slices.Contains(bundle.Scope.AllowedGVKs, item.GVK) {
		return schema.GroupVersionResource{}, false, v.Err(403, v.CodeUnsupportedResource, "prune target GVK %s is outside ManifestBundle allowedGVKs", item.GVK)
	}
	gvr, namespaced, err := k.resolveGVR(gvk)
	if err != nil {
		return schema.GroupVersionResource{}, false, err
	}
	if isProtectedKindOrResource(gvk.Kind, gvr.Resource) {
		return schema.GroupVersionResource{}, false, v.Err(403, v.CodeProtectedResource, "deletion of protected resource %s/%s is permanently prohibited", gvk.Kind, item.Name)
	}
	if gvr.Group == "" && strings.EqualFold(gvr.Resource, "secrets") {
		return schema.GroupVersionResource{}, false, v.Err(403, v.CodeUnsupportedResource, "FORBIDDEN: v1/Secret cannot be deleted by ManifestBundle")
	}
	if namespaced {
		if item.Namespace == "" || !slices.Contains(bundle.Scope.Namespaces, item.Namespace) {
			return schema.GroupVersionResource{}, false, v.Err(403, v.CodeUnsupportedResource, "prune target %s/%s in namespace %q is outside ManifestBundle scope.namespaces", gvk.Kind, item.Name, item.Namespace)
		}
	} else if item.Namespace != "" {
		return schema.GroupVersionResource{}, false, v.Err(422, "INVALID_RESOURCE", "cluster-scoped prune target %s/%s must not set namespace", gvk.Kind, item.Name)
	}
	return gvr, namespaced, nil
}

// deleteBundleObject is the single deletion chokepoint for ManifestBundle prune & rollback.
// It hard-blocks PVC, PV, Namespace, CRD, v1/Secret, and out-of-scope GVK/namespaces before any API call can be made.
func (k *Kubernetes) deleteBundleObject(ctx context.Context, bundle v.ManifestBundle, item v.BundleResourceDiff) (bool, error) {
	return k.removeBundleObject(ctx, bundle, item, nil, false)
}

// BundleExitObject uses the prune checks for both the server-side deletion
// preview and the actual uninstall. The caller releases bindings last.
func (k *Kubernetes) BundleExitObject(ctx context.Context, bundle v.ManifestBundle, item v.EnvironmentResource, remove bool) (string, error) {
	diff := v.BundleResourceDiff{GVK: item.BundleGVK, Namespace: item.Namespace, Name: item.Resource.Name, UID: item.UID, BeforeDigest: item.LiveDigest}
	_, err := k.removeBundleObject(ctx, bundle, diff, &item, !remove)
	return item.LiveDigest, err
}

// Foreground deletion can leave the reviewed object visible while Kubernetes
// collects its dependents. Never release the binding on a DELETE acknowledgement.
func (k *Kubernetes) waitBundleExit(ctx context.Context, cl dynamic.ResourceInterface, item v.BundleResourceDiff, live *obj) error {
	ctx, cancel := context.WithTimeout(ctx, 90*time.Second)
	defer cancel()
	for {
		if live != nil {
			finalizers := live.GetFinalizers()
			if !del(live) || uid(live) != item.UID || len(live.GetOwnerReferences()) != 0 ||
				len(finalizers) != 0 && !slices.Equal(finalizers, []string{metav1.FinalizerDeleteDependents}) ||
				item.BeforeDigest == "" || bundleReviewedDigest(live, item.BeforeDigest) != item.BeforeDigest {
				return drift(res(item.GVK.Kind, item.Name), "object changed during bundle uninstall")
			}
			if !until(ctx, cmp.Or(k.PollInterval, 200*time.Millisecond)) {
				return ctx.Err()
			}
		}
		var err error
		live, err = cl.Get(ctx, item.Name, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			return nil
		}
		if err != nil {
			return err
		}
	}
}

func (k *Kubernetes) removeBundleObject(ctx context.Context, bundle v.ManifestBundle, item v.BundleResourceDiff, exit *v.EnvironmentResource, dryRun bool) (bool, error) {
	gvr, namespaced, err := k.validateBundlePruneTarget(bundle, item)
	if err != nil {
		return false, err
	}

	r, bindName := bundleBindingKey(item.GVK, item.Namespace, item.Name)
	var bindRec store.Record
	var bindState v.BindingState
	hasBinding := false
	if k.DB != nil {
		rec, berr := k.DB.Get(ctx, store.Bindings, bindName)
		if berr != nil && !errors.Is(berr, store.NotFound) {
			return false, berr
		}
		if berr == nil {
			var b v.Binding
			if derr := rec.Decode(&b, &bindState); derr != nil {
				return false, derr
			}
			if b.Target != bundle.Target || b.Resource != r || !bundleBindingMatches(bindState, item.GVK, item.Namespace) {
				return false, v.Err(409, v.CodeOwnershipConflict, "%s/%s is bound to %s, refusing prune", item.GVK.Kind, item.Name, b.Target)
			}
			bindRec, hasBinding = rec, true
		}
	}

	var cl dynamic.ResourceInterface
	if namespaced {
		cl = k.Client.Resource(gvr).Namespace(item.Namespace)
	} else {
		cl = k.Client.Resource(gvr)
	}
	live, gerr := cl.Get(ctx, item.Name, metav1.GetOptions{})
	if gerr != nil {
		if !apierrors.IsNotFound(gerr) {
			return false, gerr
		}
		if exit != nil {
			exit.LiveDigest = ""
			return false, nil
		}
		if !hasBinding {
			return false, nil
		}
		live = nil
	}
	if item.UID == "" || live != nil && uid(live) != item.UID {
		return false, drift(r, "UID changed before prune")
	}
	if exit == nil && (live == nil || del(live)) && bindState.UID == "" && bindState.RetiredUID == item.UID {
		return false, nil
	}
	if !hasBinding || bindRec.UID == "" || bindRec.Version == "" || item.UID != bindState.UID || bindState.RetiredUID != "" {
		return false, drift(r, "bound UID changed before prune")
	}
	if exit == nil && live != nil && !bundleIndependent(live, bundle.Target.App) {
		return false, v.Err(409, v.CodeOwnershipConflict, "%s is no longer independently owned by this bundle", r)
	}
	liveDigest := bundleReviewedDigest(live, item.BeforeDigest)
	// A crash may have committed the DELETE but not the binding update. Use
	// the original binding UID and resourceVersion for the conditional write.
	retire := func() error {
		_, err := k.DB.Update(ctx, store.Bindings, bindRec, v.BindingState{
			RetiredUID: item.UID, BundleGVK: cmp.Or(bindState.BundleGVK, item.GVK), BundleNamespace: item.Namespace,
		})
		return err
	}
	if exit == nil && (live == nil || del(live)) {
		if item.BeforeDigest == "" || live != nil && liveDigest != item.BeforeDigest || bundle.EffectivePrunePolicy() != v.PrunePolicyManual {
			return false, drift(r, "cannot confirm the reviewed prune")
		}
		return false, retire()
	}
	if exit != nil {
		if !bindState.Created || bindRec.UID != exit.BindingUID || v.Digest(bindState) != exit.BindingDigest || bundle.EffectivePrunePolicy() != v.PrunePolicyManual ||
			!bundleIndependent(live, bundle.Target.App) || live.GetResourceVersion() == "" || !del(live) && len(live.GetFinalizers()) != 0 {
			return false, drift(r, "uninstall requires the reviewed, independently owned bundle creation")
		}
		if del(live) {
			if err := k.waitBundleExit(ctx, cl, item, live); err != nil {
				return false, err
			}
			exit.LiveDigest = ""
			return false, nil
		}
		exit.LiveDigest = liveDigest
		if dryRun && item.BeforeDigest == "" {
			item.BeforeDigest = exit.LiveDigest
		}
	}
	if item.BeforeDigest == "" || liveDigest != item.BeforeDigest {
		return false, drift(r, "object changed since prune preview")
	}

	delOpts := metav1.DeleteOptions{
		PropagationPolicy: new(metav1.DeletePropagationForeground),
	}
	delOpts.Preconditions = &metav1.Preconditions{UID: new(live.GetUID()), ResourceVersion: new(live.GetResourceVersion())}
	if dryRun {
		delOpts.DryRun = []string{metav1.DryRunAll}
	}
	if derr := cl.Delete(ctx, item.Name, delOpts); derr != nil && !apierrors.IsNotFound(derr) {
		if exit == nil && !isDefinitiveBundleErr(derr) {
			return false, wrapBundleUnknown(derr)
		}
		return false, derr
	}
	if exit != nil {
		if dryRun {
			return false, nil
		}
		if err := k.waitBundleExit(ctx, cl, item, nil); err != nil {
			return false, err
		}
		return true, nil
	}
	if err := retire(); err != nil {
		return false, wrapBundleUnknown(err)
	}
	return true, nil
}

func bundleIndependent(o *obj, app string) bool {
	label := o.GetLabels()[appLabel]
	return len(o.GetOwnerReferences()) == 0 && (label == "" || label == app)
}

func (k *Kubernetes) claimBundleBinding(ctx context.Context, bundle v.ManifestBundle, gvk v.GVK, ns, name, liveUID string, created bool) (store.Record, bool, error) {
	if k.DB == nil {
		return store.Record{}, false, nil
	}
	r, bindName := bundleBindingKey(gvk, ns, name)
	rec, err := store.Ensure(ctx, k.DB, store.Bindings, bindName, v.Binding{Target: bundle.Target, Resource: r})
	if err != nil {
		return store.Record{}, false, err
	}
	var st v.BindingState
	if err := rec.Decode(nil, &st); err != nil {
		return store.Record{}, false, err
	}
	if !bundleBindingMatches(st, gvk, ns) {
		return store.Record{}, false, v.Err(409, v.CodeOwnershipConflict, "%s already binds %s", r, st.BundleGVK)
	}
	if st.RetiredUID != "" && liveUID != "" && !created {
		return store.Record{}, false, v.Err(409, v.CodeOwnershipConflict, "%s was replaced after prune", r)
	}
	if st.UID != "" && liveUID != "" && st.UID != liveUID && !created {
		return store.Record{}, false, v.Err(409, "UID_CHANGED", "%s was removed or replaced", r)
	}
	if liveUID != "" && (st.UID != liveUID || st.BundleGVK != gvk || st.BundleNamespace != ns) {
		next := v.BindingState{UID: liveUID, Created: created || st.UID == liveUID && st.Created, BundleGVK: gvk, BundleNamespace: ns}
		if rec, err = k.DB.Update(ctx, store.Bindings, rec, next); err != nil {
			return store.Record{}, false, err
		}
		return rec, false, nil
	}
	return rec, liveUID == "" && st.UID == "" && st.RetiredUID == "", nil
}

// The UID is bound before converting a successful POST to Apply ownership.
// An operation annotation alone may have been copied onto a replacement.
func bundlePendingCreation(live *obj, fm string) bool {
	return slices.ContainsFunc(live.GetManagedFields(), func(entry metav1.ManagedFieldsEntry) bool {
		return entry.Manager == fm && entry.Operation == metav1.ManagedFieldsOperationUpdate && entry.Subresource == ""
	})
}

// A POST is create-only but records Update ownership. Convert just this
// manager to Apply so later SSA omission removes fields from the first
// version, too. A retry can complete an interrupted conversion.
func (k *Kubernetes) bundleApplyOwnership(ctx context.Context, cl dynamic.ResourceInterface, manifest, live *obj, fm, app string) (*obj, error) {
	originalUID := live.GetUID()
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		if !bundlePendingCreation(live, fm) {
			return nil
		}
		patch, err := csaupgrade.UpgradeManagedFieldsPatch(live, sets.New(fm), fm)
		if err != nil || patch == nil {
			return err
		}
		updated, err := cl.Patch(ctx, live.GetName(), types.JSONPatchType, patch, metav1.PatchOptions{})
		if apierrors.IsConflict(err) {
			// The conversion patch tests resourceVersion. A status-only
			// update or controller-allocated fields may race it, but never
			// follow a different object or an external edit to managed fields.
			fresh, getErr := cl.Get(ctx, live.GetName(), metav1.GetOptions{})
			if getErr != nil {
				return getErr
			}
			before := bundleObjectDigest(live)
			if fresh.GetUID() != originalUID || !unowned(fresh, app) {
				return drift(res(live.GetKind(), live.GetName()), "object changed after creation")
			}
			if digest := bundleReviewedDigest(fresh, before); digest != before {
				if manifest == nil {
					return drift(res(live.GetKind(), live.GetName()), "object changed after creation")
				}
				if err := k.verifyBundleWrite(ctx, manifest, fresh, fm, digest); err != nil {
					return err
				}
			}
			live = fresh
		} else if err == nil {
			live = updated
		}
		return err
	})
	return live, err
}

// BundlePreview performs a read-only Server-Side Apply dryRun=All preview for a ManifestBundle,
// checking ResourceBinding exclusivity against DeliveryApplications and other bundles,
// computing per-resource digests/ops, and producing an explicit prune list (never deleting protected kinds).
func (k *Kubernetes) BundlePreview(ctx context.Context, bundle v.ManifestBundle, version, digest string, manifests []*unstructured.Unstructured, previous []v.BundleManifestDigest, prune bool) (v.BundlePreview, error) {
	return k.bundlePreview(ctx, bundle, version, digest, manifests, previous, prune, "plan")
}

func missingBundleNamespace(err error, namespace string) bool {
	var status apierrors.APIStatus
	if !apierrors.IsNotFound(err) || !errors.As(err, &status) {
		return false
	}
	d := status.Status().Details
	return d != nil && d.Group == "" && d.Kind == "namespaces" && d.Name == namespace
}

func (k *Kubernetes) bundlePreview(ctx context.Context, bundle v.ManifestBundle, version, digest string, manifests []*unstructured.Unstructured, previous []v.BundleManifestDigest, prune bool, mode string) (v.BundlePreview, error) {
	ordered, err := k.validateBundleManifests(bundle, manifests)
	if err != nil {
		return v.BundlePreview{}, err
	}
	bindings, err := k.loadBundleBindings(ctx, bundle.Target, previous)
	if err != nil {
		return v.BundlePreview{}, err
	}
	fm := bundleFieldManager(bundle)
	prev := v.BundlePreview{
		Target:        bundle.Target,
		Mode:          mode,
		BundleVersion: version,
		BundleDigest:  digest,
		SpecDigest:    v.Digest(bundle),
		Allowed:       true,
		Diffs:         make([]v.BundleResourceDiff, 0, len(ordered)),
		Findings:      []v.Finding{},
	}

	nextKeys := make(map[bundleKey]bool, len(ordered))
	nextUIDs := make(map[string]bool, len(ordered))
	checks := bundleHealthChecks(bundle)
	inBundleGVRs := bundleDeclaredGVRs(ordered)
	newNamespaces := sets.New[string]()
	for _, m := range ordered {
		gvk := m.GroupVersionKind()
		vg := gvkFromSchema(gvk)
		ns, name := m.GetNamespace(), m.GetName()
		nextKeys[bundleIdentity(vg, ns, name)] = true
		_, bindName := bundleBindingKey(vg, ns, name)
		if conflict := bindings.check(vg, ns, name); conflict != nil {
			prev.Add("block", conflict.Code, conflict.Message)
			continue
		}

		live, gerr := k.getBundleObject(ctx, gvk, ns, name)
		if gerr != nil {
			if _, declaredInBundle := inBundleGVRs[gvk]; declaredInBundle && isFault(gerr, v.CodeUnsupportedResource) {
				if ok, err := k.canRecreateBundleObject(ctx, bundle.Target, bindings.own[bindName], vg, ns, name); err != nil {
					return v.BundlePreview{}, err
				} else if !ok {
					prev.Add("block", v.CodeOwnershipConflict, fmt.Sprintf("cannot confirm the former API group of missing %s/%s", vg.Kind, name))
					continue
				}
				prev.Add("warning", "DEFERRED_CRD_DRYRUN", fmt.Sprintf("CRD %s is declared in this bundle; server-side dry-run for %s/%s is deferred until CRD establishment", vg, vg.Kind, name))
				prev.Diffs = append(prev.Diffs, v.BundleResourceDiff{GVK: vg, Namespace: ns, Name: name,
					AfterDigest: bundleObjectDigest(m), Op: v.BundleOpCreate, DeferredDryRun: true})
				continue
			}
			if apierrors.IsForbidden(gerr) || apierrors.IsUnauthorized(gerr) {
				prev.Add("block", "FORBIDDEN", fmt.Sprintf("Kubernetes denied read access to %s/%s", vg.Kind, name))
				continue
			}
			return v.BundlePreview{}, gerr
		}

		if live == nil {
			if ok, err := k.canRecreateBundleObject(ctx, bundle.Target, bindings.own[bindName], vg, ns, name); err != nil {
				return v.BundlePreview{}, err
			} else if !ok {
				prev.Add("block", v.CodeOwnershipConflict, fmt.Sprintf("cannot confirm the former API group of missing %s/%s", vg.Kind, name))
				continue
			}
		}
		beforeDigest, liveUID := "", ""
		if live != nil {
			if del(live) {
				prev.Add("block", "RESOURCE_DRIFT", fmt.Sprintf("%s/%s is currently being deleted", vg.Kind, name))
				continue
			}
			if !unowned(live, bundle.Target.App) {
				prev.Add("block", v.CodeOwnershipConflict, fmt.Sprintf("%s/%s is owned by another controller or labelled for another app", vg.Kind, name))
				continue
			}
			if ownState, bound := bindings.own[bindName]; bound {
				if ownState.RetiredUID != "" {
					prev.Add("block", v.CodeOwnershipConflict, fmt.Sprintf("%s/%s was replaced after prune", vg.Kind, name))
					continue
				}
				if ownState.UID != "" && ownState.UID != uid(live) {
					prev.Add("block", "RESOURCE_DRIFT", fmt.Sprintf("%s/%s UID changed since binding", vg.Kind, name))
					continue
				}
			}
			beforeDigest, liveUID = bundleObjectDigest(live), uid(live)
			if liveUID != "" {
				nextUIDs[liveUID] = true
			}
			if mode == "repair" && bundle.WaitReady {
				// Observe status on the same live read as the diff. An unhealthy
				// workload may still need an approved manifest correction.
				if ready, err := bundleObjectReady(live, checks[bundleKey{vg, ns, name}]); err != nil || !ready {
					prev.Add("warning", v.CodeBundleUnhealthy, fmt.Sprintf("%s %s/%s is not ready", vg, ns, name))
				}
			}
		}

		afterObj, perr := k.ssaPatchObject(ctx, m, fm, true, "")
		if perr != nil {
			// The Namespace dry-run creates no object for admission to observe.
			// Only defer its own NotFound, never a missing webhook or a denial.
			if live == nil && newNamespaces.Has(ns) && missingBundleNamespace(perr, ns) {
				prev.Add("warning", "DEFERRED_NAMESPACE_DRYRUN", fmt.Sprintf("server-side dry-run for %s %s/%s is deferred until Namespace %s is active", vg, ns, name, ns))
				prev.Diffs = append(prev.Diffs, v.BundleResourceDiff{GVK: vg, Namespace: ns, Name: name,
					AfterDigest: bundleObjectDigest(m), Op: v.BundleOpCreate, DeferredDryRun: true})
				continue
			}
			if apierrors.IsForbidden(perr) || apierrors.IsUnauthorized(perr) {
				prev.Add("block", "FORBIDDEN", fmt.Sprintf("Kubernetes denied SSA dry-run for %s/%s", vg.Kind, name))
				continue
			}
			if apierrors.IsInvalid(perr) || apierrors.IsBadRequest(perr) || apierrors.IsConflict(perr) {
				prev.Add("block", "INVALID_RESOURCE", fmt.Sprintf("SSA dry-run rejected %s/%s: %v", vg.Kind, name, perr))
				continue
			}
			return v.BundlePreview{}, perr
		}

		if live == nil {
			normalizeBundleAllocations(m, afterObj)
			if vg.Group == "" && vg.Kind == "Namespace" {
				newNamespaces.Insert(name)
			}
		}
		afterDigest := bundleObjectDigest(afterObj)
		op := v.BundleOpCreate
		if live != nil {
			if beforeDigest == afterDigest {
				op = v.BundleOpUnchanged
			} else {
				op = v.BundleOpUpdate
				// Changing from ClusterIP to NodePort or LoadBalancer can
				// allocate ports during an update as well as during creation.
				if vg.Group == "" && vg.Kind == "Service" {
					normalizeBundleAllocations(m, afterObj)
					afterDigest = bundleObjectDigest(afterObj)
				}
			}
		}
		prev.Diffs = append(prev.Diffs, v.BundleResourceDiff{
			GVK:          vg,
			Namespace:    ns,
			Name:         name,
			UID:          liveUID,
			BeforeDigest: beforeDigest,
			AfterDigest:  afterDigest,
			Op:           op,
		})
	}

	// Build explicit prune list for previously managed objects absent from the new bundle.
	if len(previous) > 0 {
		removed := make([]v.BundleManifestDigest, 0)
		for _, old := range previous {
			key := bundleIdentity(old.GVK, old.Namespace, old.Name)
			if !nextKeys[key] && !nextUIDs[old.UID] {
				removed = append(removed, old)
			}
		}
		// Reverse tier order for safe pruning.
		slices.SortFunc(removed, func(a, b v.BundleManifestDigest) int {
			return cmp.Or(
				cmp.Compare(bundleApplyTier(b.GVK.Kind), bundleApplyTier(a.GVK.Kind)),
				strings.Compare(a.Namespace, b.Namespace),
				strings.Compare(a.GVK.String(), b.GVK.String()),
				strings.Compare(a.Name, b.Name),
			)
		})
		for _, old := range removed {
			gvk := schemaFromGVK(old.GVK)
			if isForbiddenSecretGVK(gvk) {
				prev.Add("block", v.CodeUnsupportedResource, fmt.Sprintf("FORBIDDEN: v1/Secret %s cannot be managed or pruned", old.Name))
				continue
			}
			if isProtectedKindOrResource(old.GVK.Kind, "") {
				prev.Add("warning", v.CodeProtectedResource, fmt.Sprintf("protected resource %s/%s cannot be pruned and will be retained", old.GVK.Kind, old.Name))
				continue
			}
			if !prune || bundle.EffectivePrunePolicy() != v.PrunePolicyManual {
				prev.Add("info", "PRUNE_SKIPPED", fmt.Sprintf("%s/%s removed from bundle but retained (prunePolicy=%s, prune=%v)", old.GVK.Kind, old.Name, bundle.EffectivePrunePolicy(), prune))
				continue
			}
			if _, _, verr := k.validateBundlePruneTarget(bundle, v.BundleResourceDiff{GVK: old.GVK, Namespace: old.Namespace, Name: old.Name}); verr != nil {
				prev.Add("warning", v.CodeUnsupportedResource, fmt.Sprintf("cannot prune out-of-scope %s/%s: %v", old.GVK.Kind, old.Name, verr))
				continue
			}
			if conflict := bindings.check(old.GVK, old.Namespace, old.Name); conflict != nil {
				prev.Add("block", conflict.Code, conflict.Message)
				continue
			}
			_, bindName := bundleBindingKey(old.GVK, old.Namespace, old.Name)
			live, gerr := k.getBundleObject(ctx, gvk, old.Namespace, old.Name)
			if gerr != nil {
				return v.BundlePreview{}, gerr
			}
			if live == nil {
				continue
			}
			if del(live) {
				prev.Add("block", "RESOURCE_DRIFT", fmt.Sprintf("prune target %s/%s is currently being deleted", old.GVK.Kind, old.Name))
				continue
			}
			if !bundleIndependent(live, bundle.Target.App) {
				prev.Add("block", v.CodeOwnershipConflict, fmt.Sprintf("cannot prune %s %s/%s with a different owner", old.GVK, old.Namespace, old.Name))
				continue
			}
			if old.UID != "" && uid(live) != old.UID {
				prev.Add("block", "RESOURCE_DRIFT", fmt.Sprintf("prune target %s/%s UID changed since last bundle release", old.GVK.Kind, old.Name))
				continue
			}
			if k.DB != nil {
				if ownState, bound := bindings.own[bindName]; !bound || ownState.UID == "" || ownState.UID != uid(live) || ownState.RetiredUID != "" {
					prev.Add("block", "RESOURCE_DRIFT", fmt.Sprintf("prune target %s/%s binding changed or missing", old.GVK.Kind, old.Name))
					continue
				}
			}
			if nextUIDs[uid(live)] {
				prev.Add("block", "RESOURCE_DRIFT", fmt.Sprintf("prune target %s/%s aliases an applied object", old.GVK.Kind, old.Name))
				continue
			}
			prev.PruneList = append(prev.PruneList, v.BundleResourceDiff{
				GVK:          old.GVK,
				Namespace:    old.Namespace,
				Name:         old.Name,
				UID:          uid(live),
				BeforeDigest: bundleReviewedDigest(live, old.Digest),
				Op:           v.BundleOpPrune,
			})
		}
	}

	if prev.Allowed {
		prev.PreviewDigest = v.Digest(M{
			"target":     prev.Target,
			"mode":       prev.Mode,
			"version":    prev.BundleVersion,
			"digest":     prev.BundleDigest,
			"specDigest": prev.SpecDigest,
			"diffs":      prev.Diffs,
			"pruneList":  prev.PruneList,
		})
	}
	return prev, nil
}

// BundleAdoptPreview previews zero-downtime adoption of existing cluster objects using SSA dryRun=All.
func (k *Kubernetes) BundleAdoptPreview(ctx context.Context, bundle v.ManifestBundle, version, digest string, manifests []*unstructured.Unstructured) (v.BundlePreview, error) {
	ordered, err := k.validateBundleManifests(bundle, manifests)
	if err != nil {
		return v.BundlePreview{}, err
	}
	bindings, err := k.loadBundleBindings(ctx, bundle.Target, nil)
	if err != nil {
		return v.BundlePreview{}, err
	}
	fm := bundleFieldManager(bundle)
	prev := v.BundlePreview{
		Target:        bundle.Target,
		Mode:          "adopt",
		BundleVersion: version,
		BundleDigest:  digest,
		SpecDigest:    v.Digest(bundle),
		Allowed:       true,
		Diffs:         make([]v.BundleResourceDiff, 0, len(ordered)),
		Findings:      []v.Finding{},
	}

	checks := bundleHealthChecks(bundle)
	for _, m := range ordered {
		gvk := m.GroupVersionKind()
		vg := gvkFromSchema(gvk)
		ns, name := m.GetNamespace(), m.GetName()
		_, bindName := bundleBindingKey(vg, ns, name)
		if conflict := bindings.check(vg, ns, name); conflict != nil {
			prev.Add("block", conflict.Code, conflict.Message)
			continue
		}
		live, gerr := k.getBundleObject(ctx, gvk, ns, name)
		if gerr != nil {
			return v.BundlePreview{}, gerr
		}
		if live == nil || del(live) || uid(live) == "" {
			prev.Add("block", "ADOPTION_CONFLICT", fmt.Sprintf("%s/%s must exist live with a valid UID to adopt", vg.Kind, name))
			continue
		}
		if !unowned(live, bundle.Target.App) {
			prev.Add("block", v.CodeOwnershipConflict, fmt.Sprintf("%s/%s is owned by another controller or labelled for another app", vg.Kind, name))
			continue
		}
		if ownState, bound := bindings.own[bindName]; bound {
			if ownState.RetiredUID != "" {
				prev.Add("block", v.CodeOwnershipConflict, fmt.Sprintf("%s/%s was replaced after prune", vg.Kind, name))
				continue
			}
			if ownState.UID != "" && ownState.UID != uid(live) {
				prev.Add("block", "RESOURCE_DRIFT", fmt.Sprintf("%s/%s UID changed since binding", vg.Kind, name))
				continue
			}
		}
		// Adoption commits the current live state without an apply worker.
		// Check it now, not the hypothetical result of the dry-run.
		if bundle.WaitReady {
			if ready, err := bundleObjectReady(live, checks[bundleKey{vg, ns, name}]); err != nil || !ready {
				prev.Add("block", v.CodeBundleUnhealthy, fmt.Sprintf("%s %s/%s is not ready for adoption", vg, ns, name))
				continue
			}
		}
		afterObj, perr := k.ssaPatchObject(ctx, m, fm, true, "")
		if perr != nil {
			prev.Add("block", "ADOPTION_CONFLICT", fmt.Sprintf("SSA dry-run failed for %s/%s: %v", vg.Kind, name, perr))
			continue
		}
		beforeDigest, afterDigest := bundleObjectDigest(live), bundleObjectDigest(afterObj)
		op := v.BundleOpUnchanged
		if beforeDigest != afterDigest {
			op = v.BundleOpUpdate
		}
		prev.Diffs = append(prev.Diffs, v.BundleResourceDiff{
			GVK:          vg,
			Namespace:    ns,
			Name:         name,
			UID:          uid(live),
			BeforeDigest: beforeDigest,
			AfterDigest:  afterDigest,
			Op:           op,
		})
	}

	if prev.Allowed {
		prev.PreviewDigest = v.Digest(M{
			"target":     prev.Target,
			"mode":       prev.Mode,
			"version":    prev.BundleVersion,
			"digest":     prev.BundleDigest,
			"specDigest": prev.SpecDigest,
			"diffs":      prev.Diffs,
		})
	}
	return prev, nil
}

// BundleAdopt performs zero-downtime UID claiming of existing objects verified via SSA dry-run.
// It never mutates or restarts live resources; it records exclusive ResourceBindings with live UIDs.
func (k *Kubernetes) BundleAdopt(ctx context.Context, bundle v.ManifestBundle, version, digest string, manifests []*unstructured.Unstructured) (v.BundleVersionRef, error) {
	prev, err := k.BundleAdoptPreview(ctx, bundle, version, digest, manifests)
	if err != nil {
		return v.BundleVersionRef{}, err
	}
	if !prev.Allowed {
		for _, code := range []string{v.CodeUnsupportedResource, v.CodeProtectedResource, v.CodeOwnershipConflict} {
			for _, f := range prev.Findings {
				if f.Severity == "block" && f.Code == code {
					status := c.Pick(code == v.CodeUnsupportedResource || code == v.CodeProtectedResource, 403, 409)
					return v.BundleVersionRef{}, v.Err(status, f.Code, "%s", f.Message)
				}
			}
		}
		for _, f := range prev.Findings {
			if f.Severity == "block" {
				return v.BundleVersionRef{}, v.Err(409, f.Code, "%s", f.Message)
			}
		}
		return v.BundleVersionRef{}, v.Err(409, "ADOPTION_CONFLICT", "ManifestBundle adoption preview was blocked")
	}

	ref := v.BundleVersionRef{
		Version:   version,
		Digest:    digest,
		Resources: make([]v.BundleManifestDigest, 0, len(prev.Diffs)),
	}
	for _, d := range prev.Diffs {
		if _, _, err := k.claimBundleBinding(ctx, bundle, d.GVK, d.Namespace, d.Name, d.UID, false); err != nil {
			return v.BundleVersionRef{}, err
		}
		ref.Resources = append(ref.Resources, v.BundleManifestDigest{
			GVK:       d.GVK,
			Namespace: d.Namespace,
			Name:      d.Name,
			UID:       d.UID,
			Digest:    d.BeforeDigest,
		})
	}
	return ref, nil
}

// BundleApply executes deterministic Server-Side Apply for a ManifestBundle and optional
// explicitly previewed manual prunes, enforcing ResourceBinding exclusivity and protected-kind bans.
func (k *Kubernetes) BundleApply(ctx context.Context, bundle v.ManifestBundle, version, digest string, manifests []*unstructured.Unstructured, pruneList []v.BundleResourceDiff, marker string) (v.BundleSummary, error) {
	return k.applyBundle(ctx, bundle, version, digest, manifests, pruneList, marker, nil, nil, nil, true)
}

func (k *Kubernetes) applyBundle(ctx context.Context, bundle v.ManifestBundle, version, digest string, manifests []*unstructured.Unstructured, pruneList []v.BundleResourceDiff, marker string, expected, previous, inventory []v.BundleManifestDigest, recovering bool) (v.BundleSummary, error) {
	if bundle.WaitReady || bundle.TimeoutSeconds > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, time.Duration(cmp.Or(bundle.TimeoutSeconds, 300))*time.Second)
		defer cancel()
	}
	ordered, err := k.validateBundleManifests(bundle, manifests)
	if err != nil {
		return v.BundleSummary{}, err
	}
	if len(pruneList) > 0 {
		if bundle.EffectivePrunePolicy() != v.PrunePolicyManual {
			return v.BundleSummary{}, v.Err(403, "FORBIDDEN", "pruning is disabled when prunePolicy=%s", bundle.EffectivePrunePolicy())
		}
		appliedKeys := make(map[string]bool, len(ordered))
		for _, m := range ordered {
			_, key := bundleBindingKey(gvkFromSchema(m.GroupVersionKind()), m.GetNamespace(), m.GetName())
			appliedKeys[key] = true
		}
		for _, item := range pruneList {
			if _, _, verr := k.validateBundlePruneTarget(bundle, item); verr != nil {
				return v.BundleSummary{}, verr
			}
			if _, key := bundleBindingKey(item.GVK, item.Namespace, item.Name); appliedKeys[key] {
				return v.BundleSummary{}, v.Err(422, "INVALID_RESOURCE", "pruneList overlaps applied resource %s/%s", item.GVK.Kind, item.Name)
			}
		}
	}

	// Pre-flight check ResourceBinding exclusivity before issuing any writes.
	bindings, err := k.loadBundleBindings(ctx, bundle.Target, previous)
	if err != nil {
		return v.BundleSummary{}, err
	}
	reviewed := make(map[bundleKey]v.BundleManifestDigest, len(expected))
	for _, d := range expected {
		reviewed[bundleKey{d.GVK, d.Namespace, d.Name}] = d
	}
	for _, m := range ordered {
		vg := gvkFromSchema(m.GroupVersionKind())
		if _, ok := reviewed[bundleKey{vg, m.GetNamespace(), m.GetName()}]; expected != nil && (!ok || len(reviewed) != len(ordered)) {
			return v.BundleSummary{}, v.Err(409, "PREVIEW_STALE", "manifest set differs from the reviewed bundle")
		}
		if conflict := bindings.check(vg, m.GetNamespace(), m.GetName()); conflict != nil {
			return v.BundleSummary{}, conflict
		}
	}

	fm := bundleFieldManager(bundle)
	summary := v.BundleSummary{
		Version:       version,
		Digest:        digest,
		ResourceCount: len(ordered),
		Diffs:         make([]v.BundleResourceDiff, 0, len(ordered)+len(pruneList)),
	}

	for i, m := range ordered {
		gvk := m.GroupVersionKind()
		vg := gvkFromSchema(gvk)
		ns, name := m.GetNamespace(), m.GetName()

		live, gerr := k.getBundleObject(ctx, gvk, ns, name)
		if gerr != nil {
			return summary, gerr
		}
		beforeDigest := ""
		if live != nil {
			if del(live) {
				return summary, drift(v.Resource{Kind: vg.Kind, Name: name}, "deletion in progress")
			}
			if !unowned(live, bundle.Target.App) {
				return summary, v.Err(409, v.CodeOwnershipConflict, "%s/%s is owned by another controller or labelled for another app", vg.Kind, name)
			}
			beforeDigest = bundleObjectDigest(live)
		}

		// Ensure binding exclusivity atomically via store.Ensure before mutating Kubernetes.
		// A retry may find the object created by this operation before its
		// new UID was persisted. A different live object must not be claimed.
		_, key := bundleBindingKey(vg, ns, name)
		prior, bound := bindings.own[key]
		if live == nil {
			if ok, err := k.canRecreateBundleObject(ctx, bundle.Target, prior, vg, ns, name); err != nil {
				return summary, err
			} else if !ok {
				return summary, v.Err(409, v.CodeOwnershipConflict, "cannot confirm the former API group of missing %s/%s", vg.Kind, name)
			}
		}
		replayed := recovering && bound && live != nil && marker != "" && token(live) == marker
		pendingCreate := replayed && bundlePendingCreation(live, fm)
		resumedCreate := replayed && (pendingCreate || prior.Created && prior.UID == uid(live))
		alreadyApplied := false
		want := reviewed[bundleKey{vg, ns, name}]
		if expected != nil {
			// Check the reviewed preimage before claiming an unbound live object.
			resumedCreate = resumedCreate && want.UID == ""
			if want.UID == "" && live != nil && !resumedCreate {
				return summary, drift(res(vg.Kind, name), "object appeared after the create preview")
			}
			if want.UID != "" && want.UID != uid(live) {
				return summary, drift(res(vg.Kind, name), "object removed or replaced after preview")
			}
			if want.DeferredDryRun {
				if want.UID != "" || want.Digest != bundleObjectDigest(m) {
					return summary, v.Err(409, "PREVIEW_STALE", "deferred manifest differs from preview for %s/%s", vg.Kind, name)
				}
				// The prerequisite is active now. The reviewed manifest allows
				// API defaults, but not a rewrite of the submitted values.
				if live != nil && hasForeignDeferredManager(live, fm) {
					return summary, drift(res(vg.Kind, name), "unexpected field manager modified the deferred manifest before recovery")
				}
				probe := m.DeepCopy()
				if live != nil {
					probe.SetUID(live.GetUID())
				}
				preview, err := k.ssaPatchObject(ctx, probe, fm, true, marker)
				if err != nil {
					return summary, err
				}
				if live != nil && (uid(preview) != uid(live) || !deferredManifestPreserved(m, live)) || !deferredManifestPreserved(m, preview) {
					return summary, drift(res(vg.Kind, name), "admission changed the deferred manifest")
				}
				normalizeBundleAllocations(m, preview)
				want.Digest = bundleObjectDigest(preview)
			}
			alreadyApplied = resumedCreate || replayed && want.UID != "" && prior.UID == want.UID
			if alreadyApplied {
				if err := verifyReviewedBundleWrite(m, live, want, beforeDigest); err != nil {
					return summary, err
				}
				beforeDigest = want.BeforeDigest
			} else if want.BeforeDigest != beforeDigest && want.BeforeDigest != bundleReviewedDigest(live, want.BeforeDigest) {
				return summary, drift(res(vg.Kind, name), "object changed after preview")
			}
		}
		claimRec, emptyClaim, err := k.claimBundleBinding(ctx, bundle, vg, ns, name, uid(live), pendingCreate)
		if err != nil {
			return summary, err
		}
		releaseEmptyClaim := func() {
			if emptyClaim && k.DB != nil {
				cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
				defer cancel()
				_ = k.DB.Delete(cleanup, store.Bindings, claimRec)
			}
		}

		cl, _, err := k.dynamicClient(gvk, ns)
		if err != nil {
			releaseEmptyClaim()
			return summary, err
		}
		applied := live
		if live == nil {
			// SSA upserts. Only POST can prove we created the missing object
			// rather than overwriting a replacement that won the race.
			if marker != "" {
				setMarker(m, marker)
			}
			applied, err = cl.Create(ctx, m, metav1.CreateOptions{FieldManager: fm})
			if err != nil {
				if isDefinitiveBundleErr(err) {
					releaseEmptyClaim()
					if apierrors.IsAlreadyExists(err) {
						return summary, v.Err(409, v.CodeOwnershipConflict, "%s/%s appeared after the create check", vg.Kind, name)
					}
					return summary, err
				}
				return summary, wrapBundleUnknown(err)
			}
			if _, _, err := k.claimBundleBinding(ctx, bundle, vg, ns, name, uid(applied), true); err != nil {
				return summary, wrapBundleUnknown(err)
			}
		}
		applied, err = k.bundleApplyOwnership(ctx, cl, c.Pick(live == nil || alreadyApplied, m, nil), applied, fm, bundle.Target.App)
		if err != nil {
			if !isDefinitiveBundleErr(err) {
				return summary, wrapBundleUnknown(err)
			}
			return summary, err
		}
		if live != nil && !alreadyApplied {
			beforeRVDigest := bundleObjectDigest(applied)
			for attempt := 0; attempt < 3; attempt++ {
				if attempt > 0 {
					fresh, gerr := cl.Get(ctx, name, metav1.GetOptions{})
					if gerr != nil || uid(fresh) != uid(live) || del(fresh) || !unowned(fresh, bundle.Target.App) || bundleObjectDigest(fresh) != beforeRVDigest {
						break
					}
					applied = fresh
				}
				m.SetUID(applied.GetUID())
				m.SetResourceVersion(applied.GetResourceVersion())
				var patched *obj
				patched, err = k.ssaPatchObject(ctx, m, fm, false, marker)
				if err == nil {
					applied = patched
					break
				}
				if !apierrors.IsConflict(err) {
					break
				}
			}
			if err != nil {
				if !isDefinitiveBundleErr(err) {
					return summary, wrapBundleUnknown(err)
				}
				return summary, err
			}
			if uid(applied) != uid(live) {
				return summary, drift(res(vg.Kind, name), "object changed during bundle apply")
			}
		}
		appliedUID := uid(applied)
		if !unowned(applied, bundle.Target.App) {
			return summary, v.Err(409, v.CodeOwnershipConflict, "%s/%s ownership changed during bundle apply", vg.Kind, name)
		}

		afterDigest := bundleObjectDigest(applied)
		if expected != nil && (!alreadyApplied || applied != live) {
			if err := verifyReviewedBundleWrite(m, applied, want, afterDigest); err != nil {
				return summary, err
			}
		}
		op := v.BundleOpCreate
		if live != nil && !resumedCreate {
			if beforeDigest == afterDigest {
				op = v.BundleOpUnchanged
				summary.Unchanged++
			} else {
				op = v.BundleOpUpdate
				summary.Updated++
			}
		} else {
			summary.Created++
		}
		if inventory != nil {
			// The binding can predate this operation even if the object
			// never reached a stable release. Never carry proof across UIDs.
			inventory[i] = v.BundleManifestDigest{
				GVK: vg, Namespace: ns, Name: name, UID: appliedUID, Digest: afterDigest,
				Created: appliedUID != "" && (op == v.BundleOpCreate || prior.Created && prior.UID == appliedUID),
			}
		}
		summary.Diffs = append(summary.Diffs, v.BundleResourceDiff{
			GVK:          vg,
			Namespace:    ns,
			Name:         name,
			UID:          appliedUID,
			BeforeDigest: beforeDigest,
			AfterDigest:  afterDigest,
			Op:           op,
		})
		needsDepWait := false
		if i+1 < len(ordered) {
			if gvk.Group == "apiextensions.k8s.io" && gvk.Kind == "CustomResourceDefinition" {
				crdGroup := textAt(m, "spec", "group")
				needsDepWait = bundle.WaitReady || crdGroup != "" && slices.ContainsFunc(ordered[i+1:], func(next *unstructured.Unstructured) bool {
					return next.GroupVersionKind().Group == crdGroup
				})
			} else if gvk.Group == "" && gvk.Kind == "Namespace" {
				needsDepWait = bundle.WaitReady || slices.ContainsFunc(ordered[i+1:], func(next *unstructured.Unstructured) bool {
					return next.GetNamespace() == name
				})
			}
		}
		if needsDepWait {
			checks := bundleHealthChecks(bundle)
			itemChecks := checks[bundleKey{vg, ns, name}]
			for {
				cur, gerr := k.getBundleObject(ctx, gvk, ns, name)
				if gerr != nil {
					return summary, gerr
				}
				if cur == nil || del(cur) || appliedUID == "" || uid(cur) != appliedUID {
					return summary, drift(res(vg.Kind, name), "object removed or replaced during bundle verification")
				}
				if !unowned(cur, bundle.Target.App) {
					return summary, v.Err(409, v.CodeOwnershipConflict, "%s %s/%s ownership changed during bundle verification", vg, ns, name)
				}
				ready, rerr := bundleObjectReady(cur, itemChecks)
				if rerr != nil {
					return summary, rerr
				}
				if ready {
					if gvk.Group == "apiextensions.k8s.io" && gvk.Kind == "CustomResourceDefinition" {
						if resetter, ok := k.Mapper.(meta.ResettableRESTMapper); ok {
							resetter.Reset()
						}
					}
					break
				}
				summary.Pending = fmt.Sprintf("%s %s/%s", vg, ns, name)
				if !until(ctx, cmp.Or(k.PollInterval, 500*time.Millisecond)) {
					return summary, ctx.Err()
				}
			}
			summary.Pending = ""
		}
	}

	if bundle.WaitReady || len(pruneList) != 0 {
		if err := k.waitBundleReady(ctx, bundle, ordered, &summary); err != nil {
			return summary, err
		}
	}

	// Execute manual prune in reverse tier order (protected kinds already hard-rejected above and in deleteBundleObject).
	orderedPrune := slices.Clone(pruneList)
	slices.SortFunc(orderedPrune, func(a, b v.BundleResourceDiff) int {
		return cmp.Or(
			cmp.Compare(bundleApplyTier(b.GVK.Kind), bundleApplyTier(a.GVK.Kind)),
			strings.Compare(a.Namespace, b.Namespace),
			strings.Compare(a.GVK.String(), b.GVK.String()),
			strings.Compare(a.Name, b.Name),
		)
	})
	for _, item := range orderedPrune {
		if item.UID != "" && slices.ContainsFunc(summary.Diffs, func(d v.BundleResourceDiff) bool { return d.UID == item.UID }) {
			return summary, drift(res(item.GVK.Kind, item.Name), "prune target aliases an applied UID")
		}
	}
	for _, item := range orderedPrune {
		deleted, derr := k.deleteBundleObject(ctx, bundle, item)
		if derr != nil {
			return summary, derr
		}
		// On resume, include confirmed retirements even if the crash
		// happened between DELETE and persisting the retired UID.
		_, key := bundleBindingKey(item.GVK, item.Namespace, item.Name)
		prior := bindings.own[key]
		if deleted || item.UID != "" && (prior.RetiredUID == item.UID || prior.UID == item.UID) {
			summary.Pruned++
			item.Op = v.BundleOpPrune
			summary.Diffs = append(summary.Diffs, item)
		}
	}
	// A DELETE can affect other objects. Check the surviving identities
	// even with health polling disabled, including on a resumed prune.
	if len(orderedPrune) != 0 {
		summary.Ready = 0
		if err := k.waitBundleReady(ctx, bundle, ordered, &summary); err != nil {
			return summary, err
		}
	}
	return summary, nil
}

// BundleRollback reverses a ManifestBundle via Server-Side Apply to the previous immutable
// bundle digest while strictly preserving all protected kinds (PVC, PV, Namespace, CRD).
func (k *Kubernetes) BundleRollback(ctx context.Context, bundle v.ManifestBundle, prevVersion, prevDigest string, prevManifests []*unstructured.Unstructured, current []v.BundleManifestDigest, prune bool, marker string) (v.BundleSummary, error) {
	ordered, err := k.validateBundleManifests(bundle, prevManifests)
	if err != nil {
		return v.BundleSummary{}, err
	}
	prevKeys := make(map[bundleKey]bool, len(ordered))
	for _, m := range ordered {
		prevKeys[bundleIdentity(gvkFromSchema(m.GroupVersionKind()), m.GetNamespace(), m.GetName())] = true
	}

	var toPrune []v.BundleResourceDiff
	if prune && bundle.EffectivePrunePolicy() == v.PrunePolicyManual {
		for _, cur := range current {
			key := bundleIdentity(cur.GVK, cur.Namespace, cur.Name)
			if prevKeys[key] || !cur.Created {
				continue
			}
			// NEVER delete protected kinds or forbidden secrets during rollback.
			if isProtectedKindOrResource(cur.GVK.Kind, "") || isForbiddenSecretGVK(schemaFromGVK(cur.GVK)) {
				continue
			}
			diff := v.BundleResourceDiff{
				GVK:          cur.GVK,
				Namespace:    cur.Namespace,
				Name:         cur.Name,
				UID:          cur.UID,
				BeforeDigest: cur.Digest,
				Op:           v.BundleOpPrune,
			}
			if _, _, verr := k.validateBundlePruneTarget(bundle, diff); verr != nil {
				continue
			}
			toPrune = append(toPrune, diff)
		}
	}

	return k.applyBundle(ctx, bundle, prevVersion, prevDigest, ordered, toPrune, marker, nil, current, nil, true)
}

// BundleObserve inspects live drift against a promoted ManifestBundle using read-only SSA dryRun=All.
func (k *Kubernetes) BundleObserve(ctx context.Context, bundle v.ManifestBundle, stable v.BundleVersionRef, manifests []*unstructured.Unstructured) (v.BundlePreview, error) {
	return k.bundlePreview(ctx, bundle, stable.Version, stable.Digest, manifests, stable.Resources, false, "repair")
}

func (k *Kubernetes) prepareBundleApply(ctx context.Context, t *Task) {
	c.Ensure(t.Bundle != nil, v.Err(422, "INVALID_ACTION", "bundleApply requires Task.Bundle"))
	_, err := k.validateBundleManifests(*t.Bundle, t.BundleObjects)
	c.Check(err)
	for _, item := range t.BundlePruneList {
		_, _, verr := k.validateBundlePruneTarget(*t.Bundle, item)
		c.Check(verr)
	}
	a := t.Action
	prevDigest := cmp.Or(t.BundlePreviousDigest, a.BundleDigest)
	t.Op.Change = &v.Change{
		Resource: res("ManifestBundle", cmp.Or(a.Name, t.Bundle.Target.App)),
		Marker:   t.Op.ID,
		Before:   v.Patch{"bundleDigest": prevDigest},
		After:    v.Patch{"bundleDigest": a.BundleDigest, "bundleVersion": a.BundleVersion},
	}
}

func (k *Kubernetes) execBundleApply(ctx context.Context, t *Task, recovering bool) {
	ensureUnk(!t.ProbeOnly, "bundle execution must be resumed by its worker")
	c.Ensure(t.Bundle != nil, v.Err(422, "INVALID_ACTION", "bundleApply requires Task.Bundle"))
	a := t.Action
	// Use only the reviewed deletion list. Undo of a forward apply never
	// inherits permission to remove another set of resources.
	pruneList := c.Pick(a.Prune && t.Undo == nil, t.BundlePruneList, nil)
	if t.InRestore {
		for _, d := range pruneList {
			c.Ensure(slices.ContainsFunc(t.BundlePrevious, func(old v.BundleManifestDigest) bool {
				return old.Created && old.GVK == d.GVK && old.Namespace == d.Namespace && old.Name == d.Name &&
					old.UID == d.UID && old.Digest == d.BeforeDigest
			}), drift(res(d.GVK.Kind, d.Name), "rollback cleanup lacks matching bundle creation evidence"))
		}
	}
	inventory := make([]v.BundleManifestDigest, len(t.BundleObjects))
	summary, err := k.applyBundle(ctx, *t.Bundle, a.BundleVersion, a.BundleDigest, t.BundleObjects, pruneList, t.Op.ID, t.BundleExpected, t.BundlePrevious, inventory, recovering)
	out := M{
		"version":       summary.Version,
		"digest":        summary.Digest,
		"resourceCount": summary.ResourceCount,
		"created":       summary.Created,
		"updated":       summary.Updated,
		"unchanged":     summary.Unchanged,
		"pruned":        summary.Pruned,
		"diffs":         summary.Diffs,
	}
	if t.Bundle.WaitReady {
		out["ready"] = summary.Ready
		if summary.Pending != "" {
			out["pending"] = summary.Pending
		}
	}
	if v.Size(out) > v.MaxResult {
		delete(out, "diffs")
		out["diffsOmitted"] = true
	}
	if err != nil {
		t.Op.Result = out
		var unk bundleUnknownErr
		if errors.As(err, &unk) {
			Unknown(&t.Op, unk.err.Error())
			return
		}
		c.Check(err)
	}
	t.AppliedBundle = inventory
	Succeed(&t.Op, out)
}
