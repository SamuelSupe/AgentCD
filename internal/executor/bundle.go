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

	v "agentcd/api/v1alpha1"
	c "agentcd/internal/contract"
	"agentcd/internal/store"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
)

type bundleKey struct {
	gvk       v.GVK
	namespace string
	name      string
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
	case "ConfigMap", "ExternalSecret", "SecretStore", "ClusterSecretStore", "StorageClass", "PriorityClass", "ResourceQuota", "LimitRange":
		return 3
	case "Service", "PodDisruptionBudget", "NetworkPolicy":
		return 4
	case "Gateway", "HTTPRoute", "GRPCRoute", "ReferenceGrant", "Ingress", "IngressClass":
		return 5
	default:
		return 6
	}
}

func bundleObjectDigest(o *obj) string {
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
			if anns := maps.Clone(o.GetAnnotations()); len(anns) > 0 {
				delete(anns, opAnnotation)
				delete(anns, "kubectl.kubernetes.io/last-applied-configuration")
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

	seen := make(map[bundleKey]bool, len(manifests))
	ordered := make([]*unstructured.Unstructured, 0, len(manifests))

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
		gvr, namespaced, err := k.resolveGVR(gvk)
		if err != nil {
			return nil, err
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
		key := bundleKey{gvk: vg, namespace: objNS, name: cp.GetName()}
		if seen[key] {
			return nil, v.Err(422, "INVALID_RESOURCE", "duplicate resource %s %s/%s in ManifestBundle", vg, objNS, cp.GetName())
		}
		seen[key] = true
		ordered = append(ordered, cp)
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

func (k *Kubernetes) loadBundleBindings(ctx context.Context, target v.Target) (bundleBindingIndex, error) {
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
	return idx, err
}

func (k *Kubernetes) ssaPatchObject(ctx context.Context, o *unstructured.Unstructured, fieldManager string, dryRun bool, marker string) (*obj, error) {
	gvk := o.GroupVersionKind()
	if isForbiddenSecretGVK(gvk) {
		return nil, v.Err(403, v.CodeUnsupportedResource, "FORBIDDEN: v1/Secret cannot be written by ManifestBundle")
	}
	gvr, namespaced, err := k.resolveGVR(gvk)
	if err != nil {
		return nil, err
	}
	if gvr.Group == "" && strings.EqualFold(gvr.Resource, "secrets") {
		return nil, v.Err(403, v.CodeUnsupportedResource, "FORBIDDEN: v1/Secret cannot be written by ManifestBundle")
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
	var cl dynamic.ResourceInterface
	if namespaced {
		cl = k.Client.Resource(gvr).Namespace(cp.GetNamespace())
	} else {
		cl = k.Client.Resource(gvr)
	}
	return cl.Patch(ctx, cp.GetName(), types.ApplyPatchType, payload, opts)
}

func (k *Kubernetes) getBundleObject(ctx context.Context, gvk schema.GroupVersionKind, namespace, name string) (*obj, error) {
	if isForbiddenSecretGVK(gvk) {
		return nil, v.Err(403, v.CodeUnsupportedResource, "FORBIDDEN: v1/Secret cannot be read by ManifestBundle")
	}
	gvr, namespaced, err := k.resolveGVR(gvk)
	if err != nil {
		return nil, err
	}
	if gvr.Group == "" && strings.EqualFold(gvr.Resource, "secrets") {
		return nil, v.Err(403, v.CodeUnsupportedResource, "FORBIDDEN: v1/Secret cannot be read by ManifestBundle")
	}
	var cl dynamic.ResourceInterface
	if namespaced {
		cl = k.Client.Resource(gvr).Namespace(namespace)
	} else {
		cl = k.Client.Resource(gvr)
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
	gvk := schemaFromGVK(item.GVK)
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
			if b.Target != bundle.Target {
				return false, v.Err(409, v.CodeOwnershipConflict, "%s/%s is bound to %s, refusing prune", item.GVK.Kind, item.Name, b.Target)
			}
			bindRec, hasBinding = rec, true
		}
	}

	live, gerr := k.getBundleObject(ctx, gvk, item.Namespace, item.Name)
	if gerr != nil {
		return false, gerr
	}
	if live == nil {
		return false, nil
	}
	liveUID := uid(live)
	if item.UID != "" && liveUID != item.UID {
		return false, drift(r, "UID changed before prune")
	}
	if hasBinding && bindState.UID != "" && liveUID != bindState.UID {
		return false, drift(r, "bound UID changed before prune")
	}

	var cl dynamic.ResourceInterface
	if namespaced {
		cl = k.Client.Resource(gvr).Namespace(item.Namespace)
	} else {
		cl = k.Client.Resource(gvr)
	}
	delOpts := metav1.DeleteOptions{
		PropagationPolicy: new(metav1.DeletePropagationForeground),
	}
	if live.GetUID() != "" {
		delOpts.Preconditions = &metav1.Preconditions{UID: new(live.GetUID())}
	}
	if derr := cl.Delete(ctx, item.Name, delOpts); derr != nil && !apierrors.IsNotFound(derr) {
		return false, derr
	}
	if k.DB != nil && hasBinding && bindState.UID != "" {
		_, _ = k.DB.Update(ctx, store.Bindings, bindRec, v.BindingState{RetiredUID: liveUID})
	}
	return true, nil
}

func (k *Kubernetes) claimBundleBinding(ctx context.Context, bundle v.ManifestBundle, gvk v.GVK, ns, name, liveUID string) error {
	if k.DB == nil {
		return nil
	}
	r, bindName := bundleBindingKey(gvk, ns, name)
	rec, err := store.Ensure(ctx, k.DB, store.Bindings, bindName, v.Binding{Target: bundle.Target, Resource: r})
	if err != nil {
		return err
	}
	var st v.BindingState
	if err := rec.Decode(nil, &st); err != nil {
		return err
	}
	if st.UID != "" && liveUID != "" && st.UID != liveUID {
		return v.Err(409, "UID_CHANGED", "%s was removed or replaced", r)
	}
	if liveUID != "" && st.UID != liveUID {
		if _, err := k.DB.Update(ctx, store.Bindings, rec, v.BindingState{UID: liveUID}); err != nil {
			return err
		}
	}
	return nil
}

// BundlePreview performs a read-only Server-Side Apply dryRun=All preview for a ManifestBundle,
// checking ResourceBinding exclusivity against DeliveryApplications and other bundles,
// computing per-resource digests/ops, and producing an explicit prune list (never deleting protected kinds).
func (k *Kubernetes) BundlePreview(ctx context.Context, bundle v.ManifestBundle, version, digest string, manifests []*unstructured.Unstructured, previous []v.BundleManifestDigest, prune bool) (v.BundlePreview, error) {
	ordered, err := k.validateBundleManifests(bundle, manifests)
	if err != nil {
		return v.BundlePreview{}, err
	}
	bindings, err := k.loadBundleBindings(ctx, bundle.Target)
	if err != nil {
		return v.BundlePreview{}, err
	}
	fm := bundleFieldManager(bundle)
	prev := v.BundlePreview{
		Target:        bundle.Target,
		Mode:          "plan",
		BundleVersion: version,
		BundleDigest:  digest,
		SpecDigest:    v.Digest(bundle),
		Allowed:       true,
		Diffs:         make([]v.BundleResourceDiff, 0, len(ordered)),
		Findings:      []v.Finding{},
	}

	nextKeys := make(map[bundleKey]bool, len(ordered))
	for _, m := range ordered {
		gvk := m.GroupVersionKind()
		vg := gvkFromSchema(gvk)
		ns, name := m.GetNamespace(), m.GetName()
		nextKeys[bundleKey{gvk: vg, namespace: ns, name: name}] = true
		_, bindName := bundleBindingKey(vg, ns, name)
		if ownerTarget, conflicted := bindings.conflicts[bindName]; conflicted {
			prev.Add("block", v.CodeOwnershipConflict, fmt.Sprintf("%s/%s in namespace %q is already bound to %s", vg.Kind, name, ns, ownerTarget))
			continue
		}

		live, gerr := k.getBundleObject(ctx, gvk, ns, name)
		if gerr != nil {
			if apierrors.IsForbidden(gerr) {
				prev.Add("block", "FORBIDDEN", fmt.Sprintf("Kubernetes denied read access to %s/%s", vg.Kind, name))
				continue
			}
			return v.BundlePreview{}, gerr
		}

		beforeDigest, liveUID := "", ""
		if live != nil {
			if del(live) {
				prev.Add("block", "RESOURCE_DRIFT", fmt.Sprintf("%s/%s is currently being deleted", vg.Kind, name))
				continue
			}
			if lbl := live.GetLabels()[appLabel]; lbl != "" && lbl != bundle.Target.App {
				prev.Add("block", v.CodeOwnershipConflict, fmt.Sprintf("%s/%s is labelled for app %q", vg.Kind, name, lbl))
				continue
			}
			if ownState, bound := bindings.own[bindName]; bound && ownState.UID != "" && ownState.UID != uid(live) {
				prev.Add("block", "RESOURCE_DRIFT", fmt.Sprintf("%s/%s UID changed since binding", vg.Kind, name))
				continue
			}
			beforeDigest, liveUID = bundleObjectDigest(live), uid(live)
		}

		afterObj, perr := k.ssaPatchObject(ctx, m, fm, true, "")
		if perr != nil {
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

		afterDigest := bundleObjectDigest(afterObj)
		op := v.BundleOpCreate
		if live != nil {
			if beforeDigest == afterDigest {
				op = v.BundleOpUnchanged
			} else {
				op = v.BundleOpUpdate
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
			key := bundleKey{gvk: old.GVK, namespace: old.Namespace, name: old.Name}
			if !nextKeys[key] {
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
			_, bindName := bundleBindingKey(old.GVK, old.Namespace, old.Name)
			if ownerTarget, conflicted := bindings.conflicts[bindName]; conflicted {
				prev.Add("block", v.CodeOwnershipConflict, fmt.Sprintf("cannot prune %s/%s bound to %s", old.GVK.Kind, old.Name, ownerTarget))
				continue
			}
			live, gerr := k.getBundleObject(ctx, gvk, old.Namespace, old.Name)
			if gerr != nil {
				return v.BundlePreview{}, gerr
			}
			if live == nil {
				continue
			}
			prev.PruneList = append(prev.PruneList, v.BundleResourceDiff{
				GVK:          old.GVK,
				Namespace:    old.Namespace,
				Name:         old.Name,
				UID:          uid(live),
				BeforeDigest: bundleObjectDigest(live),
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
	bindings, err := k.loadBundleBindings(ctx, bundle.Target)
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

	for _, m := range ordered {
		gvk := m.GroupVersionKind()
		vg := gvkFromSchema(gvk)
		ns, name := m.GetNamespace(), m.GetName()
		_, bindName := bundleBindingKey(vg, ns, name)
		if ownerTarget, conflicted := bindings.conflicts[bindName]; conflicted {
			prev.Add("block", v.CodeOwnershipConflict, fmt.Sprintf("%s/%s is already bound to %s", vg.Kind, name, ownerTarget))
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
		if err := k.claimBundleBinding(ctx, bundle, d.GVK, d.Namespace, d.Name, d.UID); err != nil {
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
	ordered, err := k.validateBundleManifests(bundle, manifests)
	if err != nil {
		return v.BundleSummary{}, err
	}
	if len(pruneList) > 0 {
		if bundle.EffectivePrunePolicy() != v.PrunePolicyManual {
			return v.BundleSummary{}, v.Err(403, "FORBIDDEN", "pruning is disabled when prunePolicy=%s", bundle.EffectivePrunePolicy())
		}
		appliedKeys := make(map[bundleKey]bool, len(ordered))
		for _, m := range ordered {
			appliedKeys[bundleKey{gvk: gvkFromSchema(m.GroupVersionKind()), namespace: m.GetNamespace(), name: m.GetName()}] = true
		}
		for _, item := range pruneList {
			if _, _, verr := k.validateBundlePruneTarget(bundle, item); verr != nil {
				return v.BundleSummary{}, verr
			}
			if appliedKeys[bundleKey{gvk: item.GVK, namespace: item.Namespace, name: item.Name}] {
				return v.BundleSummary{}, v.Err(422, "INVALID_RESOURCE", "pruneList overlaps applied resource %s/%s", item.GVK.Kind, item.Name)
			}
		}
	}

	// Pre-flight check ResourceBinding exclusivity before issuing any writes.
	bindings, err := k.loadBundleBindings(ctx, bundle.Target)
	if err != nil {
		return v.BundleSummary{}, err
	}
	for _, m := range ordered {
		vg := gvkFromSchema(m.GroupVersionKind())
		_, bindName := bundleBindingKey(vg, m.GetNamespace(), m.GetName())
		if ownerTarget, conflicted := bindings.conflicts[bindName]; conflicted {
			return v.BundleSummary{}, v.Err(409, v.CodeOwnershipConflict, "%s/%s in namespace %q is already bound to %s", vg.Kind, m.GetName(), m.GetNamespace(), ownerTarget)
		}
	}

	fm := bundleFieldManager(bundle)
	summary := v.BundleSummary{
		Version:       version,
		Digest:        digest,
		ResourceCount: len(ordered),
		Diffs:         make([]v.BundleResourceDiff, 0, len(ordered)+len(pruneList)),
	}

	for _, m := range ordered {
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
			if lbl := live.GetLabels()[appLabel]; lbl != "" && lbl != bundle.Target.App {
				return summary, v.Err(409, v.CodeOwnershipConflict, "%s/%s is labelled for app %q", vg.Kind, name, lbl)
			}
			beforeDigest = bundleObjectDigest(live)
		}

		// Ensure binding exclusivity atomically via store.Ensure before mutating Kubernetes.
		if err := k.claimBundleBinding(ctx, bundle, vg, ns, name, uid(live)); err != nil {
			return summary, err
		}

		applied, perr := k.ssaPatchObject(ctx, m, fm, false, marker)
		if perr != nil {
			return summary, perr
		}
		appliedUID := uid(applied)
		if err := k.claimBundleBinding(ctx, bundle, vg, ns, name, appliedUID); err != nil {
			return summary, err
		}

		afterDigest := bundleObjectDigest(applied)
		op := v.BundleOpCreate
		if live != nil {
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
		summary.Diffs = append(summary.Diffs, v.BundleResourceDiff{
			GVK:          vg,
			Namespace:    ns,
			Name:         name,
			UID:          appliedUID,
			BeforeDigest: beforeDigest,
			AfterDigest:  afterDigest,
			Op:           op,
		})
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
		deleted, derr := k.deleteBundleObject(ctx, bundle, item)
		if derr != nil {
			return summary, derr
		}
		if deleted {
			summary.Pruned++
			item.Op = v.BundleOpPrune
			summary.Diffs = append(summary.Diffs, item)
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
		prevKeys[bundleKey{gvk: gvkFromSchema(m.GroupVersionKind()), namespace: m.GetNamespace(), name: m.GetName()}] = true
	}

	var toPrune []v.BundleResourceDiff
	if prune && bundle.EffectivePrunePolicy() == v.PrunePolicyManual {
		for _, cur := range current {
			key := bundleKey{gvk: cur.GVK, namespace: cur.Namespace, name: cur.Name}
			if prevKeys[key] {
				continue
			}
			// NEVER delete protected kinds or forbidden secrets during rollback.
			if isProtectedKindOrResource(cur.GVK.Kind, "") || isForbiddenSecretGVK(schemaFromGVK(cur.GVK)) {
				continue
			}
			toPrune = append(toPrune, v.BundleResourceDiff{
				GVK:       cur.GVK,
				Namespace: cur.Namespace,
				Name:      cur.Name,
				UID:       cur.UID,
				Op:        v.BundleOpPrune,
			})
		}
	}

	return k.BundleApply(ctx, bundle, prevVersion, prevDigest, ordered, toPrune, marker)
}

// BundleObserve inspects live drift against a promoted ManifestBundle using read-only SSA dryRun=All.
func (k *Kubernetes) BundleObserve(ctx context.Context, bundle v.ManifestBundle, stable v.BundleVersionRef, manifests []*unstructured.Unstructured) (v.BundlePreview, error) {
	prev, err := k.BundlePreview(ctx, bundle, stable.Version, stable.Digest, manifests, stable.Resources, false)
	if err != nil {
		return v.BundlePreview{}, err
	}
	prev.Mode = "repair"
	return prev, nil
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

func (k *Kubernetes) execBundleApply(ctx context.Context, t *Task) {
	c.Ensure(t.Bundle != nil, v.Err(422, "INVALID_ACTION", "bundleApply requires Task.Bundle"))
	a := t.Action
	var summary v.BundleSummary
	var err error
	if t.InRestore {
		summary, err = k.BundleRollback(ctx, *t.Bundle, a.BundleVersion, a.BundleDigest, t.BundleObjects, t.BundlePrevious, a.Prune, t.Op.ID)
	} else {
		pruneList := c.Pick(a.Prune, t.BundlePruneList, nil)
		summary, err = k.BundleApply(ctx, *t.Bundle, a.BundleVersion, a.BundleDigest, t.BundleObjects, pruneList, t.Op.ID)
	}
	c.Check(err)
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
	if v.Size(out) > v.MaxResult {
		delete(out, "diffs")
		out["diffsOmitted"] = true
	}
	Succeed(&t.Op, out)
}
