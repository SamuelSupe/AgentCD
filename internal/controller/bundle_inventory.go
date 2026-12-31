package controller

import (
	"context"
	"maps"
	"slices"

	v "agentcd/api/v1alpha1"
	ct "agentcd/internal/contract"
	"agentcd/internal/store"
)

// A retained object is still managed, even after the last version which
// declared it has left history. A failed apply may also have created it.
func (e *Engine) bundleInventory(ctx context.Context, t v.Target, state *v.BundleState) []v.BundleManifestDigest {
	byName := map[string]v.BundleManifestDigest{}
	old := map[string]v.BundleManifestDigest{}
	index := func(dst map[string]v.BundleManifestDigest, ref *v.BundleVersionRef) {
		if ref == nil {
			return
		}
		for _, d := range ref.Resources {
			r := v.Resource{Kind: d.GVK.Kind, Name: d.Name}
			dst[r.BindingName(bundleBindingNamespace(d.Namespace))] = d
		}
	}
	if state != nil {
		index(byName, state.Stable)
		index(old, state.Previous)
	}
	ct.Check(e.walk(ctx, store.Bindings, func(row store.Record) {
		b := decSpec[v.Binding](row)
		if b.Target != t {
			return
		}
		bs := decStat[v.BindingState](row)
		if bs.RetiredUID != "" {
			delete(byName, row.Name)
			return
		}
		current, stable := byName[row.Name]
		if bs.UID == "" {
			return
		}
		d := old[row.Name]
		if bs.BundleGVK.Kind != "" {
			fail(bs.BundleGVK.Kind != b.Resource.Kind || row.Name != b.Resource.BindingName(bundleBindingNamespace(bs.BundleNamespace)), 409, v.CodeOwnershipConflict, "inconsistent bundle binding for %s", b.Resource)
			fail(stable && (bs.BundleGVK.Group != current.GVK.Group || current.UID != bs.UID && !bs.Created), 409, v.CodeOwnershipConflict, "binding changed without creation evidence for %s", b.Resource)
			d = v.BundleManifestDigest{GVK: bs.BundleGVK, Namespace: bs.BundleNamespace, Name: b.Resource.Name, UID: bs.UID, Created: bs.Created}
		}
		if stable && current.UID == bs.UID {
			if bs.BundleGVK.Kind != "" {
				current.GVK = bs.BundleGVK
				current.Created = current.Created || bs.Created
				byName[row.Name] = current
			}
			return
		}
		if d.UID == bs.UID {
			byName[row.Name] = d
		}
	}))
	out := make([]v.BundleManifestDigest, 0, len(byName))
	for _, key := range slices.Sorted(maps.Keys(byName)) {
		out = append(out, byName[key])
	}
	return out
}
