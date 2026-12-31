package controller

import (
	"cmp"
	"context"
	"errors"
	"maps"
	"slices"
	"strings"

	v "agentcd/api/v1alpha1"
	ct "agentcd/internal/contract"
	"agentcd/internal/policy"
	"agentcd/internal/store"
	"agentcd/internal/workflow"
)

type bundleExitDriver interface {
	BundleExitObject(context.Context, v.ManifestBundle, v.EnvironmentResource, bool) (string, error)
}

func (e *Engine) exitDeclaration(ctx context.Context, row store.Record, t v.Target) *bundleEnt {
	fail(row.DeletionBlocked || row.UID == "", 409, "RESOURCE_BUSY", "bundle has an owner, finalizer or pending deletion")
	if db, ok := e.DB.(interface {
		PreviewBundleRemoval(context.Context, store.Record) error
	}); ok {
		ct.Check(db.PreviewBundleRemoval(ctx, row))
	}
	return ct.Must(e.decodeBundleEnt(row, t))
}

func (e *Engine) exitBindings(ctx context.Context, t v.Target) map[string]store.Record {
	out := map[string]store.Record{}
	ct.Check(e.walk(ctx, store.Bindings, func(rec store.Record) {
		b := decSpec[v.Binding](rec)
		if b.Target != t {
			return
		}
		fail(rec.DeletionBlocked || rec.UID == "", 409, "RESOURCE_BUSY", "binding has an owner, finalizer or pending deletion")
		out[rec.Name] = rec
	}))
	return out
}

// Only retired claims can be paged out of the human-readable inventory. The
// head commits to the exact binding UIDs and statuses, including on replay.
func retiredPages(t v.Target, records map[string]store.Record) ([]v.Archive, string, int) {
	var retired []v.EnvironmentResource
	for _, key := range slices.Sorted(maps.Keys(records)) {
		row := records[key]
		b, bs := dec[v.Binding, v.BindingState](row)
		if bs.UID != "" || bs.RetiredUID == "" || bs.BundleGVK.Kind == "" {
			continue
		}
		fail(bs.BundleGVK.Kind != b.Resource.Kind || key != b.Resource.BindingName(bundleBindingNamespace(bs.BundleNamespace)),
			409, v.CodeOwnershipConflict, "inconsistent retired binding for %s", b.Resource)
		retired = append(retired, v.EnvironmentResource{Resource: b.Resource, Namespace: bs.BundleNamespace,
			BindingUID: row.UID, BindingDigest: v.Digest(bs), Operation: "retain"})
		delete(records, key)
	}
	var pages []v.Archive
	head := ""
	for chunk := range slices.Chunk(retired, pageEntries) {
		page := v.Archive{Kind: "retired", Target: t, Retired: chunk, Previous: head}
		pages = append(pages, page)
		head = pageName(page)
	}
	return pages, head, len(retired)
}

func (e *Engine) planBundleExit(ctx context.Context, p *v.EnvironmentPreview, state *v.BundleState) {
	t := p.Target
	row, err := e.DB.Get(ctx, store.Bundles, bundleName(t))
	checkNF(err, 404, "BUNDLE_NOT_FOUND", "no manifest bundle for %s", t)
	ent := e.exitDeclaration(ctx, row, t)
	p.DeclarationUID, p.ApplicationDigest = row.UID, ent.digest
	uninstall := p.Action == "bundleUninstall"
	if uninstall {
		a := ent.spec.Approval
		fail(ent.spec.EffectivePrunePolicy() != v.PrunePolicyManual || !a.RequireHuman || a.Required() == 0, 409, "PRUNE_DISABLED", "bundle uninstall requires manual prune and independent or dual human approval")
		p.BundleApproval = &a
	}
	inventory := map[string]v.BundleManifestDigest{}
	for _, d := range e.bundleInventory(ctx, t, state) {
		r := v.Resource{Kind: d.GVK.Kind, Name: d.Name}
		inventory[r.BindingName(bundleBindingNamespace(d.Namespace))] = d
	}
	records := e.exitBindings(ctx, t)
	if len(records) > pageEntries {
		_, p.RetiredHead, p.RetiredCount = retiredPages(t, records)
	}
	for name, rec := range records {
		b, bs := dec[v.Binding, v.BindingState](rec)
		d, known := inventory[name]
		item := v.EnvironmentResource{Resource: b.Resource, BindingUID: rec.UID, BindingDigest: v.Digest(bs), UID: bs.UID, Operation: "retain", BundleGVK: d.GVK, Namespace: d.Namespace}
		if !known {
			// Tombstones and unconfirmed legacy claims can only be released.
			item.BundleGVK, item.Namespace = bs.BundleGVK, bs.BundleNamespace
			if item.BundleGVK.Kind == "" && state != nil {
				for _, ref := range []*v.BundleVersionRef{state.Stable, state.Previous} {
					if ref == nil {
						continue
					}
					for _, prior := range ref.Resources {
						if prior.Name == b.Resource.Name && prior.GVK.Kind == b.Resource.Kind && name == b.Resource.BindingName(bundleBindingNamespace(prior.Namespace)) {
							item.BundleGVK, item.Namespace = prior.GVK, prior.Namespace
						}
					}
				}
			}
			for _, ns := range ent.spec.Scope.Namespaces {
				if name == b.Resource.BindingName(ns) {
					item.Namespace = ns
					break
				}
			}
		}
		fail(name != b.Resource.BindingName(bundleBindingNamespace(item.Namespace)), 409, v.CodeOwnershipConflict, "cannot locate binding for %s", b.Resource)
		if uninstall && known && bs.Created && bs.UID != "" && d.UID == bs.UID && workflow.ValidateBundleDelete(ent.spec, d.GVK, d.Namespace, d.Name) == nil {
			item.Operation = "delete"
			item.LiveDigest = ct.Must(driverAs[bundleExitDriver](e.Driver, 422, "UNSUPPORTED", "bundle uninstall unavailable").BundleExitObject(ctx, ent.spec, item, false))
			if item.LiveDigest == "" {
				item.Operation = "absent"
			}
		}
		p.Resources = append(p.Resources, item)
	}
	slices.SortFunc(p.Resources, func(a, b v.EnvironmentResource) int {
		return cmp.Or(strings.Compare(a.Namespace, b.Namespace), strings.Compare(a.Resource.Kind, b.Resource.Kind), strings.Compare(a.Resource.Name, b.Resource.Name))
	})
	fail(v.Size(p) > 128<<10, 422, "STATE_LIMIT", "bundle retirement inventory too large")
}

// Recovery can find any prefix of the reviewed deletions already committed.
// Revalidate all surviving bindings and objects before issuing another delete.
func (e *Engine) commitBundleExit(ctx context.Context, auth policy.Access, actor string, p v.EnvironmentPreview) {
	t := p.Target
	grant := ct.Must(auth.Check(ctx, actor, t, v.Action{Type: p.Action}))
	fail(grant.Version != p.PolicyVersion, 409, "PREVIEW_STALE", "bundle exit authority changed")
	row, exists := ct.Must2(e.getOpt(ctx, store.Bundles, bundleName(t)))
	records := e.exitBindings(ctx, t)
	fail(!exists, 409, "PREVIEW_STALE", "bundle declaration removed")
	ent := e.exitDeclaration(ctx, row, t)
	fail(row.UID != p.DeclarationUID || ent.digest != p.ApplicationDigest, 409, "PREVIEW_STALE", "bundle declaration changed")
	var pages []v.Archive
	if p.RetiredHead != "" {
		var head string
		var count int
		pages, head, count = retiredPages(t, records)
		fail(head != p.RetiredHead || count != p.RetiredCount, 409, "PREVIEW_STALE", "retired bindings changed since preview")
	}
	var remove []v.EnvironmentResource
	for _, item := range p.Resources {
		key := item.Resource.BindingName(bundleBindingNamespace(item.Namespace))
		rec, ok := records[key]
		fail(!ok || rec.UID != item.BindingUID, 409, "PREVIEW_STALE", "bundle binding missing or replaced for %s", item.Resource)
		delete(records, key)
		b, bs := dec[v.Binding, v.BindingState](rec)
		fail(b.Resource != item.Resource || v.Digest(bs) != item.BindingDigest, 409, "PREVIEW_STALE", "bundle binding changed for %s", item.Resource)
		if item.Operation == "delete" || item.Operation == "absent" {
			fail(p.Action != "bundleUninstall", 409, "PREVIEW_STALE", "detach cannot remove objects")
			digest := ct.Must(driverAs[bundleExitDriver](e.Driver, 422, "UNSUPPORTED", "bundle uninstall unavailable").BundleExitObject(ctx, ent.spec, item, false))
			fail(digest != "" && item.LiveDigest != digest, 409, "PREVIEW_STALE", "bundle object changed for %s", item.Resource)
			if digest != "" {
				remove = append(remove, item)
			}
		}
	}
	fail(len(records) != 0, 409, "PREVIEW_STALE", "new bundle bindings since preview")
	for _, page := range pages {
		e.seal(ctx, "", page)
	}
	for _, item := range remove {
		ct.Must(driverAs[bundleExitDriver](e.Driver, 422, "UNSUPPORTED", "bundle uninstall unavailable").BundleExitObject(ctx, ent.spec, item, true))
	}
}

// The durable pending receipt is the commit point. Once it exists recovery
// only has to release the reviewed claims. It must never repeat workload
// deletion or seek a second approval after its original deadline.
func (e *Engine) finalizeBundleExit(ctx context.Context, req v.Request) {
	p := req.Environment
	fail(p == nil || req.Command.Kind != "environment" || req.Target != p.Target ||
		!ct.OneOf(p.Action, "bundleDetach", "bundleUninstall") || environmentDigest(*p, req.Subject) != req.Command.Input.PreviewDigest,
		409, "PREVIEW_STALE", "invalid bundle retirement receipt")
	release := func(item v.EnvironmentResource) {
		key := item.Resource.BindingName(bundleBindingNamespace(item.Namespace))
		row, found := ct.Must2(e.getOpt(ctx, store.Bindings, key))
		if !found || row.UID != item.BindingUID {
			return
		}
		b, bs := dec[v.Binding, v.BindingState](row)
		fail(row.DeletionBlocked || b.Target != p.Target || b.Resource != item.Resource || v.Digest(bs) != item.BindingDigest, 409, "PREVIEW_STALE", "binding changed during retirement")
		noNF(e.DB.Delete(ctx, store.Bindings, row))
	}
	ct.Each(p.Resources, release)
	remaining := p.RetiredCount
	for head := p.RetiredHead; head != ""; {
		page, err := e.page(ctx, p.Target, "retired", head)
		fail(errors.Is(err, store.NotFound) || errors.Is(err, errArchivePage), 409, "PREVIEW_STALE", "retirement page missing or changed")
		ct.Check(err)
		fail(len(page.Retired) == 0 || len(page.Retired) > remaining, 409, "PREVIEW_STALE", "invalid retirement page")
		ct.Each(page.Retired, release)
		remaining -= len(page.Retired)
		head = page.Previous
	}
	fail(remaining != 0, 409, "PREVIEW_STALE", "incomplete retirement inventory")
	row, found := ct.Must2(e.getOpt(ctx, store.Bundles, bundleName(p.Target)))
	if !found || row.UID != p.DeclarationUID {
		return
	}
	ent, err := e.decodeBundleEnt(row, p.Target)
	fail(row.DeletionBlocked || err != nil || ent.digest != p.ApplicationDigest, 409, "PREVIEW_STALE", "bundle changed during retirement")
	noNF(e.DB.Delete(ctx, store.Bundles, row))
}
