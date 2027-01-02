package controller

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	v "agentcd/api/v1alpha1"
	ct "agentcd/internal/contract"
	"agentcd/internal/executor"
	"agentcd/internal/policy"
	"agentcd/internal/registry"
	"agentcd/internal/store"
	"agentcd/internal/workflow"
)

type bundleEnt struct {
	spec   v.ManifestBundle
	digest string
	meta   *targetMeta
}

// bundleDriver matches the exact ManifestBundle methods exported by *executor.Kubernetes.
type bundleDriver interface {
	BundlePreview(ctx context.Context, bundle v.ManifestBundle, version, digest string, manifests []*unstructured.Unstructured, previous []v.BundleManifestDigest, prune bool) (v.BundlePreview, error)
	BundleAdoptPreview(ctx context.Context, bundle v.ManifestBundle, version, digest string, manifests []*unstructured.Unstructured) (v.BundlePreview, error)
	BundleObserve(ctx context.Context, bundle v.ManifestBundle, stable v.BundleVersionRef, manifests []*unstructured.Unstructured) (v.BundlePreview, error)
}

func bundleName(t v.Target) string { return tMeta(t).appName }

// Applications and bundles use the same binding key for a namespaced
// resource. A target with application state cannot authorize bundle writes.
func (e *Engine) checkBundleTarget(ctx context.Context, t v.Target, state *v.TargetState) {
	_, declared := ct.Must2(e.getOpt(ctx, store.Applications, applicationName(t)))
	fail(declared || state != nil && state.Application != nil, 409, v.CodeOwnershipConflict, "target %s already belongs to a DeliveryApplication", t)
}

func bundleBindingNamespace(ns string) string {
	if ns == "" {
		return "_cluster"
	}
	return ns
}

func (e *Engine) bindingNameMatches(ctx context.Context, row store.Record, b v.Binding) bool {
	if row.Name == b.Resource.BindingName(b.Target.Namespace) {
		return true
	}
	var st v.BindingState
	if row.Decode(nil, &st) == nil && st.BundleGVK.Kind != "" {
		return st.BundleGVK.Kind == b.Resource.Kind && row.Name == b.Resource.BindingName(bundleBindingNamespace(st.BundleNamespace))
	}
	if ent, err := e.bundleSpecEnt(ctx, b.Target); err == nil {
		if row.Name == b.Resource.BindingName("_cluster") {
			return true
		}
		for _, ns := range ent.spec.Scope.Namespaces {
			if row.Name == b.Resource.BindingName(ns) {
				return true
			}
		}
	}
	return false
}

func (e *Engine) bundleSpecEnt(ctx context.Context, t v.Target) (*bundleEnt, error) {
	row, err := e.DB.Get(ctx, store.Bundles, bundleName(t))
	if err != nil {
		return nil, err
	}
	return e.decodeBundleEnt(row, t)
}

func (e *Engine) bundleSpec(ctx context.Context, t v.Target) (v.ManifestBundle, string, error) {
	ent, err := e.bundleSpecEnt(ctx, t)
	if err != nil {
		return v.ManifestBundle{}, "", err
	}
	return ent.spec, ent.digest, nil
}

func (e *Engine) decodeBundleEnt(row store.Record, t v.Target) (ent *bundleEnt, err error) {
	if c, ok := getVer(&e.bundles, row); ok && c.spec.Target == t {
		return c, nil
	}
	err = ct.Try(func() {
		var b v.ManifestBundle
		fail(ct.Strict(row.Spec, &b) != nil || b.Target != t, 422, "INVALID_BUNDLE", fmt.Sprintf("invalid manifest bundle declaration for %s", t))
		ct.Check(workflow.ManifestBundle(b))
		dig := v.Digest([]any{row.UID, workflow.BundleSpecDigest(b)})
		ent = &bundleEnt{spec: b, digest: dig, meta: tMeta(t)}
		putVer(&e.bundles, row, ent)
	})
	return ent, err
}

func (e *Engine) fetchBundleObjects(ctx context.Context, b v.ManifestBundle, digest string) ([]*unstructured.Unstructured, error) {
	fetchCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	ref := digest
	if !strings.Contains(ref, "@") {
		ref = b.Source.Repository + "@" + digest
	}
	var fetched *registry.Bundle
	var err error
	if e.BundleFetcher != nil {
		fetched, err = e.BundleFetcher(fetchCtx, b.Target, ref)
	} else {
		fetched, err = e.Registry.FetchBundle(fetchCtx, b.Target, ref)
	}
	if err != nil {
		return nil, err
	}
	if fetched == nil || len(fetched.Objects) == 0 {
		return nil, v.Err(422, "BUNDLE_INVALID", "fetched manifest bundle %s contains no objects", ref)
	}
	objs := make([]*unstructured.Unstructured, 0, len(fetched.Objects))
	for _, bo := range fetched.Objects {
		if bo.Object == nil {
			return nil, v.Err(422, "BUNDLE_INVALID", "bundle object %s/%s missing decoded manifest", bo.Kind, bo.Name)
		}
		objs = append(objs, bo.Object.DeepCopy())
	}
	return objs, nil
}

func (e *Engine) prepareBundleTask(ctx context.Context, w workItem, task *executor.Task) (err error) {
	defer ct.Catch(&err)
	req(task.Action.Type != "bundleApply" || w.Bundle == nil, nil)
	fail(w.Undo != nil, 409, "BUNDLE_ROLLBACK_REQUIRED", "use bundle_rollback for a ManifestBundle")
	fail(w.Bundle.Result == "Restoring" && w.Bundle.PreviewDigest == "", 409, "PREVIEW_STALE", "resubmit the rollback with verified resource identities")
	e.checkBundleTarget(ctx, w.Target, nil)
	b, digest, berr := e.bundleSpec(ctx, w.Target)
	fail(berr != nil || digest != w.Bundle.BundleSpecDigest, 409, "BUNDLE_STALE", "manifest bundle declaration changed during apply")
	objs := ct.Must(e.fetchBundleObjects(ctx, b, task.Action.BundleDigest))
	task.Bundle = &b
	task.BundleObjects = objs
	if w.Bundle.PreviewDigest != "" {
		fail(len(w.Bundle.Candidate.Resources) != len(objs), 409, "PREVIEW_STALE", "the reviewed bundle inventory is incomplete")
		task.BundleExpected = slices.Clone(w.Bundle.Candidate.Resources)
	}
	if w.Bundle.Stable != nil {
		task.BundlePrevious = slices.Clone(w.Bundle.Stable.Resources)
		task.BundlePreviousDigest = w.Bundle.Stable.Digest
	}
	if w.Bundle.Prune && w.Bundle.Summary != nil {
		var pruneList []v.BundleResourceDiff
		for _, d := range w.Bundle.Summary.Diffs {
			if d.Op == v.BundleOpPrune {
				pruneList = append(pruneList, d)
			}
		}
		task.BundlePruneList = pruneList
	}
	if w.Bundle.Result == "Restoring" {
		task.InRestore = true
	}
	return nil
}

func bundleResourceKey(diff v.BundleResourceDiff) (string, v.Resource) {
	return bundleBindingNamespace(diff.Namespace), v.Resource{Kind: diff.GVK.Kind, Name: diff.Name}
}

// checkBundleOwnership enforces ResourceBinding exclusivity across DeliveryApplications
// and other ManifestBundles, rejecting any conflicting ownership with 409 OWNERSHIP_CONFLICT,
// and re-enforces ManifestBundle GVK/Namespace/Protected-delete invariants.
func (e *Engine) checkBundleOwnership(ctx context.Context, b v.ManifestBundle, diffs []v.BundleResourceDiff, rollback bool) error {
	t := b.Target
	gvks := make([]v.GVK, 0, len(diffs))
	for _, d := range diffs {
		bindNS, res := bundleResourceKey(d)
		if d.Op == v.BundleOpPrune {
			if err := workflow.ValidateBundleDelete(b, d.GVK, d.Namespace, d.Name); err != nil {
				return err
			}
		} else {
			if err := workflow.ValidateBundleObject(b, d.GVK, d.Namespace, d.Name); err != nil {
				return err
			}
			gvks = append(gvks, d.GVK)
		}
		// A live rollback destination must still be bound. A repair or
		// recreation can establish a newer legitimate UID than the old release.
		recreate := d.Op == v.BundleOpCreate && d.UID == ""
		needUID := d.Op == v.BundleOpPrune || rollback && !recreate
		if row, found, err := e.getOpt(ctx, store.Bindings, res.BindingName(bindNS)); err != nil {
			return err
		} else if !found && needUID {
			return v.Err(409, v.CodeOwnershipConflict, "cannot prune or restore live %s/%s without a binding", bindNS, res)
		} else if found {
			var bind v.Binding
			var st v.BindingState
			// A manual prune retires the old UID. The same bundle may re-create
			// the missing object, but must not take over a live replacement.
			if row.Decode(&bind, &st) != nil || bind.Target != t || bind.Resource != res || needUID && (d.UID == "" || d.UID != st.UID) ||
				st.RetiredUID != "" && !recreate || d.UID != "" && st.UID != "" && st.UID != d.UID {
				return v.Err(409, v.CodeOwnershipConflict, "%s/%s is already owned by %s", bindNS, res, bind.Target)
			}
		}
	}
	if len(gvks) > 0 {
		if err := policy.CheckBundleGVKs(b, gvks); err != nil {
			return err
		}
	}
	return nil
}

// A rollback may only remove additional objects whose creation this bundle
// recorded. A dry-run reading the current UID alone is not creation evidence.
func limitRollbackPrune(p *v.BundlePreview, current []v.BundleManifestDigest) {
	eligible := p.PruneList[:0]
	for _, d := range p.PruneList {
		i := slices.IndexFunc(current, func(item v.BundleManifestDigest) bool {
			return d.GVK == item.GVK && d.Namespace == item.Namespace && d.Name == item.Name
		})
		switch {
		case i < 0 || !current[i].Created:
			p.Add("warning", "PRUNE_SKIPPED", fmt.Sprintf("retaining %s %s/%s without bundle creation evidence", d.GVK, d.Namespace, d.Name))
		case current[i].UID == "" || current[i].UID != d.UID || current[i].Digest == "" || current[i].Digest != d.BeforeDigest:
			p.Add("block", "RESOURCE_DRIFT", fmt.Sprintf("cannot clean up changed %s %s/%s", d.GVK, d.Namespace, d.Name))
		default:
			eligible = append(eligible, d)
		}
	}
	p.PruneList = eligible
}

func (e *Engine) findBundlePin(s v.TargetState, version string) (v.Registration, bool) {
	for i := len(s.Catalog) - 1; i >= 0; i-- {
		if s.Catalog[i].Version == version {
			return s.Catalog[i], true
		}
	}
	return v.Registration{}, false
}

func qualifyBundleDigest(b v.ManifestBundle, digest string) string {
	if digest == "" || strings.Contains(digest, "@") || b.Source.Repository == "" {
		return digest
	}
	return b.Source.Repository + "@" + digest
}

// A catalog pin only proves registration. Follow promoted predecessors in this
// lifecycle, never unrelated audit records left behind by a detached bundle.
func (e *Engine) rollbackBundlePin(ctx context.Context, t v.Target, s v.TargetState, version string) v.Registration {
	stableVer := ""
	if s.Bundle.Stable != nil {
		stableVer = s.Bundle.Stable.Version
	}
	ref := s.Bundle.Previous
	seen := map[string]bool{}
	if version == "" {
		for ref != nil {
			fail(ref.RunID == "" || seen[ref.RunID], 409, "HISTORY_INCOMPLETE", "invalid bundle promotion history")
			seen[ref.RunID] = true
			if ref.Version != "" && ref.Version != stableVer {
				version = ref.Version
				break
			}
			run, err := e.archivedRun(ctx, t, ref.RunID)
			checkNF(err, 409, "ROLLBACK_EXPIRED", "bundle promotion history is no longer retained")
			br := run.Bundle
			fail(run.State != v.Completed || run.Restore != nil || br == nil ||
				!ct.OneOf(br.Result, "Applied", "Adopted", "Repaired", "Restored") ||
				br.Candidate.RunID != ref.RunID || br.Candidate.Version != ref.Version || br.Candidate.Digest != ref.Digest,
				409, "HISTORY_INCOMPLETE", "cannot verify prior bundle promotion %s", ref.RunID)
			ref = br.Stable
		}
		fail(version == "", 409, "NO_PREVIOUS_VERSION", "no previous promoted bundle version available for rollback")
		ref = s.Bundle.Previous
		seen = map[string]bool{}
	}
	pin, ok := e.findBundlePin(s, version)
	if !ok {
		// Catalog eviction does not invalidate a retained promotion record.
		pin, ok = e.pinIndex(ctx, t, s.PinHistory).pins[version]
	}
	fail(!ok, 404, "VERSION_NOT_FOUND", "rollback bundleVersion %s is not registered", version)
	for ref != nil {
		fail(ref.RunID == "" || seen[ref.RunID], 409, "HISTORY_INCOMPLETE", "invalid bundle promotion history")
		seen[ref.RunID] = true
		run, err := e.archivedRun(ctx, t, ref.RunID)
		checkNF(err, 409, "ROLLBACK_EXPIRED", "bundle promotion history is no longer retained")
		br := run.Bundle
		fail(run.State != v.Completed || run.Restore != nil || br == nil ||
			!ct.OneOf(br.Result, "Applied", "Adopted", "Repaired", "Restored") ||
			br.Candidate.RunID != ref.RunID || br.Candidate.Version != ref.Version || br.Candidate.Digest != ref.Digest,
			409, "HISTORY_INCOMPLETE", "cannot verify prior bundle promotion %s", ref.RunID)
		if ref.Version == version {
			fail(version == stableVer, 409, "ALREADY_STABLE", "bundleVersion %s is already the current stable version; use bundle_repair instead", version)
			fail(ref.Digest != pin.Digest, 409, "ARTIFACT_CONFLICT", "registered digest differs from the promoted bundle version")
			return pin
		}
		ref = br.Stable
	}
	fail(version == stableVer, 409, "ALREADY_STABLE", "bundleVersion %s is already the current stable version; use bundle_repair instead", version)
	fail(true, 409, "NO_PREVIOUS_VERSION", "bundleVersion %s has no previous promotion on this target", version)
	return v.Registration{}
}

// Bundles implements transport.BundleEngine (bundle_list).
func (e *Engine) Bundles(ctx context.Context, who, after string, limit int) (out M, err error) {
	defer ct.Catch(&err)
	limit, auth, rows, next := pageArgs(limit, 30, 0, true, "invalid page size"), ct.Must(policy.Snapshot(ctx, e.Policy)), make([]store.Record, 0, min(limit+1, 32)), ""
	if werr := store.Walk(ctx, e.DB, store.Bundles, func(row store.Record) error {
		ns, app, ok := strings.Cut(row.Name, ".")
		t := v.Target{Namespace: ns, App: app}
		if row.Name <= after || !ok || tMeta(t).err != nil {
			return nil
		}
		ok, cerr := canTargetErr(ctx, auth, who, t, "read")
		ct.AddIf(&rows, cerr == nil && ok, row)
		return cerr
	}); werr != nil && !errors.Is(werr, store.NotFound) {
		ct.Check(werr)
	}
	slices.SortFunc(rows, func(a, b store.Record) int { return strings.Compare(a.Name, b.Name) })
	if len(rows) > limit {
		rows, next = rows[:limit], rows[limit-1].Name
	}
	items := make([]M, len(rows))
	for i, row := range rows {
		ns, app, _ := strings.Cut(row.Name, ".")
		t := v.Target{Namespace: ns, App: app}
		ent, derr := e.decodeBundleEnt(row, t)
		if derr != nil {
			var f *v.Error
			ct.Ensure(errors.As(derr, &f) && f.Status == 422, derr)
			items[i] = M{"target": tMeta(t).val, "error": f}
			continue
		}
		bs := v.BundleState{Mode: "active"}
		if _, st, terr := e.target(ctx, t, false); noNF(terr) && st.Bundle != nil {
			bs = *st.Bundle
		}
		items[i] = M{"target": ent.meta.val, "state": bs, "specDigest": ent.digest}
	}
	return pageOut(make(M, 2), items, next), nil
}

// BundleInspect implements transport.BundleEngine (bundle_inspect).
func (e *Engine) BundleInspect(ctx context.Context, who string, t v.Target, view string) (out M, err error) {
	defer ct.Catch(&err)
	ct.Check(tMeta(t).err)
	all := view == "" || view == "all"
	fail(!all && !ct.OneOf(view, "summary", "live", "permissions"), 400, "INVALID_ARGUMENT", "unknown bundle view")
	auth, s := e.targetRead(ctx, who, t)
	ent, berr := e.bundleSpecEnt(ctx, t)
	checkNF(berr, 404, "BUNDLE_NOT_FOUND", "no manifest bundle is registered for %s", t)
	bs := v.BundleState{Mode: "active"}
	if s.Bundle != nil {
		bs = *s.Bundle
	}
	now := e.now()
	out = M{
		"target":     ent.meta.val,
		"state":      bs,
		"specDigest": ent.digest,
		"bundle":     ent.spec,
		"approval":   ent.spec.Approval,
		"windowOpen": ent.spec.Approval.Open(now),
	}
	cov, _ := e.notificationCoverage(ctx, t, ent.spec.Labels, true)
	out["notifications"] = cov
	if s.Approval != nil {
		out["approvalStatus"] = M{"status": approvalStatus(s.Approval, now), "proposal": s.Approval}
	}
	if all || view == "permissions" {
		allowed := make([]string, 0, len(allPermActions))
		ct.Each(allPermActions, func(k string) { ct.AddIf(&allowed, canAct(ctx, auth, who, t, k), k) })
		has := func(k string) bool { return slices.Contains(allowed, k) }
		busy := s.Run != nil && !s.Run.Finished()
		out["grants"] = allowed
		out["canRegister"] = bs.Mode == "active" && has("bundleRegister")
		out["canPlan"] = bs.Mode == "active" && !busy && has("bundlePlan")
		out["canAdoptPlan"] = bs.Mode == "active" && !busy && bs.Stable == nil && has("bundleAdopt")
	}
	if all || view == "live" {
		live, _ := e.liveTarget(ctx, t, s.Run, &bs)
		out["live"] = live["live"]
		putOpt(out, "drift", live["drift"])
	}
	return out, nil
}

// BundlePlan implements transport.BundleEngine (bundle_plan).
func (e *Engine) BundlePlan(ctx context.Context, who string, t v.Target, version string) (p v.BundlePreview, err error) {
	defer ct.Catch(&err)
	p, _ = e.buildBundlePlan(ctx, who, t, version, false, "plan")
	return p, nil
}

// BundleRollbackPlan binds approval to reverse SSA and the exact cleanup list.
func (e *Engine) BundleRollbackPlan(ctx context.Context, who string, t v.Target, version string) (p v.BundlePreview, err error) {
	defer ct.Catch(&err)
	p, _ = e.buildBundlePlan(ctx, who, t, version, false, "rollback")
	return
}

// BundleAdoptPlan implements transport.BundleEngine (bundle_adopt mode=preview).
func (e *Engine) BundleAdoptPlan(ctx context.Context, who string, t v.Target, version string) (p v.BundlePreview, err error) {
	defer ct.Catch(&err)
	p, _ = e.buildBundlePlan(ctx, who, t, version, false, "adopt")
	return p, nil
}

// BundleRepairPlan implements transport.BundleEngine (bundle_repair mode=preview).
func (e *Engine) BundleRepairPlan(ctx context.Context, who string, t v.Target) (p v.BundlePreview, err error) {
	defer ct.Catch(&err)
	p, _ = e.buildBundlePlan(ctx, who, t, "", false, "repair")
	return p, nil
}

func (e *Engine) buildBundlePlan(ctx context.Context, who string, t v.Target, version string, prune bool, mode string) (v.BundlePreview, *bundleEnt) {
	// A retain-only rollback can be requested without a public preview. It
	// still needs a live preimage, under the caller's rollback grant.
	implicitRollback := mode == "restore"
	submitPlan := mode == "submit"
	explicitRollbackApply := mode == "rollbackApply"
	if implicitRollback || explicitRollbackApply {
		mode = "rollback"
	} else if submitPlan {
		mode = "plan"
	}
	ct.Check(tMeta(t).err)
	auth, s := e.targetRead(ctx, who, t)
	e.checkBundleTarget(ctx, t, &s)
	ent, berr := e.bundleSpecEnt(ctx, t)
	checkNF(berr, 404, "BUNDLE_NOT_FOUND", "no manifest bundle is registered for %s", t)
	b := ent.spec
	bs := v.BundleState{Mode: "active"}
	if s.Bundle != nil {
		bs = *s.Bundle
	}
	fail(bs.Mode != "active", 409, "BUNDLE_INACTIVE", "manifest bundle is "+bs.Mode)
	fail(mode == "rollback" && bs.Stable == nil, 409, "NO_STABLE_VERSION", "manifest bundle has no applied version to roll back")

	permAct := ct.Pick(mode == "adopt", "bundleAdopt", ct.Pick(mode == "repair", "bundleRepair", "bundlePlan"))
	switch {
	case implicitRollback || explicitRollbackApply:
		permAct = "bundleRollback"
	case submitPlan:
		permAct = "bundleApply"
	}
	zeroWrite := e.isZeroWriteProposer(ctx, auth, who, t, b.Approval)
	if !zeroWrite {
		ct.Must(auth.Check(ctx, who, t, v.Action{Type: permAct}))
	}

	var pin v.Registration
	switch mode {
	case "rollback":
		pin = e.rollbackBundlePin(ctx, t, s, version)
	case "repair":
		fail(bs.Stable == nil, 409, "NO_STABLE_VERSION", "manifest bundle has no applied stable version to repair")
		pin = ct.Must(e.stableBundlePin(ctx, t, s))
	default:
		if mode == "adopt" {
			fail(bs.Stable != nil || bs.LastRunID != "", 409, "ADOPTION_CONFLICT", "bundle adoption requires an idle bundle with no apply history")
			if version == "" && len(s.Catalog) > 0 {
				version = s.Catalog[len(s.Catalog)-1].Version
			}
		}
		inv(!workflow.Version(version), ct.Pick(mode == "adopt", "a registered bundleVersion is required", "a valid bundleVersion is required"))
		var ok bool
		pin, ok = e.findBundlePin(s, version)
		fail(!ok, 404, "VERSION_NOT_FOUND", "bundleVersion %s is not registered", version)
	}
	version, digest := pin.Version, pin.Digest
	if !zeroWrite {
		ct.Must(auth.Check(ctx, who, t, v.Action{Type: permAct, Name: b.Target.App, BundleDigest: qualifyBundleDigest(b, digest)}))
	}

	if prune && b.EffectivePrunePolicy() != v.PrunePolicyManual {
		fail(true, 409, "PRUNE_DISABLED", "prune requires prunePolicy=manual on the ManifestBundle")
	}

	manifests := ct.Must(e.fetchBundlePin(ctx, b, pin))
	drv := driverAs[bundleDriver](e.Driver, 422, "UNSUPPORTED_EXECUTOR", "executor does not support ManifestBundle operations")
	var prev v.BundlePreview
	switch mode {
	case "adopt":
		prev = ct.Must(drv.BundleAdoptPreview(ctx, b, version, digest, manifests))
	case "repair":
		prev = ct.Must(drv.BundleObserve(ctx, b, *bs.Stable, manifests))
	default:
		previous := e.bundleInventory(ctx, t, &bs)
		prev = ct.Must(drv.BundlePreview(ctx, b, version, digest, manifests, previous, prune || !implicitRollback && b.EffectivePrunePolicy() == v.PrunePolicyManual))
	}
	prev.Target, prev.Mode, prev.BundleVersion, prev.BundleDigest, prev.SpecDigest = t, mode, version, digest, ent.digest
	if b.WaitReady || b.TimeoutSeconds != 0 {
		prev.WaitReady, prev.TimeoutSeconds, prev.HealthChecks = b.WaitReady, cmp.Or(b.TimeoutSeconds, 300), b.HealthChecks
	}
	if mode == "rollback" {
		limitRollbackPrune(&prev, bs.Stable.Resources)
	}
	if prev.Diffs == nil {
		prev.Diffs = []v.BundleResourceDiff{}
	}
	if prev.Findings == nil {
		prev.Findings = []v.Finding{}
	}
	if s.Run != nil && !s.Run.Finished() {
		prev.Add("block", "TARGET_BUSY", "an unfinished run owns this target")
	}
	if len(prev.Diffs) > v.MaxBundleResources {
		prev.Add("block", "BUNDLE_SIZE_LIMIT", fmt.Sprintf("bundle exceeds maximum of %d resources", v.MaxBundleResources))
	}
	allDiffs := append(slices.Clone(prev.Diffs), prev.PruneList...)
	if oerr := e.checkBundleOwnership(ctx, b, allDiffs, mode == "rollback"); oerr != nil {
		f := clientFault(oerr)
		prev.Add("block", f.Code, f.Message)
	}
	if len(prev.PruneList) > 0 && b.EffectivePrunePolicy() == v.PrunePolicyManual {
		prev.Add("warning", "MANUAL_PRUNE_PREVIEW", fmt.Sprintf("%d objects would be pruned if prune=true is approved and submitted", len(prev.PruneList)))
	}
	cov, _ := e.notificationCoverage(ctx, t, b.Labels, true)
	prev.Notifications = cov
	prev.PreviewDigest = ""
	if prev.Allowed {
		digInput := prev
		digInput.Notifications = nil
		prev.PreviewDigest = v.Digest([]any{ent.digest, bs.Generation, digInput})
	}
	return prev, ent
}

func bundlePinDigest(b v.ManifestBundle, version, digest string) string {
	return v.Digest([]any{"bundle", b.Source.Repository, version, digest})
}

func (e *Engine) stableBundlePin(ctx context.Context, t v.Target, s v.TargetState) (pin v.Registration, err error) {
	defer ct.Catch(&err)
	stable := s.Bundle.Stable
	pin, ok := e.findBundlePin(s, stable.Version)
	if !ok {
		// Rolling back to a compacted version need not put it back in the active catalog.
		pin, ok = e.pinIndex(ctx, t, s.PinHistory).pins[stable.Version]
	}
	if !ok || pin.Digest != stable.Digest {
		return v.Registration{}, v.Err(409, "ARTIFACT_CONFLICT", "cannot verify the registered digest of the stable bundle version")
	}
	return pin, nil
}

func (e *Engine) fetchBundlePin(ctx context.Context, b v.ManifestBundle, pin v.Registration) ([]*unstructured.Unstructured, error) {
	if pin.ArtifactDigest != bundlePinDigest(b, pin.Version, pin.Digest) {
		return nil, v.Err(409, "ARTIFACT_CONFLICT", "bundleVersion %s does not match its registered repository and digest", pin.Version)
	}
	return e.fetchBundleObjects(ctx, b, pin.Digest)
}

func (e *Engine) registerBundle(ctx context.Context, reqRow v.Request, s *v.TargetState) (out *v.Run, err error) {
	defer ct.Catch(&err)
	e.checkBundleTarget(ctx, reqRow.Target, s)
	inp := reqRow.Command.Input
	ent, berr := e.bundleSpecEnt(ctx, reqRow.Target)
	checkNF(berr, 404, "BUNDLE_NOT_FOUND", "no manifest bundle is registered for %s", reqRow.Target)
	b := ent.spec
	fail(s.Bundle != nil && s.Bundle.Mode != "active", 409, "BUNDLE_INACTIVE", "registration is disabled while bundle is inactive")
	// Record the catalog owner even before the first delivery. Removing
	// the declaration alone must not transfer pins to an application.
	if s.Bundle == nil {
		s.Bundle = &v.BundleState{Mode: "active"}
	}
	re, rerr := workflow.TagFilter(b.Source.TagPattern)
	ct.Check(rerr)
	fail(!workflow.Version(inp.BundleVersion) || !re.MatchString(inp.BundleVersion), 422, "ARTIFACT_REJECTED", "bundleVersion does not match source.tagPattern")
	rawDigest := inp.BundleDigest
	if trimmed, ok := strings.CutPrefix(rawDigest, b.Source.Repository+"@"); ok {
		rawDigest = trimmed
	} else if strings.Contains(rawDigest, "@") {
		fail(true, 422, "ARTIFACT_REJECTED", "bundleDigest repository does not match source.repository")
	}
	fail(!workflow.SHA256Digest(rawDigest), 422, "ARTIFACT_REJECTED", "bundleDigest must be a valid sha256 digest")
	now := e.now()
	artDigest := bundlePinDigest(b, inp.BundleVersion, rawDigest)
	ix := e.pinIndex(ctx, reqRow.Target, s.PinHistory)
	if old, exists := ix.pins[inp.BundleVersion]; exists {
		fail(old.Digest != rawDigest || old.ArtifactDigest != artDigest, 409, "ARTIFACT_CONFLICT", "bundleVersion %s differs from its archived pin", inp.BundleVersion)
	}
	added := true
	if old, exists := e.findBundlePin(*s, inp.BundleVersion); exists {
		fail(old.Digest != rawDigest || old.ArtifactDigest != artDigest, 409, "ARTIFACT_CONFLICT", "bundleVersion %s is already registered with a different digest", inp.BundleVersion)
		added = false
	}
	if added {
		s.Catalog = append(s.Catalog, v.Registration{
			Version:        inp.BundleVersion,
			Digest:         rawDigest,
			ArtifactDigest: artDigest,
			Origin:         "ci",
			At:             now,
			RunID:          reqRow.RunID,
		})
		ct.Check(e.emit(ctx, reqRow.Target, &s.Feed, v.DeliveryEvent{
			Type:    "bundle.registered",
			At:      now,
			RunID:   reqRow.RunID,
			Version: inp.BundleVersion,
			Digest:  rawDigest,
			Status:  "ci",
			Summary: &v.EventSummary{Kind: "manifest_bundle", Action: "bundleRegister", BundleVersion: inp.BundleVersion, BundleDigest: rawDigest},
		}))
		e.trimReferenced(ctx, v.Application{Target: b.Target}, &b, s, ix, e.catalogRefs(ctx, b.Target, s))
	}
	r := e.auditRun(reqRow, false)
	r.Event(now, reqRow.Subject, ct.Pick(added, "bundleRegistered", "alreadyRegistered"), reqRow.ID, inp.BundleVersion+"@"+rawDigest)
	workflow.End(r, v.Completed, now)
	return r, nil
}

func (e *Engine) describeBundleProposal(ctx context.Context, p *v.Proposal, s *v.TargetState) (string, v.ManifestBundle) {
	ent, berr := e.bundleSpecEnt(ctx, p.Target)
	checkNF(berr, 404, "BUNDLE_NOT_FOUND", "no manifest bundle is registered for %s", p.Target)
	p.Policy = ent.spec.Approval
	fail(p.Policy.Required() == 0, 409, "APPROVAL_NOT_REQUIRED", "this bundle does not require independent review")
	mode := ct.Pick(p.Scope == "bundleAdopt", "adopt", ct.Pick(p.Scope == "bundleRepair", "repair", "plan"))
	if p.Scope == "bundleRollback" {
		mode = "rollback"
	}
	prev, _ := e.buildBundlePlan(ctx, p.Subject, p.Target, p.BundleVersion, false, mode)
	fail(!prev.Allowed, 409, "PREVIEW_STALE", "bundle preview is blocked")
	p.BundleVersion, p.BundleDigest = prev.BundleVersion, prev.BundleDigest
	for _, d := range prev.Diffs {
		p.Changes = append(p.Changes, v.ChangeSummary{
			Resource: d.GVK.String() + "/" + d.Namespace + "/" + d.Name,
			Effect:   d.Op,
			UID:      d.UID,
		})
	}
	for _, d := range prev.PruneList {
		p.Changes = append(p.Changes, v.ChangeSummary{
			Resource: d.GVK.String() + "/" + d.Namespace + "/" + d.Name,
			Effect:   v.BundleOpPrune,
			UID:      d.UID,
		})
	}
	return prev.PreviewDigest, ent.spec
}

func (e *Engine) transitionBundle(ctx context.Context, state *v.TargetState, r *v.Run, reqRow v.Request) {
	e.checkBundleTarget(ctx, reqRow.Target, state)
	inp, actor, now := reqRow.Command.Input, reqRow.Subject, e.now()
	ent, berr := e.bundleSpecEnt(ctx, reqRow.Target)
	checkNF(berr, 404, "BUNDLE_NOT_FOUND", "no manifest bundle is registered for %s", reqRow.Target)
	b := ent.spec
	ct.SetIf(&state.Bundle, state.Bundle == nil, &v.BundleState{Mode: "active"})
	fail(state.Bundle.Mode != "active", 409, "BUNDLE_INACTIVE", "manifest bundle is "+state.Bundle.Mode)

	switch reqRow.Command.Kind {
	case "bundleSubmit":
		prev, _ := e.buildBundlePlan(ctx, actor, reqRow.Target, inp.BundleVersion, inp.Prune, "submit")
		for _, f := range prev.Findings {
			fail(f.Severity == "block", ct.Pick(f.Code == "FORBIDDEN" || f.Code == v.CodeUnsupportedResource || f.Code == v.CodeProtectedResource, 403, 409), f.Code, "%s", f.Message)
		}
		if inp.Prune {
			e.requireHuman(ctx, actor, true, "manual prune requires human approval")
			fail(!b.Approval.RequireHuman || b.Approval.Required() < 1, 403, v.CodeHumanApprovalRequired, "manual prune requires approval.requireHuman=true with independent or dual review")
			fail(inp.ApprovalDigest == "", 409, "APPROVAL_REQUIRED", "manual prune requires an approved bundle proposal")
		}
		e.verifyBundlePreviewMatch(ctx, state, actor, reqRow.Target, inp.BundleVersion, inp.Prune, "plan", inp.PreviewDigest, prev)
		approval := ct.Must(e.consumeApproval(ctx, b.Approval, reqRow, state))
		cand := v.BundleVersionRef{
			Version:   prev.BundleVersion,
			Digest:    prev.BundleDigest,
			RunID:     r.ID,
			Resources: reviewedBundleResources(prev.Diffs),
		}
		var plannedSummary *v.BundleSummary
		if inp.Prune && len(prev.PruneList) > 0 {
			plannedSummary = &v.BundleSummary{
				Version:       prev.BundleVersion,
				Digest:        prev.BundleDigest,
				ResourceCount: len(prev.Diffs),
				Pruned:        len(prev.PruneList),
				Diffs:         slices.Clone(prev.PruneList),
			}
		}
		r.Bundle = &v.BundleRecord{
			BundleSpecDigest: ent.digest,
			PreviewDigest:    inp.PreviewDigest,
			Generation:       state.Bundle.Generation,
			Stable:           state.Bundle.Stable,
			Candidate:        cand,
			Prune:            inp.Prune,
			ApprovalPolicy:   b.Approval,
			Approval:         approval,
			Summary:          plannedSummary,
			Parent:           state.Bundle.LastRunID,
			Result:           "InProgress",
		}
		state.Bundle.LastRunID, state.Run = r.ID, r
		plan := ct.Must(workflow.BundlePlan(b, prev.BundleVersion, prev.BundleDigest, inp.Prune, false))
		ct.Check(e.setPlan(ctx, r, plan, actor))

	case "bundleAdopt":
		prev, _ := e.buildBundlePlan(ctx, actor, reqRow.Target, inp.BundleVersion, false, "adopt")
		for _, f := range prev.Findings {
			fail(f.Severity == "block", ct.Pick(f.Code == "FORBIDDEN" || f.Code == v.CodeUnsupportedResource, 403, 409), f.Code, "%s", f.Message)
		}
		e.verifyBundlePreviewMatch(ctx, state, actor, reqRow.Target, inp.BundleVersion, false, "adopt", inp.PreviewDigest, prev)
		approval := ct.Must(e.consumeApproval(ctx, b.Approval, reqRow, state))
		resources := make([]v.BundleManifestDigest, 0, len(prev.Diffs))
		for _, d := range prev.Diffs {
			resources = append(resources, v.BundleManifestDigest{GVK: d.GVK, Namespace: d.Namespace, Name: d.Name, UID: d.UID, Digest: cmp.Or(d.BeforeDigest, d.AfterDigest)})
		}
		cand := v.BundleVersionRef{Version: prev.BundleVersion, Digest: prev.BundleDigest, RunID: r.ID, AppliedAt: &now, Resources: resources}
		r.Bundle = &v.BundleRecord{
			BundleSpecDigest: ent.digest,
			Generation:       state.Bundle.Generation,
			Candidate:        cand,
			ApprovalPolicy:   b.Approval,
			Approval:         approval,
			Result:           "Adopted",
			AppliedAt:        &now,
			Summary:          summarizeBundleDiffs(prev.BundleVersion, prev.BundleDigest, prev.Diffs),
		}
		state.Bundle.Generation++
		state.Bundle.Stable = &cand
		state.Bundle.LastRunID = r.ID
		r.Plan.Steps, state.Run = []v.Step{}, r
		r.Event(now, actor, "bundleAdopted", reqRow.ID, cand.Version)
		workflow.End(r, v.Completed, now)

	case "bundleRepair":
		prev, _ := e.buildBundlePlan(ctx, actor, reqRow.Target, "", false, "repair")
		for _, f := range prev.Findings {
			fail(f.Severity == "block", ct.Pick(f.Code == "FORBIDDEN" || f.Code == v.CodeUnsupportedResource, 403, 409), f.Code, "%s", f.Message)
		}
		e.verifyBundlePreviewMatch(ctx, state, actor, reqRow.Target, "", false, "repair", inp.PreviewDigest, prev)
		approval := ct.Must(e.consumeApproval(ctx, b.Approval, reqRow, state))
		cand := v.BundleVersionRef{
			Version:   prev.BundleVersion,
			Digest:    prev.BundleDigest,
			RunID:     r.ID,
			Resources: reviewedBundleResources(prev.Diffs),
		}
		r.Bundle = &v.BundleRecord{
			BundleSpecDigest: ent.digest,
			PreviewDigest:    inp.PreviewDigest,
			Generation:       state.Bundle.Generation,
			Stable:           state.Bundle.Stable,
			Candidate:        cand,
			ApprovalPolicy:   b.Approval,
			Approval:         approval,
			Parent:           state.Bundle.LastRunID,
			Result:           "Repairing",
		}
		state.Bundle.LastRunID, state.Run = r.ID, r
		plan := ct.Must(workflow.BundlePlan(b, prev.BundleVersion, prev.BundleDigest, false, false))
		ct.Check(e.setPlan(ctx, r, plan, actor))

	case "bundleRollback":
		if inp.Prune {
			e.requireHuman(ctx, actor, true, "rollback cleanup requires a human executor")
			fail(!b.Approval.RequireHuman || b.Approval.Required() < 1, 403, v.CodeHumanApprovalRequired, "rollback cleanup requires independent or dual human review")
			fail(inp.ApprovalDigest == "", 409, "APPROVAL_REQUIRED", "rollback cleanup requires an approved rollback proposal")
		}
		var planned *v.BundleSummary
		explicit := inp.Prune || inp.PreviewDigest != ""
		prev, _ := e.buildBundlePlan(ctx, actor, reqRow.Target, inp.BundleVersion, inp.Prune, ct.Pick(explicit, "rollbackApply", "restore"))
		fail(inp.BundleDigest != "" && strings.TrimPrefix(inp.BundleDigest, b.Source.Repository+"@") != prev.BundleDigest, 409, "ARTIFACT_CONFLICT", "rollback bundleDigest does not match the selected version")
		if explicit {
			e.verifyBundlePreviewMatch(ctx, state, actor, reqRow.Target, prev.BundleVersion, inp.Prune, "rollback", inp.PreviewDigest, prev)
		} else {
			for _, f := range prev.Findings {
				fail(f.Severity == "block", 409, f.Code, "%s", f.Message)
			}
		}
		fail(!prev.Allowed || prev.SpecDigest != ent.digest, 409, "PREVIEW_STALE", "bundle rollback preview is blocked or stale")
		if inp.Prune {
			planned = summarizeBundleDiffs(prev.BundleVersion, prev.BundleDigest, prev.PruneList)
			planned.ResourceCount = len(prev.Diffs)
		}
		approval := (*v.Approval)(nil)
		if b.Approval.Required() > 0 && inp.ApprovalDigest != "" {
			approval = ct.Must(e.consumeApproval(ctx, b.Approval, reqRow, state))
		} else {
			fail(!b.Approval.Open(now), 409, "WINDOW_CLOSED", "outside the configured UTC change window")
		}
		cand := v.BundleVersionRef{
			Version:   prev.BundleVersion,
			Digest:    prev.BundleDigest,
			RunID:     r.ID,
			Resources: reviewedBundleResources(prev.Diffs),
		}
		r.Bundle = &v.BundleRecord{
			BundleSpecDigest: ent.digest,
			PreviewDigest:    cmp.Or(inp.PreviewDigest, prev.PreviewDigest),
			Generation:       state.Bundle.Generation,
			Stable:           state.Bundle.Stable,
			Candidate:        cand,
			Prune:            inp.Prune,
			Summary:          planned,
			ApprovalPolicy:   b.Approval,
			Approval:         approval,
			Parent:           state.Bundle.LastRunID,
			Result:           "Restoring",
		}
		state.Bundle.LastRunID, state.Run = r.ID, r
		plan := ct.Must(workflow.BundlePlan(b, cand.Version, cand.Digest, inp.Prune, false))
		ct.Check(e.setPlan(ctx, r, plan, actor))
	}
}

func (e *Engine) verifyBundlePreviewMatch(ctx context.Context, state *v.TargetState, actor string, t v.Target, version string, prune bool, mode, wantDigest string, humanPrev v.BundlePreview) {
	if humanPrev.Allowed && humanPrev.PreviewDigest == wantDigest {
		return
	}
	if state.Approval != nil && isAIDraftedProposal(state.Approval) && state.Approval.PreviewDigest == wantDigest {
		draftCtx := v.WithPrincipal(ctx, v.Principal{Subject: state.Approval.Subject, IsHuman: false, PrincipalClass: v.PrincipalClassAgent})
		draftPrev, _ := e.buildBundlePlan(draftCtx, state.Approval.Subject, t, version, prune, mode)
		if draftPrev.Allowed && draftPrev.PreviewDigest == wantDigest &&
			v.Digest([]any{humanPrev.Target, humanPrev.BundleVersion, humanPrev.BundleDigest, humanPrev.SpecDigest, humanPrev.Diffs, humanPrev.PruneList}) ==
				v.Digest([]any{draftPrev.Target, draftPrev.BundleVersion, draftPrev.BundleDigest, draftPrev.SpecDigest, draftPrev.Diffs, draftPrev.PruneList}) {
			return
		}
	}
	fail(true, 409, "PREVIEW_STALE", "the bundle declaration, cluster state, or permissions changed; request a new preview")
}

func reviewedBundleResources(diffs []v.BundleResourceDiff) []v.BundleManifestDigest {
	out := make([]v.BundleManifestDigest, 0, len(diffs))
	for _, d := range diffs {
		out = append(out, v.BundleManifestDigest{
			GVK: d.GVK, Namespace: d.Namespace, Name: d.Name, UID: d.UID,
			BeforeDigest: d.BeforeDigest, Digest: d.AfterDigest, DeferredDryRun: d.DeferredDryRun,
		})
	}
	return out
}

func bundleResourcesFromDiffs(diffs []v.BundleResourceDiff) []v.BundleManifestDigest {
	if len(diffs) == 0 {
		return nil
	}
	out := make([]v.BundleManifestDigest, 0, len(diffs))
	for _, d := range diffs {
		if d.Op == v.BundleOpPrune {
			continue
		}
		out = append(out, v.BundleManifestDigest{
			GVK:       d.GVK,
			Namespace: d.Namespace,
			Name:      d.Name,
			UID:       d.UID,
			Digest:    cmp.Or(d.AfterDigest, d.BeforeDigest),
			Created:   d.Op == v.BundleOpCreate && d.UID != "",
		})
	}
	return out
}

func summarizeBundleDiffs(version, digest string, diffs []v.BundleResourceDiff) *v.BundleSummary {
	s := &v.BundleSummary{Version: version, Digest: digest, ResourceCount: len(diffs), Diffs: slices.Clone(diffs)}
	for _, d := range diffs {
		switch d.Op {
		case v.BundleOpCreate:
			s.Created++
		case v.BundleOpUpdate:
			s.Updated++
		case v.BundleOpUnchanged:
			s.Unchanged++
		case v.BundleOpPrune:
			s.Pruned++
		}
	}
	return s
}

func decodeBundleResult(res M, fallbackVersion, fallbackDigest string) *v.BundleSummary {
	if len(res) == 0 {
		return nil
	}
	raw, err := json.Marshal(res)
	if err != nil {
		return nil
	}
	var sum v.BundleSummary
	if json.Unmarshal(raw, &sum) != nil {
		return nil
	}
	sum.Version = cmp.Or(sum.Version, fallbackVersion)
	sum.Digest = cmp.Or(sum.Digest, fallbackDigest)
	if sum.ResourceCount == 0 && len(sum.Diffs) > 0 {
		for _, d := range sum.Diffs {
			if d.Op != v.BundleOpPrune {
				sum.ResourceCount++
			}
		}
	}
	return &sum
}

func commitBundleCompletion(r *v.Run, state *v.TargetState) {
	if r == nil || r.Bundle == nil || !r.Finished() {
		return
	}
	br := r.Bundle
	if br.Result == "Adopted" {
		return
	}
	ct.SetIf(&state.Bundle, state.Bundle == nil, &v.BundleState{Mode: "active"})
	bs := state.Bundle
	if r.State == v.Completed && r.EndedAt != nil {
		if a := workflow.Latest(r, "bundleApply"); a != nil && len(a.Result) > 0 {
			if sum := decodeBundleResult(a.Result, br.Candidate.Version, br.Candidate.Digest); sum != nil {
				br.Summary = sum
				// A diff describes this attempt. The worker's inventory also
				// carries creation evidence from earlier, partially applied runs.
				if len(br.Candidate.Resources) == 0 && len(sum.Diffs) > 0 {
					br.Candidate.Resources = bundleResourcesFromDiffs(sum.Diffs)
				}
			}
		}
		// An unchanged UID retains its original creation provenance across
		// later repairs and updates. Adopted and legacy entries default to false.
		if br.Stable != nil {
			for i := range br.Candidate.Resources {
				cur := &br.Candidate.Resources[i]
				for _, old := range br.Stable.Resources {
					if old.Created && old.UID != "" && old.UID == cur.UID && old.GVK.Group == cur.GVK.Group && old.GVK.Kind == cur.GVK.Kind && old.Namespace == cur.Namespace && old.Name == cur.Name {
						cur.Created = true
						break
					}
				}
			}
		}
		br.Candidate.AppliedAt = r.EndedAt
		switch br.Result {
		case "Restoring":
			br.Result, br.RestoredAt = "Restored", r.EndedAt
			if bs.Stable == nil || bs.Stable.Version != br.Candidate.Version {
				bs.Previous = bs.Stable
			}
			bs.Stable = &br.Candidate
		case "Repairing":
			br.Result, br.AppliedAt = "Repaired", r.EndedAt
			bs.Stable = &br.Candidate
		default:
			br.Result, br.AppliedAt = "Applied", r.EndedAt
			if bs.Stable == nil || bs.Stable.Version != br.Candidate.Version {
				bs.Previous = bs.Stable
			}
			bs.Stable = &br.Candidate
		}
		bs.Generation++
	} else {
		br.Result = "Failed"
	}
}

func markBundleUsedResources(s *v.TargetState, used map[v.Resource]bool) {
	if s == nil || s.Bundle == nil || s.Bundle.Stable == nil {
		return
	}
	for _, r := range s.Bundle.Stable.Resources {
		if r.GVK.Kind != "" && r.Name != "" {
			used[v.Resource{Kind: r.GVK.Kind, Name: r.Name}] = true
		}
	}
}

func protectBundleRefs(s *v.TargetState, p *refSet) {
	if s == nil {
		return
	}
	if r := s.Run; r != nil && r.Bundle != nil && (!r.Finished() || len(r.Blockers()) != 0) {
		mark(p.versions, r.Bundle.Candidate.Version)
		if r.Bundle.Stable != nil {
			mark(p.versions, r.Bundle.Stable.Version)
		}
	}
	if s.Bundle == nil {
		return
	}
	mark(p.runs, s.Bundle.LastRunID)
	for _, ref := range []*v.BundleVersionRef{s.Bundle.Stable, s.Bundle.Previous} {
		if ref != nil {
			mark(p.versions, ref.Version)
			mark(p.runs, ref.RunID)
		}
	}
}

// PatrolBundle checks a ManifestBundle for live drift against its applied stable version
// and emits bundle.drift events without ever mutating cluster state automatically.
func (e *Engine) PatrolBundle(ctx context.Context, t v.Target) (err error) {
	defer ct.Catch(&err)
	parent := ctx
	ctx, stop := context.WithTimeout(parent, 20*time.Second)
	defer stop()
	ent, berr := e.bundleSpecEnt(ctx, t)
	if errors.Is(berr, store.NotFound) {
		return nil
	}
	ct.Check(berr)
	b := ent.spec
	p := workflow.EffectivePatrol(b.Patrol)
	if p.Mode == "ignore" {
		return nil
	}
	row, s, terr := e.target(ctx, t, false)
	if errors.Is(terr, store.NotFound) {
		return nil
	}
	ct.Check(terr)
	if s.Pending != nil || s.Bundle == nil || s.Bundle.Mode != "active" || s.Bundle.Stable == nil || s.Run != nil && !s.Run.Finished() {
		return nil
	}
	drv := ct.As[bundleDriver](e.Driver)
	if drv == nil {
		return nil
	}
	var prev v.BundlePreview
	pin, obsErr := e.stableBundlePin(ctx, t, s)
	if obsErr == nil {
		var manifests []*unstructured.Unstructured
		manifests, obsErr = e.fetchBundlePin(ctx, b, pin)
		if obsErr == nil {
			prev, obsErr = drv.BundleObserve(ctx, b, *s.Bundle.Stable, manifests)
		}
	}
	// The observation can exhaust its own budget. Never outlive leadership
	// or the caller, but leave time to persist a failed observation.
	ct.Check(parent.Err())
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		obsErr, prev = ctx.Err(), v.BundlePreview{}
	}
	ctx, cancel := context.WithTimeout(parent, 5*time.Second)
	defer cancel()
	// A blocked read can omit the affected object from Diffs. Only a
	// complete and healthy observation may resolve a previous incident.
	code := ""
	switch {
	case obsErr != nil:
		code = "BUNDLE_OBSERVATION_FAILED"
	case !prev.Allowed:
		code = "BUNDLE_BLOCKED"
	}
	for _, f := range prev.Findings {
		if f.Severity == "block" {
			code = cmp.Or(f.Code, "BUNDLE_BLOCKED")
			break
		}
		if f.Code == v.CodeBundleUnhealthy && code == "" {
			code = f.Code
		}
	}
	drifted := slices.ContainsFunc(prev.Diffs, func(d v.BundleResourceDiff) bool {
		return d.Op != v.BundleOpUnchanged
	})
	open := ""
	if drifted || code != "" {
		open = v.Digest([]any{s.Bundle.Generation, s.Bundle.Stable.Version, prev.Diffs, code, prev.Findings})
	}
	defer e.unlockTarget(e.lockTarget(t))
	ct.Check(e.stillLeader(ctx))
	latest, st := ct.Must2(e.target(ctx, t, false))
	if !sameRecord(row, latest) || st.OpenDrift == open {
		return obsErr
	}
	prior := st.Feed.Sequence
	st.OpenDrift = open
	ct.Check(e.emit(ctx, t, &st.Feed, v.DeliveryEvent{
		Type:    "bundle.drift",
		RunID:   s.Bundle.Stable.RunID,
		Version: s.Bundle.Stable.Version,
		Digest:  cmp.Or(open, s.OpenDrift),
		Status:  ct.Pick(open == "", "Resolved", "Drifted"),
		Code:    code,
		Summary: &v.EventSummary{Kind: "manifest_bundle", Action: "patrol", BundleVersion: s.Bundle.Stable.Version, BundleDigest: s.Bundle.Stable.Digest},
	}))
	ct.Must(e.updateTarget(ctx, latest, st, prior))
	return obsErr
}
