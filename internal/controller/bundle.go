package controller

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"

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
	ref := digest
	if !strings.Contains(ref, "@") {
		ref = b.Source.Repository + "@" + digest
	}
	var fetched *registry.Bundle
	var err error
	if e.BundleFetcher != nil {
		fetched, err = e.BundleFetcher(ctx, b.Target, ref)
	} else {
		fetched, err = e.Registry.FetchBundle(ctx, b.Target, ref)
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
	b, digest, berr := e.bundleSpec(ctx, w.Target)
	fail(berr != nil || digest != w.Bundle.BundleSpecDigest, 409, "BUNDLE_STALE", "manifest bundle declaration changed during apply")
	objs := ct.Must(e.fetchBundleObjects(ctx, b, task.Action.BundleDigest))
	task.Bundle = &b
	task.BundleObjects = objs
	if w.Undo != nil {
		task.BundlePrevious = slices.Clone(w.Bundle.Candidate.Resources)
		task.BundlePreviousDigest = w.Bundle.Candidate.Digest
	} else if w.Bundle.Stable != nil {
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
func (e *Engine) checkBundleOwnership(ctx context.Context, b v.ManifestBundle, diffs []v.BundleResourceDiff) error {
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
		if row, found, err := e.getOpt(ctx, store.Bindings, res.BindingName(bindNS)); err != nil {
			return err
		} else if found {
			var bind v.Binding
			var st v.BindingState
			if row.Decode(&bind, &st) != nil || bind.Target != t || bind.Resource != res || st.RetiredUID != "" || (d.UID != "" && st.UID != "" && st.UID != d.UID) {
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

func (e *Engine) findBundlePin(s v.TargetState, version string) (v.Registration, bool) {
	for i := len(s.Catalog) - 1; i >= 0; i-- {
		if s.Catalog[i].Version == version {
			return s.Catalog[i], true
		}
	}
	return v.Registration{}, false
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
		live, _ := e.liveTarget(ctx, t, s.Run)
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
	ct.Check(tMeta(t).err)
	auth, s := e.targetRead(ctx, who, t)
	ent, berr := e.bundleSpecEnt(ctx, t)
	checkNF(berr, 404, "BUNDLE_NOT_FOUND", "no manifest bundle is registered for %s", t)
	b := ent.spec
	bs := v.BundleState{Mode: "active"}
	if s.Bundle != nil {
		bs = *s.Bundle
	}
	fail(bs.Mode != "active", 409, "BUNDLE_INACTIVE", "manifest bundle is "+bs.Mode)

	permAct := ct.Pick(mode == "adopt", "bundleAdopt", ct.Pick(mode == "repair", "bundleRepair", "bundlePlan"))
	zeroWrite := e.isZeroWriteProposer(ctx, auth, who, t, b.Approval)
	if !zeroWrite {
		ct.Must(auth.Check(ctx, who, t, v.Action{Type: permAct}))
	}

	var digest string
	switch mode {
	case "repair":
		fail(bs.Stable == nil, 409, "NO_STABLE_VERSION", "manifest bundle has no applied stable version to repair")
		version, digest = bs.Stable.Version, bs.Stable.Digest
	case "adopt":
		fail(bs.Stable != nil || bs.LastRunID != "", 409, "ADOPTION_CONFLICT", "bundle adoption requires an idle bundle with no apply history")
		if version == "" && len(s.Catalog) > 0 {
			version = s.Catalog[len(s.Catalog)-1].Version
		}
		inv(!workflow.Version(version), "a registered bundleVersion is required")
		pin, ok := e.findBundlePin(s, version)
		fail(!ok, 404, "VERSION_NOT_FOUND", "bundleVersion %s is not registered", version)
		digest = pin.Digest
	default:
		inv(!workflow.Version(version), "a valid bundleVersion is required")
		pin, ok := e.findBundlePin(s, version)
		fail(!ok, 404, "VERSION_NOT_FOUND", "bundleVersion %s is not registered", version)
		digest = pin.Digest
	}

	if prune && b.EffectivePrunePolicy() != v.PrunePolicyManual {
		fail(true, 409, "PRUNE_DISABLED", "prune requires prunePolicy=manual on the ManifestBundle")
	}

	manifests := ct.Must(e.fetchBundleObjects(ctx, b, digest))
	drv := driverAs[bundleDriver](e.Driver, 422, "UNSUPPORTED_EXECUTOR", "executor does not support ManifestBundle operations")
	var prev v.BundlePreview
	switch mode {
	case "adopt":
		prev = ct.Must(drv.BundleAdoptPreview(ctx, b, version, digest, manifests))
	case "repair":
		prev = ct.Must(drv.BundleObserve(ctx, b, *bs.Stable, manifests))
	default:
		var previous []v.BundleManifestDigest
		if bs.Stable != nil {
			previous = bs.Stable.Resources
		}
		prev = ct.Must(drv.BundlePreview(ctx, b, version, digest, manifests, previous, prune || b.EffectivePrunePolicy() == v.PrunePolicyManual))
	}
	prev.Target, prev.Mode, prev.BundleVersion, prev.BundleDigest, prev.SpecDigest = t, mode, version, digest, ent.digest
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
	if oerr := e.checkBundleOwnership(ctx, b, allDiffs); oerr != nil {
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

func (e *Engine) registerBundle(ctx context.Context, reqRow v.Request, s *v.TargetState) (out *v.Run, err error) {
	defer ct.Catch(&err)
	inp := reqRow.Command.Input
	ent, berr := e.bundleSpecEnt(ctx, reqRow.Target)
	checkNF(berr, 404, "BUNDLE_NOT_FOUND", "no manifest bundle is registered for %s", reqRow.Target)
	b := ent.spec
	fail(s.Bundle != nil && s.Bundle.Mode != "active", 409, "BUNDLE_INACTIVE", "registration is disabled while bundle is inactive")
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
	artDigest := v.Digest([]any{"bundle", b.Source.Repository, inp.BundleVersion, rawDigest})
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
	prev, _ := e.buildBundlePlan(ctx, p.Subject, p.Target, p.BundleVersion, false, mode)
	fail(!prev.Allowed, 409, "PREVIEW_STALE", "bundle preview is blocked")
	p.BundleVersion, p.BundleDigest = prev.BundleVersion, prev.BundleDigest
	for _, d := range prev.Diffs {
		p.Changes = append(p.Changes, v.ChangeSummary{
			Resource: d.GVK.String() + "/" + d.Name,
			Effect:   d.Op,
			UID:      d.UID,
		})
	}
	for _, d := range prev.PruneList {
		p.Changes = append(p.Changes, v.ChangeSummary{
			Resource: d.GVK.String() + "/" + d.Name,
			Effect:   v.BundleOpPrune,
			UID:      d.UID,
		})
	}
	return prev.PreviewDigest, ent.spec
}

func (e *Engine) transitionBundle(ctx context.Context, state *v.TargetState, r *v.Run, reqRow v.Request) {
	inp, actor, now := reqRow.Command.Input, reqRow.Subject, e.now()
	ent, berr := e.bundleSpecEnt(ctx, reqRow.Target)
	checkNF(berr, 404, "BUNDLE_NOT_FOUND", "no manifest bundle is registered for %s", reqRow.Target)
	b := ent.spec
	ct.SetIf(&state.Bundle, state.Bundle == nil, &v.BundleState{Mode: "active"})
	fail(state.Bundle.Mode != "active", 409, "BUNDLE_INACTIVE", "manifest bundle is "+state.Bundle.Mode)

	switch reqRow.Command.Kind {
	case "bundleSubmit":
		prev, _ := e.buildBundlePlan(ctx, actor, reqRow.Target, inp.BundleVersion, inp.Prune, "plan")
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
			Resources: bundleResourcesFromDiffs(prev.Diffs),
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
			Resources: bundleResourcesFromDiffs(prev.Diffs),
		}
		r.Bundle = &v.BundleRecord{
			BundleSpecDigest: ent.digest,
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
		fail(state.Bundle.Stable == nil, 409, "NO_STABLE_VERSION", "manifest bundle has no applied version to roll back")
		targetRef := state.Bundle.Previous
		if inp.BundleVersion != "" {
			pin, ok := e.findBundlePin(*state, inp.BundleVersion)
			fail(!ok, 404, "VERSION_NOT_FOUND", "rollback bundleVersion %s is not registered", inp.BundleVersion)
			if inp.BundleDigest != "" {
				raw := inp.BundleDigest
				if tr, ok := strings.CutPrefix(raw, b.Source.Repository+"@"); ok {
					raw = tr
				}
				fail(raw != pin.Digest, 409, "ARTIFACT_CONFLICT", "rollback bundleDigest does not match registered pin")
			}
			targetRef = &v.BundleVersionRef{Version: pin.Version, Digest: pin.Digest}
		}
		fail(targetRef == nil || targetRef.Version == "" || targetRef.Digest == "", 409, "NO_PREVIOUS_VERSION", "no previous promoted bundle version available for rollback")
		approval := (*v.Approval)(nil)
		if b.Approval.Required() > 0 && inp.ApprovalDigest != "" {
			approval = ct.Must(e.consumeApproval(ctx, b.Approval, reqRow, state))
		} else {
			fail(!b.Approval.Open(now), 409, "WINDOW_CLOSED", "outside the configured UTC change window")
		}
		cand := v.BundleVersionRef{
			Version:   targetRef.Version,
			Digest:    targetRef.Digest,
			RunID:     r.ID,
			Resources: slices.Clone(targetRef.Resources),
		}
		if len(cand.Resources) == 0 {
			if manifests, ferr := e.fetchBundleObjects(ctx, b, cand.Digest); ferr == nil {
				cand.Resources = bundleResourcesFromObjects(manifests)
			}
		}
		r.Bundle = &v.BundleRecord{
			BundleSpecDigest: ent.digest,
			Generation:       state.Bundle.Generation,
			Stable:           state.Bundle.Stable,
			Candidate:        cand,
			ApprovalPolicy:   b.Approval,
			Approval:         approval,
			Parent:           state.Bundle.LastRunID,
			Result:           "Restoring",
		}
		state.Bundle.LastRunID, state.Run = r.ID, r
		plan := ct.Must(workflow.BundleRollbackPlan(b, cand.Version, cand.Digest))
		ct.Check(e.setPlan(ctx, r, plan, actor))
	}
}

func (e *Engine) verifyBundlePreviewMatch(ctx context.Context, state *v.TargetState, actor string, t v.Target, version string, prune bool, mode, wantDigest string, humanPrev v.BundlePreview) {
	if humanPrev.Allowed && humanPrev.PreviewDigest == wantDigest {
		return
	}
	if state.Approval != nil && isAIDraftedProposal(state.Approval) && state.Approval.PreviewDigest == wantDigest {
		draftPrev, _ := e.buildBundlePlan(ctx, state.Approval.Subject, t, version, prune, mode)
		if draftPrev.Allowed && draftPrev.PreviewDigest == wantDigest &&
			v.Digest([]any{humanPrev.Target, humanPrev.BundleVersion, humanPrev.BundleDigest, humanPrev.SpecDigest, humanPrev.Diffs, humanPrev.PruneList}) ==
				v.Digest([]any{draftPrev.Target, draftPrev.BundleVersion, draftPrev.BundleDigest, draftPrev.SpecDigest, draftPrev.Diffs, draftPrev.PruneList}) {
			return
		}
	}
	fail(true, 409, "PREVIEW_STALE", "the bundle declaration, cluster state, or permissions changed; request a new preview")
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
		})
	}
	return out
}

func bundleResourcesFromObjects(objs []*unstructured.Unstructured) []v.BundleManifestDigest {
	if len(objs) == 0 {
		return nil
	}
	out := make([]v.BundleManifestDigest, 0, len(objs))
	for _, o := range objs {
		if o == nil {
			continue
		}
		g := o.GroupVersionKind()
		_, dig, _ := registry.CanonicalJSON(o.Object)
		out = append(out, v.BundleManifestDigest{
			GVK:       v.GVK{Group: g.Group, Version: g.Version, Kind: g.Kind},
			Namespace: o.GetNamespace(),
			Name:      o.GetName(),
			Digest:    dig,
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
				if len(sum.Diffs) > 0 {
					br.Candidate.Resources = bundleResourcesFromDiffs(sum.Diffs)
				}
			}
		}
		br.Candidate.AppliedAt = r.EndedAt
		switch br.Result {
		case "Restoring":
			br.Result, br.RestoredAt = "Restored", r.EndedAt
			bs.Previous, bs.Stable = bs.Stable, &br.Candidate
		case "Repairing":
			br.Result, br.AppliedAt = "Repaired", r.EndedAt
			bs.Stable = &br.Candidate
		default:
			br.Result, br.AppliedAt = "Applied", r.EndedAt
			bs.Previous, bs.Stable = bs.Stable, &br.Candidate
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
	if s.Approval != nil && ct.OneOf(s.Approval.Status, "Pending", "Approved") && s.Approval.BundleVersion != "" {
		mark(p.versions, s.Approval.BundleVersion)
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
	manifests, ferr := e.fetchBundleObjects(ctx, b, s.Bundle.Stable.Digest)
	if ferr != nil {
		return ferr
	}
	prev, perr := drv.BundleObserve(ctx, b, *s.Bundle.Stable, manifests)
	if perr != nil {
		return perr
	}
	drifted := slices.ContainsFunc(prev.Diffs, func(d v.BundleResourceDiff) bool {
		return d.Op != v.BundleOpUnchanged
	})
	open := ""
	if drifted {
		open = v.Digest([]any{s.Bundle.Generation, s.Bundle.Stable.Version, prev.Diffs})
	}
	defer e.unlockTarget(e.lockTarget(t))
	ct.Check(e.stillLeader(ctx))
	latest, st := ct.Must2(e.target(ctx, t, false))
	if !sameRecord(row, latest) || st.OpenDrift == open {
		return nil
	}
	prior := st.Feed.Sequence
	st.OpenDrift = open
	ct.Check(e.emit(ctx, t, &st.Feed, v.DeliveryEvent{
		Type:    "bundle.drift",
		RunID:   s.Bundle.Stable.RunID,
		Version: s.Bundle.Stable.Version,
		Digest:  cmp.Or(open, s.OpenDrift),
		Status:  ct.Pick(open == "", "Resolved", "Drifted"),
		Summary: &v.EventSummary{Kind: "manifest_bundle", Action: "patrol", BundleVersion: s.Bundle.Stable.Version, BundleDigest: s.Bundle.Stable.Digest},
	}))
	ct.Must(e.updateTarget(ctx, latest, st, prior))
	return nil
}
