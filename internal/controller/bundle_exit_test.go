package controller

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/policy"
	"agentcd/internal/store"
)

type interruptedBundleExit struct {
	store.Store
	beforeDelete bool
}

func (db interruptedBundleExit) Delete(ctx context.Context, kind string, rec store.Record) error {
	if db.beforeDelete && kind == store.Bundles {
		return errors.New("restart before declaration deletion")
	}
	if err := db.Store.Delete(ctx, kind, rec); err != nil {
		return err
	}
	if kind == store.Bundles {
		return errors.New("lost response after declaration deletion")
	}
	return nil
}

type exitWorkload struct {
	*appDriver
	removed []string
}

func (d *exitWorkload) BundleExitObject(_ context.Context, _ v.ManifestBundle, item v.EnvironmentResource, remove bool) (string, error) {
	if remove {
		d.removed = append(d.removed, item.UID)
	}
	return v.Digest(item.UID), nil
}

func TestBundleRetirementResumesAfterApprovalExpires(t *testing.T) {
	t.Run("already deleted", func(t *testing.T) { exerciseInterruptedRetirement(t, false) })
	t.Run("declaration blocked", func(t *testing.T) { exerciseInterruptedRetirement(t, true) })
}

func exerciseInterruptedRetirement(t *testing.T, blocked bool) {
	ctx, db, now := t.Context(), memory(), origin
	ai, who := "system:serviceaccount:ops:ai-platform", "oidc:operator"
	hctx := humanCtx(ctx, who)
	cm := v.GVK{Version: "v1", Kind: "ConfigMap"}
	b := v.ManifestBundle{Target: target, Source: v.BundleSource{Repository: "registry.example.org/test/infra", TagPattern: "^v[0-9]+$"}, Scope: v.BundleScope{Namespaces: []string{target.Namespace}, AllowedGVKs: []v.GVK{cm}}, PrunePolicy: v.PrunePolicyManual, Approval: v.ApprovalPolicy{Mode: "independent", RequireHuman: true, TTLSeconds: 600}}
	fixtureRecord(t, db, store.Bundles, bundleName(target), b, nil)
	fixtureRecord(t, db, store.Policies, "retire", v.Policy{Rules: []v.Rule{
		{Subjects: []string{ai}, Namespaces: []string{target.Namespace}, Apps: []string{target.App}, Actions: []string{"read", "propose"}},
		{Subjects: []string{who}, Namespaces: []string{target.Namespace}, Apps: []string{target.App}, Resources: map[string][]string{"ManifestBundle": {target.App}}, Actions: []string{"read", "approve", "bundleUninstall"}},
	}}, nil)
	// A repair recreated one object and failed on a later object. The stable
	// version still records the old UID. Only the bound creation can be removed.
	old := v.BundleManifestDigest{GVK: cm, Namespace: target.Namespace, Name: "recreated", UID: "old", Created: true}
	st := v.BundleState{Mode: "active", Stable: &v.BundleVersionRef{Version: "v1", Resources: []v.BundleManifestDigest{old}}}
	fixtureRecord(t, db, store.Targets, target.ID(), target, v.TargetState{Bundle: &st})
	if blocked {
		seedRetiredBindings(t, db, target, 512)
	}
	for _, name := range []string{"recreated", "adopted", "pruned"} {
		r := v.Resource{Kind: "ConfigMap", Name: name}
		bs := v.BindingState{BundleGVK: cm, BundleNamespace: target.Namespace, UID: "new-" + name, Created: name == "recreated"}
		if name == "pruned" {
			bs.BundleNamespace, bs.RetiredUID, bs.UID = "old-namespace", bs.UID, ""
		}
		fixtureRecord(t, db, store.Bindings, r.BindingName(bs.BundleNamespace), v.Binding{Target: target, Resource: r}, bs)
	}
	driver := &exitWorkload{appDriver: &appDriver{}}
	engine := func(storage store.Store) *Engine {
		e := New(storage, policy.Engine{DB: db}, driver)
		e.Clock = func() time.Time { return now }
		e.Human = v.HumanPolicy{Prefixes: []string{"oidc:"}}
		e.Ready.Store(true)
		return e
	}
	e := engine(interruptedBundleExit{db, blocked})
	in := v.Input{Target: &target, Mode: "preview", EnvironmentAction: "bundleUninstall"}
	p, err := e.EnvironmentPlan(hctx, who, in)
	if err != nil || !blocked && len(p.Resources) != 3 || blocked && (len(p.Resources) != 2 || p.RetiredCount != 513 || p.RetiredHead == "") {
		t.Fatal(err, p)
	}
	pr, err := e.Submit(ctx, ai, key(now, "propose-retirement"), v.Command{Kind: "propose", Input: v.Input{Target: &target, Mode: "bundleUninstall", PreviewDigest: p.PreviewDigest, Reason: "retire", EvidenceRefs: []string{"evidence/1"}}})
	if err != nil {
		t.Fatal(err)
	}
	in.Mode, in.PreviewDigest, in.ApprovalDigest, in.Reason = "apply", p.PreviewDigest, pr.Run.Approval.Digest, "confirmed"
	id := key(now, "retire")
	if _, err = e.Submit(hctx, who, id, v.Command{Kind: "environment", Input: in}); err == nil {
		t.Fatal("expected interruption")
	}
	now = now.Add(20 * time.Minute)
	if blocked {
		row, err := db.Get(ctx, store.Bundles, bundleName(target))
		if err != nil {
			t.Fatal(err)
		}
		row.DeletionBlocked = true
		if _, err = db.Update(ctx, store.Bundles, row, nil); err != nil {
			t.Fatal(err)
		}
		other := b
		other.Target.App = "unrelated"
		fixtureRecord(t, db, store.Bundles, bundleName(other.Target), other, nil)
		bundlePolicy(t, db, other.Target, ai, []string{who})
		for range 2 {
			e = engine(db)
			if err = e.Recover(ctx); err != nil {
				t.Fatalf("retirement blocked recovery: %v", err)
			}
			_, state, err := e.target(ctx, target, false)
			if err != nil || state.Pending == nil || !state.Pending.RetireBundle || len(e.pendingWork(&state)) == 0 {
				t.Fatalf("lost pending retirement: %+v %v", state.Pending, err)
			}
		}
		if _, err = e.Submit(hctx, who, key(now, "unrelated"), v.Command{Kind: "bundleRegister", Input: v.Input{
			Target: &other.Target, BundleVersion: "v1", BundleDigest: "sha256:" + strings.Repeat("e", 64),
		}}); err != nil {
			t.Fatalf("unrelated target blocked: %v", err)
		}
		row, err = db.Get(ctx, store.Bundles, bundleName(target))
		if err != nil || !row.DeletionBlocked {
			t.Fatal("lost protected declaration", err)
		}
		row.DeletionBlocked = false
		if _, err = db.Update(ctx, store.Bundles, row, nil); err != nil {
			t.Fatal(err)
		}
		ticks(t, e, 2)
		_, state, err := e.target(ctx, target, false)
		if err != nil || state.Pending != nil || len(driver.removed) != 1 || len(e.exitBindings(ctx, target)) != 0 {
			t.Fatal("recovery did not finish exactly once", err, state.Pending, driver.removed)
		}
		if _, err = db.Get(ctx, store.Bundles, bundleName(target)); !errors.Is(err, store.NotFound) {
			t.Fatal("retirement not completed", err)
		}
		return
	}
	if _, err = db.Get(ctx, store.Bundles, bundleName(target)); !errors.Is(err, store.NotFound) {
		t.Fatalf("not interrupted after removal: %v %v", err, driver.removed)
	}
	fixtureRecord(t, db, store.Bundles, bundleName(target), b, nil)
	pending, err := db.Get(ctx, store.Requests, v.RequestName(who, id))
	if err != nil {
		t.Fatal(err)
	}
	result, err := engine(db).process(ctx, pending, true)
	if err != nil || result.State != "Applied" || len(driver.removed) != 1 || driver.removed[0] != "new-recreated" {
		t.Fatal(err, result, driver.removed)
	}
	if _, err = db.Get(ctx, store.Bundles, bundleName(target)); err != nil {
		t.Fatal("removed replacement", err)
	}
}

func seedRetiredBindings(t *testing.T, db store.Store, target v.Target, n int) {
	t.Helper()
	for i := range n {
		r := v.Resource{Kind: "ConfigMap", Name: fmt.Sprintf("obsolete-settings-%06d", i)}
		bs := v.BindingState{BundleGVK: v.GVK{Version: "v1", Kind: r.Kind}, BundleNamespace: target.Namespace, RetiredUID: fmt.Sprintf("prior-uid-%d", i)}
		fixtureRecord(t, db, store.Bindings, r.BindingName(target.Namespace), v.Binding{Target: target, Resource: r}, bs)
	}
}

type interruptClaimRelease struct {
	store.Store
	deleted int
}

func (db *interruptClaimRelease) Delete(ctx context.Context, kind string, rec store.Record) error {
	if err := db.Store.Delete(ctx, kind, rec); err != nil {
		return err
	}
	if kind == store.Bindings {
		db.deleted++
		if db.deleted == 75 {
			return errors.New("lost response during paged retirement")
		}
	}
	return nil
}

func TestBundlePagedDetachPreservesReplacementAfterRestart(t *testing.T) {
	exerciseBundlePagedDetach(t, memory(), target)
}

func exerciseBundlePagedDetach(t *testing.T, db store.Store, target v.Target) {
	t.Helper()
	ctx, now := t.Context(), origin
	who := "oidc:operator"
	ctx = humanCtx(ctx, who)
	b := v.ManifestBundle{Target: target, Source: v.BundleSource{Repository: "registry.example.org/test/infra", TagPattern: "^v[0-9]+$"},
		Scope: v.BundleScope{Namespaces: []string{target.Namespace}, AllowedGVKs: []v.GVK{{Version: "v1", Kind: "ConfigMap"}}}}
	fixtureRecord(t, db, store.Bundles, bundleName(target), b, nil)
	seedRetiredBindings(t, db, target, 512)
	fixtureRecord(t, db, store.Policies, "detach", v.Policy{Rules: []v.Rule{{
		Subjects: []string{who}, Namespaces: []string{target.Namespace}, Apps: []string{target.App},
		Actions: []string{"read", "bundleDetach"}, Resources: map[string][]string{"ManifestBundle": {target.App}},
	}}}, nil)
	auth := policy.Engine{DB: db}
	engine := func(storage store.Store) *Engine {
		e := New(storage, auth, &exitWorkload{appDriver: &appDriver{}})
		e.Clock = func() time.Time { return now }
		e.Human = v.HumanPolicy{Prefixes: []string{"oidc:"}}
		e.Ready.Store(true)
		return e
	}
	e := engine(&interruptClaimRelease{Store: db})
	in := v.Input{Target: &target, Mode: "preview", EnvironmentAction: "bundleDetach"}
	p, err := e.EnvironmentPlan(ctx, who, in)
	if err != nil || p.RetiredCount != 512 || len(p.Resources) != 0 || v.Size(p) >= 128<<10 {
		t.Fatal(err, p)
	}
	if pages, err := db.List(ctx, store.Archives); err != nil || len(pages) != 0 {
		t.Fatal("preview wrote archive pages", err)
	}
	rebind := func(name string) store.Record {
		r, err := db.Get(ctx, store.Bindings, name)
		if err != nil || db.Delete(ctx, store.Bindings, r) != nil {
			t.Fatal(err)
		}
		fixtureRecord(t, db, store.Bindings, name, decSpec[v.Binding](r), decStat[v.BindingState](r))
		replacement, err := db.Get(ctx, store.Bindings, name)
		if err != nil || replacement.UID == r.UID {
			t.Fatal(err)
		}
		return replacement
	}
	rows, _ := db.List(ctx, store.Bindings)
	rebind(rows[0].Name)
	in.Mode, in.PreviewDigest, in.Reason = "apply", p.PreviewDigest, "detach"
	_, err = e.Submit(ctx, who, key(now, "stale-detach"), v.Command{Kind: "environment", Input: in})
	checkError(t, err, "PREVIEW_STALE")
	p, err = e.EnvironmentPlan(ctx, who, in)
	if err != nil {
		t.Fatal(err)
	}
	in.PreviewDigest = p.PreviewDigest
	if _, err = e.Submit(ctx, who, key(now, "page-detach"), v.Command{Kind: "environment", Input: in}); err == nil {
		t.Fatal("expected interrupted cleanup")
	}
	rows, _ = db.List(ctx, store.Bindings)
	if len(rows) != 512-75 {
		t.Fatal("unexpected remaining claims", len(rows), err)
	}
	replacement := rebind(rows[0].Name)
	e = engine(db)
	if err = e.Compact(ctx); err != nil {
		t.Fatal(err)
	}
	if err = e.Recover(ctx); err != nil {
		t.Fatal(err)
	}
	rows, _ = db.List(ctx, store.Bindings)
	if len(rows) != 1 || rows[0].UID != replacement.UID {
		t.Fatal("did not preserve only the replacement", len(rows))
	}
	if err = e.Compact(ctx); err != nil {
		t.Fatal(err)
	}
	if pages, err := db.List(ctx, store.Archives); err != nil || len(pages) != 0 {
		t.Fatal("retirement pages still present", err, len(pages))
	}
}

func TestBundleDetachBeforeFirstDeliveryRequiresExplicitGrant(t *testing.T) {
	ctx, db, now, who := t.Context(), memory(), origin, "oidc:operator"
	hctx := humanCtx(ctx, who)
	b := v.ManifestBundle{Target: target, Source: v.BundleSource{Repository: "registry.example.org/test/infra", TagPattern: "^v[0-9]+$"}, Scope: v.BundleScope{Namespaces: []string{target.Namespace}, AllowedGVKs: []v.GVK{{Version: "v1", Kind: "ConfigMap"}}}}
	fixtureRecord(t, db, store.Bundles, bundleName(target), b, nil)
	fixtureRecord(t, db, store.Targets, target.ID(), target, v.TargetState{Catalog: []v.Registration{{Version: "v1"}}})
	rule := v.Rule{Subjects: []string{who}, Namespaces: []string{target.Namespace}, Apps: []string{target.App}, Actions: []string{"*"}, Resources: map[string][]string{"ManifestBundle": {target.App}}}
	fixtureRecord(t, db, store.Policies, "legacy", v.Policy{Rules: []v.Rule{rule}}, nil)
	e := managedEngine(t, db, &now)
	e.Policy = policy.Engine{DB: db}
	in := v.Input{Target: &target, Mode: "preview", EnvironmentAction: "bundleDetach"}
	_, err := e.EnvironmentPlan(hctx, who, in)
	checkError(t, err, "FORBIDDEN")
	rule.Actions = []string{"read", "bundleDetach"}
	fixtureRecord(t, db, store.Policies, "explicit", v.Policy{Rules: []v.Rule{rule}}, nil)
	p, err := e.EnvironmentPlan(hctx, who, in)
	if err != nil {
		t.Fatal(err)
	}
	in.Mode, in.PreviewDigest, in.Reason = "apply", p.PreviewDigest, "release an unused bundle"
	if _, err = e.Submit(hctx, who, key(now, "unused"), v.Command{Kind: "environment", Input: in}); err != nil {
		t.Fatal(err)
	}
	_, state, err := e.target(ctx, target, false)
	if err != nil || len(state.Catalog) != 0 || state.Bundle != nil {
		t.Fatal(err, state)
	}
}
