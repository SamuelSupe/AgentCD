package controller

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/executor"
	"agentcd/internal/registry"
	"agentcd/internal/store"
)

type rollbackBundleTest struct {
	engine    *Engine
	cluster   *statefulKubeCluster
	spec      v.ManifestBundle
	ai, human string
	submit    func(version, tag string, extras bool) string
	finish    func(version string)
}

func newRollbackBundleTest(t *testing.T) rollbackBundleTest {
	t.Helper()
	ctx, db, cluster := t.Context(), memory(), newStatefulKubeCluster(t)
	tgt := v.Target{Namespace: "platform", App: "infra"}
	ai, human := "system:serviceaccount:ops:ai-platform", "oidc:operator"
	hctx := humanCtx(ctx, human)
	b := v.ManifestBundle{
		Target: tgt, Source: v.BundleSource{Repository: "registry.example.org/platform/infra", TagPattern: "^v[0-9]+$"},
		Scope:       v.BundleScope{Namespaces: []string{"platform", "edge"}, AllowedGVKs: []v.GVK{{Version: "v1", Kind: "ConfigMap"}}},
		Retention:   v.Retention{KeepVersions: 2},
		PrunePolicy: v.PrunePolicyManual, Approval: v.ApprovalPolicy{Mode: "independent", RequireHuman: true, TTLSeconds: 600},
	}
	fixtureRecord(t, db, store.Bundles, bundleName(tgt), b, nil)
	catalog := map[string]*registry.Bundle{}
	e := New(db, bundlePolicy(t, db, tgt, ai, []string{human}), &executor.Kubernetes{Client: cluster.client, DB: db})
	e.Clock = func() time.Time { return origin }
	e.Human = v.HumanPolicy{Prefixes: []string{"oidc:"}}
	e.BundleFetcher = func(_ context.Context, _ v.Target, ref string) (*registry.Bundle, error) { return catalog[ref], nil }
	if err := e.Recover(ctx); err != nil {
		t.Fatal(err)
	}
	e.Ready.Store(true)
	finish := func(version string) {
		t.Helper()
		ticks(t, e, 8)
		_, s, err := e.target(ctx, tgt, false)
		if err != nil || s.Run == nil || s.Run.State != v.Completed || s.Bundle.Stable == nil || s.Bundle.Stable.Version != version {
			t.Fatalf("expected stable %s, got %+v %v", version, s.Run, err)
		}
	}
	submit := func(version, tag string, extras bool) string {
		t.Helper()
		digest := "sha256:" + strings.Repeat(version[1:], 64)
		cm := func(ns, name string) registry.BundleObject {
			return bundleObj("v1", "ConfigMap", ns, name, M{"data": M{"mode": version}})
		}
		objects := []registry.BundleObject{cm("platform", "base")}
		if extras {
			objects = append(objects, cm("platform", "extra"), cm("edge", "extra"))
		}
		catalog[b.Source.Repository+"@"+digest] = &registry.Bundle{Objects: objects}
		_, err := e.Submit(hctx, human, key(origin, "register-"+version), v.Command{Kind: "bundleRegister",
			Input: v.Input{Target: &tgt, BundleVersion: version, BundleDigest: digest}})
		if err != nil {
			t.Fatal(err)
		}
		p, err := e.BundlePlan(ctx, ai, tgt, version)
		if err != nil || !p.Allowed {
			t.Fatal(err, p)
		}
		proposal, err := e.Submit(ctx, ai, key(origin, "propose-"+tag), v.Command{Kind: "propose", Input: v.Input{
			Target: &tgt, Mode: "bundle", BundleVersion: version, PreviewDigest: p.PreviewDigest,
			Reason: "review " + version, EvidenceRefs: []string{"ci/" + version},
		}})
		if err != nil {
			t.Fatal(err)
		}
		prune := len(p.PruneList) > 0
		if extras || prune {
			changes := proposal.Run.Approval.Changes
			for _, ns := range b.Scope.Namespaces {
				if !slices.ContainsFunc(changes, func(c v.ChangeSummary) bool {
					return c.Resource == "v1/ConfigMap/"+ns+"/extra" && (c.Effect == v.BundleOpPrune) == prune
				}) {
					t.Errorf("approval does not identify %s/extra: %+v", ns, changes)
				}
			}
		}
		run, err := e.Submit(hctx, human, key(origin, "submit-"+tag), v.Command{Kind: "bundleSubmit", Input: v.Input{
			Target: &tgt, BundleVersion: version, PreviewDigest: p.PreviewDigest, Prune: prune,
			ApprovalDigest: proposal.Run.Approval.Digest, Reason: "apply " + version,
		}})
		if err != nil {
			t.Fatal(err)
		}
		return run.RunID
	}
	return rollbackBundleTest{e, cluster, b, ai, human, submit, finish}
}

func TestBundlePlansRespectRegisteredRepository(t *testing.T) {
	f := newRollbackBundleTest(t)
	ctx, e, b := t.Context(), f.engine, f.spec
	for _, version := range []string{"v1", "v2", "v3"} {
		f.submit(version, version, false)
		f.finish(version)
	}
	// v1 is archived, v2 is the previous promotion and v3 is stable.
	_, err := e.Submit(humanCtx(ctx, f.human), f.human, key(origin, "register-v4"), v.Command{Kind: "bundleRegister",
		Input: v.Input{Target: &b.Target, BundleVersion: "v4", BundleDigest: "sha256:" + strings.Repeat("4", 64)}})
	if err != nil {
		t.Fatal(err)
	}
	if err := e.Compact(ctx); err != nil {
		t.Fatal(err)
	}
	if _, state, err := e.target(ctx, b.Target, false); err != nil || state.PinHistory.Count != 1 || len(state.Catalog) != 3 || state.Catalog[0].Version != "v2" {
		t.Fatalf("expected v1 archived, got %+v, %v", state.Catalog, err)
	}
	row, err := e.DB.Get(ctx, store.Bundles, bundleName(b.Target))
	if err != nil {
		t.Fatal(err)
	}
	if err := e.DB.Delete(ctx, store.Bundles, row); err != nil {
		t.Fatal(err)
	}
	oldRepository := b.Source.Repository
	b.Source.Repository += "-mirror"
	fixtureRecord(t, e.DB, store.Bundles, bundleName(b.Target), b, nil)
	fetch := e.BundleFetcher
	e.BundleFetcher = func(ctx context.Context, tgt v.Target, ref string) (*registry.Bundle, error) {
		t.Errorf("fetched a pin from a different repository: %s", ref)
		return fetch(ctx, tgt, strings.Replace(ref, b.Source.Repository, oldRepository, 1))
	}
	t.Run("plan", func(t *testing.T) {
		_, err := e.BundlePlan(ctx, f.ai, b.Target, "v3")
		checkError(t, err, "ARTIFACT_CONFLICT")
	})
	t.Run("repair", func(t *testing.T) {
		_, err := e.BundleRepairPlan(ctx, f.ai, b.Target)
		checkError(t, err, "ARTIFACT_CONFLICT")
	})
	for _, version := range []string{"v1", "v2"} {
		t.Run("rollback-"+version, func(t *testing.T) {
			_, err := e.BundleRollbackPlan(ctx, f.ai, b.Target, version)
			checkError(t, err, "ARTIFACT_CONFLICT")
		})
	}
	if err := e.PatrolBundle(ctx, b.Target); err == nil {
		t.Fatal("a repository mismatch cleared patrol")
	}
	_, state, err := e.target(ctx, b.Target, false)
	if err != nil || state.OpenDrift == "" || len(state.Feed.Tail) == 0 || state.Feed.Tail[len(state.Feed.Tail)-1].Code != "BUNDLE_OBSERVATION_FAILED" {
		t.Fatalf("missing observation failure after repository change: drift=%q err=%v", state.OpenDrift, err)
	}
}

func TestBundleRollbackKeepsCreationProofAfterPartialApply(t *testing.T) {
	f := newRollbackBundleTest(t)
	ctx, e, tgt := t.Context(), f.engine, f.spec.Target
	f.submit("v1", "v1", false)
	f.finish("v1")
	run := f.submit("v2", "first", true)
	// The edge creation commits before the worker finds an unreviewed
	// object with the same name in the second namespace.
	f.cluster.putObj("platform", "configmaps", "extra", M{"apiVersion": "v1", "kind": "ConfigMap",
		"metadata": M{"name": "extra", "namespace": "platform", "uid": "late"}})
	ticks(t, e, 5)
	_, state, err := e.target(ctx, tgt, false)
	if err != nil || state.Run.State != v.Paused || state.Run.Steps[0].Code != "RESOURCE_DRIFT" {
		t.Fatalf("expected partial apply: %+v %v", state.Run, err)
	}
	uid := f.cluster.getObj("edge", "configmaps", "extra")["metadata"].(M)["uid"]
	_, err = e.Submit(humanCtx(ctx, f.human), f.human, key(origin, "cancel"), v.Command{Kind: "control", Input: v.Input{
		RunID: run, BaseRevision: state.Run.Revision, Epoch: state.Run.Control.Epoch, Control: "cancel", Reason: "new preview",
	}})
	if err != nil {
		t.Fatal(err)
	}
	ticks(t, e, 5)
	f.cluster.mu.Lock()
	delete(f.cluster.objs["platform"]["configmaps"], "extra")
	f.cluster.mu.Unlock()
	f.submit("v2", "retry", true)
	f.finish("v2")
	_, state, err = e.target(ctx, tgt, false)
	if err != nil || state.Run.Bundle.Summary.Created != 1 {
		t.Fatalf("retry must count only the platform creation: %+v %v", state.Run.Bundle.Summary, err)
	}
	plan, err := e.BundleRollbackPlan(ctx, f.ai, tgt, "v1")
	if err != nil || !plan.Allowed || len(plan.PruneList) != 2 || !slices.ContainsFunc(plan.PruneList, func(d v.BundleResourceDiff) bool {
		return d.Namespace == "edge" && d.Name == "extra" && d.UID == uid
	}) {
		t.Fatalf("lost creation proof from the cancelled run: %+v %v", plan, err)
	}
}

type interruptedBundlePrune struct {
	*executor.Kubernetes
	interrupted bool
}

func (d *interruptedBundlePrune) Execute(ctx context.Context, task *executor.Task, recovering bool) {
	d.Kubernetes.Execute(ctx, task, recovering)
	if !recovering && task.Action.Type == "bundleApply" && task.Op.State == v.Succeeded {
		d.interrupted = true
		task.Op.State = v.Started // Crash after DELETE and binding retirement, before the result checkpoint.
	}
}

func TestBundlePruneSummaryAfterRestart(t *testing.T) {
	f := newRollbackBundleTest(t)
	ctx, e, tgt := t.Context(), f.engine, f.spec.Target
	f.submit("v1", "v1", true)
	f.finish("v1")
	key := v.Resource{Kind: "ConfigMap", Name: "extra"}.BindingName("platform")
	before, err := e.DB.Get(ctx, store.Bindings, key)
	if err != nil {
		t.Fatal(err)
	}
	f.submit("v2", "v2", false)
	driver := &interruptedBundlePrune{Kubernetes: e.Driver.(*executor.Kubernetes)}
	e.Driver = driver
	for i := 0; i < 8 && !driver.interrupted; i++ {
		ticks(t, e, 1)
	}
	if !driver.interrupted || f.cluster.getObj("edge", "configmaps", "extra") != nil || f.cluster.getObj("platform", "configmaps", "extra") != nil {
		t.Fatal("did not interrupt a committed prune")
	}
	// The first binding was retired. For the last delete, simulate a
	// crash between the Kubernetes acknowledgement and retirement.
	after, err := e.DB.Get(ctx, store.Bindings, key)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.DB.Update(ctx, store.Bindings, after, decStat[v.BindingState](before)); err != nil {
		t.Fatal(err)
	}
	next := New(e.DB, e.Policy, driver.Kubernetes)
	next.Clock, next.Human, next.BundleFetcher = e.Clock, e.Human, e.BundleFetcher
	if err := next.Recover(ctx); err != nil {
		t.Fatal(err)
	}
	next.Ready.Store(true)
	ticks(t, next, 8)
	_, state, err := next.target(ctx, tgt, false)
	if err != nil || state.Run.State != v.Completed || state.Bundle.Stable.Version != "v2" {
		t.Fatalf("recovery failed: %+v %v", state.Run, err)
	}
	summary := state.Run.Bundle.Summary
	if summary == nil || summary.Pruned != 2 || len(summary.Diffs) != 3 {
		t.Fatalf("lost committed prune results: %+v", summary)
	}
	for _, ns := range f.spec.Scope.Namespaces {
		if !slices.ContainsFunc(summary.Diffs, func(d v.BundleResourceDiff) bool {
			return d.Op == v.BundleOpPrune && d.Namespace == ns && d.Name == "extra" && d.UID != ""
		}) {
			t.Fatalf("missing %s prune: %+v", ns, summary)
		}
	}
}

func TestBundleRollbackAfterPruneAndCompaction(t *testing.T) {
	f := newRollbackBundleTest(t)
	e, cluster, b, ai, human, finish := f.engine, f.cluster, f.spec, f.ai, f.human, f.finish
	ctx, db, tgt, hctx := t.Context(), e.DB, b.Target, humanCtx(t.Context(), human)
	v1 := f.submit("v1", "v1", true)
	finish("v1")
	v2 := f.submit("v2", "v2", false)
	finish("v2")
	// The cross-namespace replacement predates maintenance. The local
	// replacement appears afterwards, when the old object was already gone.
	replace := func(ns string) {
		cluster.putObj(ns, "configmaps", "extra", M{"apiVersion": "v1", "kind": "ConfigMap",
			"metadata": M{"name": "extra", "namespace": ns, "uid": "foreign-" + ns}, "data": M{"mode": "external"}})
	}
	replace("edge")
	if err := e.Compact(ctx); err != nil {
		t.Fatal(err)
	}
	replace("platform")
	rollback := v.Command{Kind: "bundleRollback", Input: v.Input{Target: &tgt, Reason: "restore v1"}}
	for _, ns := range []string{"edge", "platform"} {
		r := v.Resource{Kind: "ConfigMap", Name: "extra"}
		row, err := db.Get(ctx, store.Bindings, r.BindingName(ns))
		if err != nil || decStat[v.BindingState](row).RetiredUID == "" {
			t.Fatalf("lost %s retirement after maintenance: %v", ns, err)
		}
		if ns == "platform" {
			// An older controller may already have dropped this tombstone.
			if err := db.Delete(ctx, store.Bindings, row); err != nil {
				t.Fatal(err)
			}
		}
		p, err := e.BundleRollbackPlan(ctx, ai, tgt, "v1")
		if err != nil || p.Allowed {
			t.Fatal("rollback allowed a replacement", err, p)
		}
		_, err = e.Submit(hctx, human, key(origin, "foreign-"+ns), rollback)
		checkError(t, err, v.CodeOwnershipConflict)
		if got := cluster.getObj(ns, "configmaps", "extra")["data"].(M)["mode"]; got != "external" {
			t.Fatalf("changed replacement in %s: %v", ns, got)
		}
		cluster.mu.Lock()
		delete(cluster.objs[ns]["configmaps"], "extra")
		cluster.mu.Unlock()
	}
	// v3 legitimately recreates both objects. A retained, non-immediate
	// predecessor can be restored using those new bindings.
	f.submit("v3", "v3", true)
	finish("v3")
	// Move v1 out of the active catalog while the promotion record still exists.
	if _, err := e.Submit(hctx, human, key(origin, "register-v4"), v.Command{Kind: "bundleRegister",
		Input: v.Input{Target: &tgt, BundleVersion: "v4", BundleDigest: "sha256:" + strings.Repeat("4", 64)}}); err != nil {
		t.Fatal(err)
	}
	if _, state, err := e.target(ctx, tgt, false); err != nil || state.PinHistory.Count != 1 || len(state.Catalog) != 3 || state.Catalog[0].Version != "v2" {
		t.Fatalf("expected v1 archived before rollback, got %+v, %v", state.Catalog, err)
	}
	_, err := e.Submit(hctx, human, key(origin, "stale-source"), v.Command{Kind: "operation",
		Input: v.Input{Target: &tgt, Action: &v.Action{Type: "rollback", SourceRunID: v2}}})
	checkError(t, err, "BUNDLE_ROLLBACK_REQUIRED")
	rollback.Input.BundleVersion = "v1"
	if _, err := e.Submit(hctx, human, key(origin, "historical"), rollback); err != nil {
		t.Fatal(err)
	}
	finish("v1")
	if p, err := e.BundleRepairPlan(ctx, ai, tgt); err != nil || !p.Allowed || p.BundleVersion != "v1" {
		t.Fatalf("cannot verify the restored archived pin: %+v, %v", p, err)
	}
	for _, ns := range b.Scope.Namespaces {
		if got := cluster.getObj(ns, "configmaps", "extra")["data"].(M)["mode"]; got != "v1" {
			t.Fatalf("did not restore recreated object in %s: %v", ns, got)
		}
	}
	row, err := db.Get(ctx, store.Runs, v1)
	if err != nil || db.Delete(ctx, store.Runs, row) != nil {
		t.Fatal("could not expire v1 history", err)
	}
	_, err = e.BundleRollbackPlan(ctx, ai, tgt, "v1")
	checkError(t, err, "ROLLBACK_EXPIRED")
	row, err = db.Get(ctx, store.Runs, v2)
	if err != nil {
		t.Fatal(err)
	}
	cyclic := decStat[v.Run](row)
	cyclic.Bundle.Stable = &cyclic.Bundle.Candidate
	if _, err = db.Update(ctx, store.Runs, row, cyclic); err != nil {
		t.Fatal(err)
	}
	_, err = e.BundleRollbackPlan(ctx, ai, tgt, "v1")
	checkError(t, err, "HISTORY_INCOMPLETE")

	// A valid immediate predecessor is independent of older history.
	// Even without a caller-supplied digest, the worker must not write a
	// replacement that appears between admission and dispatch.
	cluster.mu.Lock()
	delete(cluster.objs["edge"]["configmaps"], "extra")
	cluster.mu.Unlock()
	rollback.Input.BundleVersion, rollback.Input.Reason = "", "restore previous"
	if _, err = e.Submit(hctx, human, key(origin, "race"), rollback); err != nil {
		t.Fatal(err)
	}
	replace("edge")
	ticks(t, e, 6)
	_, state, err := e.target(ctx, tgt, false)
	if err != nil || state.Run.State != v.Paused || len(state.Run.Steps) == 0 || state.Run.Steps[0].Code != "RESOURCE_DRIFT" ||
		state.Bundle.Stable.Version != "v1" || cluster.getObj("edge", "configmaps", "extra")["data"].(M)["mode"] != "external" {
		t.Fatalf("ordinary rollback did not preserve the replacement: %v %+v", err, state.Run)
	}
}
