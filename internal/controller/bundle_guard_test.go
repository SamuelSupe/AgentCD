package controller

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/executor"
	"agentcd/internal/registry"
	"agentcd/internal/store"
)

func submittedBundleCreate(t *testing.T) (*Engine, *statefulKubeCluster, v.ManifestBundle) {
	t.Helper()
	ctx, db, cluster := t.Context(), memory(), newStatefulKubeCluster(t)
	target := v.Target{Namespace: "shop", App: "infra"}
	bundle := v.ManifestBundle{
		Target: target, Source: v.BundleSource{Repository: "registry.example.org/shop/infra", TagPattern: "^v[0-9]+$"},
		Scope: v.BundleScope{Namespaces: []string{target.Namespace}, AllowedGVKs: []v.GVK{{Version: "v1", Kind: "ConfigMap"}}},
	}
	fixtureRecord(t, db, store.Bundles, bundleName(target), bundle, nil)
	e := New(db, bundlePolicy(t, db, target, "bot", []string{"operator"}), &executor.Kubernetes{Client: cluster.client, DB: db})
	e.Clock = func() time.Time { return origin }
	e.BundleFetcher = func(context.Context, v.Target, string) (*registry.Bundle, error) {
		return &registry.Bundle{Objects: []registry.BundleObject{
			bundleObj("v1", "ConfigMap", target.Namespace, "settings", M{"data": M{"mode": "wanted"}}),
		}}, nil
	}
	if err := e.Recover(ctx); err != nil {
		t.Fatal(err)
	}
	e.Ready.Store(true)
	_, err := e.Submit(ctx, "operator", key(origin, "reg"), v.Command{Kind: "bundleRegister", Input: v.Input{
		Target: &target, BundleVersion: "v1", BundleDigest: "sha256:" + strings.Repeat("a", 64),
	}})
	if err != nil {
		t.Fatal(err)
	}
	plan, err := e.BundlePlan(ctx, "operator", target, "v1")
	if err != nil || !plan.Allowed || len(plan.Diffs) != 1 || plan.Diffs[0].Op != v.BundleOpCreate {
		t.Fatalf("invalid create preview: %+v %v", plan, err)
	}
	_, err = e.Submit(ctx, "operator", key(origin, "apply"), v.Command{Kind: "bundleSubmit", Input: v.Input{
		Target: &target, BundleVersion: "v1", PreviewDigest: plan.PreviewDigest,
	}})
	if err != nil {
		t.Fatal(err)
	}
	return e, cluster, bundle
}

func TestBundleCreateResumesAfterPOSTBeforeBindingUID(t *testing.T) {
	ctx := t.Context()
	e, cluster, b := submittedBundleCreate(t)
	e = restartAtDispatch(t, e, "bundleApply")
	_, s, err := e.target(ctx, b.Target, false)
	if err != nil {
		t.Fatal(err)
	}
	r := v.Resource{Kind: "ConfigMap", Name: "settings"}
	k := r.BindingName(b.Target.Namespace)
	if _, err = store.Ensure(ctx, e.DB, store.Bindings, k, v.Binding{Target: b.Target, Resource: r}); err != nil {
		t.Fatal(err)
	}
	cluster.putObj("shop", "configmaps", "settings", M{"apiVersion": "v1", "kind": "ConfigMap", "data": M{"mode": "wanted"},
		"metadata": M{"name": "settings", "namespace": "shop", "uid": "initial", "resourceVersion": "2",
			"annotations":   M{"agentcd.io/operation": s.Run.Steps[0].ID},
			"managedFields": []any{M{"manager": b.FieldManager(), "operation": "Update", "apiVersion": "v1", "fieldsType": "FieldsV1", "fieldsV1": M{"f:data": M{"f:mode": M{}}}}}}})
	next := New(e.DB, e.Policy, e.Driver)
	next.Clock, next.BundleFetcher = e.Clock, e.BundleFetcher
	if err = next.Recover(ctx); err != nil {
		t.Fatal(err)
	}
	next.Ready.Store(true)
	ticks(t, next, 5)
	_, got, err := next.target(ctx, b.Target, false)
	if err != nil || got.Run.State != v.Completed || got.Bundle.Stable == nil || got.Bundle.Stable.RunID != s.Run.ID {
		t.Fatalf("create recovery: %v %+v", err, got.Run.Steps)
	}
	row, err := next.DB.Get(ctx, store.Bindings, k)
	if err != nil {
		t.Fatal(err)
	}
	if bs := decStat[v.BindingState](row); !bs.Created || bs.UID != "initial" || len(got.Bundle.Stable.Resources) != 1 || got.Bundle.Stable.Resources[0].UID != bs.UID {
		t.Fatalf("lost original creation: %+v %+v", bs, got.Bundle.Stable)
	}
}

func TestBundleWorkerRefusesObjectCreatedAfterSubmission(t *testing.T) {
	ctx := t.Context()
	e, cluster, b := submittedBundleCreate(t)
	target, db := b.Target, e.DB
	// The reviewed create was admitted. Before the worker's first GET,
	// another controller creates a live resource with the same name.
	cluster.putObj("shop", "configmaps", "settings", M{"apiVersion": "v1", "kind": "ConfigMap",
		"metadata": M{"namespace": "shop", "name": "settings", "uid": "foreign"}, "data": M{"mode": "external"}})
	ticks(t, e, 5)
	_, s, err := e.target(ctx, target, false)
	if err != nil || s.Run == nil || s.Run.State != v.Paused || len(s.Run.Steps) == 0 || s.Run.Steps[0].Code != "RESOURCE_DRIFT" || s.Bundle.Stable != nil {
		t.Fatalf("stale preview didn't pause the run: %+v %v", s.Run, err)
	}
	if cluster.getObj("shop", "configmaps", "settings")["data"].(M)["mode"] != "external" {
		t.Fatal("an unreviewed object was overwritten")
	}
	key := v.Resource{Kind: "ConfigMap", Name: "settings"}.BindingName("shop")
	if _, err := db.Get(ctx, store.Bindings, key); !errors.Is(err, store.NotFound) {
		t.Fatalf("an unreviewed object was claimed: %v", err)
	}
}

func TestBundleAdoptRechecksHealthBeforeClaiming(t *testing.T) {
	ctx, db, cluster := t.Context(), memory(), newStatefulKubeCluster(t)
	target := v.Target{Namespace: "shop", App: "infra"}
	gvk := v.GVK{Version: "v1", Kind: "Pod"}
	b := v.ManifestBundle{
		Target: target, Source: v.BundleSource{Repository: "registry.example.org/shop/infra", TagPattern: "^v[0-9]+$"},
		Scope: v.BundleScope{Namespaces: []string{"shop"}, AllowedGVKs: []v.GVK{gvk}}, WaitReady: true,
		HealthChecks: []v.BundleHealthCheck{{GVK: gvk, Namespace: "shop", Name: "web",
			Conditions: []v.CRCondition{{Path: ".status.conditions[type=Synced].status", Equals: "True"}}}},
	}
	fixtureRecord(t, db, store.Bundles, bundleName(target), b, nil)
	doc := bundleObj("v1", "Pod", "shop", "web", M{"spec": M{"containers": []any{M{"name": "app", "image": "web:v1"}}}})
	e := New(db, bundlePolicy(t, db, target, "bot", []string{"operator"}), &executor.Kubernetes{Client: cluster.client, DB: db})
	e.Clock = func() time.Time { return origin }
	e.BundleFetcher = func(context.Context, v.Target, string) (*registry.Bundle, error) {
		return &registry.Bundle{Objects: []registry.BundleObject{doc}}, nil
	}
	if err := e.Recover(ctx); err != nil {
		t.Fatal(err)
	}
	e.Ready.Store(true)
	if _, err := e.Submit(ctx, "operator", key(origin, "register"), v.Command{Kind: "bundleRegister", Input: v.Input{
		Target: &target, BundleVersion: "v1", BundleDigest: "sha256:" + strings.Repeat("a", 64),
	}}); err != nil {
		t.Fatal(err)
	}
	setHealth := func(ready, synced string) {
		live := doc.Object.DeepCopy().Object
		live["metadata"].(M)["uid"] = "original"
		live["status"] = M{"conditions": []any{M{"type": "Ready", "status": ready}, M{"type": "Synced", "status": synced}}}
		cluster.putObj("shop", "pods", "web", live)
	}
	setHealth("False", "True")
	blocked, err := e.BundleAdoptPlan(ctx, "operator", target, "v1")
	if err != nil || blocked.Allowed || blocked.PreviewDigest != "" || len(blocked.Findings) == 0 || blocked.Findings[0].Code != v.CodeBundleUnhealthy {
		t.Errorf("unready Pod was eligible for adoption: %+v %v", blocked, err)
	}
	setHealth("True", "True")
	preview, err := e.BundleAdoptPlan(ctx, "operator", target, "v1")
	if err != nil || !preview.Allowed || !preview.WaitReady || len(preview.HealthChecks) != 1 {
		t.Errorf("healthy adoption preview: %+v %v", preview, err)
	}
	adopt := v.Command{Kind: "bundleAdopt", Input: v.Input{Target: &target, BundleVersion: "v1", PreviewDigest: preview.PreviewDigest, Reason: "take over web"}}
	setHealth("True", "False")
	_, err = e.Submit(ctx, "operator", key(origin, "unhealthy"), adopt)
	checkError(t, err, v.CodeBundleUnhealthy)
	_, state, err := e.target(ctx, target, false)
	if err != nil || state.Bundle != nil && state.Bundle.Stable != nil {
		t.Fatalf("unhealthy adoption advanced stable: %+v %v", state.Bundle, err)
	}
	binding := v.Resource{Kind: "Pod", Name: "web"}.BindingName("shop")
	if _, err := db.Get(ctx, store.Bindings, binding); !errors.Is(err, store.NotFound) {
		t.Fatalf("unhealthy adoption claimed web: %v", err)
	}
	setHealth("True", "True")
	if _, err = e.Submit(ctx, "operator", key(origin, "healthy"), adopt); err != nil {
		t.Fatal(err)
	}
	_, state, err = e.target(ctx, target, false)
	if err != nil || state.Bundle == nil || state.Bundle.Stable == nil || state.Bundle.Stable.Version != "v1" {
		t.Fatalf("healthy adoption did not establish stable: %+v %v", state.Bundle, err)
	}
}

func TestBundlePatrolDetectsBlockedAndUnhealthyObjects(t *testing.T) {
	ctx, db, cluster := t.Context(), memory(), newStatefulKubeCluster(t)
	target := v.Target{Namespace: "shop", App: "infra"}
	gvk := v.GVK{Group: "policy", Version: "v1", Kind: "PodDisruptionBudget"}
	b := v.ManifestBundle{
		Target: target, Source: v.BundleSource{Repository: "registry.example.org/shop/infra", TagPattern: "^v[0-9]+$"},
		Scope:  v.BundleScope{Namespaces: []string{target.Namespace}, AllowedGVKs: []v.GVK{gvk}},
		Patrol: v.PatrolPolicy{Mode: "notify", IntervalSeconds: 30}, WaitReady: true,
		HealthChecks: []v.BundleHealthCheck{{GVK: gvk, Namespace: "shop", Name: "budget",
			Conditions: []v.CRCondition{{Path: ".status.disruptionsAllowed", Equals: "1"}}}},
	}
	fixtureRecord(t, db, store.Bundles, bundleName(target), b, nil)
	resource := v.Resource{Kind: gvk.Kind, Name: "budget"}
	fixtureRecord(t, db, store.Bindings, resource.BindingName("shop"), v.Binding{Target: target, Resource: resource}, v.BindingState{UID: "original"})
	stable := &v.BundleVersionRef{Version: "v1", Digest: "sha256:" + strings.Repeat("a", 64), RunID: "run-stable",
		Resources: []v.BundleManifestDigest{{GVK: gvk, Namespace: "shop", Name: "budget", UID: "original"}}}
	pin := v.Registration{Version: stable.Version, Digest: stable.Digest, ArtifactDigest: bundlePinDigest(b, stable.Version, stable.Digest)}
	fixtureRecord(t, db, store.Targets, tMeta(target).id, target, v.TargetState{Catalog: []v.Registration{pin}, Bundle: &v.BundleState{Mode: "active", Generation: 1, Stable: stable}})
	e := New(db, bundlePolicy(t, db, target, "bot", []string{"operator"}), &executor.Kubernetes{Client: cluster.client, DB: db})
	e.Clock = func() time.Time { return origin }
	if err := e.Recover(ctx); err != nil {
		t.Fatal(err)
	}
	e.Ready.Store(true)
	doc := bundleObj("policy/v1", gvk.Kind, "shop", "budget", M{"spec": M{"minAvailable": int64(1)}})
	var fetchErr error
	e.BundleFetcher = func(context.Context, v.Target, string) (*registry.Bundle, error) {
		return &registry.Bundle{Objects: []registry.BundleObject{doc}}, fetchErr
	}
	check := func(uid string, allowed int64, count int, code string) {
		t.Helper()
		live := doc.Object.DeepCopy().Object
		live["metadata"].(M)["uid"] = uid
		live["status"] = M{"disruptionsAllowed": allowed}
		cluster.putObj("shop", "poddisruptionbudgets", "budget", live)
		for range 2 {
			if err := e.PatrolBundle(ctx, target); !errors.Is(err, fetchErr) {
				t.Fatalf("patrol failed: %v", err)
			}
		}
		_, state, err := e.target(ctx, target, false)
		if err != nil || len(state.Feed.Tail) != count {
			t.Fatalf("expected %d events, got %+v: %v", count, state.Feed.Tail, err)
		}
		if count != 0 {
			event := state.Feed.Tail[count-1]
			status := "Drifted"
			if code == "" {
				status = "Resolved"
			}
			if event.Type != "bundle.drift" || event.Status != status || event.Code != code || (state.OpenDrift == "") != (code == "") {
				t.Fatalf("wrong event for %s: %+v", code, event)
			}
		}
		if got := cluster.getObj("shop", "poddisruptionbudgets", "budget"); !v.JSONEqual(live, got) {
			t.Fatalf("patrol mutated the object: %+v", got)
		}
	}
	check("original", 1, 0, "")
	check("original", 0, 1, v.CodeBundleUnhealthy)
	check("replacement", 1, 2, "RESOURCE_DRIFT")
	fetchErr = errors.New("registry unavailable")
	check("original", 1, 3, "BUNDLE_OBSERVATION_FAILED")
	_, state, err := e.target(ctx, target, false)
	if err != nil {
		t.Fatal(err)
	}
	gap, _ := e.reconcileGap(ctx, target, &state, v.Subscription{})
	bundle, _ := gap["bundle"].(M)
	if bundle["openDrift"] != state.OpenDrift || !v.JSONEqual(gap["nextActions"], []string{"bundle_inspect", "bundle_repair"}) {
		t.Fatalf("missing bundle reconciliation: %+v", gap)
	}
	for _, who := range []string{"bot", "operator"} {
		work, err := e.Actionable(ctx, who, &target, "", 20, 0)
		if err != nil {
			t.Fatal(err)
		}
		items, ok := work["items"].([]M)
		if !ok {
			t.Fatal("missing actionable items", work)
		}
		if who == "bot" {
			if len(items) != 0 {
				t.Fatal("unauthorized repair suggested", work)
			}
			continue
		}
		if len(items) != 1 {
			t.Fatal("expected one target with a repair preview", work)
		}
		pending, _ := items[0]["pending"].([]v.PendingWork)
		if len(pending) != 1 || pending[0].Tool != "bundle_repair" {
			t.Fatal("missing repair preview", work)
		}
	}
	fetchErr = nil
	check("original", 1, 4, "")
}

func TestBundlePatrolScheduling(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		db := memory()
		tgt := v.Target{Namespace: "shop", App: "settings"}
		b := v.ManifestBundle{Target: tgt, Source: v.BundleSource{Repository: "registry.example.org/shop/settings", TagPattern: "v[0-9]+"},
			Scope:  v.BundleScope{Namespaces: []string{"shop"}, AllowedGVKs: []v.GVK{{Version: "v1", Kind: "ConfigMap"}}},
			Patrol: v.PatrolPolicy{Mode: "notify", IntervalSeconds: 300}}
		fixtureRecord(t, db, store.Bundles, bundleName(tgt), b, nil)
		stable := v.BundleVersionRef{Version: "v1", RunID: "run-stable", Digest: "sha256:" + strings.Repeat("a", 64)}
		pin := v.Registration{Version: stable.Version, Digest: stable.Digest, ArtifactDigest: bundlePinDigest(b, stable.Version, stable.Digest)}
		fixtureRecord(t, db, store.Targets, tgt.ID(), tgt, v.TargetState{Catalog: []v.Registration{pin}, Bundle: &v.BundleState{Mode: "active", Stable: &stable}})
		e := New(db, bundlePolicy(t, db, tgt, "bot", []string{"operator"}), &executor.Kubernetes{DB: db})
		var calls atomic.Int32
		e.BundleFetcher = func(ctx context.Context, _ v.Target, _ string) (*registry.Bundle, error) {
			calls.Add(1)
			<-ctx.Done()
			return nil, ctx.Err()
		}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- e.Start(ctx) }()
		time.Sleep(299 * time.Second)
		synctest.Wait()
		_, s, err := e.target(ctx, tgt, false)
		if n := calls.Load(); err != nil || n != 1 || s.OpenDrift == "" || len(s.Feed.Tail) != 1 || s.Feed.Tail[0].Code != "BUNDLE_OBSERVATION_FAILED" {
			t.Fatalf("before second interval: %v calls=%d events=%+v", err, n, s.Feed.Tail)
		}
		time.Sleep(25 * time.Second)
		synctest.Wait()
		cancel()
		if err = <-done; err != nil {
			t.Fatal(err)
		}
		_, s, err = e.target(t.Context(), tgt, false)
		if n := calls.Load(); err != nil || n != 2 || len(s.Feed.Tail) != 1 {
			t.Fatalf("second timed-out observation should be deduplicated: %v calls=%d events=%+v", err, n, s.Feed.Tail)
		}
	})
}
