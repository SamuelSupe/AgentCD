//go:build integration

package controller

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/registry"
	"agentcd/internal/store"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

func TestKindBundlePagedDetach(t *testing.T) {
	db, _, target := kindEnvironment(t)
	exerciseBundlePagedDetach(t, db, target)
}

func TestKindBundleGeneratedCreateFields(t *testing.T) {
	_, driver, target := kindEnvironment(t)
	ctx, db := t.Context(), memory()
	driver.DB = db
	const ai, human = "system:serviceaccount:ops:agent", "oidc:bundle-operator"
	const repo = "registry.example.org/shop/startup"
	b := v.ManifestBundle{
		Target: target, Source: v.BundleSource{Repository: repo, TagPattern: "^v[0-9]+$"},
		Scope: v.BundleScope{Namespaces: []string{target.Namespace}, AllowedGVKs: []v.GVK{
			{Group: "batch", Version: "v1", Kind: "Job"}, {Version: "v1", Kind: "Pod"}, {Version: "v1", Kind: "Service"},
		}},
		Approval: v.ApprovalPolicy{Mode: "independent", RequireHuman: true, TTLSeconds: 600},
	}
	// Keep both workloads unscheduled. The API server still generates
	// Job selectors and projects a service account volume into the Pod.
	containers := []any{M{"name": "check", "image": "busybox:1.36", "command": []any{"true"}}}
	objects := []registry.BundleObject{
		bundleObj("batch/v1", "Job", target.Namespace, "check", M{"spec": M{"suspend": true,
			"template": M{"spec": M{"containers": containers, "restartPolicy": "Never"}}}}),
		bundleObj("v1", "Pod", target.Namespace, "probe", M{"spec": M{"containers": containers,
			"schedulingGates": []any{M{"name": "example.org/check"}}}}),
		bundleObj("v1", "Service", target.Namespace, "web", M{"spec": M{"type": "NodePort",
			"ports": []any{M{"port": int64(8080)}}, "selector": M{"app": "web"}}}),
	}
	fixtureRecord(t, db, store.Bundles, bundleName(target), b, nil)
	e := New(db, bundlePolicy(t, db, target, ai, []string{human}), driver)
	e.Clock = func() time.Time { return origin }
	e.Human = v.HumanPolicy{Prefixes: []string{"oidc:"}}
	e.BundleFetcher = func(context.Context, v.Target, string) (*registry.Bundle, error) {
		return &registry.Bundle{Objects: objects}, nil
	}
	if err := e.Recover(ctx); err != nil {
		t.Fatal(err)
	}
	e.Ready.Store(true)
	hctx := humanCtx(ctx, human, "operators")
	if _, err := e.Submit(hctx, human, key(origin, "register"), v.Command{Kind: "bundleRegister",
		Input: v.Input{Target: &target, BundleVersion: "v1", BundleDigest: "sha256:" + strings.Repeat("1", 64)}}); err != nil {
		t.Fatal(err)
	}
	plan, err := e.BundlePlan(ctx, ai, target, "v1")
	if err != nil || !plan.Allowed || len(plan.Diffs) != len(objects) {
		t.Fatalf("create preview: %+v %v", plan, err)
	}
	again, err := e.BundlePlan(ctx, ai, target, "v1")
	if err != nil || again.PreviewDigest != plan.PreviewDigest {
		t.Errorf("unstable preview without changes: %+v then %+v (%v)", plan.Diffs, again.Diffs, err)
	}
	proposal, err := e.Submit(ctx, ai, key(origin, "propose"), v.Command{Kind: "propose", Input: v.Input{
		Target: &target, Mode: "bundle", BundleVersion: "v1", PreviewDigest: plan.PreviewDigest,
		Reason: "review generated fields", EvidenceRefs: []string{"ci/v1"},
	}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = e.Submit(hctx, human, key(origin, "apply"), v.Command{Kind: "bundleSubmit", Input: v.Input{
		Target: &target, BundleVersion: "v1", PreviewDigest: plan.PreviewDigest,
		ApprovalDigest: proposal.Run.Approval.Digest, Reason: "approve startup",
	}}); err != nil {
		t.Fatal(err)
	}
	ticks(t, e, 8)
	_, state, err := e.target(ctx, target, false)
	if err != nil || state.Run.State != v.Completed || state.Bundle.Stable == nil || len(state.Bundle.Stable.Resources) != len(objects) {
		t.Fatalf("approved creation: %+v %v", state.Run, err)
	}
	next, err := e.BundleRepairPlan(ctx, ai, target)
	if err != nil || !next.Allowed || len(next.Diffs) != len(objects) {
		t.Fatalf("repair preview after creation: %+v %v", next, err)
	}
	for _, d := range next.Diffs {
		if d.Op != v.BundleOpUnchanged || d.UID == "" {
			t.Errorf("unexpected change after creation: %+v", d)
		}
	}
}

// Run the actual planner, proposal and worker against a disposable namespace.
// The catalog and control records are local fixtures. All target reads, dry
// runs, field ownership changes and deletions use the Kind API server.
func TestKindBundleReviewedWrites(t *testing.T) {
	_, driver, target := kindEnvironment(t)
	t.Logf("isolated namespace=%s", target.Namespace)
	ctx, db := t.Context(), memory()
	driver.DB = db
	const ai, human = "system:serviceaccount:ops:agent", "oidc:bundle-operator"
	const repo = "registry.example.org/shop/infra"
	b := v.ManifestBundle{
		Target: target, Source: v.BundleSource{Repository: repo, TagPattern: "^v[0-9]+$"},
		Scope: v.BundleScope{Namespaces: []string{target.Namespace}, AllowedGVKs: []v.GVK{
			{Version: "v1", Kind: "ConfigMap"},
			{Group: "autoscaling", Version: "v1", Kind: "HorizontalPodAutoscaler"},
			{Group: "autoscaling", Version: "v2", Kind: "HorizontalPodAutoscaler"},
		}},
		PrunePolicy: v.PrunePolicyManual, WaitReady: true, TimeoutSeconds: 15,
		Approval: v.ApprovalPolicy{Mode: "independent", RequireHuman: true, TTLSeconds: 600},
	}
	fixtureRecord(t, db, store.Bundles, bundleName(target), b, nil)
	e := New(db, bundlePolicy(t, db, target, ai, []string{human}), driver)
	e.Clock = func() time.Time { return origin }
	e.Human = v.HumanPolicy{Prefixes: []string{"oidc:"}}
	catalog := map[string]*registry.Bundle{}
	e.BundleFetcher = func(_ context.Context, _ v.Target, ref string) (*registry.Bundle, error) { return catalog[ref], nil }
	if err := e.Recover(ctx); err != nil {
		t.Fatal(err)
	}
	e.Ready.Store(true)
	hctx := humanCtx(ctx, human, "operators")
	cms := driver.Client.Resource(schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}).Namespace(target.Namespace)
	hpas := driver.Client.Resource(schema.GroupVersionResource{Group: "autoscaling", Version: "v2", Resource: "horizontalpodautoscalers"}).Namespace(target.Namespace)
	hpa := func(version string) registry.BundleObject {
		spec := M{"scaleTargetRef": M{"apiVersion": "apps/v1", "kind": "Deployment", "name": "demo"},
			"minReplicas": int64(1), "maxReplicas": int64(4)}
		if version == "v1" {
			spec["targetCPUUtilizationPercentage"] = int64(60)
		} else {
			spec["metrics"] = []any{M{"type": "Resource", "resource": M{"name": "cpu",
				"target": M{"type": "Utilization", "averageUtilization": int64(60)}}}}
		}
		return bundleObj("autoscaling/"+version, "HorizontalPodAutoscaler", target.Namespace, "demo", M{"spec": spec})
	}
	cm := func(name, flag string) registry.BundleObject {
		return bundleObj("v1", "ConfigMap", target.Namespace, name, M{"data": M{"flag": flag}})
	}
	submit := func(version string, prune bool, objects ...registry.BundleObject) {
		t.Helper()
		digest := "sha256:" + strings.Repeat(version[1:], 64)
		catalog[repo+"@"+digest] = &registry.Bundle{Objects: objects}
		if _, err := e.Submit(hctx, human, key(origin, "register-"+version), v.Command{Kind: "bundleRegister",
			Input: v.Input{Target: &target, BundleVersion: version, BundleDigest: digest}}); err != nil {
			t.Fatal(err)
		}
		preview, err := e.BundlePlan(ctx, ai, target, version)
		if err != nil || !preview.Allowed {
			t.Fatalf("preview %s: %+v %v", version, preview, err)
		}
		if prune && (len(preview.PruneList) != 1 || preview.PruneList[0].Name != "obsolete") {
			t.Fatalf("API version migration included a retained resource: %+v", preview.PruneList)
		}
		proposal, err := e.Submit(ctx, ai, key(origin, "propose-"+version), v.Command{Kind: "propose", Input: v.Input{
			Target: &target, Mode: "bundle", BundleVersion: version, PreviewDigest: preview.PreviewDigest,
			Reason: "review " + version, EvidenceRefs: []string{"ci/" + version},
		}})
		if err != nil {
			t.Fatal(err)
		}
		_, err = e.Submit(hctx, human, key(origin, "apply-"+version), v.Command{Kind: "bundleSubmit", Input: v.Input{
			Target: &target, BundleVersion: version, PreviewDigest: preview.PreviewDigest,
			ApprovalDigest: proposal.Run.Approval.Digest, Prune: prune, Reason: "approve " + version,
		}})
		if err != nil {
			t.Fatal(err)
		}
	}
	finish := func(version, state string) *v.Run {
		t.Helper()
		ticks(t, e, 8)
		_, s, err := e.target(ctx, target, false)
		if err != nil || s.Run == nil || s.Run.State != state || s.Bundle == nil || s.Bundle.Stable == nil || s.Bundle.Stable.Version != version {
			t.Fatalf("expected %s with stable %s: %+v %v", state, version, s.Run, err)
		}
		return s.Run
	}

	submit("v1", false, hpa("v1"), cm("obsolete", "old"))
	finish("v1", v.Completed)
	before, err := hpas.Get(ctx, "demo", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	submit("v2", true, hpa("v2"))
	finish("v2", v.Completed)
	after, err := hpas.Get(ctx, "demo", metav1.GetOptions{})
	if err != nil || before.GetUID() != after.GetUID() || after.GetDeletionTimestamp() != nil {
		t.Fatalf("HPA lost across API versions: %+v %v", after, err)
	}
	if item, err := cms.Get(ctx, "obsolete", metav1.GetOptions{}); !apierrors.IsNotFound(err) && (err != nil || item.GetDeletionTimestamp() == nil) {
		t.Fatalf("approved obsolete ConfigMap not pruned: %+v %v", item, err)
	}
	t.Logf("v1→v2 preserves HPA uid=%s and prunes only obsolete", after.GetUID())

	submit("v3", false, hpa("v2"), cm("late", "wanted"))
	external, err := cms.Create(ctx, cm("late", "external").Object, metav1.CreateOptions{FieldManager: "fixture"})
	if err != nil {
		t.Fatal(err)
	}
	run := finish("v2", v.Paused)
	if len(run.Steps) == 0 || run.Steps[0].Code != "RESOURCE_DRIFT" {
		t.Fatalf("expected a stale create precondition, got %+v", run.Steps)
	}
	late, err := cms.Get(ctx, "late", metav1.GetOptions{})
	if err != nil || late.GetUID() != external.GetUID() || late.GetResourceVersion() != external.GetResourceVersion() {
		t.Fatalf("worker changed unreviewed object: %+v %v", late, err)
	}
	binding := v.Resource{Kind: "ConfigMap", Name: "late"}.BindingName(target.Namespace)
	if _, err := db.Get(ctx, store.Bindings, binding); !errors.Is(err, store.NotFound) {
		t.Fatalf("worker claimed an external ConfigMap: %v", err)
	}
	t.Logf("v3 paused with %s, external ConfigMap uid=%s rv=%s unchanged", run.Steps[0].Code, late.GetUID(), late.GetResourceVersion())
}
