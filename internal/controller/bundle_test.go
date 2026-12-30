package controller

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/contract"
	"agentcd/internal/executor"
	"agentcd/internal/policy"
	"agentcd/internal/registry"
	"agentcd/internal/store"
)

// Compile-time assertion that *executor.Kubernetes satisfies controller.bundleDriver.
var _ bundleDriver = (*executor.Kubernetes)(nil)

func bundleObj(apiVersion, kind, ns, name string, extra M) registry.BundleObject {
	raw := M{
		"apiVersion": apiVersion,
		"kind":       kind,
		"metadata": M{
			"name": name,
		},
	}
	if ns != "" {
		raw["metadata"].(M)["namespace"] = ns
	}
	for k, val := range extra {
		raw[k] = val
	}
	u := &unstructured.Unstructured{Object: raw}
	gvk := u.GroupVersionKind()
	_, dig, _ := registry.CanonicalJSON(raw)
	return registry.BundleObject{
		Group:      gvk.Group,
		Version:    gvk.Version,
		Kind:       gvk.Kind,
		APIVersion: apiVersion,
		Namespace:  ns,
		Name:       name,
		Digest:     dig,
		Object:     u,
	}
}

func bundlePolicy(t *testing.T, db store.Store, tgt v.Target, ai string, humans []string) *policy.Engine {
	t.Helper()
	humanActs := append(slices.Clone(allPermActions),
		"deploy", "ready", "service", "endpoints", "config", "observe", "decision",
	)
	pol := v.Policy{
		Rules: []v.Rule{
			{
				Subjects:   []string{ai},
				Namespaces: []string{tgt.Namespace},
				Apps:       []string{tgt.App},
				Actions:    []string{"read", "subscribe", "propose", "assess", "bundlePlan"},
			},
			{
				Subjects:    humans,
				Namespaces:  []string{tgt.Namespace},
				Apps:        []string{tgt.App},
				Actions:     humanActs,
				Images:      []string{"*"},
				MaxReplicas: 20,
				Resources: map[string][]string{
					"Deployment":     {"*"},
					"Service":        {"*"},
					"ConfigMap":      {"*"},
					"ManifestBundle": {"*"},
				},
			},
		},
	}
	fixtureRecord(t, db, store.Policies, "bundle-pol-"+tgt.Namespace+"-"+tgt.App, pol, nil)
	return &policy.Engine{DB: db}
}

func TestManifestBundleFullLifecycleAdoptPlanSubmitRepairRollbackAndPatrol(t *testing.T) {
	t.Run("retain by default", func(t *testing.T) { exerciseBundleLifecycle(t, false) })
	t.Run("approved rollback cleanup", func(t *testing.T) { exerciseBundleLifecycle(t, true) })
}

func exerciseBundleLifecycle(t *testing.T, cleanup bool) {
	ctx, now, db := t.Context(), origin, memory()
	kc := newStatefulKubeCluster(t)
	tgt := v.Target{Namespace: "platform", App: "net-infra"}
	ai := "system:serviceaccount:ops:ai-platform"
	alice := "oidc:alice@corp.io"
	repo := "registry.example.org/platform/net-infra"
	digV1 := "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	digV2 := "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"

	bundle := v.ManifestBundle{
		Target: tgt,
		Labels: map[string]string{"team": "platform", "tier": "infra"},
		Source: v.BundleSource{Repository: repo, TagPattern: `^v[0-9]+\.[0-9]+\.[0-9]+$`},
		Scope: v.BundleScope{
			Namespaces: []string{"platform", "edge"},
			AllowedGVKs: []v.GVK{
				{Group: "", Version: "v1", Kind: "ConfigMap"},
				{Group: "", Version: "v1", Kind: "Service"},
				{Group: "rbac.authorization.k8s.io", Version: "v1", Kind: "ClusterRole"},
			},
		},
		PrunePolicy: v.PrunePolicyManual,
		Patrol:      v.PatrolPolicy{Mode: "notify", IntervalSeconds: 60},
		Approval:    v.ApprovalPolicy{Mode: "independent", RequireHuman: true, TTLSeconds: 600, StartUTC: "00:00", EndUTC: "23:59"},
	}
	fixtureRecord(t, db, store.Bundles, bundleName(tgt), bundle, nil)

	// Pre-seed live objects for zero-downtime adoption (v1.0.0) across two namespaces + 1 cluster-scoped ClusterRole.
	kc.putObj("platform", "configmaps", "base-cfg", M{
		"apiVersion": "v1", "kind": "ConfigMap",
		"metadata": M{"name": "base-cfg", "namespace": "platform", "uid": "uid-base-cfg"},
		"data":     M{"mode": "v1"},
	})
	kc.putObj("edge", "services", "edge-svc", M{
		"apiVersion": "v1", "kind": "Service",
		"metadata": M{"name": "edge-svc", "namespace": "edge", "uid": "uid-edge-svc"},
		"spec":     M{"ports": []any{M{"port": float64(80)}}},
	})
	kc.putObj("_cluster", "clusterroles", "net-reader", M{
		"apiVersion": "rbac.authorization.k8s.io/v1", "kind": "ClusterRole",
		"metadata": M{"name": "net-reader", "uid": "uid-net-reader"},
		"rules":    []any{},
	})

	bundlesByRef := map[string]*registry.Bundle{
		repo + "@" + digV1: {
			Reference: repo + "@" + digV1, Repository: repo, Digest: digV1,
			Objects: []registry.BundleObject{
				bundleObj("v1", "ConfigMap", "platform", "base-cfg", M{"data": M{"mode": "v1"}}),
				bundleObj("v1", "Service", "edge", "edge-svc", M{"spec": M{"ports": []any{M{"port": float64(80)}}}}),
				bundleObj("rbac.authorization.k8s.io/v1", "ClusterRole", "", "net-reader", M{"rules": []any{}}),
			},
		},
		repo + "@" + digV2: {
			Reference: repo + "@" + digV2, Repository: repo, Digest: digV2,
			Objects: []registry.BundleObject{
				bundleObj("v1", "ConfigMap", "platform", "base-cfg", M{"data": M{"mode": "v2"}}),
				bundleObj("v1", "ConfigMap", "platform", "extra-cfg", M{"data": M{"flag": "on"}}),
				bundleObj("v1", "Service", "edge", "edge-svc", M{"spec": M{"ports": []any{M{"port": float64(80)}}}}),
				bundleObj("rbac.authorization.k8s.io/v1", "ClusterRole", "", "net-reader", M{"rules": []any{}}),
			},
		},
	}

	if cleanup {
		// Exceed the compact operation result limit. Rollback still needs
		// all authoritative UIDs, including objects untouched by repair.
		for i := range 18 {
			ref := bundlesByRef[repo+"@"+digV2]
			ref.Objects = append(ref.Objects, bundleObj("v1", "ConfigMap", "platform", fmt.Sprintf("new-%02d", i), M{"data": M{"key": "value"}}))
		}
	}
	pol := bundlePolicy(t, db, tgt, ai, []string{alice})
	drv := &executor.Kubernetes{Client: kc.client, DB: db, PollInterval: 5 * time.Millisecond}
	e := New(db, pol, drv)
	e.Clock = func() time.Time { return now }
	e.Human = v.HumanPolicy{Prefixes: []string{"oidc:"}}
	e.BundleFetcher = func(_ context.Context, _ v.Target, ref string) (*registry.Bundle, error) {
		if b, ok := bundlesByRef[ref]; ok {
			return b, nil
		}
		return nil, v.Err(404, "MANIFEST_UNAVAILABLE", "unknown bundle %s", ref)
	}
	if err := e.Recover(ctx); err != nil {
		t.Fatal(err)
	}
	e.Ready.Store(true)
	hctx := humanCtx(ctx, alice, "platform")

	// 1. bundle_register: reject bad tag, register v1.0.0 & v2.0.0, reject conflicting digest.
	_, err := e.Submit(hctx, alice, key(now, "reg-bad-tag"), v.Command{
		Kind:  "bundleRegister",
		Input: v.Input{Target: &tgt, BundleVersion: "latest", BundleDigest: digV1},
	})
	checkError(t, err, "ARTIFACT_REJECTED")

	if _, err := e.Submit(hctx, alice, key(now, "reg-v1"), v.Command{
		Kind:  "bundleRegister",
		Input: v.Input{Target: &tgt, BundleVersion: "v1.0.0", BundleDigest: digV1},
	}); err != nil {
		t.Fatalf("bundleRegister v1.0.0 failed: %v", err)
	}
	_, err = e.Submit(hctx, alice, key(now, "reg-v1-conflict"), v.Command{
		Kind:  "bundleRegister",
		Input: v.Input{Target: &tgt, BundleVersion: "v1.0.0", BundleDigest: digV2},
	})
	checkError(t, err, "ARTIFACT_CONFLICT")
	if _, err := e.Submit(hctx, alice, key(now, "reg-v2"), v.Command{
		Kind:  "bundleRegister",
		Input: v.Input{Target: &tgt, BundleVersion: "v2.0.0", BundleDigest: repo + "@" + digV2},
	}); err != nil {
		t.Fatalf("bundleRegister v2.0.0 failed: %v", err)
	}

	// Verify bundle.registered event emitted!
	_, st, _ := e.target(ctx, tgt, false)
	if !slices.ContainsFunc(st.Feed.Tail, func(ev v.DeliveryEvent) bool { return ev.Type == "bundle.registered" && ev.Version == "v1.0.0" }) {
		t.Fatalf("expected bundle.registered event, got %+v", st.Feed.Tail)
	}

	// 2. bundle_list & bundle_inspect.
	listed, err := e.Bundles(ctx, ai, "", 10)
	if err != nil || len(listed["items"].([]M)) != 1 {
		t.Fatalf("Bundles failed: %v %+v", err, listed)
	}
	insp, err := e.BundleInspect(ctx, alice, tgt, "all")
	if err != nil || insp["canAdoptPlan"] != true || insp["canPlan"] != true {
		t.Fatalf("BundleInspect failed: %v %+v", err, insp)
	}

	// 3. bundle_adopt (preview -> AI propose -> single-step human adopt).
	adoptPrev, err := e.BundleAdoptPlan(ctx, ai, tgt, "v1.0.0")
	if err != nil || !adoptPrev.Allowed || len(adoptPrev.Diffs) != 3 {
		t.Fatalf("BundleAdoptPlan failed: %v %+v", err, adoptPrev)
	}
	adoptProp, err := e.Submit(ctx, ai, key(now, "b-adopt-prop"), v.Command{
		Kind: "propose", Input: v.Input{Target: &tgt, Mode: "bundleAdopt", BundleVersion: "v1.0.0", PreviewDigest: adoptPrev.PreviewDigest, Reason: "adopt infra", EvidenceRefs: []string{"inv/b1"}},
	})
	if err != nil {
		t.Fatalf("bundleAdopt propose failed: %v", err)
	}
	if _, err := e.Submit(hctx, alice, key(now, "b-adopt-apply"), v.Command{
		Kind: "bundleAdopt", Input: v.Input{Target: &tgt, BundleVersion: "v1.0.0", PreviewDigest: adoptPrev.PreviewDigest, ApprovalDigest: adoptProp.Run.Approval.Digest, Reason: "confirm"},
	}); err != nil {
		t.Fatalf("bundleAdopt failed: %v", err)
	}
	// Registration alone must not turn a new release into a rollback.
	_, err = e.BundleRollbackPlan(ctx, ai, tgt, "v2.0.0")
	checkError(t, err, "NO_PREVIOUS_VERSION")
	_, err = e.Submit(hctx, alice, key(now, "b-never-promoted"), v.Command{
		Kind: "bundleRollback", Input: v.Input{Target: &tgt, BundleVersion: "v2.0.0", Reason: "not a predecessor"},
	})
	checkError(t, err, "NO_PREVIOUS_VERSION")

	// 4. bundle_plan (AI) -> approval_request(mode="bundle") -> single-step human bundle_submit (v2.0.0)!
	planV2, err := e.BundlePlan(ctx, ai, tgt, "v2.0.0")
	if err != nil || !planV2.Allowed || len(planV2.Diffs) != len(bundlesByRef[repo+"@"+digV2].Objects) {
		t.Fatalf("BundlePlan v2.0.0 failed: %v %+v", err, planV2)
	}
	propV2, err := e.Submit(ctx, ai, key(now, "b-v2-prop"), v.Command{
		Kind: "propose", Input: v.Input{Target: &tgt, Mode: "bundle", BundleVersion: "v2.0.0", PreviewDigest: planV2.PreviewDigest, Reason: "roll out net-infra v2", EvidenceRefs: []string{"pr/99"}},
	})
	if err != nil {
		t.Fatalf("bundle propose failed: %v", err)
	}
	applyCmd := v.Command{
		Kind: "bundleSubmit", Input: v.Input{Target: &tgt, BundleVersion: "v2.0.0", PreviewDigest: planV2.PreviewDigest, ApprovalDigest: propV2.Run.Approval.Digest, Reason: "approved"},
	}
	applyID := key(now, "b-v2-submit")
	applyV2, err := e.Submit(hctx, alice, applyID, applyCmd)
	if err != nil {
		t.Fatalf("bundleSubmit v2.0.0 failed: %v", err)
	}
	e = restartAtDispatch(t, e, "bundleApply")
	if kc.getObj("platform", "configmaps", "extra-cfg") != nil {
		t.Fatal("startup probe applied the bundle before worker recovery")
	}
	ticks(t, e, 8)
	replayed, err := e.Submit(hctx, alice, applyID, applyCmd)
	if err != nil || !replayed.Replayed || replayed.RunID != applyV2.RunID {
		t.Fatalf("could not replay completed bundle request: %v %+v", err, replayed)
	}
	submitOp, _ := contract.Lookup("bundle_submit")
	if err := submitOp.ValidateReply(contract.Must(json.Marshal(e.CompactReceipt(replayed))), contract.Args{Input: applyCmd.Input}, applyID); err != nil {
		t.Errorf("client rejected completed bundle receipt: %v", err)
	}
	v2Ctx, err := e.Context(hctx, alice, applyV2.RunID, "full")
	if err != nil {
		t.Fatal(err)
	}
	if out := v2Ctx["outcome"].(v.DeliveryOutcome); out.DeliveryOutcome != "Applied" || out.StableVersion != "v2.0.0" {
		t.Fatalf("expected Applied v2.0.0, got %+v (run=%+v)", out, v2Ctx["run"])
	}
	if slices.ContainsFunc(v2Ctx["actions"].([]invocation), func(a invocation) bool { return a.Tool == "release_rollback" }) {
		t.Fatal("generic rollback advertised for a promoted bundle")
	}
	generic, _ := contract.Lookup("release_rollback")
	head, err := e.Run(hctx, alice, applyV2.RunID)
	if err != nil {
		t.Fatal(err)
	}
	for i, args := range []contract.Args{
		{Input: v.Input{Target: &tgt}, SourceRunID: applyV2.RunID},
		{Input: v.Input{RunID: applyV2.RunID, BaseRevision: head.Run.Revision, Epoch: head.Run.Control.Epoch}},
	} {
		if err := generic.Validate(args); err != nil {
			t.Fatal(err)
		}
		_, err := e.Submit(hctx, alice, key(now, fmt.Sprintf("b-generic-%d", i)), generic.Command(args))
		checkError(t, err, "BUNDLE_ROLLBACK_REQUIRED")
	}
	if liveCM := kc.getObj("platform", "configmaps", "base-cfg"); liveCM["data"].(M)["mode"] != "v2" {
		t.Fatalf("expected live base-cfg updated to v2, got %+v", liveCM)
	}
	if kc.getObj("platform", "configmaps", "extra-cfg") == nil {
		t.Fatal("expected extra-cfg created by bundleSubmit v2.0.0")
	}

	// Verify Compact runs cleanly on ManifestBundle targets and preserves all bindings!
	if err := e.Compact(ctx); err != nil {
		t.Fatalf("Compact failed on ManifestBundle target: %v", err)
	}
	_, st, _ = e.target(ctx, tgt, false)
	if st.Bundle == nil || st.Bundle.Stable == nil || len(st.Bundle.Stable.Resources) != len(bundlesByRef[repo+"@"+digV2].Objects) {
		t.Fatalf("incomplete bundle inventory after apply: %+v", st.Bundle)
	}

	// 5. Inject live drift -> PatrolBundle emits bundle.drift (zero auto-mutation!) -> BundleRepairPlan + bundleRepair fixes it!
	drifted := kc.getObj("platform", "configmaps", "base-cfg")
	drifted["data"].(M)["mode"] = "tampered"
	kc.putObj("platform", "configmaps", "base-cfg", drifted)
	// A missing managed object must be recreated with its new UID registered.
	oldUID := kc.getObj("platform", "configmaps", "extra-cfg")["metadata"].(M)["uid"]
	kc.mu.Lock()
	delete(kc.objs["platform"]["configmaps"], "extra-cfg")
	kc.mu.Unlock()
	if err := e.PatrolBundle(ctx, tgt); err != nil {
		t.Fatalf("PatrolBundle failed: %v", err)
	}
	_, st, _ = e.target(ctx, tgt, false)
	if !slices.ContainsFunc(st.Feed.Tail, func(ev v.DeliveryEvent) bool { return ev.Type == "bundle.drift" && ev.Status == "Drifted" }) {
		t.Fatalf("expected bundle.drift event, got %+v", st.Feed.Tail)
	}
	if kc.getObj("platform", "configmaps", "base-cfg")["data"].(M)["mode"] != "tampered" {
		t.Fatal("PatrolBundle MUST NOT auto-mutate live objects")
	}

	repPrev, err := e.BundleRepairPlan(ctx, ai, tgt)
	if err != nil || !repPrev.Allowed {
		t.Fatalf("BundleRepairPlan failed: %v %+v", err, repPrev)
	}
	repProp, err := e.Submit(ctx, ai, key(now, "b-rep-prop"), v.Command{
		Kind: "propose", Input: v.Input{Target: &tgt, Mode: "bundleRepair", PreviewDigest: repPrev.PreviewDigest, Reason: "repair base-cfg drift", EvidenceRefs: []string{"drift/1"}},
	})
	if err != nil {
		t.Fatalf("bundleRepair propose failed: %v", err)
	}
	repRun, err := e.Submit(hctx, alice, key(now, "b-rep-apply"), v.Command{
		Kind: "bundleRepair", Input: v.Input{Target: &tgt, PreviewDigest: repPrev.PreviewDigest, ApprovalDigest: repProp.Run.Approval.Digest, Reason: "repair drift"},
	})
	if err != nil {
		t.Fatalf("bundleRepair failed: %v", err)
	}
	repairOp, _ := contract.Lookup("bundle_repair")
	if err := repairOp.ValidateReply(contract.Must(json.Marshal(e.CompactReceipt(repRun))), contract.Args{Input: v.Input{Mode: "apply"}}, key(now, "b-rep-apply")); err != nil {
		t.Errorf("client rejected in-progress repair receipt: %v", err)
	}
	ticks(t, e, 8)
	if repDone, _ := e.Context(hctx, alice, repRun.RunID, "full"); repDone["outcome"].(v.DeliveryOutcome).DeliveryOutcome != "Repaired" {
		t.Fatalf("expected Repaired, got %+v", repDone["outcome"])
	}
	if kc.getObj("platform", "configmaps", "base-cfg")["data"].(M)["mode"] != "v2" {
		t.Fatal("expected base-cfg repaired back to v2")
	}
	repaired := kc.getObj("platform", "configmaps", "extra-cfg")
	if repaired == nil || repaired["metadata"].(M)["uid"] == oldUID {
		t.Fatal("expected missing extra-cfg to be restored with a new UID")
	}
	if next, err := e.BundleRepairPlan(ctx, ai, tgt); err != nil || !next.Allowed {
		t.Fatalf("restored object was not rebound: %v %+v", err, next)
	}

	// 6. bundle_rollback restores v1.0.0 via SSA and emits bundle.rolled_back!
	rb := v.Command{Kind: "bundleRollback", Input: v.Input{Target: &tgt, Reason: "revert net-infra to v1.0.0"}}
	if cleanup {
		preview, err := e.BundleRollbackPlan(ctx, ai, tgt, "v1.0.0")
		if err != nil || !preview.Allowed || len(preview.PruneList) != 19 {
			t.Fatalf("rollback preview missing newly created objects: %v %+v", err, preview)
		}
		forward, err := e.BundlePlan(ctx, ai, tgt, "v1.0.0")
		if err != nil || forward.PreviewDigest == preview.PreviewDigest {
			t.Fatalf("forward preview also authorizes cleanup: %v", err)
		}
		prop, err := e.Submit(ctx, ai, key(now, "b-rollback-prop"), v.Command{Kind: "propose", Input: v.Input{
			Target: &tgt, BundleVersion: "v1.0.0", Mode: "bundleRollback", PreviewDigest: preview.PreviewDigest,
			Reason: rb.Input.Reason, EvidenceRefs: []string{"ci/back"},
		}})
		if err != nil {
			t.Fatal(err)
		}
		rb.Input.Prune, rb.Input.BundleVersion = true, "v1.0.0"
		rb.Input.PreviewDigest, rb.Input.ApprovalDigest = preview.PreviewDigest, prop.Run.Approval.Digest
		bad := rb
		bad.Input.PreviewDigest = forward.PreviewDigest
		_, err = e.Submit(hctx, alice, key(now, "b-stale"), bad)
		checkError(t, err, "PREVIEW_STALE")
	}
	rbRun, err := e.Submit(hctx, alice, key(now, "b-rollback"), rb)
	if err != nil {
		t.Fatalf("bundleRollback failed: %v", err)
	}
	ticks(t, e, 8)
	rbCtx, _ := e.Context(hctx, alice, rbRun.RunID, "full")
	if out := rbCtx["outcome"].(v.DeliveryOutcome); out.DeliveryOutcome != "Restored" || out.StableVersion != "v1.0.0" {
		t.Fatalf("expected bundle Restored v1.0.0, got %+v", out)
	}
	if kc.getObj("platform", "configmaps", "base-cfg")["data"].(M)["mode"] != "v1" {
		t.Fatal("expected base-cfg restored to v1")
	}
	if (kc.getObj("platform", "configmaps", "extra-cfg") == nil) != cleanup {
		t.Fatalf("unexpected removal of extra-cfg with cleanup=%t", cleanup)
	}
	_, st, _ = e.target(ctx, tgt, false)
	for _, wantEv := range []string{"bundle.applied", "bundle.repaired", "bundle.rolled_back"} {
		if !slices.ContainsFunc(st.Feed.Tail, func(ev v.DeliveryEvent) bool { return ev.Type == wantEv }) {
			t.Fatalf("missing expected event %s in feed: %+v", wantEv, st.Feed.Tail)
		}
	}
}

func TestManifestBundleOwnershipConflictAndSecurityBans(t *testing.T) {
	ctx, now, db := t.Context(), origin, memory()
	kc := newStatefulKubeCluster(t)
	appTgt := v.Target{Namespace: "prod", App: "orders"}
	bndTgt := v.Target{Namespace: "prod", App: "infra-bundle"}
	ai := "system:serviceaccount:ops:ai-agent"
	alice := "oidc:alice@corp.io"
	repo := "registry.example.org/prod/infra"
	digV1 := "sha256:1111111111111111111111111111111111111111111111111111111111111111"
	digV2 := "sha256:2222222222222222222222222222222222222222222222222222222222222222"
	digSec := "sha256:3333333333333333333333333333333333333333333333333333333333333333"
	digConf := "sha256:4444444444444444444444444444444444444444444444444444444444444444"

	// Pre-bind ConfigMap/shared-cfg to DeliveryApplication prod/orders!
	sharedRes := v.Resource{Kind: "ConfigMap", Name: "shared-cfg"}
	fixtureRecord(t, db, store.Bindings, sharedRes.BindingName("prod"), v.Binding{Target: appTgt, Resource: sharedRes}, v.BindingState{UID: "uid-shared-cfg"})
	kc.putObj("prod", "configmaps", "shared-cfg", M{
		"apiVersion": "v1", "kind": "ConfigMap",
		"metadata": M{"name": "shared-cfg", "namespace": "prod", "uid": "uid-shared-cfg"},
		"data":     M{"owner": "orders"},
	})

	// Bad wildcard ManifestBundle MUST fail validation (422 INVALID_BUNDLE).
	badTgt := v.Target{Namespace: "prod", App: "bad-wildcard"}
	badBundle := v.ManifestBundle{
		Target: badTgt,
		Source: v.BundleSource{Repository: repo, TagPattern: `^v[0-9]+$`},
		Scope: v.BundleScope{
			Namespaces:  []string{"prod"},
			AllowedGVKs: []v.GVK{{Group: "*", Version: "v1", Kind: "ConfigMap"}},
		},
		Approval: v.ApprovalPolicy{Mode: "independent", RequireHuman: true, StartUTC: "00:00", EndUTC: "23:59"},
	}
	fixtureRecord(t, db, store.Bundles, bundleName(badTgt), badBundle, nil)

	goodBundle := v.ManifestBundle{
		Target: bndTgt,
		Source: v.BundleSource{Repository: repo, TagPattern: `^v[0-9]+$`},
		Scope: v.BundleScope{
			Namespaces: []string{"prod"},
			AllowedGVKs: []v.GVK{
				{Group: "", Version: "v1", Kind: "ConfigMap"},
				{Group: "", Version: "v1", Kind: "PersistentVolumeClaim"},
			},
		},
		PrunePolicy: v.PrunePolicyManual,
		Approval:    v.ApprovalPolicy{Mode: "independent", RequireHuman: true, TTLSeconds: 600, StartUTC: "00:00", EndUTC: "23:59"},
	}
	fixtureRecord(t, db, store.Bundles, bundleName(bndTgt), goodBundle, nil)

	bundles := map[string]*registry.Bundle{
		repo + "@" + digConf: {
			Reference: repo + "@" + digConf, Repository: repo, Digest: digConf,
			Objects: []registry.BundleObject{
				bundleObj("v1", "ConfigMap", "prod", "shared-cfg", M{"data": M{"owner": "hijack"}}),
			},
		},
		repo + "@" + digSec: {
			Reference: repo + "@" + digSec, Repository: repo, Digest: digSec,
			Objects: []registry.BundleObject{
				bundleObj("v1", "Secret", "prod", "db-creds", M{"stringData": M{"pass": "nope"}}),
			},
		},
		repo + "@" + digV1: {
			Reference: repo + "@" + digV1, Repository: repo, Digest: digV1,
			Objects: []registry.BundleObject{
				bundleObj("v1", "ConfigMap", "prod", "keep-cfg", M{"data": M{"k": "1"}}),
				bundleObj("v1", "ConfigMap", "prod", "temp-cfg", M{"data": M{"t": "1"}}),
				bundleObj("v1", "PersistentVolumeClaim", "prod", "data-pvc", M{"spec": M{"accessModes": []any{"ReadWriteOnce"}}}),
			},
		},
		repo + "@" + digV2: {
			// Removes BOTH temp-cfg (prunable ConfigMap) AND data-pvc (PROTECTED PVC, MUST NEVER BE DELETED!).
			Reference: repo + "@" + digV2, Repository: repo, Digest: digV2,
			Objects: []registry.BundleObject{
				bundleObj("v1", "ConfigMap", "prod", "keep-cfg", M{"data": M{"k": "2"}}),
			},
		},
	}

	pol := bundlePolicy(t, db, bndTgt, ai, []string{alice})
	drv := &executor.Kubernetes{Client: kc.client, DB: db, PollInterval: 5 * time.Millisecond}
	e := New(db, pol, drv)
	e.Clock = func() time.Time { return now }
	e.Human = v.HumanPolicy{Prefixes: []string{"oidc:"}}
	e.BundleFetcher = func(_ context.Context, _ v.Target, ref string) (*registry.Bundle, error) {
		return bundles[ref], nil
	}
	if err := e.Recover(ctx); err != nil {
		t.Fatal(err)
	}
	e.Ready.Store(true)
	hctx := humanCtx(ctx, alice, "platform")

	// 1. Wildcard GVK rejected by controller decoding.
	_, err := e.bundleSpecEnt(ctx, badTgt)
	if err == nil {
		t.Fatal("expected wildcard allowedGVKs bundle to be rejected")
	}

	// Register pins.
	for ver, dig := range map[string]string{"v1": digV1, "v2": digV2, "v3": digSec, "v4": digConf} {
		if _, err := e.Submit(hctx, alice, key(now, "reg-"+ver), v.Command{
			Kind: "bundleRegister", Input: v.Input{Target: &bndTgt, BundleVersion: ver, BundleDigest: dig},
		}); err != nil {
			t.Fatalf("register %s failed: %v", ver, err)
		}
	}

	// 2. OWNERSHIP_CONFLICT against DeliveryApplication-bound ConfigMap!
	confPrev, err := e.BundlePlan(ctx, ai, bndTgt, "v4")
	if err != nil {
		t.Fatalf("BundlePlan v4 returned transport error instead of blocked preview: %v", err)
	}
	if confPrev.Allowed || !slices.ContainsFunc(confPrev.Findings, func(f v.Finding) bool { return f.Code == v.CodeOwnershipConflict }) {
		t.Fatalf("expected OWNERSHIP_CONFLICT finding, got %+v", confPrev)
	}
	_, err = e.Submit(hctx, alice, key(now, "submit-conflict"), v.Command{
		Kind: "bundleSubmit", Input: v.Input{Target: &bndTgt, BundleVersion: "v4", PreviewDigest: v.Digest("fake")},
	})
	checkError(t, err, v.CodeOwnershipConflict)
	if kc.getObj("prod", "configmaps", "shared-cfg")["data"].(M)["owner"] != "orders" {
		t.Fatal("conflicting ConfigMap was mutated!")
	}

	// 3. Hard ban on v1/Secret -> 403 UNSUPPORTED_RESOURCE and 0 secret HTTP touches!
	_, err = e.BundlePlan(ctx, ai, bndTgt, "v3")
	checkError(t, err, v.CodeUnsupportedResource)
	if kc.secretTouches != 0 {
		t.Fatalf("expected 0 Secret API calls, got %d", kc.secretTouches)
	}

	// 4. Apply v1 (creates keep-cfg, temp-cfg, data-pvc), then test v2 manual prune + PVC protection!
	p1, err := e.BundlePlan(ctx, ai, bndTgt, "v1")
	if err != nil || !p1.Allowed {
		t.Fatalf("BundlePlan v1 failed: %v %+v", err, p1)
	}
	pr1, _ := e.Submit(ctx, ai, key(now, "p1-prop"), v.Command{
		Kind: "propose", Input: v.Input{Target: &bndTgt, Mode: "bundle", BundleVersion: "v1", PreviewDigest: p1.PreviewDigest, Reason: "v1", EvidenceRefs: []string{"ci/1"}},
	})
	if _, err := e.Submit(hctx, alice, key(now, "p1-sub"), v.Command{
		Kind: "bundleSubmit", Input: v.Input{Target: &bndTgt, BundleVersion: "v1", PreviewDigest: p1.PreviewDigest, ApprovalDigest: pr1.Run.Approval.Digest, Reason: "apply v1"},
	}); err != nil {
		t.Fatalf("apply v1 failed: %v", err)
	}
	ticks(t, e, 8)

	// Preview v2: temp-cfg in PruneList, data-pvc protected (NOT in PruneList, warning emitted!).
	p2, err := e.BundlePlan(ctx, ai, bndTgt, "v2")
	if err != nil || !p2.Allowed {
		t.Fatalf("BundlePlan v2 failed: %v %+v", err, p2)
	}
	if len(p2.PruneList) != 1 || p2.PruneList[0].Name != "temp-cfg" {
		t.Fatalf("expected only temp-cfg in PruneList (PVC protected!), got %+v", p2.PruneList)
	}
	if !slices.ContainsFunc(p2.Findings, func(f v.Finding) bool { return f.Code == v.CodeProtectedResource }) {
		t.Fatalf("expected PROTECTED_RESOURCE warning for retained PVC, got %+v", p2.Findings)
	}

	// Propose v2 and verify non-human SA CANNOT submit prune=true!
	pr2, err := e.Submit(ctx, ai, key(now, "p2-prop"), v.Command{
		Kind: "propose", Input: v.Input{Target: &bndTgt, Mode: "bundle", BundleVersion: "v2", PreviewDigest: p2.PreviewDigest, Reason: "v2 with prune", EvidenceRefs: []string{"ci/2"}},
	})
	if err != nil {
		t.Fatalf("propose v2 failed: %v", err)
	}
	_, err = e.Submit(ctx, ai, key(now, "ai-prune"), v.Command{
		Kind: "bundleSubmit", Input: v.Input{Target: &bndTgt, BundleVersion: "v2", PreviewDigest: p2.PreviewDigest, ApprovalDigest: pr2.Run.Approval.Digest, Prune: true},
	})
	if err == nil {
		t.Fatal("expected non-human prune submission to fail")
	}

	// Authorized human submits v2 with prune=true -> deletes ONLY temp-cfg, keeps keep-cfg=2 AND preserves data-pvc!
	if _, err := e.Submit(hctx, alice, key(now, "human-prune"), v.Command{
		Kind: "bundleSubmit", Input: v.Input{Target: &bndTgt, BundleVersion: "v2", PreviewDigest: p2.PreviewDigest, ApprovalDigest: pr2.Run.Approval.Digest, Prune: true, Reason: "approved manual prune"},
	}); err != nil {
		t.Fatalf("human prune submit failed: %v", err)
	}
	ticks(t, e, 8)

	if kc.getObj("prod", "configmaps", "temp-cfg") != nil {
		t.Fatal("expected temp-cfg to be pruned")
	}
	if kc.getObj("prod", "persistentvolumeclaims", "data-pvc") == nil {
		t.Fatal("PROTECTED PersistentVolumeClaim data-pvc WAS DELETED!")
	}
	if slices.Contains(kc.deletedKinds, "PersistentVolumeClaim") {
		t.Fatalf("expected 0 PVC deletions, got %v", kc.deletedKinds)
	}
	if kc.getObj("prod", "configmaps", "keep-cfg")["data"].(M)["k"] != "2" {
		t.Fatal("expected keep-cfg updated to 2")
	}

	// A later release can reintroduce a previously pruned object if the name
	// is still free. A replacement created by someone else must remain blocked.
	recreate, err := e.BundlePlan(ctx, ai, bndTgt, "v1")
	if err != nil || !recreate.Allowed || !slices.ContainsFunc(recreate.Diffs, func(d v.BundleResourceDiff) bool {
		return d.Name == "temp-cfg" && d.Op == v.BundleOpCreate && d.UID == ""
	}) {
		t.Fatalf("expected a create preview for pruned temp-cfg: %v %+v", err, recreate)
	}
	kc.putObj("prod", "configmaps", "temp-cfg", M{
		"apiVersion": "v1", "kind": "ConfigMap",
		"metadata": M{"name": "temp-cfg", "namespace": "prod", "uid": "another-config"},
	})
	replaced, err := e.BundlePlan(ctx, ai, bndTgt, "v1")
	if err != nil || replaced.Allowed || !slices.ContainsFunc(replaced.Findings, func(f v.Finding) bool {
		return f.Code == v.CodeOwnershipConflict
	}) {
		t.Fatalf("expected a conflict for replaced temp-cfg: %v %+v", err, replaced)
	}

	// A declaration at the identical namespace/app must not make shared
	// binding keys look safe for bundle cleanup.
	fixtureRecord(t, db, store.Applications, applicationName(bndTgt), v.Application{Target: bndTgt}, nil)
	_, err = e.BundleRollbackPlan(ctx, ai, bndTgt, "v1")
	checkError(t, err, v.CodeOwnershipConflict)
	_, err = e.Submit(hctx, alice, key(now, "shared-target"), v.Command{
		Kind: "bundleRollback", Input: v.Input{Target: &bndTgt, Reason: "refuse shared target"},
	})
	checkError(t, err, v.CodeOwnershipConflict)
}

func TestRegressionHumanGroupsBundlePruneAndBackgroundReplay(t *testing.T) {
	ctx, now, db := t.Context(), origin, memory()
	kc := newStatefulKubeCluster(t)
	tgt := v.Target{Namespace: "grp", App: "infra"}
	ai := "system:serviceaccount:ops:ai-bot"
	// Username has NO human prefix; human identity comes strictly from -human-groups!
	alice := "alice@corp.io"
	repo := "registry.example.org/grp/infra"
	digV1 := "sha256:1111111111111111111111111111111111111111111111111111111111111111"
	digV2 := "sha256:2222222222222222222222222222222222222222222222222222222222222222"

	bundle := v.ManifestBundle{
		Target: tgt,
		Source: v.BundleSource{Repository: repo, TagPattern: `^v[0-9]+$`},
		Scope: v.BundleScope{
			Namespaces:  []string{"grp"},
			AllowedGVKs: []v.GVK{{Group: "", Version: "v1", Kind: "ConfigMap"}},
		},
		PrunePolicy: v.PrunePolicyManual,
		Approval:    v.ApprovalPolicy{Mode: "independent", RequireHuman: true, TTLSeconds: 600, StartUTC: "00:00", EndUTC: "23:59"},
	}
	fixtureRecord(t, db, store.Bundles, bundleName(tgt), bundle, nil)

	// Also create a bundle with Approval.RequireHuman=false to verify unconditional human enforcement on prune=true.
	noReqTgt := v.Target{Namespace: "grp", App: "no-req-human"}
	noReqBundle := bundle
	noReqBundle.Target = noReqTgt
	noReqBundle.Approval = v.ApprovalPolicy{Mode: "autonomous", RequireHuman: false}
	fixtureRecord(t, db, store.Bundles, bundleName(noReqTgt), noReqBundle, nil)

	bundles := map[string]*registry.Bundle{
		repo + "@" + digV1: {
			Reference: repo + "@" + digV1, Repository: repo, Digest: digV1,
			Objects: []registry.BundleObject{
				bundleObj("v1", "ConfigMap", "grp", "keep-cm", M{"data": M{"v": "1"}}),
				bundleObj("v1", "ConfigMap", "grp", "prune-cm", M{"data": M{"v": "1"}}),
			},
		},
		repo + "@" + digV2: {
			Reference: repo + "@" + digV2, Repository: repo, Digest: digV2,
			Objects: []registry.BundleObject{
				bundleObj("v1", "ConfigMap", "grp", "keep-cm", M{"data": M{"v": "2"}}),
			},
		},
	}

	aiAdmin := "system:serviceaccount:ops:ai-admin"
	pol := bundlePolicy(t, db, tgt, ai, []string{alice, aiAdmin})
	bundlePolicy(t, db, noReqTgt, ai, []string{alice, ai, aiAdmin})
	drv := &executor.Kubernetes{Client: kc.client, DB: db, PollInterval: 5 * time.Millisecond}
	e := New(db, pol, drv)
	e.Clock = func() time.Time { return now }
	// Group-only HumanPolicy (NO Prefixes)!
	e.Human = v.HumanPolicy{Groups: []string{"sre-approvers"}}
	e.BundleFetcher = func(_ context.Context, _ v.Target, ref string) (*registry.Bundle, error) {
		return bundles[ref], nil
	}
	if err := e.Recover(ctx); err != nil {
		t.Fatal(err)
	}
	e.Ready.Store(true)

	// Group-authenticated human HTTP context (no prefix match!).
	grpHumanCtx := v.WithPrincipal(ctx, v.Principal{
		Subject: alice,
		Groups:  []string{"sre-approvers"},
		IsHuman: e.Human.IsHuman(alice, []string{"sre-approvers"}),
	})

	// 1. Unconditional human check on bundleSubmit(prune=true) even when Approval.RequireHuman=false.
	_, err := e.Submit(ctx, ai, key(now, "sa-prune-noreq"), v.Command{
		Kind: "bundleSubmit", Input: v.Input{Target: &noReqTgt, BundleVersion: "v1", PreviewDigest: v.Digest("x"), Prune: true},
	})
	checkError(t, err, v.CodeHumanApprovalRequired)

	// Register v1 & v2.
	for ver, dig := range map[string]string{"v1": digV1, "v2": digV2} {
		if _, err := e.Submit(grpHumanCtx, alice, key(now, "reg-"+ver), v.Command{
			Kind: "bundleRegister", Input: v.Input{Target: &tgt, BundleVersion: ver, BundleDigest: dig},
		}); err != nil {
			t.Fatalf("register %s failed: %v", ver, err)
		}
	}

	// Apply v1.
	p1, err := e.BundlePlan(ctx, ai, tgt, "v1")
	if err != nil || !p1.Allowed {
		t.Fatalf("plan v1 failed: %v %+v", err, p1)
	}
	pr1, _ := e.Submit(ctx, ai, key(now, "pr1"), v.Command{
		Kind: "propose", Input: v.Input{Target: &tgt, Mode: "bundle", BundleVersion: "v1", PreviewDigest: p1.PreviewDigest, Reason: "v1", EvidenceRefs: []string{"ci/1"}},
	})
	if _, err := e.Submit(grpHumanCtx, alice, key(now, "sub1"), v.Command{
		Kind: "bundleSubmit", Input: v.Input{Target: &tgt, BundleVersion: "v1", PreviewDigest: p1.PreviewDigest, ApprovalDigest: pr1.Run.Approval.Digest, Reason: "v1"},
	}); err != nil {
		t.Fatalf("submit v1 failed: %v", err)
	}
	ticks(t, e, 8)

	// 2. Plan & propose v2 (removing prune-cm).
	p2, err := e.BundlePlan(ctx, ai, tgt, "v2")
	if err != nil || !p2.Allowed || len(p2.PruneList) != 1 {
		t.Fatalf("plan v2 failed: %v %+v", err, p2)
	}
	pr2, _ := e.Submit(ctx, ai, key(now, "pr2"), v.Command{
		Kind: "propose", Input: v.Input{Target: &tgt, Mode: "bundle", BundleVersion: "v2", PreviewDigest: p2.PreviewDigest, Reason: "v2 prune", EvidenceRefs: []string{"ci/2"}},
	})

	// 3. Simulate a pending ChangeRequest created at HTTP admission (SubjectIsHuman=true) that is
	// replayed in background process() without HTTP TokenReview Principal (e.g. after leader failover),
	// AND then executed by background worker() without HTTP Principal!
	pruneCmd := v.Command{
		Kind: "bundleSubmit",
		Input: v.Input{
			Target: &tgt, BundleVersion: "v2", PreviewDigest: p2.PreviewDigest,
			ApprovalDigest: pr2.Run.Approval.Digest, Prune: true, Reason: "group-human prune",
		},
	}
	reqID := key(now, "sub2-replay")
	reqName := v.RequestName(alice, reqID)
	pendingReq := v.Request{
		ID: reqID, Subject: alice, SubjectIsHuman: true, Target: tgt,
		RunID: "run-" + reqName[4:], Digest: v.Digest(pruneCmd),
		Command: pruneCmd, Received: now, Expires: now.Add(time.Hour),
	}
	row, err := db.Create(ctx, store.Requests, reqName, pendingReq)
	if err != nil {
		t.Fatalf("create pending request: %v", err)
	}
	// Process on plain background context (no v.Principal!) — MUST succeed using persisted SubjectIsHuman!
	res, err := e.process(context.Background(), row, true)
	if err != nil || res.State != "Applied" {
		t.Fatalf("background process() replay for -human-groups failed: err=%v state=%+v", err, res)
	}
	// Run background worker on plain context (no v.Principal!) — authorizeWork MUST pass for group-human prune!
	for range 8 {
		e.Tick(context.Background())
		e.workers.Wait()
	}
	if kc.getObj("grp", "configmaps", "prune-cm") != nil {
		t.Fatal("expected prune-cm to be deleted by group-authenticated human via background worker")
	}
	if kc.getObj("grp", "configmaps", "keep-cm")["data"].(M)["v"] != "2" {
		t.Fatal("expected keep-cm updated to v2")
	}

	// 4. Forged SubjectIsHuman=true on a ServiceAccount ChangeRequest MUST STILL be rejected in background process()!
	forgedCmd := v.Command{
		Kind: "bundleSubmit",
		Input: v.Input{
			Target: &tgt, BundleVersion: "v2", PreviewDigest: p2.PreviewDigest,
			Prune: true, Reason: "forged sa",
		},
	}
	forgedID := key(now, "forged-sa")
	forgedName := v.RequestName(aiAdmin, forgedID)
	forgedRow, err := db.Create(ctx, store.Requests, forgedName, v.Request{
		ID: forgedID, Subject: aiAdmin, SubjectIsHuman: true, Target: tgt,
		RunID: "run-" + forgedName[4:], Digest: v.Digest(forgedCmd),
		Command: forgedCmd, Received: now, Expires: now.Add(time.Hour),
	})
	if err != nil {
		t.Fatal(err)
	}
	_, err = e.process(context.Background(), forgedRow, true)
	checkError(t, err, v.CodeHumanApprovalRequired)
}

func TestRegressionLargeManifestBundleDiffsOmittedPreservesResourcesAndCompact(t *testing.T) {
	ctx, now, db := t.Context(), origin, memory()
	kc := newStatefulKubeCluster(t)
	tgt := v.Target{Namespace: "large", App: "many-objs"}
	ai := "system:serviceaccount:ops:ai-bot"
	alice := "oidc:alice@corp.io"
	repo := "registry.example.org/large/many-objs"
	digV1 := "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	digV2 := "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"

	bundle := v.ManifestBundle{
		Target: tgt,
		Source: v.BundleSource{Repository: repo, TagPattern: `^v[0-9]+$`},
		Scope: v.BundleScope{
			Namespaces:  []string{"large"},
			AllowedGVKs: []v.GVK{{Group: "", Version: "v1", Kind: "ConfigMap"}},
		},
		PrunePolicy: v.PrunePolicyManual,
		Approval:    v.ApprovalPolicy{Mode: "independent", RequireHuman: true, TTLSeconds: 600, StartUTC: "00:00", EndUTC: "23:59"},
	}
	fixtureRecord(t, db, store.Bundles, bundleName(tgt), bundle, nil)

	objsV1 := make([]registry.BundleObject, 0, 24)
	objsV2 := make([]registry.BundleObject, 0, 22)
	for i := range 24 {
		name := fmt.Sprintf("cfg-%02d", i)
		objsV1 = append(objsV1, bundleObj("v1", "ConfigMap", "large", name, M{"data": M{"idx": fmt.Sprintf("%d", i), "ver": "1"}}))
		if i < 22 {
			objsV2 = append(objsV2, bundleObj("v1", "ConfigMap", "large", name, M{"data": M{"idx": fmt.Sprintf("%d", i), "ver": "2"}}))
		}
	}
	bundles := map[string]*registry.Bundle{
		repo + "@" + digV1: {Reference: repo + "@" + digV1, Repository: repo, Digest: digV1, Objects: objsV1},
		repo + "@" + digV2: {Reference: repo + "@" + digV2, Repository: repo, Digest: digV2, Objects: objsV2},
	}

	pol := bundlePolicy(t, db, tgt, ai, []string{alice})
	drv := &executor.Kubernetes{Client: kc.client, DB: db, PollInterval: 5 * time.Millisecond}
	e := New(db, pol, drv)
	e.Clock = func() time.Time { return now }
	e.Human = v.HumanPolicy{Prefixes: []string{"oidc:"}}
	e.BundleFetcher = func(_ context.Context, _ v.Target, ref string) (*registry.Bundle, error) {
		return bundles[ref], nil
	}
	if err := e.Recover(ctx); err != nil {
		t.Fatal(err)
	}
	e.Ready.Store(true)
	hctx := humanCtx(ctx, alice, "platform")

	for ver, dig := range map[string]string{"v1": digV1, "v2": digV2} {
		if _, err := e.Submit(hctx, alice, key(now, "reg-"+ver), v.Command{
			Kind: "bundleRegister", Input: v.Input{Target: &tgt, BundleVersion: ver, BundleDigest: dig},
		}); err != nil {
			t.Fatalf("register %s: %v", ver, err)
		}
	}

	// Apply 24-object v1 bundle (triggers diffsOmitted because serialized diffs > 4096 bytes!).
	p1, err := e.BundlePlan(ctx, ai, tgt, "v1")
	if err != nil || !p1.Allowed || len(p1.Diffs) != 24 {
		t.Fatalf("plan v1 failed: %v %+v", err, p1)
	}
	pr1, _ := e.Submit(ctx, ai, key(now, "pr1"), v.Command{
		Kind: "propose", Input: v.Input{Target: &tgt, Mode: "bundle", BundleVersion: "v1", PreviewDigest: p1.PreviewDigest, Reason: "v1 24 objs", EvidenceRefs: []string{"ci/1"}},
	})
	sub1, err := e.Submit(hctx, alice, key(now, "sub1"), v.Command{
		Kind: "bundleSubmit", Input: v.Input{Target: &tgt, BundleVersion: "v1", PreviewDigest: p1.PreviewDigest, ApprovalDigest: pr1.Run.Approval.Digest, Reason: "apply 24 objs"},
	})
	if err != nil {
		t.Fatalf("submit v1 failed: %v", err)
	}
	ticks(t, e, 8)

	run1, err := e.Run(hctx, alice, sub1.RunID)
	if err != nil || run1.RunState != v.Completed {
		t.Fatalf("expected Completed v1 run, got %v %s", err, run1.RunState)
	}
	if a := run1.Run.Steps[0]; a.Result["diffsOmitted"] != true {
		t.Fatalf("expected executor to omit diffs for 24-object bundle (>4KiB), got result=%+v", a.Result)
	}

	// Stable.Resources MUST still contain all 24 objects even though executor omitted result.diffs!
	_, st, _ := e.target(ctx, tgt, false)
	if st.Bundle == nil || st.Bundle.Stable == nil || len(st.Bundle.Stable.Resources) != 24 {
		t.Fatalf("expected 24 resources preserved after diffsOmitted, got %+v", st.Bundle)
	}

	// Compact() MUST preserve all 24 bindings (not retire any)!
	if err := e.Compact(ctx); err != nil {
		t.Fatalf("Compact failed on 24-object bundle: %v", err)
	}
	bindings, err := db.List(ctx, store.Bindings)
	if err != nil || len(bindings) != 24 {
		t.Fatalf("expected all 24 ResourceBindings retained after Compact, got %d (err=%v)", len(bindings), err)
	}

	// Preview v2 (22 objects): MUST detect cfg-22 and cfg-23 in PruneList!
	p2, err := e.BundlePlan(ctx, ai, tgt, "v2")
	if err != nil || !p2.Allowed || len(p2.PruneList) != 2 {
		t.Fatalf("expected 2 objects in v2 PruneList, got err=%v pruneList=%+v", err, p2.PruneList)
	}
	pr2, _ := e.Submit(ctx, ai, key(now, "pr2"), v.Command{
		Kind: "propose", Input: v.Input{Target: &tgt, Mode: "bundle", BundleVersion: "v2", PreviewDigest: p2.PreviewDigest, Reason: "v2 prune 2", EvidenceRefs: []string{"ci/2"}},
	})
	if _, err := e.Submit(hctx, alice, key(now, "sub2"), v.Command{
		Kind: "bundleSubmit", Input: v.Input{Target: &tgt, BundleVersion: "v2", PreviewDigest: p2.PreviewDigest, ApprovalDigest: pr2.Run.Approval.Digest, Prune: true, Reason: "prune 2"},
	}); err != nil {
		t.Fatalf("submit v2 prune failed: %v", err)
	}
	ticks(t, e, 8)
	if kc.getObj("large", "configmaps", "cfg-22") != nil || kc.getObj("large", "configmaps", "cfg-23") != nil {
		t.Fatal("expected cfg-22 and cfg-23 pruned in v2")
	}
	_, st, _ = e.target(ctx, tgt, false)
	if len(st.Bundle.Stable.Resources) != 22 {
		t.Fatalf("expected 22 stable resources after v2, got %d", len(st.Bundle.Stable.Resources))
	}
}
