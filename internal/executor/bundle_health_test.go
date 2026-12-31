package executor

import (
	"context"
	"testing"
	"time"

	v "agentcd/api/v1alpha1"
	"k8s.io/apimachinery/pkg/api/meta"
)

func TestBundleNativeReadinessBeforePrune(t *testing.T) {
	for _, tc := range []struct {
		gvk       v.GVK
		condition string
	}{
		{v.GVK{Version: "v1", Kind: "Pod"}, "Ready"},
		{v.GVK{Group: gatewayGroup, Version: "v1beta1", Kind: "Gateway"}, "Programmed"},
		{v.GVK{Group: gatewayGroup, Version: "v1beta1", Kind: "HTTPRoute"}, "Accepted"},
		{v.GVK{Group: gatewayGroup, Version: "v1alpha2", Kind: "GRPCRoute"}, "Accepted"},
	} {
		t.Run(tc.gvk.Kind, func(t *testing.T) {
			bm, db := newBundleMockServer(t), newSecPropStore()
			cm := v.GVK{Version: "v1", Kind: "ConfigMap"}
			mapper := meta.NewDefaultRESTMapper(nil)
			mapper.Add(schemaFromGVK(tc.gvk), meta.RESTScopeNamespace)
			mapper.Add(schemaFromGVK(cm), meta.RESTScopeNamespace)
			k := &Kubernetes{Client: bm.client, DB: db, Mapper: mapper, PollInterval: time.Millisecond}
			b := sampleBundleSpec()
			b.WaitReady = true
			b.Scope.AllowedGVKs = append(b.Scope.AllowedGVKs, tc.gvk)
			desired := mustUnstructured(M{"apiVersion": schemaFromGVK(tc.gvk).GroupVersion().String(), "kind": tc.gvk.Kind,
				"metadata": M{"namespace": "shop", "name": "next"}})
			if tc.condition == "Accepted" {
				desired.Object["spec"] = M{"parentRefs": []any{M{"name": "edge"}}}
			}
			old := mustUnstructured(M{"apiVersion": "v1", "kind": "ConfigMap",
				"metadata": M{"namespace": "shop", "name": "old", "uid": "old-id", "resourceVersion": "1"}})
			bm.put("configmaps", "shop", "old", old.Object)
			db.seedBinding(b.Target, res("ConfigMap", "old"), v.BindingState{UID: uid(old)})
			prune := []v.BundleResourceDiff{{GVK: cm, Namespace: "shop", Name: "old", UID: uid(old),
				Op: v.BundleOpPrune, BeforeDigest: bundleObjectDigest(old)}}
			pollsBeforePrune := 0
			bm.beforeRead = func(key string) {
				o := bm.objects[key]
				if at[string](at[M](o, "metadata"), "name") != "next" {
					return
				}
				if len(bm.deleteCalls) == 0 {
					pollsBeforePrune++
				}
				at[M](o, "metadata")["generation"] = int64(2)
				cond := M{"type": tc.condition, "status": "True", "observedGeneration": int64(2)}
				if pollsBeforePrune == 1 && len(bm.deleteCalls) == 0 {
					if tc.gvk.Kind == "Pod" {
						cond["observedGeneration"] = int64(1)
					} else {
						cond["status"] = "False"
					}
				}
				if tc.condition == "Accepted" {
					o["status"] = M{"parents": []any{M{"parentRef": M{"name": "edge"}, "conditions": []any{
						cond, M{"type": "ResolvedRefs", "status": "True", "observedGeneration": int64(2)}}}}}
				} else {
					o["status"] = M{"observedGeneration": int64(2), "conditions": []any{cond}}
				}
			}
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			sum, err := k.BundleApply(ctx, b, "v2", "digest", []*obj{desired}, prune, "apply")
			bm.mu.Lock()
			defer bm.mu.Unlock()
			if err != nil || pollsBeforePrune < 2 || sum.Pruned != 1 || sum.Ready != 1 {
				t.Fatalf("polls before prune=%d summary=%+v err=%v", pollsBeforePrune, sum, err)
			}
		})
	}
}

func TestBundleConditionFreshness(t *testing.T) {
	ready := M{"type": "Ready", "status": "True", "observedGeneration": int64(1)}
	synced := M{"type": "Synced", "status": "True", "observedGeneration": int64(1)}
	o := &obj{Object: M{
		"metadata": M{"generation": int64(2)},
		"status":   M{"conditions": []any{ready, synced}},
	}}
	if ok, err := bundleObjectReady(o, nil); err != nil || ok {
		t.Fatalf("Ready condition belongs to a previous generation: %v %v", ok, err)
	}
	ready["observedGeneration"] = int64(2)
	checks := []v.CRCondition{{Path: ".status.conditions[type=Synced].status", Equals: "True"}}
	if ok, err := bundleObjectReady(o, checks); err != nil || ok {
		t.Fatalf("Synced condition belongs to a previous generation: %v %v", ok, err)
	}
	synced["observedGeneration"] = int64(2)
	if ok, err := bundleObjectReady(o, checks); err != nil || !ok {
		t.Fatalf("both conditions are current: %v %v", ok, err)
	}
	if ok, err := bundleObjectReady(o, []v.CRCondition{{Path: ".status.conditions", Equals: "True"}}); ok || err == nil {
		t.Fatalf("a list is not a scalar condition: %v %v", ok, err)
	}
}

func TestBundleFailedJobWithAdditionalCheck(t *testing.T) {
	job := mustUnstructured(M{"apiVersion": "batch/v1", "kind": "Job", "metadata": M{"name": "check", "namespace": "shop"},
		"status": M{"conditions": []any{M{"type": "Failed", "status": "True"}}}})
	checks := []v.CRCondition{{Path: ".status.succeeded", Equals: "1"}}
	if ready, err := bundleObjectReady(job, checks); ready || !isFault(err, "JOB_FAILED") {
		t.Fatalf("custom check hid a terminal Job failure: ready=%v err=%v", ready, err)
	}
}

func TestBundleWaitReady(t *testing.T) {
	gvk := v.GVK{Group: "external-secrets.io", Version: "v1", Kind: "ExternalSecret"}
	for _, tc := range []struct {
		name, code string
	}{
		{"ready", ""},
		{"stale generation", "TIMEOUT"},
		{"wrong condition", "TIMEOUT"},
		{"replaced", "RESOURCE_DRIFT"},
		{"replaced after prune", "RESOURCE_DRIFT"},
		{"replaced after prune without wait", "RESOURCE_DRIFT"},
		{"controller takeover", v.CodeOwnershipConflict},
		{"app takeover after prune", v.CodeOwnershipConflict},
		{"managed field changed", "RESOURCE_DRIFT"},
		{"managed field changed without wait", "RESOURCE_DRIFT"},
		{"operator default", ""},
		{"missing check target", "INVALID_RESOURCE"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bm := newBundleMockServer(t)
			db := newSecPropStore()
			k := &Kubernetes{Client: bm.client, DB: db, PollInterval: time.Millisecond}
			if tc.code == "TIMEOUT" {
				k.PollInterval = time.Hour
			}
			bundle := sampleBundleSpec()
			bundle.WaitReady = tc.name != "replaced after prune without wait" && tc.name != "managed field changed without wait"
			bundle.Scope.AllowedGVKs = append(bundle.Scope.AllowedGVKs, gvk)
			bundle.HealthChecks = []v.BundleHealthCheck{{GVK: gvk, Namespace: "shop", Name: "settings",
				Conditions: []v.CRCondition{{Path: ".status.conditions[type=Ready].status", Equals: "True"}}}}
			if !bundle.WaitReady {
				bundle.HealthChecks = nil
			}
			if tc.name == "missing check target" {
				bundle.HealthChecks[0].Name = "other"
			}
			polls := 0
			bm.beforeRead = func(key string) {
				if o := bm.objects[key]; o != nil && key == "externalsecrets/shop/settings" {
					polls++
					meta := at[M](o, "metadata")
					meta["generation"] = int64(2)
					obs, status := int64(2), "True"
					if tc.name == "stale generation" {
						obs = 1
					}
					if tc.name == "wrong condition" || tc.name == "ready" && polls == 1 {
						status = "False"
					}
					if tc.name == "replaced" || len(bm.deleteCalls) != 0 && (tc.name == "replaced after prune" || tc.name == "replaced after prune without wait") {
						meta["uid"] = "replacement"
					}
					switch tc.name {
					case "controller takeover":
						meta["ownerReferences"] = []any{M{"apiVersion": "example.org/v1", "kind": "Widget", "name": "external", "uid": "other", "controller": true}}
					case "app takeover after prune":
						if len(bm.deleteCalls) != 0 {
							meta["labels"] = M{appLabel: "other"}
						}
					case "managed field changed", "managed field changed without wait":
						o["spec"].(M)["mode"] = "other"
					case "operator default":
						o["spec"].(M)["generated"] = "default"
					}
					o["status"] = M{"observedGeneration": obs, "conditions": []any{M{"type": "Ready", "status": status}}}
				}
			}
			task := &Task{Target: bundle.Target, Bundle: &bundle, Action: v.Action{Type: "bundleApply", BundleVersion: "v2", Prune: true},
				BundleObjects: []*obj{mustUnstructured(M{"apiVersion": "external-secrets.io/v1", "kind": gvk.Kind,
					"metadata": M{"name": "settings", "namespace": "shop"}, "spec": M{"mode": "desired"}})},
				Op: v.Operation{ID: "health", State: v.Started}}
			old := mustUnstructured(M{"apiVersion": "v1", "kind": "ConfigMap", "metadata": M{"name": "old", "namespace": "shop", "uid": "old-id", "resourceVersion": "1"}})
			bm.put("configmaps", "shop", "old", old.Object)
			db.seedBinding(bundle.Target, res("ConfigMap", "old"), v.BindingState{UID: "old-id"})
			task.BundlePruneList = []v.BundleResourceDiff{{GVK: v.GVK{Version: "v1", Kind: "ConfigMap"}, Namespace: "shop",
				Name: "old", UID: "old-id", Op: v.BundleOpPrune, BeforeDigest: bundleObjectDigest(old)}}
			ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
			defer cancel()
			k.Execute(ctx, task, false)
			bm.mu.Lock()
			defer bm.mu.Unlock()
			afterPrune := tc.name == "replaced after prune" || tc.name == "replaced after prune without wait" || tc.name == "app takeover after prune"
			if task.Op.Code != tc.code || tc.code != "" && (task.Op.State != v.Failed || (len(bm.deleteCalls) != 0) != afterPrune) {
				t.Fatalf("result=%+v deletes=%v", task.Op, bm.deleteCalls)
			}
			if tc.code == "TIMEOUT" && task.Op.Result["pending"] != "external-secrets.io/v1/ExternalSecret shop/settings" {
				t.Fatalf("missing pending object: %+v", task.Op)
			}
			if tc.name == "missing check target" && bm.writeCalls != 0 {
				t.Fatal("wrote manifests before validating health targets")
			}
			if tc.name == "operator default" && (task.Op.State != v.Succeeded || len(bm.deleteCalls) != 1 || bm.writeCalls != 1) {
				t.Fatalf("an unmanaged default interrupted or repeated delivery: %+v", task.Op)
			}
			if tc.name == "ready" && (polls != 3 || len(bm.deleteCalls) != 1 || task.Op.State != v.Succeeded || task.Op.Result["ready"] != 1) {
				t.Fatalf("polls=%d result=%+v deletes=%v", polls, task.Op, bm.deleteCalls)
			}
		})
	}
}

func TestBundlePruneNeedsCurrentIdentityAndPreview(t *testing.T) {
	for _, change := range []string{"no binding", "new UID", "new data"} {
		t.Run(change, func(t *testing.T) {
			bm := newBundleMockServer(t)
			db := newSecPropStore()
			k := &Kubernetes{Client: bm.client, DB: db}
			bundle := sampleBundleSpec()
			o := mustUnstructured(M{"apiVersion": "v1", "kind": "ConfigMap", "metadata": M{"namespace": "shop", "name": "extra", "uid": "live"}})
			item := v.BundleResourceDiff{GVK: v.GVK{Version: "v1", Kind: "ConfigMap"}, Namespace: "shop", Name: "extra", UID: "live",
				Op: v.BundleOpPrune, BeforeDigest: bundleObjectDigest(o)}
			if change != "no binding" {
				db.seedBinding(bundle.Target, res("ConfigMap", "extra"), v.BindingState{UID: "live"})
			}
			if change == "new UID" {
				o.SetUID("other")
			}
			if change == "new data" {
				o.Object["data"] = M{"updated": "outside"}
			}
			bm.put("configmaps", "shop", "extra", o.Object)
			if deleted, err := k.deleteBundleObject(t.Context(), bundle, item); err == nil || deleted || len(bm.deleteCalls) > 0 {
				t.Fatalf("pruned a changed resource: %v %v", deleted, err)
			}
		})
	}
}
