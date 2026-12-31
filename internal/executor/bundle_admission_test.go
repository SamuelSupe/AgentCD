package executor

import (
	"fmt"
	"slices"
	"testing"

	v "agentcd/api/v1alpha1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

func reviewedBundleTask(b v.ManifestBundle, objects []*obj, plan v.BundlePreview) *Task {
	task := &Task{Target: b.Target, Bundle: &b, BundleObjects: objects, BundlePruneList: plan.PruneList,
		Action: v.Action{Type: "bundleApply", BundleVersion: plan.BundleVersion, Prune: len(plan.PruneList) > 0},
		Op:     v.Operation{ID: "apply", State: v.Started, Sent: true}}
	for _, d := range plan.Diffs {
		task.BundleExpected = append(task.BundleExpected, v.BundleManifestDigest{GVK: d.GVK, Namespace: d.Namespace,
			Name: d.Name, UID: d.UID, BeforeDigest: d.BeforeDigest, Digest: d.AfterDigest, DeferredDryRun: d.DeferredDryRun})
	}
	return task
}

func TestBundleAdmissionBeforePrune(t *testing.T) {
	for _, scenario := range []string{"create", "update", "admission policy changed", "controller finalizer"} {
		t.Run(scenario, func(t *testing.T) {
			bm, db := newBundleMockServer(t), newSecPropStore()
			k := &Kubernetes{Client: bm.client, DB: db}
			b := sampleBundleSpec()
			b.WaitReady = scenario != "update"
			desired := mustUnstructured(M{"apiVersion": "v1", "kind": "ConfigMap",
				"metadata": M{"namespace": "shop", "name": "new"}, "data": M{"value": "approved"}})
			if scenario == "update" {
				live := desired.DeepCopy()
				live.SetUID("existing")
				live.SetResourceVersion("2")
				live.Object["data"] = M{"value": "previous"}
				bm.put("configmaps", "shop", "new", live.Object)
			}
			old := mustUnstructured(M{"apiVersion": "v1", "kind": "ConfigMap",
				"metadata": M{"namespace": "shop", "name": "old", "uid": "old-id", "resourceVersion": "1"}})
			bm.put("configmaps", "shop", "old", old.Object)
			db.seedBinding(b.Target, res("ConfigMap", "old"), v.BindingState{UID: uid(old), Created: true})
			previous := []v.BundleManifestDigest{{GVK: v.GVK{Version: "v1", Kind: "ConfigMap"}, Namespace: "shop",
				Name: "old", UID: uid(old), Created: true, Digest: bundleObjectDigest(old)}}
			bm.admit = func(key string, body M, dryRun bool) *apierrors.StatusError {
				if key == "configmaps/shop/new" && (!dryRun || scenario == "admission policy changed" && bm.dryRunCalls != 0) {
					if scenario == "controller finalizer" {
						at[M](body, "metadata")["finalizers"] = []any{"example.org/controller"}
					} else {
						at[M](body, "data")["value"] = "changed"
					}
				}
				return nil
			}
			plan, err := k.BundlePreview(t.Context(), b, "v2", "digest", []*obj{desired}, previous, true)
			if err != nil || !plan.Allowed || len(plan.PruneList) != 1 {
				t.Fatalf("preview: %+v %v", plan, err)
			}
			for _, recovering := range []bool{false, true} {
				task := reviewedBundleTask(b, []*obj{desired}, plan)
				task.BundlePrevious = previous
				k.Execute(t.Context(), task, recovering)
				bm.mu.Lock()
				deletes, writes := len(bm.deleteCalls), bm.writeCalls
				bm.mu.Unlock()
				if writes != 1 {
					t.Fatalf("recovering=%t writes=%d", recovering, writes)
				}
				if scenario == "controller finalizer" {
					if task.Op.State != v.Succeeded || len(task.AppliedBundle) != 1 || deletes != 1 {
						t.Fatalf("controller finalizer stopped delivery: %+v deletes=%d", task.Op, deletes)
					}
				} else if task.Op.Code != "RESOURCE_DRIFT" || task.Op.State != v.Failed || len(task.AppliedBundle) != 0 || deletes != 0 {
					t.Fatalf("recovering=%t result=%+v deletes=%d", recovering, task.Op, deletes)
				}
			}
		})
	}
}

func TestBundleNamespaceBootstrap(t *testing.T) {
	for _, scenario := range []string{"active", "reject after activation", "mutate after activation", "not declared", "other not found", "denied"} {
		t.Run(scenario, func(t *testing.T) {
			bm := newBundleMockServer(t)
			k := &Kubernetes{Client: bm.client, DB: newSecPropStore()}
			b := sampleBundleSpec()
			b.Scope.AllowedGVKs = append(b.Scope.AllowedGVKs, v.GVK{Version: "v1", Kind: "Namespace"})
			objects := []*obj{mustUnstructured(M{"apiVersion": "v1", "kind": "ConfigMap", "metadata": M{"name": "cfg", "namespace": "shop"}, "data": M{"mode": "approved"}})}
			if scenario != "not declared" {
				objects = append(objects, mustUnstructured(M{"apiVersion": "v1", "kind": "Namespace", "metadata": M{"name": "shop"}}))
			}
			bm.beforeRead = func(key string) {
				if ns := bm.objects[key]; key == "namespaces//shop" && ns != nil {
					ns["status"] = M{"phase": "Active"}
				}
			}
			validated := false
			bm.admit = func(key string, body M, dryRun bool) *apierrors.StatusError {
				if key != "configmaps/shop/cfg" {
					return nil
				}
				if ns := bm.objects["namespaces//shop"]; ns == nil {
					switch scenario {
					case "other not found":
						return apierrors.NewNotFound(schema.GroupResource{Resource: "namespaces"}, "other")
					case "denied":
						return apierrors.NewForbidden(schema.GroupResource{Resource: "configmaps"}, "cfg", fmt.Errorf("blocked"))
					}
					return apierrors.NewNotFound(schema.GroupResource{Resource: "namespaces"}, "shop")
				} else if dryRun && at[M](ns, "status")["phase"] == "Active" {
					validated = true
					if scenario == "reject after activation" {
						return apierrors.NewBadRequest("admission rejected")
					}
					if scenario == "mutate after activation" {
						at[M](body, "data")["mode"] = "changed"
					}
				}
				return nil
			}
			plan, err := k.BundlePreview(t.Context(), b, "v1", "digest", objects, nil, false)
			switch scenario {
			case "not declared", "other not found":
				if !apierrors.IsNotFound(err) {
					t.Fatalf("unrelated NotFound was deferred: %+v %v", plan, err)
				}
				return
			case "denied":
				if err != nil || plan.Allowed {
					t.Fatalf("denied dry-run was deferred: %+v %v", plan, err)
				}
				return
			}
			if err != nil || !plan.Allowed || len(plan.Diffs) != 2 || !plan.Diffs[1].DeferredDryRun || len(plan.Findings) != 1 || plan.Findings[0].Code != "DEFERRED_NAMESPACE_DRYRUN" {
				t.Fatalf("preview: %+v %v", plan, err)
			}
			task := reviewedBundleTask(b, objects, plan)
			k.Execute(t.Context(), task, false)
			if scenario == "active" && task.Op.State == v.Succeeded {
				task = reviewedBundleTask(b, objects, plan)
				k.Execute(t.Context(), task, true)
			}
			bm.mu.Lock()
			defer bm.mu.Unlock()
			if !validated {
				t.Fatal("skipped admission after Namespace activation")
			}
			if scenario == "reject after activation" || scenario == "mutate after activation" {
				if task.Op.State != v.Failed || !slices.Equal(bm.applyOrder, []string{"Namespace/shop"}) {
					t.Fatalf("wrote rejected dependent: %+v %v", task.Op, bm.applyOrder)
				}
			} else if task.Op.State != v.Succeeded || !slices.Equal(bm.applyOrder, []string{"Namespace/shop", "ConfigMap/cfg"}) {
				t.Fatalf("bootstrap failed: %+v %v", task.Op, bm.applyOrder)
			}
		})
	}
}

func TestBundleServiceAllocationsStayOutOfPreview(t *testing.T) {
	bm := newBundleMockServer(t)
	k := &Kubernetes{Client: bm.client, DB: newSecPropStore()}
	b := sampleBundleSpec()
	svc := mustUnstructured(M{"apiVersion": "v1", "kind": "Service", "metadata": M{"namespace": "shop", "name": "api"},
		"spec": M{"type": "LoadBalancer", "externalTrafficPolicy": "Local", "ports": []any{
			M{"name": "http", "port": int64(80)}, M{"name": "https", "port": int64(443), "nodePort": int64(31443)}}}})
	var n int64
	bm.admit = func(key string, body M, dryRun bool) *apierrors.StatusError {
		n++
		spec := at[M](body, "spec")
		if bm.objects[key] == nil {
			spec["clusterIP"] = fmt.Sprintf("10.0.0.%d", n)
			spec["clusterIPs"] = []any{spec["clusterIP"]}
		}
		spec["healthCheckNodePort"] = 32000 + n
		spec["ports"].([]any)[0].(M)["nodePort"] = 30000 + n
		return nil
	}
	preview := func() v.BundlePreview {
		plan, err := k.BundlePreview(t.Context(), b, "v1", "digest", []*obj{svc}, nil, false)
		if err != nil || !plan.Allowed {
			t.Fatalf("preview: %+v %v", plan, err)
		}
		return plan
	}
	p := preview()
	if p.PreviewDigest != preview().PreviewDigest {
		t.Fatal("automatically allocated IPs or ports changed the approval")
	}
	sliceAt(svc, "spec", "ports")[1].(M)["nodePort"] = int64(31444)
	if p.PreviewDigest == preview().PreviewDigest {
		t.Fatal("an explicitly requested port was ignored")
	}
	sliceAt(svc, "spec", "ports")[1].(M)["nodePort"] = int64(31443)
	task := reviewedBundleTask(b, []*obj{svc}, p)
	k.Execute(t.Context(), task, false)
	bm.mu.Lock()
	live := mustUnstructured(bm.objects["services/shop/api"])
	bm.mu.Unlock()
	if task.Op.State != v.Succeeded || len(task.AppliedBundle) != 1 || task.AppliedBundle[0].Digest != bundleObjectDigest(live) || textAt(live, "spec", "clusterIP") == "" {
		t.Fatalf("lost applied allocations: %+v inventory=%+v", task.Op, task.AppliedBundle)
	}
	// Returning to a reviewed ClusterIP service can allocate new node ports
	// when a subsequent release changes it back to LoadBalancer.
	prior := live.DeepCopy()
	spec := mapAt(prior, "spec")
	spec["type"] = "ClusterIP"
	delete(spec, "healthCheckNodePort")
	for _, raw := range sliceAt(prior, "spec", "ports") {
		delete(raw.(M), "nodePort")
	}
	bm.put("services", "shop", "api", prior.Object)
	p = preview()
	if p.Diffs[0].Op != v.BundleOpUpdate || p.PreviewDigest != preview().PreviewDigest {
		t.Fatalf("unstable update preview: %+v", p)
	}
	task = reviewedBundleTask(b, []*obj{svc}, p)
	task.Op.ID = "update"
	k.Execute(t.Context(), task, false)
	if task.Op.State != v.Succeeded || task.Op.Result["updated"] != 1 {
		t.Fatalf("type change: %+v", task.Op)
	}
}

func TestBundleFinalizerDrift(t *testing.T) {
	bm, db := newBundleMockServer(t), newSecPropStore()
	k := &Kubernetes{Client: bm.client, DB: db}
	b := sampleBundleSpec()
	desired := mustUnstructured(M{"apiVersion": "v1", "kind": "ConfigMap",
		"metadata": M{"namespace": "shop", "name": "settings", "finalizers": []any{"example.org/cleanup"}}})
	live := desired.DeepCopy()
	live.SetUID("existing")
	live.SetResourceVersion("2")
	live.SetFinalizers(nil)
	bm.put("configmaps", "shop", "settings", live.Object)
	db.seedBinding(b.Target, res("ConfigMap", "settings"), v.BindingState{UID: uid(live), Created: true})
	stable := v.BundleVersionRef{Version: "v1", Digest: "digest", Resources: []v.BundleManifestDigest{
		{GVK: v.GVK{Kind: "ConfigMap", Version: "v1"}, Namespace: "shop", Name: "settings", UID: uid(live), Digest: bundleObjectDigest(desired)}}}
	p, err := k.BundleObserve(t.Context(), b, stable, []*obj{desired})
	if err != nil || !p.Allowed || len(p.Diffs) != 1 || p.Diffs[0].Op != v.BundleOpUpdate || p.Diffs[0].BeforeDigest == p.Diffs[0].AfterDigest {
		t.Fatalf("missing declared finalizer went unnoticed: %+v %v", p, err)
	}
	task := reviewedBundleTask(b, []*obj{desired}, p)
	k.Execute(t.Context(), task, false)
	if task.Op.State != v.Succeeded || task.Op.Result["updated"] != 1 {
		t.Fatalf("finalizer repair: %+v", task.Op)
	}
	// Historical inventories did not include any finalizers. Other fields
	// must still match, and an explicitly recorded finalizer must be kept.
	legacy := p.Diffs[0].BeforeDigest
	live.SetFinalizers([]string{"example.org/controller"})
	if bundleReviewedDigest(live, legacy) != legacy || bundleReviewedDigest(live, p.Diffs[0].AfterDigest) == p.Diffs[0].AfterDigest {
		t.Fatal("incorrect comparison with historical or current inventory")
	}
	live.Object["data"] = M{"key": "changed"}
	if bundleReviewedDigest(live, legacy) == legacy {
		t.Fatal("legacy compatibility ignored unrelated changes")
	}
}
