package executor

import (
	"sync/atomic"
	"testing"

	v "agentcd/api/v1alpha1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestBundleDeploymentRollbackChecksCurrentOwnership(t *testing.T) {
	for _, scenario := range []string{"controller revision", "legacy inventory", "foreign controller", "other app", "user annotation"} {
		t.Run(scenario, func(t *testing.T) {
			bm, db := newBundleMockServer(t), newSecPropStore()
			k := &Kubernetes{Client: bm.client, DB: db}
			b := sampleBundleSpec()
			gvk := v.GVK{Group: "apps", Version: "v1", Kind: "Deployment"}
			b.Scope.AllowedGVKs = append(b.Scope.AllowedGVKs, gvk)
			extra := mustUnstructured(M{"apiVersion": "apps/v1", "kind": gvk.Kind,
				"metadata": M{"namespace": "shop", "name": "extra", "uid": "extra-uid", "resourceVersion": "1"}})
			base := []*obj{mustUnstructured(M{"apiVersion": "v1", "kind": "ConfigMap", "metadata": M{"namespace": "shop", "name": "base"}})}
			db.seedBinding(b.Target, res(gvk.Kind, "extra"), v.BindingState{UID: uid(extra), Created: true, BundleGVK: gvk, BundleNamespace: "shop"})
			current := []v.BundleManifestDigest{{GVK: gvk, Namespace: "shop", Name: "extra", UID: uid(extra), Created: true, Digest: bundleObjectDigest(extra)}}
			if scenario == "legacy inventory" {
				extra.SetAnnotations(map[string]string{"deployment.kubernetes.io/revision": "2"})
				current[0].Digest = v.Digest(M{"apiVersion": "apps/v1", "kind": gvk.Kind,
					"metadata": M{"namespace": "shop", "name": "extra", "annotations": extra.GetAnnotations()}})
			}
			bm.put("deployments", "shop", "extra", extra.Object)
			plan, err := k.BundlePreview(t.Context(), b, "v1", "digest", base, current, true)
			if err != nil || !plan.Allowed || len(plan.PruneList) != 1 {
				t.Fatalf("expected reviewed cleanup: %+v %v", plan, err)
			}
			changed := extra.DeepCopy()
			changed.SetResourceVersion("2")
			switch scenario {
			case "controller revision":
				changed.SetAnnotations(map[string]string{"deployment.kubernetes.io/revision": "2"})
			case "foreign controller":
				changed.SetOwnerReferences([]metav1.OwnerReference{{APIVersion: "example.org/v1", Kind: "Widget", Name: "operator", UID: "owner", Controller: new(true)}})
			case "other app":
				changed.SetLabels(map[string]string{appLabel: "other"})
			case "user annotation":
				changed.SetAnnotations(map[string]string{"example.org/team": "external"})
			}
			bm.put("deployments", "shop", "extra", changed.Object)
			next, err := k.BundlePreview(t.Context(), b, "v1", "digest", base, current, true)
			if err != nil {
				t.Fatal(err)
			}
			deleted, err := k.deleteBundleObject(t.Context(), b, plan.PruneList[0])
			switch scenario {
			case "controller revision", "legacy inventory":
				if !next.Allowed || len(next.PruneList) != 1 || next.PruneList[0].BeforeDigest != current[0].Digest || err != nil || !deleted {
					t.Fatalf("revision-only update interrupted cleanup: %+v %v", next, err)
				}
			case "user annotation":
				if deleted || !isFault(err, "RESOURCE_DRIFT") {
					t.Fatalf("accepted user metadata drift: %v", err)
				}
			default:
				if next.Allowed || deleted || !isFault(err, v.CodeOwnershipConflict) || len(bm.deleteCalls) != 0 {
					t.Fatalf("cleanup after ownership change: %+v %v", next, err)
				}
				if _, err := k.BundleApply(t.Context(), b, "v2", "digest", []*obj{extra}, nil, "op"); !isFault(err, v.CodeOwnershipConflict) || atomic.LoadInt32(&bm.writeCalls) != 0 {
					t.Fatalf("apply after ownership change: %v", err)
				}
			}
		})
	}
}

func TestBundleAPIVersionMigrationNeverPrunesSameObject(t *testing.T) {
	bm, db := newBundleMockServer(t), newSecPropStore()
	k := &Kubernetes{Client: bm.client, DB: db}
	b := sampleBundleSpec()
	old := v.GVK{Group: "autoscaling", Version: "v1", Kind: "HorizontalPodAutoscaler"}
	next := old
	next.Version = "v2"
	b.Scope.AllowedGVKs = append(b.Scope.AllowedGVKs, old, next)
	objV1 := mustUnstructured(M{"apiVersion": "autoscaling/v1", "kind": old.Kind,
		"metadata": M{"namespace": "shop", "name": "orders", "uid": "hpa-id", "resourceVersion": "3"}})
	bm.put("horizontalpodautoscalers", "shop", "orders", objV1.Object)
	db.seedBinding(b.Target, res(old.Kind, "orders"), v.BindingState{UID: "hpa-id", Created: true, BundleGVK: old, BundleNamespace: "shop"})
	prev := []v.BundleManifestDigest{{GVK: old, Namespace: "shop", Name: "orders", UID: "hpa-id", Created: true, Digest: bundleObjectDigest(objV1)}}
	objects := []*obj{mustUnstructured(M{"apiVersion": "autoscaling/v2", "kind": next.Kind,
		"metadata": M{"namespace": "shop", "name": "orders"}})}
	plan, err := k.BundlePreview(t.Context(), b, "v2", "digest", objects, prev, true)
	if err != nil || !plan.Allowed || len(plan.PruneList) != 0 || len(plan.Diffs) != 1 || plan.Diffs[0].UID != "hpa-id" {
		t.Fatalf("upgrade targeted the same HPA twice: %+v %v", plan, err)
	}
	stale := []v.BundleResourceDiff{{GVK: old, Namespace: "shop", Name: "orders", UID: "hpa-id", BeforeDigest: prev[0].Digest, Op: v.BundleOpPrune}}
	if _, err = k.BundleApply(t.Context(), b, "v2", "digest", objects, stale, "stale"); !isFault(err, "INVALID_RESOURCE") || atomic.LoadInt32(&bm.writeCalls) != 0 {
		t.Fatalf("stale approval allowed overlapping writes: %v", err)
	}
	summary, err := k.BundleRollback(t.Context(), b, "v2", "digest", objects, prev, true, "restore")
	if err != nil || len(bm.deleteCalls) != 0 || len(summary.Diffs) != 1 || summary.Diffs[0].UID != "hpa-id" {
		t.Fatalf("rollback removed a required HPA: %+v %v", summary, err)
	}
}

func TestBundleReviewedIdentityAndReplay(t *testing.T) {
	for _, tc := range []string{"appeared", "removed", "replaced", "modified", "modified during conversion", "replay create", "replay update"} {
		t.Run(tc, func(t *testing.T) {
			bm, db := newBundleMockServer(t), newSecPropStore()
			k := &Kubernetes{Client: bm.client, DB: db}
			b := sampleBundleSpec()
			desired := mustUnstructured(M{"apiVersion": "v1", "kind": "ConfigMap",
				"metadata": M{"namespace": "shop", "name": "config"}, "data": M{"v": "wanted"}})
			live := desired.DeepCopy()
			live.SetUID("initial")
			live.SetResourceVersion("1")
			live.Object["data"] = M{"v": "initial"}
			if tc == "modified during conversion" {
				// A cancelled POST left the object with Update ownership.
				mapAt(live, "metadata")["managedFields"] = []any{
					M{"manager": bundleFieldManager(b), "operation": "Update", "apiVersion": "v1", "fieldsType": "FieldsV1", "fieldsV1": M{"f:data": M{"f:v": M{}}}},
				}
				db.seedBinding(b.Target, res("ConfigMap", "config"), v.BindingState{UID: uid(live), Created: true})
			}
			if tc != "appeared" && tc != "replay create" {
				bm.put("configmaps", "shop", "config", live.Object)
			}
			preview, err := k.BundlePreview(t.Context(), b, "v1", "digest", []*obj{desired}, nil, false)
			if err != nil || len(preview.Diffs) != 1 {
				t.Fatalf("preview: %+v %v", preview, err)
			}
			d := preview.Diffs[0]
			execute := func(recovering bool) v.Operation {
				task := &Task{Target: b.Target, Bundle: &b, BundleObjects: []*obj{desired},
					Action: v.Action{Type: "bundleApply", BundleVersion: "v1"},
					BundleExpected: []v.BundleManifestDigest{{GVK: d.GVK, Namespace: d.Namespace, Name: d.Name,
						UID: d.UID, BeforeDigest: d.BeforeDigest, Digest: d.AfterDigest}},
					Op: v.Operation{ID: "op", State: v.Started, Sent: true}}
				k.Execute(t.Context(), task, recovering)
				return task.Op
			}
			switch tc {
			case "appeared":
				bm.put("configmaps", "shop", "config", live.Object)
			case "removed":
				bm.mu.Lock()
				delete(bm.objects, "configmaps/shop/config")
				bm.mu.Unlock()
			case "replaced":
				bm.mu.Lock()
				live.SetUID("replacement")
				bm.mu.Unlock()
			case "modified":
				bm.mu.Lock()
				live.Object["data"] = M{"v": "external"}
				bm.mu.Unlock()
			case "modified during conversion":
				bm.beforeWrite = func(key string) {
					bm.beforeWrite = nil
					at[M](bm.objects[key], "metadata")["resourceVersion"] = "2"
					bm.objects[key]["data"] = M{"v": "external"}
				}
				if op := execute(false); op.Code != "RESOURCE_DRIFT" || atomic.LoadInt32(&bm.writeCalls) != 0 {
					t.Fatalf("conversion retried an unreviewed change: %+v", op)
				}
				return
			default:
				for _, recovering := range []bool{false, true} {
					if op := execute(recovering); op.State != v.Succeeded {
						t.Fatalf("reviewed apply failed (recovering=%t): %+v", recovering, op)
					}
				}
				if atomic.LoadInt32(&bm.writeCalls) != 1 {
					t.Fatal("recovery repeated an already confirmed write")
				}
				bm.mu.Lock()
				bm.objects["configmaps/shop/config"]["data"] = M{"v": "changed after commit"}
				bm.mu.Unlock()
				if op := execute(true); op.Code != "RESOURCE_DRIFT" || atomic.LoadInt32(&bm.writeCalls) != 1 {
					t.Fatalf("recovery overwrote an external update: %+v", op)
				}
				return
			}
			op := execute(false)
			_, _, bound := k.bindingOf(t.Context(), b.Target, res("ConfigMap", "config"))
			if op.Code != "RESOURCE_DRIFT" || bound || atomic.LoadInt32(&bm.writeCalls) != 0 {
				t.Fatalf("unreviewed ownership or mutation: %+v bound=%t", op, bound)
			}
		})
	}
}
