package executor

import (
	"context"
	"errors"
	"testing"
	"time"

	v "agentcd/api/v1alpha1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestBundlePruneAfterPodScheduling(t *testing.T) {
	for _, tc := range []string{"scheduled", "other image", "explicit node"} {
		t.Run(tc, func(t *testing.T) {
			bm, db := newBundleMockServer(t), newSecPropStore()
			k := &Kubernetes{Client: bm.client, DB: db}
			b := sampleBundleSpec()
			gvk := v.GVK{Version: "v1", Kind: "Pod"}
			b.Scope.AllowedGVKs = append(b.Scope.AllowedGVKs, gvk)
			pod := mustUnstructured(M{"apiVersion": "v1", "kind": "Pod",
				"metadata": M{"namespace": "shop", "name": "web", "uid": "pod-uid", "resourceVersion": "1"},
				"spec":     M{"containers": []any{M{"name": "app", "image": "web:v1"}}}})
			if tc == "explicit node" {
				mapAt(pod, "spec")["nodeName"] = "node-a"
			}
			item := v.BundleResourceDiff{GVK: gvk, Namespace: "shop", Name: "web", UID: uid(pod), BeforeDigest: bundleObjectDigest(pod)}
			db.seedBinding(b.Target, res("Pod", "web"), v.BindingState{UID: uid(pod), Created: true, BundleGVK: gvk, BundleNamespace: "shop"})
			mapAt(pod, "spec")["nodeName"] = "node-b"
			if tc == "other image" {
				sliceAt(pod, "spec", "containers")[0].(M)["image"] = "web:outside"
			}
			bm.put("pods", "shop", "web", pod.Object)
			deleted, err := k.deleteBundleObject(t.Context(), b, item)
			if tc == "scheduled" {
				if !deleted || err != nil {
					t.Fatalf("scheduler assignment blocked cleanup: %v", err)
				}
			} else if deleted || !isFault(err, "RESOURCE_DRIFT") {
				t.Fatalf("cleanup accepted an unrelated change: %v", err)
			}
		})
	}
}

func TestBundlePruneRecoveryRetiresOnlyReviewedUID(t *testing.T) {
	b := sampleBundleSpec()
	cm := v.GVK{Version: "v1", Kind: "ConfigMap"}
	r := res(cm.Kind, "extra")
	o := mustUnstructured(M{"apiVersion": "v1", "kind": r.Kind,
		"metadata": M{"namespace": "shop", "name": r.Name, "uid": "old", "resourceVersion": "1"}})
	d := v.BundleResourceDiff{GVK: cm, Namespace: "shop", Name: r.Name, UID: "old", BeforeDigest: bundleObjectDigest(o), Op: v.BundleOpPrune}
	for _, scenario := range []string{"delete", "delete committed before crash", "still terminating", "replacement binding", "other owner", "other API group"} {
		t.Run(scenario, func(t *testing.T) {
			bm, db := newBundleMockServer(t), newSecPropStore()
			k := &Kubernetes{Client: bm.client, DB: db}
			owner := b.Target
			st := v.BindingState{UID: d.UID, BundleGVK: cm, BundleNamespace: d.Namespace, Created: true}
			switch scenario {
			case "delete":
				bm.put("configmaps", d.Namespace, d.Name, o.Object)
			case "delete committed before crash":
				st.BundleGVK, st.BundleNamespace = v.GVK{}, "" // Upgrade from a UID-only binding.
			case "still terminating":
				terminating := o.DeepCopy()
				now := metav1.Now()
				terminating.SetDeletionTimestamp(&now)
				terminating.SetFinalizers([]string{metav1.FinalizerDeleteDependents})
				bm.put("configmaps", d.Namespace, d.Name, terminating.Object)
			case "replacement binding":
				st.UID = "new"
			case "other owner":
				owner.App = "elsewhere"
			case "other API group":
				st.BundleGVK.Group = "other.example.org"
			}
			db.seedBinding(owner, r, st)
			deleted, err := k.deleteBundleObject(t.Context(), b, d)
			row, after, found := k.bindingOf(t.Context(), owner, r)
			if !found {
				t.Fatal("binding disappeared")
			}
			if scenario != "delete" && scenario != "delete committed before crash" && scenario != "still terminating" {
				if err == nil || deleted || after != st || len(bm.deleteCalls) != 0 {
					t.Fatalf("unexpected retirement: deleted=%t state=%+v err=%v", deleted, after, err)
				}
				return
			}
			want := v.BindingState{RetiredUID: d.UID, BundleGVK: cm, BundleNamespace: d.Namespace}
			if err != nil || deleted != (scenario == "delete") || after != want {
				t.Fatalf("deleted=%t state=%+v err=%v", deleted, after, err)
			}
			if deleted, err := k.deleteBundleObject(t.Context(), b, d); err != nil || deleted {
				t.Fatalf("replayed prune: deleted=%t err=%v", deleted, err)
			}
			if next, _, _ := k.bindingOf(t.Context(), owner, r); next.Version != row.Version {
				t.Fatal("replay rewrote a committed retirement")
			}
			if len(bm.deleteCalls) > 1 || (len(bm.deleteCalls) == 1) != (scenario == "delete") {
				t.Fatalf("unexpected DELETE calls: %v", bm.deleteCalls)
			}
		})
	}
}

func TestBundleUninstallConfirmsForegroundDeletion(t *testing.T) {
	for _, scenario := range []string{"delete", "recover preflight", "recover execution", "replacement", "timeout", "fresh preview terminating", "unrelated finalizer", "digest changed"} {
		t.Run(scenario, func(t *testing.T) {
			bm, db := newBundleMockServer(t), newSecPropStore()
			k := &Kubernetes{Client: bm.client, DB: db, PollInterval: time.Millisecond}
			b := sampleBundleSpec()
			cm := v.GVK{Version: "v1", Kind: "ConfigMap"}
			r := res(cm.Kind, "extra")
			st := v.BindingState{UID: "old", Created: true, BundleGVK: cm, BundleNamespace: "shop"}
			db.seedBinding(b.Target, r, st)
			row, _, _ := k.bindingOf(t.Context(), b.Target, r)
			item := v.EnvironmentResource{BundleGVK: cm, Namespace: "shop", Resource: r, UID: st.UID,
				BindingUID: row.UID, BindingDigest: v.Digest(st), Operation: "delete"}
			live := mustUnstructured(M{"apiVersion": "v1", "kind": r.Kind,
				"metadata": M{"namespace": "shop", "name": r.Name, "uid": st.UID, "resourceVersion": "1"}})
			bm.put("configmaps", item.Namespace, r.Name, live.Object)
			digest, err := k.BundleExitObject(t.Context(), b, item, false)
			if err != nil || digest == "" || len(bm.deleteCalls) != 0 {
				t.Fatalf("preview digest=%q err=%v deletes=%v", digest, err, bm.deleteCalls)
			}
			item.LiveDigest = digest
			terminating := live.DeepCopy()
			now := metav1.Now()
			terminating.SetDeletionTimestamp(&now)
			terminating.SetFinalizers([]string{metav1.FinalizerDeleteDependents})
			terminating.SetResourceVersion("2")
			expectDelete := scenario == "delete" || scenario == "replacement" || scenario == "timeout"
			switch scenario {
			case "fresh preview terminating":
				item.LiveDigest = ""
			case "unrelated finalizer":
				terminating.SetFinalizers([]string{"external.example/finalizer"})
			case "digest changed":
				terminating.Object["data"] = M{"external": "change"}
			}
			reads := 0
			bm.mu.Lock()
			bm.beforeRead = func(key string) {
				if expectDelete && len(bm.deleteCalls) == 0 {
					return
				}
				reads++
				bm.objects[key] = terminating.Object
				if reads > 1 {
					switch scenario {
					case "replacement":
						replacement := live.DeepCopy()
						replacement.SetUID("new")
						bm.objects[key] = replacement.Object
					case "timeout":
					default:
						delete(bm.objects, key)
					}
				}
			}
			bm.mu.Unlock()
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			if scenario == "timeout" {
				k.PollInterval = time.Minute
			}
			remove := scenario != "recover preflight" && scenario != "fresh preview terminating"
			got, err := k.BundleExitObject(ctx, b, item, remove)
			bm.mu.Lock()
			defer bm.mu.Unlock()
			if len(bm.deleteCalls) > 1 || (len(bm.deleteCalls) == 1) != expectDelete {
				t.Fatalf("unexpected DELETE calls: %v, err=%v", bm.deleteCalls, err)
			}
			switch scenario {
			case "timeout":
				if !errors.Is(err, context.DeadlineExceeded) || reads == 0 {
					t.Fatalf("did not wait for termination: reads=%d err=%v", reads, err)
				}
			case "replacement", "fresh preview terminating", "unrelated finalizer", "digest changed":
				if !isFault(err, "RESOURCE_DRIFT") {
					t.Fatalf("expected drift, got %v", err)
				}
			default:
				if err != nil || reads < 2 || scenario == "recover preflight" && got != "" {
					t.Fatalf("termination was not confirmed: reads=%d digest=%s err=%v", reads, got, err)
				}
			}
		})
	}
}
