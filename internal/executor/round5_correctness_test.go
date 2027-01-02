package executor

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	v "agentcd/api/v1alpha1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	dynfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/rest"
)

func TestRound5VerifyStatefulAdvanceRestoresPrePatchEnvFrom(t *testing.T) {
	ctx := t.Context()
	tgt := v.Target{Namespace: "data", App: "redis"}
	stableImg := "registry.example.org/data/redis@sha256:1111111111111111111111111111111111111111111111111111111111111111"
	candImg := "registry.example.org/data/redis@sha256:2222222222222222222222222222222222222222222222222222222222222222"

	for _, tc := range []struct {
		name      string
		oldCfg    string
		beforeEnv any
	}{
		{
			name:      "configmap-changed",
			oldCfg:    "redis-cfg-v1",
			beforeEnv: []any{M{"configMapRef": M{"name": "redis-cfg-v1"}}, M{"secretRef": M{"name": "redis-sec"}}},
		},
		{
			name:      "configmap-newly-added",
			oldCfg:    "",
			beforeEnv: nil,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ms := newStatefulMockServer(t)
			p2 := int64(2)
			// StatefulSet has already been patched by statefulPatch with candidate image + candidate envFrom, partition=2.
			stsObj := makeStatefulSetObj("data", "redis", "sts-uid-1", "redis-headless", candImg, 2, "RollingUpdate", &p2, "rev-1", "rev-2", 2)
			stsU := mustUnstructured(stsObj)
			afterEnv := []any{M{"configMapRef": M{"name": "redis-cfg-v2"}}}
			if tc.beforeEnv != nil {
				afterEnv = append(afterEnv, M{"secretRef": M{"name": "redis-sec"}})
			}
			sliceAt(stsU, "spec", "template", "spec", "containers")[0].(M)["envFrom"] = afterEnv
			ms.sts = stsU.Object

			// Live Pods are still running the STABLE revision with old envFrom (since partition==replicas locked restarts),
			// and active PVCs exist with matching UIDs.
			pvcClaims := map[string]string{}
			for ord := range 2 {
				pod := mustUnstructured(makeStatefulPodObj("data", "redis", "sts-uid-1", ord, "rev-1", stableImg, true))
				if tc.beforeEnv != nil {
					sliceAt(pod, "spec", "containers")[0].(M)["envFrom"] = tc.beforeEnv
				}
				ms.pods[fmt.Sprintf("redis-%d", ord)] = pod.Object
				pvcName := fmt.Sprintf("data-redis-%d", ord)
				pvcUID := fmt.Sprintf("pvc-uid-%d", ord)
				ms.pvcs[pvcName] = M{"apiVersion": "v1", "kind": "PersistentVolumeClaim", "metadata": M{"name": pvcName, "namespace": "data", "uid": pvcUID}}
				pvcClaims[pvcName] = pvcUID
			}
			pvcDig := v.Digest(pvcClaims)

			k := &Kubernetes{Client: ms.client}
			part1 := 1
			task := &Task{
				Target: tgt,
				Action: v.Action{Type: "statefulPartition", Name: "redis", Partition: &part1},
				Release: &v.ReleaseRecord{
					Stable:    &v.VersionRef{Version: "v1", Image: stableImg, ConfigMap: tc.oldCfg, Replicas: 2, PVCIdentityDigest: pvcDig},
					Candidate: v.VersionRef{Version: "v2", Image: candImg, ConfigMap: "redis-cfg-v2", Replicas: 2, PVCIdentityDigest: pvcDig},
				},
				Expected: &v.Run{
					Plan: v.Plan{Steps: []v.Step{{
						ID: "patch",
						Action: v.Action{Type: "statefulPatch", Name: "redis", Container: "redis", Secret: func() string {
							if tc.beforeEnv != nil {
								return "redis-sec"
							}
							return ""
						}()},
					}}},
					Steps: []v.Attempt{{
						StepID: "patch",
						Operation: v.Operation{
							ID:    "op-patch",
							Type:  "statefulPatch",
							State: v.Succeeded,
							Change: &v.Change{
								Resource:  v.Resource{Kind: "StatefulSet", Name: "redis"},
								UID:       "sts-uid-1",
								Container: "redis",
								Before:    v.Patch{"image": stableImg, "envFrom": tc.beforeEnv},
								After:     v.Patch{"image": candImg, "envFrom": afterEnv},
							},
						},
					}},
				},
			}
			// Must succeed: stable Pods match restored pre-patch envFrom!
			func() {
				defer func() {
					if r := recover(); r != nil {
						t.Fatalf("verifyStatefulAdvance falsely rejected stable Pods after ConfigMap statefulPatch: %v", r)
					}
				}()
				k.verifyStatefulAdvance(ctx, task, stsU)
			}()

			// Tampering with a live Pod's envFrom MUST still be caught as drift!
			badPod := mustUnstructured(makeStatefulPodObj("data", "redis", "sts-uid-1", 0, "rev-1", stableImg, true))
			sliceAt(badPod, "spec", "containers")[0].(M)["envFrom"] = []any{M{"configMapRef": M{"name": "rogue-cm"}}}
			ms.pods["redis-0"] = badPod.Object
			panicked := false
			func() {
				defer func() {
					if r := recover(); r != nil {
						panicked = true
					}
				}()
				k.verifyStatefulAdvance(ctx, task, stsU)
			}()
			if !panicked {
				t.Fatal("verifyStatefulAdvance failed to detect drifted Pod envFrom")
			}
		})
	}
}

func TestRound5DeferredManifestPreservedRealClusterAndSecurity(t *testing.T) {
	// 1. Real-cluster benign API defaults MUST pass:
	// - metadata.annotations:{} with opAnnotation injected by setMarker
	// - Deployment deployment.kubernetes.io/revision annotation
	// - spec.strategy:{} defaulted by K8s
	// - omitempty dropped empty maps/slices (NetworkPolicy ingress:[], ConfigMap data:{})
	// - Service clusterIP:"" / nodePort:0
	// - Numeric quantity cpu:1 vs "1000m" & .spec.capacity.storage / .emptyDir.sizeLimit / .spec.overhead.cpu
	dep := mustUnstructured(M{
		"apiVersion": "apps/v1", "kind": "Deployment",
		"metadata": M{"name": "api", "namespace": "shop", "annotations": M{}},
		"spec": M{
			"strategy": M{},
			"template": M{
				"spec": M{
					"volumes": []any{M{"name": "tmp", "emptyDir": M{"sizeLimit": "1024Mi"}}},
					"containers": []any{M{
						"name":  "api",
						"image": "nginx:1.25",
						"resources": M{
							"requests": M{"cpu": int64(1)},
						},
					}},
				},
			},
		},
	})
	depPrev := dep.DeepCopy()
	mapAt(depPrev, "metadata", "annotations")[opAnnotation] = "op-123"
	mapAt(depPrev, "metadata", "annotations")["deployment.kubernetes.io/revision"] = "1"
	mapAt(depPrev, "spec")["strategy"] = M{"type": "RollingUpdate"}
	sliceAt(depPrev, "spec", "template", "spec", "volumes")[0].(M)["emptyDir"].(M)["sizeLimit"] = "1Gi"
	sliceAt(depPrev, "spec", "template", "spec", "containers")[0].(M)["resources"].(M)["requests"].(M)["cpu"] = "1000m"
	if !deferredManifestPreserved(dep, depPrev) {
		t.Fatal("deferredManifestPreserved falsely rejected benign K8s defaults on Deployment")
	}

	// Service with zero allocations normalized on both want and preview.
	svc := mustUnstructured(M{
		"apiVersion": "v1", "kind": "Service",
		"metadata": M{"name": "api", "namespace": "shop"},
		"spec": M{
			"clusterIP":  "",
			"clusterIPs": []any{},
			"ports":      []any{M{"port": int64(80), "nodePort": int64(0)}},
		},
	})
	svcPrev := mustUnstructured(M{
		"apiVersion": "v1", "kind": "Service",
		"metadata": M{"name": "api", "namespace": "shop", "annotations": M{opAnnotation: "op-1"}},
		"spec": M{
			"clusterIP":  "10.96.0.10",
			"clusterIPs": []any{"10.96.0.10"},
			"ports":      []any{M{"port": int64(80), "protocol": "TCP", "nodePort": int64(31080)}},
		},
	})
	if !deferredManifestPreserved(svc, svcPrev) {
		t.Fatal("deferredManifestPreserved falsely rejected Service with normalized zero allocations")
	}

	// NetworkPolicy with omitempty-dropped empty ingress:[] MUST pass.
	np := mustUnstructured(M{
		"apiVersion": "networking.k8s.io/v1", "kind": "NetworkPolicy",
		"metadata": M{"name": "deny", "namespace": "shop"},
		"spec":     M{"podSelector": M{}, "ingress": []any{}},
	})
	npOmit := mustUnstructured(M{
		"apiVersion": "networking.k8s.io/v1", "kind": "NetworkPolicy",
		"metadata": M{"name": "deny", "namespace": "shop"},
		"spec":     M{"podSelector": M{}},
	})
	if !deferredManifestPreserved(np, npOmit) {
		t.Fatal("deferredManifestPreserved falsely rejected omitempty-dropped empty ingress slice")
	}

	// Job auto-injected labels MUST pass.
	job := mustUnstructured(M{
		"apiVersion": "batch/v1", "kind": "Job",
		"metadata": M{"name": "migrate", "namespace": "shop", "labels": M{}},
		"spec": M{
			"template": M{
				"metadata": M{"labels": M{}},
				"spec":     M{"containers": []any{M{"name": "m", "image": "alpine:3"}}},
			},
		},
	})
	jobPrev := job.DeepCopy()
	jobPrev.SetUID("job-uid-1")
	mapAt(jobPrev, "metadata", "labels")["batch.kubernetes.io/job-name"] = "migrate"
	mapAt(jobPrev, "spec", "template", "metadata", "labels")["controller-uid"] = "job-uid-1"
	if !deferredManifestPreserved(job, jobPrev) {
		t.Fatal("deferredManifestPreserved falsely rejected Job auto-injected labels")
	}

	// 2. Security-sensitive webhook injections of omitted fields MUST be rejected!
	baseDep := mustUnstructured(M{
		"apiVersion": "apps/v1", "kind": "Deployment",
		"metadata": M{"name": "api", "namespace": "shop"},
		"spec": M{"template": M{"spec": M{
			"containers": []any{M{"name": "api", "image": "nginx:1.25"}},
		}}},
	})
	attacks := map[string]func(*obj){
		"initContainers": func(o *obj) {
			mapAt(o, "spec", "template", "spec")["initContainers"] = []any{M{"name": "evil", "image": "evil:1"}}
		},
		"env": func(o *obj) {
			sliceAt(o, "spec", "template", "spec", "containers")[0].(M)["env"] = []any{M{"name": "LD_PRELOAD", "value": "/evil.so"}}
		},
		"hostNetwork": func(o *obj) {
			mapAt(o, "spec", "template", "spec")["hostNetwork"] = true
		},
		"privileged": func(o *obj) {
			sliceAt(o, "spec", "template", "spec", "containers")[0].(M)["securityContext"] = M{"privileged": true}
		},
		"capabilitiesAdd": func(o *obj) {
			sliceAt(o, "spec", "template", "spec", "containers")[0].(M)["securityContext"] = M{"capabilities": M{"add": []any{"SYS_ADMIN"}}}
		},
		"unreviewedAnnotation": func(o *obj) {
			mapAt(o, "metadata")["annotations"] = M{"sidecar.istio.io/inject": "true"}
		},
	}
	for name, mutate := range attacks {
		evil := baseDep.DeepCopy()
		mutate(evil)
		if deferredManifestPreserved(baseDep, evil) {
			t.Fatalf("deferredManifestPreserved failed to reject webhook-injected %s", name)
		}
	}

	// 3. Spoofed kube-api-access-* projected volume with a Secret source MUST be rejected,
	// while genuine K8s serviceAccountToken + kube-root-ca.crt + metadata.namespace passes!
	pod := mustUnstructured(M{
		"apiVersion": "v1", "kind": "Pod",
		"metadata": M{"name": "p", "namespace": "shop"},
		"spec":     M{"containers": []any{M{"name": "app", "image": "nginx:1.25"}}},
	})
	podGenuine := pod.DeepCopy()
	mapAt(podGenuine, "spec")["volumes"] = []any{M{
		"name": "kube-api-access-abc12",
		"projected": M{
			"defaultMode": int64(420),
			"sources": []any{
				M{"serviceAccountToken": M{"path": "token", "expirationSeconds": int64(3607)}},
				M{"configMap": M{"name": "kube-root-ca.crt"}},
				M{"downwardAPI": M{"items": []any{M{"path": "namespace", "fieldRef": M{"fieldPath": "metadata.namespace"}}}}},
			},
		},
	}}
	sliceAt(podGenuine, "spec", "containers")[0].(M)["volumeMounts"] = []any{M{
		"name": "kube-api-access-abc12", "mountPath": "/var/run/secrets/kubernetes.io/serviceaccount", "readOnly": true,
	}}
	if !deferredManifestPreserved(pod, podGenuine) {
		t.Fatal("deferredManifestPreserved rejected genuine K8s kube-api-access projected volume")
	}
	podSpoofed := pod.DeepCopy()
	mapAt(podSpoofed, "spec")["volumes"] = []any{M{
		"name": "kube-api-access-evil",
		"projected": M{
			"sources": []any{
				M{"secret": M{"name": "cluster-admin-creds"}},
			},
		},
	}}
	sliceAt(podSpoofed, "spec", "containers")[0].(M)["volumeMounts"] = []any{M{
		"name": "kube-api-access-evil", "mountPath": "/var/run/secrets/kubernetes.io/serviceaccount", "readOnly": true,
	}}
	if deferredManifestPreserved(pod, podSpoofed) {
		t.Fatal("deferredManifestPreserved allowed spoofed kube-api-access volume containing a Secret source")
	}

	// 4. hasForeignDeferredManager: allows finalizer-only third-party controller, rejects spoofed kube-controller-manager touching spec!
	fm := "agentcd.io/bundle:shop.infra"
	liveFinalizer := mustUnstructured(M{"apiVersion": "v1", "kind": "ConfigMap", "metadata": M{"name": "cfg", "namespace": "shop"}})
	liveFinalizer.SetManagedFields([]metav1.ManagedFieldsEntry{
		{Manager: fm, Operation: metav1.ManagedFieldsOperationApply},
		{Manager: "external-dns-controller", Operation: metav1.ManagedFieldsOperationUpdate, FieldsV1: &metav1.FieldsV1{Raw: []byte(`{"f:metadata":{"f:finalizers":{"v:\"external-dns/cleanup\"":{}}}}`)}},
	})
	if hasForeignDeferredManager(liveFinalizer, fm) {
		t.Fatal("hasForeignDeferredManager falsely rejected finalizer-only third-party controller")
	}
	liveSpoofedMgr := liveFinalizer.DeepCopy()
	liveSpoofedMgr.SetManagedFields([]metav1.ManagedFieldsEntry{
		{Manager: fm, Operation: metav1.ManagedFieldsOperationApply},
		{Manager: "kube-controller-manager", Operation: metav1.ManagedFieldsOperationUpdate, FieldsV1: &metav1.FieldsV1{Raw: []byte(`{"f:data":{"f:evil":{}}}`)}},
	})
	if !hasForeignDeferredManager(liveSpoofedMgr, fm) {
		t.Fatal("hasForeignDeferredManager allowed spoofed kube-controller-manager modifying object data")
	}
}

func TestRound5DaemonPodsSkipsTerminalPods(t *testing.T) {
	ctx := t.Context()
	tgt := v.Target{Namespace: "ops", App: "agent"}
	dsUID := "ds-uid-1"
	img := "registry.example.org/ops/agent@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	ds := mustUnstructured(M{
		"apiVersion": "apps/v1", "kind": "DaemonSet",
		"metadata": M{"name": "agent", "namespace": "ops", "uid": dsUID},
		"spec": M{
			"selector": M{"matchLabels": M{"app": "agent"}},
			"template": M{"spec": M{"containers": []any{M{"name": "agent", "image": img}}}},
		},
		"status": M{"desiredNumberScheduled": int64(1), "updateRevision": "rev-1"},
	})
	makePod := func(name, phase string, ready bool) *unstructured.Unstructured {
		cond := "False"
		if ready {
			cond = "True"
		}
		return mustUnstructured(M{
			"apiVersion": "v1", "kind": "Pod",
			"metadata": M{
				"name": name, "namespace": "ops",
				"labels":          M{"app": "agent", "controller-revision-hash": "rev-1"},
				"ownerReferences": []any{M{"kind": "DaemonSet", "name": "agent", "uid": dsUID, "controller": true}},
			},
			"spec": M{
				"nodeName":   "node-1",
				"containers": []any{M{"name": "agent", "image": img}},
			},
			"status": M{
				"phase":             phase,
				"conditions":        []any{M{"type": "Ready", "status": cond}},
				"containerStatuses": []any{M{"name": "agent", "ready": ready, "started": ready, "state": M{"running": M{}}, "image": img, "imageID": img}},
			},
		})
	}
	scheme := runtime.NewScheme()
	dyn := dynfake.NewSimpleDynamicClientWithCustomListKinds(scheme,
		map[schema.GroupVersionResource]string{
			{Version: "v1", Resource: "pods"}: "PodList",
		},
		makePod("agent-evicted", "Failed", false),
		makePod("agent-done", "Succeeded", false),
		makePod("agent-live", "Running", true),
	)
	k := &Kubernetes{Client: dyn}
	pods := k.daemonPods(ctx, tgt, ds)
	if len(pods) != 1 || pods[0].GetName() != "agent-live" {
		t.Fatalf("daemonPods must skip terminal Failed/Succeeded pods, got %d pods", len(pods))
	}
	if issue := k.stablePodIssue(ds, pods, v.Application{Container: "agent"}, v.VersionRef{Image: img}); issue != "" {
		t.Fatalf("unexpected stablePodIssue with evicted pod filtered: %s", issue)
	}
}

func TestRound5PaginationObservePodOwnersAndStatefulPVCs(t *testing.T) {
	var podPages, rsPages, pvcGets, pvcLists atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		path := r.URL.Path
		cont := r.URL.Query().Get("continue")
		switch {
		case strings.HasSuffix(path, "/replicasets"):
			rsPages.Add(1)
			if r.URL.Query().Get("limit") != "128" {
				t.Errorf("expected limit=128 on replicasets list, got %q", r.URL.Query().Get("limit"))
			}
			if cont == "" {
				_ = json.NewEncoder(w).Encode(M{
					"apiVersion": "apps/v1", "kind": "ReplicaSetList",
					"metadata": M{"continue": "rs-page-2"},
					"items":    []any{M{"apiVersion": "apps/v1", "kind": "ReplicaSet", "metadata": M{"name": "rs-1", "namespace": "shop", "uid": "rs-uid-1", "ownerReferences": []any{M{"kind": "Deployment", "uid": "dep-uid", "controller": true}}}}},
				})
				return
			}
			_ = json.NewEncoder(w).Encode(M{
				"apiVersion": "apps/v1", "kind": "ReplicaSetList",
				"metadata": M{},
				"items":    []any{M{"apiVersion": "apps/v1", "kind": "ReplicaSet", "metadata": M{"name": "rs-2", "namespace": "shop", "uid": "rs-uid-2", "ownerReferences": []any{M{"kind": "Deployment", "uid": "dep-uid", "controller": true}}}}},
			})
		case strings.HasSuffix(path, "/pods"):
			podPages.Add(1)
			if r.URL.Query().Get("limit") != "128" {
				t.Errorf("expected limit=128 on pods list, got %q", r.URL.Query().Get("limit"))
			}
			if cont == "" {
				items := make([]any, 0, 100)
				for i := range 100 {
					items = append(items, M{
						"apiVersion": "v1", "kind": "Pod",
						"metadata": M{"name": fmt.Sprintf("pod-%d", i), "namespace": "shop", "ownerReferences": []any{M{"kind": "ReplicaSet", "uid": "rs-uid-1", "controller": true}}},
						"status":   M{"phase": "Running"},
					})
				}
				_ = json.NewEncoder(w).Encode(M{"apiVersion": "v1", "kind": "PodList", "metadata": M{"continue": "pod-page-2"}, "items": items})
				return
			}
			// Page 2 should NOT be fetched because Observe stops once 100 pods are collected!
			_ = json.NewEncoder(w).Encode(M{"apiVersion": "v1", "kind": "PodList", "metadata": M{}, "items": []any{}})
		case strings.HasSuffix(path, "/deployments/web"):
			_ = json.NewEncoder(w).Encode(M{"apiVersion": "apps/v1", "kind": "Deployment", "metadata": M{"name": "web", "namespace": "shop", "uid": "dep-uid"}})
		case strings.Contains(path, "/persistentvolumeclaims/"):
			pvcGets.Add(1)
			name := path[strings.LastIndex(path, "/")+1:]
			_ = json.NewEncoder(w).Encode(M{"apiVersion": "v1", "kind": "PersistentVolumeClaim", "metadata": M{"name": name, "namespace": "shop", "uid": "uid-" + name}})
		case strings.HasSuffix(path, "/persistentvolumeclaims"):
			pvcLists.Add(1)
			_ = json.NewEncoder(w).Encode(M{"apiVersion": "v1", "kind": "PersistentVolumeClaimList", "metadata": M{}, "items": []any{}})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	cl, err := dynamic.NewForConfig(&rest.Config{Host: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	k := &Kubernetes{Client: cl}
	tgt := v.Target{Namespace: "shop", App: "web"}

	// Observe must paginate ReplicaSets (2 pages) and stop Pod pagination at 100 pods (1 page)!
	if _, err := k.Observe(t.Context(), tgt, []BoundResource{{Target: tgt, Resource: v.Resource{Kind: "Deployment", Name: "web"}, UID: "dep-uid"}}); err != nil {
		t.Fatalf("Observe failed: %v", err)
	}
	if rsPages.Load() != 2 {
		t.Fatalf("expected 2 paginated ReplicaSet list calls, got %d", rsPages.Load())
	}
	if podPages.Load() != 1 {
		t.Fatalf("expected Observe to stop Pod pagination at 100 pods (1 page), got %d", podPages.Load())
	}

	// listStatefulPVCs with <=32 claims must use direct Get instead of namespace-wide List!
	sts := mustUnstructured(M{
		"apiVersion": "apps/v1", "kind": "StatefulSet",
		"metadata": M{"name": "db", "namespace": "shop"},
		"spec": M{
			"replicas":             int64(2),
			"volumeClaimTemplates": []any{M{"metadata": M{"name": "data"}}},
		},
	})
	names, dig := k.listStatefulPVCs(context.Background(), tgt, sts, nil)
	if len(names) != 2 || dig == "" || pvcGets.Load() != 2 || pvcLists.Load() != 0 {
		t.Fatalf("expected 2 direct PVC Gets and 0 Lists, got names=%v gets=%d lists=%d", names, pvcGets.Load(), pvcLists.Load())
	}
}
