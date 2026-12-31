package executor

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	v "agentcd/api/v1alpha1"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/rest"
)

func TestObserveAndCheckStableForOperatorCustomResource(t *testing.T) {
	os := newOperatorMockServer(t)
	img := "ghcr.io/cloudnative-pg/postgresql@sha256:" + strings.Repeat("a", 64)
	os.cr = makeCNPGCluster("data", "pg-main", "uid-pg-1", img, "Cluster in healthy state", 1)

	k := &Kubernetes{Client: os.client, Mapper: cnpgMapper()}
	tgt := v.Target{Namespace: "data", App: "pg-main"}
	r := res("Cluster", "pg-main")
	app := v.Application{
		Target: tgt,
		Workload: &v.WorkloadSpec{
			Kind:         v.WorkloadCustomResource,
			Name:         "pg-main",
			APIVersion:   "postgresql.cnpg.io/v1",
			ResourceKind: "Cluster",
			ManagedFields: &v.ManagedFieldsSpec{
				ImagePath: ".spec.imageName",
			},
			Readiness: &v.CRReadinessSpec{
				ImagePath:  ".status.image",
				Conditions: []v.CRCondition{{Path: ".status.phase", Equals: "Cluster in healthy state"}},
			},
		},
		Versions: []v.Artifact{{Version: "v16", Image: img, Replicas: 1}},
	}
	ref := v.VersionRef{
		Version:  "v16",
		Image:    img,
		Replicas: 1,
		Slot:     v.Slot{Deployment: "pg-main", Track: "operator"},
	}

	// Observe + CheckStable must succeed for non-built-in Operator CRs.
	view, err := k.Observe(t.Context(), tgt, []BoundResource{{
		Binding: v.Binding{Target: tgt, Resource: r},
		UID:     "uid-pg-1",
	}})
	if err != nil {
		t.Fatalf("Observe failed: %v", err)
	}
	if err := view.CheckStable(t.Context(), app, ref); err != nil {
		t.Fatalf("CheckStable on observed Operator CR failed: %v", err)
	}

	// Replacing CR UID must still be caught as RESOURCE_DRIFT.
	os.mu.Lock()
	at[M](os.cr, "metadata")["uid"] = "uid-pg-replaced"
	os.mu.Unlock()
	if err := view.CheckStable(t.Context(), app, ref); !isFault(err, "RESOURCE_DRIFT") {
		t.Fatalf("expected RESOURCE_DRIFT after CR UID replacement, got %v", err)
	}
}

func TestWorkloadViewVerifyHistoricalCRRollback(t *testing.T) {
	os := newOperatorMockServer(t)
	img := "ghcr.io/cloudnative-pg/postgresql@sha256:" + strings.Repeat("b", 64)
	os.cr = makeCNPGCluster("data", "pg-main", "uid-pg-1", img, "Cluster in healthy state", 1)

	k := &Kubernetes{Client: os.client, Mapper: cnpgMapper()}
	tgt := v.Target{Namespace: "data", App: "pg-main"}
	r := res("Cluster", "pg-main")

	// Empty Plan.Steps simulates historical CR rollback / postRollback Verify where GVK must come from values["apiVersion"].
	run := &v.Run{
		Target: tgt,
		Steps: []v.Attempt{{
			Operation: v.Operation{
				State: v.Succeeded,
				Change: &v.Change{
					Resource: r,
					UID:      "uid-pg-1",
					After: v.Patch{
						"apiVersion":      "postgresql.cnpg.io/v1",
						".spec.imageName": img,
					},
				},
			},
		}},
	}
	if err := k.Verify(t.Context(), run); err != nil {
		t.Fatalf("Verify on historical CR run with empty Plan.Steps failed: %v", err)
	}
}

func TestBundleObjectReadyGatewayRouteExternalSecretAndCRD(t *testing.T) {
	// 1. Gateway with empty status must NOT be ready; Programmed=True at current generation IS ready.
	gw := mustUnstructured(M{"apiVersion": "gateway.networking.k8s.io/v1", "kind": "Gateway", "metadata": M{"name": "gw", "namespace": "shop", "generation": int64(2)}})
	if ok, err := bundleObjectReady(gw, nil); err != nil || ok {
		t.Fatalf("empty-status Gateway must not be ready: ok=%v err=%v", ok, err)
	}
	gw.Object["status"] = M{"conditions": []any{M{"type": "Programmed", "status": "True", "observedGeneration": int64(2)}}}
	if ok, err := bundleObjectReady(gw, nil); err != nil || !ok {
		t.Fatalf("Programmed Gateway must be ready: ok=%v err=%v", ok, err)
	}

	// 2. HTTPRoute requires all parentRefs Accepted=True & ResolvedRefs=True at current generation.
	rt := mustUnstructured(M{
		"apiVersion": "gateway.networking.k8s.io/v1",
		"kind":       "HTTPRoute",
		"metadata":   M{"name": "web", "namespace": "shop", "generation": int64(2)},
		"spec":       M{"parentRefs": []any{M{"name": "gw-a"}, M{"name": "gw-b", "namespace": "infra"}}},
	})
	if ok, err := bundleObjectReady(rt, nil); err != nil || ok {
		t.Fatalf("empty-status HTTPRoute must not be ready: ok=%v err=%v", ok, err)
	}
	rt.Object["status"] = M{"parents": []any{
		M{"parentRef": M{"name": "gw-a"}, "conditions": []any{
			M{"type": "Accepted", "status": "True", "observedGeneration": int64(2)},
			M{"type": "ResolvedRefs", "status": "True", "observedGeneration": int64(2)},
		}},
	}}
	if ok, err := bundleObjectReady(rt, nil); err != nil || ok {
		t.Fatalf("HTTPRoute missing second parentRef status must not be ready: ok=%v err=%v", ok, err)
	}
	rt.Object["status"] = M{"parents": []any{
		M{"parentRef": M{"name": "gw-a"}, "conditions": []any{
			M{"type": "Accepted", "status": "True", "observedGeneration": int64(2)},
			M{"type": "ResolvedRefs", "status": "True", "observedGeneration": int64(2)},
		}},
		M{"parentRef": M{"name": "gw-b", "namespace": "infra"}, "conditions": []any{
			M{"type": "Accepted", "status": "True", "observedGeneration": int64(2)},
			M{"type": "ResolvedRefs", "status": "True", "observedGeneration": int64(2)},
		}},
	}}
	if ok, err := bundleObjectReady(rt, nil); err != nil || !ok {
		t.Fatalf("fully accepted multi-parent HTTPRoute must be ready: ok=%v err=%v", ok, err)
	}

	// 3. ExternalSecret & SecretStore with empty status must NOT report ready.
	for _, tc := range []struct{ api, kind string }{
		{"external-secrets.io/v1", "ExternalSecret"},
		{"external-secrets.io/v1beta1", "SecretStore"},
		{"external-secrets.io/v1beta1", "ClusterSecretStore"},
	} {
		o := mustUnstructured(M{"apiVersion": tc.api, "kind": tc.kind, "metadata": M{"name": "sec", "namespace": "shop"}})
		if ok, err := bundleObjectReady(o, nil); err != nil || ok {
			t.Fatalf("empty-status %s/%s must not be ready: ok=%v err=%v", tc.api, tc.kind, ok, err)
		}
	}

	// 4. CRD requires Established=True AND NamesAccepted=True AND Terminating!=True.
	crd := mustUnstructured(M{
		"apiVersion": "apiextensions.k8s.io/v1",
		"kind":       "CustomResourceDefinition",
		"metadata":   M{"name": "widgets.example.io"},
		"status": M{"conditions": []any{
			M{"type": "Established", "status": "True"},
			M{"type": "NamesAccepted", "status": "False"},
		}},
	})
	if ok, err := bundleObjectReady(crd, nil); err != nil || ok {
		t.Fatalf("CRD with NamesAccepted=False must not be ready: ok=%v err=%v", ok, err)
	}
	crd.Object["status"] = M{"conditions": []any{
		M{"type": "Established", "status": "True"},
		M{"type": "NamesAccepted", "status": "True"},
	}}
	if ok, err := bundleObjectReady(crd, nil); err != nil || !ok {
		t.Fatalf("Established+NamesAccepted CRD must be ready: ok=%v err=%v", ok, err)
	}
}

func TestBundleApplyTierOrdersSecretStoreBeforeExternalSecret(t *testing.T) {
	if !(bundleApplyTier("SecretStore") < bundleApplyTier("ExternalSecret")) {
		t.Fatalf("expected SecretStore tier (%d) < ExternalSecret tier (%d)", bundleApplyTier("SecretStore"), bundleApplyTier("ExternalSecret"))
	}
	if !(bundleApplyTier("ClusterSecretStore") < bundleApplyTier("ExternalSecret")) {
		t.Fatalf("expected ClusterSecretStore tier (%d) < ExternalSecret tier (%d)", bundleApplyTier("ClusterSecretStore"), bundleApplyTier("ExternalSecret"))
	}
}

func TestBundleApplyCleansUpEmptyBindingOnCreateAlreadyExists(t *testing.T) {
	bm, db := newBundleMockServer(t), newSecPropStore()
	k := &Kubernetes{Client: bm.client, DB: db}
	b := sampleBundleSpec()
	cm := mustUnstructured(M{"apiVersion": "v1", "kind": "ConfigMap", "metadata": M{"namespace": "shop", "name": "race-cm"}, "data": M{"k": "v"}})

	// Simulate an object appearing concurrently right after GET returns 404, causing POST to fail with 409 AlreadyExists.
	bm.beforeWrite = func(key string) {
		bm.objects["configmaps/shop/race-cm"] = M{
			"apiVersion": "v1", "kind": "ConfigMap",
			"metadata": M{"namespace": "shop", "name": "race-cm", "uid": "external-uid", "resourceVersion": "1"},
		}
	}
	_, err := k.BundleApply(t.Context(), b, "v1", "sha256:1111", []*obj{cm}, nil, "op-race")
	if !isFault(err, v.CodeOwnershipConflict) {
		t.Fatalf("expected OWNERSHIP_CONFLICT on concurrent POST AlreadyExists, got %v", err)
	}
	if _, _, found := k.bindingOf(t.Context(), b.Target, res("ConfigMap", "race-cm")); found {
		t.Fatal("leaked empty ResourceBinding after definitive POST AlreadyExists failure")
	}
}

func TestDaemonTargetPrefersTemplateGenerationAndExecWaveIgnoresNodeSelectorInRestore(t *testing.T) {
	ds := mustUnstructured(M{
		"apiVersion": "apps/v1",
		"kind":       "DaemonSet",
		"metadata": M{
			"name":        "agent",
			"namespace":   "ops",
			"generation":  int64(7),
			"annotations": M{"deprecated.daemonset.template.generation": "4"},
		},
		"spec": M{"template": M{"spec": M{"containers": []any{M{"name": "agent", "image": "img:v2"}}}}},
	})
	if got := daemonTarget(ds, "agent", false); got.generation != "4" {
		t.Fatalf("daemonTarget generation = %q, want template generation \"4\"", got.generation)
	}

	// Verify execDaemonWave bypasses wave.NodeSelector when InRestore=true.
	dm := newDaemonMockServer(t, true)
	dm.mu.Lock()
	dm.ds = M{
		"apiVersion": "apps/v1", "kind": "DaemonSet",
		"metadata": M{"name": "agent", "namespace": "ops", "uid": "ds-uid", "generation": int64(2), "resourceVersion": "2"},
		"spec": M{
			"updateStrategy": M{"type": "OnDelete"},
			"template":       M{"spec": M{"containers": []any{M{"name": "agent", "image": "img:v1"}}}},
		},
		"status": M{"observedGeneration": int64(2), "desiredNumberScheduled": int64(2), "currentNumberScheduled": int64(2), "numberReady": int64(2), "updatedNumberScheduled": int64(2), "numberAvailable": int64(2)},
	}
	dm.nodes["node-canary"] = M{"apiVersion": "v1", "kind": "Node", "metadata": M{"name": "node-canary", "labels": M{"ring": "canary"}}}
	dm.nodes["node-prod"] = M{"apiVersion": "v1", "kind": "Node", "metadata": M{"name": "node-prod", "labels": M{"ring": "prod"}}}
	dm.pods["agent-node-canary-1"] = M{
		"apiVersion": "v1", "kind": "Pod",
		"metadata": M{
			"name": "agent-node-canary-1", "namespace": "ops", "uid": "p1",
			"labels":          M{"pod-template-generation": "1"},
			"ownerReferences": []any{M{"apiVersion": "apps/v1", "kind": "DaemonSet", "name": "agent", "uid": "ds-uid", "controller": true}},
		},
		"spec":   M{"nodeName": "node-canary", "containers": []any{M{"name": "agent", "image": "img:v2"}}},
		"status": M{"phase": "Running", "conditions": []any{M{"type": "Ready", "status": "True"}}},
	}
	dm.pods["agent-node-prod-1"] = M{
		"apiVersion": "v1", "kind": "Pod",
		"metadata": M{
			"name": "agent-node-prod-1", "namespace": "ops", "uid": "p2",
			"labels":          M{"pod-template-generation": "1"},
			"ownerReferences": []any{M{"apiVersion": "apps/v1", "kind": "DaemonSet", "name": "agent", "uid": "ds-uid", "controller": true}},
		},
		"spec":   M{"nodeName": "node-prod", "containers": []any{M{"name": "agent", "image": "img:v2"}}},
		"status": M{"phase": "Running", "conditions": []any{M{"type": "Ready", "status": "True"}}},
	}
	for _, pod := range dm.pods {
		pod["status"].(M)["containerStatuses"] = []any{M{"name": "agent", "ready": true, "image": "img:v2", "imageID": "img:v2", "state": M{"running": M{}}}}
	}
	dm.mu.Unlock()

	db := newSecPropStore()
	db.seedBinding(v.Target{Namespace: "ops", App: "agent"}, res("DaemonSet", "agent"), v.BindingState{UID: "ds-uid"})
	k := &Kubernetes{Client: dm.client, DB: db, PollInterval: time.Millisecond}
	task := &Task{
		Target:    v.Target{Namespace: "ops", App: "agent"},
		InRestore: true,
		Action: v.Action{
			Type:      "daemonWave",
			Name:      "agent",
			Container: "agent",
			Wave:      &v.DaemonWaveSpec{Name: "canary", NodeSelector: map[string]string{"ring": "canary"}, MaxUnavailable: 2},
		},
		Op: v.Operation{ID: "op-wave-restore", State: v.Started, ObservedUID: "ds-uid"},
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	k.Execute(ctx, task, false)
	if task.Op.State != v.Succeeded {
		t.Fatalf("InRestore daemonWave failed: %+v", task.Op)
	}
	dm.mu.Lock()
	deletedCount := len(dm.deletedPods)
	dm.mu.Unlock()
	if deletedCount != 2 {
		t.Fatalf("expected InRestore daemonWave to replace pods on BOTH nodes regardless of NodeSelector, deleted=%d", deletedCount)
	}
}

func TestInspectAdoptedDriftDoesNotMutateVersionRefAndPropagatesErrors(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"Status","status":"Failure","message":"apiserver down","code":500}`))
	}))
	defer srv.Close()
	cl, err := dynamic.NewForConfig(&rest.Config{Host: srv.URL, QPS: -1})
	if err != nil {
		t.Fatal(err)
	}
	db := newSecPropStore()
	app := v.Application{
		Target:    v.Target{Namespace: "shop", App: "orders"},
		Container: "app",
		Service:   "orders",
		Port:      8080,
		Slots:     []v.Slot{{Deployment: "orders-blue", Track: "blue"}, {Deployment: "orders-green", Track: "green"}},
	}
	db.seedBinding(app.Target, res("Deployment", "orders-blue"), v.BindingState{UID: "dep-1"})
	k := &Kubernetes{Client: cl, DB: db}
	ref := v.VersionRef{
		Version:  "v1",
		Image:    "reg.example.org/app@sha256:" + strings.Repeat("a", 64),
		Replicas: 2,
		Slot:     app.Slots[0],
		Adopted:  &v.Adoption{CoreDigest: strings.Repeat("a", 64), Resources: []v.Baseline{{Resource: res("Deployment", "orders-blue"), UID: "dep-1"}}},
	}
	if _, err := k.InspectAdoptedDrift(t.Context(), app, ref); err == nil {
		t.Fatal("InspectAdoptedDrift swallowed 500 InternalServerError instead of propagating it")
	}
	if ref.Replicas != 2 {
		t.Fatalf("InspectAdoptedDrift mutated ref.Replicas to %d", ref.Replicas)
	}
}
