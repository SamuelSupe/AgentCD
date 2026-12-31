package executor

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	v "agentcd/api/v1alpha1"
	c "agentcd/internal/contract"
	"agentcd/internal/store"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/rest"
)

func TestRound2RuntimeImageRejectsConflictingExplicitTags(t *testing.T) {
	dig := "sha256:" + strings.Repeat("a", 64)
	if runtimeImageMatches("registry.example.org/shop/api:v1", "registry.example.org/shop/api:v2@"+dig, "docker-pullable://registry.example.org/shop/api@"+dig) {
		t.Fatal("runtimeImageMatches accepted conflicting explicit tags v1 vs v2@sha256:...")
	}
	if !runtimeImageMatches("registry.example.org/shop/api:v1", "registry.example.org/shop/api@"+dig, "docker-pullable://registry.example.org/shop/api@"+dig) {
		t.Fatal("runtimeImageMatches rejected untagged digested runtime image matching repo")
	}
}

func TestRound2SelectedPodsIgnoresTerminalPodsAndSinglePortRejectsUnownedSlice(t *testing.T) {
	m := newIssue1KubeMock(t)
	m.put("deployments", "orders-blue", M{
		"apiVersion": "apps/v1", "kind": "Deployment",
		"metadata": M{"name": "orders-blue", "namespace": "shop", "uid": "dep-1", "generation": int64(1), "labels": M{appLabel: "orders", trackLabel: "blue"}},
		"spec":     M{"replicas": int64(1), "selector": M{"matchLabels": M{appLabel: "orders", trackLabel: "blue"}}},
		"status":   M{"observedGeneration": int64(1), "replicas": int64(1), "updatedReplicas": int64(1), "availableReplicas": int64(1)},
	})
	m.put("replicasets", "orders-blue-rs", M{
		"apiVersion": "apps/v1", "kind": "ReplicaSet",
		"metadata": M{"name": "orders-blue-rs", "namespace": "shop", "uid": "rs-1",
			"ownerReferences": []any{M{"apiVersion": "apps/v1", "kind": "Deployment", "name": "orders-blue", "uid": "dep-1", "controller": true}}},
	})
	// One live Ready pod + one evicted Failed pod + one Succeeded pod.
	m.put("pods", "pod-ready", M{
		"apiVersion": "v1", "kind": "Pod",
		"metadata": M{"name": "pod-ready", "namespace": "shop", "uid": "p-1", "labels": M{appLabel: "orders", trackLabel: "blue"},
			"ownerReferences": []any{M{"apiVersion": "apps/v1", "kind": "ReplicaSet", "name": "orders-blue-rs", "uid": "rs-1", "controller": true}}},
		"spec":   M{"nodeName": "node-1"},
		"status": M{"phase": "Running", "conditions": []any{M{"type": "Ready", "status": "True"}}},
	})
	m.put("pods", "pod-evicted", M{
		"apiVersion": "v1", "kind": "Pod",
		"metadata": M{"name": "pod-evicted", "namespace": "shop", "uid": "p-2", "labels": M{appLabel: "orders", trackLabel: "blue"},
			"ownerReferences": []any{M{"apiVersion": "apps/v1", "kind": "ReplicaSet", "name": "orders-blue-rs", "uid": "rs-1", "controller": true}}},
		"spec":   M{"nodeName": "node-1"},
		"status": M{"phase": "Failed"},
	})
	m.put("pods", "pod-done", M{
		"apiVersion": "v1", "kind": "Pod",
		"metadata": M{"name": "pod-done", "namespace": "shop", "uid": "p-3", "labels": M{appLabel: "orders", trackLabel: "blue"}},
		"spec":     M{"nodeName": "node-1"},
		"status":   M{"phase": "Succeeded"},
	})

	k := &Kubernetes{Client: m.client}
	tgt := v.Target{Namespace: "shop", App: "orders"}
	ready, items, _ := k.selectedPods(t.Context(), tgt, M{appLabel: "orders", trackLabel: "blue"}, "dep-1")
	if len(ready) != 1 || len(items) != 1 || items[0].GetName() != "pod-ready" {
		t.Fatalf("selectedPods did not ignore terminal Failed/Succeeded Pods: ready=%v len=%d", ready, len(items))
	}

	// Single-port Service with an unowned/rogue EndpointSlice MUST fail with FOREIGN_BACKEND!
	svc := mustUnstructured(M{
		"apiVersion": "v1", "kind": "Service",
		"metadata": M{"name": "orders", "namespace": "shop", "uid": "svc-1"},
		"spec":     M{"type": "ClusterIP", "selector": M{appLabel: "orders", trackLabel: "blue"}, "ports": []any{M{"port": int64(80), "targetPort": int64(8080)}}},
	})
	m.put("endpointslices", "orders-rogue", M{
		"apiVersion": "discovery.k8s.io/v1", "kind": "EndpointSlice",
		"metadata":  M{"name": "orders-rogue", "namespace": "shop", "uid": "es-rogue", "labels": M{"kubernetes.io/service-name": "orders"}},
		"endpoints": []any{M{"addresses": []any{"10.0.0.99"}, "conditions": M{"ready": true}}},
	})
	err := c.Try(func() {
		k.verifyEndpoints(t.Context(), tgt, svc, 1, ready, nil, nil)
	})
	assertCode(t, err, "FOREIGN_BACKEND")
}

func TestRound2ColdRollbackScaleStableSucceedsWhenProductionDown(t *testing.T) {
	m := newIssue1KubeMock(t)
	// Production Service points to broken green track with ZERO ready Pods.
	m.put("services", "orders", M{
		"apiVersion": "v1", "kind": "Service",
		"metadata": M{"name": "orders", "namespace": "shop", "uid": "svc-1", "labels": M{appLabel: "orders"}},
		"spec":     M{"type": "ClusterIP", "selector": M{appLabel: "orders", trackLabel: "green"}, "ports": []any{M{"port": int64(80), "targetPort": int64(8080)}}},
	})
	// Idle blue slot was scaled to 0.
	m.put("deployments", "orders-blue", M{
		"apiVersion": "apps/v1", "kind": "Deployment",
		"metadata": M{"name": "orders-blue", "namespace": "shop", "uid": "dep-blue", "labels": M{appLabel: "orders", trackLabel: "blue"}},
		"spec": M{
			"replicas": int64(0),
			"selector": M{"matchLabels": M{appLabel: "orders", trackLabel: "blue"}},
			"template": M{"metadata": M{"labels": M{appLabel: "orders", trackLabel: "blue"}}, "spec": M{"containers": []any{M{"name": "app", "image": "img:v1"}}}},
		},
	})
	k := &Kubernetes{Client: m.client}
	ch := &v.Change{Resource: res("Deployment", "orders-blue"), After: v.Patch{"replicas": int64(2)}}
	task := &Task{
		Target:    v.Target{Namespace: "shop", App: "orders"},
		Action:    v.Action{Type: "scale", Name: "orders-blue", Replicas: new(2)},
		Protect:   &v.Availability{Service: "orders", MinReady: 2},
		InRestore: true,
	}
	if err := c.Try(func() { k.checkRouting(t.Context(), task, ch) }); err != nil {
		t.Fatalf("cold rollback scaleStable deadlocked when production had 0 ready Pods: %v", err)
	}

	// Forward scale MUST still fail when production Service has 0 ready Pods.
	task.InRestore = false
	if err := c.Try(func() { k.checkRouting(t.Context(), task, ch) }); err == nil {
		t.Fatal("forward checkRouting unexpectedly skipped readyService check")
	}
}

func TestRound2CheckLocalCutoverPropagatesForeignBackendError(t *testing.T) {
	m := newIssue1KubeMock(t)
	// Protected Service has an unrecognized original selector (no binding -> INVALID_BACKEND).
	svc := mustUnstructured(M{
		"apiVersion": "v1", "kind": "Service",
		"metadata": M{"name": "orders", "namespace": "shop", "uid": "svc-1"},
		"spec":     M{"type": "LoadBalancer", "externalTrafficPolicy": "Local", "selector": M{"app": "foreign"}},
	})
	k := &Kubernetes{Client: m.client, DB: newSecPropStore()}
	task := &Task{
		Target:  v.Target{Namespace: "shop", App: "orders"},
		Action:  v.Action{Type: "service", Name: "orders", LocalTrafficMode: "requireOverlap"},
		Protect: &v.Availability{Service: "orders", MinReady: 1, LocalTrafficModes: map[string]string{"orders": "requireOverlap"}},
	}
	err := c.Try(func() {
		k.checkLocalCutover(t.Context(), task, svc, map[string]string{"p1": "node-1"}, 1)
	})
	if err == nil {
		t.Fatal("checkLocalCutover swallowed servicePods error on forward protected Service")
	}
}

func TestRound2PruneClearedRemovalsAndTerminatingPodVerifyTemplate(t *testing.T) {
	// 1. pruneClearedRemovals drops keys absent from both slots, keeps keys present on either slot.
	cand := mustUnstructured(M{
		"spec": M{"template": M{"spec": M{
			"terminationGracePeriodSeconds": int64(30),
			"containers":                    []any{M{"name": "app", "env": []any{M{"name": "STILL_ON_CAND", "value": "1"}}}},
		}}},
	})
	serving := mustUnstructured(M{
		"spec": M{"template": M{"spec": M{
			"terminationGracePeriodSeconds": int64(30),
			"containers":                    []any{M{"name": "app"}},
		}}},
	})
	in := &v.ArtifactPodTemplate{
		Remove: &v.TemplateRemoval{
			Env:                           []string{"GONE_BOTH", "STILL_ON_CAND"},
			Requests:                      []string{"cpu"},
			Limits:                        []string{"cpu"},
			ReadinessProbe:                true,
			TerminationGracePeriodSeconds: true,
		},
	}
	pruned := pruneClearedRemovals(in, "app", cand, serving)
	if pruned.Remove == nil || !slices.Equal(pruned.Remove.Env, []string{"STILL_ON_CAND"}) ||
		len(pruned.Remove.Requests) != 0 || len(pruned.Remove.Limits) != 0 || pruned.Remove.ReadinessProbe || pruned.Remove.TerminationGracePeriodSeconds {
		t.Fatalf("unexpected pruned removals: %+v", pruned.Remove)
	}
	// Once cand also sheds STILL_ON_CAND and no other fields remain, pruneClearedRemovals must return nil
	// (NOT an empty non-nil &ArtifactPodTemplate{} that would fail ValidateArtifactPodTemplate on the next release!).
	candClean := serving.DeepCopy()
	if got := pruneClearedRemovals(pruned, "app", candClean, serving); got != nil {
		t.Fatalf("expected nil ArtifactPodTemplate once all fields and removals are cleared, got %+v", got)
	}
	if bindDefaultRequests(nil, "app", candClean, serving) != nil || projectedArtifactPod(candClean, "app", nil) == nil {
		t.Fatal("nil PodTemplate guards failed")
	}

	// 2. verifyTemplate skips runtime startupProbe readiness check on terminating Pods during live patrol (proof==nil).
	probe := &v.HTTPStartupProbe{Path: "/startup", Port: 8080}
	probeObj := M{"httpGet": M{"path": "/startup", "port": int64(8080), "scheme": "HTTP"}, "timeoutSeconds": int64(1), "periodSeconds": int64(10), "successThreshold": int64(1), "failureThreshold": int64(3)}
	dep := mustUnstructured(M{
		"apiVersion": "apps/v1", "kind": "Deployment",
		"metadata": M{"name": "orders-blue", "namespace": "shop"},
		"spec": M{"template": M{"spec": M{"containers": []any{M{
			"name":         "app",
			"image":        "img:v1",
			"startupProbe": probeObj,
		}}}}},
	})
	termPod := mustUnstructured(M{
		"apiVersion": "v1", "kind": "Pod",
		"metadata": M{"name": "p-term", "namespace": "shop", "deletionTimestamp": "2026-01-01T00:00:00Z"},
		"spec":     mapAt(dep, "spec", "template", "spec"),
		"status":   M{"containerStatuses": []any{M{"name": "app", "ready": false, "started": false, "state": M{"running": M{}}}}},
	})
	ref := v.VersionRef{
		Slot: v.Slot{Deployment: "orders-blue"},
		Template: &v.TemplateBinding{
			Policy:      v.TemplatePolicy{StartupProbe: probe},
			ProbeDigest: v.Digest(probeObj),
		},
	}
	k := &Kubernetes{}
	if err := c.Try(func() {
		k.verifyTemplate(t.Context(), v.Target{Namespace: "shop", App: "orders"}, ref, "app", dep, []obj{*termPod}, nil, nil)
	}); err != nil {
		t.Fatalf("verifyTemplate falsely flagged terminating Pod as RESOURCE_DRIFT: %v", err)
	}
}

func TestRound2BundleHealthRouteAndEvalReadPathAndStatefulOnDelete(t *testing.T) {
	// 1. bundleRouteReady must enforce group, kind, sectionName, and port on both sides.
	route := mustUnstructured(M{
		"apiVersion": "gateway.networking.k8s.io/v1", "kind": "HTTPRoute",
		"metadata": M{"name": "web", "namespace": "shop", "generation": int64(2)},
		"spec":     M{"parentRefs": []any{M{"name": "gw", "sectionName": "https", "port": int64(443)}}},
		"status": M{"parents": []any{
			// Mismatched kind/group or missing sectionName must NOT satisfy!
			M{
				"parentRef": M{"group": "", "kind": "Service", "name": "gw", "sectionName": "https", "port": int64(443)},
				"conditions": []any{
					M{"type": "Accepted", "status": "True", "observedGeneration": int64(2)},
					M{"type": "ResolvedRefs", "status": "True", "observedGeneration": int64(2)},
				},
			},
		}},
	})
	if bundleRouteReady(route) {
		t.Fatal("bundleRouteReady accepted parentRef with mismatched group/kind")
	}
	// Spec without sectionName must NOT match a status entry restricted to sectionName=http.
	routeNoSec := route.DeepCopy()
	routeNoSec.Object["spec"] = M{"parentRefs": []any{M{"name": "gw"}}}
	routeNoSec.Object["status"] = M{"parents": []any{
		M{
			"parentRef": M{"name": "gw", "sectionName": "http"},
			"conditions": []any{
				M{"type": "Accepted", "status": "True", "observedGeneration": int64(2)},
				M{"type": "ResolvedRefs", "status": "True", "observedGeneration": int64(2)},
			},
		},
	}}
	if bundleRouteReady(routeNoSec) {
		t.Fatal("bundleRouteReady matched un-scoped spec parentRef against sectionName-scoped status entry")
	}

	// 2. currentBundleCondition splits on LAST ]. for nested filtered arrays.
	nested := mustUnstructured(M{
		"metadata": M{"generation": int64(5)},
		"status": M{"parents": []any{M{
			"controllerName": "gw",
			"conditions":     []any{M{"type": "Accepted", "status": "True", "observedGeneration": int64(3)}},
		}}},
	})
	if currentBundleCondition(nested, ".status.parents[controllerName=gw].conditions[type=Accepted].status") {
		t.Fatal("currentBundleCondition missed stale observedGeneration on nested filtered condition")
	}

	// 3. evalReadPath must NOT match missing filter keys against "<nil>".
	root := M{"status": M{"conditions": []any{M{"status": "True"}}}}
	if _, found, err := evalReadPath(root, ".status.conditions[type=<nil>].status", true); err != nil || found {
		t.Fatalf("evalReadPath matched missing key against '<nil>': found=%v err=%v", found, err)
	}

	// 4. desiredStateful must reject OnDelete StatefulSet on statefulPatch.
	onDelSTS := mustUnstructured(M{
		"apiVersion": "apps/v1", "kind": "StatefulSet",
		"metadata": M{"name": "redis", "namespace": "data"},
		"spec":     M{"replicas": int64(3), "updateStrategy": M{"type": "OnDelete"}},
	})
	err := c.Try(func() {
		desiredStateful(onDelSTS, v.Action{Type: "statefulPatch", Name: "redis", Image: "redis:v2", Replicas: new(3), Partition: new(3)})
	})
	assertCode(t, err, v.CodeUnsupportedResource)
}

func TestRound2DaemonWaveRollingUpdateRollbackAndMissingContainerDrift(t *testing.T) {
	dm := newDaemonMockServer(t, false)
	defer dm.srv.Close()
	dsObj := makeDaemonSetObj("obs", "agent", "ds-uid", "img:v1", "RollingUpdate", 2)
	dsObj["metadata"].(M)["generation"] = int64(2)
	dm.mu.Lock()
	dm.ds = dsObj
	dm.nodes = map[string]M{
		"n1": {"metadata": M{"name": "n1", "labels": M{"role": "worker"}}},
		"n2": {"metadata": M{"name": "n2", "labels": M{"role": "worker"}}},
	}
	dm.pods["p1"] = makeDaemonPodObj("obs", "p1", "ds-uid", "n1", "rev-2", "img:v1", true)
	dm.pods["p2"] = makeDaemonPodObj("obs", "p2", "ds-uid", "n2", "rev-2", "img:v1", true)
	dm.mu.Unlock()

	k := &Kubernetes{Client: dm.client, PollInterval: time.Millisecond}
	task := &Task{
		Target:    v.Target{Namespace: "obs", App: "agent"},
		Action:    v.Action{Type: "daemonWave", Name: "agent", Container: "agent", Wave: &v.DaemonWaveSpec{Name: "all", Percent: 100}},
		InRestore: true,
		Op:        v.Operation{ID: "op-rb-wave", State: v.Started},
	}
	if err := k.Prepare(t.Context(), task); err != nil {
		t.Fatalf("prepareDaemonWave rejected RollingUpdate during rollback: %v", err)
	}
	k.Execute(t.Context(), task, false)
	if task.Op.State != v.Succeeded {
		t.Fatalf("execDaemonWave failed on RollingUpdate rollback: %+v", task.Op)
	}

	// Missing container in observeDaemonStable & observeStatefulStable must report drift.
	dsDB := newSecPropStore()
	dsRes := res("DaemonSet", "agent")
	dsRec, _ := dsDB.Create(t.Context(), store.Bindings, dsRes.BindingName("obs"), v.Binding{Target: v.Target{Namespace: "obs", App: "agent"}, Resource: dsRes})
	_, _ = dsDB.Update(t.Context(), store.Bindings, dsRec, v.BindingState{UID: "ds-uid"})
	k.DB = dsDB
	appDS := v.Application{
		Target: v.Target{Namespace: "obs", App: "agent"}, Workload: &v.WorkloadSpec{Kind: v.WorkloadDaemonSet, Name: "agent"},
		Strategy: v.StrategyWave, Container: "nonexistent",
	}
	obsDS := k.observeDaemonStable(t.Context(), appDS, v.VersionRef{Version: "v1", Image: "img:v1"})
	if !slices.ContainsFunc(obsDS.Differences, func(d v.Difference) bool { return d.Field == "container" && d.Actual == "missing" }) {
		t.Fatalf("observeDaemonStable missed missing container drift: %+v", obsDS.Differences)
	}

	sm := newStatefulMockServer(t)
	defer sm.srv.Close()
	sm.mu.Lock()
	sm.sts = makeStatefulSetObj("data", "redis", "sts-uid", "redis", "img:v1", 3, "RollingUpdate", new(int64(0)), "rev-1", "rev-1", 3)
	sm.mu.Unlock()
	stsDB := newSecPropStore()
	stsRes := res("StatefulSet", "redis")
	stsRec, _ := stsDB.Create(t.Context(), store.Bindings, stsRes.BindingName("data"), v.Binding{Target: v.Target{Namespace: "data", App: "redis"}, Resource: stsRes})
	_, _ = stsDB.Update(t.Context(), store.Bindings, stsRec, v.BindingState{UID: "sts-uid"})
	kSTS := &Kubernetes{Client: sm.client, DB: stsDB}
	appSTS := v.Application{
		Target: v.Target{Namespace: "data", App: "redis"}, Workload: &v.WorkloadSpec{Kind: v.WorkloadStatefulSet, Name: "redis", ServiceName: "redis"},
		Strategy: v.StrategyPartition, Container: "nonexistent",
	}
	obsSTS := kSTS.observeStatefulStable(t.Context(), appSTS, v.VersionRef{Version: "v1", Image: "img:v1", Replicas: 3})
	if !slices.ContainsFunc(obsSTS.Differences, func(d v.Difference) bool { return d.Field == "container" && d.Actual == "missing" }) {
		t.Fatalf("observeStatefulStable missed missing container drift: %+v", obsSTS.Differences)
	}
}

type round2DynamicMapper struct {
	meta.RESTMapper
	mu        sync.Mutex
	installed bool
	resetCnt  atomic.Int32
}

func (m *round2DynamicMapper) Reset() {
	m.resetCnt.Add(1)
}

func (m *round2DynamicMapper) RESTMapping(gk schema.GroupKind, versions ...string) (*meta.RESTMapping, error) {
	ver := "v1"
	if len(versions) > 0 && versions[0] != "" {
		ver = versions[0]
	}
	gvk := schema.GroupVersionKind{Group: gk.Group, Version: ver, Kind: gk.Kind}
	if info, ok := wellKnownGVRs[gvk]; ok {
		scope := meta.RESTScopeRoot
		if info.namespaced {
			scope = meta.RESTScopeNamespace
		}
		return &meta.RESTMapping{Resource: info.gvr, GroupVersionKind: gvk, Scope: scope}, nil
	}
	m.mu.Lock()
	ok := m.installed && gvk.Group == "widgets.example.io" && gvk.Version == "v1" && gvk.Kind == "Widget"
	m.mu.Unlock()
	if ok {
		return &meta.RESTMapping{
			Resource:         schema.GroupVersionResource{Group: "widgets.example.io", Version: "v1", Resource: "widgets"},
			GroupVersionKind: gvk,
			Scope:            meta.RESTScopeNamespace,
		}, nil
	}
	return nil, &meta.NoKindMatchError{GroupKind: gk, SearchedVersions: versions}
}

func TestRound2BundleUnknownOnNonDefinitiveWriteAndCRDPlusCRInSameBundle(t *testing.T) {
	// 1. Non-definitive 503 on Create during bundleApply must transition to Unknown (not Failed).
	srv503 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodGet {
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"NotFound","code":404}`))
			return
		}
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"ServiceUnavailable","code":503}`))
	}))
	defer srv503.Close()
	cl503, err := dynamic.NewForConfig(&rest.Config{Host: srv503.URL})
	if err != nil {
		t.Fatal(err)
	}
	bnd := v.ManifestBundle{
		Target: v.Target{Namespace: "shop", App: "infra"},
		Scope: v.BundleScope{
			Namespaces:  []string{"shop"},
			AllowedGVKs: []v.GVK{{Version: "v1", Kind: "ConfigMap"}},
		},
	}
	cmObj := mustUnstructured(M{"apiVersion": "v1", "kind": "ConfigMap", "metadata": M{"name": "cfg", "namespace": "shop"}, "data": M{"k": "v"}})
	k503 := &Kubernetes{Client: cl503, DB: newSecPropStore()}
	task := &Task{
		Target:        bnd.Target,
		Bundle:        &bnd,
		BundleObjects: []*unstructured.Unstructured{cmObj},
		Action:        v.Action{Type: "bundleApply", Name: "infra", BundleVersion: "v1", BundleDigest: "sha256:" + strings.Repeat("a", 64)},
		Op:            v.Operation{ID: "op-503", State: v.Started},
	}
	k503.Execute(t.Context(), task, false)
	if task.Op.State != v.Unknown {
		t.Fatalf("expected Unknown on non-definitive 503 Create during bundleApply, got %+v", task.Op)
	}

	// 2. CRD + CR introduced in the same bundle (even with WaitReady=false) must preview and apply cleanly!
	bm := newBundleMockServer(t)
	defer bm.srv.Close()
	mapper := &round2DynamicMapper{}
	bm.beforeWrite = func(key string) {
		if strings.HasPrefix(key, "customresourcedefinitions/") {
			mapper.mu.Lock()
			mapper.installed = true
			mapper.mu.Unlock()
		}
	}
	// Mark CRD as Established immediately upon creation in mock.
	origSrv := bm.srv
	crdHandler := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && strings.Contains(r.URL.Path, "customresourcedefinitions/widgets.widgets.example.io") {
			bm.mu.Lock()
			o, ok := bm.objects["customresourcedefinitions//widgets.widgets.example.io"]
			if ok {
				o["status"] = M{"conditions": []any{
					M{"type": "Established", "status": "True"},
					M{"type": "NamesAccepted", "status": "True"},
				}}
			}
			bm.mu.Unlock()
		}
		origSrv.Config.Handler.ServeHTTP(w, r)
	}))
	defer crdHandler.Close()
	crdClient, err := dynamic.NewForConfig(&rest.Config{Host: crdHandler.URL})
	if err != nil {
		t.Fatal(err)
	}

	crdBundle := v.ManifestBundle{
		Target:    v.Target{Namespace: "shop", App: "widgets"},
		WaitReady: false, // Even with WaitReady=false, CRD establishment + mapper reset must run before CR!
		Scope: v.BundleScope{
			Namespaces: []string{"shop"},
			AllowedGVKs: []v.GVK{
				{Group: "apiextensions.k8s.io", Version: "v1", Kind: "CustomResourceDefinition"},
				{Group: "widgets.example.io", Version: "v1", Kind: "Widget"},
			},
		},
	}
	crdManifest := mustUnstructured(M{
		"apiVersion": "apiextensions.k8s.io/v1", "kind": "CustomResourceDefinition",
		"metadata": M{"name": "widgets.widgets.example.io"},
		"spec": M{
			"group": "widgets.example.io", "scope": "Namespaced",
			"names":    M{"kind": "Widget", "plural": "widgets"},
			"versions": []any{M{"name": "v1", "served": true, "storage": true}},
		},
	})
	crManifest := mustUnstructured(M{
		"apiVersion": "widgets.example.io/v1", "kind": "Widget",
		"metadata": M{"name": "w1", "namespace": "shop"},
		"spec":     M{"size": int64(3)},
	})
	kCRD := &Kubernetes{Client: crdClient, Mapper: mapper, DB: newSecPropStore(), PollInterval: time.Millisecond}
	prev, err := kCRD.BundlePreview(t.Context(), crdBundle, "v1", "sha256:"+strings.Repeat("b", 64), []*unstructured.Unstructured{crManifest, crdManifest}, nil, false)
	if err != nil || !prev.Allowed || len(prev.Diffs) != 2 {
		t.Fatalf("BundlePreview for CRD+CR bundle failed: err=%v prev=%+v", err, prev)
	}
	applyTask := &Task{
		Target:        crdBundle.Target,
		Bundle:        &crdBundle,
		BundleObjects: []*unstructured.Unstructured{crManifest, crdManifest},
		Action:        v.Action{Type: "bundleApply", Name: "widgets", BundleVersion: "v1", BundleDigest: "sha256:" + strings.Repeat("b", 64)},
		Op:            v.Operation{ID: "op-crd", State: v.Started},
	}
	kCRD.Execute(t.Context(), applyTask, false)
	if applyTask.Op.State != v.Succeeded || mapper.resetCnt.Load() == 0 {
		t.Fatalf("CRD+CR bundleApply failed or skipped mapper reset: op=%+v resets=%d", applyTask.Op, mapper.resetCnt.Load())
	}

	// 3. bundlePreview & BundleAdoptPreview must block retired own-target bindings (RetiredUID != "").
	retDB := newSecPropStore()
	_, bindName := bundleBindingKey(v.GVK{Version: "v1", Kind: "ConfigMap"}, "shop", "cfg")
	rec, err := retDB.Create(t.Context(), store.Bindings, bindName, v.Binding{Target: bnd.Target, Resource: res("ConfigMap", "cfg")})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := retDB.Update(t.Context(), store.Bindings, rec, v.BindingState{
		BundleGVK: v.GVK{Version: "v1", Kind: "ConfigMap"}, BundleNamespace: "shop", RetiredUID: "old-pruned-uid",
	}); err != nil {
		t.Fatal(err)
	}
	bmRet := newBundleMockServer(t)
	defer bmRet.srv.Close()
	bmRet.mu.Lock()
	bmRet.objects["configmaps/shop/cfg"] = M{
		"apiVersion": "v1", "kind": "ConfigMap",
		"metadata": M{"name": "cfg", "namespace": "shop", "uid": "replacement-uid", "resourceVersion": "1"},
		"data":     M{"k": "v"},
	}
	bmRet.mu.Unlock()
	kRet := &Kubernetes{Client: bmRet.client, DB: retDB}
	if p, err := kRet.BundlePreview(t.Context(), bnd, "v1", "sha256:"+strings.Repeat("c", 64), []*unstructured.Unstructured{cmObj}, nil, false); err != nil || p.Allowed {
		t.Fatalf("BundlePreview failed to block retired own-target binding: err=%v p=%+v", err, p)
	}
	if p, err := kRet.BundleAdoptPreview(t.Context(), bnd, "v1", "sha256:"+strings.Repeat("c", 64), []*unstructured.Unstructured{cmObj}); err != nil || p.Allowed {
		t.Fatalf("BundleAdoptPreview failed to block retired own-target binding: err=%v p=%+v", err, p)
	}
	// Suppress unused import errors if any.
	_ = context.Background
	_ = json.Marshal
	_ = errors.New
	_ = apierrors.IsNotFound
	_ = metav1.GetOptions{}
}
