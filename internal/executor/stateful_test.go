package executor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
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
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/rest"
)

type statefulMockServer struct {
	mu         sync.Mutex
	sts        M
	svcs       map[string]M
	cms        map[string]M
	pods       map[string]M
	pvcs       map[string]M
	pvcWrites  atomic.Int32
	pvcDeletes atomic.Int32
	stsDeletes atomic.Int32
	stsWrites  []M
	srv        *httptest.Server
	client     dynamic.Interface
}

func newStatefulMockServer(t *testing.T) *statefulMockServer {
	t.Helper()
	ms := &statefulMockServer{
		svcs: map[string]M{},
		cms:  map[string]M{},
		pods: map[string]M{},
		pvcs: map[string]M{},
	}
	ms.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		parts := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
		nsIdx := slices.Index(parts, "namespaces")
		if nsIdx < 0 || nsIdx+2 >= len(parts) {
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"NotFound","code":404}`))
			return
		}
		plural := parts[nsIdx+2]
		name := ""
		if nsIdx+3 < len(parts) {
			name = parts[nsIdx+3]
		}

		ms.mu.Lock()
		defer ms.mu.Unlock()

		switch plural {
		case "persistentvolumeclaims":
			if r.Method == http.MethodDelete {
				ms.pvcDeletes.Add(1)
				w.WriteHeader(http.StatusForbidden)
				_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"Forbidden","code":403}`))
				return
			}
			if r.Method != http.MethodGet {
				ms.pvcWrites.Add(1)
				w.WriteHeader(http.StatusForbidden)
				_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"Forbidden","code":403}`))
				return
			}
			if name != "" {
				pvc, ok := ms.pvcs[name]
				if !ok {
					w.WriteHeader(http.StatusNotFound)
					_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"NotFound","code":404}`))
					return
				}
				_ = json.NewEncoder(w).Encode(pvc)
				return
			}
			items := make([]M, 0, len(ms.pvcs))
			for _, pvc := range ms.pvcs {
				items = append(items, pvc)
			}
			_ = json.NewEncoder(w).Encode(M{"apiVersion": "v1", "kind": "PersistentVolumeClaimList", "items": items})
			return

		case "statefulsets":
			if r.Method == http.MethodDelete {
				ms.stsDeletes.Add(1)
				w.WriteHeader(http.StatusForbidden)
				return
			}
			if r.Method == http.MethodPut {
				var body M
				if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				meta := at[M](body, "metadata")
				if meta != nil {
					gen := int64(valueInt(meta["generation"]))
					meta["generation"] = gen + 1
					meta["resourceVersion"] = fmt.Sprintf("%d", len(ms.stsWrites)+2)
				}
				cp := canonical(body).(M)
				ms.stsWrites = append(ms.stsWrites, cp)
				ms.sts = canonical(body).(M)
				_ = json.NewEncoder(w).Encode(ms.sts)
				return
			}
			if ms.sts == nil || (name != "" && at[string](at[M](ms.sts, "metadata"), "name") != name) {
				w.WriteHeader(http.StatusNotFound)
				_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"NotFound","code":404}`))
				return
			}
			_ = json.NewEncoder(w).Encode(ms.sts)
			return

		case "pods":
			items := make([]M, 0, len(ms.pods))
			for _, p := range ms.pods {
				items = append(items, p)
			}
			_ = json.NewEncoder(w).Encode(M{"apiVersion": "v1", "kind": "PodList", "items": items})
			return

		case "services":
			if name != "" {
				svc, ok := ms.svcs[name]
				if !ok {
					w.WriteHeader(http.StatusNotFound)
					_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"NotFound","code":404}`))
					return
				}
				_ = json.NewEncoder(w).Encode(svc)
				return
			}
			items := make([]M, 0, len(ms.svcs))
			for _, s := range ms.svcs {
				items = append(items, s)
			}
			_ = json.NewEncoder(w).Encode(M{"apiVersion": "v1", "kind": "ServiceList", "items": items})
			return

		case "configmaps":
			if name != "" {
				cm, ok := ms.cms[name]
				if !ok {
					w.WriteHeader(http.StatusNotFound)
					_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"NotFound","code":404}`))
					return
				}
				_ = json.NewEncoder(w).Encode(cm)
				return
			}
			items := make([]M, 0, len(ms.cms))
			for _, cm := range ms.cms {
				items = append(items, cm)
			}
			_ = json.NewEncoder(w).Encode(M{"apiVersion": "v1", "kind": "ConfigMapList", "items": items})
			return

		case "replicasets":
			_ = json.NewEncoder(w).Encode(M{"apiVersion": "apps/v1", "kind": "ReplicaSetList", "items": []any{}})
			return
		}
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"NotFound","code":404}`))
	}))
	t.Cleanup(ms.srv.Close)
	cl, err := dynamic.NewForConfig(&rest.Config{Host: ms.srv.URL, QPS: -1})
	if err != nil {
		t.Fatal(err)
	}
	ms.client = cl
	return ms
}

func makeStatefulSetObj(ns, name, uidVal, svcName, image string, replicas int64, strategyType string, partition *int64, curRev, updRev string, updatedReplicas int64) M {
	us := M{"type": strategyType}
	if partition != nil && strategyType == "RollingUpdate" {
		us["rollingUpdate"] = M{"partition": *partition}
	}
	return M{
		"apiVersion": "apps/v1",
		"kind":       "StatefulSet",
		"metadata": M{
			"name":            name,
			"namespace":       ns,
			"uid":             uidVal,
			"resourceVersion": "1",
			"generation":      int64(1),
		},
		"spec": M{
			"replicas":       replicas,
			"serviceName":    svcName,
			"selector":       M{"matchLabels": M{"app": name}},
			"updateStrategy": us,
			"template": M{
				"metadata": M{"labels": M{"app": name}},
				"spec": M{
					"containers": []any{M{"name": "redis", "image": image}},
				},
			},
			"volumeClaimTemplates": []any{
				M{
					"metadata": M{"name": "data"},
					"spec":     M{"accessModes": []any{"ReadWriteOnce"}, "resources": M{"requests": M{"storage": "20Gi"}}},
				},
			},
		},
		"status": M{
			"observedGeneration": int64(1),
			"replicas":           replicas,
			"readyReplicas":      replicas,
			"currentReplicas":    replicas - updatedReplicas,
			"updatedReplicas":    updatedReplicas,
			"currentRevision":    curRev,
			"updateRevision":     updRev,
		},
	}
}

func makeStatefulPodObj(ns, stsName, stsUID string, ord int, rev, image string, ready bool) M {
	podName := fmt.Sprintf("%s-%d", stsName, ord)
	statusStr := "True"
	if !ready {
		statusStr = "False"
	}
	return M{
		"apiVersion": "v1",
		"kind":       "Pod",
		"metadata": M{
			"name":      podName,
			"namespace": ns,
			"uid":       "pod-uid-" + podName,
			"labels": M{
				"app":                      stsName,
				"controller-revision-hash": rev,
			},
			"ownerReferences": []any{
				M{"apiVersion": "apps/v1", "kind": "StatefulSet", "name": stsName, "uid": stsUID, "controller": true},
			},
		},
		"spec": M{
			"nodeName":   fmt.Sprintf("node-%d", ord),
			"containers": []any{M{"name": "redis", "image": image}},
			"volumes":    []any{M{"name": "data", "persistentVolumeClaim": M{"claimName": fmt.Sprintf("data-%s-%d", stsName, ord)}}},
		},
		"status": M{
			"phase":             "Running",
			"conditions":        []any{M{"type": "Ready", "status": statusStr}},
			"containerStatuses": []any{M{"name": "redis", "ready": ready, "image": image, "imageID": image, "state": M{"running": M{}}}},
		},
	}
}

func TestStatefulPatchLocksPartitionToReplicasAndRollback(t *testing.T) {
	ms := newStatefulMockServer(t)
	db := newSecPropStore()
	target := v.Target{Namespace: "data", App: "redis"}
	ms.sts = makeStatefulSetObj("data", "redis", "sts-uid-1", "redis-headless", "registry.example.org/data/redis@sha256:aaaa", 5, "RollingUpdate", nil, "redis-rev1", "redis-rev1", 5)
	vctBefore := v.Digest(at[M](ms.sts, "spec")["volumeClaimTemplates"])
	db.seedBinding(target, res("StatefulSet", "redis"), v.BindingState{UID: "sts-uid-1"})

	k := &Kubernetes{Client: ms.client, DB: db}
	rep := 5

	// 1. Reject statefulPatch if caller tries to pass partition < replicas (would restart pods on write!).
	badPart := 3
	badTask := &Task{
		Target: target,
		Action: v.Action{Type: "statefulPatch", Name: "redis", Container: "redis", Image: "registry.example.org/data/redis@sha256:bbbb", Replicas: &rep, Partition: &badPart},
		Op:     v.Operation{ID: "op-bad-part"},
	}
	if err := k.Prepare(t.Context(), badTask); err == nil {
		t.Fatal("expected statefulPatch with partition < replicas to fail")
	}

	// 2. Valid statefulPatch locks partition=5 atomically in ONE write with RollingUpdate & new image.
	patchTask := &Task{
		Target: target,
		Action: v.Action{Type: "statefulPatch", Name: "redis", Container: "redis", Image: "registry.example.org/data/redis@sha256:bbbb", Replicas: &rep},
		Op:     v.Operation{ID: "op-patch-1"},
	}
	if err := k.Prepare(t.Context(), patchTask); err != nil {
		t.Fatalf("Prepare statefulPatch failed: %v", err)
	}
	k.Execute(t.Context(), patchTask, false)
	if patchTask.Op.State != v.Succeeded {
		t.Fatalf("Execute statefulPatch failed: state=%s code=%s msg=%s", patchTask.Op.State, patchTask.Op.Code, patchTask.Op.Message)
	}
	if len(ms.stsWrites) != 1 {
		t.Fatalf("expected 1 atomic write, got %d", len(ms.stsWrites))
	}
	written := ms.stsWrites[0]
	spec := at[M](written, "spec")
	us := at[M](spec, "updateStrategy")
	if us["type"] != "RollingUpdate" || valueInt(at[M](us, "rollingUpdate")["partition"]) != 5 {
		t.Fatalf("expected RollingUpdate with partition=5, got %#v", us)
	}
	if v.Digest(spec["volumeClaimTemplates"]) != vctBefore {
		t.Fatal("volumeClaimTemplates was modified during statefulPatch")
	}

	// 3. Advance partition from 5 -> 4.
	p4 := 4
	partTask := &Task{
		Target: target,
		Action: v.Action{Type: "statefulPartition", Name: "redis", Partition: &p4},
		Op:     v.Operation{ID: "op-part-4"},
	}
	if err := k.Prepare(t.Context(), partTask); err != nil {
		t.Fatalf("Prepare statefulPartition failed: %v", err)
	}
	k.Execute(t.Context(), partTask, false)
	if partTask.Op.State != v.Succeeded {
		t.Fatalf("Execute statefulPartition failed: %+v", partTask.Op)
	}
	if valueInt(at[M](at[M](at[M](ms.sts, "spec"), "updateStrategy"), "rollingUpdate")["partition"]) != 4 {
		t.Fatalf("expected live partition=4, got %#v", at[M](ms.sts, "spec")["updateStrategy"])
	}

	// 4. Backward-compatible rollback: undo partition 4->5, then undo statefulPatch (image v2->v1, partition 5->0).
	undoPart := &Task{
		Target:    target,
		Action:    v.Action{Type: "statefulPartition", Name: "redis", Partition: &p4},
		Undo:      partTask.Op.Change,
		InRestore: true,
		Op:        v.Operation{ID: "op-undo-part"},
	}
	if err := k.Prepare(t.Context(), undoPart); err != nil {
		t.Fatalf("Prepare undo partition failed: %v", err)
	}
	k.Execute(t.Context(), undoPart, false)
	if undoPart.Op.State != v.Succeeded {
		t.Fatalf("Execute undo partition failed: %+v", undoPart.Op)
	}

	undoPatch := &Task{
		Target:    target,
		Action:    v.Action{Type: "statefulPatch", Name: "redis", Container: "redis"},
		Undo:      patchTask.Op.Change,
		InRestore: true,
		Op:        v.Operation{ID: "op-undo-patch"},
	}
	if err := k.Prepare(t.Context(), undoPatch); err != nil {
		t.Fatalf("Prepare undo patch failed: %v", err)
	}
	k.Execute(t.Context(), undoPatch, false)
	if undoPatch.Op.State != v.Succeeded {
		t.Fatalf("Execute undo patch failed: %+v", undoPatch.Op)
	}

	// Final restored state: old image, partition=0, unchanged VCT, 0 PVC deletes/writes, 0 STS deletes.
	finalSpec := at[M](ms.sts, "spec")
	if at[string](at[[]any](at[M](at[M](finalSpec, "template"), "spec"), "containers")[0].(M), "image") != "registry.example.org/data/redis@sha256:aaaa" {
		t.Fatal("rollback did not restore previous StatefulSet image")
	}
	if valueInt(at[M](at[M](finalSpec, "updateStrategy"), "rollingUpdate")["partition"]) != 0 {
		t.Fatalf("rollback did not restore partition=0: %#v", finalSpec["updateStrategy"])
	}
	if v.Digest(finalSpec["volumeClaimTemplates"]) != vctBefore {
		t.Fatal("volumeClaimTemplates changed during rollback")
	}
	if ms.pvcDeletes.Load() != 0 || ms.pvcWrites.Load() != 0 || ms.stsDeletes.Load() != 0 {
		t.Fatalf("unexpected destructive calls: pvcDeletes=%d pvcWrites=%d stsDeletes=%d", ms.pvcDeletes.Load(), ms.pvcWrites.Load(), ms.stsDeletes.Load())
	}
}

func TestStatefulReadyEnforcesPartitionIsolation(t *testing.T) {
	ms := newStatefulMockServer(t)
	db := newSecPropStore()
	target := v.Target{Namespace: "data", App: "redis"}
	imgV1 := "registry.example.org/data/redis@sha256:aaaa"
	imgV2 := "registry.example.org/data/redis@sha256:bbbb"
	p3 := int64(3)
	ms.sts = makeStatefulSetObj("data", "redis", "sts-uid-1", "redis-headless", imgV2, 5, "RollingUpdate", &p3, "rev-1", "rev-2", 2)

	// Pods 0,1,2 on rev-1 (untouched); Pods 3,4 on rev-2 (updated).
	for ord := range 5 {
		if ord < 3 {
			ms.pods[fmt.Sprintf("redis-%d", ord)] = makeStatefulPodObj("data", "redis", "sts-uid-1", ord, "rev-1", imgV1, true)
		} else {
			ms.pods[fmt.Sprintf("redis-%d", ord)] = makeStatefulPodObj("data", "redis", "sts-uid-1", ord, "rev-2", imgV2, true)
		}
	}

	k := &Kubernetes{Client: ms.client, DB: db}
	part := 3
	rep := 5
	readyTask := &Task{
		Target: target,
		Action: v.Action{Type: "statefulReady", Name: "redis", Container: "redis", Partition: &part, Image: imgV2, Replicas: &rep},
		Op:     v.Operation{ID: "op-ready-3"},
	}
	if err := k.Prepare(t.Context(), readyTask); err != nil {
		t.Fatalf("Prepare statefulReady failed: %v", err)
	}
	k.Execute(t.Context(), readyTask, false)
	if readyTask.Op.State != v.Succeeded {
		t.Fatalf("expected statefulReady to succeed, got state=%s code=%s msg=%s", readyTask.Op.State, readyTask.Op.Code, readyTask.Op.Message)
	}
	if valueInt(readyTask.Op.Result["updatedOrdinals"]) != 2 || valueInt(readyTask.Op.Result["untouchedOrdinals"]) != 3 {
		t.Fatalf("unexpected ordinal counts: %#v", readyTask.Op.Result)
	}

	// The plan carries the container on statefulPatch. The same image may
	// be used with two different immutable ConfigMaps across a partition.
	task := &Task{
		Target:   target,
		Action:   v.Action{Type: "statefulReady", Name: "redis", Partition: &part, Image: imgV2, Replicas: &rep},
		Expected: &v.Run{Plan: v.Plan{Steps: []v.Step{{Action: v.Action{Type: "statefulPatch", Name: "redis", Container: "redis"}}}}},
		Release:  &v.ReleaseRecord{Stable: &v.VersionRef{Image: imgV2, ConfigMap: "old"}, Candidate: v.VersionRef{Image: imgV2, ConfigMap: "new"}},
	}
	sts := mustUnstructured(makeStatefulSetObj("data", "redis", "sts-uid-1", "redis-headless", imgV2, 5, "RollingUpdate", &p3, "rev-1", "rev-2", 2))
	spec := mapAt(sts, "spec", "template", "spec")
	spec["containers"].([]any)[0].(M)["envFrom"] = []any{M{"configMapRef": M{"name": "new"}}}
	spec["containers"] = append(spec["containers"].([]any), M{"name": "sidecar", "image": "logger:v1"})
	setConfig := func(ord int, config string) {
		ms.mu.Lock()
		defer ms.mu.Unlock()
		pod := ms.pods[fmt.Sprintf("redis-%d", ord)]
		ct := pod["spec"].(M)["containers"].([]any)[0].(M)
		status := pod["status"].(M)["containerStatuses"].([]any)[0].(M)
		status["image"], status["imageID"] = imgV2, imgV2
		ct["image"] = imgV2
		ct["envFrom"] = []any{M{"configMapRef": M{"name": config}}}
	}
	for ord := range rep {
		setConfig(ord, c.Pick(ord < part, "old", "new"))
	}
	if _, ready := k.checkStatefulPartitionReady(t.Context(), task, sts); !ready {
		t.Fatal("valid two-sided configuration was not ready")
	}
	setConfig(0, "new")
	if _, ready := k.checkStatefulPartitionReady(t.Context(), task, sts); ready {
		t.Fatal("untouched Pod accepted candidate configuration")
	}
	setConfig(0, "old")
	setConfig(4, "old")
	if _, ready := k.checkStatefulPartitionReady(t.Context(), task, sts); ready {
		t.Fatal("updated Pod accepted stale configuration")
	}

	// Now simulate partition isolation breach: pod-2 (ordinal 2 < partition 3) mistakenly moved to rev-2!
	ms.mu.Lock()
	ms.pods["redis-2"] = makeStatefulPodObj("data", "redis", "sts-uid-1", 2, "rev-2", imgV2, true)
	ms.mu.Unlock()

	breachTask := &Task{
		Target: target,
		Action: v.Action{Type: "statefulReady", Name: "redis", Container: "redis", Partition: &part, Image: imgV2, Replicas: &rep},
		Op:     v.Operation{ID: "op-ready-breach"},
	}
	if err := k.Prepare(t.Context(), breachTask); err != nil {
		t.Fatalf("Prepare failed: %v", err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	k.Execute(ctx, breachTask, false)
	if breachTask.Op.State != v.Failed || breachTask.Op.Code != "RESOURCE_DRIFT" || !strings.Contains(breachTask.Op.Message, "partition isolation violated") {
		t.Fatalf("expected immediate RESOURCE_DRIFT on partition isolation violation, got state=%s code=%s msg=%s", breachTask.Op.State, breachTask.Op.Code, breachTask.Op.Message)
	}
}

func TestStatefulNonzeroStartUsesRelativePartitionAndAbsoluteClaims(t *testing.T) {
	ms := newStatefulMockServer(t)
	k := &Kubernetes{Client: ms.client, DB: newSecPropStore()}
	task := &Task{Target: v.Target{Namespace: "data", App: "redis"}, Action: v.Action{
		Type: "statefulReady", Name: "redis", Container: "redis", Partition: new(2), Image: "redis:v2", Replicas: new(3),
	}}
	sts := mustUnstructured(makeStatefulSetObj("data", "redis", "uid", "headless", "redis:v2", 3, "RollingUpdate", new(int64(2)), "old", "new", 1))
	mapAt(sts, "spec")["ordinals"] = M{"start": int64(7)}
	for ord := 7; ord <= 9; ord++ {
		rev, image := "old", "redis:v1"
		if ord == 9 {
			rev, image = "new", "redis:v2"
		}
		ms.pods[fmt.Sprintf("redis-%d", ord)] = makeStatefulPodObj("data", "redis", "uid", ord, rev, image, true)
	}
	for _, ord := range []int{0, 7, 8, 9} {
		name := fmt.Sprintf("data-redis-%d", ord)
		ms.pvcs[name] = M{"apiVersion": "v1", "kind": "PersistentVolumeClaim", "metadata": M{"name": name, "namespace": "data", "uid": name}}
	}
	if claims, digest := k.listStatefulPVCs(t.Context(), task.Target, sts, nil); digest == "" || !slices.Equal(claims, []string{"data-redis-7", "data-redis-8", "data-redis-9"}) {
		t.Fatalf("claimed stale PVCs or missed current claims: %v", claims)
	}
	if facts, ok := k.checkStatefulPartitionReady(t.Context(), task, sts); !ok {
		t.Fatalf("ordinals 7 and 8 must remain on the old revision, 9 must be updated: %+v", facts)
	}
	ms.mu.Lock()
	ms.pods["redis-8"] = makeStatefulPodObj("data", "redis", "uid", 8, "new", "redis:v2", true)
	ms.mu.Unlock()
	assertCode(t, c.Try(func() { k.checkStatefulPartitionReady(t.Context(), task, sts) }), "RESOURCE_DRIFT")
}

func TestStatefulAdoptionRecordsReadOnlyPVCsAndChecksStable(t *testing.T) {
	ms := newStatefulMockServer(t)
	db := newSecPropStore()
	target := v.Target{Namespace: "data", App: "redis"}
	imgV1 := "registry.example.org/data/redis@sha256:aaaa"
	p0 := int64(0)
	ms.sts = makeStatefulSetObj("data", "redis", "sts-uid-1", "redis-headless", imgV1, 3, "RollingUpdate", &p0, "rev-1", "rev-1", 3)
	ms.svcs["redis-headless"] = M{
		"apiVersion": "v1", "kind": "Service",
		"metadata": M{"name": "redis-headless", "namespace": "data", "uid": "svc-uid-1"},
		"spec":     M{"clusterIP": "None", "selector": M{"app": "redis"}},
	}
	for ord := range 3 {
		ms.pods[fmt.Sprintf("redis-%d", ord)] = makeStatefulPodObj("data", "redis", "sts-uid-1", ord, "rev-1", imgV1, true)
		pvcName := fmt.Sprintf("data-redis-%d", ord)
		ms.pvcs[pvcName] = M{
			"apiVersion": "v1", "kind": "PersistentVolumeClaim",
			"metadata": M{"name": pvcName, "namespace": "data", "uid": "pvc-uid-" + pvcName},
			"status":   M{"phase": "Bound"},
		}
	}

	app := v.Application{
		Target: target,
		Workload: &v.WorkloadSpec{
			Kind:        v.WorkloadStatefulSet,
			Name:        "redis",
			ServiceName: "redis-headless",
		},
		Strategy:          v.StrategyPartition,
		Partitions:        []int{2, 0},
		Container:         "redis",
		DataCompatibility: v.DataCompatibilityForwardOnly,
		Versions:          []v.Artifact{{Version: "v1.0.0", Image: imgV1, Replicas: 3}},
		Risk:              v.RiskPolicy{MaxReplicas: 5},
	}

	k := &Kubernetes{Client: ms.client, DB: db}
	ref, err := k.InspectAdoption(t.Context(), app, "v1.0.0")
	if err != nil {
		t.Fatalf("InspectAdoption failed: %v", err)
	}
	if ref.Version != "v1.0.0" || ref.Adopted == nil {
		t.Fatalf("unexpected ref: %+v", ref)
	}
	wantPVCs := []string{"data-redis-0", "data-redis-1", "data-redis-2"}
	if !slices.Equal(ref.Adopted.ReadOnlyPVCs, wantPVCs) {
		t.Fatalf("ReadOnlyPVCs=%v, want %v", ref.Adopted.ReadOnlyPVCs, wantPVCs)
	}
	// PVCs must NOT appear in mutable Adopted.Resources.
	for _, b := range ref.Adopted.Resources {
		if b.Resource.Kind == "PersistentVolumeClaim" {
			t.Fatalf("PVC must not be added to mutable Adopted.Resources: %+v", b)
		}
	}
	if ms.pvcWrites.Load() != 0 || ms.pvcDeletes.Load() != 0 {
		t.Fatalf("expected 0 PVC writes/deletes during adoption, got writes=%d deletes=%d", ms.pvcWrites.Load(), ms.pvcDeletes.Load())
	}

	// Reject mismatched serviceName.
	badApp := app
	badW := *app.Workload
	badW.ServiceName = "wrong-headless"
	badApp.Workload = &badW
	if _, err := k.InspectAdoption(t.Context(), badApp, "v1.0.0"); err == nil {
		t.Fatal("expected adoption to fail on mismatched serviceName")
	}

	// Seed bindings and test CheckStable + ObserveStable.
	db.seedBinding(target, res("StatefulSet", "redis"), v.BindingState{UID: "sts-uid-1"})
	if err := k.CheckStable(t.Context(), app, ref); err != nil {
		t.Fatalf("CheckStable failed: %v", err)
	}
	obs, err := k.ObserveStable(t.Context(), app, ref)
	if err != nil || obs.Status != "Healthy" || obs.ObservedVersion != "v1.0.0" {
		t.Fatalf("ObserveStable unexpected: obs=%+v err=%v", obs, err)
	}
	// The first reviewed release after upgrade supplies evidence for both
	// directions without rewriting the older adoption.
	legacy := ref
	legacy.PVCIdentityDigest = ""
	preview := &v.Preview{Target: target, Release: &v.ReleaseRecord{Stable: &legacy}}
	sts := mustUnstructured(ms.sts)
	k.pinStatefulPVCs(t.Context(), preview, sts)
	if ref.PVCIdentityDigest == "" || legacy.PVCIdentityDigest != "" || preview.Release.Candidate.PVCIdentityDigest != ref.PVCIdentityDigest || preview.Release.Stable.PVCIdentityDigest != ref.PVCIdentityDigest {
		t.Fatalf("failed to pin the legacy release and rollback to the reviewed PVCs: %+v", preview.Release)
	}
	ms.mu.Lock()
	claim := ms.pvcs["data-redis-1"]
	delete(ms.pvcs, "data-redis-1")
	ms.mu.Unlock()
	if err := k.CheckStable(t.Context(), app, ref); !isFault(err, "RESOURCE_DRIFT") {
		t.Fatalf("stable check accepted missing PVC: %v", err)
	}
	ms.mu.Lock()
	ms.pvcs["data-redis-1"] = claim
	meta := claim["metadata"].(M)
	previous := meta["uid"]
	meta["uid"] = "new-uid"
	ms.mu.Unlock()
	undo := &Task{Target: target, Release: preview.Release, InRestore: true}
	assertCode(t, c.Try(func() { k.verifyStatefulPVCs(t.Context(), undo, sts, nil) }), "RESOURCE_DRIFT")
	// A task already in flight at upgrade has no historical PVC UIDs.
	// It still has to satisfy the approved image and all readiness gates.
	preUpgrade := &Task{
		Target:  target,
		Action:  v.Action{Type: "statefulReady", Name: "redis", Container: "redis", Partition: new(0), Replicas: new(3), Image: imgV1},
		Release: &v.ReleaseRecord{Candidate: legacy, Stable: &legacy},
	}
	if _, ok := k.checkStatefulPartitionReady(t.Context(), preUpgrade, sts); !ok {
		t.Fatal("healthy pre-upgrade task failed to resume")
	}
	preUpgrade.Action.Image = "redis:wrong"
	if _, ok := k.checkStatefulPartitionReady(t.Context(), preUpgrade, sts); ok {
		t.Fatal("pre-upgrade task bypassed its approved image check")
	}
	ms.mu.Lock()
	meta["uid"] = previous
	ms.mu.Unlock()
	if err := k.CheckStable(t.Context(), app, ref); err != nil {
		t.Fatalf("unchanged PVC identity should be stable: %v", err)
	}
	ms.mu.Lock()
	delete(ms.pods, "redis-1")
	ms.mu.Unlock()
	if err := k.CheckStable(t.Context(), app, ref); !isFault(err, "RESOURCE_DRIFT") {
		t.Fatalf("stable check accepted missing ordinal: %v", err)
	}
	if obs, err := k.ObserveStable(t.Context(), app, ref); err != nil || obs.Status != "Unhealthy" || obs.Health != "Unhealthy" {
		t.Fatalf("stale 3/3 controller status concealed missing Pod: %+v, %v", obs, err)
	}
}

func TestPropertyStatefulPartitionIsolation(t *testing.T) {
	rng := rand.New(rand.NewPCG(0x57a7ef01, 0x00010002))
	ms := newStatefulMockServer(t)
	db := newSecPropStore()
	k := &Kubernetes{Client: ms.client, DB: db}
	target := v.Target{Namespace: "data", App: "db"}
	imgV1 := "registry.example.org/data/db@sha256:1111"
	imgV2 := "registry.example.org/data/db@sha256:2222"

	for i := range 100 {
		replicas := int64(2 + rng.IntN(7)) // 2..8
		part := int64(rng.IntN(int(replicas) + 1))
		pInt := int(part)
		rInt := int(replicas)

		updRev := "rev-new"
		curRev := "rev-old"
		if part == 0 && rng.IntN(2) == 0 {
			curRev = updRev
		}

		ms.mu.Lock()
		ms.pods = map[string]M{}
		var updatedReplicas int64
		allUpdatedReady := true
		allUntouchedReady := true
		isolationViolated := false
		for ord := int64(0); ord < replicas; ord++ {
			ready := rng.IntN(5) != 0 // 80% ready
			var rev, img string
			if ord < part {
				switch rng.IntN(6) {
				case 0:
					// Deliberate partition isolation breach!
					rev, img = updRev, imgV2
					if curRev != updRev {
						isolationViolated = true
					}
					updatedReplicas++
				default:
					rev, img = curRev, imgV1
				}
				if !ready || (curRev != "" && rev != curRev) {
					allUntouchedReady = false
				}
			} else {
				switch rng.IntN(5) {
				case 0:
					rev, img = curRev, imgV1
					if curRev == updRev {
						updatedReplicas++
					}
				default:
					rev, img = updRev, imgV2
					updatedReplicas++
				}
				if !ready || rev != updRev || img != imgV2 {
					allUpdatedReady = false
				}
			}
			ms.pods[fmt.Sprintf("db-%d", ord)] = makeStatefulPodObj("data", "db", "sts-prop", int(ord), rev, img, ready)
		}
		ms.sts = makeStatefulSetObj("data", "db", "sts-prop", "db-hl", imgV2, replicas, "RollingUpdate", &part, curRev, updRev, updatedReplicas)
		if !allUpdatedReady || !allUntouchedReady {
			at[M](ms.sts, "status")["readyReplicas"] = replicas - 1
		}
		ms.mu.Unlock()

		var gotReady bool
		o := c.Must(k.get(t.Context(), target, res("StatefulSet", "db")))
		err := c.Try(func() {
			_, gotReady = k.checkStatefulPartitionReady(t.Context(), &Task{
				Target: target,
				Action: v.Action{Type: "statefulReady", Name: "db", Container: "redis", Partition: &pInt, Image: imgV2, Replicas: &rInt},
			}, o)
		})

		if isolationViolated {
			var f *v.Error
			if !errors.As(err, &f) || f.Code != "RESOURCE_DRIFT" {
				t.Fatalf("case=%d replicas=%d part=%d: expected RESOURCE_DRIFT on isolation breach, got ready=%v err=%v", i, replicas, part, gotReady, err)
			}
			continue
		}
		if err != nil {
			t.Fatalf("case=%d unexpected err: %v", i, err)
		}
		wantReady := allUpdatedReady && allUntouchedReady && (part != 0 || curRev == updRev) && (updatedReplicas == replicas-part || (curRev == updRev && updatedReplicas == replicas))
		if gotReady != wantReady {
			t.Fatalf("case=%d replicas=%d part=%d curRev=%s updRev=%s updCount=%d: gotReady=%v wantReady=%v",
				i, replicas, part, curRev, updRev, updatedReplicas, gotReady, wantReady)
		}
	}
}
