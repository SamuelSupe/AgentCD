package executor

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	v "agentcd/api/v1alpha1"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/rest"
)

type daemonMockServer struct {
	mu               sync.Mutex
	ds               M
	nodes            map[string]M
	pods             map[string]M
	nextPodSeq       int
	autoReplaceReady bool
	replaceDelay     time.Duration
	inFlight         int32
	maxInFlight      int32
	deletedPods      []string
	srv              *httptest.Server
	client           dynamic.Interface
}

func newDaemonMockServer(t *testing.T, autoReplaceReady bool) *daemonMockServer {
	t.Helper()
	dm := &daemonMockServer{
		nodes:            map[string]M{},
		pods:             map[string]M{},
		autoReplaceReady: autoReplaceReady,
	}
	dm.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		parts := strings.Split(strings.Trim(r.URL.Path, "/"), "/")

		dm.mu.Lock()
		defer dm.mu.Unlock()

		// Cluster-scoped nodes: /api/v1/nodes
		if len(parts) >= 3 && parts[2] == "nodes" {
			sel := r.URL.Query().Get("labelSelector")
			items := make([]M, 0, len(dm.nodes))
			for _, n := range dm.nodes {
				if sel == "" || nodeMatchesSimpleSelector(n, sel) {
					items = append(items, n)
				}
			}
			_ = json.NewEncoder(w).Encode(M{"apiVersion": "v1", "kind": "NodeList", "items": items})
			return
		}

		nsIdx := slices.Index(parts, "namespaces")
		if nsIdx < 0 || nsIdx+2 >= len(parts) {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		plural := parts[nsIdx+2]
		name := ""
		if nsIdx+3 < len(parts) {
			name = parts[nsIdx+3]
		}

		switch plural {
		case "daemonsets":
			if r.Method == http.MethodPut {
				var body M
				if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				meta := at[M](body, "metadata")
				meta["generation"] = int64(valueInt(meta["generation"])) + 1
				meta["resourceVersion"] = fmt.Sprintf("%d", valueInt(meta["resourceVersion"])+1)
				dm.ds = canonical(body).(M)
				_ = json.NewEncoder(w).Encode(dm.ds)
				return
			}
			if dm.ds == nil {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			_ = json.NewEncoder(w).Encode(dm.ds)
			return

		case "pods":
			if r.Method == http.MethodDelete && name != "" {
				old, ok := dm.pods[name]
				if !ok {
					w.WriteHeader(http.StatusNotFound)
					return
				}
				dm.deletedPods = append(dm.deletedPods, name)
				nodeName := at[string](at[M](old, "spec"), "nodeName")
				delete(dm.pods, name)

				cur := atomic.AddInt32(&dm.inFlight, 1)
				for {
					prev := atomic.LoadInt32(&dm.maxInFlight)
					if cur <= prev || atomic.CompareAndSwapInt32(&dm.maxInFlight, prev, cur) {
						break
					}
				}

				// Spawn replacement pod using current DS template.
				dm.nextPodSeq++
				newName := fmt.Sprintf("agent-%s-%d", nodeName, dm.nextPodSeq)
				dsUID := at[string](at[M](dm.ds, "metadata"), "uid")
				dsImg := at[string](at[[]any](at[M](at[M](at[M](dm.ds, "spec"), "template"), "spec"), "containers")[0].(M), "image")
				newRev := fmt.Sprintf("rev-gen-%d", valueInt(at[M](dm.ds, "metadata")["generation"]))
				readyStatus := "False"
				if dm.autoReplaceReady && dm.replaceDelay == 0 {
					readyStatus = "True"
					atomic.AddInt32(&dm.inFlight, -1)
				}
				dm.pods[newName] = makeDaemonPodObj("ops", newName, dsUID, nodeName, newRev, dsImg, readyStatus == "True")
				if dm.autoReplaceReady && dm.replaceDelay > 0 {
					delay := dm.replaceDelay
					go func(pName string) {
						time.Sleep(delay)
						dm.mu.Lock()
						if p, exists := dm.pods[pName]; exists {
							at[M](p, "status")["conditions"] = []any{M{"type": "Ready", "status": "True"}}
						}
						dm.mu.Unlock()
						atomic.AddInt32(&dm.inFlight, -1)
					}(newName)
				}
				_ = json.NewEncoder(w).Encode(M{"apiVersion": "v1", "kind": "Status", "status": "Success"})
				return
			}
			items := make([]M, 0, len(dm.pods))
			for _, p := range dm.pods {
				items = append(items, p)
			}
			_ = json.NewEncoder(w).Encode(M{"apiVersion": "v1", "kind": "PodList", "items": items})
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	t.Cleanup(dm.srv.Close)
	cl, err := dynamic.NewForConfig(&rest.Config{Host: dm.srv.URL, QPS: -1})
	if err != nil {
		t.Fatal(err)
	}
	dm.client = cl
	return dm
}

func nodeMatchesSimpleSelector(node M, sel string) bool {
	lbls := at[M](at[M](node, "metadata"), "labels")
	for pair := range strings.SplitSeq(sel, ",") {
		k, val, ok := strings.Cut(pair, "=")
		if !ok || fmt.Sprint(lbls[k]) != val {
			return false
		}
	}
	return true
}

func makeDaemonSetObj(ns, name, uidVal, image, stratType string, desired int64) M {
	us := M{"type": stratType}
	if stratType == "RollingUpdate" {
		us["rollingUpdate"] = M{"maxUnavailable": int64(1)}
	}
	return M{
		"apiVersion": "apps/v1",
		"kind":       "DaemonSet",
		"metadata": M{
			"name":            name,
			"namespace":       ns,
			"uid":             uidVal,
			"resourceVersion": "1",
			"generation":      int64(1),
		},
		"spec": M{
			"selector":       M{"matchLabels": M{"app": name}},
			"updateStrategy": us,
			"template": M{
				"metadata": M{"labels": M{"app": name}},
				"spec": M{
					"containers": []any{M{"name": "agent", "image": image}},
				},
			},
		},
		"status": M{
			"observedGeneration":     int64(1),
			"desiredNumberScheduled": desired,
			"currentNumberScheduled": desired,
			"updatedNumberScheduled": desired,
			"numberReady":            desired,
			"numberUnavailable":      int64(0),
		},
	}
}

func makeDaemonPodObj(ns, podName, dsUID, nodeName, rev, image string, ready bool) M {
	status := "True"
	if !ready {
		status = "False"
	}
	return M{
		"apiVersion": "v1",
		"kind":       "Pod",
		"metadata": M{
			"name":      podName,
			"namespace": ns,
			"uid":       "uid-" + podName,
			"labels": M{
				"app":                      "log-agent",
				"controller-revision-hash": rev,
			},
			"ownerReferences": []any{
				M{"apiVersion": "apps/v1", "kind": "DaemonSet", "name": "log-agent", "uid": dsUID, "controller": true},
			},
		},
		"spec": M{
			"nodeName":   nodeName,
			"containers": []any{M{"name": "agent", "image": image}},
		},
		"status": M{
			"phase":      "Running",
			"conditions": []any{M{"type": "Ready", "status": status}},
		},
	}
}

func TestDaemonPatchWavesMaxUnavailableAndRollback(t *testing.T) {
	dm := newDaemonMockServer(t, true)
	dm.replaceDelay = 15 * time.Millisecond
	db := newSecPropStore()
	target := v.Target{Namespace: "ops", App: "log-agent"}
	imgV1 := "registry.example.org/ops/agent@sha256:1111"
	imgV2 := "registry.example.org/ops/agent@sha256:2222"

	// 6 nodes: node-0, node-1 have role=canary; node-2..5 have role=general.
	dm.ds = makeDaemonSetObj("ops", "log-agent", "ds-uid-1", imgV1, "RollingUpdate", 6)
	for i := range 6 {
		n := fmt.Sprintf("node-%d", i)
		role := "general"
		if i < 2 {
			role = "canary"
		}
		dm.nodes[n] = M{"apiVersion": "v1", "kind": "Node", "metadata": M{"name": n, "labels": M{"role": role}}}
		pName := fmt.Sprintf("agent-%s-0", n)
		dm.pods[pName] = makeDaemonPodObj("ops", pName, "ds-uid-1", n, "rev-1", imgV1, true)
	}
	db.seedBinding(target, res("DaemonSet", "log-agent"), v.BindingState{UID: "ds-uid-1"})

	k := &Kubernetes{Client: dm.client, DB: db, PollInterval: 10 * time.Millisecond}

	// 1. daemonPatch switches strategy to OnDelete and updates image -> 0 pods deleted!
	patchTask := &Task{
		Target: target,
		Action: v.Action{Type: "daemonPatch", Name: "log-agent", Container: "agent", Image: imgV2},
		Op:     v.Operation{ID: "op-ds-patch"},
	}
	if err := k.Prepare(t.Context(), patchTask); err != nil {
		t.Fatalf("Prepare daemonPatch failed: %v", err)
	}
	k.Execute(t.Context(), patchTask, false)
	if patchTask.Op.State != v.Succeeded {
		t.Fatalf("Execute daemonPatch failed: %+v", patchTask.Op)
	}
	us := at[M](at[M](dm.ds, "spec"), "updateStrategy")
	if us["type"] != "OnDelete" || us["rollingUpdate"] != nil {
		t.Fatalf("expected clean OnDelete strategy, got %#v", us)
	}
	if len(dm.deletedPods) != 0 {
		t.Fatalf("daemonPatch must cause 0 immediate pod restarts, got %v", dm.deletedPods)
	}

	// 2. Wave 1: nodeSelector role=canary with maxUnavailable=1 -> upgrades only 2 canary nodes sequentially!
	wave1 := &Task{
		Target:               target,
		ApplicationContainer: "agent",
		Action: v.Action{
			Type:  "daemonWave",
			Name:  "log-agent",
			Image: imgV2,
			Wave:  &v.DaemonWaveSpec{Name: "canary", NodeSelector: map[string]string{"role": "canary"}, MaxUnavailable: 1},
		},
		Op: v.Operation{ID: "op-wave-1"},
	}
	if err := k.Prepare(t.Context(), wave1); err != nil {
		t.Fatalf("Prepare wave1 failed: %v", err)
	}
	k.Execute(t.Context(), wave1, false)
	if wave1.Op.State != v.Succeeded {
		t.Fatalf("Execute wave1 failed: %+v", wave1.Op)
	}
	if valueInt(wave1.Op.Result["targetNodes"]) != 2 || valueInt(wave1.Op.Result["upgraded"]) != 2 {
		t.Fatalf("unexpected wave1 summary: %#v", wave1.Op.Result)
	}
	if atomic.LoadInt32(&dm.maxInFlight) > 1 {
		t.Fatalf("maxUnavailable=1 violated: maxInFlight=%d", atomic.LoadInt32(&dm.maxInFlight))
	}

	// 3. Rollback template back to imgV1 (preserving OnDelete on live DS for wave rollback test).
	dm.mu.Lock()
	at[[]any](at[M](at[M](at[M](dm.ds, "spec"), "template"), "spec"), "containers")[0].(M)["image"] = imgV1
	at[M](dm.ds, "metadata")["generation"] = int64(3)
	beforeRollbackDeletes := len(dm.deletedPods)
	dm.mu.Unlock()

	// Wave rollback (InRestore=true): must ONLY replace the 2 upgraded canary pods, leaving 4 untouched general pods alone!
	rbWave := &Task{
		Target:               target,
		ApplicationContainer: "agent",
		InRestore:            true,
		Action: v.Action{
			Type:  "daemonWave",
			Name:  "log-agent",
			Image: imgV2, // forward image on original step; InRestore must follow restored DS template (imgV1)!
			Wave:  &v.DaemonWaveSpec{Name: "rollback-all", Percent: 100, MaxUnavailable: 2},
		},
		Op: v.Operation{ID: "op-wave-rb"},
	}
	if err := k.Prepare(t.Context(), rbWave); err != nil {
		t.Fatalf("Prepare rbWave failed: %v", err)
	}
	k.Execute(t.Context(), rbWave, false)
	if rbWave.Op.State != v.Succeeded {
		t.Fatalf("Execute rbWave failed: %+v", rbWave.Op)
	}
	dm.mu.Lock()
	rbDeletes := len(dm.deletedPods) - beforeRollbackDeletes
	dm.mu.Unlock()
	if rbDeletes != 2 {
		t.Fatalf("expected rollback to touch only the 2 upgraded canary nodes, got %d deletions", rbDeletes)
	}
}

func TestDaemonWaveSummaryCompactnessLargeFleet(t *testing.T) {
	// 60 nodes where replacement pods never become ready -> timeout must cap failedNodes at MaxFailedWaveNodes (16).
	dm := newDaemonMockServer(t, false)
	db := newSecPropStore()
	target := v.Target{Namespace: "ops", App: "log-agent"}
	imgV1 := "registry.example.org/ops/agent@sha256:1111"
	imgV2 := "registry.example.org/ops/agent@sha256:2222"

	dm.ds = makeDaemonSetObj("ops", "log-agent", "ds-uid-big", imgV2, "OnDelete", 60)
	for i := range 60 {
		n := fmt.Sprintf("worker-node-very-long-hostname-%03d.cluster.internal", i)
		dm.nodes[n] = M{"apiVersion": "v1", "kind": "Node", "metadata": M{"name": n}}
		pName := fmt.Sprintf("agent-%03d", i)
		dm.pods[pName] = makeDaemonPodObj("ops", pName, "ds-uid-big", n, "rev-1", imgV1, true)
	}

	k := &Kubernetes{Client: dm.client, DB: db, PollInterval: 10 * time.Millisecond}
	task := &Task{
		Target:               target,
		ApplicationContainer: "agent",
		Action: v.Action{
			Type:  "daemonWave",
			Name:  "log-agent",
			Image: imgV2,
			Wave:  &v.DaemonWaveSpec{Name: "all", Percent: 100, MaxUnavailable: 5},
		},
		Op: v.Operation{ID: "op-big-wave"},
	}
	if err := k.Prepare(t.Context(), task); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Millisecond)
	defer cancel()
	k.Execute(ctx, task, false)

	if task.Op.State != v.Failed || task.Op.Code != "TIMEOUT" {
		t.Fatalf("expected TIMEOUT, got state=%s code=%s", task.Op.State, task.Op.Code)
	}
	if valueInt(task.Op.Result["targetNodes"]) != 60 || valueInt(task.Op.Result["upgraded"]) != 0 {
		t.Fatalf("unexpected counts: %#v", task.Op.Result)
	}
	failedNodes, ok := task.Op.Result["failedNodes"].([]string)
	if !ok || len(failedNodes) != v.MaxFailedWaveNodes {
		t.Fatalf("expected failedNodes capped at %d, got %#v", v.MaxFailedWaveNodes, task.Op.Result["failedNodes"])
	}
	if task.Op.Result["failedNodesTruncated"] != true {
		t.Fatalf("expected failedNodesTruncated=true, got %#v", task.Op.Result)
	}
	if sz := v.Size(task.Op.Result); sz > 2048 {
		t.Fatalf("daemonWave summary too large (%d bytes); must stay compact well under 780 KiB", sz)
	}
}

func TestDaemonAdoptionAndStable(t *testing.T) {
	dm := newDaemonMockServer(t, true)
	db := newSecPropStore()
	target := v.Target{Namespace: "ops", App: "log-agent"}
	imgV1 := "registry.example.org/ops/agent@sha256:1111"

	dm.ds = makeDaemonSetObj("ops", "log-agent", "ds-uid-1", imgV1, "OnDelete", 2)
	dm.pods["p0"] = makeDaemonPodObj("ops", "p0", "ds-uid-1", "node-0", "rev-1", imgV1, true)
	dm.pods["p1"] = makeDaemonPodObj("ops", "p1", "ds-uid-1", "node-1", "rev-1", imgV1, true)

	app := v.Application{
		Target:    target,
		Workload:  &v.WorkloadSpec{Kind: v.WorkloadDaemonSet, Name: "log-agent"},
		Strategy:  v.StrategyWave,
		Container: "agent",
		Versions:  []v.Artifact{{Version: "v1.0.0", Image: imgV1, Replicas: 2}},
	}
	k := &Kubernetes{Client: dm.client, DB: db}
	ref, err := k.InspectAdoption(t.Context(), app, "v1.0.0")
	if err != nil {
		t.Fatalf("InspectAdoption DaemonSet failed: %v", err)
	}
	db.seedBinding(target, res("DaemonSet", "log-agent"), v.BindingState{UID: "ds-uid-1"})
	if err := k.CheckStable(t.Context(), app, ref); err != nil {
		t.Fatalf("CheckStable DaemonSet failed: %v", err)
	}
	obs, err := k.ObserveStable(t.Context(), app, ref)
	if err != nil || obs.Status != "Healthy" {
		t.Fatalf("ObserveStable DaemonSet unexpected: obs=%+v err=%v", obs, err)
	}
}
