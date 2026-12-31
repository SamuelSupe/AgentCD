package controller

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/executor"
	"agentcd/internal/store"
	"agentcd/internal/workflow"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/rest"
)

// managedPinCluster simulates a Kubernetes API server with automatic
// Deployment -> ReplicaSet -> Pod -> EndpointSlice reconciliation, plus
// fault-injection hooks for testing fail-closed pin verification.
type managedPinCluster struct {
	t   *testing.T
	mu  sync.Mutex
	seq int

	objects      map[string]map[string]M
	mutatePod    func(depName string, idx int, pod M)
	denyList     string
	initExitCode map[string]int64 // deployment name -> init container exit code override

	srv    *httptest.Server
	client dynamic.Interface
}

func newManagedPinCluster(t *testing.T) *managedPinCluster {
	t.Helper()
	c := &managedPinCluster{
		t:            t,
		objects:      map[string]map[string]M{},
		initExitCode: map[string]int64{},
	}
	c.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		parts := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
		nsIdx := slices.Index(parts, "namespaces")
		if nsIdx < 0 || nsIdx+2 >= len(parts) {
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"NotFound","code":404}`))
			return
		}
		plural := parts[nsIdx+2]
		c.mu.Lock()
		defer c.mu.Unlock()
		if c.objects[plural] == nil {
			c.objects[plural] = map[string]M{}
		}
		if nsIdx+3 < len(parts) {
			name := parts[nsIdx+3]
			switch r.Method {
			case http.MethodGet:
				o, ok := c.objects[plural][name]
				if !ok {
					w.WriteHeader(http.StatusNotFound)
					_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"NotFound","code":404}`))
					return
				}
				_ = json.NewEncoder(w).Encode(o)
			case http.MethodPatch:
				var patch M
				old := c.objects[plural][name]
				if old == nil || json.NewDecoder(r.Body).Decode(&patch) != nil || r.Header.Get("Content-Type") != "application/merge-patch+json" {
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				prev, next := old["metadata"].(M), patch["metadata"].(M)
				if prev["uid"] != next["uid"] || prev["resourceVersion"] != next["resourceVersion"] {
					w.WriteHeader(http.StatusConflict)
					return
				}
				c.seq++
				next["resourceVersion"] = fmt.Sprint(c.seq)
				c.objects[plural][name] = deepMergeSSA(old, patch)
				_ = json.NewEncoder(w).Encode(c.objects[plural][name])
			case http.MethodPut:
				var body M
				if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				c.seq++
				meta := body["metadata"].(M)
				meta["resourceVersion"] = fmt.Sprint(c.seq)
				if plural == "deployments" {
					g, _ := meta["generation"].(float64)
					meta["generation"] = int64(g) + 1
				}
				c.objects[plural][name] = runtime.DeepCopyJSON(body)
				c.reconcileLocked()
				_ = json.NewEncoder(w).Encode(c.objects[plural][name])
			case http.MethodDelete:
				delete(c.objects[plural], name)
				c.reconcileLocked()
				_ = json.NewEncoder(w).Encode(M{"apiVersion": "v1", "kind": "Status", "status": "Success"})
			}
			return
		}
		if r.Method == http.MethodPost {
			var body M
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			c.seq++
			meta := body["metadata"].(M)
			name := meta["name"].(string)
			if meta["uid"] == nil || meta["uid"] == "" {
				meta["uid"] = fmt.Sprintf("uid-%s-%d", name, c.seq)
			}
			meta["resourceVersion"] = fmt.Sprint(c.seq)
			if plural == "deployments" {
				meta["generation"] = int64(1)
			}
			c.objects[plural][name] = runtime.DeepCopyJSON(body)
			c.reconcileLocked()
			_ = json.NewEncoder(w).Encode(c.objects[plural][name])
			return
		}
		if plural == c.denyList {
			w.WriteHeader(http.StatusForbidden)
			_ = json.NewEncoder(w).Encode(M{"apiVersion": "v1", "kind": "Status", "status": "Failure", "reason": "Forbidden", "code": http.StatusForbidden})
			return
		}
		var sel labels.Selector
		if ls := r.URL.Query().Get("labelSelector"); ls != "" {
			var err error
			sel, err = labels.Parse(ls)
			if err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
		}
		fieldName := ""
		if fs := r.URL.Query().Get("fieldSelector"); strings.HasPrefix(fs, "metadata.name=") {
			fieldName = strings.TrimPrefix(fs, "metadata.name=")
		}
		items := make([]M, 0, len(c.objects[plural]))
		for name, o := range c.objects[plural] {
			if fieldName != "" && name != fieldName {
				continue
			}
			if sel != nil {
				ls := labels.Set{}
				if meta, ok := o["metadata"].(M); ok {
					if rawL, ok := meta["labels"].(M); ok {
						for k, val := range rawL {
							if s, ok := val.(string); ok {
								ls[k] = s
							}
						}
					}
				}
				if !sel.Matches(ls) {
					continue
				}
			}
			items = append(items, o)
		}
		_ = json.NewEncoder(w).Encode(M{"apiVersion": "v1", "kind": "List", "items": items})
	}))
	t.Cleanup(c.srv.Close)
	cl, err := dynamic.NewForConfig(&rest.Config{Host: c.srv.URL, QPS: -1})
	if err != nil {
		t.Fatal(err)
	}
	c.client = cl
	return c
}

func (c *managedPinCluster) reconcileLocked() {
	c.objects["replicasets"] = map[string]M{}
	c.objects["pods"] = map[string]M{}
	c.objects["endpointslices"] = map[string]M{}

	depNames := make([]string, 0, len(c.objects["deployments"]))
	for name := range c.objects["deployments"] {
		depNames = append(depNames, name)
	}
	slices.Sort(depNames)

	for di, depName := range depNames {
		dep := c.objects["deployments"][depName]
		meta := dep["metadata"].(M)
		ns := meta["namespace"].(string)
		depUID := meta["uid"].(string)
		gen := asInt64(meta["generation"])
		spec := dep["spec"].(M)
		replicas := asInt64(spec["replicas"])
		dep["status"] = M{
			"observedGeneration": gen,
			"replicas":           replicas,
			"updatedReplicas":    replicas,
			"availableReplicas":  replicas,
		}
		rsName := depName + "-rs"
		rsUID := fmt.Sprintf("rs-%s-g%d", depName, gen)
		c.objects["replicasets"][rsName] = M{
			"apiVersion": "apps/v1", "kind": "ReplicaSet",
			"metadata": M{
				"name": rsName, "namespace": ns, "uid": rsUID, "resourceVersion": fmt.Sprint(c.seq),
				"ownerReferences": []any{M{"apiVersion": "apps/v1", "kind": "Deployment", "name": depName, "uid": depUID, "controller": true}},
			},
		}
		tmpl := spec["template"].(M)
		podSpec := runtime.DeepCopyJSON(tmpl["spec"].(M))
		podLabels := runtime.DeepCopyJSON(tmpl["metadata"].(M)["labels"].(M))
		for i := range int(replicas) {
			podName := fmt.Sprintf("%s-pod-%d", depName, i)
			podUID := fmt.Sprintf("pod-%s-g%d-%d", depName, gen, i)
			ip := fmt.Sprintf("10.%d.%d.%d", di+1, gen%200+1, i+1)
			status := M{
				"phase":             "Running",
				"podIP":             ip,
				"conditions":        []any{M{"type": "Ready", "status": "True"}},
				"containerStatuses": runningContainerStatuses(podSpec["containers"]),
			}
			if inits, ok := podSpec["initContainers"].([]any); ok && len(inits) > 0 {
				var initStatuses []any
				exitCode := c.initExitCode[depName]
				for _, raw := range inits {
					ic := raw.(M)
					initStatuses = append(initStatuses, M{
						"name":    ic["name"],
						"image":   ic["image"],
						"imageID": "sha256:fetch-runtime",
						"state":   M{"terminated": M{"exitCode": exitCode, "reason": "Completed"}},
					})
				}
				status["initContainerStatuses"] = initStatuses
			}
			pod := M{
				"apiVersion": "v1", "kind": "Pod",
				"metadata": M{
					"name": podName, "namespace": ns, "uid": podUID, "resourceVersion": fmt.Sprint(c.seq),
					"labels":          runtime.DeepCopyJSON(podLabels),
					"ownerReferences": []any{M{"apiVersion": "apps/v1", "kind": "ReplicaSet", "name": rsName, "uid": rsUID, "controller": true}},
				},
				"spec":   runtime.DeepCopyJSON(podSpec),
				"status": status,
			}
			if c.mutatePod != nil {
				c.mutatePod(depName, i, pod)
			}
			c.objects["pods"][podName] = pod
		}
	}

	for svcName, svc := range c.objects["services"] {
		meta := svc["metadata"].(M)
		ns := meta["namespace"].(string)
		svcUID := meta["uid"].(string)
		selMap := svc["spec"].(M)["selector"].(M)
		sel := labels.Set{}
		for k, val := range selMap {
			if s, ok := val.(string); ok {
				sel[k] = s
			}
		}
		var eps []any
		podNames := make([]string, 0, len(c.objects["pods"]))
		for pn := range c.objects["pods"] {
			podNames = append(podNames, pn)
		}
		slices.Sort(podNames)
		for _, pn := range podNames {
			pod := c.objects["pods"][pn]
			pl := labels.Set{}
			for k, val := range pod["metadata"].(M)["labels"].(M) {
				if s, ok := val.(string); ok {
					pl[k] = s
				}
			}
			if sel.AsSelector().Matches(pl) {
				pMeta := pod["metadata"].(M)
				pStat := pod["status"].(M)
				eps = append(eps, M{
					"addresses":  []any{pStat["podIP"]},
					"conditions": M{"ready": true, "serving": true, "terminating": false},
					"targetRef":  M{"kind": "Pod", "name": pMeta["name"], "namespace": ns, "uid": pMeta["uid"]},
				})
			}
		}
		c.objects["endpointslices"][svcName+"-eps"] = M{
			"apiVersion": "discovery.k8s.io/v1", "kind": "EndpointSlice",
			"metadata": M{
				"name": svcName + "-eps", "namespace": ns, "uid": "ep-" + svcName, "resourceVersion": fmt.Sprint(c.seq),
				"labels":          M{"kubernetes.io/service-name": svcName},
				"ownerReferences": []any{M{"apiVersion": "v1", "kind": "Service", "name": svcName, "uid": svcUID, "controller": true}},
			},
			"ports":     []any{M{"name": "http", "protocol": "TCP", "port": int64(8080)}},
			"endpoints": eps,
		}
	}
}

func (c *managedPinCluster) seedAdopted(initName, initialPin string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.seq++
	origLabels := M{"app": "orders", "legacy": "blue"}
	mainCt := M{
		"name":  "app",
		"image": "shop:loader",
		"ports": []any{M{"name": "http", "containerPort": int64(8080), "protocol": "TCP"}},
		"env": []any{
			M{"name": "ARTIFACT", "value": initialPin},
			M{"name": "KEEP_ME", "value": "untouched-value"},
		},
	}
	podSpec := M{"containers": []any{mainCt}}
	if initName != "" {
		podSpec["initContainers"] = []any{M{
			"name":  initName,
			"image": "shop:fetch",
			"env":   []any{M{"name": "ARTIFACT", "value": initialPin}},
		}}
	}
	if c.objects["deployments"] == nil {
		c.objects["deployments"] = map[string]M{}
	}
	if c.objects["services"] == nil {
		c.objects["services"] = map[string]M{}
	}
	c.objects["deployments"]["first"] = M{
		"apiVersion": "apps/v1", "kind": "Deployment",
		"metadata": M{"name": "first", "namespace": "shop", "uid": "uid-first-orig", "generation": int64(1), "resourceVersion": "1"},
		"spec": M{
			"replicas": int64(2),
			"selector": M{"matchLabels": origLabels},
			"template": M{"metadata": M{"labels": origLabels}, "spec": podSpec},
		},
	}
	c.objects["services"]["public"] = M{
		"apiVersion": "v1", "kind": "Service",
		"metadata": M{"name": "public", "namespace": "shop", "uid": "uid-public-orig", "resourceVersion": "1"},
		"spec": M{
			"type":     "ClusterIP",
			"selector": M{"legacy": "blue"},
			"ports":    []any{M{"name": "http", "port": int64(8080), "targetPort": int64(8080), "protocol": "TCP"}},
		},
	}
	c.reconcileLocked()
}

func (c *managedPinCluster) deploymentPin(depName, initName string) (mainPin, initPin string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	dep, ok := c.objects["deployments"][depName]
	if !ok {
		return "", ""
	}
	spec := dep["spec"].(M)["template"].(M)["spec"].(M)
	for _, raw := range spec["containers"].([]any) {
		ct := raw.(M)
		if ct["name"] == "app" {
			for _, er := range ct["env"].([]any) {
				e := er.(M)
				if e["name"] == "ARTIFACT" {
					mainPin, _ = e["value"].(string)
				}
			}
		}
	}
	if initName != "" {
		if inits, ok := spec["initContainers"].([]any); ok {
			for _, raw := range inits {
				ic := raw.(M)
				if ic["name"] == initName {
					for _, er := range ic["env"].([]any) {
						e := er.(M)
						if e["name"] == "ARTIFACT" {
							initPin, _ = e["value"].(string)
						}
					}
				}
			}
		}
	}
	return mainPin, initPin
}

func managedPinApp(initName string, managed bool) v.Application {
	return v.Application{
		Target:         target,
		Strategy:       "blueGreen",
		Slots:          []v.Slot{{Deployment: "first", Track: "blue"}, {Deployment: "second", Track: "green"}},
		Service:        "public",
		PreviewService: "preview",
		Container:      "app",
		Port:           8080,
		MinReady:       2,
		DrainSeconds:   1,
		Patrol:         v.PatrolPolicy{Mode: "notify", IntervalSeconds: 10, GraceSeconds: 10},
		IdleSlot:       &v.IdleSlotPolicy{ScaleDownDelaySeconds: 30, Replicas: new(0)},
		Rebaseline: &v.RebaselinePolicy{
			Managed:       managed,
			VersionEnv:    "ARTIFACT",
			InitContainer: initName,
			Pins:          map[string]string{"v1": "build-41", "v2": "build-42", "v3": "build-43"},
		},
		Versions: []v.Artifact{
			{Version: "v1", Image: "shop:loader", Replicas: 2},
			{Version: "v2", Image: "shop:loader", Replicas: 2},
			{Version: "v3", Image: "shop:loader", Replicas: 2},
		},
		Risk: v.RiskPolicy{OnBreach: "rollback", DecisionTimeoutSeconds: 300, MaxStepPercent: 100, MaxReplicas: 4, MaxScaleDelta: 2, MaxChangedResources: 5},
	}
}

func updateAppRecord(t *testing.T, db store.Store, app v.Application) {
	t.Helper()
	ctx := t.Context()
	if old, err := db.Get(ctx, store.Applications, applicationName(target)); err == nil {
		if err := db.Delete(ctx, store.Applications, old); err != nil {
			t.Fatal(err)
		}
	}
	fixtureRecord(t, db, store.Applications, applicationName(target), app, nil)
}

func adoptPinBaseline(t *testing.T, e *Engine, now *time.Time, version string) {
	t.Helper()
	plan, err := e.AdoptionPlan(t.Context(), "agent", target, version)
	if err != nil || !plan.Allowed {
		t.Fatalf("AdoptionPlan %s failed: %+v err=%v", version, plan, err)
	}
	*now = now.Add(time.Second)
	res := applyCommand(t, e, key(*now, "adopt-"+version), v.Command{
		Kind: "adopt",
		Input: v.Input{
			Target: &target, ReleaseVersion: version, PreviewDigest: plan.PreviewDigest,
			Reason: "verified live baseline " + version,
		},
	})
	if res.RunState != v.Completed || res.Run.Release.Result != "Adopted" {
		t.Fatalf("adopt failed: %+v", res)
	}
}

func promoteManagedPin(t *testing.T, e *Engine, now *time.Time, version, wantBefore, wantAfter, initName string) string {
	t.Helper()
	plan, err := e.ReleasePlan(t.Context(), "agent", target, version)
	if err != nil || !plan.Allowed {
		t.Fatalf("ReleasePlan %s failed: allowed=%v findings=%+v err=%v", version, plan.Allowed, plan.Findings, err)
	}
	if plan.Release.Candidate.VersionEnv != "ARTIFACT" || plan.Release.Candidate.VersionPin != wantAfter || plan.Release.Candidate.InitContainer != initName {
		t.Fatalf("unexpected candidate VersionRef: %+v", plan.Release.Candidate)
	}
	candIdx := workflow.Index(plan.Plan, "candidate")
	im := plan.Impacts[candIdx]
	if !v.JSONEqual(im.Before["versionPin"], M{"env": "ARTIFACT", "value": wantBefore}) ||
		!v.JSONEqual(im.After["versionPin"], M{"env": "ARTIFACT", "value": wantAfter}) {
		t.Fatalf("preview impact missing before->after versionPin: before=%+v after=%+v", im.Before, im.After)
	}
	if initName != "" {
		if !v.JSONEqual(im.Before["initVersionPin"], M{"container": initName, "env": "ARTIFACT", "value": wantBefore}) ||
			!v.JSONEqual(im.After["initVersionPin"], M{"container": initName, "env": "ARTIFACT", "value": wantAfter}) {
			t.Fatalf("preview impact missing before->after initVersionPin: before=%+v after=%+v", im.Before, im.After)
		}
	}
	*now = now.Add(time.Second)
	sub := applyCommand(t, e, key(*now, "rel-"+version), v.Command{
		Kind:  "release",
		Input: v.Input{Target: &target, ReleaseVersion: version, PreviewDigest: plan.PreviewDigest},
	})
	ticks(t, e, 24)
	run, err := e.Run(t.Context(), "agent", sub.RunID)
	if err != nil || run.RunState != v.WaitingDecision {
		t.Fatalf("expected WaitingDecision for %s, got state=%s err=%v steps=%+v", version, run.RunState, err, run.Run.Steps)
	}
	*now = now.Add(time.Second)
	applyCommand(t, e, key(*now, "dec-"+version), v.Command{
		Kind: "decide",
		Input: v.Input{
			RunID: sub.RunID, BaseRevision: run.Revision, Epoch: run.Epoch,
			StepID: "review100", Iteration: 1, Decision: "continue", BusinessVerdict: "Passed",
			Reason: "verified " + version, EvidenceRefs: []string{"obs:" + version},
		},
	})
	// Advance past 1s drainSeconds cleanly.
	time.Sleep(1100 * time.Millisecond)
	ticks(t, e, 16)
	done, err := e.Run(t.Context(), "agent", sub.RunID)
	if err != nil || done.RunState != v.Completed || done.Run.Release.Result != "Promoted" {
		t.Fatalf("expected Promoted for %s, got state=%s result=%v err=%v", version, done.RunState, done.Run.Release.Result, err)
	}
	return sub.RunID
}

func rollbackManagedPin(t *testing.T, e *Engine, now *time.Time, sourceRunID, label string) *v.Run {
	t.Helper()
	*now = now.Add(time.Second)
	rb := applyCommand(t, e, key(*now, "rb-"+label), v.Command{
		Kind:  "operation",
		Input: v.Input{Target: &target, Action: &v.Action{Type: "rollback", SourceRunID: sourceRunID}},
	})
	ticks(t, e, 16)
	time.Sleep(1100 * time.Millisecond)
	ticks(t, e, 24)
	done, err := e.Run(t.Context(), "agent", rb.RunID)
	if err != nil || done.RunState != v.Completed || done.Run.Release.Result != "Restored" {
		t.Fatalf("rollback %s failed: state=%s result=%v err=%v steps=%+v", label, done.RunState, done.Run.Release.Result, err, done.Run.Steps)
	}
	return done.Run
}

func TestManagedPinFullLifecycleSingleAndSharedWithColdRollback(t *testing.T) {
	for _, initName := range []string{"", "fetch"} {
		mode := "single"
		if initName != "" {
			mode = "shared"
		}
		t.Run(mode, func(t *testing.T) {
			ctx, now, db := t.Context(), origin, memory()
			cluster := newManagedPinCluster(t)
			cluster.seedAdopted(initName, "build-41")
			app := managedPinApp(initName, true)
			updateAppRecord(t, db, app)

			kube := &executor.Kubernetes{Client: cluster.client, DB: db, Clock: func() time.Time { return now }}
			e := testEngine(t, db, kube, &now)

			// Before adoption: canAdoptPlan == true, canPlan == false.
			permsBefore, err := e.ApplicationView(ctx, "agent", target, "permissions")
			if err != nil || permsBefore["canAdoptPlan"] != true || permsBefore["canPlan"] != false {
				t.Fatalf("unexpected pre-adoption permissions: %+v err=%v", permsBefore, err)
			}

			// 1. Adopt v1 (first / blue, build-41).
			adoptPinBaseline(t, e, &now, "v1")
			_, st, err := e.target(ctx, target, false)
			if err != nil || st.Application.Stable.VersionEnv != "ARTIFACT" || st.Application.Stable.VersionPin != "build-41" || st.Application.Stable.InitContainer != initName {
				t.Fatalf("adopted stable missing pin identity: %+v err=%v", st.Application.Stable, err)
			}
			permsAfter, err := e.ApplicationView(ctx, "agent", target, "permissions")
			if err != nil || permsAfter["canPlan"] != true {
				t.Fatalf("expected canPlan=true after adopting managed-pin app, got %+v err=%v", permsAfter, err)
			}

			// 2. Managed release v2 (second / green, build-42).
			v2Run1 := promoteManagedPin(t, e, &now, "v2", "build-41", "build-42", initName)
			if mPin, iPin := cluster.deploymentPin("second", initName); mPin != "build-42" || (initName != "" && iPin != "build-42") {
				t.Fatalf("second slot pin mismatch after v2: main=%q init=%q", mPin, iPin)
			}

			// 3. Rollback v2 -> v1 (first / blue, build-41).
			rollbackManagedPin(t, e, &now, v2Run1, "v2-to-v1")
			_, st, _ = e.target(ctx, target, false)
			if st.Application.Stable.Version != "v1" || st.Application.Stable.VersionPin != "build-41" {
				t.Fatalf("expected v1 stable after rollback, got %+v", st.Application.Stable)
			}

			// 4. Re-release v2 (second / green, build-42) after rollback.
			_ = promoteManagedPin(t, e, &now, "v2", "build-41", "build-42", initName)

			// 5. Patrol drift detection on promoted non-adopted slot (Adopted == nil)!
			viewOK, err := e.Inspect(ctx, "agent", target)
			if err != nil || viewOK.Status != "Healthy" || viewOK.ObservedVersion != "v2" {
				t.Fatalf("expected healthy promoted v2 inspection, got %+v err=%v", viewOK, err)
			}
			// Inject Pod-only pin drift without modifying Deployment.
			cluster.mu.Lock()
			pod0 := cluster.objects["pods"]["second-pod-0"]
			origPod := runtime.DeepCopyJSON(pod0)
			pod0["spec"].(M)["containers"].([]any)[0].(M)["env"] = []any{M{"name": "ARTIFACT", "value": "private-unexpected"}}
			cluster.mu.Unlock()
			viewPodDrift, err := e.Inspect(ctx, "agent", target)
			if err != nil || viewPodDrift.Status != "Drifted" || viewPodDrift.Health != "Unhealthy" || viewPodDrift.ObservedVersion != "" {
				t.Fatalf("patrol missed Pod-only pin drift on promoted slot: %+v err=%v", viewPodDrift, err)
			}
			if raw, _ := json.Marshal(viewPodDrift); strings.Contains(string(raw), "private-unexpected") {
				t.Fatalf("unexpected live pin leaked in Inspect: %s", raw)
			}
			cluster.mu.Lock()
			cluster.objects["pods"]["second-pod-0"] = origPod
			cluster.mu.Unlock()

			// 6. Managed release v3 (first / blue, patched in place from build-41 -> build-43!).
			v3Run := promoteManagedPin(t, e, &now, "v3", "build-41", "build-43", initName)
			if mPin, iPin := cluster.deploymentPin("first", initName); mPin != "build-43" || (initName != "" && iPin != "build-43") {
				t.Fatalf("first slot pin mismatch after v3: main=%q init=%q", mPin, iPin)
			}

			// 7. IdleSlot scales superseded second (v2, build-42) down to 0, then cold rollback v3 -> v2!
			now = now.Add(45 * time.Second)
			if err := e.ReconcileIdleSlot(ctx, target); err != nil {
				t.Fatalf("ReconcileIdleSlot failed: %v", err)
			}
			cluster.mu.Lock()
			idleRep := asInt64(cluster.objects["deployments"]["second"]["spec"].(M)["replicas"])
			cluster.mu.Unlock()
			if idleRep != 0 {
				t.Fatalf("expected idle slot second scaled to 0, got %d", idleRep)
			}

			rbCold := rollbackManagedPin(t, e, &now, v3Run, "v3-to-v2-cold")
			if len(rbCold.Restore.Operations) < 3 || rbCold.Restore.Operations[0] != "scaleStable:second" || rbCold.Restore.Operations[1] != "readyStable:second" {
				t.Fatalf("expected cold rollback scaleStable/readyStable on second, got %v", rbCold.Restore.Operations)
			}
			_, st, _ = e.target(ctx, target, false)
			if st.Application.Stable.Version != "v2" || st.Application.Stable.VersionPin != "build-42" || st.Application.Stable.Slot.Deployment != "second" {
				t.Fatalf("expected v2 (second, build-42) after cold rollback, got %+v", st.Application.Stable)
			}
			// Verify first (v3 candidate) was rolled back to its pre-v3 pin (build-41)!
			if mPin, iPin := cluster.deploymentPin("first", initName); mPin != "build-41" || (initName != "" && iPin != "build-41") {
				t.Fatalf("expected first slot restored to build-41 after v3 rollback, got main=%q init=%q", mPin, iPin)
			}
		})
	}
}

func TestManagedPinCandidatePodVerificationBlocksCutover(t *testing.T) {
	cases := []struct {
		name      string
		initName  string
		setupFail func(*managedPinCluster)
	}{
		{
			name:     "shared initContainer non-zero exit",
			initName: "fetch",
			setupFail: func(c *managedPinCluster) {
				c.mu.Lock()
				c.initExitCode["second"] = 1
				c.mu.Unlock()
			},
		},
		{
			name:     "undeclared 3rd sidecar declaring ARTIFACT on candidate Pod",
			initName: "fetch",
			setupFail: func(c *managedPinCluster) {
				c.mu.Lock()
				c.mutatePod = func(depName string, idx int, pod M) {
					if depName == "second" && idx == 1 {
						spec := pod["spec"].(M)
						spec["containers"] = append(spec["containers"].([]any), M{
							"name": "rogue-sidecar", "image": "shop:side",
							"env": []any{M{"name": "ARTIFACT", "value": "build-42"}},
						})
					}
				}
				c.mu.Unlock()
			},
		},
		{
			name:     "single-container Pod admission mutates pin to valueFrom",
			initName: "",
			setupFail: func(c *managedPinCluster) {
				c.mu.Lock()
				c.mutatePod = func(depName string, idx int, pod M) {
					if depName == "second" && idx == 0 {
						ct := pod["spec"].(M)["containers"].([]any)[0].(M)
						ct["env"] = []any{M{"name": "ARTIFACT", "valueFrom": M{"configMapKeyRef": M{"name": "cm", "key": "k"}}}}
					}
				}
				c.mu.Unlock()
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx, now, db := t.Context(), origin, memory()
			cluster := newManagedPinCluster(t)
			cluster.seedAdopted(tc.initName, "build-41")
			updateAppRecord(t, db, managedPinApp(tc.initName, true))
			kube := &executor.Kubernetes{Client: cluster.client, DB: db, Clock: func() time.Time { return now }}
			e := testEngine(t, db, kube, &now)

			adoptPinBaseline(t, e, &now, "v1")
			plan, err := e.ReleasePlan(ctx, "agent", target, "v2")
			if err != nil || !plan.Allowed {
				t.Fatalf("plan v2 failed: %+v err=%v", plan, err)
			}
			// Inject Pod-level failure BEFORE running candidate release.
			tc.setupFail(cluster)

			now = now.Add(time.Second)
			sub := applyCommand(t, e, key(now, "rel-v2-fail"), v.Command{
				Kind:  "release",
				Input: v.Input{Target: &target, ReleaseVersion: "v2", PreviewDigest: plan.PreviewDigest},
			})
			ticks(t, e, 16)
			run, err := e.Run(ctx, "agent", sub.RunID)
			if err != nil {
				t.Fatal(err)
			}
			// Ready MUST fail with RESOURCE_DRIFT; switch MUST NEVER execute; stable MUST stay v1!
			readyAtt := workflow.Latest(run.Run, "ready")
			if readyAtt == nil || readyAtt.State != v.Failed || readyAtt.Code != "RESOURCE_DRIFT" {
				t.Fatalf("expected ready step to fail closed with RESOURCE_DRIFT, got %+v", readyAtt)
			}
			if sw := workflow.Latest(run.Run, "switch"); sw != nil {
				t.Fatalf("traffic switch ran despite failed candidate Pod pin verification: %+v", sw)
			}
			_, st, _ := e.target(ctx, target, false)
			if st.Application.Stable.Version != "v1" || st.Application.Stable.VersionPin != "build-41" {
				t.Fatalf("stable advanced despite failed pin verification: %+v", st.Application.Stable)
			}
		})
	}
}

func TestManagedPinOptInGuardApprovalExternalPinsAndStandaloneFence(t *testing.T) {
	ctx, now, db := t.Context(), origin, memory()
	cluster := newManagedPinCluster(t)
	cluster.seedAdopted("fetch", "build-41")

	// 1. Default Managed == false MUST still return EXTERNAL_PIN_REQUIRED!
	app := managedPinApp("fetch", false)
	updateAppRecord(t, db, app)
	kube := &executor.Kubernetes{Client: cluster.client, DB: db, Clock: func() time.Time { return now }}
	e := testEngine(t, db, kube, &now)
	adoptPinBaseline(t, e, &now, "v1")

	_, err := e.ReleasePlan(ctx, "agent", target, "v2")
	checkError(t, err, "EXTERNAL_PIN_REQUIRED")

	// 2. Standalone operation_submit MUST reject versionEnv/versionPin/initContainer!
	reps := 2
	_, err = e.Submit(ctx, "agent", key(now, "op-smuggle"), v.Command{
		Kind: "operation",
		Input: v.Input{
			Target: &target,
			Action: &v.Action{
				Type: "deploy", Name: "second", Container: "app", Image: "shop:loader", Replicas: &reps,
				Track: "green", Port: 8080, VersionEnv: "ARTIFACT", VersionPin: "build-42", InitContainer: "fetch",
			},
		},
	})
	checkError(t, err, "INVALID_PLAN")

	// Also verify standalone operation_submit blocks smuggling on an UNMANAGED target!
	unmanaged := v.Target{Namespace: "shop", App: "standalone"}
	_, err = e.Submit(ctx, "agent", key(now, "op-smuggle-unmanaged"), v.Command{
		Kind: "operation",
		Input: v.Input{
			Target: &unmanaged,
			Action: &v.Action{
				Type: "deploy", Name: "second", Container: "app", Image: "shop:loader", Replicas: &reps,
				Track: "green", Port: 8080, VersionEnv: "ARTIFACT", VersionPin: "build-42",
			},
		},
	})
	checkError(t, err, "INVALID_PLAN")

	// 3. Enable Managed: true + independent approval -> verify Proposal binds pin and rejects stale pin changes!
	app.Rebaseline.Managed = true
	app.Approval = v.ApprovalPolicy{Mode: "independent"}
	updateAppRecord(t, db, app)
	e.Policy = reviewAccess{}

	plan, err := e.ReleasePlan(ctx, "agent", target, "v2")
	if err != nil || !plan.Allowed {
		t.Fatalf("managed plan failed: %+v err=%v", plan, err)
	}
	now = now.Add(time.Second)
	propRes := applyCommand(t, e, key(now, "prop-v2"), v.Command{
		Kind: "propose",
		Input: v.Input{
			Target: &target, Mode: "release", ReleaseVersion: "v2", PreviewDigest: plan.PreviewDigest,
			Reason: "ship v2 build-42", EvidenceRefs: []string{"ci/build-42"},
		},
	})
	prop := propRes.Run.Approval
	if prop == nil || prop.VersionEnv != "ARTIFACT" || prop.InitContainer != "fetch" || prop.PreviousVersionPin != "build-41" || prop.VersionPin != "build-42" {
		t.Fatalf("Proposal did not bind managed pin identity: %+v", prop)
	}
	now = now.Add(time.Second)
	if _, err := e.Submit(ctx, "alice", key(now, "approve-v2"), v.Command{
		Kind:  "review",
		Input: v.Input{Target: &target, Mode: "approve", ApprovalDigest: prop.Digest, Reason: "verified build-42"},
	}); err != nil {
		t.Fatal(err)
	}

	// Mutate Pins["v2"] AFTER approval -> release_submit with old PreviewDigest/ApprovalDigest MUST fail with PREVIEW_STALE!
	app.Rebaseline.Pins["v2"] = "build-42-tampered"
	updateAppRecord(t, db, app)
	now = now.Add(time.Second)
	_, err = e.Submit(ctx, "agent", key(now, "stale-pin-submit"), v.Command{
		Kind: "release",
		Input: v.Input{
			Target: &target, ReleaseVersion: "v2", PreviewDigest: plan.PreviewDigest, ApprovalDigest: prop.Digest,
		},
	})
	checkError(t, err, "PREVIEW_STALE")

	// Even refreshing PreviewDigest cannot reuse the old ApprovalDigest!
	plan2, err := e.ReleasePlan(ctx, "agent", target, "v2")
	if err != nil || !plan2.Allowed || plan2.PreviewDigest == plan.PreviewDigest {
		t.Fatalf("expected new PreviewDigest after pin change: old=%s new=%s err=%v", plan.PreviewDigest, plan2.PreviewDigest, err)
	}
	now = now.Add(time.Second)
	_, err = e.Submit(ctx, "agent", key(now, "stale-approval-submit"), v.Command{
		Kind: "release",
		Input: v.Input{
			Target: &target, ReleaseVersion: "v2", PreviewDigest: plan2.PreviewDigest, ApprovalDigest: prop.Digest,
		},
	})
	checkError(t, err, "APPROVAL_STALE")

	// Withdraw the unconsumed proposal before submitting the next proposal.
	now = now.Add(time.Second)
	applyCommand(t, e, key(now, "withdraw-v2"), v.Command{
		Kind:  "review",
		Input: v.Input{Target: &target, Mode: "withdraw", ApprovalDigest: prop.Digest, Reason: "superseded"},
	})

	// Restore original pin and promote v2 (autonomous for brevity after verifying approval rejection).
	app.Rebaseline.Pins["v2"] = "build-42"
	app.Approval = v.ApprovalPolicy{}
	updateAppRecord(t, db, app)
	e.Policy = allow{}
	_ = promoteManagedPin(t, e, &now, "v2", "build-41", "build-42", "fetch")

	// 4. Changing binding (dropping initContainer or changing versionEnv) MUST be rejected with REBASELINE_CONFLICT!
	badInit := app
	badInit.Rebaseline = &v.RebaselinePolicy{Managed: true, VersionEnv: "ARTIFACT", InitContainer: "", Pins: app.Rebaseline.Pins}
	updateAppRecord(t, db, badInit)
	_, err = e.ReleasePlan(ctx, "agent", target, "v3")
	checkError(t, err, "REBASELINE_CONFLICT")

	badEnv := app
	badEnv.Rebaseline = &v.RebaselinePolicy{Managed: true, VersionEnv: "OTHER_ENV", InitContainer: "fetch", Pins: app.Rebaseline.Pins}
	updateAppRecord(t, db, badEnv)
	_, err = e.ReleasePlan(ctx, "agent", target, "v3")
	checkError(t, err, "REBASELINE_CONFLICT")

	// Disabling Managed after promoting v2 MUST revert to EXTERNAL_PIN_REQUIRED!
	disabled := app
	disabled.Rebaseline = &v.RebaselinePolicy{Managed: false, VersionEnv: "ARTIFACT", InitContainer: "fetch", Pins: app.Rebaseline.Pins}
	updateAppRecord(t, db, disabled)
	_, err = e.ReleasePlan(ctx, "agent", target, "v3")
	checkError(t, err, "EXTERNAL_PIN_REQUIRED")

	// Dropping Pins (Pins: nil) after adopting/promoting build-42 MUST reject with ARTIFACT_MISMATCH
	// because cfg.Pin("v2") becomes "v2" != "build-42"!
	droppedPins := app
	droppedPins.Rebaseline = &v.RebaselinePolicy{Managed: true, VersionEnv: "ARTIFACT", InitContainer: "fetch"}
	updateAppRecord(t, db, droppedPins)
	_, err = e.ReleasePlan(ctx, "agent", target, "v3")
	checkError(t, err, "ARTIFACT_MISMATCH")

	// 5. ExternalPins immutability: promote v3, then redefine v1's pin -> ReleasePlan("v1") MUST reject with ARTIFACT_CHANGED!
	updateAppRecord(t, db, app)
	_ = promoteManagedPin(t, e, &now, "v3", "build-41", "build-43", "fetch")
	redef := app
	redef.Rebaseline = &v.RebaselinePolicy{
		Managed: true, VersionEnv: "ARTIFACT", InitContainer: "fetch",
		Pins: map[string]string{"v1": "build-41-redefined", "v2": "build-42", "v3": "build-43"},
	}
	updateAppRecord(t, db, redef)
	_, err = e.ReleasePlan(ctx, "agent", target, "v1")
	checkError(t, err, "ARTIFACT_CHANGED")

	// 6. ExecStartupProbe + managed pin: disabling approval MUST return APPROVAL_REQUIRED;
	// enabling independent approval binds BOTH execStartupProbeDigest and versionPin!
	updateAppRecord(t, db, app)
	probeDigest := "sha256:" + v.Hash("reviewed-exec-probe")
	rec, st, err := e.target(ctx, target, false)
	if err != nil {
		t.Fatal(err)
	}
	st.Application.Stable.Template = &v.TemplateBinding{
		Policy:      v.TemplatePolicy{ExecStartupProbe: &v.ExecStartupProbe{Digest: probeDigest}},
		ProbeDigest: strings.TrimPrefix(probeDigest, "sha256:"),
	}
	if _, err := db.Update(ctx, store.Targets, rec, st); err != nil {
		t.Fatal(err)
	}
	// Clear probe check on live pods just for ReleasePlan check — seed the probe on Deployment & Pods.
	cluster.mu.Lock()
	for _, dep := range cluster.objects["deployments"] {
		ct := dep["spec"].(M)["template"].(M)["spec"].(M)["containers"].([]any)[0].(M)
		ct["startupProbe"] = M{"exec": M{"command": []any{"/bin/true"}}}
	}
	cluster.reconcileLocked()
	cluster.mu.Unlock()
	realDigest, err := workflow.ExecProbeDigest(M{"exec": M{"command": []any{"/bin/true"}}})
	if err != nil {
		t.Fatal(err)
	}
	rec, st, _ = e.target(ctx, target, false)
	st.Application.Stable.Template = &v.TemplateBinding{
		Policy:      v.TemplatePolicy{ExecStartupProbe: &v.ExecStartupProbe{Digest: realDigest}},
		ProbeDigest: strings.TrimPrefix(realDigest, "sha256:"),
	}
	if _, err := db.Update(ctx, store.Targets, rec, st); err != nil {
		t.Fatal(err)
	}
	// Without approval -> APPROVAL_REQUIRED.
	_, err = e.ReleasePlan(ctx, "agent", target, "v2")
	checkError(t, err, "APPROVAL_REQUIRED")
	// With independent approval -> ReleasePlan & Proposal bind BOTH execStartupProbeDigest and versionPin!
	appWithApproval := app
	appWithApproval.Approval = v.ApprovalPolicy{Mode: "independent"}
	updateAppRecord(t, db, appWithApproval)
	e.Policy = reviewAccess{}
	planExec, err := e.ReleasePlan(ctx, "agent", target, "v2")
	if err != nil || !planExec.Allowed {
		t.Fatalf("managed pin + execStartupProbe plan failed: %+v err=%v", planExec, err)
	}
	now = now.Add(time.Second)
	execProp := applyCommand(t, e, key(now, "prop-exec-pin"), v.Command{
		Kind: "propose",
		Input: v.Input{
			Target: &target, Mode: "release", ReleaseVersion: "v2", PreviewDigest: planExec.PreviewDigest,
			Reason: "ship v2 with reviewed exec probe and pin", EvidenceRefs: []string{"ci/v2"},
		},
	}).Run.Approval
	if execProp.ExecStartupProbeDigest != realDigest || execProp.VersionPin != "build-42" || execProp.PreviousVersionPin != "build-43" || execProp.InitContainer != "fetch" {
		t.Fatalf("Proposal missed execStartupProbeDigest or pin binding: %+v", execProp)
	}
}

func TestManagedPinVerifyGateBlocksLatePodPinDrift(t *testing.T) {
	ctx, now, db := t.Context(), origin, memory()
	cluster := newManagedPinCluster(t)
	cluster.seedAdopted("fetch", "build-41")
	updateAppRecord(t, db, managedPinApp("fetch", true))
	kube := &executor.Kubernetes{Client: cluster.client, DB: db, Clock: func() time.Time { return now }}
	e := testEngine(t, db, kube, &now)

	adoptPinBaseline(t, e, &now, "v1")
	plan, err := e.ReleasePlan(ctx, "agent", target, "v2")
	if err != nil || !plan.Allowed {
		t.Fatalf("plan v2 failed: %+v err=%v", plan, err)
	}
	now = now.Add(time.Second)
	sub := applyCommand(t, e, key(now, "rel-v2-gate"), v.Command{
		Kind:  "release",
		Input: v.Input{Target: &target, ReleaseVersion: "v2", PreviewDigest: plan.PreviewDigest},
	})
	ticks(t, e, 24)
	run, err := e.Run(ctx, "agent", sub.RunID)
	if err != nil || run.RunState != v.WaitingDecision {
		t.Fatalf("expected WaitingDecision, got %s err=%v", run.RunState, err)
	}

	// Tamper with one candidate Pod's initContainer exitCode while waiting at review100!
	cluster.mu.Lock()
	pod1 := cluster.objects["pods"]["second-pod-1"]
	pod1["status"].(M)["initContainerStatuses"].([]any)[0].(M)["state"] = M{"terminated": M{"exitCode": int64(1)}}
	cluster.mu.Unlock()

	now = now.Add(time.Second)
	_, err = e.Submit(ctx, "agent", key(now, "dec-v2-drifted"), v.Command{
		Kind: "decide",
		Input: v.Input{
			RunID: sub.RunID, BaseRevision: run.Revision, Epoch: run.Epoch,
			StepID: "review100", Iteration: 1, Decision: "continue", BusinessVerdict: "Passed",
			Reason: "attempt promote after Pod drift", EvidenceRefs: []string{"obs:v2"},
		},
	})
	checkError(t, err, "RESOURCE_DRIFT")
}

func TestManagedPinLegacyAdoptionOptInVerifiesLiveStablePin(t *testing.T) {
	for _, tc := range []struct {
		name      string
		initName  string
		liveMain  string
		liveInit  string
		wantError string
	}{
		{"single-matching", "", "build-41", "", ""},
		{"single-wrong-main", "", "build-99", "", "ARTIFACT_MISMATCH"},
		{"single-already-candidate", "", "build-42", "", "ARTIFACT_MISMATCH"},
		{"shared-matching", "fetch", "build-41", "build-41", ""},
		{"shared-wrong-both", "fetch", "build-99", "build-99", "ARTIFACT_MISMATCH"},
		{"shared-split-main-vs-init", "fetch", "build-41", "build-99", "ARTIFACT_MISMATCH"},
		{"shared-split-init-equals-candidate", "fetch", "build-41", "build-42", "ARTIFACT_MISMATCH"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, now, db := t.Context(), origin, memory()
			cluster := newManagedPinCluster(t)
			cluster.seedAdopted(tc.initName, tc.liveMain)
			if tc.initName != "" && tc.liveInit != tc.liveMain {
				cluster.mu.Lock()
				dep := cluster.objects["deployments"]["first"]
				inits := dep["spec"].(M)["template"].(M)["spec"].(M)["initContainers"].([]any)
				inits[0].(M)["env"].([]any)[0].(M)["value"] = tc.liveInit
				cluster.reconcileLocked()
				cluster.mu.Unlock()
			}
			// Adopt BEFORE configuring spec.rebaseline so Stable.VersionEnv/VersionPin are empty (legacy v1.1.6 adoption).
			legacyApp := managedPinApp(tc.initName, false)
			legacyApp.Rebaseline = nil
			updateAppRecord(t, db, legacyApp)
			kube := &executor.Kubernetes{Client: cluster.client, DB: db, Clock: func() time.Time { return now }}
			e := testEngine(t, db, kube, &now)
			adoptPinBaseline(t, e, &now, "v1")

			_, st, err := e.target(ctx, target, false)
			if err != nil || st.Application.Stable.VersionEnv != "" || st.Application.Stable.VersionPin != "" {
				t.Fatalf("expected legacy adoption with empty pin fields, got %+v err=%v", st.Application.Stable, err)
			}

			// Opt into Managed: true declaring v1: build-41, v2: build-42.
			optInApp := managedPinApp(tc.initName, true)
			updateAppRecord(t, db, optInApp)
			plan, err := e.ReleasePlan(ctx, "agent", target, "v2")
			if tc.wantError != "" {
				checkError(t, err, tc.wantError)
				return
			}
			if err != nil || !plan.Allowed {
				t.Fatalf("expected matching legacy adoption opt-in to succeed, got allowed=%v findings=%+v err=%v", plan.Allowed, plan.Findings, err)
			}
		})
	}
}
