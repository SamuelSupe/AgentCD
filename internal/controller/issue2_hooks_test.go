package controller

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	v "agentcd/api/v1alpha1"
	ct "agentcd/internal/contract"
	"agentcd/internal/executor"
	"agentcd/internal/policy"
	"agentcd/internal/store"
	"agentcd/internal/workflow"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/yaml"
)

type hookJobOutcome struct {
	exitCode int64
	termMsg  string
	timeout  bool
	running  bool // stays active until FinishJob is called (for restart/cancel tests)
}

type recordedHookJob struct {
	Name       string
	Stage      string
	RunID      string
	Env        map[string]string
	SecretRefs []string
	TermPolicy string
}

// hookKubeCluster simulates a Kubernetes API server supporting Deployments,
// Services, EndpointSlices, Pods, ReplicaSets, ConfigMaps, and batch/v1 Jobs
// with programmable lifecycle hook behavior and crash/restart fault injection.
type hookKubeCluster struct {
	t   *testing.T
	mu  sync.Mutex
	seq int

	objects map[string]map[string]M // plural -> name -> object

	// Programmable hook outcome selector: stage, callNum (1-indexed for that stage) -> outcome
	onHookJob func(stage string, call int, env map[string]string) hookJobOutcome
	// Optional interceptor before Job POST is stored (return statusCode > 0 to fail POST)
	onJobPost func(name string, stage string, body M) int

	stageCalls    map[string]int
	jobCreates    int
	serviceWrites map[string]int
	recordedJobs  []recordedHookJob

	srv    *httptest.Server
	client dynamic.Interface
}

func newHookKubeCluster(t *testing.T) *hookKubeCluster {
	t.Helper()
	c := &hookKubeCluster{
		t:             t,
		objects:       map[string]map[string]M{},
		stageCalls:    map[string]int{},
		serviceWrites: map[string]int{},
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
			case http.MethodPut:
				var body M
				if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				prev, ok := c.objects[plural][name]
				if !ok {
					w.WriteHeader(http.StatusNotFound)
					return
				}
				c.seq++
				meta := body["metadata"].(M)
				pmeta := prev["metadata"].(M)
				meta["uid"] = pmeta["uid"]
				meta["resourceVersion"] = fmt.Sprint(c.seq)
				gen := int64(1)
				if g, ok := pmeta["generation"].(float64); ok {
					gen = int64(g) + 1
				} else if g, ok := pmeta["generation"].(int64); ok {
					gen = g + 1
				}
				meta["generation"] = gen
				if plural == "jobs" {
					// If activeDeadlineSeconds was set to 1 on a running job, terminate it as DeadlineExceeded!
					if spec, _ := body["spec"].(M); spec != nil {
						if ads, ok := spec["activeDeadlineSeconds"].(float64); ok && int64(ads) == 1 {
							c.finishJobLocked(name, hookJobOutcome{timeout: true})
							body["status"] = c.objects["jobs"][name]["status"]
						}
					}
				}
				c.objects[plural][name] = body
				if plural == "services" {
					c.serviceWrites[name]++
				}
				c.reconcileLocked(plural, body)
				_ = json.NewEncoder(w).Encode(c.objects[plural][name])
			case http.MethodDelete:
				if _, ok := c.objects[plural][name]; !ok {
					w.WriteHeader(http.StatusNotFound)
					return
				}
				delete(c.objects[plural], name)
				if plural == "deployments" {
					c.deleteDeploymentPodsLocked(name)
				}
				if plural == "services" {
					delete(c.objects["endpointslices"], name+"-slice")
				}
				_ = json.NewEncoder(w).Encode(M{"apiVersion": "v1", "kind": "Status", "status": "Success"})
			default:
				w.WriteHeader(http.StatusMethodNotAllowed)
			}
			return
		}
		switch r.Method {
		case http.MethodGet:
			fieldName := ""
			if fs := r.URL.Query().Get("fieldSelector"); strings.HasPrefix(fs, "metadata.name=") {
				fieldName = strings.TrimPrefix(fs, "metadata.name=")
			}
			items := make([]any, 0, len(c.objects[plural]))
			for name, o := range c.objects[plural] {
				if fieldName != "" && name != fieldName {
					continue
				}
				if sel := r.URL.Query().Get("labelSelector"); sel != "" && !matchesSimpleLabelSelector(o, sel) {
					continue
				}
				items = append(items, o)
			}
			_ = json.NewEncoder(w).Encode(M{"apiVersion": "v1", "kind": "List", "items": items})
		case http.MethodPost:
			var body M
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			meta := body["metadata"].(M)
			name := meta["name"].(string)
			if _, exists := c.objects[plural][name]; exists {
				w.WriteHeader(http.StatusConflict)
				_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"AlreadyExists","code":409}`))
				return
			}
			if plural == "jobs" {
				c.jobCreates++
				lbls, _ := meta["labels"].(M)
				stage, _ := lbls["agentcd.io/hook"].(string)
				if c.onJobPost != nil {
					if code := c.onJobPost(name, stage, body); code > 0 {
						w.WriteHeader(code)
						_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"InternalError","code":500}`))
						return
					}
				}
			}
			c.seq++
			meta["uid"] = fmt.Sprintf("uid-%s-%d", plural, c.seq)
			meta["resourceVersion"] = fmt.Sprint(c.seq)
			meta["generation"] = int64(1)
			meta["creationTimestamp"] = "2026-12-28T10:00:00Z"
			c.objects[plural][name] = body
			if plural == "services" {
				c.serviceWrites[name]++
			}
			c.reconcileLocked(plural, body)
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(c.objects[plural][name])
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	t.Cleanup(c.srv.Close)
	dyn, err := dynamic.NewForConfig(&rest.Config{Host: c.srv.URL, QPS: -1})
	if err != nil {
		t.Fatal(err)
	}
	c.client = dyn
	return c
}

func matchesSimpleLabelSelector(o M, sel string) bool {
	meta, _ := o["metadata"].(M)
	lbls, _ := meta["labels"].(M)
	for _, part := range strings.Split(sel, ",") {
		k, val, ok := strings.Cut(part, "=")
		if !ok {
			continue
		}
		if lbls == nil || lbls[k] != val {
			return false
		}
	}
	return true
}

func (c *hookKubeCluster) reconcileLocked(plural string, o M) {
	switch plural {
	case "deployments":
		c.reconcileDeploymentLocked(o)
		for _, svc := range c.objects["services"] {
			c.reconcileEndpointsLocked(svc)
		}
	case "services":
		c.reconcileEndpointsLocked(o)
	case "jobs":
		c.reconcileJobLocked(o)
	}
}

func (c *hookKubeCluster) deleteDeploymentPodsLocked(depName string) {
	for name, p := range c.objects["pods"] {
		if strings.HasPrefix(name, depName+"-pod-") {
			delete(c.objects["pods"], name)
		}
		_ = p
	}
	delete(c.objects["replicasets"], depName+"-rs")
}

func (c *hookKubeCluster) reconcileDeploymentLocked(dep M) {
	meta := dep["metadata"].(M)
	name, ns, uidStr := meta["name"].(string), meta["namespace"].(string), meta["uid"].(string)
	spec := dep["spec"].(M)
	replicas := int64(1)
	switch r := spec["replicas"].(type) {
	case float64:
		replicas = int64(r)
	case int64:
		replicas = r
	case int:
		replicas = int64(r)
	}
	gen := int64(1)
	if g, ok := meta["generation"].(int64); ok {
		gen = g
	} else if g, ok := meta["generation"].(float64); ok {
		gen = int64(g)
	}
	dep["status"] = M{
		"observedGeneration": gen,
		"replicas":           replicas,
		"updatedReplicas":    replicas,
		"readyReplicas":      replicas,
		"availableReplicas":  replicas,
		"conditions": []any{
			M{"type": "Available", "status": "True"},
			M{"type": "Progressing", "status": "True", "reason": "NewReplicaSetAvailable"},
		},
	}
	if c.objects["replicasets"] == nil {
		c.objects["replicasets"] = map[string]M{}
	}
	if c.objects["pods"] == nil {
		c.objects["pods"] = map[string]M{}
	}
	rsUID := "rs-uid-" + name
	c.objects["replicasets"][name+"-rs"] = M{
		"apiVersion": "apps/v1",
		"kind":       "ReplicaSet",
		"metadata": M{
			"name":            name + "-rs",
			"namespace":       ns,
			"uid":             rsUID,
			"ownerReferences": []any{M{"kind": "Deployment", "name": name, "uid": uidStr, "controller": true}},
		},
	}
	// Replace pods for this deployment.
	for pname := range c.objects["pods"] {
		if strings.HasPrefix(pname, name+"-pod-") {
			delete(c.objects["pods"], pname)
		}
	}
	tmpl := spec["template"].(M)
	podLabels := M{}
	if tmeta, ok := tmpl["metadata"].(M); ok {
		if l, ok := tmeta["labels"].(M); ok {
			for k, val := range l {
				podLabels[k] = val
			}
		}
	}
	for i := range int(replicas) {
		pName := fmt.Sprintf("%s-pod-%d", name, i)
		pUID := fmt.Sprintf("pod-uid-%s-%d", name, i)
		c.objects["pods"][pName] = M{
			"apiVersion": "v1",
			"kind":       "Pod",
			"metadata": M{
				"name":            pName,
				"namespace":       ns,
				"uid":             pUID,
				"labels":          podLabels,
				"ownerReferences": []any{M{"kind": "ReplicaSet", "name": name + "-rs", "uid": rsUID, "controller": true}},
			},
			"spec": M{
				"nodeName":   fmt.Sprintf("node-%d", i%2),
				"containers": tmpl["spec"].(M)["containers"],
			},
			"status": M{
				"phase":             "Running",
				"podIP":             fmt.Sprintf("10.0.%d.%d", c.seq%200+1, i+1),
				"conditions":        []any{M{"type": "Ready", "status": "True"}},
				"containerStatuses": runningContainerStatuses(tmpl["spec"].(M)["containers"]),
			},
		}
	}
}

func (c *hookKubeCluster) reconcileEndpointsLocked(svc M) {
	meta := svc["metadata"].(M)
	name, ns := meta["name"].(string), meta["namespace"].(string)
	spec := svc["spec"].(M)
	sel, _ := spec["selector"].(M)
	if c.objects["endpointslices"] == nil {
		c.objects["endpointslices"] = map[string]M{}
	}
	endpoints := []any{}
	for _, pod := range c.objects["pods"] {
		pmeta := pod["metadata"].(M)
		plbls, _ := pmeta["labels"].(M)
		if len(sel) == 0 {
			continue
		}
		match := true
		for k, val := range sel {
			if plbls == nil || plbls[k] != val {
				match = false
				break
			}
		}
		if !match {
			continue
		}
		pstatus := pod["status"].(M)
		pspec := pod["spec"].(M)
		endpoints = append(endpoints, M{
			"addresses":  []any{pstatus["podIP"]},
			"conditions": M{"ready": true, "serving": true, "terminating": false},
			"nodeName":   pspec["nodeName"],
			"targetRef":  M{"kind": "Pod", "name": pmeta["name"], "uid": pmeta["uid"]},
		})
	}
	epPorts := []any{}
	if rawPorts, ok := spec["ports"].([]any); ok {
		for _, rp := range rawPorts {
			pm := rp.(M)
			portNum := asInt64(pm["port"])
			if tpStr, ok := pm["targetPort"].(string); ok {
				for _, pod := range c.objects["pods"] {
					for _, rc := range pod["spec"].(M)["containers"].([]any) {
						cm := rc.(M)
						for _, cp := range cm["ports"].([]any) {
							cpm := cp.(M)
							if cpm["name"] == tpStr {
								if pn := asInt64(cpm["containerPort"]); pn > 0 {
									portNum = pn
								}
							}
						}
					}
				}
			} else if tpNum := asInt64(pm["targetPort"]); tpNum > 0 {
				portNum = tpNum
			}
			entry := M{"port": portNum, "protocol": "TCP"}
			if pn, ok := pm["name"].(string); ok && pn != "" {
				entry["name"] = pn
			}
			epPorts = append(epPorts, entry)
		}
	}
	c.objects["endpointslices"][name+"-slice"] = M{
		"apiVersion":  "discovery.k8s.io/v1",
		"kind":        "EndpointSlice",
		"addressType": "IPv4",
		"metadata": M{
			"name":            name + "-slice",
			"namespace":       ns,
			"labels":          M{"kubernetes.io/service-name": name},
			"ownerReferences": []any{M{"apiVersion": "v1", "kind": "Service", "name": name, "uid": meta["uid"], "controller": true}},
		},
		"endpoints": endpoints,
		"ports":     epPorts,
	}
}

func (c *hookKubeCluster) reconcileJobLocked(job M) {
	meta := job["metadata"].(M)
	name := meta["name"].(string)
	lbls, _ := meta["labels"].(M)
	stage, _ := lbls["agentcd.io/hook"].(string)
	runID, _ := lbls["agentcd.io/run"].(string)
	if job["status"] != nil {
		return // already reconciled on update
	}
	ctr := job["spec"].(M)["template"].(M)["spec"].(M)["containers"].([]any)[0].(M)
	envMap := map[string]string{}
	if envList, ok := ctr["env"].([]any); ok {
		for _, raw := range envList {
			em := raw.(M)
			envMap[em["name"].(string)] = em["value"].(string)
		}
	}
	var secRefs []string
	if ef, ok := ctr["envFrom"].([]any); ok {
		for _, raw := range ef {
			em := raw.(M)
			if sr, ok := em["secretRef"].(M); ok {
				secRefs = append(secRefs, sr["name"].(string))
			}
		}
	}
	tp, _ := ctr["terminationMessagePolicy"].(string)
	c.recordedJobs = append(c.recordedJobs, recordedHookJob{
		Name:       name,
		Stage:      stage,
		RunID:      runID,
		Env:        envMap,
		SecretRefs: secRefs,
		TermPolicy: tp,
	})
	c.stageCalls[stage]++
	out := hookJobOutcome{exitCode: 0, termMsg: fmt.Sprintf(`{"status":"passed","summary":"%s ok"}`, stage)}
	if c.onHookJob != nil {
		out = c.onHookJob(stage, c.stageCalls[stage], envMap)
	}
	c.finishJobLocked(name, out)
}

func (c *hookKubeCluster) finishJobLocked(name string, out hookJobOutcome) {
	job, ok := c.objects["jobs"][name]
	if !ok {
		return
	}
	meta := job["metadata"].(M)
	ns, uidStr := meta["namespace"].(string), meta["uid"].(string)
	if c.objects["pods"] == nil {
		c.objects["pods"] = map[string]M{}
	}
	podName := name + "-pod"
	podUID := "pod-uid-" + name
	if out.running {
		job["status"] = M{"active": int64(1), "terminating": int64(0)}
		c.objects["pods"][podName] = M{
			"apiVersion": "v1",
			"kind":       "Pod",
			"metadata": M{
				"name":              podName,
				"namespace":         ns,
				"uid":               podUID,
				"creationTimestamp": "2026-12-28T10:00:01Z",
				"labels":            M{"batch.kubernetes.io/job-name": name},
				"ownerReferences":   []any{M{"kind": "Job", "name": name, "uid": uidStr, "controller": true}},
			},
			"status": M{"phase": "Running"},
		}
		return
	}
	var cond M
	phase := "Succeeded"
	if out.timeout {
		cond = M{"type": "Failed", "status": "True", "reason": "DeadlineExceeded"}
		phase = "Failed"
	} else if out.exitCode != 0 {
		cond = M{"type": "Failed", "status": "True", "reason": "BackoffLimitExceeded"}
		phase = "Failed"
	} else {
		cond = M{"type": "Complete", "status": "True"}
	}
	job["status"] = M{"active": int64(0), "terminating": int64(0), "conditions": []any{cond}}
	c.objects["pods"][podName] = M{
		"apiVersion": "v1",
		"kind":       "Pod",
		"metadata": M{
			"name":              podName,
			"namespace":         ns,
			"uid":               podUID,
			"creationTimestamp": "2026-12-28T10:00:01Z",
			"labels":            M{"batch.kubernetes.io/job-name": name},
			"ownerReferences":   []any{M{"kind": "Job", "name": name, "uid": uidStr, "controller": true}},
		},
		"status": M{
			"phase": phase,
			"containerStatuses": []any{M{
				"name": "script",
				"state": M{
					"terminated": M{
						"exitCode": out.exitCode,
						"message":  out.termMsg,
					},
				},
			}},
		},
	}
}

func (c *hookKubeCluster) finishRunningJob(name string, out hookJobOutcome) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.finishJobLocked(name, out)
}

func (c *hookKubeCluster) serviceTrack(name string) string {
	c.mu.Lock()
	defer c.mu.Unlock()
	o, ok := c.objects["services"][name]
	if !ok {
		return ""
	}
	sel, _ := o["spec"].(M)["selector"].(M)
	s, _ := sel["agentcd.io/track"].(string)
	return s
}

func (c *hookKubeCluster) snapshotStats() (creates int, jobs []recordedHookJob, svcWrites map[string]int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	cp := make([]recordedHookJob, len(c.recordedJobs))
	copy(cp, c.recordedJobs)
	sw := make(map[string]int, len(c.serviceWrites))
	for k, val := range c.serviceWrites {
		sw[k] = val
	}
	return c.jobCreates, cp, sw
}

type hookTestEnv struct {
	t       *testing.T
	db      *memDB
	cluster *hookKubeCluster
	driver  *executor.Kubernetes
	engine  *Engine
	clockMu sync.Mutex
	now     time.Time
	app     v.Application
	pol     v.Policy
	polRec  store.Record
	appRec  store.Record
}

func (e *hookTestEnv) clock() time.Time {
	e.clockMu.Lock()
	defer e.clockMu.Unlock()
	return e.now
}
func (e *hookTestEnv) setNow(ts time.Time) {
	e.clockMu.Lock()
	defer e.clockMu.Unlock()
	e.now = ts
}
func (e *hookTestEnv) addNow(d time.Duration) time.Time {
	e.clockMu.Lock()
	defer e.clockMu.Unlock()
	e.now = e.now.Add(d)
	return e.now
}

func hookTestTemplates() []v.JobTemplate {
	img := "ghcr.io/shop/probe@sha256:9999999999999999999999999999999999999999999999999999999999999999"
	mk := func(name string, secrets ...string) v.JobTemplate {
		return v.JobTemplate{
			Name:           name,
			Purpose:        "check",
			Image:          img,
			ServiceAccount: "probe-sa",
			Interpreter:    "/bin/sh",
			Script:         "echo check " + name,
			SecretRefs:     secrets,
		}
	}
	return []v.JobTemplate{
		mk("baseline-capture", "guance-api-key"),
		mk("post-deploy-check"),
		mk("preview-smoke"),
		mk("post-promote-regression", "guance-api-key"),
		mk("post-rollback-verify", "guance-api-key"),
		{
			Name:            "db-migrate",
			Purpose:         "migration",
			Image:           img,
			ServiceAccount:  "probe-sa",
			Interpreter:     "/bin/sh",
			Script:          "echo migrate",
			RequireEvidence: true,
		},
	}
}

func setupHookTestEnv(t *testing.T, hooks *v.ReleaseHooks, mutateApp func(*v.Application), mutatePolicy func(*v.Policy)) *hookTestEnv {
	t.Helper()
	now := time.Date(2026, 12, 28, 10, 0, 0, 0, time.UTC)
	db := memory()
	cl := newHookKubeCluster(t)
	tgt := v.Target{Namespace: "shop", App: "shipping"}
	v1Img := "ghcr.io/shop/shipping@sha256:1111111111111111111111111111111111111111111111111111111111111111"
	v2Img := "ghcr.io/shop/shipping@sha256:2222222222222222222222222222222222222222222222222222222222222222"

	app := v.Application{
		Target:         tgt,
		Strategy:       "blueGreen",
		Slots:          []v.Slot{{Deployment: "shipping-blue", Track: "blue"}, {Deployment: "shipping-green", Track: "green"}},
		Service:        "shipping",
		PreviewService: "shipping-preview",
		Container:      "app",
		Port:           8080,
		MinReady:       1,
		DrainSeconds:   1,
		Hooks:          hooks,
		Versions: []v.Artifact{
			{Version: "v1", Image: v1Img, Replicas: 2},
			{Version: "v2", Image: v2Img, Replicas: 2},
		},
		Risk: v.RiskPolicy{
			OnBreach:               "rollback",
			DecisionTimeoutSeconds: 120,
			OnDecisionTimeout:      "rollback",
			MaxStepPercent:         100,
			MaxReplicas:            10,
			MaxScaleDelta:          5,
			MaxChangedResources:    10,
		},
	}
	if mutateApp != nil {
		mutateApp(&app)
	}
	pol := v.Policy{Rules: []v.Rule{
		{
			Subjects:    []string{"agent"},
			Namespaces:  []string{"shop"},
			Apps:        []string{"shipping"},
			Actions:     strings.Fields("read submit release decide decision control takeover handback pause resume cancel rollback rollbackCreated operation deploy observe scale image configure restart ready service endpoints drain job propose approve resolve subscribe"),
			Resources:   map[string][]string{"Deployment": {"*"}, "Service": {"*"}, "ConfigMap": {"*"}, "Secret": {"guance-api-key"}},
			Images:      []string{"*"},
			MaxReplicas: 10,
			Jobs:        hookTestTemplates(),
		},
		{
			Subjects:   []string{"reviewer"},
			Namespaces: []string{"shop"},
			Apps:       []string{"shipping"},
			Actions:    strings.Fields("read approve"),
		},
	}}
	if mutatePolicy != nil {
		mutatePolicy(&pol)
	}

	polRec, err := db.Create(t.Context(), store.Policies, "main-policy", pol)
	if err != nil {
		t.Fatal(err)
	}
	// First bootstrap v1 cleanly without hooks (unless bootstrap itself is tested),
	// so every test starts from a confirmed stable v1 Deployment + Service!
	bootApp := app
	bootApp.Hooks = nil
	bootApp.Approval = v.ApprovalPolicy{}
	appRec, err := db.Create(t.Context(), store.Applications, "shop.shipping", bootApp)
	if err != nil {
		t.Fatal(err)
	}

	env := &hookTestEnv{t: t, db: db, cluster: cl, now: now, app: app, pol: pol, polRec: polRec, appRec: appRec}
	drv := &executor.Kubernetes{Client: cl.client, DB: db, Clock: env.clock}
	eng := New(db, policy.Engine{DB: db}, drv)
	eng.Cluster = "prod-test"
	eng.Clock = env.clock
	if err := eng.Recover(t.Context()); err != nil {
		t.Fatal(err)
	}
	eng.Ready.Store(true)
	env.driver, env.engine = drv, eng
	env.bootstrapStableV1()

	// Now switch DeliveryApplication spec to the test's full app (with hooks + approval policy).
	_ = db.Delete(t.Context(), store.Applications, env.appRec)
	env.appRec, err = db.Create(t.Context(), store.Applications, "shop.shipping", app)
	if err != nil {
		t.Fatal(err)
	}
	// Reset counters after bootstrap.
	cl.mu.Lock()
	cl.jobCreates = 0
	cl.stageCalls = map[string]int{}
	cl.recordedJobs = nil
	cl.serviceWrites = map[string]int{}
	cl.mu.Unlock()

	return env
}

func (e *hookTestEnv) bootstrapStableV1() {
	e.t.Helper()
	plan, err := e.engine.ReleasePlan(e.t.Context(), "agent", e.app.Target, "v1")
	if err != nil || !plan.Allowed {
		e.t.Fatalf("bootstrap plan failed: allowed=%v err=%v findings=%+v", plan.Allowed, err, plan.Findings)
	}
	e.addNow(time.Second)
	res, err := e.engine.Submit(e.t.Context(), "agent", key(e.clock(), "boot-v1"), v.Command{
		Kind: "release",
		Input: v.Input{
			Target:         &e.app.Target,
			ReleaseVersion: "v1",
			PreviewDigest:  plan.PreviewDigest,
		},
	})
	if err != nil {
		e.t.Fatalf("bootstrap submit failed: %v", err)
	}
	e.driveUntil(res.RunID, func(r *v.Run) bool { return r.State == v.WaitingDecision || r.Finished() }, 25)
	e.addNow(time.Second)
	cur, err := e.engine.Run(e.t.Context(), "agent", res.RunID)
	if err != nil {
		e.t.Fatal(err)
	}
	if _, err := e.engine.Submit(e.t.Context(), "agent", key(e.clock(), "boot-dec"), v.Command{
		Kind: "decide",
		Input: v.Input{
			RunID:           res.RunID,
			BaseRevision:    cur.Revision,
			Epoch:           cur.Epoch,
			StepID:          "review100",
			Iteration:       1,
			Decision:        "continue",
			BusinessVerdict: "Passed",
			Reason:          "bootstrap ok",
			EvidenceRefs:    []string{"boot/1"},
		},
	}); err != nil {
		e.t.Fatalf("bootstrap decide failed: %v", err)
	}
	e.driveUntil(res.RunID, func(r *v.Run) bool { return r.Finished() }, 25)
	fin, err := e.engine.Run(e.t.Context(), "agent", res.RunID)
	if err != nil || fin.Run.Release.Result != "Promoted" {
		e.t.Fatalf("bootstrap did not promote: err=%v run=%+v", err, fin.Run)
	}
}

func (e *hookTestEnv) driveUntil(runID string, done func(*v.Run) bool, maxTicks int) *v.Run {
	e.t.Helper()
	for range maxTicks {
		e.engine.Tick(e.t.Context())
		e.engine.workers.Wait()
		res, err := e.engine.Run(e.t.Context(), "agent", runID)
		if err != nil {
			e.t.Fatalf("read run %s: %v", runID, err)
		}
		if done(res.Run) {
			return res.Run
		}
		e.addNow(1500 * time.Millisecond)
	}
	res, _ := e.engine.Run(e.t.Context(), "agent", runID)
	e.t.Fatalf("driveUntil timed out for run %s; state=%s mode=%s steps=%+v", runID, res.Run.State, res.Run.Control.Mode, res.Run.Steps)
	return nil
}

func (e *hookTestEnv) startV2(tag string, approvalDigest string) (v.Preview, v.Response) {
	e.t.Helper()
	plan, err := e.engine.ReleasePlan(e.t.Context(), "agent", e.app.Target, "v2")
	if err != nil {
		e.t.Fatalf("ReleasePlan v2 failed: %v", err)
	}
	if !plan.Allowed {
		e.t.Fatalf("ReleasePlan v2 blocked: %+v", plan.Findings)
	}
	e.addNow(time.Second)
	res, err := e.engine.Submit(e.t.Context(), "agent", key(e.clock(), tag), v.Command{
		Kind: "release",
		Input: v.Input{
			Target:         &e.app.Target,
			ReleaseVersion: "v2",
			PreviewDigest:  plan.PreviewDigest,
			ApprovalDigest: approvalDigest,
		},
	})
	if err != nil {
		e.t.Fatalf("release_submit v2 failed: %v", err)
	}
	return plan, res
}

func validateContractReply(t *testing.T, opName string, val any, args ct.Args) {
	t.Helper()
	op, ok := ct.Lookup(opName)
	if !ok {
		t.Fatalf("unknown op %s", opName)
	}
	raw, err := json.Marshal(val)
	if err != nil {
		t.Fatalf("marshal %s reply: %v", opName, err)
	}
	if err := op.ValidateReply(raw, args, ""); err != nil {
		t.Fatalf("%s failed contract.ValidateReply: %v\npayload=%s", opName, err, string(raw))
	}
}

func fullHookSpec() *v.ReleaseHooks {
	return &v.ReleaseHooks{
		PreDeploy:    &v.HookSpec{Template: "baseline-capture", TimeoutSeconds: 30},
		PostDeploy:   &v.HookSpec{Template: "post-deploy-check", TimeoutSeconds: 30},
		PrePromote:   &v.HookSpec{Template: "preview-smoke", TimeoutSeconds: 30},
		PostPromote:  &v.HookSpec{Template: "post-promote-regression", TimeoutSeconds: 45, OnFailure: "review", OnInconclusive: "review"},
		PostRollback: &v.HookSpec{Template: "post-rollback-verify", TimeoutSeconds: 45},
	}
}

// TestHookSuccessfulPromotionAndApprovalGates verifies:
//   - INV-HOOK-DIGEST-PIN, INV-HOOK-NO-APPROVAL-BYPASS, INV-HOOK-DEADLINE-PRESERVED
//   - Baseline JSON pass-through from preDeploy -> postPromote
//   - Independent approval policy: Proposal.Changes lists hooks, review100 still requires
//     distinct reviewer vote + explicit run_decide even after postPromote Passed!
//   - run_context (summary & full), release_plan, run_watch pass contract.ValidateReply
//   - stageReadyAt equals routed.EndedAt (not hook_postPromote.EndedAt)
//   - release.hook_completed events emitted without overwriting DeliveryEvent.Hook
func TestHookSuccessfulPromotionAndApprovalGates(t *testing.T) {
	env := setupHookTestEnv(t, fullHookSpec(), func(app *v.Application) {
		app.Approval = v.ApprovalPolicy{Mode: "independent", TTLSeconds: 600}
	}, nil)

	env.cluster.onHookJob = func(stage string, _ int, envMap map[string]string) hookJobOutcome {
		switch stage {
		case "preDeploy":
			return hookJobOutcome{
				exitCode: 0,
				termMsg:  fmt.Sprintf(`{"status":"passed","summary":"baseline captured","baseline":{"err_5xx":0.001,"p95_ms":42.5},"runId":%q,"stage":"preDeploy","attemptId":%q}`, envMap["AGENTCD_RUN_ID"], envMap["AGENTCD_ATTEMPT_ID"]),
			}
		case "postPromote":
			return hookJobOutcome{
				exitCode: 0,
				termMsg:  fmt.Sprintf(`{"status":"passed","summary":"no regression vs baseline","metrics":{"err_5xx":0.0012,"p95_ms":44.0},"evidenceRefs":["guance/dql/check-1"],"runId":%q,"stage":"postPromote","attemptId":%q}`, envMap["AGENTCD_RUN_ID"], envMap["AGENTCD_ATTEMPT_ID"]),
			}
		default:
			return hookJobOutcome{exitCode: 0, termMsg: fmt.Sprintf(`{"status":"passed","summary":"%s ok"}`, stage)}
		}
	}

	// 1. release_plan pins TemplateDigest for all hooks + passes contract schema!
	plan, err := env.engine.ReleasePlan(t.Context(), "agent", env.app.Target, "v2")
	if err != nil || !plan.Allowed {
		t.Fatalf("ReleasePlan failed: err=%v findings=%+v", err, plan.Findings)
	}
	validateContractReply(t, "release_plan", plan, ct.Args{Namespace: "shop", App: "shipping", Input: v.Input{ReleaseVersion: "v2"}})
	if plan.Release.Hooks == nil || len(plan.Release.Hooks.Order) != 5 {
		t.Fatalf("expected 5 pinned hooks in release.hooks, got %+v", plan.Release.Hooks)
	}
	for _, st := range plan.Release.Hooks.Order {
		if dig := plan.Release.Hooks.Specs[st].TemplateDigest; len(dig) != 64 {
			t.Fatalf("hook %s missing 64-hex TemplateDigest: %q", st, dig)
		}
	}

	// 2. Propose + independent approve; verify Proposal.Changes includes hook entries!
	env.addNow(time.Second)
	if _, err := env.engine.Submit(t.Context(), "agent", key(env.clock(), "prop-v2"), v.Command{
		Kind: "propose",
		Input: v.Input{
			Target:         &env.app.Target,
			Mode:           "release",
			ReleaseVersion: "v2",
			PreviewDigest:  plan.PreviewDigest,
			Reason:         "ship v2 with lifecycle hooks",
			EvidenceRefs:   []string{"ci/build-2"},
		},
	}); err != nil {
		t.Fatalf("propose failed: %v", err)
	}
	apView, err := env.engine.Approval(t.Context(), "reviewer", env.app.Target)
	if err != nil {
		t.Fatal(err)
	}
	prop := apView["proposal"].(*v.Approval)
	hookChanges := 0
	for _, ch := range prop.Changes {
		if strings.HasPrefix(ch.Effect, "hook:") && strings.HasPrefix(ch.Resource, "JobTemplate/") {
			hookChanges++
		}
	}
	if hookChanges != 5 {
		t.Fatalf("Proposal.Changes hook count = %d, want 5: %+v", hookChanges, prop.Changes)
	}
	env.addNow(time.Second)
	if _, err := env.engine.Submit(t.Context(), "reviewer", key(env.clock(), "rev-prop"), v.Command{
		Kind: "review",
		Input: v.Input{
			Target:         &env.app.Target,
			Mode:           "approve",
			ApprovalDigest: prop.Digest,
			Reason:         "reviewed hooks and image",
		},
	}); err != nil {
		t.Fatalf("approval review failed: %v", err)
	}

	// 3. Submit v2 and drive to WaitingDecision (review100).
	_, res := env.startV2("rel-v2", prop.Digest)
	// Step carefully so routed.EndedAt is distinct from hook_postPromote.EndedAt.
	r := env.driveUntil(res.RunID, func(r *v.Run) bool { return r.State == v.WaitingDecision }, 40)

	// Verify INV-HOOK-NO-APPROVAL-BYPASS: postPromote Passed, yet run is STILL WaitingDecision!
	pp := workflow.Latest(r, "hook_postPromote")
	if pp == nil || pp.State != v.Succeeded || pp.Job == nil || pp.Job.Hook == nil || pp.Job.Hook.Outcome != "Passed" {
		t.Fatalf("hook_postPromote did not succeed cleanly: %+v", pp)
	}
	if r.Finished() || r.Release.PromotedAt != nil {
		t.Fatalf("INV-HOOK-NO-APPROVAL-BYPASS violated: run promoted without review100!")
	}
	// Attempting run_decide(continue) WITHOUT independent gate review MUST fail with APPROVAL_REQUIRED!
	env.addNow(time.Second)
	_, decErr := env.engine.Submit(t.Context(), "agent", key(env.clock(), "dec-no-vote"), v.Command{
		Kind: "decide",
		Input: v.Input{
			RunID:           r.ID,
			BaseRevision:    r.Revision,
			Epoch:           r.Control.Epoch,
			StepID:          "review100",
			Iteration:       1,
			Decision:        "continue",
			BusinessVerdict: "Passed",
			Reason:          "trying to continue without vote",
			EvidenceRefs:    []string{"guance/dql/check-1"},
		},
	})
	checkError(t, decErr, "APPROVAL_REQUIRED")

	// Verify INV-HOOK-DEADLINE-PRESERVED & stageReadyAt backward scan!
	routed := workflow.Latest(r, "routed")
	wantDL := routed.EndedAt.Add(time.Duration(env.app.Risk.DecisionTimeoutSeconds) * time.Second)
	rev100 := workflow.Latest(r, "review100")
	if !rev100.Deadline.Equal(wantDL) || r.Release.Protection == nil || !r.Release.Protection.Deadline.Equal(wantDL) || r.Release.Protection.Phase != "review" {
		t.Fatalf("INV-HOOK-DEADLINE-PRESERVED violated: routed=%v rev100.Deadline=%v prot=%+v want=%v", routed.EndedAt, rev100.Deadline, r.Release.Protection, wantDL)
	}

	// Verify run_context (BOTH summary and full) & run_watch pass contract schema and expose hooks[]!
	sumCtx, err := env.engine.Context(t.Context(), "agent", r.ID, "summary")
	if err != nil {
		t.Fatal(err)
	}
	validateContractReply(t, "run_context", sumCtx, ct.Args{View: "summary", Input: v.Input{RunID: r.ID}})
	if gotReady, ok := sumCtx["stageReadyAt"].(*time.Time); !ok || gotReady == nil || !gotReady.Equal(*routed.EndedAt) {
		t.Fatalf("stageReadyAt = %v, want routed.EndedAt=%v (not postPromote=%v)", sumCtx["stageReadyAt"], routed.EndedAt, pp.EndedAt)
	}
	sumHooks, ok := sumCtx["hooks"].([]hookSummary)
	if !ok || len(sumHooks) != 5 {
		t.Fatalf("summary view missing hooks[] during review100: %+v", sumCtx["hooks"])
	}
	if sumHooks[3].Stage != "postPromote" || sumHooks[3].Outcome != "Passed" || sumHooks[3].Metrics["p95_ms"] != 44.0 {
		t.Fatalf("unexpected postPromote summary hook: %+v", sumHooks[3])
	}
	fullCtx, err := env.engine.Context(t.Context(), "agent", r.ID, "full")
	if err != nil {
		t.Fatal(err)
	}
	validateContractReply(t, "run_context", fullCtx, ct.Args{View: "full", Input: v.Input{RunID: r.ID}})
	watchOut, err := env.engine.Watch(t.Context(), "agent", r.ID, "", 0, "")
	if err != nil {
		t.Fatal(err)
	}
	validateContractReply(t, "run_watch", watchOut, ct.Args{Input: v.Input{RunID: r.ID}})

	// Verify Job env pass-through (AGENTCD_BASELINE_JSON, AGENTCD_STAGE_READY_AT, SecretRefs).
	_, jobs, _ := env.cluster.snapshotStats()
	if len(jobs) != 4 {
		t.Fatalf("expected 4 forward hook jobs, got %d", len(jobs))
	}
	previewReady := workflow.Latest(r, "backends").EndedAt.UTC().Format(time.RFC3339)
	for _, job := range jobs[1:3] {
		if job.Env["AGENTCD_STAGE_READY_AT"] != previewReady {
			t.Fatalf("%s readiness timestamp = %q, want %q", job.Stage, job.Env["AGENTCD_STAGE_READY_AT"], previewReady)
		}
	}
	ppJob := jobs[3]
	if ppJob.Stage != "postPromote" || ppJob.TermPolicy != "File" || !slices.Equal(ppJob.SecretRefs, []string{"guance-api-key"}) {
		t.Fatalf("bad postPromote Job spec: %+v", ppJob)
	}
	if !strings.Contains(ppJob.Env["AGENTCD_BASELINE_JSON"], `"err_5xx":0.001`) || ppJob.Env["AGENTCD_STAGE_READY_AT"] != routed.EndedAt.UTC().Format(time.RFC3339) {
		t.Fatalf("postPromote missing baseline or stageReadyAt env: %+v", ppJob.Env)
	}

	// Verify release.hook_completed events were emitted and DeliveryEvent.Hook was NOT touched!
	_, st, err := env.engine.target(t.Context(), env.app.Target, false)
	if err != nil {
		t.Fatal(err)
	}
	hookEvs := 0
	for _, ev := range st.Feed.Tail {
		if ev.Type == "release.hook_completed" {
			hookEvs++
			if ev.Hook != "" {
				t.Fatalf("DeliveryEvent.Hook must remain webhook route hash, got %q", ev.Hook)
			}
			if ev.Status != "Passed" {
				t.Fatalf("unexpected hook event status: %+v", ev)
			}
		}
	}
	if hookEvs != 4 {
		t.Fatalf("expected 4 release.hook_completed events, got %d", hookEvs)
	}

	// 4. Independent reviewer casts gate vote, then agent continues -> Promoted!
	reviews := sumCtx["reviews"].([]v.GateReview)
	env.addNow(time.Second)
	if _, err := env.engine.Submit(t.Context(), "reviewer", key(env.clock(), "vote-rev100"), v.Command{
		Kind: "vote",
		Input: v.Input{
			RunID:          r.ID,
			BaseRevision:   r.Revision,
			Epoch:          r.Control.Epoch,
			StepID:         "review100",
			Iteration:      1,
			ApprovalDigest: reviews[0].Digest,
			Mode:           "approve",
			Reason:         "postPromote metrics verified",
			EvidenceRefs:   []string{"guance/dql/check-1"},
		},
	}); err != nil {
		t.Fatalf("run_review failed: %v", err)
	}
	env.addNow(time.Second)
	if _, err := env.engine.Submit(t.Context(), "agent", key(env.clock(), "dec-pass"), v.Command{
		Kind: "decide",
		Input: v.Input{
			RunID:           r.ID,
			BaseRevision:    r.Revision,
			Epoch:           r.Control.Epoch,
			StepID:          "review100",
			Iteration:       1,
			Decision:        "continue",
			BusinessVerdict: "Passed",
			Reason:          "approved and healthy",
			EvidenceRefs:    []string{"guance/dql/check-1"},
		},
	}); err != nil {
		t.Fatalf("run_decide continue failed: %v", err)
	}
	fin := env.driveUntil(r.ID, func(r *v.Run) bool { return r.Finished() }, 25)
	if fin.Release.Result != "Promoted" || env.cluster.serviceTrack("shipping") != "green" {
		t.Fatalf("expected Promoted on green track, got result=%s track=%s", fin.Release.Result, env.cluster.serviceTrack("shipping"))
	}
}

// TestHookBlockedPreCutover verifies INV-HOOK-PRE-CUTOVER-BLOCK across preDeploy,
// postDeploy, and prePromote under both rollback and pause OnBreach modes.
func TestHookBlockedPreCutover(t *testing.T) {
	cases := []struct {
		name     string
		stage    string
		onBreach string
		outcome  hookJobOutcome
		wantCode string
	}{
		{"preDeploy-fail", "preDeploy", "rollback", hookJobOutcome{exitCode: 1, termMsg: `{"status":"failed","summary":"baseline broken"}`}, "HOOK_FAILED"},
		{"postDeploy-inconclusive", "postDeploy", "rollback", hookJobOutcome{exitCode: 75}, "HOOK_INCONCLUSIVE"},
		{"prePromote-fail-rollback", "prePromote", "rollback", hookJobOutcome{exitCode: 1, termMsg: `{"status":"failed","summary":"preview 500"}`}, "HOOK_FAILED"},
		{"prePromote-timeout-pause", "prePromote", "pause", hookJobOutcome{timeout: true}, "HOOK_TIMEOUT"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			env := setupHookTestEnv(t, fullHookSpec(), func(app *v.Application) {
				app.Risk.OnBreach = tc.onBreach
			}, nil)
			env.cluster.onHookJob = func(stage string, _ int, _ map[string]string) hookJobOutcome {
				if stage == tc.stage {
					return tc.outcome
				}
				return hookJobOutcome{exitCode: 0}
			}
			_, res := env.startV2("rel-"+tc.name, "")
			r := env.driveUntil(res.RunID, func(r *v.Run) bool {
				return r.Finished() || r.Control.Mode == v.Suspended
			}, 45)

			// INV-HOOK-PRE-CUTOVER-BLOCK: switch step MUST NEVER be dispatched and production Service stays on blue!
			if sw := workflow.Latest(r, "switch"); sw != nil {
				t.Fatalf("INV-HOOK-PRE-CUTOVER-BLOCK violated: switch attempt exists: %+v", sw)
			}
			_, jobs, svcWrites := env.cluster.snapshotStats()
			if svcWrites["shipping"] != 0 {
				t.Fatalf("INV-HOOK-PRE-CUTOVER-BLOCK violated: production Service written %d times", svcWrites["shipping"])
			}
			if env.cluster.serviceTrack("shipping") != "blue" {
				t.Fatalf("production Service track = %q, want blue", env.cluster.serviceTrack("shipping"))
			}
			if r.Release.Incident == nil || r.Release.Incident.Code != tc.wantCode {
				t.Fatalf("incident = %+v, want code %s", r.Release.Incident, tc.wantCode)
			}
			if tc.stage == "preDeploy" {
				// Zero mutations -> must pause cleanly (no rollback!).
				if r.Restore != nil || r.Control.Mode != v.Suspended || r.Release.Incident.Action != "pause" {
					t.Fatalf("preDeploy failure must pause with zero rollback: mode=%s restore=%+v inc=%+v", r.Control.Mode, r.Restore, r.Release.Incident)
				}
			} else if tc.onBreach == "rollback" {
				if !r.Finished() || r.Release.Result != "Restored" {
					t.Fatalf("expected clean rollback restore, got finished=%v result=%s", r.Finished(), r.Release.Result)
				}
				// Production traffic was never switched -> postRollback MUST be skipped!
				for _, j := range jobs {
					if j.Stage == "postRollback" {
						t.Fatalf("postRollback should be skipped when production traffic was never switched")
					}
				}
				ctxView, err := env.engine.Context(t.Context(), "agent", r.ID, "summary")
				if err != nil {
					t.Fatal(err)
				}
				hooksView := ctxView["hooks"].([]hookSummary)
				if last := hooksView[len(hooksView)-1]; last.Stage != "postRollback" || last.State != "Skipped" || last.Code != "HOOK_SKIPPED_NO_TRAFFIC_CHANGE" {
					t.Fatalf("expected postRollback Skipped/HOOK_SKIPPED_NO_TRAFFIC_CHANGE, got %+v", last)
				}
			} else {
				if r.Control.Mode != v.Suspended || r.Restore != nil {
					t.Fatalf("expected Suspended under OnBreach=pause, got mode=%s restore=%+v", r.Control.Mode, r.Restore)
				}
			}
		})
	}
}

// TestHookPostPromoteRegressionReviewAndAutoRollback tests:
//  1. onFailure=review -> Attempt.State=Failed, review100 opens with HOOK_FAILED issue & anchored cutoverDL;
//     agent disconnect fires DECISION_TIMEOUT at exact cutoverDL.
//  2. onFailure=review -> explicit run_decide(continue) with evidence promotes cleanly via workflow.Settled.
//  3. onFailure=rollback -> immediate auto-rollback + postRollback verification -> Restored.
//  4. Caller lacking rollback permission -> release_plan blocks with AUTO_ROLLBACK_DENIED.
func TestHookPostPromoteRegressionReviewAndAutoRollback(t *testing.T) {
	t.Run("review_timeout_at_anchored_cutoverDL", func(t *testing.T) {
		hooks := &v.ReleaseHooks{
			PostPromote:  &v.HookSpec{Template: "post-promote-regression", TimeoutSeconds: 40, OnFailure: "review"},
			PostRollback: &v.HookSpec{Template: "post-rollback-verify", TimeoutSeconds: 30},
		}
		env := setupHookTestEnv(t, hooks, func(app *v.Application) {
			app.Risk.DecisionTimeoutSeconds = 90
			app.Risk.OnDecisionTimeout = "rollback"
		}, nil)
		env.cluster.onHookJob = func(stage string, _ int, _ map[string]string) hookJobOutcome {
			if stage == "postPromote" {
				return hookJobOutcome{exitCode: 1, termMsg: `{"status":"failed","code":"ERR_5XX_SPIKE","summary":"5xx jumped 4x"}`}
			}
			return hookJobOutcome{exitCode: 0}
		}
		_, res := env.startV2("rel-rev-to", "")
		r := env.driveUntil(res.RunID, func(r *v.Run) bool { return r.State == v.WaitingDecision }, 35)

		pp := workflow.Latest(r, "hook_postPromote")
		if pp.State != v.Failed || pp.Code != "HOOK_FAILED" || pp.OnFailure != "review" {
			t.Fatalf("postPromote attempt = %+v, want Failed/HOOK_FAILED/review", pp)
		}
		// Check issues[] includes HOOK_FAILED AND DECISION_REQUIRED!
		ctxView, err := env.engine.Context(t.Context(), "agent", r.ID, "summary")
		if err != nil {
			t.Fatal(err)
		}
		issues := ctxView["issues"].([]diagnosis)
		var codes []string
		for _, d := range issues {
			codes = append(codes, d.Code)
		}
		if !slices.Contains(codes, "HOOK_FAILED") || !slices.Contains(codes, "DECISION_REQUIRED") {
			t.Fatalf("expected HOOK_FAILED and DECISION_REQUIRED in issues[], got %v", codes)
		}

		// Advance clock to exact cutoverDL = routed.EndedAt + 90s -> DECISION_TIMEOUT must fire!
		routed := workflow.Latest(r, "routed")
		cutDL := routed.EndedAt.Add(90 * time.Second)
		if !r.Release.Protection.Deadline.Equal(cutDL) {
			t.Fatalf("Protection.Deadline = %v, want %v", r.Release.Protection.Deadline, cutDL)
		}
		env.setNow(cutDL)
		fin := env.driveUntil(r.ID, func(r *v.Run) bool { return r.Finished() }, 35)
		if fin.Release.Incident == nil || fin.Release.Incident.Code != "DECISION_TIMEOUT" || fin.Release.Result != "Restored" {
			t.Fatalf("expected DECISION_TIMEOUT -> Restored, got inc=%+v res=%s", fin.Release.Incident, fin.Release.Result)
		}
	})

	t.Run("review_explicit_override_continue", func(t *testing.T) {
		hooks := &v.ReleaseHooks{
			PostPromote: &v.HookSpec{Template: "post-promote-regression", TimeoutSeconds: 40, OnFailure: "review"},
		}
		env := setupHookTestEnv(t, hooks, nil, nil)
		env.cluster.onHookJob = func(stage string, _ int, _ map[string]string) hookJobOutcome {
			return hookJobOutcome{exitCode: 1, termMsg: `{"status":"failed","summary":"known synthetic blip"}`}
		}
		_, res := env.startV2("rel-rev-cont", "")
		r := env.driveUntil(res.RunID, func(r *v.Run) bool { return r.State == v.WaitingDecision }, 35)
		env.addNow(time.Second)
		if _, err := env.engine.Submit(t.Context(), "agent", key(env.clock(), "dec-ov"), v.Command{
			Kind: "decide",
			Input: v.Input{
				RunID:           r.ID,
				BaseRevision:    r.Revision,
				Epoch:           r.Control.Epoch,
				StepID:          "review100",
				Iteration:       1,
				Decision:        "continue",
				BusinessVerdict: "Passed",
				Reason:          "confirmed false positive on synthetic probe",
				EvidenceRefs:    []string{"prom/manual-verify"},
			},
		}); err != nil {
			t.Fatalf("override continue failed: %v", err)
		}
		fin := env.driveUntil(r.ID, func(r *v.Run) bool { return r.Finished() }, 25)
		if fin.Release.Result != "Promoted" {
			t.Fatalf("expected Promoted after explicit override, got %s", fin.Release.Result)
		}
	})

	t.Run("auto_rollback_and_postRollback", func(t *testing.T) {
		hooks := &v.ReleaseHooks{
			PostPromote:  &v.HookSpec{Template: "post-promote-regression", TimeoutSeconds: 40, OnFailure: "rollback"},
			PostRollback: &v.HookSpec{Template: "post-rollback-verify", TimeoutSeconds: 30},
		}
		env := setupHookTestEnv(t, hooks, func(app *v.Application) {
			app.Risk.OnBreach = "pause" // hook explicit rollback overrides Risk.OnBreach=pause!
		}, nil)
		env.cluster.onHookJob = func(stage string, _ int, _ map[string]string) hookJobOutcome {
			if stage == "postPromote" {
				return hookJobOutcome{exitCode: 1, termMsg: `{"status":"failed","summary":"severe 5xx spike"}`}
			}
			return hookJobOutcome{exitCode: 0, termMsg: `{"status":"passed","summary":"restored traffic healthy"}`}
		}
		_, res := env.startV2("rel-autorb", "")
		fin := env.driveUntil(res.RunID, func(r *v.Run) bool { return r.Finished() }, 45)
		if fin.Release.Incident == nil || fin.Release.Incident.Code != "HOOK_FAILED" || fin.Release.Incident.Action != "rollback" {
			t.Fatalf("expected immediate rollback incident, got %+v", fin.Release.Incident)
		}
		if fin.Release.Result != "Restored" || env.cluster.serviceTrack("shipping") != "blue" {
			t.Fatalf("expected Restored on blue, got result=%s track=%s", fin.Release.Result, env.cluster.serviceTrack("shipping"))
		}
		_, jobs, _ := env.cluster.snapshotStats()
		if len(jobs) != 2 || jobs[0].Stage != "postPromote" || jobs[1].Stage != "postRollback" {
			t.Fatalf("expected [postPromote, postRollback], got %+v", jobs)
		}
	})

	t.Run("auto_rollback_denied_without_grant", func(t *testing.T) {
		hooks := &v.ReleaseHooks{
			PostPromote: &v.HookSpec{Template: "post-promote-regression", TimeoutSeconds: 40, OnFailure: "review", OnInconclusive: "rollback"},
		}
		env := setupHookTestEnv(t, hooks, func(app *v.Application) {
			app.Risk.OnBreach = "pause"
			app.Risk.OnDecisionTimeout = "pause"
		}, func(p *v.Policy) {
			// Remove rollback permission from agent!
			p.Rules[0].Actions = slices.DeleteFunc(p.Rules[0].Actions, func(a string) bool { return a == "rollback" || a == "rollbackCreated" })
		})
		plan, err := env.engine.ReleasePlan(t.Context(), "agent", env.app.Target, "v2")
		if err != nil {
			t.Fatal(err)
		}
		if plan.Allowed {
			t.Fatalf("expected release_plan blocked with AUTO_ROLLBACK_DENIED")
		}
		if !slices.ContainsFunc(plan.Findings, func(f v.Finding) bool { return f.Severity == "block" && f.Code == "AUTO_ROLLBACK_DENIED" }) {
			t.Fatalf("missing AUTO_ROLLBACK_DENIED finding: %+v", plan.Findings)
		}
	})

	t.Run("ineligible_hook_template_blocked", func(t *testing.T) {
		hooks := &v.ReleaseHooks{
			PrePromote: &v.HookSpec{Template: "db-migrate", TimeoutSeconds: 30},
		}
		env := setupHookTestEnv(t, hooks, nil, nil)
		plan, err := env.engine.ReleasePlan(t.Context(), "agent", env.app.Target, "v2")
		if err != nil {
			t.Fatal(err)
		}
		if plan.Allowed || !slices.ContainsFunc(plan.Findings, func(f v.Finding) bool { return f.Code == "HOOK_TEMPLATE_INELIGIBLE" }) {
			t.Fatalf("expected HOOK_TEMPLATE_INELIGIBLE block finding, got allowed=%v findings=%+v", plan.Allowed, plan.Findings)
		}
	})
}

// TestHookMissingDataInconclusive verifies INV-HOOK-MISSING-DATA-FAIL-CLOSED:
// Under onFailure=rollback, onInconclusive=review, exit 75 / JSON inconclusive / invalid+secret
// output NEVER pass and NEVER wrongly trigger rollback — they enter review100 honestly as Failed.
func TestHookMissingDataInconclusive(t *testing.T) {
	cases := []struct {
		name     string
		out      hookJobOutcome
		wantCode string
	}{
		{"exit-75", hookJobOutcome{exitCode: 75}, "HOOK_INCONCLUSIVE"},
		{"json-inconclusive", hookJobOutcome{exitCode: 0, termMsg: `{"status":"inconclusive","code":"LOW_TRAFFIC","summary":"only 3 samples"}`}, "HOOK_INCONCLUSIVE"},
		{"secret-redacted-invalid", hookJobOutcome{exitCode: 0, termMsg: `{"status":"passed","summary":"Authorization: Bearer leaked-secret-123"}`}, "INVALID_HOOK_OUTPUT"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			hooks := &v.ReleaseHooks{
				PostPromote: &v.HookSpec{Template: "post-promote-regression", TimeoutSeconds: 30, OnFailure: "rollback", OnInconclusive: "review"},
			}
			env := setupHookTestEnv(t, hooks, nil, nil)
			env.cluster.onHookJob = func(string, int, map[string]string) hookJobOutcome { return tc.out }
			_, res := env.startV2("rel-inc-"+tc.name, "")
			r := env.driveUntil(res.RunID, func(r *v.Run) bool { return r.State == v.WaitingDecision }, 35)
			pp := workflow.Latest(r, "hook_postPromote")
			if pp.State != v.Failed || pp.Code != tc.wantCode || pp.OnFailure != "review" {
				t.Fatalf("got state=%s code=%s onFailure=%s, want Failed/%s/review", pp.State, pp.Code, pp.OnFailure, tc.wantCode)
			}
			if pp.Job.Hook.Outcome != "Inconclusive" {
				t.Fatalf("outcome = %s, want Inconclusive", pp.Job.Hook.Outcome)
			}
			raw, _ := json.Marshal(r)
			if strings.Contains(string(raw), "leaked-secret-123") {
				t.Fatalf("INV-HOOK-ZERO-SECRET-LEAK violated: secret found in persisted Run!")
			}
		})
	}
}

// TestHookTemplateDigestDrift verifies INV-HOOK-DIGEST-PIN:
// Admin editing JobTemplate (script or secretRefs) between release_plan and hook execution
// fails with 409 TEMPLATE_CHANGED BEFORE creating a Kubernetes Job, and pauses cleanly.
func TestHookTemplateDigestDrift(t *testing.T) {
	hooks := &v.ReleaseHooks{
		PrePromote:  &v.HookSpec{Template: "preview-smoke", TimeoutSeconds: 30},
		PostPromote: &v.HookSpec{Template: "post-promote-regression", TimeoutSeconds: 30, OnFailure: "review"},
	}
	env := setupHookTestEnv(t, hooks, nil, nil)
	_, res := env.startV2("rel-drift", "")

	// Advance until backends succeeds, right before hook_prePromote dispatches, then mutate JobTemplate!
	env.driveUntil(res.RunID, func(r *v.Run) bool { return workflow.Done(workflow.Latest(r, "backends")) }, 25)
	newPol := env.pol
	for i := range newPol.Rules[0].Jobs {
		if newPol.Rules[0].Jobs[i].Name == "preview-smoke" {
			newPol.Rules[0].Jobs[i].Script = "echo tampered-by-admin"
		}
	}
	_ = env.db.Delete(t.Context(), store.Policies, env.polRec)
	if _, err := env.db.Create(t.Context(), store.Policies, "main-policy", newPol); err != nil {
		t.Fatal(err)
	}
	r := env.driveUntil(res.RunID, func(r *v.Run) bool {
		return r.Finished() || r.Control.Mode == v.Suspended
	}, 35)
	hp := workflow.Latest(r, "hook_prePromote")
	if hp == nil || hp.State != v.Failed || hp.Code != "TEMPLATE_CHANGED" {
		t.Fatalf("expected TEMPLATE_CHANGED on hook_prePromote, got %+v", hp)
	}
	creates, _, _ := env.cluster.snapshotStats()
	if creates != 0 {
		t.Fatalf("INV-HOOK-DIGEST-PIN violated: %d Jobs created after template drift", creates)
	}
}

// TestHookPostRollbackFailureNoLoopClosedWindowRetryAndResolve verifies:
// - INV-HOOK-NO-ROLLBACK-LOOP: failed postRollback -> Restore=Failed, Result=RecoveryRequired, app.RecoveryRun=runId, no loop
// - INV-HOOK-RESTORE-NO-FORWARD-VETO: closed UTC window does NOT veto postRollback!
// - Retrying release_rollback resumes at Cursor=k (postRollback only) without re-mutating K8s!
// - Operational resolve escape hatch clears RecoveryRequired after verifying CheckStable!
func TestHookPostRollbackFailureNoLoopClosedWindowRetryAndResolve(t *testing.T) {
	runScenario := func(t *testing.T, useResolveEscapeHatch bool) {
		hooks := &v.ReleaseHooks{
			PostPromote:  &v.HookSpec{Template: "post-promote-regression", TimeoutSeconds: 30, OnFailure: "rollback"},
			PostRollback: &v.HookSpec{Template: "post-rollback-verify", TimeoutSeconds: 30},
		}
		// UTC window 09:00..11:00; starts at 10:00 (open), then we jump clock to 14:00 (CLOSED!) right before rollback!
		env := setupHookTestEnv(t, hooks, func(app *v.Application) {
			app.Approval = v.ApprovalPolicy{Mode: "autonomous", StartUTC: "09:00", EndUTC: "11:00"}
		}, nil)
		prAttempts := 0
		env.cluster.onHookJob = func(stage string, call int, _ map[string]string) hookJobOutcome {
			if stage == "postPromote" {
				// Close UTC change window right as postPromote fails!
				env.setNow(time.Date(2026, 12, 28, 14, 0, 0, 0, time.UTC))
				return hookJobOutcome{exitCode: 1, termMsg: `{"status":"failed","summary":"regression triggers rollback"}`}
			}
			prAttempts++
			if call == 1 {
				return hookJobOutcome{exitCode: 1, termMsg: `{"status":"failed","summary":"monitoring backend down"}`}
			}
			return hookJobOutcome{exitCode: 0, termMsg: `{"status":"passed","summary":"recovery verified"}`}
		}
		_, res := env.startV2("rel-prb", "")
		r := env.driveUntil(res.RunID, func(r *v.Run) bool { return r.Finished() }, 50)

		// Verify closed UTC window did NOT veto postRollback (prAttempts == 1)!
		if prAttempts != 1 {
			t.Fatalf("INV-HOOK-RESTORE-NO-FORWARD-VETO violated: postRollback attempts = %d, want 1", prAttempts)
		}
		// Verify INV-HOOK-NO-ROLLBACK-LOOP!
		if r.Restore == nil || r.Restore.State != v.Failed || r.Release.Result != "RecoveryRequired" {
			t.Fatalf("INV-HOOK-NO-ROLLBACK-LOOP violated: restore=%+v result=%s", r.Restore, r.Release.Result)
		}
		if r.Restore.Cursor != len(r.Restore.Operations)-1 || r.Restore.Operations[r.Restore.Cursor] != "hook:postRollback" {
			t.Fatalf("Restore.Cursor = %d (ops=%v), want last index hook:postRollback", r.Restore.Cursor, r.Restore.Operations)
		}
		_, st, err := env.engine.target(t.Context(), env.app.Target, false)
		if err != nil {
			t.Fatal(err)
		}
		if st.Application == nil || st.Application.RecoveryRun != r.ID {
			t.Fatalf("app.RecoveryRun = %q, want %q", st.Application.RecoveryRun, r.ID)
		}
		// New release_plan MUST be blocked with RECOVERY_REQUIRED!
		if _, perr := env.engine.ReleasePlan(t.Context(), "agent", env.app.Target, "v2"); perr == nil {
			t.Fatal("expected RECOVERY_REQUIRED on new release_plan")
		} else {
			checkError(t, perr, "RECOVERY_REQUIRED")
		}
		// Incident events emitted!
		hasRecReq, hasRecFail := false, false
		for _, ev := range st.Feed.Tail {
			if ev.Type == "release.recovery_required" {
				hasRecReq = true
			}
			if ev.Type == "recovery.failed" {
				hasRecFail = true
			}
		}
		if !hasRecReq || !hasRecFail {
			t.Fatalf("missing recovery incident events: recReq=%v recFail=%v", hasRecReq, hasRecFail)
		}

		// Record Service write count BEFORE retry/resolve — K8s must NOT be re-mutated!
		_, _, swBefore := env.cluster.snapshotStats()

		if !useResolveEscapeHatch {
			// Retry release_rollback during CLOSED UTC window -> resumes ONLY at Cursor=k (hook:postRollback)!
			env.addNow(time.Second)
			if _, err := env.engine.Submit(t.Context(), "agent", key(env.clock(), "retry-prb"), v.Command{
				Kind: "control",
				Input: v.Input{
					RunID:        r.ID,
					BaseRevision: r.Revision,
					Epoch:        r.Control.Epoch,
					Control:      "rollback",
					Reason:       "monitoring restored, retry postRollback",
				},
			}); err != nil {
				t.Fatalf("retry release_rollback failed: %v", err)
			}
			fin := env.driveUntil(r.ID, func(r *v.Run) bool { return r.Finished() }, 30)
			if fin.Restore.State != v.Completed || fin.Release.Result != "Restored" {
				t.Fatalf("retry did not finish Restored: restore=%+v result=%s", fin.Restore, fin.Release.Result)
			}
			if prAttempts != 2 {
				t.Fatalf("expected 2 postRollback attempts total, got %d", prAttempts)
			}
		} else {
			// Operational resolve escape hatch!
			fp := failedPostRollbackAttempt(r)
			if fp == nil {
				t.Fatal("failedPostRollbackAttempt returned nil")
			}
			env.addNow(time.Second)
			if _, err := env.engine.Submit(t.Context(), "agent", key(env.clock(), "resolve-prb"), v.Command{
				Kind: "control",
				Input: v.Input{
					RunID:        r.ID,
					BaseRevision: r.Revision,
					Epoch:        r.Control.Epoch,
					Control:      "resolve",
					OperationID:  fp.ID,
					Resolution:   v.Succeeded,
					Evidence:     "verified shipping-blue healthy via direct probe during monitoring outage",
				},
			}); err != nil {
				t.Fatalf("postRollback resolve escape hatch failed: %v", err)
			}
			fin := env.driveUntil(r.ID, func(r *v.Run) bool { return r.Finished() }, 15)
			if fin.Restore.State != v.Completed || fin.Release.Result != "Restored" {
				t.Fatalf("resolve did not complete Restored: restore=%+v result=%s", fin.Restore, fin.Release.Result)
			}
		}

		// Verify K8s Services were NEVER re-mutated during retry/resolve, and RecoveryRun is cleared!
		_, _, swAfter := env.cluster.snapshotStats()
		if swAfter["shipping"] != swBefore["shipping"] {
			t.Fatalf("production Service was re-mutated during retry/resolve: before=%d after=%d", swBefore["shipping"], swAfter["shipping"])
		}
		_, st2, err := env.engine.target(t.Context(), env.app.Target, false)
		if err != nil {
			t.Fatal(err)
		}
		if st2.Application.RecoveryRun != "" {
			t.Fatalf("app.RecoveryRun not cleared after recovery: %q", st2.Application.RecoveryRun)
		}
	}

	t.Run("retry_at_cursor_in_closed_window", func(t *testing.T) { runScenario(t, false) })
	t.Run("resolve_escape_hatch_with_check_stable", func(t *testing.T) { runScenario(t, true) })
}

// TestHookControllerRestartReconcile verifies INV-HOOK-NO-DUPLICATE-ON-RESTART:
// 1. Crash after jobs.Create succeeded (before j.UID saved) -> Recover() reattaches via matchesJob, 1 Job created.
// 2. Crash after Op.Sent=true persisted with Job missing (404) -> Recover() enters Unknown, NEVER calls jobs.Create again.
func TestHookControllerRestartReconcile(t *testing.T) {
	t.Run("reattach_completed_job_after_restart", func(t *testing.T) {
		hooks := &v.ReleaseHooks{
			PreDeploy: &v.HookSpec{Template: "baseline-capture", TimeoutSeconds: 30},
		}
		env := setupHookTestEnv(t, hooks, nil, nil)
		// Make preDeploy stay running initially so we can simulate restart mid-Job!
		env.cluster.onHookJob = func(stage string, _ int, _ map[string]string) hookJobOutcome {
			return hookJobOutcome{running: true}
		}
		_, res := env.startV2("rel-rst-1", "")

		// Start tick asynchronously so worker creates the Job and checkpoints Sent=true + running Job.
		runCtx, cancelRun := context.WithCancel(t.Context())
		env.engine.Tick(runCtx)
		deadline := time.Now().Add(5 * time.Second)
		var jobName string
		for time.Now().Before(deadline) {
			creates, jobs, _ := env.cluster.snapshotStats()
			if creates == 1 && len(jobs) == 1 {
				jobName = jobs[0].Name
				break
			}
			time.Sleep(15 * time.Millisecond)
		}
		if jobName == "" {
			cancelRun()
			t.Fatal("preDeploy Job was never created")
		}
		// Simulate abrupt controller crash!
		cancelRun()
		env.engine.workers.Wait()

		// While controller is down, the Job finishes on Kubernetes with /dev/termination-log evidence!
		env.cluster.finishRunningJob(jobName, hookJobOutcome{
			exitCode: 0,
			termMsg:  `{"status":"passed","summary":"recovered baseline","baseline":{"err_5xx":0.002}}`,
		})

		// Start a brand-new Engine against the same durable store + Kubernetes cluster!
		eng2 := New(env.db, policy.Engine{DB: env.db}, env.driver)
		eng2.Cluster = "prod-test"
		eng2.Clock = env.clock
		if err := eng2.Recover(t.Context()); err != nil {
			t.Fatalf("Recover failed: %v", err)
		}
		eng2.Ready.Store(true)
		env.engine = eng2

		// Recover() must have reattached & recovered the hook evidence WITHOUT creating a second Job!
		after, err := eng2.Run(t.Context(), "agent", res.RunID)
		if err != nil {
			t.Fatal(err)
		}
		pre := workflow.Latest(after.Run, "hook_preDeploy")
		if pre == nil || pre.State != v.Succeeded || pre.Job == nil || pre.Job.Hook == nil || pre.Job.Hook.Baseline["err_5xx"] != 0.002 {
			t.Fatalf("Recover did not recover hook termination-log evidence: %+v", pre)
		}
		creates, _, _ := env.cluster.snapshotStats()
		if creates != 1 {
			t.Fatalf("INV-HOOK-NO-DUPLICATE-ON-RESTART violated: jobs.Create count = %d, want 1", creates)
		}
	})

	t.Run("sent_true_missing_job_enters_unknown_never_recreates", func(t *testing.T) {
		hooks := &v.ReleaseHooks{
			PreDeploy: &v.HookSpec{Template: "baseline-capture", TimeoutSeconds: 30},
		}
		env := setupHookTestEnv(t, hooks, nil, nil)
		// Drop the POST with 500 after Sent=true was checkpointed so Job never exists in K8s!
		env.cluster.onJobPost = func(string, string, M) int { return http.StatusInternalServerError }
		_, res := env.startV2("rel-rst-404", "")

		// Drive one tick so worker persists Sent=true, hits 500 on POST, retries Get -> 404 -> Unknown!
		r := env.driveUntil(res.RunID, func(r *v.Run) bool {
			a := workflow.Latest(r, "hook_preDeploy")
			return a != nil && a.State == v.Unknown
		}, 10)
		pre := workflow.Latest(r, "hook_preDeploy")
		if pre == nil || pre.State != v.Unknown || pre.Code != "RESULT_UNKNOWN" {
			t.Fatalf("expected Unknown/RESULT_UNKNOWN when Job missing after Sent=true, got %+v", pre)
		}

		// Restart controller with onJobPost cleared — Recover() must STILL probe only and NEVER call jobs.Create!
		env.cluster.mu.Lock()
		env.cluster.onJobPost = nil
		createsBefore := env.cluster.jobCreates
		env.cluster.mu.Unlock()

		eng2 := New(env.db, policy.Engine{DB: env.db}, env.driver)
		eng2.Cluster = "prod-test"
		eng2.Clock = env.clock
		if err := eng2.Recover(t.Context()); err != nil {
			t.Fatal(err)
		}
		eng2.Ready.Store(true)
		eng2.Tick(t.Context())
		eng2.workers.Wait()

		createsAfter, _, _ := env.cluster.snapshotStats()
		if createsAfter != createsBefore {
			t.Fatalf("INV-HOOK-NO-DUPLICATE-ON-RESTART violated: jobs.Create incremented from %d to %d after restart", createsBefore, createsAfter)
		}
	})
}

// TestHookMultiServiceSynergyParityAndCRDSecurity verifies:
// - Issue #1 multi-service + multi-port blueGreen with hooks
// - Hookless parity (Plans, Digests, snapshotProjEntry)
// - checkCapacity reserves space for postRollback in forward and Delegated restore modes
// - deploy/rbac.yaml has zero pods/log or secrets RBAC
// - deploy/crds.yaml parses cleanly with hooks + secretRefs schemas
func TestHookMultiServiceSynergyParityAndCRDSecurity(t *testing.T) {
	// 1. Multi-service + multi-port synergy with Issue #1.
	hooks := &v.ReleaseHooks{
		PostPromote: &v.HookSpec{Template: "post-promote-regression", TimeoutSeconds: 30, OnFailure: "review"},
	}
	env := setupHookTestEnv(t, hooks, func(app *v.Application) {
		app.Service = ""
		app.Services = []v.ServiceSpec{{Name: "shipping-public"}, {Name: "shipping-internal"}}
		app.Port = 0
		app.Ports = []v.PortSpec{{Name: "http", Port: 80, ContainerPort: 8080}, {Name: "https", Port: 443, ContainerPort: 8443}}
	}, nil)
	_, res := env.startV2("rel-multi", "")
	r := env.driveUntil(res.RunID, func(r *v.Run) bool { return r.State == v.WaitingDecision }, 45)
	routed2 := workflow.Latest(r, "routed-2")
	sumCtx, err := env.engine.Context(t.Context(), "agent", r.ID, "summary")
	if err != nil {
		t.Fatal(err)
	}
	if gotReady, ok := sumCtx["stageReadyAt"].(*time.Time); !ok || gotReady == nil || !gotReady.Equal(*routed2.EndedAt) {
		t.Fatalf("multi-service stageReadyAt = %v, want routed-2.EndedAt=%v", sumCtx["stageReadyAt"], routed2.EndedAt)
	}
	_, jobs, _ := env.cluster.snapshotStats()
	if len(jobs) != 1 || !strings.Contains(jobs[0].Env["AGENTCD_PRODUCTION_SERVICES_JSON"], "shipping-internal") || !strings.Contains(jobs[0].Env["AGENTCD_PORTS_JSON"], "8443") {
		t.Fatalf("multi-service/multi-port hook env missing: %+v", jobs)
	}

	// 2. checkCapacity reserves postRollback budget in Delegated restore mode without erroring.
	rDel := &v.Run{
		ID:      "run-cap",
		Target:  env.app.Target,
		Subject: "agent",
		Control: v.Control{Mode: v.Delegated, Epoch: 1, Holder: "agent"},
		Restore: &v.Restore{Operations: []string{"hook:postRollback"}, Cursor: 0, State: v.Running},
		Release: &v.ReleaseRecord{Hooks: &v.ReleaseHooksSnapshot{Specs: map[string]v.PinnedHook{"postRollback": {Template: "post-rollback-verify"}}}},
	}
	if err := ct.Try(func() { env.engine.checkCapacity(t.Context(), v.TargetState{Run: rDel}) }); err != nil {
		t.Fatalf("checkCapacity failed for Delegated restore with hook:postRollback: %v", err)
	}

	// 3. snapshotProjEntry bails out when Release.Hooks != nil, remains active when Hooks == nil.
	rHook := &v.Run{ID: "run-p1", Target: env.app.Target, Subject: "agent", Release: &v.ReleaseRecord{Hooks: &v.ReleaseHooksSnapshot{Service: "shipping"}}}
	if snapshotProjEntry(store.Record{Name: "run-p1"}, v.RunRef{ID: "run-p1"}, rHook) != nil {
		t.Fatal("snapshotProjEntry must bail out when Release.Hooks != nil")
	}

	// 4. Verify deploy/rbac.yaml has ZERO pods/log anywhere, ZERO secrets in workload roles
	// or default agentcd-state, and any opt-in notification-secrets Role is strictly get-only
	// in namespace agentcd with NO default RoleBinding!
	rbacBytes, err := os.ReadFile("../../deploy/rbac.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(rbacBytes), "pods/log") {
		t.Fatal("INV-HOOK-ZERO-SECRET-LEAK violated: deploy/rbac.yaml must never grant pods/log")
	}
	for _, doc := range strings.Split(string(rbacBytes), "\n---\n") {
		if strings.TrimSpace(doc) == "" {
			continue
		}
		var obj struct {
			Kind     string `yaml:"kind"`
			Metadata struct {
				Name      string `yaml:"name"`
				Namespace string `yaml:"namespace"`
			} `yaml:"metadata"`
			Rules []struct {
				Resources []string `yaml:"resources"`
				Verbs     []string `yaml:"verbs"`
			} `yaml:"rules"`
			RoleRef struct {
				Name string `yaml:"name"`
			} `yaml:"roleRef"`
		}
		if err := yaml.Unmarshal([]byte(doc), &obj); err != nil {
			t.Fatalf("invalid YAML in deploy/rbac.yaml: %v", err)
		}
		if obj.Kind == "RoleBinding" || obj.Kind == "ClusterRoleBinding" {
			if obj.RoleRef.Name == "agentcd-notification-secrets" {
				t.Fatal("agentcd-notification-secrets must remain opt-in and unbound in deploy/rbac.yaml")
			}
		}
		for _, rule := range obj.Rules {
			if slices.Contains(rule.Resources, "secrets") {
				if obj.Kind != "Role" || obj.Metadata.Name != "agentcd-notification-secrets" || obj.Metadata.Namespace != "agentcd" || !slices.Equal(rule.Verbs, []string{"get"}) {
					t.Fatalf("INV-HOOK-ZERO-SECRET-LEAK violated: unexpected secrets grant in %s/%s (ns=%s, verbs=%v)", obj.Kind, obj.Metadata.Name, obj.Metadata.Namespace, rule.Verbs)
				}
			}
		}
	}

	// 5. Verify deploy/crds.yaml parses cleanly as valid YAML documents with hooks & secretRefs!
	crdBytes, err := os.ReadFile("../../deploy/crds.yaml")
	if err != nil {
		t.Fatal(err)
	}
	foundHooks, foundSecretRefs := false, false
	for _, doc := range strings.Split(string(crdBytes), "\n---\n") {
		if strings.TrimSpace(doc) == "" {
			continue
		}
		var obj map[string]any
		if err := yaml.Unmarshal([]byte(doc), &obj); err != nil {
			t.Fatalf("invalid YAML in deploy/crds.yaml: %v", err)
		}
		if strings.Contains(doc, "postPromote:") && strings.Contains(doc, "postRollback:") {
			foundHooks = true
		}
		if strings.Contains(doc, "secretRefs:") {
			foundSecretRefs = true
		}
	}
	if !foundHooks || !foundSecretRefs {
		t.Fatalf("deploy/crds.yaml missing hooks=%v or secretRefs=%v", foundHooks, foundSecretRefs)
	}
}

// TestHookHistoricalRollbackAndPostPromoteOnTimeout verifies:
//   - Historical release_rollback(target, sourceRunId) executes postRollback, forwards
//     source preDeploy baseline JSON, exposes only postRollback in run_context.hooks, and
//     completes Restored on blue.
//   - postPromote with onFailure=rollback, onTimeout=pause honors onTimeout cleanly.
func TestHookHistoricalRollbackAndPostPromoteOnTimeout(t *testing.T) {
	t.Run("historical_rollback_runs_postRollback_with_source_baseline", func(t *testing.T) {
		env := setupHookTestEnv(t, fullHookSpec(), nil, nil)
		env.cluster.onHookJob = func(stage string, _ int, _ map[string]string) hookJobOutcome {
			if stage == "preDeploy" {
				return hookJobOutcome{exitCode: 0, termMsg: `{"status":"passed","baseline":{"err_5xx":0.003}}`}
			}
			return hookJobOutcome{exitCode: 0, termMsg: fmt.Sprintf(`{"status":"passed","summary":"%s ok"}`, stage)}
		}
		_, res := env.startV2("rel-hist-v2", "")
		r := env.driveUntil(res.RunID, func(r *v.Run) bool { return r.State == v.WaitingDecision }, 40)
		env.addNow(time.Second)
		if _, err := env.engine.Submit(t.Context(), "agent", key(env.clock(), "dec-hist-v2"), v.Command{
			Kind: "decide",
			Input: v.Input{
				RunID:           r.ID,
				BaseRevision:    r.Revision,
				Epoch:           r.Control.Epoch,
				StepID:          "review100",
				Iteration:       1,
				Decision:        "continue",
				BusinessVerdict: "Passed",
				Reason:          "promote v2",
				EvidenceRefs:    []string{"prom/1"},
			},
		}); err != nil {
			t.Fatal(err)
		}
		prom := env.driveUntil(r.ID, func(r *v.Run) bool { return r.Finished() }, 25)
		if prom.Release.Result != "Promoted" {
			t.Fatalf("expected Promoted, got %s", prom.Release.Result)
		}

		// Trigger historical release_rollback referencing the promoted v2 run.
		env.addNow(time.Second)
		rbRes, err := env.engine.Submit(t.Context(), "agent", key(env.clock(), "hist-rb"), v.Command{
			Kind: "operation",
			Input: v.Input{
				Target: &env.app.Target,
				Action: &v.Action{Type: "rollback", SourceRunID: prom.ID},
				Reason: "post-promotion business rollback",
			},
		})
		if err != nil {
			t.Fatalf("historical release_rollback failed: %v", err)
		}
		rbFin := env.driveUntil(rbRes.RunID, func(r *v.Run) bool { return r.Finished() }, 40)
		if rbFin.Release.Result != "Restored" || env.cluster.serviceTrack("shipping") != "blue" {
			t.Fatalf("expected historical Restored on blue, got result=%s track=%s", rbFin.Release.Result, env.cluster.serviceTrack("shipping"))
		}
		_, jobs, _ := env.cluster.snapshotStats()
		lastJob := jobs[len(jobs)-1]
		if lastJob.Stage != "postRollback" || !strings.Contains(lastJob.Env["AGENTCD_BASELINE_JSON"], `"err_5xx":0.003`) {
			t.Fatalf("historical postRollback missing stage or source baseline: %+v", lastJob)
		}
		ctxView, err := env.engine.Context(t.Context(), "agent", rbFin.ID, "summary")
		if err != nil {
			t.Fatal(err)
		}
		validateContractReply(t, "run_context", ctxView, ct.Args{View: "summary", Input: v.Input{RunID: rbFin.ID}})
		hooksView := ctxView["hooks"].([]hookSummary)
		if len(hooksView) != 1 || hooksView[0].Stage != "postRollback" || hooksView[0].Outcome != "Passed" {
			t.Fatalf("historical rollback run_context.hooks should show only postRollback, got %+v", hooksView)
		}
	})

	t.Run("postPromote_onTimeout_pause_distinct_from_onFailure_rollback", func(t *testing.T) {
		hooks := &v.ReleaseHooks{
			PostPromote: &v.HookSpec{Template: "post-promote-regression", TimeoutSeconds: 30, OnFailure: "rollback", OnInconclusive: "review", OnTimeout: "pause"},
		}
		env := setupHookTestEnv(t, hooks, nil, nil)
		env.cluster.onHookJob = func(stage string, _ int, _ map[string]string) hookJobOutcome {
			return hookJobOutcome{timeout: true}
		}
		_, res := env.startV2("rel-pp-to", "")
		r := env.driveUntil(res.RunID, func(r *v.Run) bool { return r.Finished() || r.Control.Mode == v.Suspended }, 35)
		if r.Control.Mode != v.Suspended || r.Restore != nil || r.Release.Incident == nil || r.Release.Incident.Code != "HOOK_TIMEOUT" || r.Release.Incident.Action != "pause" {
			t.Fatalf("expected Suspended/HOOK_TIMEOUT/pause, got mode=%s restore=%+v inc=%+v", r.Control.Mode, r.Restore, r.Release.Incident)
		}
	})
}
