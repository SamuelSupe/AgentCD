package executor

import (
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

	v "agentcd/api/v1alpha1"
	c "agentcd/internal/contract"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/rest"
)

type issue1KubeMock struct {
	mu      sync.Mutex
	seq     int
	objects map[string]map[string]M // plural -> name -> object
	puts    []M
	srv     *httptest.Server
	client  dynamic.Interface
}

func newIssue1KubeMock(t *testing.T) *issue1KubeMock {
	t.Helper()
	km := &issue1KubeMock{objects: map[string]map[string]M{}}
	km.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		parts := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
		nsIdx := slices.Index(parts, "namespaces")
		if nsIdx < 0 || nsIdx+2 >= len(parts) {
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"NotFound","code":404}`))
			return
		}
		plural := parts[nsIdx+2]
		km.mu.Lock()
		defer km.mu.Unlock()
		if km.objects[plural] == nil {
			km.objects[plural] = map[string]M{}
		}
		if nsIdx+3 < len(parts) {
			name := parts[nsIdx+3]
			switch r.Method {
			case http.MethodGet:
				o, ok := km.objects[plural][name]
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
				km.seq++
				meta := at[M](body, "metadata")
				if meta["resourceVersion"] == nil || meta["resourceVersion"] == "" {
					meta["resourceVersion"] = fmt.Sprint(km.seq)
				} else {
					meta["resourceVersion"] = fmt.Sprint(km.seq)
				}
				copied := runtime.DeepCopyJSON(body)
				km.objects[plural][name] = copied
				km.puts = append(km.puts, runtime.DeepCopyJSON(body))
				_ = json.NewEncoder(w).Encode(copied)
			case http.MethodDelete:
				delete(km.objects[plural], name)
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
			km.seq++
			meta := at[M](body, "metadata")
			name := at[string](meta, "name")
			if at[string](meta, "uid") == "" {
				meta["uid"] = fmt.Sprintf("uid-%s-%d", name, km.seq)
			}
			meta["resourceVersion"] = fmt.Sprint(km.seq)
			copied := runtime.DeepCopyJSON(body)
			km.objects[plural][name] = copied
			_ = json.NewEncoder(w).Encode(copied)
			return
		}
		// LIST with labelSelector support
		var sel labels.Selector
		if ls := r.URL.Query().Get("labelSelector"); ls != "" {
			var err error
			sel, err = labels.Parse(ls)
			if err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
		}
		items := make([]M, 0, len(km.objects[plural]))
		for _, o := range km.objects[plural] {
			if sel != nil {
				rawLbls := at[M](at[M](o, "metadata"), "labels")
				ls := labels.Set{}
				for k, val := range rawLbls {
					if s, ok := val.(string); ok {
						ls[k] = s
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
	t.Cleanup(km.srv.Close)
	cl, err := dynamic.NewForConfig(&rest.Config{Host: km.srv.URL, QPS: -1})
	if err != nil {
		t.Fatal(err)
	}
	km.client = cl
	return km
}
func (km *issue1KubeMock) put(plural, name string, o M) {
	km.mu.Lock()
	defer km.mu.Unlock()
	if km.objects[plural] == nil {
		km.objects[plural] = map[string]M{}
	}
	km.objects[plural][name] = runtime.DeepCopyJSON(o)
}
func (km *issue1KubeMock) get(plural, name string) M {
	km.mu.Lock()
	defer km.mu.Unlock()
	return runtime.DeepCopyJSON(km.objects[plural][name])
}
func (km *issue1KubeMock) reset() {
	km.mu.Lock()
	km.objects = map[string]map[string]M{}
	km.puts = nil
	km.mu.Unlock()
}

func makePod(ns, name, podUID, rsName, rsUID, nodeName string, podLabels M, ready bool) M {
	status := "False"
	if ready {
		status = "True"
	}
	spec := M{"containers": []any{M{"name": "gateway", "image": "registry.example.org/edge/rgnix@sha256:1111111111111111111111111111111111111111111111111111111111111111"}}}
	if nodeName != "" {
		spec["nodeName"] = nodeName
	}
	pod := M{
		"apiVersion": "v1", "kind": "Pod",
		"metadata": M{
			"name": name, "namespace": ns, "uid": podUID, "labels": podLabels,
			"ownerReferences": []any{M{"apiVersion": "apps/v1", "kind": "ReplicaSet", "name": rsName, "uid": rsUID, "controller": true}},
		},
		"spec": spec,
		"status": M{
			"phase":      "Running",
			"conditions": []any{M{"type": "Ready", "status": status}},
		},
	}
	if ready {
		setReadyContainerStatuses(pod)
	}
	return pod
}

func setReadyContainerStatuses(pod M) {
	var statuses []any
	for _, raw := range pod["spec"].(M)["containers"].([]any) {
		ct := raw.(M)
		statuses = append(statuses, M{"name": ct["name"], "image": ct["image"], "imageID": "sha256:runtime", "ready": true, "state": M{"running": M{}}})
	}
	pod["status"].(M)["containerStatuses"] = statuses
}

func makeRS(ns, name, rsUID, depName, depUID string) M {
	return M{
		"apiVersion": "apps/v1", "kind": "ReplicaSet",
		"metadata": M{
			"name": name, "namespace": ns, "uid": rsUID,
			"ownerReferences": []any{M{"apiVersion": "apps/v1", "kind": "Deployment", "name": depName, "uid": depUID, "controller": true}},
		},
	}
}

func assertCode(t *testing.T, err error, code string) {
	t.Helper()
	var f *v.Error
	if !errors.As(err, &f) || f.Code != code {
		t.Fatalf("got err=%v, want code=%s", err, code)
	}
}

// TestProperty_INV_SVC_PRESERVE_INPLACE verifies INV-SVC-PRESERVE-INPLACE:
// Updating an existing ClusterIP or LoadBalancer Service whose spec.ports match the declaration
// mutates ONLY spec.selector and metadata.annotations["agentcd.io/operation"]; UID, clusterIP,
// clusterIPs, spec.ports (nodePort, appProtocol, named targetPort), healthCheckNodePort,
// loadBalancerClass, externalTrafficPolicy, allocateLoadBalancerNodePorts, provider annotations,
// finalizers, and status.loadBalancer remain byte-for-byte invariant across cutover AND rollback.
func TestProperty_INV_SVC_PRESERVE_INPLACE(t *testing.T) {
	rng := rand.New(rand.NewPCG(2001, 2026))
	km := newIssue1KubeMock(t)
	db := newSecPropStore()
	k := &Kubernetes{Client: km.client, DB: db}
	target := v.Target{Namespace: "edge", App: "rgnix"}

	for trial := range 60 {
		km.reset()
		isLB := trial%2 == 0
		isLocal := isLB && trial%4 == 0
		ipMode := isLB && rng.IntN(2) == 0 // IP mode (allocateLoadBalancerNodePorts: false) vs Instance mode

		nPorts := 2 + rng.IntN(4)
		wantPorts := make([]v.PortSpec, nPorts)
		livePorts := make([]any, nPorts)
		for i := range nPorts {
			pname := fmt.Sprintf("p%d-web", i+1)
			useNamed := rng.IntN(2) == 0
			tpName := ""
			var liveTP any = int64(8080 + i*10)
			if useNamed {
				tpName = pname
				liveTP = pname
			}
			wantPorts[i] = v.PortSpec{Name: pname, Port: 80 + i*10, ContainerPort: 8080 + i*10, TargetPortName: tpName}
			pe := M{
				"name":        pname,
				"protocol":    "TCP",
				"port":        int64(80 + i*10),
				"targetPort":  liveTP,
				"appProtocol": c.Pick(i%2 == 0, "http", "https"),
			}
			if isLB && !ipMode {
				pe["nodePort"] = int64(30080 + i*10)
			}
			livePorts[i] = pe
		}

		origSel := M{"app": "rgnix", "exposure": fmt.Sprintf("tier-%d", trial)}
		svcName := fmt.Sprintf("rgnix-svc-%d", trial)
		svcUID := fmt.Sprintf("svc-uid-%d", trial)
		depUID := fmt.Sprintf("dep-uid-%d", trial)
		rsUID := fmt.Sprintf("rs-uid-%d", trial)

		svcSpec := M{
			"type":       c.Pick(isLB, "LoadBalancer", "ClusterIP"),
			"clusterIP":  fmt.Sprintf("10.96.0.%d", 10+trial%200),
			"clusterIPs": []any{fmt.Sprintf("10.96.0.%d", 10+trial%200)},
			"selector":   origSel,
			"ports":      livePorts,
		}
		if isLB {
			svcSpec["loadBalancerClass"] = "service.k8s.aws/nlb"
			if isLocal {
				svcSpec["externalTrafficPolicy"] = "Local"
				if !ipMode {
					svcSpec["healthCheckNodePort"] = int64(31234)
				}
			} else {
				svcSpec["externalTrafficPolicy"] = "Cluster"
			}
			if ipMode {
				svcSpec["allocateLoadBalancerNodePorts"] = false
			}
		}
		provAnns := M{
			"service.beta.kubernetes.io/aws-load-balancer-type":            "external",
			"service.beta.kubernetes.io/aws-load-balancer-nlb-target-type": c.Pick(ipMode, "ip", "instance"),
			"external-dns.alpha.kubernetes.io/hostname":                    "edge.example.org",
		}
		finalizers := []any{"service.kubernetes.io/load-balancer-cleanup"}
		lbStatus := M{"loadBalancer": M{"ingress": []any{M{"hostname": "nlb-1234.elb.us-east-1.amazonaws.com"}}}}

		km.put("services", svcName, M{
			"apiVersion": "v1", "kind": "Service",
			"metadata": M{
				"name": svcName, "namespace": target.Namespace, "uid": svcUID, "resourceVersion": "1",
				"annotations": provAnns, "finalizers": finalizers,
			},
			"spec":   svcSpec,
			"status": lbStatus,
		})
		db.seedBinding(target, res("Service", svcName), v.BindingState{
			UID:      svcUID,
			Original: &v.OriginalBackend{DeploymentUID: depUID, SelectorDigest: v.Digest(origSel)},
		})

		// Seed old blue pods (matching origSel) and new green pods on overlapping nodes.
		km.put("replicasets", "rs-blue", makeRS(target.Namespace, "rs-blue", rsUID, "rgnix", depUID))
		km.put("pods", "p-blue-1", makePod(target.Namespace, "p-blue-1", "pb1", "rs-blue", rsUID, "node-a", origSel, true))
		km.put("pods", "p-blue-2", makePod(target.Namespace, "p-blue-2", "pb2", "rs-blue", rsUID, "node-b", origSel, true))
		greenSel := M{appLabel: target.App, trackLabel: "green"}
		km.put("replicasets", "rs-green", makeRS(target.Namespace, "rs-green", "rsg", "rgnix-green", "dep-green"))
		km.put("pods", "p-green-1", makePod(target.Namespace, "p-green-1", "pg1", "rs-green", "rsg", "node-a", greenSel, true))
		km.put("pods", "p-green-2", makePod(target.Namespace, "p-green-2", "pg2", "rs-green", "rsg", "node-b", greenSel, true))

		beforeObj := km.get("services", svcName)

		// 1. Forward cutover: Prepare + Execute
		fwd := &Task{
			Target:  target,
			Action:  v.Action{Type: "service", Name: svcName, Track: "green", Ports: wantPorts, MinReady: 2, DrainSeconds: 10},
			Protect: &v.Availability{Service: svcName, MinReady: 2},
			Op:      v.Operation{ID: fmt.Sprintf("op-fwd-%d", trial), State: v.Started},
		}
		if err := k.Prepare(t.Context(), fwd); err != nil {
			t.Fatalf("trial=%d Prepare failed: %v", trial, err)
		}
		// ch.After MUST contain ONLY "selector" (never ports/port/targetPort).
		if len(fwd.Op.Change.After) != 1 || fwd.Op.Change.After["selector"] == nil {
			t.Fatalf("trial=%d non-selector-only patch: %#v", trial, fwd.Op.Change.After)
		}
		k.Execute(t.Context(), fwd, false)
		if fwd.Op.State != v.Succeeded {
			t.Fatalf("trial=%d forward Execute failed: %+v", trial, fwd.Op)
		}

		verifyPreserved := func(phase string, got M, wantSel M) {
			t.Helper()
			if at[string](at[M](got, "metadata"), "uid") != svcUID {
				t.Fatalf("trial=%d %s: UID changed", trial, phase)
			}
			gotSpec, origSpecMap := at[M](got, "spec"), at[M](beforeObj, "spec")
			for _, field := range []string{"type", "clusterIP", "clusterIPs", "ports", "loadBalancerClass", "externalTrafficPolicy", "healthCheckNodePort", "allocateLoadBalancerNodePorts"} {
				if !v.JSONEqual(gotSpec[field], origSpecMap[field]) {
					t.Fatalf("trial=%d %s: spec.%s mutated:\n got=%#v\nwant=%#v", trial, phase, field, gotSpec[field], origSpecMap[field])
				}
			}
			if !v.JSONEqual(gotSpec["selector"], wantSel) {
				t.Fatalf("trial=%d %s: selector=%#v want=%#v", trial, phase, gotSpec["selector"], wantSel)
			}
			if !v.JSONEqual(at[M](got, "metadata")["finalizers"], finalizers) {
				t.Fatalf("trial=%d %s: finalizers mutated", trial, phase)
			}
			gotAnns := at[M](at[M](got, "metadata"), "annotations")
			for ak, av := range provAnns {
				if gotAnns[ak] != av {
					t.Fatalf("trial=%d %s: annotation %s=%v want %v", trial, phase, ak, gotAnns[ak], av)
				}
			}
			if !v.JSONEqual(got["status"], lbStatus) {
				t.Fatalf("trial=%d %s: status mutated", trial, phase)
			}
		}
		verifyPreserved("forward", km.get("services", svcName), greenSel)

		// 2. Rollback: Prepare + Execute
		rb := &Task{
			Target:  target,
			Action:  v.Action{Type: "rollback"},
			Undo:    fwd.Op.Change,
			Protect: &v.Availability{Service: svcName, MinReady: 2},
			Op:      v.Operation{ID: fmt.Sprintf("op-rb-%d", trial), State: v.Started},
		}
		if err := k.Prepare(t.Context(), rb); err != nil {
			t.Fatalf("trial=%d rollback Prepare failed: %v", trial, err)
		}
		k.Execute(t.Context(), rb, false)
		if rb.Op.State != v.Succeeded {
			t.Fatalf("trial=%d rollback Execute failed: %+v", trial, rb.Op)
		}
		verifyPreserved("rollback", km.get("services", svcName), origSel)
	}

	// Verify mismatched LoadBalancer ports fail with 409 RESOURCE_DRIFT (never mutates ports).
	km.reset()
	km.put("services", "lb-drift", M{
		"apiVersion": "v1", "kind": "Service",
		"metadata": M{"name": "lb-drift", "namespace": target.Namespace, "uid": "lb-1", "resourceVersion": "1"},
		"spec": M{
			"type": "LoadBalancer", "selector": M{"app": "rgnix"},
			"ports": []any{M{"name": "http", "protocol": "TCP", "port": int64(80), "targetPort": int64(9999), "nodePort": int64(30080)}},
		},
	})
	err := k.Prepare(t.Context(), &Task{
		Target: target,
		Action: v.Action{Type: "service", Name: "lb-drift", Track: "green", Ports: []v.PortSpec{{Name: "http", Port: 80, ContainerPort: 8080}}},
		Op:     v.Operation{ID: "op-drift"},
	})
	assertCode(t, err, "RESOURCE_DRIFT")

	// Reject unsupported Service types (ExternalName, headless, publishNotReadyAddresses, selector-less LB).
	for name, spec := range map[string]M{
		"ExternalName":     {"type": "ExternalName", "externalName": "a.example.com"},
		"Headless":         {"type": "ClusterIP", "clusterIP": "None", "selector": M{"app": "rgnix"}},
		"PublishNotReady":  {"type": "LoadBalancer", "publishNotReadyAddresses": true, "selector": M{"app": "rgnix"}},
		"SelectorlessLB":   {"type": "LoadBalancer"},
		"NodePortRejected": {"type": "NodePort", "selector": M{"app": "rgnix"}},
	} {
		o := &obj{Object: M{"spec": spec}}
		if isSupportedService(o, true) {
			t.Fatalf("isSupportedService accepted %s", name)
		}
	}
	// initial() MUST ALWAYS create ClusterIP (never LoadBalancer).
	created := initial(target, v.Action{Type: "service", Name: "rgnix-preview", Track: "green", Ports: []v.PortSpec{{Name: "http", Port: 80, ContainerPort: 8080}}})
	if textAt(created, "spec", "type") != "ClusterIP" {
		t.Fatalf("initial() created type=%q, want ClusterIP", textAt(created, "spec", "type"))
	}
}

func TestSinglePortReleaseChecksNamedTargetsAcrossServices(t *testing.T) {
	km := newIssue1KubeMock(t)
	db := newSecPropStore()
	k := &Kubernetes{Client: km.client, DB: db}
	target := v.Target{Namespace: "shop", App: "shipping"}
	db.seedBinding(target, res("Deployment", "green"), v.BindingState{UID: "dep-green"})
	containers := []any{
		M{"name": "sidecar", "ports": []any{M{"name": "metrics", "protocol": "TCP", "containerPort": int64(8080)}}},
		M{"name": "app", "image": "shipping:v1", "ports": []any{M{"name": "web", "protocol": "TCP", "containerPort": int64(8080)}}},
	}
	km.put("deployments", "green", M{"apiVersion": "apps/v1", "kind": "Deployment",
		"metadata": M{"name": "green", "uid": "dep-green"}, "spec": M{"template": M{"spec": M{"containers": containers}}}})
	km.put("replicasets", "rs", makeRS("shop", "rs", "rs-id", "green", "dep-green"))
	pod := makePod("shop", "green", "pod", "rs", "rs-id", "node", M{appLabel: "shipping", trackLabel: "green"}, true)
	pod["spec"].(M)["containers"] = containers
	setReadyContainerStatuses(pod)
	km.put("pods", "green", pod)
	frontend := func(name, kind string, targetPort any) {
		km.put("services", name, M{"apiVersion": "v1", "kind": "Service",
			"metadata": M{"name": name, "namespace": "shop", "uid": name, "resourceVersion": "1"},
			"spec": M{"type": kind, "selector": M{"app": "original"},
				"ports": []any{M{"protocol": "TCP", "port": int64(80), "targetPort": targetPort}}}})
	}
	frontend("internal", "ClusterIP", int64(8080))
	frontend("public", "LoadBalancer", "web")
	prepare := func(name string) error {
		act := v.Action{Type: "service", Name: name, Track: "green", Port: 80, TargetPort: 8080}
		task := &Task{
			Target: target, Action: act, ApplicationContainer: "app",
			Release:    &v.ReleaseRecord{Candidate: v.VersionRef{Image: "shipping:v1", Slot: v.Slot{Deployment: "green", Track: "green"}}},
			Protect:    &v.Availability{Services: []string{"internal", "public"}, MinReady: 1},
			DrainPorts: map[string][]v.PortSpec{"internal": act.EffectivePorts(), "public": act.EffectivePorts()},
		}
		return k.Prepare(t.Context(), task)
	}
	for _, name := range []string{"internal", "public"} {
		if err := prepare(name); err != nil {
			t.Fatalf("valid named target blocked %s: %v", name, err)
		}
	}
	frontend("public", "LoadBalancer", "metrics")
	assertCode(t, prepare("internal"), "RESOURCE_DRIFT")
	assertCode(t, prepare("public"), "RESOURCE_DRIFT")
}

// TestServiceStatusOnlyConflictRetry verifies safe 409 retry on Service when CCM updates
// status.loadBalancer (only resourceVersion bumps) while rejecting any spec/annotation/UID conflict.
func TestServiceStatusOnlyConflictRetry(t *testing.T) {
	for _, tc := range []struct {
		name, state string
		writes      int32
	}{
		{"ccm-status-only", v.Succeeded, 2},
		{"ports-changed", v.Failed, 1},
		{"annotation-changed", v.Failed, 1},
		{"marker-changed", v.Failed, 1},
		{"uid-replaced", v.Failed, 1},
		{"deleting", v.Failed, 1},
		{"persistent-409", v.Failed, 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var writes atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				if r.Method == http.MethodGet {
					n := writes.Load()
					meta := M{
						"name": "rgnix-public", "uid": "original",
						"resourceVersion": fmt.Sprint(n + 1),
						"annotations":     M{"service.beta.kubernetes.io/aws-load-balancer-type": "external"},
					}
					spec := M{
						"type":     "LoadBalancer",
						"selector": M{"app": "rgnix"},
						"ports":    []any{M{"name": "http", "protocol": "TCP", "port": int64(80), "targetPort": "http", "nodePort": int64(30080)}},
					}
					if n > 0 {
						switch tc.name {
						case "ports-changed":
							spec["ports"] = []any{M{"name": "http", "protocol": "TCP", "port": int64(80), "targetPort": int64(9090), "nodePort": int64(30080)}}
						case "annotation-changed":
							meta["annotations"].(M)["extra"] = "changed"
						case "marker-changed":
							meta["annotations"].(M)[opAnnotation] = "other-op"
						case "uid-replaced":
							meta["uid"] = "svc-lb-2"
						case "deleting":
							meta["deletionTimestamp"] = "2026-12-28T00:00:00Z"
						}
					}
					_ = json.NewEncoder(w).Encode(M{
						"apiVersion": "v1", "kind": "Service", "metadata": meta, "spec": spec,
						"status": M{"loadBalancer": M{"ingress": []any{M{"ip": fmt.Sprintf("203.0.113.%d", n+1)}}}},
					})
					return
				}
				var sent obj
				n := writes.Add(1)
				if r.Method != http.MethodPut || json.NewDecoder(r.Body).Decode(&sent) != nil || sent.GetResourceVersion() != fmt.Sprint(n) || token(&sent) != "op-lb-1" {
					t.Errorf("unexpected Service PUT %d: %s rv=%s", n, r.Method, sent.GetResourceVersion())
				}
				if n == 1 || tc.name == "persistent-409" {
					w.WriteHeader(http.StatusConflict)
					_, _ = fmt.Fprint(w, `{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"Conflict","code":409}`)
					return
				}
				_ = json.NewEncoder(w).Encode(&sent)
			}))
			defer srv.Close()
			cl, err := dynamic.NewForConfig(&rest.Config{Host: srv.URL, QPS: -1})
			if err != nil {
				t.Fatal(err)
			}
			k := Kubernetes{Client: cl, DB: deploymentBinding{}}
			task := Task{
				Target: v.Target{Namespace: "edge", App: "rgnix"},
				Action: v.Action{Type: "service", Name: "rgnix-public", Track: "green", Ports: []v.PortSpec{{Name: "http", Port: 80, ContainerPort: 8080, TargetPortName: "http"}}},
				Op: v.Operation{ID: "op-lb-1", Change: &v.Change{
					Resource: res("Service", "rgnix-public"), UID: "original", Marker: "op-lb-1",
					Before: v.Patch{"selector": M{"app": "rgnix"}},
					After:  v.Patch{"selector": M{appLabel: "rgnix", trackLabel: "green"}},
				}},
			}
			k.Execute(t.Context(), &task, false)
			if task.Op.State != tc.state || writes.Load() != tc.writes || (tc.state == v.Failed && task.Op.Code != "RESOURCE_CONFLICT") {
				t.Fatalf("case=%s: writes=%d state=%s code=%s", tc.name, writes.Load(), task.Op.State, task.Op.Code)
			}
		})
	}
}

// TestProperty_INV_EP_MULTIPORT_LOCAL verifies INV-EP-MULTIPORT-LOCAL:
// Per-port TCP EndpointSlice verification (multi-slice & combined-slice, terminating/serving flags,
// foreign ports/slices, stale backends) AND externalTrafficPolicy: Local node matching, cross-port
// node intersection, and all 3 localTrafficMode policies (requireOverlap, preserveNodes, anyNode).
func TestProperty_INV_EP_MULTIPORT_LOCAL(t *testing.T) {
	km := newIssue1KubeMock(t)
	db := newSecPropStore()
	k := &Kubernetes{Client: km.client, DB: db}
	target := v.Target{Namespace: "edge", App: "rgnix"}
	ports := []v.PortSpec{
		{Name: "http", Port: 80, ContainerPort: 8080, TargetPortName: "http"},
		{Name: "https", Port: 443, ContainerPort: 8443, TargetPortName: "https"},
	}

	makeSvc := func(local bool) *obj {
		spec := M{
			"type":     "LoadBalancer",
			"selector": M{appLabel: "rgnix", trackLabel: "green"},
			"ports": []any{
				M{"name": "http", "protocol": "TCP", "port": int64(80), "targetPort": "http"},
				M{"name": "https", "protocol": "TCP", "port": int64(443), "targetPort": "https"},
			},
		}
		if local {
			spec["externalTrafficPolicy"] = "Local"
			spec["healthCheckNodePort"] = int64(31234)
		}
		return &obj{Object: M{
			"apiVersion": "v1", "kind": "Service",
			"metadata": M{"name": "rgnix-public", "namespace": target.Namespace, "uid": "svc-uid"},
			"spec":     spec,
		}}
	}
	epSlice := func(name, ownerUID string, epPorts []any, eps []any) M {
		meta := M{
			"name": name, "namespace": target.Namespace, "uid": "es-" + name,
			"labels": M{"kubernetes.io/service-name": "rgnix-public"},
		}
		if ownerUID != "" {
			meta["ownerReferences"] = []any{M{"apiVersion": "v1", "kind": "Service", "name": "rgnix-public", "uid": ownerUID, "controller": true}}
		}
		return M{"apiVersion": "discovery.k8s.io/v1", "kind": "EndpointSlice", "metadata": meta, "ports": epPorts, "endpoints": eps}
	}
	ep := func(podUID, nodeName string, cond M) M {
		m := M{"addresses": []any{"10.0.0.1"}, "conditions": cond, "targetRef": M{"kind": "Pod", "uid": podUID}}
		if nodeName != "" {
			m["nodeName"] = nodeName
		}
		return m
	}
	bothPorts := []any{
		M{"name": "http", "port": int64(8080), "protocol": "TCP"},
		M{"name": "https", "port": int64(8443), "protocol": "TCP"},
	}
	pods := map[string]string{"p1": "node-a", "p2": "node-b"}

	// 1. Happy path: combined EndpointSlice on Local LB with overlapping oldNodes.
	km.reset()
	km.put("endpointslices", "es-all", epSlice("es-all", "svc-uid", bothPorts, []any{
		ep("p1", "node-a", M{"ready": true, "terminating": false, "serving": true}),
		ep("p2", "node-b", M{"ready": true, "terminating": false, "serving": true}),
	}))
	if err := c.Try(func() {
		k.verifyEndpoints(t.Context(), target, makeSvc(true), 2, pods, ports, &localExpectation{mode: "requireOverlap", oldNodes: map[string]bool{"node-a": true, "node-b": true}})
	}); err != nil {
		t.Fatalf("happy path failed: %v", err)
	}

	// 2. Missing 1 port (only http present, https missing) -> INSUFFICIENT_BACKENDS.
	km.reset()
	km.put("endpointslices", "es-http", epSlice("es-http", "svc-uid", []any{M{"name": "http", "port": int64(8080), "protocol": "TCP"}}, []any{
		ep("p1", "node-a", M{"ready": true}), ep("p2", "node-b", M{"ready": true}),
	}))
	assertCode(t, c.Try(func() { k.verifyEndpoints(t.Context(), target, makeSvc(true), 2, pods, ports, nil) }), "INSUFFICIENT_BACKENDS")

	// 3. Foreign extra port (9090) -> FOREIGN_BACKEND.
	km.reset()
	km.put("endpointslices", "es-foreign", epSlice("es-foreign", "svc-uid", append(slices.Clone(bothPorts), M{"name": "metrics", "port": int64(9090), "protocol": "TCP"}), []any{
		ep("p1", "node-a", M{"ready": true}), ep("p2", "node-b", M{"ready": true}),
	}))
	assertCode(t, c.Try(func() { k.verifyEndpoints(t.Context(), target, makeSvc(true), 2, pods, ports, nil) }), "FOREIGN_BACKEND")

	// 4. Unowned EndpointSlice -> FOREIGN_BACKEND.
	km.reset()
	km.put("endpointslices", "es-unowned", epSlice("es-unowned", "", bothPorts, []any{
		ep("p1", "node-a", M{"ready": true}),
	}))
	assertCode(t, c.Try(func() { k.verifyEndpoints(t.Context(), target, makeSvc(true), 1, pods, ports, nil) }), "FOREIGN_BACKEND")

	// 5. Terminating pod (ready: true, terminating: true) must NOT count -> INSUFFICIENT_BACKENDS.
	km.reset()
	km.put("endpointslices", "es-term", epSlice("es-term", "svc-uid", bothPorts, []any{
		ep("p1", "node-a", M{"ready": true, "terminating": true}),
		ep("p2", "node-b", M{"ready": true, "terminating": false}),
	}))
	assertCode(t, c.Try(func() { k.verifyEndpoints(t.Context(), target, makeSvc(true), 2, pods, ports, nil) }), "INSUFFICIENT_BACKENDS")

	// 6. Stale backend Pod UID not in selected pods -> BACKENDS_CONVERGING.
	km.reset()
	km.put("endpointslices", "es-stale", epSlice("es-stale", "svc-uid", bothPorts, []any{
		ep("p1", "node-a", M{"ready": true}),
		ep("p-old-stale", "node-b", M{"ready": true}),
	}))
	assertCode(t, c.Try(func() { k.verifyEndpoints(t.Context(), target, makeSvc(true), 2, pods, ports, nil) }), "BACKENDS_CONVERGING")

	// 7. Local: missing or mismatched endpoint.nodeName -> BACKENDS_CONVERGING.
	for label, badNode := range map[string]string{"missing": "", "mismatched": "node-z"} {
		km.reset()
		km.put("endpointslices", "es-node", epSlice("es-node", "svc-uid", bothPorts, []any{
			ep("p1", badNode, M{"ready": true}),
			ep("p2", "node-b", M{"ready": true}),
		}))
		err := c.Try(func() { k.verifyEndpoints(t.Context(), target, makeSvc(true), 2, pods, ports, nil) })
		assertCode(t, err, "BACKENDS_CONVERGING")
		_ = label
	}

	// 8. Local cross-port node intersection: http only on node-a, https only on node-b -> INSUFFICIENT_LOCAL_BACKENDS.
	km.reset()
	podsDisjoint := map[string]string{"pa1": "node-a", "pa2": "node-a", "pb1": "node-b", "pb2": "node-b"}
	km.put("endpointslices", "es-http", epSlice("es-http", "svc-uid", []any{M{"name": "http", "port": int64(8080), "protocol": "TCP"}}, []any{
		ep("pa1", "node-a", M{"ready": true}), ep("pa2", "node-a", M{"ready": true}),
	}))
	km.put("endpointslices", "es-https", epSlice("es-https", "svc-uid", []any{M{"name": "https", "port": int64(8443), "protocol": "TCP"}}, []any{
		ep("pb1", "node-b", M{"ready": true}), ep("pb2", "node-b", M{"ready": true}),
	}))
	assertCode(t, c.Try(func() { k.verifyEndpoints(t.Context(), target, makeSvc(true), 2, podsDisjoint, ports, nil) }), "INSUFFICIENT_LOCAL_BACKENDS")

	// 9. Local traffic coverage modes matrix: requireOverlap vs preserveNodes vs anyNode.
	km.reset()
	km.put("endpointslices", "es-modes", epSlice("es-modes", "svc-uid", bothPorts, []any{
		ep("p1", "node-b", M{"ready": true}),
		ep("p2", "node-c", M{"ready": true}),
	}))
	podsBC := map[string]string{"p1": "node-b", "p2": "node-c"}
	oldAB := map[string]bool{"node-a": true, "node-b": true}
	oldDE := map[string]bool{"node-d": true, "node-e": true}

	// requireOverlap: {b,c} vs {a,b} -> PASS; {b,c} vs {d,e} (disjoint) -> LOCAL_NODE_COVERAGE.
	if err := c.Try(func() {
		k.verifyEndpoints(t.Context(), target, makeSvc(true), 2, podsBC, ports, &localExpectation{mode: "requireOverlap", oldNodes: oldAB})
	}); err != nil {
		t.Fatalf("requireOverlap with overlap failed: %v", err)
	}
	assertCode(t, c.Try(func() {
		k.verifyEndpoints(t.Context(), target, makeSvc(true), 2, podsBC, ports, &localExpectation{mode: "requireOverlap", oldNodes: oldDE})
	}), "LOCAL_NODE_COVERAGE")

	// preserveNodes: {b,c} vs {a,b} misses node-a -> LOCAL_NODE_COVERAGE; {a,b,c} vs {a,b} -> PASS.
	assertCode(t, c.Try(func() {
		k.verifyEndpoints(t.Context(), target, makeSvc(true), 2, podsBC, ports, &localExpectation{mode: "preserveNodes", oldNodes: oldAB})
	}), "LOCAL_NODE_COVERAGE")
	km.reset()
	podsABC := map[string]string{"p1": "node-a", "p2": "node-b", "p3": "node-c"}
	km.put("endpointslices", "es-abc", epSlice("es-abc", "svc-uid", bothPorts, []any{
		ep("p1", "node-a", M{"ready": true}), ep("p2", "node-b", M{"ready": true}), ep("p3", "node-c", M{"ready": true}),
	}))
	if err := c.Try(func() {
		k.verifyEndpoints(t.Context(), target, makeSvc(true), 2, podsABC, ports, &localExpectation{mode: "preserveNodes", oldNodes: oldAB})
	}); err != nil {
		t.Fatalf("preserveNodes superset failed: %v", err)
	}

	// anyNode: {b,c} vs {d,e} -> PASS; spread collapse {a} (2 pods on 1 node) vs {a,b} -> LOCAL_NODE_COVERAGE!
	km.reset()
	km.put("endpointslices", "es-bc", epSlice("es-bc", "svc-uid", bothPorts, []any{
		ep("p1", "node-b", M{"ready": true}), ep("p2", "node-c", M{"ready": true}),
	}))
	if err := c.Try(func() {
		k.verifyEndpoints(t.Context(), target, makeSvc(true), 2, podsBC, ports, &localExpectation{mode: "anyNode", oldNodes: oldDE})
	}); err != nil {
		t.Fatalf("anyNode disjoint failed: %v", err)
	}
	km.reset()
	podsSingleNode := map[string]string{"p1": "node-a", "p2": "node-a"}
	km.put("endpointslices", "es-collapse", epSlice("es-collapse", "svc-uid", bothPorts, []any{
		ep("p1", "node-a", M{"ready": true}), ep("p2", "node-a", M{"ready": true}),
	}))
	for _, mode := range []string{"requireOverlap", "anyNode", "preserveNodes"} {
		assertCode(t, c.Try(func() {
			k.verifyEndpoints(t.Context(), target, makeSvc(true), 2, podsSingleNode, ports, &localExpectation{mode: mode, oldNodes: oldAB})
		}), "LOCAL_NODE_COVERAGE")
	}
	// Single-node cluster (oldNodes = {node-a}, 2 pods on node-a) MUST pass!
	if err := c.Try(func() {
		k.verifyEndpoints(t.Context(), target, makeSvc(true), 2, podsSingleNode, ports, &localExpectation{mode: "requireOverlap", oldNodes: map[string]bool{"node-a": true}})
	}); err != nil {
		t.Fatalf("single-node cluster failed: %v", err)
	}
}

// TestProperty_INV_ADOPT_CLONE_NO_OVERLAP verifies INV-ADOPT-CLONE-NO-OVERLAP:
// Across 2..8 adopted Services with distinct selectors, extra container ports (metrics: 9090),
// and sidecar containers (observer), InspectAdoption + newObject + cloneSlot strips selector labels
// of the Deployment AND ALL adopted Services, matches ZERO adopted Services, preserves sidecars &
// extra container ports verbatim, and records per-Service selector digests in Adoption.ServiceSelectors.
func TestProperty_INV_ADOPT_CLONE_NO_OVERLAP(t *testing.T) {
	km := newIssue1KubeMock(t)
	db := newSecPropStore()
	k := &Kubernetes{Client: km.client, DB: db}
	target := v.Target{Namespace: "edge", App: "rgnix"}
	imgV1 := "registry.example.org/edge/rgnix@sha256:1111111111111111111111111111111111111111111111111111111111111111"
	ports := []v.PortSpec{
		{Name: "http", Port: 80, ContainerPort: 8080, TargetPortName: "http"},
		{Name: "https", Port: 443, ContainerPort: 8443, TargetPortName: "https"},
	}

	for sCount := 2; sCount <= 6; sCount++ {
		km.reset()
		depLabels := M{"app.kubernetes.io/name": "rgnix", "preserved-topology": "edge-gw"}
		depMatch := M{"app.kubernetes.io/name": "rgnix"}
		svcsSpec := make([]v.ServiceSpec, sCount)
		svcSelectors := make([]M, sCount)

		for i := range sCount {
			name := fmt.Sprintf("rgnix-svc-%d", i+1)
			svcsSpec[i] = v.ServiceSpec{Name: name}
			sk := fmt.Sprintf("svc-key-%d", i+1)
			sv := fmt.Sprintf("svc-val-%d", i+1)
			depLabels[sk] = sv
			sel := M{sk: sv}
			svcSelectors[i] = sel

			svcType := "ClusterIP"
			spec := M{
				"type":     svcType,
				"selector": sel,
				"ports": []any{
					M{"name": "http", "protocol": "TCP", "port": int64(80), "targetPort": "http"},
					M{"name": "https", "protocol": "TCP", "port": int64(443), "targetPort": "https"},
				},
			}
			if i == sCount-1 {
				spec["type"] = "LoadBalancer"
				spec["externalTrafficPolicy"] = "Local"
				spec["healthCheckNodePort"] = int64(31234)
			}
			svcUID := fmt.Sprintf("uid-svc-%d", i+1)
			km.put("services", name, M{
				"apiVersion": "v1", "kind": "Service",
				"metadata": M{"name": name, "namespace": target.Namespace, "uid": svcUID, "resourceVersion": "1"},
				"spec":     spec,
			})
			km.put("endpointslices", "es-"+name, M{
				"apiVersion": "discovery.k8s.io/v1", "kind": "EndpointSlice",
				"metadata": M{
					"name": "es-" + name, "namespace": target.Namespace, "uid": "es-uid-" + name,
					"labels":          M{"kubernetes.io/service-name": name},
					"ownerReferences": []any{M{"apiVersion": "v1", "kind": "Service", "name": name, "uid": svcUID, "controller": true}},
				},
				"ports": []any{
					M{"name": "http", "port": int64(8080), "protocol": "TCP"},
					M{"name": "https", "port": int64(8443), "protocol": "TCP"},
				},
				"endpoints": []any{
					M{"addresses": []any{"10.0.1.1"}, "nodeName": "node-a", "conditions": M{"ready": true}, "targetRef": M{"kind": "Pod", "uid": "p1"}},
					M{"addresses": []any{"10.0.1.2"}, "nodeName": "node-b", "conditions": M{"ready": true}, "targetRef": M{"kind": "Pod", "uid": "p2"}},
				},
			})
		}

		km.put("deployments", "rgnix", M{
			"apiVersion": "apps/v1", "kind": "Deployment",
			"metadata": M{"name": "rgnix", "namespace": target.Namespace, "uid": "dep-uid-1", "generation": int64(1)},
			"spec": M{
				"replicas": int64(2),
				"selector": M{"matchLabels": depMatch},
				"template": M{
					"metadata": M{"labels": depLabels},
					"spec": M{
						"containers": []any{
							M{
								"name": "gateway", "image": imgV1,
								"ports": []any{
									M{"name": "http", "containerPort": int64(8080), "protocol": "TCP"},
									M{"name": "https", "containerPort": int64(8443), "protocol": "TCP"},
									M{"name": "metrics", "containerPort": int64(9090), "protocol": "TCP"},
								},
							},
							M{"name": "observer", "image": "registry.example.org/edge/observer@sha256:9999999999999999999999999999999999999999999999999999999999999999"},
						},
					},
				},
			},
			"status": M{"observedGeneration": int64(1), "replicas": int64(2), "updatedReplicas": int64(2), "availableReplicas": int64(2)},
		})
		km.put("replicasets", "rgnix-rs", makeRS(target.Namespace, "rgnix-rs", "rs-uid-1", "rgnix", "dep-uid-1"))
		km.put("pods", "p1", makePod(target.Namespace, "p1", "p1", "rgnix-rs", "rs-uid-1", "node-a", depLabels, true))
		km.put("pods", "p2", makePod(target.Namespace, "p2", "p2", "rgnix-rs", "rs-uid-1", "node-b", depLabels, true))

		app := v.Application{
			Target: target, Strategy: "blueGreen",
			Slots:          []v.Slot{{Deployment: "rgnix", Track: "blue"}, {Deployment: "rgnix-green", Track: "green"}},
			Services:       svcsSpec,
			PreviewService: "rgnix-preview",
			Container:      "gateway",
			Ports:          ports,
			MinReady:       2, DrainSeconds: 10,
			Versions: []v.Artifact{{Version: "v1", Image: imgV1, Replicas: 2}},
			Risk:     v.RiskPolicy{OnBreach: "rollback", MaxStepPercent: 100, MaxReplicas: 4, MaxScaleDelta: 2, MaxChangedResources: 10},
		}

		ref, err := k.InspectAdoption(t.Context(), app, "v1")
		if err != nil {
			t.Fatalf("S=%d InspectAdoption failed: %v", sCount, err)
		}
		if len(ref.Adopted.Resources) != 1+sCount {
			t.Fatalf("S=%d Adopted.Resources=%d want %d", sCount, len(ref.Adopted.Resources), 1+sCount)
		}
		for i, svcSpec := range svcsSpec {
			wantDig := v.Digest(svcSelectors[i])
			if got := ref.Adopted.SelectorDigestFor(svcSpec.Name); got != wantDig {
				t.Fatalf("S=%d svc=%s selectorDigest=%s want %s", sCount, svcSpec.Name, got, wantDig)
			}
			db.seedBinding(target, res("Service", svcSpec.Name), v.BindingState{
				UID:      fmt.Sprintf("uid-svc-%d", i+1),
				Original: &v.OriginalBackend{DeploymentUID: "dep-uid-1", SelectorDigest: wantDig},
			})
		}
		db.seedBinding(target, res("Deployment", "rgnix"), v.BindingState{UID: "dep-uid-1"})

		// Call newObject -> cloneSlot for candidate Deployment rgnix-green.
		rep := 2
		cloneTask := &Task{
			Target:  target,
			Release: &v.ReleaseRecord{Stable: &ref},
			Action:  v.Action{Type: "deploy", Name: "rgnix-green", Container: "gateway", Track: "green", Image: imgV1, Replicas: &rep, Ports: ports},
		}
		cloned := k.newObject(t.Context(), cloneTask)
		clonedLbls := mapAt(cloned, "spec", "template", "metadata", "labels")
		if clonedLbls["preserved-topology"] != "edge-gw" {
			t.Fatalf("S=%d non-selector label stripped: %#v", sCount, clonedLbls)
		}
		if matchesSelector(depMatch, clonedLbls) {
			t.Fatalf("S=%d cloned candidate overlaps Deployment selector!", sCount)
		}
		for i, sel := range svcSelectors {
			if matchesSelector(sel, clonedLbls) {
				t.Fatalf("S=%d cloned candidate overlaps Service #%d selector %#v!", sCount, i+1, sel)
			}
		}
		// Sidecar container observer and extra container port metrics:9090 MUST be preserved!
		ctrs := sliceAt(cloned, "spec", "template", "spec", "containers")
		if len(ctrs) != 2 || c.As[M](ctrs[1])["name"] != "observer" {
			t.Fatalf("S=%d observer sidecar lost in cloned candidate: %#v", sCount, ctrs)
		}
		gwPorts := at[[]any](c.As[M](ctrs[0]), "ports")
		if len(gwPorts) != 3 {
			t.Fatalf("S=%d extra metrics containerPort lost: %#v", sCount, gwPorts)
		}
		// Apply desired() onto cloned candidate and verify metrics:9090 is STILL preserved!
		patch := desired(cloned, target, cloneTask.Action, "op-1", true, "")
		apply(cloned, "gateway", patch)
		gwPortsAfter := at[[]any](container(cloned, "gateway", true), "ports")
		if len(gwPortsAfter) != 3 {
			t.Fatalf("S=%d desired/apply stripped extra containerPort: %#v", sCount, gwPortsAfter)
		}
	}
}

// TestMultiServicePreflightVerifyGatePreviewAndPostPromotion verifies:
// 1. Multi-Service preflight blocks Service #1 BEFORE touching cluster if Service #2 fails locality/port check.
// 2. Preview lists Impacts for BOTH Services and emits LOCAL_TRAFFIC_POLICY info finding.
// 3. VerifyGate validates ALL switched Services (rejects if Service #2 breaks).
// 4. Post-promotion (Adopted == nil) CheckStable, ObserveStable, and selector-only RepairStable work on BOTH ClusterIP & LoadBalancer Services.
func TestMultiServicePreflightVerifyGatePreviewAndPostPromotion(t *testing.T) {
	km := newIssue1KubeMock(t)
	db := newSecPropStore()
	k := &Kubernetes{Client: km.client, DB: db}
	target := v.Target{Namespace: "edge", App: "rgnix"}
	imgV2 := "registry.example.org/edge/rgnix@sha256:2222222222222222222222222222222222222222222222222222222222222222"
	ports := []v.PortSpec{
		{Name: "http", Port: 80, ContainerPort: 8080, TargetPortName: "http"},
		{Name: "https", Port: 443, ContainerPort: 8443, TargetPortName: "https"},
	}
	svcPorts := []any{
		M{"name": "http", "protocol": "TCP", "port": int64(80), "targetPort": "http", "nodePort": int64(30080)},
		M{"name": "https", "protocol": "TCP", "port": int64(443), "targetPort": "https", "nodePort": int64(30443)},
	}
	blueSel := M{appLabel: "rgnix", trackLabel: "blue"}
	greenSel := M{appLabel: "rgnix", trackLabel: "green"}

	seedPromoted := func(greenNodes [2]string) {
		km.reset()
		km.put("deployments", "rgnix-green", M{
			"apiVersion": "apps/v1", "kind": "Deployment",
			"metadata": M{"name": "rgnix-green", "namespace": target.Namespace, "uid": "dep-g", "generation": int64(2), "labels": M{appLabel: "rgnix"}},
			"spec": M{
				"replicas": int64(2),
				"selector": M{"matchLabels": M{appLabel: "rgnix", instanceLabel: "rgnix-green"}},
				"template": M{
					"metadata": M{"labels": M{appLabel: "rgnix", trackLabel: "green", instanceLabel: "rgnix-green"}},
					"spec": M{"containers": []any{
						M{"name": "gateway", "image": imgV2, "ports": []any{
							M{"name": "http", "containerPort": int64(8080), "protocol": "TCP"},
							M{"name": "https", "containerPort": int64(8443), "protocol": "TCP"},
							M{"name": "metrics", "containerPort": int64(9090), "protocol": "TCP"},
						}},
						M{"name": "observer", "image": "observer:v1"},
					}},
				},
			},
			"status": M{"observedGeneration": int64(2), "replicas": int64(2), "updatedReplicas": int64(2), "availableReplicas": int64(2)},
		})
		km.put("services", "rgnix-internal", M{
			"apiVersion": "v1", "kind": "Service",
			"metadata": M{"name": "rgnix-internal", "namespace": target.Namespace, "uid": "svc-int", "resourceVersion": "1", "labels": M{appLabel: "rgnix"}},
			"spec":     M{"type": "ClusterIP", "clusterIP": "10.96.0.10", "selector": greenSel, "ports": []any{M{"name": "http", "protocol": "TCP", "port": int64(80), "targetPort": "http"}, M{"name": "https", "protocol": "TCP", "port": int64(443), "targetPort": "https"}}},
		})
		km.put("services", "rgnix-public", M{
			"apiVersion": "v1", "kind": "Service",
			"metadata": M{"name": "rgnix-public", "namespace": target.Namespace, "uid": "svc-pub", "resourceVersion": "1", "labels": M{appLabel: "rgnix"}},
			"spec": M{
				"type": "LoadBalancer", "clusterIP": "10.96.0.20", "selector": greenSel,
				"externalTrafficPolicy": "Local", "healthCheckNodePort": int64(31234), "loadBalancerClass": "service.k8s.aws/nlb",
				"ports": svcPorts,
			},
		})
		km.put("replicasets", "rs-g", makeRS(target.Namespace, "rs-g", "rs-g-uid", "rgnix-green", "dep-g"))
		km.put("pods", "pg1", makePod(target.Namespace, "pg1", "pg1", "rs-g", "rs-g-uid", greenNodes[0], greenSel, true))
		km.put("pods", "pg2", makePod(target.Namespace, "pg2", "pg2", "rs-g", "rs-g-uid", greenNodes[1], greenSel, true))
		for _, s := range []struct{ name, uid string }{{"rgnix-internal", "svc-int"}, {"rgnix-public", "svc-pub"}} {
			km.put("endpointslices", "es-"+s.name, M{
				"apiVersion": "discovery.k8s.io/v1", "kind": "EndpointSlice",
				"metadata": M{
					"name": "es-" + s.name, "namespace": target.Namespace, "uid": "es-" + s.name,
					"labels":          M{"kubernetes.io/service-name": s.name},
					"ownerReferences": []any{M{"apiVersion": "v1", "kind": "Service", "name": s.name, "uid": s.uid, "controller": true}},
				},
				"ports": []any{M{"name": "http", "port": int64(8080), "protocol": "TCP"}, M{"name": "https", "port": int64(8443), "protocol": "TCP"}},
				"endpoints": []any{
					M{"addresses": []any{"10.0.2.1"}, "nodeName": greenNodes[0], "conditions": M{"ready": true}, "targetRef": M{"kind": "Pod", "uid": "pg1"}},
					M{"addresses": []any{"10.0.2.2"}, "nodeName": greenNodes[1], "conditions": M{"ready": true}, "targetRef": M{"kind": "Pod", "uid": "pg2"}},
				},
			})
		}
		db.seedBinding(target, res("Deployment", "rgnix-green"), v.BindingState{UID: "dep-g"})
		db.seedBinding(target, res("Service", "rgnix-internal"), v.BindingState{UID: "svc-int"})
		db.seedBinding(target, res("Service", "rgnix-public"), v.BindingState{UID: "svc-pub"})
	}

	// A. Post-promotion (Adopted == nil) CheckStable & ObserveStable MUST succeed on ClusterIP + LoadBalancer!
	seedPromoted([2]string{"node-a", "node-b"})
	app := v.Application{
		Target: target, Strategy: "blueGreen",
		Slots:          []v.Slot{{Deployment: "rgnix", Track: "blue"}, {Deployment: "rgnix-green", Track: "green"}},
		Services:       []v.ServiceSpec{{Name: "rgnix-internal"}, {Name: "rgnix-public", LocalTrafficMode: "preserveNodes"}},
		PreviewService: "rgnix-preview", Container: "gateway", Ports: ports, MinReady: 2, DrainSeconds: 10,
		Versions: []v.Artifact{{Version: "v2", Image: imgV2, Replicas: 2}},
		Risk:     v.RiskPolicy{OnBreach: "rollback", MaxStepPercent: 100, MaxReplicas: 4, MaxScaleDelta: 2, MaxChangedResources: 6},
	}
	// Fix pod image in pods pg1/pg2 to match imgV2 for runningPods check!
	for _, pn := range []string{"pg1", "pg2"} {
		p := km.get("pods", pn)
		at[[]any](at[M](p, "spec"), "containers")[0].(M)["image"] = imgV2
		setReadyContainerStatuses(p)
		km.put("pods", pn, p)
	}
	refV2 := v.VersionRef{Version: "v2", Image: imgV2, Replicas: 2, Slot: app.Slots[1]} // Adopted == nil!
	if err := k.CheckStable(t.Context(), app, refV2); err != nil {
		t.Fatalf("post-promotion CheckStable failed: %v", err)
	}
	obs, err := k.ObserveStable(t.Context(), app, refV2)
	if err != nil || obs.Status != "Healthy" || obs.Health != "Healthy" {
		t.Fatalf("post-promotion ObserveStable failed: err=%v obs=%+v", err, obs)
	}

	// The adoption record remains available for rollback, but only green is serving.
	original := M{"app": "original-rgnix"}
	km.put("deployments", "rgnix", M{"apiVersion": "apps/v1", "kind": "Deployment",
		"metadata": M{"name": "rgnix", "namespace": target.Namespace, "uid": "dep-b"},
		"spec":     M{"replicas": int64(2), "template": M{"metadata": M{"labels": original}}}})
	db.seedBinding(target, res("Deployment", "rgnix"), v.BindingState{UID: "dep-b"})
	db.seedBinding(target, res("Service", "rgnix-public"), v.BindingState{UID: "svc-pub",
		Original: &v.OriginalBackend{DeploymentUID: "dep-b", SelectorDigest: v.Digest(original)}})
	for _, slot := range app.Slots {
		act := v.Action{Type: "scale", Name: slot.Deployment, Replicas: new(0)}
		protect := &v.Availability{Services: app.ServiceNames(), MinReady: app.MinReady}
		preview := v.Preview{Target: target, Allowed: true, Impacts: []v.Impact{{}},
			Plan: v.Plan{Protect: protect, Steps: []v.Step{{ID: "scale", Action: act}}}}
		if err := k.Preview(t.Context(), &preview); err != nil {
			t.Fatal(err)
		}
		err := k.Prepare(t.Context(), &Task{Target: target, Protect: protect, Action: act})
		if slot == refV2.Slot {
			assertCode(t, err, "AVAILABILITY_RISK")
			if preview.Allowed {
				t.Fatal("allowed removal of the serving slot")
			}
		} else if !preview.Allowed || err != nil {
			t.Fatalf("idle adopted slot still treated as serving: %+v, %v", preview.Findings, err)
		}
	}

	// B. Surgical selector-only RepairStable on drifted promoted LoadBalancer preserves nodePort & healthCheckNodePort!
	pub := km.get("services", "rgnix-public")
	at[M](pub, "spec")["selector"] = M{appLabel: "rgnix", trackLabel: "wrong"}
	km.put("services", "rgnix-public", pub)
	drifted, err := k.ObserveStable(t.Context(), app, refV2)
	if err != nil || drifted.Status != "Drifted" || len(drifted.Differences) == 0 || !drifted.Differences[0].Repairable {
		t.Fatalf("expected repairable selector drift on promoted LB, got err=%v obs=%+v", err, drifted)
	}
	if _, err := k.RepairStable(t.Context(), app, refV2, drifted, "repair-op-1", func() error { return nil }); err != nil {
		t.Fatalf("RepairStable on promoted LB failed: %v", err)
	}
	repaired := km.get("services", "rgnix-public")
	if !v.JSONEqual(at[M](repaired, "spec")["selector"], greenSel) || !v.JSONEqual(at[M](repaired, "spec")["ports"], svcPorts) || valueInt(at[M](repaired, "spec")["healthCheckNodePort"]) != 31234 {
		t.Fatalf("RepairStable did not preserve LB fields: %#v", repaired)
	}

	// C. Multi-Service preflight: Service #1 (rgnix-internal) MUST fail BEFORE writing if Service #2 (rgnix-public, preserveNodes) fails locality!
	// Put both services currently on blue ({node-a, node-b}), candidate green on disjoint {node-c, node-d}!
	seedPromoted([2]string{"node-c", "node-d"})
	km.put("replicasets", "rs-b", makeRS(target.Namespace, "rs-b", "rs-b-uid", "rgnix", "dep-b"))
	km.put("pods", "pb1", makePod(target.Namespace, "pb1", "pb1", "rs-b", "rs-b-uid", "node-a", blueSel, true))
	km.put("pods", "pb2", makePod(target.Namespace, "pb2", "pb2", "rs-b", "rs-b-uid", "node-b", blueSel, true))
	for _, sname := range []string{"rgnix-internal", "rgnix-public"} {
		so := km.get("services", sname)
		at[M](so, "spec")["selector"] = blueSel
		km.put("services", sname, so)
	}
	km.puts = nil
	preflightTask := &Task{
		Target: target,
		Action: v.Action{Type: "service", Name: "rgnix-internal", Track: "green", Ports: ports, MinReady: 2, DrainSeconds: 10},
		Protect: &v.Availability{
			Services:          []string{"rgnix-internal", "rgnix-public"},
			MinReady:          2,
			LocalTrafficModes: map[string]string{"rgnix-public": "preserveNodes"},
		},
		DrainPorts: map[string][]v.PortSpec{"rgnix-internal": ports, "rgnix-public": ports},
		Op:         v.Operation{ID: "op-preflight"},
	}
	err = k.Prepare(t.Context(), preflightTask)
	assertCode(t, err, "LOCAL_NODE_COVERAGE")
	if len(km.puts) != 0 {
		t.Fatalf("preflight failed too late: mutated %d resources", len(km.puts))
	}

	// D. VerifyGate checks ALL switched Services: break Service #2's EndpointSlice -> VerifyGate MUST fail!
	seedPromoted([2]string{"node-a", "node-b"})
	km.put("endpointslices", "es-rgnix-public", M{
		"apiVersion": "discovery.k8s.io/v1", "kind": "EndpointSlice",
		"metadata": M{
			"name": "es-rgnix-public", "namespace": target.Namespace, "uid": "es-rgnix-public",
			"labels":          M{"kubernetes.io/service-name": "rgnix-public"},
			"ownerReferences": []any{M{"apiVersion": "v1", "kind": "Service", "name": "rgnix-public", "uid": "svc-pub", "controller": true}},
		},
		"ports":     []any{M{"name": "http", "port": int64(8080), "protocol": "TCP"}}, // missing https!
		"endpoints": []any{M{"addresses": []any{"10.0.2.1"}, "nodeName": "node-a", "conditions": M{"ready": true}, "targetRef": M{"kind": "Pod", "uid": "pg1"}}},
	})
	run := &v.Run{
		Target: target,
		Plan: v.Plan{
			Protect: &v.Availability{Services: []string{"rgnix-internal", "rgnix-public"}, MinReady: 2},
			Steps: []v.Step{
				{ID: "ready", Action: v.Action{Type: "ready", Name: "rgnix-green"}},
				{ID: "switch", Action: v.Action{Type: "service", Name: "rgnix-internal", Track: "green", Ports: ports, MinReady: 2}},
				{ID: "switch-2", Action: v.Action{Type: "service", Name: "rgnix-public", Track: "green", Ports: ports, MinReady: 2}},
			},
		},
		Steps: []v.Attempt{
			{StepID: "ready", Operation: v.Operation{ID: "op-r", Type: "ready", State: v.Succeeded, Result: M{"name": "rgnix-green", "uid": "dep-g", "generation": int64(2)}}},
			{StepID: "switch", Operation: v.Operation{ID: "op-s1", Type: "service", State: v.Succeeded, Change: &v.Change{Resource: res("Service", "rgnix-internal"), UID: "svc-int", After: v.Patch{"selector": greenSel}}}},
			{StepID: "switch-2", Operation: v.Operation{ID: "op-s2", Type: "service", State: v.Succeeded, Change: &v.Change{Resource: res("Service", "rgnix-public"), UID: "svc-pub", After: v.Patch{"selector": greenSel}}}},
		},
	}
	assertCode(t, k.VerifyGate(t.Context(), run), "NOT_READY")
}
