package executor

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"

	v "agentcd/api/v1alpha1"
	c "agentcd/internal/contract"
	"agentcd/internal/store"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/rest"
)

type secPropStore struct {
	mu   sync.Mutex
	rows map[string]map[string]store.Record
}

func newSecPropStore() *secPropStore {
	return &secPropStore{rows: map[string]map[string]store.Record{}}
}
func (s *secPropStore) Get(_ context.Context, kind, name string) (store.Record, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if r, ok := s.rows[kind][name]; ok {
		return r, nil
	}
	return store.Record{}, store.NotFound
}
func (s *secPropStore) List(_ context.Context, kind string) ([]store.Record, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]store.Record, 0, len(s.rows[kind]))
	for _, r := range s.rows[kind] {
		out = append(out, r)
	}
	return out, nil
}
func (s *secPropStore) Create(_ context.Context, kind, name string, spec any) (store.Record, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.rows[kind] == nil {
		s.rows[kind] = map[string]store.Record{}
	}
	if _, exists := s.rows[kind][name]; exists {
		return store.Record{}, store.Conflict
	}
	raw, err := json.Marshal(spec)
	if err != nil {
		return store.Record{}, err
	}
	rec := store.Record{Name: name, UID: "u-" + name, Version: "1", Spec: raw}
	s.rows[kind][name] = rec
	return rec, nil
}
func (s *secPropStore) Update(_ context.Context, kind string, row store.Record, status any) (store.Record, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	cur, ok := s.rows[kind][row.Name]
	if !ok {
		return store.Record{}, store.NotFound
	}
	raw, err := json.Marshal(status)
	if err != nil {
		return store.Record{}, err
	}
	cur.Status = raw
	cur.Version = cur.Version + "x"
	s.rows[kind][row.Name] = cur
	return cur, nil
}
func (s *secPropStore) Delete(_ context.Context, kind string, row store.Record) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.rows[kind], row.Name)
	return nil
}
func (s *secPropStore) seedBinding(t v.Target, r v.Resource, st v.BindingState) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.rows[store.Bindings] == nil {
		s.rows[store.Bindings] = map[string]store.Record{}
	}
	spec, _ := json.Marshal(v.Binding{Target: t, Resource: r})
	status, _ := json.Marshal(st)
	name := r.BindingName(t.Namespace)
	s.rows[store.Bindings][name] = store.Record{Name: name, UID: "b-" + name, Version: "1", Spec: spec, Status: status}
}

type secPropKubeServer struct {
	mu      sync.Mutex
	objects map[string]map[string]M // pluralResource -> name -> object
	srv     *httptest.Server
	client  dynamic.Interface
}

func newSecPropKubeServer(t *testing.T) *secPropKubeServer {
	t.Helper()
	ks := &secPropKubeServer{objects: map[string]map[string]M{}}
	ks.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		parts := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
		nsIdx := slices.Index(parts, "namespaces")
		if nsIdx < 0 || nsIdx+2 >= len(parts) {
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"NotFound","code":404}`))
			return
		}
		plural := parts[nsIdx+2]
		ks.mu.Lock()
		defer ks.mu.Unlock()
		if nsIdx+3 < len(parts) {
			name := parts[nsIdx+3]
			o, ok := ks.objects[plural][name]
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"NotFound","code":404}`))
				return
			}
			_ = json.NewEncoder(w).Encode(o)
			return
		}
		items := make([]M, 0, len(ks.objects[plural]))
		for _, o := range ks.objects[plural] {
			items = append(items, o)
		}
		_ = json.NewEncoder(w).Encode(M{"apiVersion": "v1", "kind": "List", "items": items})
	}))
	t.Cleanup(ks.srv.Close)
	cl, err := dynamic.NewForConfig(&rest.Config{Host: ks.srv.URL, QPS: -1})
	if err != nil {
		t.Fatal(err)
	}
	ks.client = cl
	return ks
}
func (ks *secPropKubeServer) reset() {
	ks.mu.Lock()
	ks.objects = map[string]map[string]M{}
	ks.mu.Unlock()
}
func (ks *secPropKubeServer) put(plural, name string, o M) {
	ks.mu.Lock()
	if ks.objects[plural] == nil {
		ks.objects[plural] = map[string]M{}
	}
	ks.objects[plural][name] = o
	ks.mu.Unlock()
}

func secPropSeedReadyBackends(ks *secPropKubeServer, ns, svcName, svcUID, depUID, rsUID string, sel M, readyCount int) {
	ks.put("replicasets", "rs-"+depUID, M{
		"apiVersion": "apps/v1", "kind": "ReplicaSet",
		"metadata": M{
			"name": "rs-" + depUID, "namespace": ns, "uid": rsUID,
			"ownerReferences": []any{M{"apiVersion": "apps/v1", "kind": "Deployment", "name": "dep", "uid": depUID, "controller": true}},
		},
	})
	endpoints := make([]any, 0, readyCount)
	for i := range readyCount {
		podName := fmt.Sprintf("pod-%s-%d", svcName, i)
		podUID := fmt.Sprintf("pod-uid-%s-%d", svcName, i)
		podLabels := M{}
		for k, val := range sel {
			podLabels[k] = val
		}
		ks.put("pods", podName, M{
			"apiVersion": "v1", "kind": "Pod",
			"metadata": M{
				"name": podName, "namespace": ns, "uid": podUID, "labels": podLabels,
				"ownerReferences": []any{M{"apiVersion": "apps/v1", "kind": "ReplicaSet", "name": "rs-" + depUID, "uid": rsUID, "controller": true}},
			},
			"status": M{
				"phase":      "Running",
				"conditions": []any{M{"type": "Ready", "status": "True"}},
			},
		})
		endpoints = append(endpoints, M{
			"addresses":  []any{fmt.Sprintf("10.1.0.%d", i+1)},
			"conditions": M{"ready": true},
			"targetRef":  M{"kind": "Pod", "name": podName, "uid": podUID},
		})
	}
	ks.put("endpointslices", "eps-"+svcName, M{
		"apiVersion": "discovery.k8s.io/v1", "kind": "EndpointSlice",
		"metadata": M{
			"name": "eps-" + svcName, "namespace": ns, "uid": "eps-uid-" + svcName,
			"labels":          M{"kubernetes.io/service-name": svcName},
			"ownerReferences": []any{M{"apiVersion": "v1", "kind": "Service", "name": svcName, "uid": svcUID, "controller": true}},
		},
		"endpoints": endpoints,
		"ports":     []any{M{"port": int64(8080), "protocol": "TCP"}},
	})
}

func TestPropertySTAB02ThreatensAndAdoptedServiceProtection(t *testing.T) {
	rng := rand.New(rand.NewPCG(0x57ab02a1, 0xce020002))

	// Part A: 250 randomized cases on threatens(sel, dep, after, minimum, adoptedUID).
	const threatensCases = 250
	for i := range threatensCases {
		adopted := rng.IntN(2) == 0
		var sel M
		if adopted {
			// Adopted Service: arbitrary original selector without agentcd.io/track.
			sel = M{"app": fmt.Sprintf("legacy-%d", rng.IntN(3)), "tier": fmt.Sprintf("t%d", rng.IntN(2))}
		} else {
			// Track-labeled managed Service.
			sel = M{appLabel: "orders", trackLabel: []string{"blue", "green"}[rng.IntN(2)]}
		}

		depUID := fmt.Sprintf("dep-uid-%d", rng.IntN(4))
		adoptedUID := ""
		if adopted && rng.IntN(3) != 0 {
			if rng.IntN(2) == 0 {
				adoptedUID = depUID // exact original adopted Deployment UID match
			} else {
				adoptedUID = "dep-uid-other"
			}
		}

		podLabels := M{}
		if rng.IntN(3) != 0 {
			for k, val := range sel {
				podLabels[k] = val
			}
			podLabels["extra"] = "v"
		} else {
			podLabels["app"] = "unrelated"
			podLabels[appLabel] = "unrelated"
			podLabels[trackLabel] = "other"
		}

		dep := &unstructured.Unstructured{Object: M{
			"metadata": M{"name": "orders-dep", "uid": depUID},
			"spec":     M{"template": M{"metadata": M{"labels": podLabels}}},
		}}

		minimum := 2 + rng.IntN(19) // [2, 20]
		after := v.Patch{}

		// Subset of {"track", "application", "replicas"}.
		if rng.IntN(2) == 0 {
			switch rng.IntN(3) {
			case 0:
				after["track"] = nil
			case 1:
				if sel[trackLabel] != nil {
					after["track"] = sel[trackLabel]
				} else {
					after["track"] = "blue"
				}
			case 2:
				after["track"] = "detached-track"
			}
		}
		if rng.IntN(2) == 0 {
			switch rng.IntN(3) {
			case 0:
				after["application"] = nil
			case 1:
				if sel[appLabel] != nil {
					after["application"] = sel[appLabel]
				} else {
					after["application"] = "orders"
				}
			case 2:
				after["application"] = "other-app"
			}
		}
		if rng.IntN(2) == 0 {
			switch rng.IntN(4) {
			case 0:
				after["replicas"] = nil // nil defaults to 1
			case 1:
				after["replicas"] = rng.IntN(26) // [0, 25]
			case 2:
				after["replicas"] = float64(rng.IntN(26)) // JSON-unmarshaled float64
			case 3:
				after["replicas"] = int64(rng.IntN(26))
			}
		}

		// Reference oracle.
		serving := (adoptedUID != "" && depUID == adoptedUID) || matchesSelector(sel, podLabels)
		want := false
		if serving {
			if val, ok := after["track"]; ok && sel[trackLabel] != nil && val != sel[trackLabel] {
				want = true
			}
			if val, ok := after["application"]; ok && sel[appLabel] != nil && val != sel[appLabel] {
				want = true
			}
			if val, ok := after["replicas"]; ok {
				eff := 1
				if val != nil {
					eff = valueInt(val)
				}
				if eff < minimum {
					want = true
				}
			}
		}

		got := threatens(sel, dep, after, minimum, adoptedUID)
		if got != want {
			t.Fatalf("case=%d adopted=%v sel=%v podLabels=%v depUID=%s adoptedUID=%s min=%d after=%#v: threatens=%v want=%v",
				i, adopted, sel, podLabels, depUID, adoptedUID, minimum, after, got, want)
		}
	}

	// Part B: 100 randomized end-to-end Preview & Prepare cases protecting adopted Services.
	ks := newSecPropKubeServer(t)
	target := v.Target{Namespace: "shop", App: "orders"}
	const e2eCases = 100
	for i := range e2eCases {
		ks.reset()
		db := newSecPropStore()
		minReady := 2 + rng.IntN(9) // [2, 10]
		curReplicas := minReady + rng.IntN(4)
		newReplicas := rng.IntN(minReady + 5) // [0, minReady+4]

		svcName := "orders-adopted-svc"
		svcUID := fmt.Sprintf("svc-uid-%d", i)
		depName := "orders-adopted-dep"
		depUID := fmt.Sprintf("dep-uid-%d", i)
		rsUID := fmt.Sprintf("rs-uid-%d", i)

		// Custom original selector WITHOUT agentcd.io/track or agentcd.io/app.
		customKey := fmt.Sprintf("custom.io/svc-%d", rng.IntN(5))
		customVal := fmt.Sprintf("v-%d", rng.IntN(5))
		sel := M{"app.kubernetes.io/name": "legacy-orders", customKey: customVal}

		ks.put("deployments", depName, M{
			"apiVersion": "apps/v1", "kind": "Deployment",
			"metadata": M{"name": depName, "namespace": target.Namespace, "uid": depUID, "resourceVersion": "1", "generation": int64(1)},
			"spec": M{
				"replicas": int64(curReplicas),
				"template": M{
					"metadata": M{"labels": M{"app.kubernetes.io/name": "legacy-orders", customKey: customVal}},
					"spec":     M{"containers": []any{M{"name": "app", "image": "shop:v1", "ports": []any{M{"containerPort": int64(8080), "protocol": "TCP"}}}}},
				},
			},
			"status": M{"observedGeneration": int64(1), "replicas": int64(curReplicas), "updatedReplicas": int64(curReplicas), "availableReplicas": int64(curReplicas)},
		})
		ks.put("services", svcName, M{
			"apiVersion": "v1", "kind": "Service",
			"metadata": M{"name": svcName, "namespace": target.Namespace, "uid": svcUID, "resourceVersion": "1"},
			"spec": M{
				"type":     "ClusterIP",
				"selector": sel,
				"ports":    []any{M{"name": "http", "port": int64(8080), "targetPort": int64(8080), "protocol": "TCP"}},
			},
		})
		secPropSeedReadyBackends(ks, target.Namespace, svcName, svcUID, depUID, rsUID, sel, curReplicas)

		db.seedBinding(target, res("Deployment", depName), v.BindingState{UID: depUID})
		db.seedBinding(target, res("Service", svcName), v.BindingState{
			UID: svcUID,
			Original: &v.OriginalBackend{
				DeploymentUID:  depUID,
				SelectorDigest: v.Digest(sel),
			},
		})

		k := &Kubernetes{Client: ks.client, DB: db}
		repCopy := newReplicas
		act := v.Action{Type: "scale", Name: depName, Replicas: &repCopy}
		protect := &v.Availability{Service: svcName, MinReady: minReady}
		wantBlock := newReplicas < minReady

		// 1. Preview MUST block with AVAILABILITY_RISK iff newReplicas < minReady.
		prev := v.Preview{
			Target:  target,
			Allowed: true,
			Plan:    v.Plan{Protect: protect, Steps: []v.Step{{ID: "scale-adopted", Action: act}}},
			Impacts: []v.Impact{{StepID: "scale-adopted", Resource: "Deployment/" + depName}},
		}
		if err := k.Preview(t.Context(), &prev); err != nil {
			t.Fatalf("case=%d minReady=%d newRep=%d: Preview returned error: %v", i, minReady, newReplicas, err)
		}
		hasRisk := slices.ContainsFunc(prev.Findings, func(f v.Finding) bool {
			return f.Severity == "block" && f.Code == "AVAILABILITY_RISK"
		})
		if hasRisk != wantBlock || prev.Allowed == wantBlock {
			t.Fatalf("case=%d minReady=%d newRep=%d: Preview allowed=%v hasRisk=%v wantBlock=%v findings=%+v",
				i, minReady, newReplicas, prev.Allowed, hasRisk, wantBlock, prev.Findings)
		}

		// 2. Prepare MUST return 409 AVAILABILITY_RISK iff newReplicas < minReady.
		task := &Task{
			Target:  target,
			Action:  act,
			Protect: protect,
			Op:      v.Operation{ID: fmt.Sprintf("op-adopt-%d", i)},
		}
		err := k.Prepare(t.Context(), task)
		if wantBlock {
			var f *v.Error
			if !errors.As(err, &f) || f.Code != "AVAILABILITY_RISK" {
				t.Fatalf("case=%d minReady=%d newRep=%d: Prepare got err=%v, want AVAILABILITY_RISK", i, minReady, newReplicas, err)
			}
		} else if err != nil {
			t.Fatalf("case=%d minReady=%d newRep=%d: Prepare unexpectedly failed: %v", i, minReady, newReplicas, err)
		}
	}
}

func TestPropertySTAB02ProtectMinReadyHTTPRouteAndServiceDrain(t *testing.T) {
	rng := rand.New(rand.NewPCG(0x57ab02b2, 0xce030003))
	ks := newSecPropKubeServer(t)
	target := v.Target{Namespace: "shop", App: "orders"}

	const iterations = 150
	for i := range iterations {
		ks.reset()
		db := newSecPropStore()
		protectMin := 2 + rng.IntN(19) // [2, 20]
		actionMin := 0
		if rng.IntN(3) == 0 {
			actionMin = rng.IntN(protectMin + 3) // heavily bias Action.MinReady == 0 (2/3 of cases)
		}
		wantMin := max(1, actionMin, protectMin)
		readyCount := rng.IntN(protectMin + 6) // [0, protectMin+5]
		wantRefuse := readyCount < wantMin

		svcName := "public"
		svcUID := fmt.Sprintf("svc-%d", i)
		depUID := fmt.Sprintf("dep-%d", i)
		rsUID := fmt.Sprintf("rs-%d", i)
		routeUID := fmt.Sprintf("route-%d", i)
		sel := M{appLabel: target.App, trackLabel: "blue"}

		ks.put("gateways", "gw", M{
			"apiVersion": "gateway.networking.k8s.io/v1", "kind": "Gateway",
			"metadata": M{"name": "gw", "namespace": target.Namespace, "uid": "gw-uid", "generation": int64(1)},
			"status":   M{"conditions": []any{M{"type": "Programmed", "status": "True", "observedGeneration": int64(1)}}},
		})
		ks.put("services", svcName, M{
			"apiVersion": "v1", "kind": "Service",
			"metadata": M{"name": svcName, "namespace": target.Namespace, "uid": svcUID, "resourceVersion": "1"},
			"spec": M{
				"type":     "ClusterIP",
				"selector": sel,
				"ports":    []any{M{"name": "http", "port": int64(8080), "targetPort": int64(8080), "protocol": "TCP"}},
			},
		})
		routeAfter := v.Patch{
			"hostnames":  []any{"orders.test"},
			"parentRefs": []any{M{"name": "gw", "group": gatewayGroup, "kind": "Gateway"}},
			"rules": []any{M{
				"matches":     []any{M{"path": M{"type": "PathPrefix", "value": "/"}}},
				"backendRefs": []any{M{"group": "", "kind": "Service", "name": svcName, "port": int64(8080), "weight": int64(100)}},
			}},
		}
		ks.put("httproutes", "route", M{
			"apiVersion": "gateway.networking.k8s.io/v1", "kind": "HTTPRoute",
			"metadata": M{"name": "route", "namespace": target.Namespace, "uid": routeUID, "generation": int64(2)},
			"spec":     M(routeAfter),
			"status": M{
				"parents": []any{M{
					"parentRef": M{"name": "gw", "namespace": target.Namespace},
					"conditions": []any{
						M{"type": "Accepted", "status": "True", "observedGeneration": int64(2)},
						M{"type": "ResolvedRefs", "status": "True", "observedGeneration": int64(2)},
					},
				}},
			},
		})
		secPropSeedReadyBackends(ks, target.Namespace, svcName, svcUID, depUID, rsUID, sel, readyCount)

		k := &Kubernetes{Client: ks.client, DB: db}
		protect := &v.Availability{Service: svcName, MinReady: protectMin}

		// 1. Verify requiredReady helper directly.
		if got := requiredReady(&Task{Action: v.Action{MinReady: actionMin}, Protect: protect}, svcName); got != wantMin {
			t.Fatalf("case=%d actionMin=%d protectMin=%d: requiredReady=%d want=%d", i, actionMin, protectMin, got, wantMin)
		}

		// 2. HTTPRoute rollback checkRouting must enforce max(1, Action.MinReady, Protect.MinReady).
		routeCh := &v.Change{Resource: res("HTTPRoute", "route"), UID: routeUID, After: routeAfter}
		routeTask := &Task{
			Target:  target,
			Action:  v.Action{Type: "rollback", MinReady: actionMin},
			Undo:    routeCh,
			Protect: protect,
		}
		rerr := c.Try(func() { k.checkRouting(t.Context(), routeTask, routeCh) })
		if wantRefuse {
			var f *v.Error
			if !errors.As(rerr, &f) || f.Code != "INSUFFICIENT_BACKENDS" {
				t.Fatalf("case=%d HTTPRoute rollback actionMin=%d protectMin=%d ready=%d: got err=%v, want INSUFFICIENT_BACKENDS",
					i, actionMin, protectMin, readyCount, rerr)
			}
		} else if rerr != nil {
			t.Fatalf("case=%d HTTPRoute rollback actionMin=%d protectMin=%d ready=%d: unexpected err=%v",
				i, actionMin, protectMin, readyCount, rerr)
		}

		// 3. Service drain (routeReadyNow) must enforce max(1, Action.MinReady, Protect.MinReady) even when Action.MinReady == 0.
		svcCh := &v.Change{
			Resource: res("Service", svcName),
			UID:      svcUID,
			After:    v.Patch{"selector": sel, "port": int64(8080), "targetPort": int64(8080)},
		}
		drainTask := &Task{
			Target:      target,
			Action:      v.Action{Type: "drain", MinReady: actionMin, Seconds: 0, Track: "stable"},
			DrainRoutes: []*v.Change{svcCh},
			Protect:     protect,
		}
		var readyNow bool
		derr := c.Try(func() { readyNow = k.routeReadyNow(t.Context(), drainTask) })
		if derr != nil {
			t.Fatalf("case=%d Service drain routeReadyNow fatal err=%v", i, derr)
		}
		if readyNow == wantRefuse {
			t.Fatalf("case=%d Service drain actionMin=%d protectMin=%d ready=%d: routeReadyNow=%v want=%v",
				i, actionMin, protectMin, readyCount, readyNow, !wantRefuse)
		}
	}
}

func TestPropertySEC03ValueIntExactJSONRoundTrip(t *testing.T) {
	rng := rand.New(rand.NewPCG(0x5ec03c07, 0x7a10e107))

	// 600 randomized valid non-negative int32 values through JSON -> any (float64 and json.Number) + direct integer types.
	const validCases = 600
	for i := range validCases {
		var n int64
		switch rng.IntN(5) {
		case 0:
			n = rng.Int64N(101) // small [0, 100]
		case 1:
			n = 999_995 + rng.Int64N(20) // exact 1e6 scientific-notation transition boundary
		case 2:
			n = 1_000_000 * int64(1+rng.IntN(2000)) // exact multiples of 1e6 up to 2e9
		case 3:
			n = int64(math.MaxInt32) - rng.Int64N(1000) // near MaxInt32
		case 4:
			n = rng.Int64N(int64(math.MaxInt32) + 1) // uniform [0, MaxInt32]
		}

		raw, err := json.Marshal(n)
		if err != nil {
			t.Fatal(err)
		}
		var asAny any
		if err := json.Unmarshal(raw, &asAny); err != nil {
			t.Fatal(err)
		}
		if got := valueInt(asAny); got != int(n) {
			t.Fatalf("case=%d n=%d float64(%v): valueInt=%d, want %d", i, n, asAny, got, n)
		}

		dec := json.NewDecoder(bytes.NewReader(raw))
		dec.UseNumber()
		var asNum any
		if err := dec.Decode(&asNum); err != nil {
			t.Fatal(err)
		}
		if got := valueInt(asNum); got != int(n) {
			t.Fatalf("case=%d n=%d json.Number(%v): valueInt=%d, want %d", i, n, asNum, got, n)
		}

		if got := valueInt(n); got != int(n) {
			t.Fatalf("case=%d int64(%d): valueInt=%d, want %d", i, n, got, n)
		}
		if got := valueInt(uint64(n)); got != int(n) {
			t.Fatalf("case=%d uint64(%d): valueInt=%d, want %d", i, n, got, n)
		}
	}

	// 200 randomized invalid inputs must always return 0.
	const invalidCases = 200
	for i := range invalidCases {
		var bad any
		switch rng.IntN(8) {
		case 0:
			bad = -(1 + rng.Int64N(1_000_000_000))
		case 1:
			bad = -float64(1 + rng.IntN(1_000_000))
		case 2:
			bad = float64(rng.IntN(10_000)) + 0.25
		case 3:
			bad = int64(math.MaxInt32) + 1 + rng.Int64N(1_000_000)
		case 4:
			bad = uint64(math.MaxInt32) + 1 + rng.Uint64N(1_000_000)
		case 5:
			bad = fmt.Sprintf("%d", rng.IntN(10_000))
		case 6:
			bad = json.Number(fmt.Sprintf("-%d", 1+rng.IntN(10_000)))
		case 7:
			specials := []any{nil, math.NaN(), math.Inf(1), math.Inf(-1), true, M{"a": 1}, []any{1}}
			bad = specials[rng.IntN(len(specials))]
		}
		if got := valueInt(bad); got != 0 {
			t.Fatalf("invalid case=%d bad=%#v: valueInt=%d, want 0", i, bad, got)
		}
	}
}
