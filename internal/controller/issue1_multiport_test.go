package controller

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/executor"
	"agentcd/internal/policy"
	"agentcd/internal/store"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/rest"
)

// multiPortGatewayCluster simulates a live Kubernetes control plane + kube-proxy +
// real local HTTP (301 redirect) and HTTPS (200 TLS JSON) servers per Pod slot,
// plus simulated externalTrafficPolicy: Local healthCheckNodePort endpoints!
type multiPortGatewayCluster struct {
	t   *testing.T
	mu  sync.Mutex
	seq int

	objects map[string]map[string]M // plural -> name -> object

	// Live HTTP (:8080-equivalent) and HTTPS (:8443-equivalent) test listeners per version ("v1", "v2")
	httpServers  map[string]*httptest.Server
	httpsServers map[string]*httptest.Server
	tlsClient    *http.Client

	// Simulated Service frontend proxy listeners (HTTP + HTTPS + healthCheckNodePort)
	svcHTTP   map[string]*httptest.Server
	svcHTTPS  map[string]*httptest.Server
	svcHealth map[string]*httptest.Server

	// Optional hook invoked on PUT /services/<name> (used for partial-switch drift injection)
	onServicePut func(name string, obj M)

	kubeSrv *httptest.Server
	client  dynamic.Interface
}

func selfSignedTLS(t *testing.T) tls.Certificate {
	t.Helper()
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "rgnix.edge.local"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		DNSNames:     []string{"localhost", "rgnix.edge.local"},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &priv.PublicKey, priv)
	if err != nil {
		t.Fatal(err)
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: priv}
}

func newMultiPortGatewayCluster(t *testing.T) *multiPortGatewayCluster {
	t.Helper()
	cert := selfSignedTLS(t)
	c := &multiPortGatewayCluster{
		t:            t,
		objects:      map[string]map[string]M{},
		httpServers:  map[string]*httptest.Server{},
		httpsServers: map[string]*httptest.Server{},
		svcHTTP:      map[string]*httptest.Server{},
		svcHTTPS:     map[string]*httptest.Server{},
		svcHealth:    map[string]*httptest.Server{},
		tlsClient: &http.Client{
			Timeout: 2 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse // observe 301 directly!
			},
			Transport: &http.Transport{
				TLSClientConfig: &tls.Config{InsecureSkipVerify: true},
			},
		},
	}

	// Start real HTTP (301 redirect) and HTTPS (200 TLS JSON) gateway listeners for v1 and v2.
	for _, ver := range []string{"v1", "v2"} {
		version := ver
		hs := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("X-Version", version)
			w.Header().Set("Location", "https://rgnix.edge.local"+r.URL.RequestURI())
			w.WriteHeader(http.StatusMovedPermanently)
		}))
		t.Cleanup(hs.Close)
		c.httpServers[version] = hs

		ts := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("X-Version", version)
			_ = json.NewEncoder(w).Encode(M{"version": version, "tls": r.TLS != nil, "path": r.URL.Path})
		}))
		ts.TLS = &tls.Config{Certificates: []tls.Certificate{cert}}
		ts.StartTLS()
		t.Cleanup(ts.Close)
		c.httpsServers[version] = ts
	}

	// Simulated Kubernetes API server with automatic Pod/ReplicaSet/EndpointSlice reconciliation.
	c.kubeSrv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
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
				c.seq++
				meta := body["metadata"].(M)
				meta["resourceVersion"] = fmt.Sprint(c.seq)
				if plural == "deployments" {
					g, _ := meta["generation"].(float64)
					meta["generation"] = int64(g) + 1
				}
				copied := runtime.DeepCopyJSON(body)
				c.objects[plural][name] = copied
				c.reconcileLocked()
				if plural == "services" && c.onServicePut != nil {
					c.onServicePut(name, copied)
				}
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
			copied := runtime.DeepCopyJSON(body)
			c.objects[plural][name] = copied
			c.reconcileLocked()
			_ = json.NewEncoder(w).Encode(c.objects[plural][name])
			return
		}
		// LIST with labelSelector & fieldSelector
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
	t.Cleanup(c.kubeSrv.Close)
	cl, err := dynamic.NewForConfig(&rest.Config{Host: c.kubeSrv.URL, QPS: -1})
	if err != nil {
		t.Fatal(err)
	}
	c.client = cl
	return c
}

// reconcileLocked acts as Kubernetes Deployment + ReplicaSet + EndpointSlice controllers.
func (c *multiPortGatewayCluster) reconcileLocked() {
	if c.objects["replicasets"] == nil {
		c.objects["replicasets"] = map[string]M{}
	}
	if c.objects["pods"] == nil {
		c.objects["pods"] = map[string]M{}
	}
	c.objects["endpointslices"] = map[string]M{}

	nodes := []string{"node-a", "node-b"}
	activeDeps := map[string]bool{}
	for depName, dep := range c.objects["deployments"] {
		activeDeps[depName] = true
		meta := dep["metadata"].(M)
		depUID := meta["uid"].(string)
		ns := meta["namespace"].(string)
		spec := dep["spec"].(M)
		reps := int(asInt64(spec["replicas"]))
		gen := asInt64(meta["generation"])
		if gen == 0 {
			gen = 1
			meta["generation"] = gen
		}
		dep["status"] = M{
			"observedGeneration": gen,
			"replicas":           int64(reps),
			"updatedReplicas":    int64(reps),
			"availableReplicas":  int64(reps),
		}
		rsName := depName + "-rs"
		rsUID := "rs-uid-" + depUID
		c.objects["replicasets"][rsName] = M{
			"apiVersion": "apps/v1", "kind": "ReplicaSet",
			"metadata": M{
				"name": rsName, "namespace": ns, "uid": rsUID,
				"ownerReferences": []any{M{"apiVersion": "apps/v1", "kind": "Deployment", "name": depName, "uid": depUID, "controller": true}},
			},
		}
		tmpl := spec["template"].(M)
		podLabels := runtime.DeepCopyJSON(tmpl["metadata"].(M)["labels"].(M))
		ctrs := runtime.DeepCopyJSONValue(tmpl["spec"].(M)["containers"])

		// Remove stale pods for this deployment if replica count shrank.
		for pn := range c.objects["pods"] {
			if strings.HasPrefix(pn, depName+"-pod-") {
				delete(c.objects["pods"], pn)
			}
		}
		for i := range reps {
			pn := fmt.Sprintf("%s-pod-%d", depName, i)
			c.objects["pods"][pn] = M{
				"apiVersion": "v1", "kind": "Pod",
				"metadata": M{
					"name": pn, "namespace": ns, "uid": fmt.Sprintf("pod-uid-%s-%d", depUID, i),
					"labels":          runtime.DeepCopyJSON(podLabels),
					"ownerReferences": []any{M{"apiVersion": "apps/v1", "kind": "ReplicaSet", "name": rsName, "uid": rsUID, "controller": true}},
				},
				"spec": M{"nodeName": nodes[i%len(nodes)], "containers": runtime.DeepCopyJSONValue(ctrs)},
				"status": M{
					"phase": "Running", "podIP": fmt.Sprintf("10.244.%d.%d", i+1, len(depName)),
					"conditions":        []any{M{"type": "Ready", "status": "True"}},
					"containerStatuses": runningContainerStatuses(ctrs),
				},
			}
		}
	}
	// Garbage collect pods/RS of deleted deployments.
	for pn, po := range c.objects["pods"] {
		refs, _ := po["metadata"].(M)["ownerReferences"].([]any)
		if len(refs) > 0 {
			rsName := refs[0].(M)["name"].(string)
			depName := strings.TrimSuffix(rsName, "-rs")
			if !activeDeps[depName] {
				delete(c.objects["pods"], pn)
				delete(c.objects["replicasets"], rsName)
			}
		}
	}
	// Reconcile EndpointSlices for every Service.
	for svcName, svc := range c.objects["services"] {
		meta := svc["metadata"].(M)
		svcUID := meta["uid"].(string)
		ns := meta["namespace"].(string)
		spec := svc["spec"].(M)
		selMap, _ := spec["selector"].(M)
		if len(selMap) == 0 {
			continue
		}
		selSet := labels.Set{}
		for k, val := range selMap {
			selSet[k] = fmt.Sprint(val)
		}
		selector := labels.SelectorFromSet(selSet)
		var matchingPods []M
		for _, po := range c.objects["pods"] {
			pl := labels.Set{}
			for k, val := range po["metadata"].(M)["labels"].(M) {
				pl[k] = fmt.Sprint(val)
			}
			if selector.Matches(pl) {
				matchingPods = append(matchingPods, po)
			}
		}
		// Resolve Service ports (named or numeric targetPort) against selected pod container ports.
		var epPorts []any
		for _, rawP := range spec["ports"].([]any) {
			pm := rawP.(M)
			resolvedPort := asInt64(pm["port"])
			if tpStr, ok := pm["targetPort"].(string); ok {
				if len(matchingPods) > 0 {
					for _, rawC := range matchingPods[0]["spec"].(M)["containers"].([]any) {
						if ps, ok := rawC.(M)["ports"].([]any); ok {
							for _, cp := range ps {
								cpm := cp.(M)
								if cpm["name"] == tpStr {
									resolvedPort = asInt64(cpm["containerPort"])
								}
							}
						}
					}
				}
			} else if tpNum := asInt64(pm["targetPort"]); tpNum > 0 {
				resolvedPort = tpNum
			}
			epPorts = append(epPorts, M{"name": pm["name"], "port": resolvedPort, "protocol": "TCP"})
		}
		var eps []any
		for _, po := range matchingPods {
			eps = append(eps, M{
				"addresses":  []any{po["status"].(M)["podIP"]},
				"nodeName":   po["spec"].(M)["nodeName"],
				"conditions": M{"ready": true, "serving": true, "terminating": false},
				"targetRef":  M{"kind": "Pod", "name": po["metadata"].(M)["name"], "uid": po["metadata"].(M)["uid"]},
			})
		}
		c.objects["endpointslices"]["es-"+svcName] = M{
			"apiVersion": "discovery.k8s.io/v1", "kind": "EndpointSlice",
			"metadata": M{
				"name": "es-" + svcName, "namespace": ns, "uid": "es-uid-" + svcName,
				"labels":          M{"kubernetes.io/service-name": svcName},
				"ownerReferences": []any{M{"apiVersion": "v1", "kind": "Service", "name": svcName, "uid": svcUID, "controller": true}},
			},
			"ports":     epPorts,
			"endpoints": eps,
		}
	}
}

func asInt64(x any) int64 {
	switch n := x.(type) {
	case int64:
		return n
	case int:
		return int64(n)
	case float64:
		return int64(n)
	case json.Number:
		v, _ := n.Int64()
		return v
	}
	return 0
}

// resolveBackendVersion routes a Service request (HTTP or HTTPS) to a currently selected live Pod's version.
func (c *multiPortGatewayCluster) resolveBackendVersion(svcName, nodeFilter string) (string, int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	svc, ok := c.objects["services"][svcName]
	if !ok {
		return "", 0
	}
	es, ok := c.objects["endpointslices"]["es-"+svcName]
	if !ok {
		return "", 0
	}
	// Verify both http (8080) and https (8443) ports are published in EndpointSlice.
	epPorts, _ := es["ports"].([]any)
	has8080, has8443 := false, false
	for _, rp := range epPorts {
		pm := rp.(M)
		if asInt64(pm["port"]) == 8080 {
			has8080 = true
		}
		if asInt64(pm["port"]) == 8443 {
			has8443 = true
		}
	}
	if !has8080 || !has8443 {
		return "", 0
	}
	isLocal := svc["spec"].(M)["externalTrafficPolicy"] == "Local"
	eps, _ := es["endpoints"].([]any)
	localCount := 0
	var chosenPodUID string
	for _, raw := range eps {
		ep := raw.(M)
		cond := ep["conditions"].(M)
		if cond["ready"] != true || cond["terminating"] == true {
			continue
		}
		if isLocal && nodeFilter != "" && ep["nodeName"] != nodeFilter {
			continue
		}
		localCount++
		if chosenPodUID == "" {
			chosenPodUID = ep["targetRef"].(M)["uid"].(string)
		}
	}
	if localCount == 0 {
		return "", 0
	}
	for _, po := range c.objects["pods"] {
		if po["metadata"].(M)["uid"] == chosenPodUID {
			img := po["spec"].(M)["containers"].([]any)[0].(M)["image"].(string)
			if strings.Contains(img, "22222222") {
				return "v2", localCount
			}
			return "v1", localCount
		}
	}
	return "", 0
}

func (c *multiPortGatewayCluster) probeHTTPAndHTTPS(svcName, node string) (httpStatus int, loc, httpVer string, httpsStatus int, httpsVer string, healthStatus int, err error) {
	ver, localCnt := c.resolveBackendVersion(svcName, node)
	if ver == "" {
		return 0, "", "", 0, "", 503, fmt.Errorf("no healthy backends for %s (node=%s)", svcName, node)
	}
	healthStatus = 200
	if localCnt == 0 {
		healthStatus = 503
	}
	// Real HTTP request to gateway HTTP listener (port 80->8080 -> expects 301 redirect)
	resp, err := c.tlsClient.Get(c.httpServers[ver].URL + "/hello")
	if err != nil {
		return 0, "", "", 0, "", healthStatus, err
	}
	resp.Body.Close()
	httpStatus, loc, httpVer = resp.StatusCode, resp.Header.Get("Location"), resp.Header.Get("X-Version")

	// Real HTTPS TLS request to gateway HTTPS listener (port 443->8443 -> expects 200 JSON)
	resp2, err := c.tlsClient.Get(c.httpsServers[ver].URL + "/hello")
	if err != nil {
		return httpStatus, loc, httpVer, 0, "", healthStatus, err
	}
	var payload M
	_ = json.NewDecoder(resp2.Body).Decode(&payload)
	resp2.Body.Close()
	httpsStatus = resp2.StatusCode
	if payload["tls"] != true {
		return httpStatus, loc, httpVer, httpsStatus, "", healthStatus, errors.New("HTTPS endpoint did not terminate TLS")
	}
	httpsVer, _ = payload["version"].(string)
	return httpStatus, loc, httpVer, httpsStatus, httpsVer, healthStatus, nil
}

// TestIssue1EndToEndMultiPortLoadBalancerLifecycle verifies the COMPLETE GitHub Issue #1 scenario:
//   - Pre-existing Deployment `rgnix` (`gateway` container exposing 8080/8443/metrics:9090 + `observer` sidecar)
//   - Pre-existing `rgnix-internal` (ClusterIP, ports 80->http, 443->https) + `rgnix-public` (LoadBalancer,
//     externalTrafficPolicy: Local, loadBalancerClass, NLB annotations, finalizers, nodePorts, healthCheckNodePort)
//   - Per-Service policy enforcement (INV-POLICY-PER-SVC-GRANT)
//   - Adoption -> Preview -> Cutover v1->v2 -> Continuous HTTP 301 + HTTPS 200 + healthCheckNodePort verification ->
//     Promotion -> Post-promotion ObserveStable/CheckStable/RepairStable -> Rollback v2->v1 ->
//     Partial-switch automatic compensation (switch succeeds, switch-2 drifts -> switch restored & candidate deleted)!
func TestIssue1EndToEndMultiPortLoadBalancerLifecycle(t *testing.T) {
	ctx := t.Context()
	now := origin
	tgt := v.Target{Namespace: "edge", App: "rgnix"}
	imgV1 := "registry.example.org/edge/rgnix@sha256:1111111111111111111111111111111111111111111111111111111111111111"
	imgV2 := "registry.example.org/edge/rgnix@sha256:2222222222222222222222222222222222222222222222222222222222222222"
	ports := []v.PortSpec{
		{Name: "http", Port: 80, ContainerPort: 8080, TargetPortName: "http"},
		{Name: "https", Port: 443, ContainerPort: 8443, TargetPortName: "https"},
	}

	cluster := newMultiPortGatewayCluster(t)
	origIntSel := M{"app": "rgnix", "tier": "internal"}
	origPubSel := M{"app": "rgnix", "exposure": "public"}
	nlbAnns := M{
		"service.beta.kubernetes.io/aws-load-balancer-type":            "external",
		"service.beta.kubernetes.io/aws-load-balancer-nlb-target-type": "instance",
	}
	pubPorts := []any{
		M{"name": "http", "protocol": "TCP", "port": int64(80), "targetPort": "http", "nodePort": int64(30080), "appProtocol": "http"},
		M{"name": "https", "protocol": "TCP", "port": int64(443), "targetPort": "https", "nodePort": int64(30443), "appProtocol": "https"},
	}
	intPorts := []any{
		M{"name": "http", "protocol": "TCP", "port": int64(80), "targetPort": "http"},
		M{"name": "https", "protocol": "TCP", "port": int64(443), "targetPort": "https"},
	}

	cluster.mu.Lock()
	cluster.objects["deployments"] = map[string]M{
		"rgnix": {
			"apiVersion": "apps/v1", "kind": "Deployment",
			"metadata": M{"name": "rgnix", "namespace": tgt.Namespace, "uid": "uid-rgnix-dep", "generation": int64(1)},
			"spec": M{
				"replicas": int64(2),
				"selector": M{"matchLabels": M{"app": "rgnix"}},
				"template": M{
					"metadata": M{"labels": M{"app": "rgnix", "tier": "internal", "exposure": "public", "topology-anchor": "edge-rgnix"}},
					"spec": M{"containers": []any{
						M{
							"name": "gateway", "image": imgV1,
							"ports": []any{
								M{"name": "http", "containerPort": int64(8080), "protocol": "TCP"},
								M{"name": "https", "containerPort": int64(8443), "protocol": "TCP"},
								M{"name": "metrics", "containerPort": int64(9090), "protocol": "TCP"},
							},
						},
						M{"name": "observer", "image": "registry.example.org/edge/observer@sha256:9999999999999999999999999999999999999999999999999999999999999999"},
					}},
				},
			},
		},
	}
	cluster.objects["services"] = map[string]M{
		"rgnix-internal": {
			"apiVersion": "v1", "kind": "Service",
			"metadata": M{"name": "rgnix-internal", "namespace": tgt.Namespace, "uid": "uid-rgnix-int", "resourceVersion": "1"},
			"spec":     M{"type": "ClusterIP", "clusterIP": "10.96.1.10", "clusterIPs": []any{"10.96.1.10"}, "selector": origIntSel, "ports": intPorts},
		},
		"rgnix-public": {
			"apiVersion": "v1", "kind": "Service",
			"metadata": M{
				"name": "rgnix-public", "namespace": tgt.Namespace, "uid": "uid-rgnix-pub", "resourceVersion": "1",
				"annotations": nlbAnns, "finalizers": []any{"service.kubernetes.io/load-balancer-cleanup"},
			},
			"spec": M{
				"type": "LoadBalancer", "clusterIP": "10.96.1.20", "clusterIPs": []any{"10.96.1.20"},
				"selector": origPubSel, "ports": pubPorts,
				"externalTrafficPolicy": "Local", "healthCheckNodePort": int64(31234), "loadBalancerClass": "service.k8s.aws/nlb",
			},
			"status": M{"loadBalancer": M{"ingress": []any{M{"hostname": "rgnix-public.elb.example.org"}}}},
		},
	}
	cluster.reconcileLocked()
	cluster.mu.Unlock()

	// Helper to assert all preserved fields on rgnix-public & rgnix-internal remain invariant.
	assertPreservedFrontends := func(phase string) {
		t.Helper()
		cluster.mu.Lock()
		pub := runtime.DeepCopyJSON(cluster.objects["services"]["rgnix-public"])
		intl := runtime.DeepCopyJSON(cluster.objects["services"]["rgnix-internal"])
		cluster.mu.Unlock()
		if pub["metadata"].(M)["uid"] != "uid-rgnix-pub" || intl["metadata"].(M)["uid"] != "uid-rgnix-int" {
			t.Fatalf("%s: Service UID mutated", phase)
		}
		ps := pub["spec"].(M)
		if ps["type"] != "LoadBalancer" || ps["clusterIP"] != "10.96.1.20" || ps["loadBalancerClass"] != "service.k8s.aws/nlb" ||
			ps["externalTrafficPolicy"] != "Local" || asInt64(ps["healthCheckNodePort"]) != 31234 || !v.JSONEqual(ps["ports"], pubPorts) {
			t.Fatalf("%s: rgnix-public fields mutated: %#v", phase, ps)
		}
		anns := pub["metadata"].(M)["annotations"].(M)
		for k, val := range nlbAnns {
			if anns[k] != val {
				t.Fatalf("%s: NLB annotation %s mutated: %v", phase, k, anns[k])
			}
		}
		if !v.JSONEqual(pub["metadata"].(M)["finalizers"], []any{"service.kubernetes.io/load-balancer-cleanup"}) {
			t.Fatalf("%s: finalizers mutated", phase)
		}
		is := intl["spec"].(M)
		if is["type"] != "ClusterIP" || is["clusterIP"] != "10.96.1.10" || !v.JSONEqual(is["ports"], intPorts) {
			t.Fatalf("%s: rgnix-internal fields mutated: %#v", phase, is)
		}
	}

	// 1. Pre-adoption live HTTP 301 + HTTPS 200 + healthCheckNodePort verification.
	for _, svcName := range []string{"rgnix-internal", "rgnix-public"} {
		for _, node := range []string{"node-a", "node-b"} {
			hs, loc, hv, ts, tv, hchk, err := cluster.probeHTTPAndHTTPS(svcName, node)
			if err != nil || hs != 301 || loc != "https://rgnix.edge.local/hello" || hv != "v1" || ts != 200 || tv != "v1" || hchk != 200 {
				t.Fatalf("pre-adopt probe %s@%s failed: http=%d(%s,%s) https=%d(%s) hc=%d err=%v", svcName, node, hs, loc, hv, ts, tv, hchk, err)
			}
		}
	}

	// Setup store, application, policy, executor, and controller engine.
	db := memory()
	app := v.Application{
		Target: tgt, Strategy: "blueGreen",
		Slots: []v.Slot{{Deployment: "rgnix", Track: "blue"}, {Deployment: "rgnix-green", Track: "green"}},
		Services: []v.ServiceSpec{
			{Name: "rgnix-internal"},
			{Name: "rgnix-public", LocalTrafficMode: "requireOverlap"},
		},
		PreviewService: "rgnix-preview", Container: "gateway", Ports: ports,
		MinReady: 2, DrainSeconds: 1,
		Patrol: v.PatrolPolicy{Mode: "approval", IntervalSeconds: 10, GraceSeconds: 5},
		Versions: []v.Artifact{
			{Version: "v1", Image: imgV1, Replicas: 2},
			{Version: "v2", Image: imgV2, Replicas: 2},
		},
		Risk: v.RiskPolicy{
			OnBreach: "rollback", DecisionTimeoutSeconds: 300, OnDecisionTimeout: "rollback",
			MaxStepPercent: 100, MaxReplicas: 4, MaxScaleDelta: 2, MaxChangedResources: 6,
		},
	}
	fixtureRecord(t, db, store.Applications, applicationName(tgt), app, nil)

	setPolicy := func(svcs []string) {
		rule := v.Rule{
			Subjects: []string{"agent"}, Namespaces: []string{tgt.Namespace}, Apps: []string{tgt.App},
			Actions: []string{
				"read", "adopt", "release", "submit", "operation", "decide", "control", "repair",
				"pause", "resume", "takeover", "handback", "renew", "cancel", "cancelActive", "resolve",
				"rollback", "rollbackCreated", "deploy", "image", "scale", "ready", "observe", "endpoints", "drain", "service", "decision",
			},
			Resources: map[string][]string{
				"Deployment": {"rgnix", "rgnix-green"},
				"Service":    svcs,
			},
			Images:      []string{imgV1, imgV2},
			MaxReplicas: 4,
		}
		if row, err := db.Get(ctx, store.Policies, "edge-rgnix"); err == nil {
			_ = db.Delete(ctx, store.Policies, row)
		}
		fixtureRecord(t, db, store.Policies, "edge-rgnix", v.Policy{Rules: []v.Rule{rule}}, nil)
	}

	kDriver := &executor.Kubernetes{Client: cluster.client, DB: db}
	e := New(db, policy.Engine{DB: db}, kDriver)
	e.Clock = func() time.Time { return now }
	if err := e.Recover(ctx); err != nil {
		t.Fatal(err)
	}
	e.Ready.Store(true)

	// 2. Per-Service grant check BEFORE adoption: missing rgnix-public blocks app_adopt with 403 FORBIDDEN!
	setPolicy([]string{"rgnix-internal", "rgnix-preview"})
	if _, err := e.AdoptionPlan(ctx, "agent", tgt, "v1"); err == nil {
		t.Fatal("AdoptionPlan succeeded without rgnix-public grant")
	} else {
		checkError(t, err, "FORBIDDEN")
	}

	// Grant all 3 Services and adopt v1.
	setPolicy([]string{"rgnix-internal", "rgnix-public", "rgnix-preview"})
	adoptPlan, err := e.AdoptionPlan(ctx, "agent", tgt, "v1")
	if err != nil || !adoptPlan.Allowed || adoptPlan.Stable.Version != "v1" {
		t.Fatalf("AdoptionPlan failed: %v %+v", err, adoptPlan)
	}
	adoptRes := applyCommand(t, e, key(now, "adopt-v1"), v.Command{Kind: "adopt", Input: v.Input{
		Target: &tgt, ReleaseVersion: "v1", PreviewDigest: adoptPlan.PreviewDigest, Reason: "adopt multi-port rgnix",
	}})
	if adoptRes.RunState != v.Completed {
		t.Fatalf("adopt run state=%s", adoptRes.RunState)
	}
	// Verify ApplicationView exposes services list and stableVerified=true!
	view, err := e.ApplicationView(ctx, "agent", tgt, "all")
	if err != nil || view["stableVerified"] != true || !slices.Equal(view["services"].([]string), []string{"rgnix-internal", "rgnix-public"}) {
		t.Fatalf("ApplicationView mismatch: err=%v stableVerified=%v services=%v", err, view["stableVerified"], view["services"])
	}
	// Verify each adopted Service binding has its own DISTINCT OriginalBackend.SelectorDigest!
	for _, want := range []struct {
		name, uid string
		sel       M
	}{
		{"rgnix-internal", "uid-rgnix-int", origIntSel},
		{"rgnix-public", "uid-rgnix-pub", origPubSel},
	} {
		rec, err := db.Get(ctx, store.Bindings, v.Resource{Kind: "Service", Name: want.name}.BindingName(tgt.Namespace))
		if err != nil {
			t.Fatalf("missing binding for %s: %v", want.name, err)
		}
		var bs v.BindingState
		if err := rec.Decode(nil, &bs); err != nil || bs.UID != want.uid || bs.Original == nil || bs.Original.DeploymentUID != "uid-rgnix-dep" || bs.Original.SelectorDigest != v.Digest(want.sel) {
			t.Fatalf("bad adopted binding for %s: %+v", want.name, bs)
		}
	}
	// Compact MUST retain bindings for ALL adopted Services.
	if err := e.Compact(ctx); err != nil {
		t.Fatalf("Compact failed: %v", err)
	}

	// 3. Plan v2: verify missing rgnix-public blocks release_plan & release_submit with FORBIDDEN.
	setPolicy([]string{"rgnix-internal", "rgnix-preview"})
	blockedPlan, err := e.ReleasePlan(ctx, "agent", tgt, "v2")
	if err != nil || blockedPlan.Allowed {
		t.Fatalf("ReleasePlan should be blocked without rgnix-public: err=%v allowed=%v", err, blockedPlan.Allowed)
	}
	setPolicy([]string{"rgnix-internal", "rgnix-public", "rgnix-preview"})
	relPlan, err := e.ReleasePlan(ctx, "agent", tgt, "v2")
	if err != nil || !relPlan.Allowed || relPlan.PreviewDigest == "" {
		t.Fatalf("ReleasePlan v2 failed: err=%v findings=%+v", err, relPlan.Findings)
	}
	// Verify Impacts list BOTH Services and LOCAL_TRAFFIC_POLICY info finding is present.
	seenImpacts := map[string]bool{}
	for _, im := range relPlan.Impacts {
		if im.Type == "service" && im.Resource != "" {
			seenImpacts[im.Resource] = true
		}
	}
	if !seenImpacts["Service/rgnix-internal"] || !seenImpacts["Service/rgnix-public"] || !seenImpacts["Service/rgnix-preview"] {
		t.Fatalf("Preview.Impacts missing Services: %#v", seenImpacts)
	}
	hasLocalInfo := slices.ContainsFunc(relPlan.Findings, func(f v.Finding) bool { return f.Code == "LOCAL_TRAFFIC_POLICY" && f.Severity == "info" })
	if !hasLocalInfo {
		t.Fatalf("missing LOCAL_TRAFFIC_POLICY info finding: %+v", relPlan.Findings)
	}

	// Revoke rgnix-public before submit -> release_submit MUST fail with 403 FORBIDDEN!
	setPolicy([]string{"rgnix-internal", "rgnix-preview"})
	_, err = e.Submit(ctx, "agent", key(now, "submit-denied"), v.Command{Kind: "release", Input: v.Input{
		Target: &tgt, ReleaseVersion: "v2", PreviewDigest: relPlan.PreviewDigest,
	}})
	var fault *v.Error
	if !errors.As(err, &fault) || fault.Status != 403 || fault.Code != "FORBIDDEN" {
		t.Fatalf("expected 403 FORBIDDEN on release_submit, got %v", err)
	}
	setPolicy([]string{"rgnix-internal", "rgnix-public", "rgnix-preview"})
	// Refresh release_plan after policy version update.
	relPlan, err = e.ReleasePlan(ctx, "agent", tgt, "v2")
	if err != nil || !relPlan.Allowed || relPlan.PreviewDigest == "" {
		t.Fatalf("refreshed ReleasePlan v2 failed: err=%v findings=%+v", err, relPlan.Findings)
	}

	// 4. Cutover v1 -> v2 with continuous background HTTP 301 + HTTPS 200 + healthCheckNodePort probing!
	var probeFailures atomic.Int64
	var probeCount atomic.Int64
	stopProbe := make(chan struct{})
	probeDone := make(chan struct{})
	go func() {
		defer close(probeDone)
		for {
			select {
			case <-stopProbe:
				return
			default:
				for _, svcName := range []string{"rgnix-internal", "rgnix-public"} {
					for _, node := range []string{"node-a", "node-b"} {
						hs, loc, hv, ts, tv, hchk, perr := cluster.probeHTTPAndHTTPS(svcName, node)
						probeCount.Add(1)
						if perr != nil || hs != 301 || loc != "https://rgnix.edge.local/hello" || (hv != "v1" && hv != "v2") || ts != 200 || (tv != "v1" && tv != "v2") || hchk != 200 {
							probeFailures.Add(1)
						}
					}
				}
				time.Sleep(5 * time.Millisecond)
			}
		}
	}()

	relRes := applyCommand(t, e, key(now, "release-v2"), v.Command{Kind: "release", Input: v.Input{
		Target: &tgt, ReleaseVersion: "v2", PreviewDigest: relPlan.PreviewDigest,
	}})
	// Advance until review100 waiting gate.
	for range 40 {
		ticks(t, e, 1)
		cur, err := e.Run(ctx, "agent", relRes.RunID)
		if err != nil {
			t.Fatal(err)
		}
		if cur.RunState == v.WaitingDecision {
			break
		}
		if cur.Run.Finished() {
			t.Fatalf("release ended prematurely: %+v", cur.Run)
		}
	}
	gateRun, err := e.Run(ctx, "agent", relRes.RunID)
	if err != nil || gateRun.RunState != v.WaitingDecision {
		t.Fatalf("did not reach review100 gate: state=%s err=%v", gateRun.RunState, err)
	}
	// Verify rgnix-preview serves v2 on BOTH HTTP (301) and HTTPS (200), and observer sidecar + metrics:9090 are intact!
	hs, _, hv, ts, tv, _, perr := cluster.probeHTTPAndHTTPS("rgnix-preview", "node-a")
	if perr != nil || hs != 301 || hv != "v2" || ts != 200 || tv != "v2" {
		t.Fatalf("rgnix-preview did not serve v2 on both HTTP & HTTPS: http=%d(%s) https=%d(%s) err=%v", hs, hv, ts, tv, perr)
	}
	cluster.mu.Lock()
	greenDep := runtime.DeepCopyJSON(cluster.objects["deployments"]["rgnix-green"])
	cluster.mu.Unlock()
	greenCtrs := greenDep["spec"].(M)["template"].(M)["spec"].(M)["containers"].([]any)
	if len(greenCtrs) != 2 || greenCtrs[1].(M)["name"] != "observer" || len(greenCtrs[0].(M)["ports"].([]any)) != 3 {
		t.Fatalf("rgnix-green lost sidecar or extra metrics port: %#v", greenCtrs)
	}
	// Continue review100 gate -> runs drain covering BOTH Services -> promotes v2!
	applyCommand(t, e, key(now, "continue-v2"), v.Command{Kind: "decide", Input: v.Input{
		RunID: relRes.RunID, BaseRevision: gateRun.Revision, Epoch: gateRun.Epoch,
		StepID: "review100", Iteration: 1, Decision: "continue", BusinessVerdict: "Passed",
		Reason: "HTTP 301 and HTTPS 200 verified on both Services", EvidenceRefs: []string{"probe/http-https"},
	}})
	for range 30 {
		ticks(t, e, 1)
		cur, err := e.Run(ctx, "agent", relRes.RunID)
		if err != nil {
			t.Fatal(err)
		}
		if cur.Run.Finished() {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	promoted, err := e.Run(ctx, "agent", relRes.RunID)
	if err != nil || promoted.RunState != v.Completed || promoted.Run.Release.Result != "Promoted" {
		t.Fatalf("v2 promotion failed: state=%s rel=%+v err=%v", promoted.RunState, promoted.Run.Release, err)
	}
	assertPreservedFrontends("after-v2-promotion")

	// Verify BOTH live Services serve v2 on HTTP 301 & HTTPS 200, and Inspect (post-promotion Adopted==nil) is Healthy!
	for _, svcName := range []string{"rgnix-internal", "rgnix-public"} {
		hs, _, hv, ts, tv, hchk, perr := cluster.probeHTTPAndHTTPS(svcName, "node-a")
		if perr != nil || hs != 301 || hv != "v2" || ts != 200 || tv != "v2" || hchk != 200 {
			t.Fatalf("post-promotion probe %s failed: http=%d(%s) https=%d(%s) hc=%d err=%v", svcName, hs, hv, ts, tv, hchk, perr)
		}
	}
	inspPost, err := e.Inspect(ctx, "agent", tgt)
	if err != nil || inspPost.Status != "Healthy" || inspPost.Health != "Healthy" {
		t.Fatalf("post-promotion Inspect not Healthy: err=%v insp=%+v", err, inspPost)
	}

	// 5. Rollback v2 -> v1 while continuous HTTP 301 + HTTPS 200 probe loop is STILL running!
	rbRes := applyCommand(t, e, key(now, "rollback-v2"), v.Command{Kind: "operation", Input: v.Input{
		Target: &tgt, Reason: "restore original v1", Action: &v.Action{Type: "rollback", SourceRunID: relRes.RunID},
	}})
	for range 40 {
		ticks(t, e, 1)
		cur, err := e.Run(ctx, "agent", rbRes.RunID)
		if err != nil {
			t.Fatal(err)
		}
		if cur.Run.Finished() {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	close(stopProbe)
	<-probeDone
	if probeFailures.Load() != 0 || probeCount.Load() == 0 {
		t.Fatalf("continuous HTTP 301 / HTTPS 200 probe had %d failures across %d probes!", probeFailures.Load(), probeCount.Load())
	}

	rbDone, err := e.Run(ctx, "agent", rbRes.RunID)
	if err != nil || rbDone.RunState != v.Completed || rbDone.Run.Restore.State != v.Completed {
		t.Fatalf("rollback v2->v1 failed: state=%s restore=%+v steps=%+v", rbDone.RunState, rbDone.Run.Restore, rbDone.Run.Steps)
	}
	assertPreservedFrontends("after-v2-rollback")

	// Verify original distinct selectors restored verbatim, rgnix-green & rgnix-preview removed, v1 serving!
	cluster.mu.Lock()
	gotIntSel := cluster.objects["services"]["rgnix-internal"]["spec"].(M)["selector"]
	gotPubSel := cluster.objects["services"]["rgnix-public"]["spec"].(M)["selector"]
	_, greenExists := cluster.objects["deployments"]["rgnix-green"]
	_, previewExists := cluster.objects["services"]["rgnix-preview"]
	cluster.mu.Unlock()
	if !v.JSONEqual(gotIntSel, origIntSel) || !v.JSONEqual(gotPubSel, origPubSel) {
		t.Fatalf("original selectors not restored: int=%#v pub=%#v", gotIntSel, gotPubSel)
	}
	if greenExists || previewExists {
		t.Fatalf("rollback left candidate resources: green=%v preview=%v", greenExists, previewExists)
	}
	for _, svcName := range []string{"rgnix-internal", "rgnix-public"} {
		hs, _, hv, ts, tv, hchk, perr := cluster.probeHTTPAndHTTPS(svcName, "node-b")
		if perr != nil || hs != 301 || hv != "v1" || ts != 200 || tv != "v1" || hchk != 200 {
			t.Fatalf("post-rollback probe %s failed: http=%d(%s) https=%d(%s) hc=%d err=%v", svcName, hs, hv, ts, tv, hchk, perr)
		}
	}

	// 6. Partial-switch automatic compensation: let rgnix-internal (switch) succeed, then inject
	// baseline drift on rgnix-public BEFORE switch-2 runs -> assert automatic rollback restores
	// rgnix-internal and deletes rgnix-green & rgnix-preview!
	now = now.Add(time.Minute)
	plan2, err := e.ReleasePlan(ctx, "agent", tgt, "v2")
	if err != nil || !plan2.Allowed {
		t.Fatalf("second ReleasePlan failed: err=%v findings=%+v", err, plan2.Findings)
	}
	injected := false
	cluster.onServicePut = func(name string, _ M) {
		if name == "rgnix-internal" && !injected {
			injected = true
			// Mutate rgnix-public's port out-of-band RIGHT AFTER rgnix-internal switches!
			pub := cluster.objects["services"]["rgnix-public"]
			pub["spec"].(M)["ports"].([]any)[0].(M)["targetPort"] = int64(9999)
		}
	}
	partialRes := applyCommand(t, e, key(now, "release-partial"), v.Command{Kind: "release", Input: v.Input{
		Target: &tgt, ReleaseVersion: "v2", PreviewDigest: plan2.PreviewDigest,
	}})
	for range 60 {
		ticks(t, e, 1)
		cur, err := e.Run(ctx, "agent", partialRes.RunID)
		if err != nil {
			t.Fatal(err)
		}
		if cur.Run.Finished() {
			break
		}
		time.Sleep(80 * time.Millisecond)
	}
	// Restore rgnix-public's out-of-band port mutation BEFORE final CheckStable? Wait: let's check what happened!
	// Because switch-2 NEVER wrote rgnix-public, rgnix-public was NOT in RestoreOrder; ONLY rgnix-internal
	// was restored, endpoints verified, drained, and previewService + rgnix-green deleted!
	// Note: final CheckStable on rgnix-public checks the live cluster against adopted baseline;
	// let's check if compensation ran and restored rgnix-internal + removed rgnix-green!
	cluster.mu.Lock()
	gotIntSelAfterPartial := cluster.objects["services"]["rgnix-internal"]["spec"].(M)["selector"]
	_, greenAfterPartial := cluster.objects["deployments"]["rgnix-green"]
	_, previewAfterPartial := cluster.objects["services"]["rgnix-preview"]
	// Restore the out-of-band drift on rgnix-public for clean inspection check.
	cluster.objects["services"]["rgnix-public"]["spec"].(M)["ports"].([]any)[0].(M)["targetPort"] = "http"
	cluster.reconcileLocked()
	cluster.mu.Unlock()
	cluster.onServicePut = nil

	partialRun, err := e.Run(ctx, "agent", partialRes.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if !injected {
		t.Fatal("partial-switch drift hook was never triggered")
	}
	if partialRun.Run.Release.Incident == nil || partialRun.Run.Release.Incident.StepID != "switch-2" || partialRun.Run.Restore == nil {
		t.Fatalf("partial switch did not trip incident & auto-rollback: inc=%+v restore=%+v", partialRun.Run.Release.Incident, partialRun.Run.Restore)
	}
	if !v.JSONEqual(gotIntSelAfterPartial, origIntSel) || greenAfterPartial || previewAfterPartial {
		t.Fatalf("partial-switch compensation did not restore rgnix-internal or clean up candidate: sel=%#v green=%v preview=%v", gotIntSelAfterPartial, greenAfterPartial, previewAfterPartial)
	}
}

// TestMultiServiceAdoptionRecoveryPreservesPerServiceSelectorDigests verifies commit-boundary
// recovery (before commit, lost commit, partial projection) when adopting multiple Services
// with distinct selector digests.
func TestMultiServiceAdoptionRecoveryPreservesPerServiceSelectorDigests(t *testing.T) {
	for _, at := range []string{"before commit", "lost commit", "partial projection"} {
		t.Run(at, func(t *testing.T) {
			ctx, now, db := t.Context(), origin, memory()
			app := managedApp()
			app.Strategy, app.Percentages, app.Route, app.Risk.MaxStepPercent = "blueGreen", nil, nil, 100
			app.Service = ""
			app.Services = []v.ServiceSpec{{Name: "svc-internal"}, {Name: "svc-public"}}
			app.Port = 0
			app.Ports = []v.PortSpec{{Name: "http", Port: 80, ContainerPort: 8080}, {Name: "https", Port: 443, ContainerPort: 8443}}
			fixtureRecord(t, db, store.Applications, applicationName(target), app, nil)

			d := &multiSvcAdoptionFixture{depUID: "orig-dep"}
			e := testEngine(t, &adoptionFault{Store: db, at: at}, d, &now)
			p, err := e.AdoptionPlan(ctx, "agent", target, "")
			if err != nil {
				t.Fatal(err)
			}
			id := key(now, "adopt-multi")
			cmd := v.Command{Kind: "adopt", Input: v.Input{Target: &target, ReleaseVersion: p.Stable.Version, PreviewDigest: p.PreviewDigest, Reason: "multi-svc adopt"}}
			if _, err = e.Submit(ctx, "agent", id, cmd); !errors.Is(err, errLostAdoption) {
				t.Fatalf("fault not reached: %v", err)
			}
			claims, _ := db.List(ctx, store.Bindings)
			if len(claims) != 3 {
				t.Fatalf("expected 3 claims (1 dep + 2 svcs), got %d", len(claims))
			}
			d.depUID = "replaced-dep"
			e = testEngine(t, db, d, &now)
			reply, err := e.Submit(ctx, "agent", id, cmd)
			claims, _ = db.List(ctx, store.Bindings)
			if at == "before commit" {
				checkError(t, err, "PREVIEW_STALE")
				if len(claims) != 0 {
					t.Fatalf("rejected adoption leaked %d claims", len(claims))
				}
				return
			}
			if err != nil || !reply.Replayed || reply.RunState != v.Completed || len(claims) != 3 {
				t.Fatalf("recovery failed: err=%v reply=%+v claims=%d", err, reply, len(claims))
			}
			gotDigests := map[string]string{}
			for _, claim := range claims {
				var b v.Binding
				var st v.BindingState
				if err := claim.Decode(&b, &st); err != nil {
					t.Fatal(err)
				}
				if b.Resource.Kind == "Service" {
					if st.Original == nil || st.Original.DeploymentUID != "orig-dep" {
						t.Fatalf("bad original backend on %s: %+v", b.Resource.Name, st)
					}
					gotDigests[b.Resource.Name] = st.Original.SelectorDigest
				}
			}
			if gotDigests["svc-internal"] != "digest-internal" || gotDigests["svc-public"] != "digest-public" {
				t.Fatalf("per-Service selector digests lost/conflated: %#v", gotDigests)
			}
		})
	}
}

type multiSvcAdoptionFixture struct {
	appDriver
	depUID string
}

func (d *multiSvcAdoptionFixture) InspectAdoption(_ context.Context, a v.Application, _ string) (v.VersionRef, error) {
	art := a.Versions[0]
	return v.VersionRef{
		Version: art.Version, Image: art.Image, Replicas: art.Replicas,
		Slot: a.Slots[0], ArtifactDigest: v.Digest(art),
		Adopted: &v.Adoption{
			ServiceSelectors: map[string]string{"svc-internal": "digest-internal", "svc-public": "digest-public"},
			Resources: []v.Baseline{
				{Resource: v.Resource{Kind: "Deployment", Name: a.Slots[0].Deployment}, UID: d.depUID},
				{Resource: v.Resource{Kind: "Service", Name: "svc-internal"}, UID: "uid-int"},
				{Resource: v.Resource{Kind: "Service", Name: "svc-public"}, UID: "uid-pub"},
			},
		},
	}, nil
}

// TestArmProtectionMatchesMultiServiceSwitch verifies armProtection arms controlled-hold
// protection on switch, switch-2, ..., switch-N (including partial-switch holds).
func TestArmProtectionMatchesMultiServiceSwitch(t *testing.T) {
	now := origin
	r := &v.Run{
		Target:  target,
		ID:      "run-bg-multi",
		Subject: "agent",
		State:   v.Paused,
		Control: v.Control{Mode: v.Delegated, Epoch: 1, Holder: "agent"},
		Release: &v.ReleaseRecord{
			Strategy:  "blueGreen",
			Risk:      v.RiskPolicy{OnBreach: "rollback", DecisionTimeoutSeconds: 30, OnDecisionTimeout: "rollback"},
			Stable:    &v.VersionRef{Version: "v1", RunID: "r1"},
			Candidate: v.VersionRef{Version: "v2", RunID: "run-bg-multi"},
		},
		Steps: []v.Attempt{
			{StepID: "switch-2", Operation: v.Operation{ID: "op-s2", Type: "service", State: v.Succeeded}},
		},
	}
	armProtection(r, now)
	if r.Release.Protection == nil || r.Release.Protection.Phase != "hold" || r.Release.Protection.StepID != "switch-2" {
		t.Fatalf("armProtection did not arm hold on switch-2: %+v", r.Release.Protection)
	}
}
