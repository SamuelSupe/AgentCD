package executor

import (
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	v "agentcd/api/v1alpha1"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/rest"
)

// The same GET result supplies the reported facts and drift check. A new
// inspection or a dispatch check must still notice an object replacement.
func TestInspectionAndDispatchUseSeparateReads(t *testing.T) {
	var reads atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/apis/apps/v1/namespaces/shop/deployments/orders":
			uid := "original"
			if reads.Add(1) > 1 {
				uid = "replacement"
			}
			fmt.Fprintf(w, `{"apiVersion":"apps/v1","kind":"Deployment","metadata":{"name":"orders","uid":"%s","generation":1},"spec":{"replicas":2},"status":{"observedGeneration":1,"replicas":2,"updatedReplicas":2,"availableReplicas":2}}`, uid)
		case "/apis/apps/v1/namespaces/shop/replicasets", "/api/v1/namespaces/shop/pods", "/api/v1/namespaces/shop/events":
			fmt.Fprint(w, `{"apiVersion":"v1","kind":"List","items":[]}`)
		default:
			t.Errorf("unexpected request: %s", r.URL)
			w.WriteHeader(500)
		}
	}))
	defer server.Close()
	cl, err := dynamic.NewForConfig(&rest.Config{Host: server.URL, QPS: -1})
	if err != nil {
		t.Fatal(err)
	}
	k := &Kubernetes{Client: cl}
	ctx := t.Context()
	target := v.Target{Namespace: "shop", App: "orders"}
	resource := v.Resource{Kind: "Deployment", Name: "orders"}
	bindings := []BoundResource{{Binding: v.Binding{Target: target, Resource: resource}, UID: "original"}}
	run := &v.Run{Target: target, Steps: []v.Attempt{{Operation: v.Operation{State: v.Succeeded, Change: &v.Change{
		Resource: resource, UID: "original", After: v.Patch{"replicas": int64(2)},
	}}}}}
	view, err := k.Observe(ctx, target, bindings)
	if err != nil {
		t.Fatal(err)
	}
	if err = view.Verify(ctx, run); err != nil || reads.Load() != 1 {
		t.Fatalf("verification refetched the workload: reads=%d err=%v", reads.Load(), err)
	}
	var fault *v.Error
	if err = k.Verify(ctx, run); !errors.As(err, &fault) || fault.Code != "RESOURCE_DRIFT" {
		t.Fatalf("fresh verification missed replacement: %v", err)
	}
	next, err := k.Observe(ctx, target, bindings)
	if err != nil {
		t.Fatal(err)
	}
	facts := next.Live().(M)["resources"].([]M)[0]
	if facts["uidChanged"] != true || facts["status"] != nil || reads.Load() != 3 {
		t.Fatal("reported an unowned workload", facts)
	}
	if err = next.Verify(ctx, run); !errors.As(err, &fault) || fault.Code != "RESOURCE_DRIFT" {
		t.Fatal(err)
	}
}

func TestAdoptionChecksAllSelectedPodOwners(t *testing.T) {
	pod := func(uid, name, set, ready string) string {
		return fmt.Sprintf(`{"metadata":{"uid":%q,"ownerReferences":[{"kind":"ReplicaSet","controller":true,"name":%q,"uid":%q}]},"status":{"conditions":[{"type":"Ready","status":%q}]}}`, uid, name, set, ready)
	}
	rs := func(name, uid, dep string) string {
		return fmt.Sprintf(`{"metadata":{"name":%q,"uid":%q,"ownerReferences":[{"kind":"Deployment","controller":true,"uid":%q}]}}`, name, uid, dep)
	}
	first, second := pod("one", "blue", "rs1", "True"), pod("two", "blue", "rs1", "True")
	blue, green := rs("blue", "rs1", "original"), rs("green", "rs2", "original")
	for _, tc := range []struct {
		name       string
		pods, sets []string
		selector   string
		ready      int
	}{
		{"single controller", []string{first, second}, []string{blue}, "metadata.name=blue", 2},
		{"no pods", nil, nil, "", 0},
		{"rolling update", []string{first, pod("two", "green", "rs2", "True")}, []string{blue, green}, "", 2},
		{"replacement with same name", []string{first}, []string{rs("blue", "new", "original")}, "metadata.name=blue", -1},
		{"other deployment", []string{first}, []string{rs("blue", "rs1", "foreign")}, "metadata.name=blue", -1},
		{"unready foreign pod", []string{first, pod("two", "green", "rs2", "False")}, []string{blue, rs("green", "rs2", "foreign")}, "", -1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var rsReads atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				switch r.URL.Path {
				case "/api/v1/namespaces/shop/pods":
					if r.URL.Query().Get("labelSelector") != "app=orders" {
						t.Errorf("unscoped Pod request: %s", r.URL)
					}
					fmt.Fprintf(w, `{"apiVersion":"v1","kind":"PodList","items":[%s]}`, strings.Join(tc.pods, ","))
				case "/apis/apps/v1/namespaces/shop/replicasets":
					rsReads.Add(1)
					if r.URL.Query().Get("fieldSelector") != tc.selector {
						t.Errorf("unexpected ReplicaSet request: %s", r.URL)
					}
					fmt.Fprintf(w, `{"apiVersion":"apps/v1","kind":"ReplicaSetList","items":[%s]}`, strings.Join(tc.sets, ","))
				default:
					t.Errorf("unexpected request: %s", r.URL)
					w.WriteHeader(500)
				}
			}))
			defer server.Close()
			cl, err := dynamic.NewForConfig(&rest.Config{Host: server.URL, QPS: -1})
			if err != nil {
				t.Fatal(err)
			}
			k := &Kubernetes{Client: cl}
			ready, err := k.podsForSelector(t.Context(), v.Target{Namespace: "shop", App: "orders"}, M{"app": "orders"}, "original")
			if reads := rsReads.Load(); reads > 1 || (reads == 0) != (len(tc.pods) == 0) {
				t.Errorf("%d ReplicaSet lists for %d Pods", reads, len(tc.pods))
			}
			if tc.ready < 0 {
				var fault *v.Error
				if !errors.As(err, &fault) || fault.Code != "FOREIGN_BACKEND" {
					t.Fatalf("foreign backend accepted: %v %v", ready, err)
				}
			} else if err != nil || len(ready) != tc.ready {
				t.Fatal(ready, err)
			}
		})
	}
}

func TestBootstrapRouteChecksAcceptanceAgainBeforeMonitoring(t *testing.T) {
	var reads atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		uid := "original"
		if reads.Add(1) > 1 {
			uid = "replacement"
		}
		fmt.Fprintf(w, `{"apiVersion":"gateway.networking.k8s.io/v1","kind":"HTTPRoute",
      "metadata":{"name":"entry","namespace":"shop","uid":%q,"generation":1},
      "spec":{"parentRefs":[{"name":"gw"}]},
      "status":{"parents":[{"parentRef":{"name":"gw"},"conditions":[
      {"type":"Accepted","status":"True","observedGeneration":1},
      {"type":"ResolvedRefs","status":"True","observedGeneration":1}]}]}}`, uid)
	}))
	defer server.Close()
	client, err := dynamic.NewForConfig(&rest.Config{Host: server.URL, QPS: -1})
	if err != nil {
		t.Fatal(err)
	}
	k := &Kubernetes{Client: client}
	task := &Task{Target: v.Target{Namespace: "shop", App: "orders"}, Action: v.Action{Type: "routeReady", Name: "entry"},
		Release: &v.ReleaseRecord{Strategy: "canary"}, Op: v.Operation{ObservedUID: "original"}}
	k.routeReady(t.Context(), task)
	if task.Op.Code != "RESOURCE_DRIFT" || task.Op.State != v.Failed {
		t.Fatalf("accepted a replaced route at bootstrap: %+v", task.Op)
	}
}
