package executor

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/store"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/rest"
)

type deploymentBinding struct{ store.Store }

func (deploymentBinding) Create(context.Context, string, string, any) (store.Record, error) {
	return store.Record{Status: json.RawMessage(`{"uid":"original"}`)}, nil
}

func TestDeploymentWriteConflict(t *testing.T) {
	for _, test := range []struct {
		name, state string
		writes      int32
	}{
		{"status", v.Succeeded, 2},
		{"marker", v.Failed, 1},
		{"spec", v.Failed, 1},
		{"replacement", v.Failed, 1},
		{"deleting", v.Failed, 1},
		{"persistent", v.Failed, 3},
		{"ambiguous", v.Unknown, 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			var writes atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				if r.Method == http.MethodGet {
					n := writes.Load()
					meta := M{"name": "orders", "uid": "original", "resourceVersion": fmt.Sprint(n + 1), "generation": 1}
					spec := M{"replicas": 2}
					if n > 0 {
						switch test.name {
						case "marker":
							meta["annotations"] = M{opAnnotation: "other"}
						case "spec":
							spec["minReadySeconds"] = 10
						case "replacement":
							meta["uid"] = "new"
						case "deleting":
							meta["deletionTimestamp"] = "2026-07-08T10:00:00Z"
						}
					}
					json.NewEncoder(w).Encode(M{"apiVersion": "apps/v1", "kind": "Deployment", "metadata": meta, "spec": spec, "status": M{"readyReplicas": n}})
					return
				}
				var sent obj
				n := writes.Add(1)
				if r.Method != http.MethodPut || json.NewDecoder(r.Body).Decode(&sent) != nil || sent.GetResourceVersion() != fmt.Sprint(n) || integer(&sent, "spec", "replicas") != 3 || token(&sent) != "op-1" || integer(&sent, "status", "readyReplicas") != int64(n-1) {
					t.Errorf("unexpected update %d: %s %#v", n, r.Method, sent)
				}
				if test.name == "ambiguous" {
					w.WriteHeader(http.StatusInternalServerError)
					return
				}
				if n == 1 || test.name == "persistent" {
					w.WriteHeader(http.StatusConflict)
					fmt.Fprint(w, `{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"Conflict","code":409}`)
					return
				}
				json.NewEncoder(w).Encode(&sent)
			}))
			defer server.Close()
			cl, err := dynamic.NewForConfig(&rest.Config{Host: server.URL, QPS: -1})
			if err != nil {
				t.Fatal(err)
			}
			k := Kubernetes{Client: cl, DB: deploymentBinding{}}
			task := Task{Target: v.Target{Namespace: "shop", App: "orders"}, Action: v.Action{Type: "scale", Name: "orders"}, Op: v.Operation{ID: "op-1", Change: &v.Change{
				Resource: v.Resource{Kind: "Deployment", Name: "orders"}, UID: "original", Marker: "op-1",
				Before: v.Patch{"replicas": int64(2)}, After: v.Patch{"replicas": int64(3)},
			}}}
			k.Execute(t.Context(), &task, false)
			if task.Op.State != test.state || writes.Load() != test.writes || (test.state == v.Failed && task.Op.Code != "RESOURCE_CONFLICT") {
				t.Fatalf("writes=%d state=%s code=%s", writes.Load(), task.Op.State, task.Op.Code)
			}
		})
	}
}
