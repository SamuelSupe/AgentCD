package executor

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path"
	"strings"
	"testing"

	v "agentcd/api/v1alpha1"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/rest"
)

func environmentInventory(t *testing.T, objects map[string][]M, deny string) *Kubernetes {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || !strings.Contains(r.URL.Path, "/namespaces/shop/") {
			t.Errorf("unexpected inventory request: %s %s", r.Method, r.URL)
		}
		w.Header().Set("Content-Type", "application/json")
		resource := path.Base(r.URL.Path)
		items, installed := objects[resource]
		if resource == deny || resource == "scaledobjects" && !installed {
			code, reason := http.StatusNotFound, "NotFound"
			if resource == deny {
				code, reason = http.StatusForbidden, "Forbidden"
			}
			w.WriteHeader(code)
			json.NewEncoder(w).Encode(M{"apiVersion": "v1", "kind": "Status", "status": "Failure", "reason": reason, "code": code})
			return
		}
		if items == nil {
			items = []M{}
		}
		json.NewEncoder(w).Encode(M{"apiVersion": "v1", "kind": "List", "items": items})
	}))
	t.Cleanup(server.Close)
	cl, err := dynamic.NewForConfig(&rest.Config{Host: server.URL, QPS: -1})
	if err != nil {
		t.Fatal(err)
	}
	return &Kubernetes{Client: cl}
}

func TestEnvironmentUninstallChecksLiveScalerTargets(t *testing.T) {
	target := v.Target{Namespace: "shop", App: "orders"}
	items := []v.EnvironmentResource{
		{Resource: res("Deployment", "blue"), Operation: "delete", UID: "blue-uid"},
		{Resource: res("Deployment", "green"), Operation: "retain", UID: "green-uid"},
	}
	scaler := func(target, kind string) M {
		ref := M{"name": target}
		if kind != "" {
			ref["kind"] = kind
		}
		return M{"metadata": M{"name": "external"}, "spec": M{"scaleTargetRef": ref}}
	}
	for _, test := range []struct {
		name, resource, deny, fault string
		refs                        []M
	}{
		{"unmanaged HPA", "horizontalpodautoscalers", "", "AUTOSCALER_ACTIVE", []M{scaler("blue", "Deployment")}},
		{"implicit KEDA Deployment", "scaledobjects", "", "AUTOSCALER_ACTIVE", []M{scaler("blue", "")}},
		{"retained target and absent KEDA", "horizontalpodautoscalers", "", "", []M{scaler("green", "Deployment"), scaler("blue", "StatefulSet")}},
		{"unreadable KEDA", "", "scaledobjects", "FORBIDDEN", nil},
	} {
		t.Run(test.name, func(t *testing.T) {
			k := environmentInventory(t, map[string][]M{test.resource: test.refs}, test.deny)
			_, err := k.EnvironmentRetentions(t.Context(), target, items)
			if test.fault == "" && err != nil || test.fault != "" && !isFault(err, test.fault) {
				t.Fatalf("expected fault %q, got %v", test.fault, err)
			}
		})
	}
}

func TestEnvironmentRetainsSharedConfigAcrossDeploymentOwnership(t *testing.T) {
	target := v.Target{Namespace: "shop", App: "orders"}
	items := []v.EnvironmentResource{
		{Resource: res("Deployment", "blue"), Operation: "delete", UID: "blue-uid"},
		{Resource: res("Deployment", "green"), Operation: "retain", UID: "green-uid"},
	}
	for _, name := range []string{"private", "shared", "other", "orphaned", "unused"} {
		items = append(items, v.EnvironmentResource{Resource: res("ConfigMap", name), Operation: "delete", UID: name})
	}
	workload := func(kind, name, config, ownerKind, ownerName string) M {
		meta := M{"name": name, "uid": name + "-uid"}
		if ownerKind != "" {
			meta["ownerReferences"] = []any{M{"kind": ownerKind, "name": ownerName, "controller": true, "uid": ownerName + "-uid"}}
		}
		pod := M{"volumes": []any{M{"configMap": M{"name": config}}}}
		if kind != "Pod" {
			pod = M{"template": M{"spec": pod}}
		}
		return M{"kind": kind, "metadata": meta, "spec": pod}
	}
	objects := map[string][]M{
		"deployments": {workload("Deployment", "blue", "private", "", ""), workload("Deployment", "green", "shared", "", "")},
		"replicasets": {workload("ReplicaSet", "blue-rs", "private", "Deployment", "blue")},
		"pods":        {workload("Pod", "blue-pod", "private", "ReplicaSet", "blue-rs"), workload("Pod", "orphan", "orphaned", "ReplicaSet", "unknown")},
		"cronjobs": {{"kind": "CronJob", "spec": M{"jobTemplate": M{"spec": M{"template": M{"spec": M{
			"containers": []any{M{"envFrom": []any{M{"configMapRef": M{"name": "other"}}}}},
		}}}}}}},
	}
	k := environmentInventory(t, objects, "")
	keep, err := k.EnvironmentRetentions(t.Context(), target, items)
	if err != nil || len(keep) != 3 || !keep[res("ConfigMap", "shared")] || !keep[res("ConfigMap", "other")] || !keep[res("ConfigMap", "orphaned")] {
		t.Fatalf("unexpected ConfigMap retention: %v %v", keep, err)
	}
	items[0].UID = "earlier-incarnation"
	keep, err = k.EnvironmentRetentions(t.Context(), target, items)
	if err != nil || !keep[res("ConfigMap", "private")] {
		t.Fatalf("ignored replacement Deployment: %v %v", keep, err)
	}
	all, err := k.ConfigUsers(t.Context(), target)
	if err != nil || !all["private"] || !all["shared"] || !all["other"] {
		t.Fatalf("regular retention must still see all references: %v %v", all, err)
	}
	denied := environmentInventory(t, objects, "cronjobs")
	if _, err := denied.EnvironmentRetentions(t.Context(), target, items); !isFault(err, "FORBIDDEN") {
		t.Fatalf("unreadable config users: %v", err)
	}
}
