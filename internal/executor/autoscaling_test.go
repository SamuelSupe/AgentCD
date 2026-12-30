package executor

import (
	"testing"

	v "agentcd/api/v1alpha1"
	c "agentcd/internal/contract"
)

func TestAutoscalingRejectsUnsafeTargetsAndLimits(t *testing.T) {
	target := v.Target{Namespace: "shop", App: "orders"}
	scaler := v.Autoscaling{Kind: v.HorizontalPodAutoscaler, Name: "orders"}
	live := mustUnstructured(M{"apiVersion": "autoscaling/v2", "kind": scaler.Kind, "metadata": M{"name": scaler.Name, "namespace": "shop", "uid": "uid-scaler"},
		"spec": M{"scaleTargetRef": M{"apiVersion": "apps/v1", "kind": "Deployment", "name": "blue"}, "minReplicas": int64(2), "maxReplicas": int64(8)}})
	for _, tc := range []struct {
		name, code string
		change     func(*obj)
	}{
		{"wrong target", "RESOURCE_DRIFT", func(o *obj) { mapAt(o, "spec", "scaleTargetRef")["name"] = "unmanaged" }},
		{"different workload kind", "RESOURCE_DRIFT", func(o *obj) { mapAt(o, "spec", "scaleTargetRef")["kind"] = "StatefulSet" }},
		{"zero capacity", "REPLICA_LIMIT", func(o *obj) { mapAt(o, "spec")["minReplicas"] = int64(0) }},
		{"outside risk ceiling", "REPLICA_LIMIT", func(o *obj) { mapAt(o, "spec")["maxReplicas"] = int64(9) }},
		{"operator owned HPA", "RESOURCE_DRIFT", func(o *obj) {
			mapAt(o, "metadata")["ownerReferences"] = []any{M{"kind": "ScaledObject", "name": "orders", "uid": "uid-so", "controller": true}}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			o := live.DeepCopy()
			tc.change(o)
			err := c.Try(func() { validateScaler(target, scaler, o, "blue", 2, 8) })
			if !isFault(err, tc.code) {
				t.Fatalf("accepted unsafe autoscaler: %v", err)
			}
		})
	}
}

func TestAutoscalingDoesNotClaimExistingDeploymentReplicas(t *testing.T) {
	target := v.Target{Namespace: "shop", App: "orders"}
	a := v.Action{Type: "deploy", Name: "green", Track: "green", Image: "shop:v2", Container: "app", Port: 8080, Replicas: new(2)}
	dep := initial(target, a)
	dep.SetUID("green-uid")
	dep.SetResourceVersion("3")
	apply(dep, "app", desired(dep, target, a, "", true, ""))
	mapAt(dep, "spec")["replicas"] = int64(4)
	task := &Task{Target: target, Action: a, Protect: &v.Availability{MinReady: 2}, Release: &v.ReleaseRecord{
		Autoscaling: &v.Autoscaling{Kind: v.HorizontalPodAutoscaler, Name: "orders"}, Risk: v.RiskPolicy{MaxReplicas: 4},
	}}
	for _, n := range []int64{1, 5} {
		unsafe := dep.DeepCopy()
		mapAt(unsafe, "spec")["replicas"] = n
		err := c.Try(func() { propose(task, a.Resource(), unsafe, false) })
		if !isFault(err, "REPLICA_LIMIT") {
			t.Fatalf("accepted a retained slot with %d replicas outside 2..4: %v", n, err)
		}
	}
	ch := propose(task, a.Resource(), dep, false)
	if ch.Before["replicas"] != nil || ch.After["replicas"] != nil {
		t.Fatalf("unexpected replica write: %+v", ch)
	}
	prior := changeDigest(dep, ch)
	mapAt(dep, "spec")["replicas"] = int64(3)
	if changeDigest(dep, ch) != prior {
		t.Fatal("external scale invalidated creation proof")
	}
	container(dep, "app", true)["image"] = "shop:other"
	if changeDigest(dep, ch) == prior {
		t.Fatal("image modification escaped drift detection")
	}
	task.Release.Autoscaling = nil
	fixed := propose(task, a.Resource(), dep, false)
	if fixed.Before["replicas"] != int64(3) || fixed.After["replicas"] != int64(2) {
		t.Fatalf("fixed-size behavior changed: %+v", fixed)
	}
}
