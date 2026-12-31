package executor

import (
	"fmt"
	"testing"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/workflow"
)

func seedManagedSlot(f *issue1KubeMock, db *secPropStore, app v.Application, slot v.Slot, uidStr, image string, replicas int64, ready bool) {
	labels := M{appLabel: app.Target.App, trackLabel: slot.Track, instanceLabel: slot.Deployment}
	avail := replicas
	if !ready {
		avail = 0
	}
	f.put("deployments", slot.Deployment, M{
		"apiVersion": "apps/v1", "kind": "Deployment",
		"metadata": M{"name": slot.Deployment, "namespace": app.Target.Namespace, "uid": uidStr, "generation": int64(2), "resourceVersion": "1", "labels": M{appLabel: app.Target.App}},
		"spec": M{
			"replicas": replicas,
			"selector": M{"matchLabels": labels},
			"template": M{
				"metadata": M{"labels": labels},
				"spec": M{"containers": []any{M{
					"name":  app.Container,
					"image": image,
					"ports": []any{M{"name": "http", "containerPort": int64(app.Port), "protocol": "TCP"}},
				}}},
			},
		},
		"status": M{"observedGeneration": int64(2), "replicas": replicas, "updatedReplicas": replicas, "availableReplicas": avail},
	})
	db.seedBinding(app.Target, v.Resource{Kind: "Deployment", Name: slot.Deployment}, v.BindingState{UID: uidStr})
}

func seedOfficialService(f *issue1KubeMock, db *secPropStore, app v.Application, track, depUID string, replicas int) {
	sel := M{appLabel: app.Target.App, trackLabel: track}
	f.put("services", app.Service, M{
		"apiVersion": "v1", "kind": "Service",
		"metadata": M{"name": app.Service, "namespace": app.Target.Namespace, "uid": "uid-svc", "resourceVersion": "1", "labels": M{appLabel: app.Target.App}},
		"spec":     M{"type": "ClusterIP", "selector": sel, "ports": []any{M{"name": "http", "port": int64(app.Port), "targetPort": int64(app.Port), "protocol": "TCP"}}},
	})
	db.seedBinding(app.Target, v.Resource{Kind: "Service", Name: app.Service}, v.BindingState{UID: "uid-svc"})

	rsName := "rs-" + track
	depName := app.Slots[0].Deployment
	if track == app.Slots[1].Track {
		depName = app.Slots[1].Deployment
	}
	f.put("replicasets", rsName, makeRS(app.Target.Namespace, rsName, "rs-uid-"+track, depName, depUID))
	var endpoints []any
	for i := range replicas {
		name := fmt.Sprintf("pod-%s-%d", track, i)
		uidStr := "pod-uid-" + name
		podLabels := M{appLabel: app.Target.App, trackLabel: track, instanceLabel: depName}
		pod := makePod(app.Target.Namespace, name, uidStr, rsName, "rs-uid-"+track, "node-1", podLabels, true)
		pod["spec"].(M)["containers"] = sliceAt(&obj{Object: f.get("deployments", depName)}, "spec", "template", "spec", "containers")
		setReadyContainerStatuses(pod)
		pod["status"].(M)["podIP"] = fmt.Sprintf("10.1.0.%d", i+1)
		f.put("pods", name, pod)
		endpoints = append(endpoints, M{"conditions": M{"ready": true}, "addresses": []any{fmt.Sprintf("10.1.0.%d", i+1)}, "targetRef": M{"kind": "Pod", "name": name, "uid": uidStr}})
	}
	f.put("endpointslices", app.Service+"-eps", M{
		"apiVersion": "discovery.k8s.io/v1", "kind": "EndpointSlice",
		"metadata": M{
			"name": app.Service + "-eps", "namespace": app.Target.Namespace, "uid": "ep-" + app.Service, "resourceVersion": "1",
			"labels":          M{"kubernetes.io/service-name": app.Service},
			"ownerReferences": []any{M{"kind": "Service", "name": app.Service, "uid": "uid-svc", "controller": true}},
		},
		"ports":     []any{M{"name": "http", "port": int64(app.Port), "protocol": "TCP"}},
		"endpoints": endpoints,
	})
}

func TestScaleIdleSlotSafetyAndColdRollbackVerification(t *testing.T) {
	f := newIssue1KubeMock(t)
	db := newSecPropStore()
	app := v.Application{
		Target: v.Target{Namespace: "shop", App: "orders"}, Strategy: "blueGreen",
		Slots:   []v.Slot{{Deployment: "blue", Track: "blue"}, {Deployment: "green", Track: "green"}},
		Service: "orders", PreviewService: "orders-preview", Container: "app", Port: 8080,
		MinReady: 2, DrainSeconds: 3,
		Versions: []v.Artifact{{Version: "v1", Image: "shop:v1", Replicas: 2}, {Version: "v2", Image: "shop:v2", Replicas: 2}},
		Risk:     v.RiskPolicy{OnBreach: "rollback", MaxStepPercent: 100, MaxReplicas: 4, MaxScaleDelta: 2, MaxChangedResources: 5},
	}
	stable := v.VersionRef{Version: "v2", Image: "shop:v2", Replicas: 2, Slot: app.Slots[1], RunID: "run-v2"}
	seedManagedSlot(f, db, app, app.Slots[0], "uid-blue", "shop:v1", 2, true)
	seedManagedSlot(f, db, app, app.Slots[1], "uid-green", "shop:v2", 2, true)
	seedOfficialService(f, db, app, "green", "uid-green", 2)

	k := &Kubernetes{Client: f.client, DB: db}

	// Refuse scaling the active stable slot itself.
	if _, err := k.ScaleIdleSlot(t.Context(), app, stable, app.Slots[1], 0, "m1"); !isFault(err, "INVALID_SLOT") {
		t.Fatalf("expected INVALID_SLOT, got %v", err)
	}

	// Inspect and scale down idle slot blue -> 0.
	rep, exists, err := k.InspectIdleSlot(t.Context(), app, stable, app.Slots[0])
	if err != nil || !exists || rep != 2 {
		t.Fatalf("InspectIdleSlot got rep=%d exists=%v err=%v", rep, exists, err)
	}
	scaled, err := k.ScaleIdleSlot(t.Context(), app, stable, app.Slots[0], 0, "idle-scale-g2")
	if err != nil || !scaled {
		t.Fatalf("ScaleIdleSlot failed: scaled=%v err=%v", scaled, err)
	}
	dep := &obj{Object: f.get("deployments", "blue")}
	if integer(dep, "spec", "replicas") != 0 || token(dep) != "idle-scale-g2" {
		t.Fatalf("unexpected scaled idle Deployment: replicas=%d marker=%q", integer(dep, "spec", "replicas"), token(dep))
	}

	// Second call is an idempotent no-op.
	if scaled, err := k.ScaleIdleSlot(t.Context(), app, stable, app.Slots[0], 0, "idle-scale-g2"); err != nil || scaled {
		t.Fatalf("expected idempotent no-op, got scaled=%v err=%v", scaled, err)
	}

	// Cold-rollback scale Prepare accepts matching image & binding, and rejects tampered image before scaling up!
	oldStable := v.VersionRef{Version: "v1", Image: "shop:v1", Replicas: 2, Slot: app.Slots[0], RunID: "run-v1"}
	task := &Task{
		ApplicationContainer: "app",
		Target:               app.Target,
		InRestore:            true,
		Release:              &v.ReleaseRecord{Stable: &oldStable, Candidate: stable},
		Expected:             &v.Run{Plan: v.Plan{Steps: []v.Step{{ID: "candidate", Action: workflow.StableActions(app, stable)[0]}}}},
		Protect:              &v.Availability{Service: app.Service, MinReady: 2},
		Action:               v.Action{Type: "scale", Name: "blue", Replicas: new(2)},
		Op:                   v.Operation{ID: "op-cold-scale"},
	}
	if err := k.Prepare(t.Context(), task); err != nil {
		t.Fatalf("Prepare cold rollback scale failed: %v", err)
	}
	// The idle slot may have acquired an external controller between
	// preparation and dispatch. The Deployment itself is unchanged.
	f.put("horizontalpodautoscalers", "manual", M{
		"apiVersion": "autoscaling/v2", "kind": "HorizontalPodAutoscaler",
		"metadata": M{"name": "manual", "namespace": "shop", "uid": "external"},
		"spec":     M{"scaleTargetRef": M{"apiVersion": "apps/v1", "kind": "Deployment", "name": "blue"}},
	})
	dispatched := *task
	k.Execute(t.Context(), &dispatched, false)
	if dispatched.Op.State != v.Failed || dispatched.Op.Code != "AUTOSCALER_ACTIVE" ||
		integer(&obj{Object: f.get("deployments", "blue")}, "spec", "replicas") != 0 {
		t.Fatalf("cold rollback raced an external HPA: %+v", dispatched.Op)
	}
	f.mu.Lock()
	delete(f.objects["horizontalpodautoscalers"], "manual")
	f.mu.Unlock()

	// Tamper with idle Deployment image -> Prepare MUST fail closed with RESOURCE_DRIFT before scaling up.
	tampered := (&obj{Object: f.get("deployments", "blue")}).DeepCopy()
	container(tampered, "app", true)["image"] = "shop:evil"
	f.put("deployments", "blue", tampered.Object)
	task2 := *task
	task2.Op = v.Operation{ID: "op-cold-scale-2"}
	if err := k.Prepare(t.Context(), &task2); !isFault(err, "RESOURCE_DRIFT") {
		t.Fatalf("expected RESOURCE_DRIFT on tampered idle Deployment, got %v", err)
	}

	// Verify enforces readyStable readiness during restore.
	seedManagedSlot(f, db, app, app.Slots[0], "uid-blue", "shop:v1", 2, false)
	run := &v.Run{
		Target:  app.Target,
		Restore: &v.Restore{State: v.Running},
		Steps: []v.Attempt{
			{UndoOf: "scaleStable:blue", Operation: v.Operation{State: v.Succeeded, Change: &v.Change{Resource: v.Resource{Kind: "Deployment", Name: "blue"}, UID: "uid-blue", After: v.Patch{"replicas": int64(2)}}}},
			{UndoOf: "readyStable:blue", Operation: v.Operation{State: v.Succeeded, Result: M{"uid": "uid-blue"}}},
		},
	}
	if err := k.Verify(t.Context(), run); !isFault(err, "RESOURCE_DRIFT") {
		t.Fatalf("expected Verify to reject unready readyStable workload, got %v", err)
	}

	// If official Service still selects blue, ScaleIdleSlot MUST fail closed (AVAILABILITY_RISK / CheckStable).
	seedManagedSlot(f, db, app, app.Slots[0], "uid-blue", "shop:v1", 2, true)
	seedOfficialService(f, db, app, "blue", "uid-blue", 2)
	if _, err := k.ScaleIdleSlot(t.Context(), app, stable, app.Slots[0], 0, "m2"); err == nil {
		t.Fatal("expected ScaleIdleSlot to refuse when Service selects idle slot / CheckStable fails")
	}
}
