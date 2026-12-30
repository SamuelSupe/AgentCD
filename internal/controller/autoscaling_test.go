package controller

import (
	"fmt"
	"slices"
	"testing"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/executor"
	"agentcd/internal/store"
)

func (cluster *managedPinCluster) seedHPA(slot string) *v.Autoscaling {
	cluster.mu.Lock()
	defer cluster.mu.Unlock()
	ref := M{"apiVersion": "apps/v1", "kind": "Deployment", "name": slot}
	cluster.objects["horizontalpodautoscalers"] = map[string]M{"orders-scaler": {
		"apiVersion": "autoscaling/v2", "kind": v.HorizontalPodAutoscaler,
		"metadata": M{"name": "orders-scaler", "namespace": "shop", "uid": "uid-scaler", "resourceVersion": "1"},
		"spec":     M{"scaleTargetRef": ref, "minReplicas": int64(2), "maxReplicas": int64(4)},
	}}
	return &v.Autoscaling{Kind: v.HorizontalPodAutoscaler, Name: "orders-scaler"}
}

func (cluster *managedPinCluster) scaleSlot(slot string, n int64) {
	cluster.mu.Lock()
	defer cluster.mu.Unlock()
	cluster.seq++
	dep := cluster.objects["deployments"][slot]
	dep["spec"].(M)["replicas"] = n
	dep["metadata"].(M)["generation"] = int64(cluster.seq)
	dep["metadata"].(M)["resourceVersion"] = fmt.Sprint(cluster.seq)
	cluster.reconcileLocked()
}

func TestAutoscalingBootstrapBindsOnlyDeclaredTarget(t *testing.T) {
	ctx, now, db := t.Context(), origin, memory()
	cluster := newManagedPinCluster(t)
	app := managedPinApp("", false)
	app.IdleSlot, app.Rebaseline = nil, nil
	app.Autoscaling = cluster.seedHPA("second")
	updateAppRecord(t, db, app)
	kube := &executor.Kubernetes{Client: cluster.client, DB: db, Clock: func() time.Time { return now }}
	e := testEngine(t, db, kube, &now)
	p, err := e.ReleasePlan(ctx, "agent", target, "v1")
	if err != nil || p.Allowed || !slices.ContainsFunc(p.Findings, func(f v.Finding) bool {
		return f.StepID == "autoscaling" && f.Code == "RESOURCE_DRIFT"
	}) {
		t.Fatalf("bootstrap must not redirect a pre-existing scaler: %v %+v", err, p.Findings)
	}
	cluster.seedHPA("first")
	p, err = e.ReleasePlan(ctx, "agent", target, "v1")
	if err != nil || !p.Allowed {
		t.Fatalf("bootstrap of an empty slot with the correct scaler: %v %+v", err, p.Findings)
	}
	for i, im := range p.Impacts {
		if im.Effect != "create" {
			continue
		}
		conflict := p
		conflict.Impacts = slices.Clone(p.Impacts)
		conflict.Impacts[i].Effect = "update"
		checkImpact(&conflict, app)
		if conflict.Allowed || !slices.ContainsFunc(conflict.Findings, func(f v.Finding) bool {
			return f.StepID == im.StepID && f.Code == "BOOTSTRAP_CONFLICT"
		}) {
			t.Fatalf("bootstrap may not overwrite %s: %+v", im.Resource, conflict.Findings)
		}
	}
	sub := applyCommand(t, e, key(now, "bootstrap"), v.Command{Kind: "release", Input: v.Input{
		Target: &target, ReleaseVersion: "v1", PreviewDigest: p.PreviewDigest,
	}})
	ticks(t, e, 24)
	run, err := e.Run(ctx, "agent", sub.RunID)
	if err != nil || run.RunState != v.WaitingDecision {
		t.Fatalf("bootstrap failed before gate: %v %+v", err, run.Run.Steps)
	}
	row, err := db.Get(ctx, store.Bindings, app.Autoscaling.Resource().BindingName(target.Namespace))
	var state v.BindingState
	if err != nil || row.Decode(nil, &state) != nil || state.UID != "uid-scaler" || state.Created {
		t.Fatalf("expected a binding to the original, externally created HPA: %v %+v", err, state)
	}
}

func TestAutoscalingManagedReleaseAndRollback(t *testing.T) {
	for _, kind := range []string{v.HorizontalPodAutoscaler, v.ScaledObject} {
		t.Run(kind, func(t *testing.T) {
			ctx, now, db := t.Context(), origin, memory()
			cluster := newManagedPinCluster(t)
			cluster.seedAdopted("", "build-41")
			app := managedPinApp("", true)
			app.IdleSlot = nil
			app.Autoscaling = &v.Autoscaling{Kind: kind, Name: "orders-scaler"}
			updateAppRecord(t, db, app)
			kube := &executor.Kubernetes{Client: cluster.client, DB: db, Clock: func() time.Time { return now }}
			e := testEngine(t, db, kube, &now)
			scale := cluster.scaleSlot
			api, plural := "autoscaling/v2", "horizontalpodautoscalers"
			spec := M{"scaleTargetRef": M{"apiVersion": "apps/v1", "kind": "Deployment", "name": "first"}, "minReplicas": int64(2), "maxReplicas": int64(4)}
			if kind == v.ScaledObject {
				api, plural = "keda.sh/v1alpha1", "scaledobjects"
				spec = M{"scaleTargetRef": M{"name": "first"}, "minReplicaCount": int64(2), "maxReplicaCount": int64(4), "triggers": []any{M{"type": "cpu"}}}
			}
			cluster.objects[plural] = map[string]M{"orders-scaler": {"apiVersion": api, "kind": kind, "metadata": M{"name": "orders-scaler", "namespace": "shop", "uid": "uid-scaler", "resourceVersion": "1"}, "spec": spec}}
			checkTarget := func(slot string) {
				cluster.mu.Lock()
				defer cluster.mu.Unlock()
				actual := cluster.objects[plural]["orders-scaler"]["spec"]
				want := clone(spec)
				want["scaleTargetRef"].(M)["name"] = slot
				if !v.JSONEqual(actual, want) {
					t.Fatalf("expected %s scaler with unchanged policy: %+v", slot, actual)
				}
			}
			scale("first", 3)
			adoptPinBaseline(t, e, &now, "v1")
			scale("first", 4)
			preview, err := e.ReleasePlan(ctx, "agent", target, "v2")
			if err != nil || !preview.Allowed {
				t.Fatalf("preview failed after external scale: %v %+v", err, preview.Findings)
			}
			checkTarget("first")
			now = now.Add(time.Second)
			sub := applyCommand(t, e, key(now, "autoscale"), v.Command{Kind: "release", Input: v.Input{Target: &target, ReleaseVersion: "v2", PreviewDigest: preview.PreviewDigest}})
			ticks(t, e, 24)
			run, err := e.Run(ctx, "agent", sub.RunID)
			if err != nil || run.RunState != v.WaitingDecision {
				t.Fatalf("waiting for review failed: %v %+v", err, run.Run.Steps)
			}
			checkTarget("second")
			scale("second", 5)
			checkError(t, kube.VerifyGate(ctx, run.Run), "REPLICA_LIMIT")
			scale("second", 3)
			now = now.Add(time.Second)
			applyCommand(t, e, key(now, "review"), v.Command{Kind: "decide", Input: v.Input{
				RunID: sub.RunID, BaseRevision: run.Revision, Epoch: run.Epoch, StepID: "review100", Iteration: 1, Decision: "continue", BusinessVerdict: "Passed", Reason: "verified scaling", EvidenceRefs: []string{"obs:scale"},
			}})
			ticks(t, e, 16)
			_, st, err := e.target(ctx, target, false)
			if err != nil || st.Application.Stable.Version != "v2" {
				t.Fatalf("promotion failed: %v %+v", err, st.Run)
			}
			view, err := kube.ObserveStable(ctx, app, *st.Application.Stable)
			if err != nil || view.Status != "Healthy" || view.ObservedReplicas == nil || *view.ObservedReplicas != 3 {
				t.Fatalf("unexpected repair after external scale: %v %+v", err, view)
			}
			// The former serving slot is warm but outside the scaler's control.
			// Its real capacity must be checked before reusing it for v3.
			scale("first", 5)
			next, err := e.ReleasePlan(ctx, "agent", target, "v3")
			if err != nil || next.Allowed || !slices.ContainsFunc(next.Findings, func(f v.Finding) bool {
				return f.StepID == "candidate" && f.Code == "REPLICA_LIMIT"
			}) {
				t.Fatalf("preview ignored an oversized warm slot: %v %+v", err, next.Findings)
			}
			scale("first", 4)
			rollbackManagedPin(t, e, &now, sub.RunID, "autoscale")
			checkTarget("first")
			_, st, err = e.target(ctx, target, false)
			if err != nil || st.Application.Stable.Version != "v1" || kube.CheckStable(ctx, app, *st.Application.Stable) != nil {
				t.Fatalf("original slot failed stable verification: %v %+v", err, st.Application.Stable)
			}
		})
	}
}
