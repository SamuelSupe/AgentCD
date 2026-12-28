//go:build integration

package controller

import (
	"encoding/json"
	"testing"
	"time"

	v "agentcd/api/v1alpha1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
)

func TestKindRollbackVerifiesRestoredWorkloadBeforeRouting(t *testing.T) {
	for _, when := range []string{"before-ready", "after-ready"} {
		t.Run(when, func(t *testing.T) {
			db, d, app := kindEnvironment(t)
			now := time.Now().UTC()
			e := testEngine(t, db, d, &now)
			submit := func(name string, actions ...v.Action) v.Response {
				t.Helper()
				var steps []v.Step
				for _, a := range actions {
					steps = append(steps, v.Step{ID: a.Type, Action: a})
				}
				out := seedPlan(t, e, key(now, name), app, v.Plan{Steps: steps})
				ticks(t, e, len(steps)+2)
				current, err := e.Run(t.Context(), "agent", out.RunID)
				if err != nil || current.RunState != v.Completed {
					t.Fatalf("failed setup %s: %v %+v", name, err, current.Run.Steps)
				}
				return current
			}
			zero := 0
			deploy := v.Action{Type: "deploy", Name: "orders", Track: "stable", Image: "agentcd-orders:v1", Replicas: &zero, Port: 8080}
			svc := v.Action{Type: "service", Name: "orders", Track: "stable", Port: 8080}
			submit("base", deploy, svc)
			svc.Track = "candidate"
			r := submit("upgrade", v.Action{Type: "image", Name: "orders", Image: "agentcd-orders:v2"}, svc)
			applyCommand(t, e, key(now, "undo"), ctrl(r, "rollback"))
			ticks(t, e, 1)
			if when == "after-ready" {
				ticks(t, e, 1)
			}
			set := db.Client.Resource(schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"}).Namespace(app.Namespace)
			route := func() string {
				t.Helper()
				current, err := d.Core.Services(app.Namespace).Get(t.Context(), "orders", metav1.GetOptions{})
				if err != nil {
					t.Fatal(err)
				}
				return current.Spec.Selector["agentcd.io/track"]
			}
			patchWorkloadImage(t, set, "agentcd-orders:v1", "agentcd-orders:external")
			e = testEngine(t, db, d, &now)
			ticks(t, e, 4)
			blocked, err := e.Run(t.Context(), "agent", r.RunID)
			if err != nil {
				t.Fatal(err)
			}
			last := blocked.Run.Steps[len(blocked.Run.Steps)-1]
			if blocked.RunState != v.Failed || last.Code != "RESOURCE_DRIFT" || route() != "candidate" {
				t.Fatalf("restored route despite unexpected image: %s %s route=%s", blocked.RunState, last.Code, route())
			}
			patchWorkloadImage(t, set, "agentcd-orders:external", "agentcd-orders:v1")
			// Even a zero-replica fixture has to acknowledge the new generation.
			if !waitForObservedGeneration(t, set, "orders") {
				t.Fatal("Deployment controller did not observe correction")
			}
			applyCommand(t, e, key(now, "retry"), ctrl(blocked, "rollback"))
			ticks(t, e, 5)
			done, err := e.Run(t.Context(), "agent", r.RunID)
			if err != nil || done.RunState != v.Completed || route() != "stable" {
				t.Fatalf("partial recovery failed %s %v", done.RunState, err)
			}
			restoredImages := 0
			for _, a := range done.Run.Steps {
				if a.UndoOf != "" && a.Change != nil && a.Change.After["image"] != nil {
					restoredImages++
				}
			}
			if restoredImages != 1 {
				t.Fatal("completed workload rollback was replayed")
			}
			t.Logf("stopped drift %s at cursor=%d, corrected and restored route without replay", when, blocked.Run.Restore.Cursor)
		})
	}
}

// Simulate a competing writer of one field. Deployment status updates must
// not invalidate the fixture, while a different UID or old image must fail.
func patchWorkloadImage(t *testing.T, dep dynamic.ResourceInterface, from, to string) {
	t.Helper()
	o, err := dep.Get(t.Context(), "orders", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	const path = "/spec/template/spec/containers/0/image"
	data, err := json.Marshal([]map[string]string{
		{"op": "test", "path": "/metadata/uid", "value": string(o.GetUID())},
		{"op": "test", "path": path, "value": from},
		{"op": "replace", "path": path, "value": to},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = dep.Patch(t.Context(), "orders", types.JSONPatchType, data, metav1.PatchOptions{}); err != nil {
		t.Fatal(err)
	}
}

func waitForObservedGeneration(t *testing.T, dep dynamic.ResourceInterface, name string) bool {
	t.Helper()
	for deadline := time.Now().Add(15 * time.Second); time.Now().Before(deadline); {
		obj, err := dep.Get(t.Context(), name, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		status, _ := obj.Object["status"].(map[string]any)
		if status["observedGeneration"] == obj.GetGeneration() {
			return true
		}
		time.Sleep(200 * time.Millisecond)
	}
	return false
}

func TestKindReadyRejectsExternalReplacementAndMissingService(t *testing.T) {
	db, k, app := kindEnvironment(t)
	now := time.Now().UTC()
	e := testEngine(t, db, k, &now)
	endpoints := v.Action{Type: "endpoints", Name: "missing"}
	missing := applyCommand(t, e, key(now, "missing"), v.Command{Kind: "operation", Input: v.Input{Target: &app, Action: &endpoints}})
	ticks(t, e, 3)
	noService, err := e.Run(t.Context(), "agent", missing.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if noService.RunState != v.Failed || noService.Run.Steps[0].Code != "NOT_FOUND" {
		t.Errorf("non-existent Service was reported as an empty success: %s", noService.RunState)
	}
	zero := 0
	plan := v.Plan{Steps: []v.Step{
		{ID: "deploy", Action: v.Action{Type: "deploy", Name: "orders", Image: "agentcd-orders:v1", Port: 8080, Track: "stable", Replicas: &zero}},
		{ID: "ready", Action: v.Action{Type: "ready", Name: "orders"}, Timeout: 10},
		{ID: "route", Action: v.Action{Type: "service", Name: "orders", Port: 8080, Track: "stable"}},
	}}
	r := seedPlan(t, e, key(now, "gate"), app, plan)
	ticks(t, e, 1)
	deps := db.Client.Resource(schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"}).Namespace(app.Namespace)
	patchWorkloadImage(t, deps, "agentcd-orders:v1", "agentcd-orders:external")
	e = testEngine(t, db, k, &now)
	ticks(t, e, 4)
	out, err := e.Run(t.Context(), "agent", r.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if out.RunState != v.Paused || len(out.Run.Steps) != 2 || out.Run.Steps[1].Code != "RESOURCE_DRIFT" {
		t.Fatalf("unintended image passed readiness and advanced the release: %s steps=%d", out.RunState, len(out.Run.Steps))
	}
	if _, err = k.Core.Services(app.Namespace).Get(t.Context(), "orders", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatal("switched traffic to an unverified version", err)
	}
}

func TestKindRollbackClearsIntroducedReferencesAndRestart(t *testing.T) {
	db, k, app := kindEnvironment(t)
	now := time.Now().UTC()
	e := testEngine(t, db, k, &now)
	zero := 0
	deploy := v.Action{Type: "deploy", Name: "orders", Track: "stable", Image: "agentcd-orders:v1", Port: 8080, Replicas: &zero}
	applyCommand(t, e, key(now, "initial"), v.Command{Kind: "operation", Input: v.Input{Target: &app, Action: &deploy}})
	ticks(t, e, 3)
	plan := v.Plan{Steps: []v.Step{
		{ID: "addRefs", Action: v.Action{Type: "configure", Name: "orders", Container: "app", ConfigMap: "orders-v2", Secret: "orders-credentials"}},
		{ID: "restart", Action: v.Action{Type: "restart", Name: "orders"}},
		{ID: "image", Action: v.Action{Type: "image", Name: "orders", Image: "agentcd-orders:v2"}},
	}}
	r := seedPlan(t, e, key(now, "change"), app, plan)
	ticks(t, e, 6)
	active, err := e.Run(t.Context(), "agent", r.RunID)
	if err != nil || active.RunState != v.Completed {
		t.Fatal("setup did not complete", err)
	}
	for i, key := range []string{"envFrom", "restart"} {
		if val, ok := active.Run.Steps[i].Change.Before[key]; !ok || val != nil {
			t.Fatalf("lost absent preimage for %s", key)
		}
	}
	applyCommand(t, e, key(now, "restore"), ctrl(active, "rollback"))
	ticks(t, e, 2)
	e = testEngine(t, db, k, &now)
	ticks(t, e, 7)
	result, err := e.Run(t.Context(), "agent", r.RunID)
	if err != nil || result.RunState != v.Completed || result.Run.Restore.State != v.Completed {
		t.Fatalf("incomplete restore: %v %+v", err, result.Run.Restore)
	}
	deployed, err := db.Client.Resource(schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"}).Namespace(app.Namespace).Get(t.Context(), "orders", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	containers, _, err := unstructured.NestedSlice(deployed.Object, "spec", "template", "spec", "containers")
	if err != nil {
		t.Fatal(err)
	}
	appContainer := containers[0].(map[string]any)
	if appContainer["image"] != "agentcd-orders:v1" || appContainer["envFrom"] != nil {
		t.Fatal("introduced references or new image survived rollback")
	}
	if _, exists, _ := unstructured.NestedString(deployed.Object, "spec", "template", "metadata", "annotations", "agentcd.io/restarted-by"); exists {
		t.Fatal("restart annotation survived rollback")
	}
	t.Logf("restored image and removed newly introduced Secret/ConfigMap references and restart annotation after restart")
}

func TestKindReadinessRemainsValidUntilDependentRoute(t *testing.T) {
	for _, path := range []string{"service", "ingress", "independent"} {
		t.Run(path, func(t *testing.T) {
			db, k, app := kindEnvironment(t)
			now := time.Now().UTC()
			e := testEngine(t, db, k, &now)
			zero := 0
			route := v.Action{Type: "service", Name: "orders", Track: "stable", Port: 8080}
			if path == "ingress" {
				route = v.Action{Type: "ingress", Name: "orders", Host: "orders.test", Path: "/", Service: "orders", Port: 8080}
			}
			plan := v.Plan{Steps: []v.Step{
				{ID: "deploy", Action: v.Action{Type: "deploy", Name: "orders", Image: "agentcd-orders:v1", Port: 8080, Track: "stable", Replicas: &zero}},
				{ID: "ready", Action: v.Action{Type: "ready", Name: "orders"}, Timeout: 15},
				{ID: "gate", Action: v.Action{Type: "decision"}},
				{ID: "route", Action: route},
			}}
			if path == "independent" {
				plan.Steps[2].Needs = []string{}
			}
			r := seedPlan(t, e, key(now, "route-gate"), app, plan)
			ticks(t, e, 4)
			gate, err := e.Run(t.Context(), "agent", r.RunID)
			if err != nil || gate.RunState != v.WaitingDecision {
				t.Fatal("did not reach decision after readiness", err)
			}
			deps := db.Client.Resource(schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"}).Namespace(app.Namespace)
			patchWorkloadImage(t, deps, "agentcd-orders:v1", "agentcd-orders:external")
			if !waitForObservedGeneration(t, deps, "orders") {
				t.Fatal("new generation not observed")
			}
			e = testEngine(t, db, k, &now)
			decision := v.Input{RunID: r.RunID, BaseRevision: gate.Revision, Epoch: gate.Epoch, StepID: "gate", Iteration: 1, Decision: "continue"}
			applyCommand(t, e, key(now, "continue"), v.Command{Kind: "decide", Input: decision})
			ticks(t, e, 3)
			result, err := e.Run(t.Context(), "agent", r.RunID)
			if err != nil {
				t.Fatal(err)
			}
			last := result.Run.Steps[len(result.Run.Steps)-1]
			if path == "independent" {
				if result.RunState != v.Completed || last.State != v.Succeeded {
					t.Fatal("unrelated branch was blocked")
				}
				return
			}
			if result.RunState != v.Paused || last.Code != "RESOURCE_DRIFT" {
				t.Fatalf("route advanced after dependency changed: %s %s", result.RunState, last.Code)
			}
			api := schema.GroupVersionResource{Version: "v1", Resource: "services"}
			if path == "ingress" {
				api = schema.GroupVersionResource{Group: "networking.k8s.io", Version: "v1", Resource: "ingresses"}
			}
			if _, err = db.Client.Resource(api).Namespace(app.Namespace).Get(t.Context(), "orders", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
				t.Fatal("route written despite stale readiness", err)
			}
		})
	}
}
