//go:build integration

package executor

import (
	"context"
	"maps"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/store"
	"agentcd/internal/workflow"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/tools/clientcmd"
)

func kindResource(t *testing.T, api dynamic.ResourceInterface, definition M) *obj {
	t.Helper()
	created, err := api.Create(t.Context(), &obj{Object: definition}, metav1.CreateOptions{FieldManager: "fixture"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		if err := api.Delete(ctx, created.GetName(), metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: new(created.GetUID())}}); err != nil {
			t.Error(err)
		}
	})
	return created
}

func kindExecutor(t *testing.T) (*Kubernetes, v.Target) {
	t.Helper()
	selected := os.Getenv("AGENTCD_E2E_CONTEXT")
	raw, err := clientcmd.LoadFromFile(os.Getenv("KUBECONFIG"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(selected, "kind-agentcd-test-") || raw.CurrentContext != selected {
		t.Fatal("dedicated kind-agentcd-test-* context required")
	}
	cfg, err := clientcmd.NewNonInteractiveClientConfig(*raw, selected, &clientcmd.ConfigOverrides{}, nil).ClientConfig()
	if err != nil {
		t.Fatal(err)
	}
	cfg.QPS, cfg.Burst, cfg.Timeout = 100, 150, 10*time.Second
	client, err := dynamic.NewForConfig(cfg)
	if err != nil {
		t.Fatal(err)
	}
	ns := kindResource(t, client.Resource(schema.GroupVersionResource{Version: "v1", Resource: "namespaces"}), M{
		"apiVersion": "v1", "kind": "Namespace", "metadata": M{"generateName": "agentcd-executor-"},
	})
	db, err := store.NewKube(cfg, ns.GetName())
	if err != nil {
		t.Fatal(err)
	}
	mapper, err := NewDiscoveryMapper(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return &Kubernetes{Client: db.Client, DB: db, Mapper: mapper}, v.Target{Namespace: ns.GetName(), App: "sample"}
}

func kindStep(t *testing.T, k *Kubernetes, run *v.Run, step v.Step, undo *v.Change) v.Operation {
	t.Helper()
	id := step.ID
	if undo != nil {
		id = "restore-" + id
	}
	task := &Task{Target: run.Target, Action: step.Action, ApplicationContainer: "agent", Expected: run, Undo: undo, InRestore: undo != nil,
		Op: v.Operation{ID: id, Type: step.Action.Type}}
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	if err := k.Prepare(ctx, task); err != nil {
		t.Fatalf("prepare %s: %v", id, err)
	}
	if err := CheckPreimage(run, task.Op.Change); err != nil {
		t.Fatalf("preimage %s: %v", id, err)
	}
	k.Execute(ctx, task, false)
	if task.Op.State != v.Succeeded {
		t.Fatalf("execute %s: %+v", id, task.Op)
	}
	attempt := v.Attempt{StepID: step.ID, Operation: task.Op}
	if undo != nil {
		attempt.UndoOf = step.ID
	}
	run.Steps = append(run.Steps, attempt)
	if err := k.Verify(ctx, run); err != nil {
		t.Fatalf("verify %s: %v", id, err)
	}
	return task.Op
}

func TestKindDaemonSetWaveAndRollback(t *testing.T) {
	k, target := kindExecutor(t)
	before, after := os.Getenv("AGENTCD_BUSYBOX_IMAGE"), os.Getenv("AGENTCD_STATEFUL_V2_IMAGE")
	if !strings.HasPrefix(before, "docker.io/library/busybox@sha256:") || !strings.Contains(after, "@sha256:") || before == after {
		t.Fatal("AGENTCD_BUSYBOX_IMAGE and AGENTCD_STATEFUL_V2_IMAGE must be distinct images loaded into Kind")
	}
	ctx := t.Context()
	nodes := slices.Sorted(maps.Keys(k.matchingNodes(ctx, nil)))
	if len(nodes) == 0 {
		t.Fatal("expected at least one Kind node")
	}
	app := v.Application{Target: target, Container: "agent", Strategy: v.StrategyWave,
		Workload: &v.WorkloadSpec{Kind: v.WorkloadDaemonSet, Name: target.App},
		Waves: []v.DaemonWaveSpec{
			{Name: "canary", Percent: 25, MaxUnavailable: 1},
			{Name: "all", Percent: 100, MaxUnavailable: 1},
		},
		Versions: []v.Artifact{{Version: "v1", Image: before}, {Version: "v2", Image: after}}}
	plan, err := workflow.DaemonWavePlan(app, app.Versions[1], false, false)
	if err != nil {
		t.Fatal(err)
	}
	daemonsets := k.client(target, "DaemonSet")
	labels := M{"app": target.App}
	ds := kindResource(t, daemonsets, M{
		"apiVersion": "apps/v1", "kind": "DaemonSet", "metadata": M{"name": target.App},
		"spec": M{"selector": M{"matchLabels": labels}, "updateStrategy": M{"type": "OnDelete"},
			"template": M{"metadata": M{"labels": labels}, "spec": M{
				"terminationGracePeriodSeconds": int64(0),
				"tolerations":                   []any{M{"key": "node-role.kubernetes.io/control-plane", "operator": "Exists", "effect": "NoSchedule"}},
				"containers":                    []any{M{"name": "agent", "image": before, "imagePullPolicy": "Never", "command": []any{"sleep", "3600"}}},
			}},
		},
	})
	// Single-node suites exercise idempotent re-selection. With three Kind
	// nodes the first wave must replace one Pod and leave two untouched.
	snapshot := func(upgraded int) map[string]string {
		t.Helper()
		var uids map[string]string
		err := wait.PollUntilContextTimeout(ctx, 250*time.Millisecond, 60*time.Second, true, func(ctx context.Context) (bool, error) {
			o, err := daemonsets.Get(ctx, ds.GetName(), metav1.GetOptions{})
			if err != nil {
				return false, err
			}
			pods := k.daemonPods(ctx, target, o)
			stable := upgraded == len(nodes) || upgraded == 0 && container(o, "agent", true)["image"] == before
			if len(pods) != len(nodes) || stable && !daemonStableReady(o) {
				return false, nil
			}
			uids = map[string]string{}
			for i := range pods {
				pod := &pods[i]
				node := textAt(pod, "spec", "nodeName")
				index, found := slices.BinarySearch(nodes, node)
				want := before
				if index < upgraded {
					want = after
				}
				if !found || !podReady(pod) || podContainer(pod, "agent", "spec", "containers")["image"] != want {
					return false, nil
				}
				uids[node] = uid(pod)
			}
			return len(uids) == len(nodes), nil
		})
		if err != nil {
			t.Fatalf("waiting for %d/%d upgraded nodes: %v", upgraded, len(nodes), err)
		}
		return uids
	}
	initial := snapshot(0)
	ref, err := k.InspectAdoption(ctx, app, "v1")
	if err != nil {
		t.Fatal(err)
	}
	canaries := (len(nodes) + 3) / 4
	for _, partial := range []bool{true, false} {
		if partial && len(nodes) == 1 {
			continue
		}
		run := &v.Run{Target: target, Plan: plan, Release: &v.ReleaseRecord{WorkloadKind: v.WorkloadDaemonSet}}
		kindStep(t, k, run, plan.Steps[0], nil)
		if !maps.Equal(initial, snapshot(0)) {
			t.Fatal("OnDelete patch replaced a Pod before its wave")
		}
		kindStep(t, k, run, plan.Steps[1], nil)
		upgraded := snapshot(canaries)
		for i, node := range nodes {
			if (initial[node] != upgraded[node]) != (i < canaries) {
				t.Fatalf("unexpected canary replacement on %s", node)
			}
		}
		if err := k.VerifyGate(ctx, run); err != nil {
			t.Fatal(err)
		}
		if !partial {
			kindStep(t, k, run, plan.Steps[3], nil)
			full := snapshot(len(nodes))
			for _, node := range nodes[:canaries] {
				if full[node] != upgraded[node] {
					t.Fatalf("second wave restarted the canary on %s", node)
				}
			}
			upgraded = full
			if err := k.VerifyGate(ctx, run); err != nil {
				t.Fatal(err)
			}
		}
		for _, id := range workflow.RestoreOrder(run) {
			kindStep(t, k, run, plan.Steps[workflow.Index(plan, id)], run.Find(id).Change)
		}
		restored := snapshot(0)
		for _, node := range nodes {
			if (initial[node] == upgraded[node]) != (restored[node] == upgraded[node]) {
				t.Fatalf("rollback replaced wrong Pod on %s", node)
			}
		}
		if err := k.CheckStable(ctx, app, ref); err != nil {
			t.Fatal(err)
		}
		t.Logf("partial=%t before=%v upgraded=%v restored=%v", partial, initial, upgraded, restored)
		initial = restored
	}
}

// A synthetic operator publishes status via the real status subresource. The
// API server owns SSA merging, field ownership, generation and rollback.
func TestKindOperatorApplyReadinessAndRollback(t *testing.T) {
	for _, mapType := range []string{"granular", "atomic"} {
		t.Run(mapType, func(t *testing.T) {
			testKindOperatorApplyReadinessAndRollback(t, mapType)
		})
	}
}

func testKindOperatorApplyReadinessAndRollback(t *testing.T, mapType string) {
	k, target := kindExecutor(t)
	group := target.Namespace + ".test.agentcd.io"
	ctx := t.Context()
	// Warm discovery before installing a CRD with an irregular resource name.
	gvk := schema.GroupVersionKind{Group: group, Version: "v1", Kind: "Database"}
	if _, _, err := k.resolveGVR(gvk); !isFault(err, v.CodeUnsupportedResource) {
		t.Fatalf("unserved resource must not be guessed: %v", err)
	}
	crds := k.Client.Resource(schema.GroupVersionResource{Group: "apiextensions.k8s.io", Version: "v1", Resource: "customresourcedefinitions"})
	crd := kindResource(t, crds, M{
		"apiVersion": "apiextensions.k8s.io/v1", "kind": "CustomResourceDefinition", "metadata": M{"name": "dbinstances." + group},
		"spec": M{"group": group, "scope": "Namespaced", "names": M{"kind": "Database", "plural": "dbinstances"},
			"versions": []any{M{"name": "v1", "served": true, "storage": true, "subresources": M{"status": M{}},
				"schema": M{"openAPIV3Schema": M{"type": "object", "properties": M{
					"spec": M{"type": "object", "properties": M{
						"image": M{"type": "string"}, "settings": M{"type": "object", "x-kubernetes-map-type": mapType, "additionalProperties": M{"type": "string"}},
					}},
					"status": M{"type": "object", "x-kubernetes-preserve-unknown-fields": true},
				}}},
			}},
		},
	})
	err := wait.PollUntilContextTimeout(ctx, 100*time.Millisecond, 20*time.Second, true, func(ctx context.Context) (bool, error) {
		o, err := crds.Get(ctx, crd.GetName(), metav1.GetOptions{})
		if err != nil {
			return false, err
		}
		return readCRPath(o, ".status.conditions[type=Established].status") == "True", nil
	})
	if err != nil {
		t.Fatal(err)
	}
	const before, after = "db:v1", "db:v2"
	app := v.Application{Target: target, Strategy: v.StrategyOperator, DataCompatibility: v.DataCompatibilityBackwardCompatible,
		Approval: v.ApprovalPolicy{Mode: "independent", RequireHuman: true, StartUTC: "00:00", EndUTC: "23:59"},
		Risk:     v.RiskPolicy{OnBreach: "pause", OnDecisionTimeout: "pause", DecisionTimeoutSeconds: 600},
		Workload: &v.WorkloadSpec{Kind: v.WorkloadCustomResource, Name: target.App, APIVersion: group + "/v1", ResourceKind: "Database",
			ManagedFields: &v.ManagedFieldsSpec{ImagePath: ".spec.image", ConfigPath: ".spec.settings"},
			Readiness:     &v.CRReadinessSpec{ImagePath: ".status.image", Conditions: []v.CRCondition{{Path: ".status.phase", Equals: "Ready"}}}},
		Versions: []v.Artifact{{Version: "v1", Image: before}, {Version: "v2", Image: after, Config: map[string]string{"tuned": "new", "extra": "added"}}}}
	plan, err := workflow.OperatorPlan(app, app.Versions[1], false)
	if err != nil {
		t.Fatal(err)
	}
	run := &v.Run{Target: target, Plan: plan, Release: &v.ReleaseRecord{WorkloadKind: v.WorkloadCustomResource}}
	objects := k.Client.Resource(schema.GroupVersionResource{Group: group, Version: "v1", Resource: "dbinstances"}).Namespace(target.Namespace)
	original := M{"image": before, "settings": M{"tuned": "old", "default": "operator"}}
	kindResource(t, objects, M{"apiVersion": group + "/v1", "kind": "Database", "metadata": M{"name": target.App}, "spec": original})
	publish := func(image string) *obj {
		t.Helper()
		o, err := objects.Get(ctx, target.App, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		o.Object["status"] = M{"observedGeneration": o.GetGeneration(), "image": image, "phase": "Ready"}
		o, err = objects.UpdateStatus(ctx, o, metav1.UpdateOptions{FieldManager: "operator"})
		if err != nil {
			t.Fatal(err)
		}
		return o
	}
	publish(before)
	ref, err := k.InspectAdoption(ctx, app, "v1")
	if err != nil {
		t.Fatal(err)
	}
	patch := kindStep(t, k, run, plan.Steps[0], nil)
	live := publish(after)
	if readCRPath(live, ".spec.settings.default") != "operator" {
		t.Fatalf("operator default changed: %v", live.Object["spec"])
	}
	if mapType == "granular" {
		for _, raw := range sliceAt(live, "metadata", "managedFields") {
			entry := raw.(M)
			if entry["manager"] == crFieldManager(target) {
				settings := at[M](at[M](at[M](entry, "fieldsV1"), "f:spec"), "f:settings")
				if _, ok := settings["f:default"]; ok {
					t.Fatalf("AgentCD claimed the operator's default: %v", settings)
				}
			}
		}
	}
	kindStep(t, k, run, plan.Steps[1], nil)
	if err := k.VerifyGate(ctx, run); err != nil {
		t.Fatal(err)
	}
	for _, change := range []map[string]string{nil, {"tuned": "again", "added": "v3"}} {
		// An image-only or partial configuration change must leave other
		// settings intact, including keys AgentCD first managed in v2.
		step := plan.Steps[0]
		step.Action.Image, step.Action.Data = "db:v3", change
		next := &v.Run{Target: target, Plan: plan, Release: run.Release}
		nextPatch := kindStep(t, k, next, step, nil)
		v3 := publish("db:v3")
		if readCRPath(v3, ".spec.settings.extra") != "added" || readCRPath(v3, ".spec.settings.default") != "operator" {
			t.Fatalf("update changed unrelated settings: %v -> %v", live.Object["spec"], v3.Object["spec"])
		}
		kindStep(t, k, next, step, nextPatch.Change)
		if restored := publish(after); !v.JSONEqual(restored.Object["spec"], live.Object["spec"]) {
			t.Fatalf("rollback did not restore previous spec: %v", restored.Object["spec"])
		}
	}
	kindStep(t, k, run, plan.Steps[0], patch.Change)
	if live = publish(before); !v.JSONEqual(live.Object["spec"], original) {
		t.Fatalf("rollback left a different spec: %v", live.Object["spec"])
	}
	if err := k.CheckStable(ctx, app, ref); err != nil {
		t.Fatal(err)
	}
}
