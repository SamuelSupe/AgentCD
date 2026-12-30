package executor

import (
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/policy"
	"agentcd/internal/store"
	"agentcd/internal/workflow"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

func seedPolicyRecord(t *testing.T, db *secPropStore, name string, pol v.Policy) {
	t.Helper()
	raw, err := json.Marshal(pol)
	if err != nil {
		t.Fatal(err)
	}
	db.mu.Lock()
	if db.rows[store.Policies] == nil {
		db.rows[store.Policies] = map[string]store.Record{}
	}
	db.rows[store.Policies][name] = store.Record{Name: name, UID: "pol-" + name, Version: "1", Spec: raw}
	db.mu.Unlock()
}

func TestIntegrationOperatorPlanExecuteVerifyAndCheckRestore(t *testing.T) {
	os := newOperatorMockServer(t)
	db := newSecPropStore()
	target := v.Target{Namespace: "data", App: "orders-pg"}
	imgV1 := "ghcr.io/cloudnative-pg/postgresql@sha256:1111111111111111111111111111111111111111111111111111111111111111"
	imgV2 := "ghcr.io/cloudnative-pg/postgresql@sha256:2222222222222222222222222222222222222222222222222222222222222222"
	os.cr = makeCNPGCluster("data", "orders-pg", "cr-uid-int", imgV1, "Cluster in healthy state", 1)
	db.seedBinding(target, res("Cluster", "orders-pg"), v.BindingState{UID: "cr-uid-int"})
	seedPolicyRecord(t, db, "cr-pol", v.Policy{
		Rules: []v.Rule{{
			Subjects:   []string{"human:dba"},
			Namespaces: []string{"data"},
			Apps:       []string{"orders-pg"},
			Actions:    []string{"crPatch", "crReady", "decision", "rollback"},
			Resources:  map[string][]string{"Cluster": {"orders-pg"}},
			Images:     []string{"ghcr.io/cloudnative-pg/postgresql@sha256:*"},
		}},
	})

	app := v.Application{
		Target: target,
		Workload: &v.WorkloadSpec{
			Kind:         v.WorkloadCustomResource,
			Name:         "orders-pg",
			APIVersion:   "postgresql.cnpg.io/v1",
			ResourceKind: "Cluster",
			ManagedFields: &v.ManagedFieldsSpec{
				ImagePath:  ".spec.imageName",
				ConfigPath: ".spec.postgresql.parameters",
			},
			Readiness: &v.CRReadinessSpec{
				ImagePath:  ".status.image",
				Conditions: []v.CRCondition{{Path: ".status.phase", Equals: "Cluster in healthy state"}},
			},
		},
		Strategy:          v.StrategyOperator,
		DataCompatibility: v.DataCompatibilityBackwardCompatible,
		Approval:          v.ApprovalPolicy{Mode: "independent", RequireHuman: true, StartUTC: "00:00", EndUTC: "23:59"},
		Risk:              v.RiskPolicy{OnBreach: "pause", OnDecisionTimeout: "pause", DecisionTimeoutSeconds: 600},
		Versions: []v.Artifact{
			{Version: "v16.1", Image: imgV1, Replicas: 1},
			{Version: "v16.2", Image: imgV2, Replicas: 1, Config: map[string]string{"max_connections": "300"}},
		},
	}

	plan, err := workflow.OperatorPlan(app, app.Versions[1], false)
	if err != nil {
		t.Fatalf("OperatorPlan failed: %v", err)
	}
	k := &Kubernetes{Client: os.client, DB: db, Mapper: cnpgMapper()}

	// Preview works cleanly on OperatorPlan.
	prev := v.Preview{Target: target, Allowed: true, Plan: plan, Impacts: make([]v.Impact, len(plan.Steps))}
	if err := k.Preview(t.Context(), &prev); err != nil || !prev.Allowed {
		t.Fatalf("Preview OperatorPlan failed: err=%v allowed=%v findings=%+v", err, prev.Allowed, prev.Findings)
	}

	run := &v.Run{
		ID:     "run-cr-1",
		Target: target,
		Plan:   plan,
		Release: &v.ReleaseRecord{
			WorkloadKind:      v.WorkloadCustomResource,
			Strategy:          v.StrategyOperator,
			DataCompatibility: v.DataCompatibilityBackwardCompatible,
		},
	}

	// Execute crPatch step.
	patchStep := plan.Steps[0]
	patchTask := &Task{Target: target, Action: patchStep.Action, Op: v.Operation{ID: "op-cr-patch", Type: patchStep.Action.Type}}
	if err := k.Prepare(t.Context(), patchTask); err != nil {
		t.Fatalf("Prepare crPatch failed: %v", err)
	}
	k.Execute(t.Context(), patchTask, false)
	if patchTask.Op.State != v.Succeeded {
		t.Fatalf("Execute crPatch failed: %+v", patchTask.Op)
	}
	run.Steps = append(run.Steps, v.Attempt{Operation: patchTask.Op, StepID: patchStep.ID})

	// Update CR status to converged and execute crReady + Verify + VerifyGate.
	os.mu.Lock()
	at[M](os.cr, "status")["image"] = imgV2
	at[M](os.cr, "status")["observedGeneration"] = int64(2)
	os.mu.Unlock()

	readyStep := plan.Steps[1]
	readyTask := &Task{Target: target, Action: readyStep.Action, Op: v.Operation{ID: "op-cr-ready", Type: readyStep.Action.Type}}
	if err := k.Prepare(t.Context(), readyTask); err != nil {
		t.Fatalf("Prepare crReady failed: %v", err)
	}
	k.Execute(t.Context(), readyTask, false)
	if readyTask.Op.State != v.Succeeded {
		t.Fatalf("Execute crReady failed: %+v", readyTask.Op)
	}
	run.Steps = append(run.Steps, v.Attempt{Operation: readyTask.Op, StepID: readyStep.ID})

	if err := k.Verify(t.Context(), run); err != nil {
		t.Fatalf("Verify Operator run failed: %v", err)
	}
	if err := k.VerifyGate(t.Context(), run); err != nil {
		t.Fatalf("VerifyGate Operator run failed: %v", err)
	}

	// Verify policy.CheckRestore accepts our crPatch Change!
	if err := policy.CheckRestore(t.Context(), policy.Engine{DB: db}, "human:dba", target, patchTask.Op.Change); err != nil {
		t.Fatalf("policy.CheckRestore rejected crPatch Change: %v", err)
	}
	if order := workflow.RestoreOrder(run); len(order) != 1 || order[0] != "op-cr-patch" {
		t.Fatalf("unexpected RestoreOrder for Operator run: %v", order)
	}
}

func TestIntegrationDaemonWavePlanCheckPreimageRestoreAndPolicy(t *testing.T) {
	dm := newDaemonMockServer(t, true)
	db := newSecPropStore()
	target := v.Target{Namespace: "ops", App: "log-agent"}
	imgV1 := "registry.example.org/ops/agent@sha256:1111111111111111111111111111111111111111111111111111111111111111"
	imgV2 := "registry.example.org/ops/agent@sha256:2222222222222222222222222222222222222222222222222222222222222222"

	dm.ds = makeDaemonSetObj("ops", "log-agent", "ds-uid-int", imgV1, "OnDelete", 4)
	for i := range 4 {
		n := fmt.Sprintf("node-%d", i)
		role := "general"
		if i == 0 {
			role = "canary"
		}
		dm.nodes[n] = M{"apiVersion": "v1", "kind": "Node", "metadata": M{"name": n, "labels": M{"role": role}}}
		dm.pods[fmt.Sprintf("p-%d", i)] = makeDaemonPodObj("ops", fmt.Sprintf("p-%d", i), "ds-uid-int", n, "rev-1", imgV1, true)
	}
	db.seedBinding(target, res("DaemonSet", "log-agent"), v.BindingState{UID: "ds-uid-int"})
	seedPolicyRecord(t, db, "ds-pol", v.Policy{
		Rules: []v.Rule{{
			Subjects:   []string{"human:sre"},
			Namespaces: []string{"ops"},
			Apps:       []string{"log-agent"},
			Actions:    []string{"daemonPatch", "daemonWave", "decision", "rollback"},
			Resources:  map[string][]string{"DaemonSet": {"log-agent"}},
			Images:     []string{"registry.example.org/ops/agent@sha256:*"},
		}},
	})

	app := v.Application{
		Target:    target,
		Workload:  &v.WorkloadSpec{Kind: v.WorkloadDaemonSet, Name: "log-agent"},
		Strategy:  v.StrategyWave,
		Container: "agent",
		Waves: []v.DaemonWaveSpec{
			{Name: "canary", NodeSelector: map[string]string{"role": "canary"}, MaxUnavailable: 1},
			{Name: "all", Percent: 100, MaxUnavailable: 2},
		},
		Risk:     v.RiskPolicy{OnBreach: "pause", OnDecisionTimeout: "pause", DecisionTimeoutSeconds: 600},
		Versions: []v.Artifact{{Version: "v1.0.0", Image: imgV1}, {Version: "v2.0.0", Image: imgV2}},
	}
	plan, err := workflow.DaemonWavePlan(app, app.Versions[1], false, false)
	if err != nil {
		t.Fatalf("DaemonWavePlan failed: %v", err)
	}
	k := &Kubernetes{Client: dm.client, DB: db, PollInterval: 5 * time.Millisecond}

	run := &v.Run{
		ID:     "run-ds-1",
		Target: target,
		Plan:   plan,
		Release: &v.ReleaseRecord{
			WorkloadKind: v.WorkloadDaemonSet,
			Strategy:     v.StrategyWave,
		},
	}

	// Run daemonPatch -> wave 1 -> wave 2, verifying CheckPreimage, Verify, VerifyGate, and policy.CheckRestore!
	for _, stepIdx := range []int{0, 1, 3} {
		step := plan.Steps[stepIdx]
		task := &Task{Target: target, ApplicationContainer: "agent", Action: step.Action, Op: v.Operation{ID: "op-" + step.ID, Type: step.Action.Type}}
		if err := k.Prepare(t.Context(), task); err != nil {
			t.Fatalf("Prepare %s failed: %v", step.ID, err)
		}
		if err := CheckPreimage(run, task.Op.Change); err != nil {
			t.Fatalf("CheckPreimage %s failed: %v", step.ID, err)
		}
		k.Execute(t.Context(), task, false)
		if task.Op.State != v.Succeeded {
			t.Fatalf("Execute %s failed: %+v", step.ID, task.Op)
		}
		run.Steps = append(run.Steps, v.Attempt{Operation: task.Op, StepID: step.ID})
		if err := policy.CheckRestore(t.Context(), policy.Engine{DB: db}, "human:sre", target, task.Op.Change); err != nil {
			t.Fatalf("policy.CheckRestore rejected %s: %v", step.ID, err)
		}
	}
	if err := k.Verify(t.Context(), run); err != nil {
		t.Fatalf("Verify DaemonSet run failed: %v", err)
	}
	if err := k.VerifyGate(t.Context(), run); err != nil {
		t.Fatalf("VerifyGate DaemonSet run failed: %v", err)
	}
	dm.mu.Lock()
	for _, pod := range dm.pods {
		at[M](pod, "status")["conditions"] = []any{M{"type": "Ready", "status": "False"}}
		break
	}
	dm.mu.Unlock()
	assertCode(t, k.VerifyGate(t.Context(), run), "NOT_READY")
	order := workflow.RestoreOrder(run)
	if len(order) != 3 || order[0] != "op-daemonPatch" {
		t.Fatalf("expected [op-daemonPatch, wave2, wave1], got %v", order)
	}
}

func TestIntegrationBundleTaskAndScopePruneGuards(t *testing.T) {
	bm := newBundleMockServer(t)
	db := newSecPropStore()
	k := &Kubernetes{Client: bm.client, DB: db}
	bundle := sampleBundleSpec()
	bundle.Source = v.BundleSource{Repository: "registry.example.org/platform/shop-infra", TagPattern: "v[0-9]+\\.[0-9]+\\.[0-9]+"}
	bundle.Approval = v.ApprovalPolicy{Mode: "independent", RequireHuman: true, TTLSeconds: 1800}

	seedPolicyRecord(t, db, "bundle-pol", v.Policy{
		Rules: []v.Rule{{
			Subjects:   []string{"human:sre"},
			Namespaces: []string{"shop"},
			Apps:       []string{"infra"},
			Actions:    []string{"bundleApply", "rollback"},
			Resources:  map[string][]string{"ManifestBundle": {"infra"}},
		}},
	})

	digV1 := "sha256:1111111111111111111111111111111111111111111111111111111111111111"
	digV2 := "sha256:2222222222222222222222222222222222222222222222222222222222222222"
	plan, err := workflow.BundlePlan(bundle, "v2.0.0", digV2, false, false)
	if err != nil {
		t.Fatalf("BundlePlan failed: %v", err)
	}

	objs := []*unstructured.Unstructured{
		mustUnstructured(M{"apiVersion": "v1", "kind": "ConfigMap", "metadata": M{"name": "app-cfg", "namespace": "shop"}, "data": M{"v": "2"}}),
	}
	task := &Task{
		Target:               bundle.Target,
		Action:               plan.Steps[0].Action,
		Bundle:               &bundle,
		BundleObjects:        objs,
		BundlePreviousDigest: digV1,
		Op:                   v.Operation{ID: "op-bundle-apply", Type: "bundleApply"},
	}
	if err := k.Prepare(t.Context(), task); err != nil {
		t.Fatalf("Prepare bundleApply failed: %v", err)
	}
	k.Execute(t.Context(), task, false)
	if task.Op.State != v.Succeeded {
		t.Fatalf("Execute bundleApply failed: %+v", task.Op)
	}
	if err := policy.CheckRestore(t.Context(), policy.Engine{DB: db}, "human:sre", bundle.Target, task.Op.Change); err != nil {
		t.Fatalf("policy.CheckRestore rejected bundleApply Change: %v", err)
	}

	// Out-of-scope namespace prune MUST be rejected before hitting Kubernetes!
	outOfScopePrune := []v.BundleResourceDiff{{
		GVK: v.GVK{Group: "", Version: "v1", Kind: "ConfigMap"}, Namespace: "kube-system", Name: "coredns", Op: v.BundleOpPrune,
	}}
	_, err = k.BundleApply(t.Context(), bundle, "v2.0.0", digV2, objs, outOfScopePrune, "op-bad-prune")
	var f *v.Error
	if !errors.As(err, &f) || f.Code != v.CodeUnsupportedResource {
		t.Fatalf("expected UNSUPPORTED_RESOURCE for out-of-scope namespace prune, got %v", err)
	}

	// Out-of-scope Namespace object creation (e.g. Namespace/kube-system) MUST be rejected!
	nsBundle := bundle
	nsBundle.Scope.AllowedGVKs = append(append([]v.GVK{}, bundle.Scope.AllowedGVKs...), v.GVK{Group: "", Version: "v1", Kind: "Namespace"})
	badNS := []*unstructured.Unstructured{
		mustUnstructured(M{"apiVersion": "v1", "kind": "Namespace", "metadata": M{"name": "kube-system"}}),
	}
	_, err = k.BundleApply(t.Context(), nsBundle, "v2.0.0", digV2, badNS, nil, "op-bad-ns")
	if !errors.As(err, &f) || f.Code != v.CodeUnsupportedResource {
		t.Fatalf("expected UNSUPPORTED_RESOURCE for out-of-scope Namespace object, got %v", err)
	}
}

func TestIntegrationStatefulPartitionPlanRollbackAndPolicy(t *testing.T) {
	ms := newStatefulMockServer(t)
	db := newSecPropStore()
	target := v.Target{Namespace: "data", App: "redis"}
	imgV1 := "registry.example.org/data/redis@sha256:1111111111111111111111111111111111111111111111111111111111111111"
	imgV2 := "registry.example.org/data/redis@sha256:2222222222222222222222222222222222222222222222222222222222222222"

	p0 := int64(0)
	ms.sts = makeStatefulSetObj("data", "redis", "sts-uid-int", "redis-headless", imgV1, 5, "RollingUpdate", &p0, "rev-1", "rev-1", 5)
	for ord := range 5 {
		ms.pods[fmt.Sprintf("redis-%d", ord)] = makeStatefulPodObj("data", "redis", "sts-uid-int", ord, "rev-1", imgV1, true)
	}
	vctBefore := v.Digest(at[M](ms.sts, "spec")["volumeClaimTemplates"])
	db.seedBinding(target, res("StatefulSet", "redis"), v.BindingState{UID: "sts-uid-int"})
	seedPolicyRecord(t, db, "sts-pol", v.Policy{
		Rules: []v.Rule{{
			Subjects:    []string{"human:dba"},
			Namespaces:  []string{"data"},
			Apps:        []string{"redis"},
			Actions:     []string{"statefulPatch", "statefulPartition", "statefulReady", "decision", "rollback"},
			Resources:   map[string][]string{"StatefulSet": {"redis"}},
			Images:      []string{"registry.example.org/data/redis@sha256:*"},
			MaxReplicas: 10,
		}},
	})

	app := v.Application{
		Target: target,
		Workload: &v.WorkloadSpec{
			Kind:        v.WorkloadStatefulSet,
			Name:        "redis",
			ServiceName: "redis-headless",
		},
		Strategy:          v.StrategyPartition,
		Partitions:        []int{4, 2, 0},
		Container:         "redis",
		DataCompatibility: v.DataCompatibilityBackwardCompatible,
		Approval:          v.ApprovalPolicy{Mode: "independent", RequireHuman: true, StartUTC: "00:00", EndUTC: "23:59"},
		Risk:              v.RiskPolicy{OnBreach: "pause", OnDecisionTimeout: "pause", DecisionTimeoutSeconds: 600, MaxReplicas: 10},
		Versions: []v.Artifact{
			{Version: "v1.0.0", Image: imgV1, Replicas: 5},
			{Version: "v2.0.0", Image: imgV2, Replicas: 5},
		},
	}

	plan, err := workflow.StatefulPartitionPlan(app, app.Versions[1], false, false)
	if err != nil {
		t.Fatalf("StatefulPartitionPlan failed: %v", err)
	}
	k := &Kubernetes{Client: ms.client, DB: db}

	// 1. Preview full StatefulPartitionPlan.
	prev := v.Preview{Target: target, Allowed: true, Plan: plan, Impacts: make([]v.Impact, len(plan.Steps))}
	if err := k.Preview(t.Context(), &prev); err != nil || !prev.Allowed {
		t.Fatalf("Preview StatefulPartitionPlan failed: err=%v allowed=%v findings=%+v", err, prev.Allowed, prev.Findings)
	}

	run := &v.Run{
		ID:     "run-sts-int",
		Target: target,
		Plan:   plan,
		Release: &v.ReleaseRecord{
			WorkloadKind:      v.WorkloadStatefulSet,
			Strategy:          v.StrategyPartition,
			DataCompatibility: v.DataCompatibilityBackwardCompatible,
			RollbackScope:     v.RollbackScopeInPlaceCompatibleOnly,
		},
	}

	// 2. Run statefulPatch -> partition-4 -> statefulReady-4 -> partition-2 -> statefulReady-2.
	for _, stepID := range []string{"statefulPatch", "partition-4", "statefulReady-4", "partition-2", "statefulReady-2"} {
		idx := workflow.Index(plan, stepID)
		if idx < 0 {
			t.Fatalf("missing step %s in plan", stepID)
		}
		step := plan.Steps[idx]
		// Simulate K8s StatefulSet controller reconciling pods for partition before statefulReady.
		if step.Action.Type == "statefulReady" {
			p := int64(*step.Action.Partition)
			ms.mu.Lock()
			gen := int64(valueInt(at[M](ms.sts, "metadata")["generation"]))
			at[M](ms.sts, "status")["observedGeneration"] = gen
			at[M](ms.sts, "status")["currentRevision"] = "rev-1"
			at[M](ms.sts, "status")["updateRevision"] = "rev-2"
			at[M](ms.sts, "status")["updatedReplicas"] = 5 - p
			at[M](ms.sts, "status")["currentReplicas"] = p
			for ord := int64(0); ord < 5; ord++ {
				if ord >= p {
					ms.pods[fmt.Sprintf("redis-%d", ord)] = makeStatefulPodObj("data", "redis", "sts-uid-int", int(ord), "rev-2", imgV2, true)
				} else {
					ms.pods[fmt.Sprintf("redis-%d", ord)] = makeStatefulPodObj("data", "redis", "sts-uid-int", int(ord), "rev-1", imgV1, true)
				}
			}
			ms.mu.Unlock()
		}

		task := &Task{Target: target, ApplicationContainer: "redis", Action: step.Action, Op: v.Operation{ID: "op-" + step.ID, Type: step.Action.Type}}
		if err := k.Prepare(t.Context(), task); err != nil {
			t.Fatalf("Prepare %s failed: %v", step.ID, err)
		}
		if err := CheckPreimage(run, task.Op.Change); err != nil {
			t.Fatalf("CheckPreimage %s failed: %v", step.ID, err)
		}
		k.Execute(t.Context(), task, false)
		if task.Op.State != v.Succeeded {
			t.Fatalf("Execute %s failed: %+v", step.ID, task.Op)
		}
		run.Steps = append(run.Steps, v.Attempt{Operation: task.Op, StepID: step.ID})
	}

	if err := k.Verify(t.Context(), run); err != nil {
		t.Fatalf("Verify StatefulSet run failed: %v", err)
	}
	if err := k.VerifyGate(t.Context(), run); err != nil {
		t.Fatalf("VerifyGate StatefulSet run failed: %v", err)
	}

	// 3. Execute exact workflow.RestoreOrder ([op-partition-2, op-partition-4, op-statefulPatch])!
	order := workflow.RestoreOrder(run)
	wantOrder := []string{"op-partition-2", "op-partition-4", "op-statefulPatch"}
	if fmt.Sprint(order) != fmt.Sprint(wantOrder) {
		t.Fatalf("RestoreOrder=%v, want %v", order, wantOrder)
	}
	for _, opID := range order {
		orig := run.Find(opID)
		if orig == nil || orig.Change == nil {
			t.Fatalf("missing orig op %s", opID)
		}
		if err := policy.CheckRestore(t.Context(), policy.Engine{DB: db}, "human:dba", target, orig.Change); err != nil {
			t.Fatalf("policy.CheckRestore rejected %s: %v", opID, err)
		}
		undoTask := &Task{
			Target:               target,
			ApplicationContainer: "redis",
			Action:               v.Action{Type: orig.Type, Name: "redis"},
			Undo:                 orig.Change,
			InRestore:            true,
			Op:                   v.Operation{ID: "undo-" + opID, Type: orig.Type},
		}
		if err := k.Prepare(t.Context(), undoTask); err != nil {
			t.Fatalf("Prepare undo %s failed: %v", opID, err)
		}
		k.Execute(t.Context(), undoTask, false)
		if undoTask.Op.State != v.Succeeded {
			t.Fatalf("Execute undo %s failed: %+v", opID, undoTask.Op)
		}
	}

	// 4. The status update alone must not hide the three remaining v2 Pods.
	ms.mu.Lock()
	gen := int64(valueInt(at[M](ms.sts, "metadata")["generation"]))
	at[M](ms.sts, "status")["observedGeneration"] = gen
	at[M](ms.sts, "status")["currentRevision"] = "rev-1"
	at[M](ms.sts, "status")["updateRevision"] = "rev-1"
	at[M](ms.sts, "status")["updatedReplicas"] = int64(5)
	at[M](ms.sts, "status")["currentReplicas"] = int64(5)
	finalSpec := at[M](ms.sts, "spec")
	ms.mu.Unlock()

	if v.Digest(finalSpec["volumeClaimTemplates"]) != vctBefore {
		t.Fatal("volumeClaimTemplates changed during full StatefulSet rollback")
	}
	if ms.pvcDeletes.Load() != 0 || ms.pvcWrites.Load() != 0 || ms.stsDeletes.Load() != 0 {
		t.Fatalf("destructive calls occurred: pvcDeletes=%d pvcWrites=%d stsDeletes=%d", ms.pvcDeletes.Load(), ms.pvcWrites.Load(), ms.stsDeletes.Load())
	}
	stable := v.VersionRef{Version: "v1.0.0", Image: imgV1, Replicas: 5}
	if err := k.CheckStable(t.Context(), app, stable); !isFault(err, "RESOURCE_DRIFT") {
		t.Fatalf("rollback accepted stale Pods before reconciliation: %v", err)
	}
	ms.mu.Lock()
	for ord := 2; ord < 5; ord++ {
		ms.pods[fmt.Sprintf("redis-%d", ord)] = makeStatefulPodObj("data", "redis", "sts-uid-int", ord, "rev-1", imgV1, true)
	}
	ms.mu.Unlock()
	if err := k.CheckStable(t.Context(), app, stable); err != nil {
		t.Fatalf("CheckStable after rollback failed: %v", err)
	}
}

func TestRegressionDaemonSetVerifyRestoreRetiredBindingAndUndoDispatch(t *testing.T) {
	// 1. Verify() must dispatch DaemonSet restore readiness to daemonStableReady (not deploymentFacts).
	dm := newDaemonMockServer(t, true)
	db := newSecPropStore()
	target := v.Target{Namespace: "ops", App: "log-agent"}
	imgV1 := "registry.example.org/ops/agent@sha256:1111"
	dm.ds = makeDaemonSetObj("ops", "log-agent", "ds-uid-vfy", imgV1, "OnDelete", 3)
	k := &Kubernetes{Client: dm.client, DB: db}

	run := &v.Run{
		ID:      "run-ds-restore-vfy",
		Target:  target,
		Restore: &v.Restore{State: v.Running},
		Steps: []v.Attempt{
			{Operation: v.Operation{
				ID: "op-patch", State: v.Succeeded,
				Change: &v.Change{
					Resource: res("DaemonSet", "log-agent"), UID: "ds-uid-vfy", Container: "agent",
					After: v.Patch{"image": imgV1, "updateStrategy": M{"type": "OnDelete"}},
				},
			}},
			{UndoOf: "ready:op-patch", Operation: v.Operation{
				ID: "op-ready-undo", State: v.Succeeded,
				Result: M{"uid": "ds-uid-vfy"},
			}},
		},
	}
	if err := k.Verify(t.Context(), run); err != nil {
		t.Fatalf("Verify() failed on healthy restored DaemonSet: %v", err)
	}
	// Mark DaemonSet unready (numberUnavailable=1) -> Verify() MUST catch it as RESOURCE_DRIFT!
	dm.mu.Lock()
	at[M](dm.ds, "status")["numberReady"] = int64(2)
	at[M](dm.ds, "status")["numberUnavailable"] = int64(1)
	dm.mu.Unlock()
	var fault *v.Error
	if err := k.Verify(t.Context(), run); !errors.As(err, &fault) || fault.Code != "RESOURCE_DRIFT" {
		t.Fatalf("Verify() missed unready restored DaemonSet: got %v, want RESOURCE_DRIFT", err)
	}

	// 2. Retired binding owned by another target MUST produce OWNERSHIP_CONFLICT in BundlePreview/BundleAdoptPreview.
	bm := newBundleMockServer(t)
	db2 := newSecPropStore()
	kb := &Kubernetes{Client: bm.client, DB: db2}
	bundle := sampleBundleSpec()
	otherTarget := v.Target{Namespace: "shop", App: "orders"}
	db2.seedBinding(otherTarget, res("ConfigMap", "shared-cm"), v.BindingState{RetiredUID: "old-retired-uid"})
	cmObjs := []*unstructured.Unstructured{
		mustUnstructured(M{"apiVersion": "v1", "kind": "ConfigMap", "metadata": M{"name": "shared-cm", "namespace": "shop"}, "data": M{"a": "1"}}),
	}
	prev, err := kb.BundlePreview(t.Context(), bundle, "v1", "sha256:1111", cmObjs, nil, false)
	if err != nil {
		t.Fatalf("BundlePreview error: %v", err)
	}
	if prev.Allowed || len(prev.Findings) == 0 || prev.Findings[0].Code != v.CodeOwnershipConflict {
		t.Fatalf("expected OWNERSHIP_CONFLICT for other-target retired binding in BundlePreview, got %+v", prev)
	}
	adoptPrev, err := kb.BundleAdoptPreview(t.Context(), bundle, "v1", "sha256:1111", cmObjs)
	if err != nil {
		t.Fatalf("BundleAdoptPreview error: %v", err)
	}
	if adoptPrev.Allowed || len(adoptPrev.Findings) == 0 || adoptPrev.Findings[0].Code != v.CodeOwnershipConflict {
		t.Fatalf("expected OWNERSHIP_CONFLICT for other-target retired binding in BundleAdoptPreview, got %+v", adoptPrev)
	}

	// 3. Undo dispatch safety: action.Type="rollback" on daemonWave, crPatch, or bundleApply MUST return 422 INVALID_ACTION cleanly.
	for _, tc := range []struct {
		name string
		undo *v.Change
	}{
		{"daemonWave", &v.Change{Resource: res("DaemonSet", "log-agent"), UID: "ds-1", After: v.Patch{"wave": "canary"}}},
		{"bundleApply", &v.Change{Resource: res("ManifestBundle", "infra"), After: v.Patch{"bundleDigest": "sha256:1111"}}},
		{"crPatch", &v.Change{Resource: res("Cluster", "orders-pg"), UID: "cr-1", After: v.Patch{"apiVersion": "postgresql.cnpg.io/v1", "image": "pg:16", ".spec.imageName": "pg:16"}}},
	} {
		t.Run("undo-dispatch/"+tc.name, func(t *testing.T) {
			task := &Task{
				Target:    target,
				Action:    v.Action{Type: "rollback"},
				Undo:      tc.undo,
				InRestore: true,
				Op:        v.Operation{ID: "op-bad-undo-" + tc.name, Change: tc.undo},
			}
			var f *v.Error
			if err := k.Prepare(t.Context(), task); !errors.As(err, &f) || f.Code != "INVALID_ACTION" {
				t.Fatalf("Prepare(%s rollback): got err=%v, want INVALID_ACTION", tc.name, err)
			}
			k.Execute(t.Context(), task, false)
			if task.Op.State != v.Failed || task.Op.Code != "INVALID_ACTION" {
				t.Fatalf("Execute(%s rollback): got state=%s code=%s, want Failed/INVALID_ACTION", tc.name, task.Op.State, task.Op.Code)
			}
		})
	}
}
