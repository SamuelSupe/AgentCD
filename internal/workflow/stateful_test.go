package workflow

import (
	"slices"
	"strings"
	"testing"
	"time"

	v "agentcd/api/v1alpha1"
)

func testStatefulApp() v.Application {
	return v.Application{
		Target: v.Target{Namespace: "data", App: "redis"},
		Workload: &v.WorkloadSpec{
			Kind:        v.WorkloadStatefulSet,
			Name:        "redis",
			ServiceName: "redis-headless",
		},
		Strategy:          v.StrategyPartition,
		Partitions:        []int{4, 2, 0},
		Container:         "redis",
		DataCompatibility: v.DataCompatibilityForwardOnly,
		Approval: v.ApprovalPolicy{
			Mode:         "independent",
			RequireHuman: true,
			TTLSeconds:   1800,
			StartUTC:     "01:00",
			EndUTC:       "05:00",
		},
		Hooks: &v.ReleaseHooks{
			PreDeploy:     &v.HookSpec{Template: "redis-backup-quorum-check", TimeoutSeconds: 180},
			PostPartition: &v.HookSpec{Template: "redis-repl-lag-check", TimeoutSeconds: 120, OnFailure: "pause"},
			PostPromote:   &v.HookSpec{Template: "redis-cluster-verify", TimeoutSeconds: 120},
		},
		Risk: v.RiskPolicy{
			OnBreach:               "pause",
			OnDecisionTimeout:      "pause",
			DecisionTimeoutSeconds: 1800,
		},
		Versions: []v.Artifact{
			{Version: "v7.2.0", Image: "registry.example.org/data/redis@sha256:" + strings.Repeat("1", 64), Replicas: 5},
			{Version: "v7.2.1", Image: "registry.example.org/data/redis@sha256:" + strings.Repeat("2", 64), Replicas: 5},
		},
	}
}

func testOperatorApp() v.Application {
	return v.Application{
		Target: v.Target{Namespace: "db", App: "orders-pg"},
		Workload: &v.WorkloadSpec{
			Kind:         v.WorkloadCustomResource,
			APIVersion:   "postgresql.cnpg.io/v1",
			ResourceKind: "Cluster",
			Name:         "orders-pg",
			ManagedFields: &v.ManagedFieldsSpec{
				ImagePath:  ".spec.imageName",
				ConfigPath: ".spec.postgresql.parameters",
			},
			Readiness: &v.CRReadinessSpec{
				ImagePath: ".status.image",
				Conditions: []v.CRCondition{
					{Path: ".status.phase", Equals: "Cluster in healthy state"},
				},
			},
		},
		Strategy: v.StrategyOperator,
		Approval: v.ApprovalPolicy{
			Mode:         "dual",
			RequireHuman: true,
			TTLSeconds:   1800,
			StartUTC:     "01:00",
			EndUTC:       "05:00",
		},
		Hooks: &v.ReleaseHooks{
			PreDeploy:   &v.HookSpec{Template: "pg-backup-check", TimeoutSeconds: 120},
			PostPromote: &v.HookSpec{Template: "pg-replication-verify", TimeoutSeconds: 120, OnFailure: "pause"},
		},
		Versions: []v.Artifact{
			{
				Version: "v16.4",
				Image:   "registry.example.org/db/pg@sha256:" + strings.Repeat("a", 64),
				Config:  map[string]string{"max_connections": "500"},
			},
		},
	}
}

func testDaemonSetApp() v.Application {
	return v.Application{
		Target: v.Target{Namespace: "obs", App: "fluent-bit"},
		Workload: &v.WorkloadSpec{
			Kind: v.WorkloadDaemonSet,
			Name: "fluent-bit",
		},
		Strategy:  v.StrategyWave,
		Container: "fluent-bit",
		Waves: []v.DaemonWaveSpec{
			{Name: "canary", NodeSelector: map[string]string{"canary": "true"}, MaxUnavailable: 1},
			{Name: "wave-20", Percent: 20, MaxUnavailable: 2},
			{Name: "wave-100", Percent: 100, MaxUnavailable: 5},
		},
		Approval: v.ApprovalPolicy{Mode: "independent", RequireHuman: true, TTLSeconds: 900},
		Hooks: &v.ReleaseHooks{
			PreDeploy:   &v.HookSpec{Template: "node-check", TimeoutSeconds: 60},
			PostPromote: &v.HookSpec{Template: "ingest-verify", TimeoutSeconds: 60},
		},
		Versions: []v.Artifact{
			{Version: "v3.1.0", Image: "registry.example.org/obs/fluent-bit@sha256:" + strings.Repeat("d", 64)},
		},
	}
}

func TestStatefulSetValidationGovernanceAndPlan(t *testing.T) {
	app := testStatefulApp()
	if err := Application(app); err != nil {
		t.Fatalf("valid StatefulSet app rejected: %v", err)
	}
	// Default DataCompatibility when omitted is forwardOnly.
	appDefaultCompat := testStatefulApp()
	appDefaultCompat.DataCompatibility = ""
	if err := Application(appDefaultCompat); err != nil {
		t.Fatalf("StatefulSet with default dataCompatibility rejected: %v", err)
	}
	if appDefaultCompat.EffectiveDataCompatibility() != v.DataCompatibilityForwardOnly {
		t.Fatalf("expected default forwardOnly, got %q", appDefaultCompat.EffectiveDataCompatibility())
	}
	if appDefaultCompat.EffectiveRollbackScope() != v.RollbackScopeFreezeOnlyDataIrreversible {
		t.Fatalf("expected FreezeOnlyDataIrreversible, got %q", appDefaultCompat.EffectiveRollbackScope())
	}

	// Hooks must not change Topology; partitions and dataCompatibility must change Topology.
	noHooks := testStatefulApp()
	noHooks.Hooks = nil
	if Topology(app) != Topology(noHooks) {
		t.Fatal("hooks must not alter StatefulSet Topology")
	}
	diffParts := testStatefulApp()
	diffParts.Partitions = []int{3, 0}
	if Topology(app) == Topology(diffParts) {
		t.Fatal("changing partitions must change StatefulSet Topology")
	}

	// Governance & partition rejections.
	badCases := []struct {
		name string
		edit func(*v.Application)
	}{
		{"autonomous-mode", func(a *v.Application) { a.Approval.Mode = "autonomous" }},
		{"evidence-mode", func(a *v.Application) { a.Approval.Mode = "evidence" }},
		{"empty-mode", func(a *v.Application) { a.Approval.Mode = "" }},
		{"requireHuman-false", func(a *v.Application) { a.Approval.RequireHuman = false }},
		{"missing-utc-window", func(a *v.Application) { a.Approval.StartUTC, a.Approval.EndUTC = "", "" }},
		{"same-utc-window", func(a *v.Application) { a.Approval.StartUTC, a.Approval.EndUTC = "01:00", "01:00" }},
		{"bad-utc-format", func(a *v.Application) { a.Approval.StartUTC = "25:99" }},
		{"forwardOnly-onBreach-rollback", func(a *v.Application) { a.Risk.OnBreach = "rollback" }},
		{"forwardOnly-onTimeout-rollback", func(a *v.Application) { a.Risk.OnDecisionTimeout = "rollback" }},
		{"forwardOnly-postPromote-rollback", func(a *v.Application) { a.Hooks.PostPromote.OnFailure = "rollback" }},
		{"single-partition", func(a *v.Application) { a.Partitions = []int{0} }},
		{"too-many-partitions", func(a *v.Application) { a.Partitions = []int{6, 5, 4, 3, 2, 1, 0} }},
		{"non-descending-partitions", func(a *v.Application) { a.Partitions = []int{2, 4, 0} }},
		{"duplicate-partitions", func(a *v.Application) { a.Partitions = []int{4, 4, 0} }},
		{"not-ending-zero", func(a *v.Application) { a.Partitions = []int{4, 2, 1} }},
		{"replicas-le-first-partition", func(a *v.Application) { a.Versions[0].Replicas = 4 }},
		{"wrong-strategy", func(a *v.Application) { a.Strategy = v.StrategyCanary }},
		{"postDeploy-hook-disallowed", func(a *v.Application) { a.Hooks.PostDeploy = &v.HookSpec{Template: "h"} }},
		{"postPartition-invalid-rollback", func(a *v.Application) { a.Hooks.PostPartition.OnFailure = "rollback" }},
		{"postPartition-invalid-review", func(a *v.Application) { a.Hooks.PostPartition.OnFailure = "review" }},
		{"postPartition-invalid-timeout-review", func(a *v.Application) { a.Hooks.PostPartition.OnTimeout = "review" }},
		{"bad-compat-value", func(a *v.Application) { a.DataCompatibility = "maybe" }},
	}
	for _, tc := range badCases {
		t.Run(tc.name, func(t *testing.T) {
			a := testStatefulApp()
			tc.edit(&a)
			if err := Application(a); err == nil {
				t.Fatalf("expected Application() to reject %s", tc.name)
			}
		})
	}

	// backwardCompatible allows explicit rollback risk policy.
	bc := testStatefulApp()
	bc.DataCompatibility = v.DataCompatibilityBackwardCompatible
	bc.Risk.OnBreach = "rollback"
	if err := Application(bc); err != nil {
		t.Fatalf("backwardCompatible StatefulSet rejected: %v", err)
	}

	// Verify StatefulPartitionPlan step order, partition=replicas lock, and postPartition hook recognition.
	appWithCfg := testStatefulApp()
	appWithCfg.Versions[0].ConfigMap = "redis-cfg-v1"
	appWithCfg.Versions[0].Config = map[string]string{"maxmemory": "1gb"}
	appWithCfg.Versions[1].ConfigMap = "redis-cfg-v2"
	appWithCfg.Versions[1].Config = map[string]string{"maxmemory": "2gb"}

	plan, err := StatefulPartitionPlan(appWithCfg, appWithCfg.Versions[1], false, false)
	if err != nil {
		t.Fatalf("StatefulPartitionPlan failed: %v", err)
	}
	wantIDs := []string{
		"hook_preDeploy", "config", "statefulPatch",
		"partition-4", "statefulReady-4", "hook_postPartition_4", "reviewPartition-4",
		"partition-2", "statefulReady-2", "hook_postPartition_2", "reviewPartition-2",
		"partition-0", "statefulReady-0", "hook_postPartition_0", "hook_postPromote", "reviewPartition-0",
	}
	gotIDs := make([]string, len(plan.Steps))
	for i, s := range plan.Steps {
		gotIDs[i] = s.ID
	}
	if !slices.Equal(gotIDs, wantIDs) {
		t.Fatalf("plan step order = %v, want %v", gotIDs, wantIDs)
	}
	patchStep := plan.Steps[Index(plan, "statefulPatch")]
	if patchStep.Action.Partition == nil || *patchStep.Action.Partition != 5 {
		t.Fatalf("statefulPatch must lock partition=replicas(5) so 0 pods restart, got %+v", patchStep.Action.Partition)
	}
	if stage, ok := HookStageOfStep("hook_postPartition_4"); !ok || stage != "postPartition" {
		t.Fatalf("HookStageOfStep failed for hook_postPartition_4: %q %v", stage, ok)
	}
	if eff := EffectiveHook("postPartition", &v.HookSpec{Template: "chk"}); eff.OnFailure != "pause" || eff.OnInconclusive != "pause" || eff.OnTimeout != "pause" || eff.TimeoutSeconds != 60 {
		t.Fatalf("unexpected EffectiveHook(postPartition): %+v", eff)
	}
	// Verify ApplicationPlan dispatches identically.
	plan2, err := ApplicationPlan(appWithCfg, appWithCfg.Versions[1], v.Slot{}, false, false)
	if err != nil || v.Digest(plan) != v.Digest(plan2) {
		t.Fatalf("ApplicationPlan dispatch diverged from StatefulPartitionPlan: err=%v", err)
	}
	// Verify forwardOnly decision timeout freezes (Paused/Suspended), NEVER auto-rolls back or fails.
	t0 := time.Date(2026, 12, 30, 2, 0, 0, 0, time.UTC)
	run := &v.Run{
		ID:       "run-sts-timeout",
		Target:   appWithCfg.Target,
		Subject:  "human:dba",
		State:    v.Running,
		Revision: 1,
		Plan:     plan,
		Control:  v.Control{Mode: v.Managed, Epoch: 1, Holder: "human:dba"},
		Release: &v.ReleaseRecord{
			Strategy:          v.StrategyPartition,
			WorkloadKind:      v.WorkloadStatefulSet,
			DataCompatibility: v.DataCompatibilityForwardOnly,
			RollbackScope:     v.RollbackScopeFreezeOnlyDataIrreversible,
			Risk:              EffectiveRisk(appWithCfg),
		},
	}
	for _, s := range plan.Steps {
		if s.ID == "reviewPartition-4" {
			break
		}
		a := Start(run, s, 1, 1, 1, "human:dba", t0)
		a.State, a.EndedAt = v.Succeeded, &t0
		run.Steps = append(run.Steps, a)
	}
	lookup := func(a *v.Attempt) v.Step { return plan.Steps[Index(plan, a.StepID)] }
	if !Advance(run, t0.Add(time.Second), lookup) || run.State != v.Running {
		t.Fatalf("expected reviewPartition-4 to start, state=%s", run.State)
	}
	if !Advance(run, t0.Add(2000*time.Second), lookup) {
		t.Fatal("expected timeout advance")
	}
	if run.State != v.Paused || run.Control.Mode != v.Suspended || run.Restore != nil {
		t.Fatalf("forwardOnly timeout must freeze (Paused/Suspended) without rollback, got state=%s mode=%s restore=%+v", run.State, run.Control.Mode, run.Restore)
	}
}

func TestPropertyStatefulPlanStepBudgetAllPartitionsAndHooks(t *testing.T) {
	for k := 2; k <= v.MaxStatefulPartitions; k++ {
		parts := make([]int, k)
		for i := range k - 1 {
			parts[i] = k - i
		}
		parts[k-1] = 0
		for _, withPostPart := range []bool{false, true} {
			for _, withCfg := range []bool{false, true} {
				app := testStatefulApp()
				app.Partitions = parts
				app.Versions[0].Replicas = k + 1
				app.Versions[1].Replicas = k + 1
				if withCfg {
					app.Versions[0].ConfigMap, app.Versions[0].Config = "cm-1", map[string]string{"k": "1"}
					app.Versions[1].ConfigMap, app.Versions[1].Config = "cm-2", map[string]string{"k": "2"}
				}
				if !withPostPart {
					app.Hooks.PostPartition = nil
				}
				if err := Application(app); err != nil {
					t.Fatalf("k=%d postPart=%v cfg=%v rejected: %v", k, withPostPart, withCfg, err)
				}
				plan, err := StatefulPartitionPlan(app, app.Versions[1], false, false)
				if err != nil {
					t.Fatalf("k=%d postPart=%v cfg=%v plan failed: %v", k, withPostPart, withCfg, err)
				}
				if len(plan.Steps) > v.MaxSteps || v.Size(plan) > v.MaxPlan {
					t.Fatalf("k=%d postPart=%v cfg=%v exceeded budget: steps=%d size=%d", k, withPostPart, withCfg, len(plan.Steps), v.Size(plan))
				}
			}
		}
	}
}

func TestOperatorCustomResourceValidationAndPlan(t *testing.T) {
	app := testOperatorApp()
	if err := Application(app); err != nil {
		t.Fatalf("valid Operator CR app rejected: %v", err)
	}
	if app.EffectiveDataCompatibility() != v.DataCompatibilityForwardOnly {
		t.Fatalf("expected default forwardOnly for CR, got %q", app.EffectiveDataCompatibility())
	}
	plan, err := OperatorPlan(app, app.Versions[0], false)
	if err != nil {
		t.Fatalf("OperatorPlan failed: %v", err)
	}
	wantIDs := []string{"hook_preDeploy", "crPatch", "crReady", "hook_postPromote", "review100"}
	gotIDs := make([]string, len(plan.Steps))
	for i, s := range plan.Steps {
		gotIDs[i] = s.ID
	}
	if !slices.Equal(gotIDs, wantIDs) {
		t.Fatalf("OperatorPlan steps = %v, want %v", gotIDs, wantIDs)
	}
	if plan.Steps[1].Action.ManagedFields == nil || plan.Steps[1].Action.ManagedFields.ImagePath != ".spec.imageName" {
		t.Fatalf("crPatch missing managedFields: %+v", plan.Steps[1].Action)
	}
	if plan.Steps[2].Action.Readiness == nil || len(plan.Steps[2].Action.Readiness.Conditions) != 1 {
		t.Fatalf("crReady missing readiness conditions: %+v", plan.Steps[2].Action)
	}
	app.Workload.Readiness.Conditions[0].Path = ".status.conditions[type=example.org/Ready].status"
	if _, err := OperatorPlan(app, app.Versions[0], false); err != nil {
		t.Fatalf("qualified Kubernetes condition rejected: %v", err)
	}

	// Reject invalid CR specs.
	for _, tc := range []struct {
		name string
		edit func(*v.Application)
	}{
		{"missing-imagePath", func(a *v.Application) { a.Workload.ManagedFields.ImagePath = "" }},
		{"non-spec-imagePath", func(a *v.Application) { a.Workload.ManagedFields.ImagePath = ".metadata.name" }},
		{"overlapping-configPath", func(a *v.Application) { a.Workload.ManagedFields.ConfigPath = ".spec.imageName.sub" }},
		{"missing-readiness-conditions", func(a *v.Application) { a.Workload.Readiness.Conditions = nil }},
		{"non-status-condition", func(a *v.Application) { a.Workload.Readiness.Conditions[0].Path = ".spec.phase" }},
		{"invalid-selector", func(a *v.Application) { a.Workload.Readiness.Conditions[0].Path = ".status.conditions[type=].status" }},
		{"invalid-qualified-type", func(a *v.Application) {
			a.Workload.Readiness.Conditions[0].Path = ".status.conditions[type=bad..domain/Ready].status"
		}},
		{"selector-in-write-path", func(a *v.Application) { a.Workload.ManagedFields.ImagePath = ".spec.items[type=Ready].image" }},
		{"core-secret-smuggle", func(a *v.Application) { a.Workload.APIVersion, a.Workload.ResourceKind = "v1", "Secret" }},
		{"crd-secret-kind", func(a *v.Application) { a.Workload.ResourceKind = "Secret" }},
		{"autonomous-approval", func(a *v.Application) { a.Approval.Mode = "autonomous" }},
		{"requireHuman-false", func(a *v.Application) { a.Approval.RequireHuman = false }},
		{"missing-window", func(a *v.Application) { a.Approval.StartUTC, a.Approval.EndUTC = "", "" }},
		{"forwardOnly-rollback", func(a *v.Application) { a.Risk.OnBreach = "rollback" }},
		{"postPartition-disallowed", func(a *v.Application) { a.Hooks.PostPartition = &v.HookSpec{Template: "chk"} }},
		{"config-without-configPath", func(a *v.Application) { a.Workload.ManagedFields.ConfigPath = "" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := testOperatorApp()
			tc.edit(&a)
			if err := Application(a); err == nil {
				t.Fatalf("expected Operator CR %s to be rejected", tc.name)
			}
		})
	}
}

func TestDaemonSetWaveValidationAndPlan(t *testing.T) {
	app := testDaemonSetApp()
	if err := Application(app); err != nil {
		t.Fatalf("valid DaemonSet app rejected: %v", err)
	}
	plan, err := DaemonWavePlan(app, app.Versions[0], false, false)
	if err != nil {
		t.Fatalf("DaemonWavePlan failed: %v", err)
	}
	wantIDs := []string{
		"hook_preDeploy", "daemonPatch",
		"daemonWave-1", "reviewWave-1",
		"daemonWave-2", "reviewWave-2",
		"daemonWave-3", "hook_postPromote", "reviewWave-3",
	}
	gotIDs := make([]string, len(plan.Steps))
	for i, s := range plan.Steps {
		gotIDs[i] = s.ID
	}
	if !slices.Equal(gotIDs, wantIDs) {
		t.Fatalf("DaemonWavePlan steps = %v, want %v", gotIDs, wantIDs)
	}
	if len(plan.Steps) > v.MaxSteps {
		t.Fatalf("DaemonWavePlan exceeded MaxSteps: %d", len(plan.Steps))
	}

	for _, tc := range []struct {
		name string
		edit func(*v.Application)
	}{
		{"zero-waves", func(a *v.Application) { a.Waves = nil }},
		{"six-waves", func(a *v.Application) {
			a.Waves = []v.DaemonWaveSpec{
				{Percent: 10, MaxUnavailable: 1}, {Percent: 20, MaxUnavailable: 1}, {Percent: 40, MaxUnavailable: 1},
				{Percent: 60, MaxUnavailable: 1}, {Percent: 80, MaxUnavailable: 1}, {Percent: 100, MaxUnavailable: 1},
			}
		}},
		{"missing-maxUnavailable", func(a *v.Application) { a.Waves[0].MaxUnavailable = 0 }},
		{"empty-wave-target", func(a *v.Application) { a.Waves[0].NodeSelector, a.Waves[0].Percent = nil, 0 }},
		{"non-increasing-percent", func(a *v.Application) { a.Waves[1].Percent, a.Waves[2].Percent = 50, 50 }},
		{"percent-not-ending-100", func(a *v.Application) { a.Waves[2].Percent = 80 }},
		{"duplicate-wave-name", func(a *v.Application) { a.Waves[1].Name = a.Waves[0].Name }},
		{"wrong-strategy", func(a *v.Application) { a.Strategy = v.StrategyPartition }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := testDaemonSetApp()
			tc.edit(&a)
			if err := Application(a); err == nil {
				t.Fatalf("expected DaemonSet %s to be rejected", tc.name)
			}
		})
	}
}

func TestRestoreOrderAndHasRestorableWriteStatefulDaemonBundle(t *testing.T) {
	mkAttempt := func(id, typ, kind, name string, created bool) v.Attempt {
		return v.Attempt{
			StepID: id,
			Operation: v.Operation{
				ID: id, Type: typ, State: v.Succeeded,
				Change: &v.Change{Resource: v.Resource{Kind: kind, Name: name}, Created: created, UID: "u-" + name},
			},
		}
	}

	// 1. forwardOnly StatefulSet & CR (both explicit and default empty DataCompatibility) NEVER allow automatic rollback!
	for _, tc := range []struct {
		name  string
		rel   *v.ReleaseRecord
		steps []v.Attempt
	}{
		{
			name: "sts-explicit-forwardOnly",
			rel:  &v.ReleaseRecord{WorkloadKind: v.WorkloadStatefulSet, DataCompatibility: v.DataCompatibilityForwardOnly},
			steps: []v.Attempt{
				mkAttempt("patch-1", "statefulPatch", "StatefulSet", "redis", false),
				mkAttempt("part-4", "statefulPartition", "StatefulSet", "redis", false),
			},
		},
		{
			name: "sts-default-forwardOnly",
			rel:  &v.ReleaseRecord{WorkloadKind: v.WorkloadStatefulSet},
			steps: []v.Attempt{
				mkAttempt("patch-1", "statefulPatch", "StatefulSet", "redis", false),
			},
		},
		{
			name: "cr-forwardOnly",
			rel:  &v.ReleaseRecord{WorkloadKind: v.WorkloadCustomResource, DataCompatibility: v.DataCompatibilityForwardOnly},
			steps: []v.Attempt{
				mkAttempt("cr-1", "crPatch", "Cluster", "orders-pg", false),
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := &v.Run{Release: tc.rel, Steps: tc.steps}
			if !IsForwardOnly(r) {
				t.Fatalf("%s: expected IsForwardOnly=true", tc.name)
			}
			if HasRestorableWrite(r) {
				t.Fatalf("%s: forwardOnly must report HasRestorableWrite=false", tc.name)
			}
			if ops := RestoreOrder(r); len(ops) != 0 {
				t.Fatalf("%s: forwardOnly must return empty RestoreOrder, got %v", tc.name, ops)
			}
		})
	}

	// 2. backwardCompatible StatefulSet: unwind statefulPartition in reverse order (p -> ... -> replicas)
	// so live state matches statefulPatch.After, then undo statefulPatch (image -> v1, partition -> 0), then created ConfigMap last!
	stsBC := &v.Run{
		Release: &v.ReleaseRecord{
			WorkloadKind:      v.WorkloadStatefulSet,
			DataCompatibility: v.DataCompatibilityBackwardCompatible,
			RollbackScope:     v.RollbackScopeInPlaceCompatibleOnly,
			Stable:            &v.VersionRef{Slot: v.Slot{Deployment: "redis"}},
		},
		Steps: []v.Attempt{
			mkAttempt("cfg-new", "config", "ConfigMap", "redis-cfg-v2", true),
			mkAttempt("patch-1", "statefulPatch", "StatefulSet", "redis", false),
			mkAttempt("part-4", "statefulPartition", "StatefulSet", "redis", false),
			mkAttempt("part-2", "statefulPartition", "StatefulSet", "redis", false),
		},
	}
	if !HasRestorableWrite(stsBC) {
		t.Fatal("backwardCompatible StatefulSet should have restorable write")
	}
	if got, want := RestoreOrder(stsBC), []string{"part-2", "part-4", "patch-1", "readyStable:redis", "cfg-new"}; !slices.Equal(got, want) {
		t.Fatalf("StatefulSet RestoreOrder = %v, want %v", got, want)
	}

	// 3. backwardCompatible CustomResource: restores crPatch.
	crBC := &v.Run{
		Release: &v.ReleaseRecord{WorkloadKind: v.WorkloadCustomResource, DataCompatibility: v.DataCompatibilityBackwardCompatible, Stable: &v.VersionRef{Slot: v.Slot{Deployment: "orders-pg"}}},
		Steps:   []v.Attempt{mkAttempt("cr-1", "crPatch", "Cluster", "orders-pg", false)},
	}
	if !HasRestorableWrite(crBC) || !slices.Equal(RestoreOrder(crBC), []string{"cr-1", "readyStable:orders-pg"}) {
		t.Fatalf("backwardCompatible CR RestoreOrder = %v", RestoreOrder(crBC))
	}

	// 4. DaemonSet: restore template (daemonPatch) + affected waves in reverse order + created ConfigMap last.
	dsRun := &v.Run{
		Release: &v.ReleaseRecord{WorkloadKind: v.WorkloadDaemonSet, Strategy: v.StrategyWave, Stable: &v.VersionRef{Slot: v.Slot{Deployment: "fluent-bit"}}},
		Steps: []v.Attempt{
			mkAttempt("cfg-ds", "config", "ConfigMap", "fb-v2", true),
			mkAttempt("ds-patch", "daemonPatch", "DaemonSet", "fluent-bit", false),
			mkAttempt("wave-1", "daemonWave", "DaemonSet", "fluent-bit", false),
			mkAttempt("wave-2", "daemonWave", "DaemonSet", "fluent-bit", false),
		},
	}
	if !HasRestorableWrite(dsRun) {
		t.Fatal("DaemonSet should have restorable write")
	}
	if got, want := RestoreOrder(dsRun), []string{"ds-patch", "wave-2", "wave-1", "readyStable:fluent-bit", "cfg-ds"}; !slices.Equal(got, want) {
		t.Fatalf("DaemonSet RestoreOrder = %v, want %v", got, want)
	}
	// A failed first wave may have replaced Pods even before it saw a
	// single Ready successor. An unsent attempt has no such effects.
	for _, state := range []string{v.Failed, v.Cancelled} {
		dsRun.Steps[2].State, dsRun.Steps[2].Sent = state, true
		dsRun.Steps[3].State, dsRun.Steps[3].Sent = state, false
		if got, want := RestoreOrder(dsRun), []string{"ds-patch", "wave-1", "readyStable:fluent-bit", "cfg-ds"}; !slices.Equal(got, want) {
			t.Fatalf("DaemonSet %s wave RestoreOrder = %v, want %v", state, got, want)
		}
	}

	// 5. ManifestBundle: single reverse bundleApply op.
	bndRun := &v.Run{
		Bundle: &v.BundleRecord{Stable: &v.BundleVersionRef{Version: "v1", Digest: "sha256:" + strings.Repeat("1", 64)}},
		Steps:  []v.Attempt{mkAttempt("apply-1", "bundleApply", "ManifestBundle", "infra", false)},
	}
	if !HasRestorableWrite(bndRun) || !slices.Equal(RestoreOrder(bndRun), []string{"apply-1"}) {
		t.Fatalf("Bundle RestoreOrder = %v", RestoreOrder(bndRun))
	}

	// 6. Deployment rejects StatefulSet/DaemonSet fields and postPartition hook.
	depApp := hookTestBGApp(&v.ReleaseHooks{PostPartition: &v.HookSpec{Template: "chk"}})
	if Application(depApp) == nil {
		t.Fatal("Deployment must reject postPartition hook")
	}
	depApp.Hooks = nil
	depApp.Partitions = []int{2, 0}
	if Application(depApp) == nil {
		t.Fatal("Deployment must reject partitions")
	}
}

func TestOperatorMultiPathManagedFieldsValidationAndPlan(t *testing.T) {
	app := v.Application{
		Target:            v.Target{Namespace: "data", App: "events-kafka"},
		Strategy:          v.StrategyOperator,
		DataCompatibility: v.DataCompatibilityBackwardCompatible,
		Workload: &v.WorkloadSpec{
			Kind:         v.WorkloadCustomResource,
			APIVersion:   "kafka.strimzi.io/v1beta2",
			ResourceKind: "Kafka",
			ManagedFields: &v.ManagedFieldsSpec{
				VersionPath: ".spec.kafka.version",
				Fields: []v.ManagedFieldRule{
					{Path: ".spec.entityOperator.topicOperator.image", Type: "scalar"},
					{Path: ".spec.kafka.config", Type: "map"},
				},
			},
			Readiness: &v.CRReadinessSpec{
				ImagePath:  ".status.kafkaVersion",
				Conditions: []v.CRCondition{{Path: ".status.conditions[type=Ready].status", Equals: "True"}},
			},
		},
		Approval: v.ApprovalPolicy{
			Mode: "independent", RequireHuman: true, StartUTC: "01:00", EndUTC: "05:00",
		},
		Versions: []v.Artifact{{
			Version: "v3.8",
			Image:   "3.8.0",
			Fields: map[string]any{
				".spec.entityOperator.topicOperator.image": "quay.io/strimzi/operator:0.43.0",
				".spec.kafka.config":                       map[string]any{"log.retention.hours": "336"},
			},
		}},
	}
	plan, err := OperatorPlan(app, app.Versions[0], false)
	if err != nil {
		t.Fatalf("OperatorPlan multi-path failed: %v", err)
	}
	if len(plan.Steps) < 2 || len(plan.Steps[0].Action.Fields) != 2 {
		t.Fatalf("expected crPatch action with 2 managed fields, got %+v", plan.Steps)
	}

	// Reject overlapping paths.
	bad := app
	badWL := *app.Workload
	badWL.ManagedFields = &v.ManagedFieldsSpec{
		VersionPath: ".spec.kafka.version",
		Fields:      []v.ManagedFieldRule{{Path: ".spec.kafka", Type: "map"}},
	}
	bad.Workload = &badWL
	if err := Application(bad); err == nil {
		t.Fatalf("expected overlapping managedFields paths to fail")
	}

	// Reject undeclared field path in Artifact.Fields.
	badArt := app.Versions[0]
	badArt.Fields = map[string]any{".spec.unauthorized": "x"}
	if _, err := OperatorPlan(app, badArt, false); err == nil {
		t.Fatalf("expected undeclared field path to fail")
	}

	// Reject both imagePath and versionPath set simultaneously.
	badBoth := *app.Workload.ManagedFields
	badBoth.ImagePath = ".spec.image"
	if err := ValidateManagedFields(badBoth); err == nil {
		t.Fatalf("expected imagePath + versionPath conflict")
	}
}
