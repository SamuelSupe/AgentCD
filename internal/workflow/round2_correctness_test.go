package workflow

import (
	"strings"
	"testing"

	v "agentcd/api/v1alpha1"
)

func TestRound2StandaloneActionRejectsExtendedActions(t *testing.T) {
	img := "registry.example.org/app@sha256:" + strings.Repeat("a", 64)
	dig := "sha256:" + strings.Repeat("b", 64)
	extended := []v.Action{
		{Type: "statefulPatch", Name: "redis", Image: img, Replicas: new(3), Partition: new(3)},
		{Type: "statefulPartition", Name: "redis", Partition: new(1)},
		{Type: "statefulReady", Name: "redis", Partition: new(1)},
		{Type: "crPatch", Name: "pg", APIVersion: "postgresql.cnpg.io/v1", ResourceKind: "Cluster", Image: img, ManagedFields: &v.ManagedFieldsSpec{ImagePath: ".spec.imageName"}},
		{Type: "crReady", Name: "pg", APIVersion: "postgresql.cnpg.io/v1", ResourceKind: "Cluster", Readiness: &v.CRReadinessSpec{Conditions: []v.CRCondition{{Path: ".status.phase", Equals: "Cluster in healthy state"}}}},
		{Type: "daemonPatch", Name: "agent", Image: img},
		{Type: "daemonWave", Name: "agent", Wave: &v.DaemonWaveSpec{Name: "all", Percent: 100, MaxUnavailable: 1}},
		{Type: "bundleApply", Name: "infra", BundleVersion: "v1", BundleDigest: dig},
	}
	for _, a := range extended {
		if err := Action(a); err == nil {
			t.Errorf("standalone workflow.Action unexpectedly accepted extended action %q", a.Type)
		}
		if err := Plan(v.Plan{Steps: []v.Step{{ID: "step1", Action: a}}}); err != nil {
			t.Errorf("workflow.Plan unexpectedly rejected valid extended action %q: %v", a.Type, err)
		}
	}
}

func TestRound2DaemonSetRiskLimitsValidated(t *testing.T) {
	img := "registry.example.org/obs/agent@sha256:" + strings.Repeat("a", 64)
	base := func() v.Application {
		return v.Application{
			Target:    v.Target{Namespace: "obs", App: "agent"},
			Workload:  &v.WorkloadSpec{Kind: v.WorkloadDaemonSet, Name: "agent"},
			Strategy:  v.StrategyWave,
			Container: "agent",
			Waves:     []v.DaemonWaveSpec{{Name: "all", Percent: 100, MaxUnavailable: 1}},
			Versions:  []v.Artifact{{Version: "v1", Image: img, Replicas: 1}},
		}
	}
	if err := Application(base()); err != nil {
		t.Fatalf("baseline DaemonSet app invalid: %v", err)
	}
	cases := []struct {
		name string
		edit func(*v.Application)
	}{
		{"negative maxStepPercent", func(a *v.Application) { a.Risk.MaxStepPercent = -1 }},
		{"maxStepPercent > 100", func(a *v.Application) { a.Risk.MaxStepPercent = 101 }},
		{"negative maxReplicas", func(a *v.Application) { a.Risk.MaxReplicas = -5 }},
		{"negative maxScaleDelta", func(a *v.Application) { a.Risk.MaxScaleDelta = -1 }},
		{"maxChangedResources > MaxSteps", func(a *v.Application) { a.Risk.MaxChangedResources = v.MaxSteps + 1 }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			app := base()
			tc.edit(&app)
			if err := Application(app); err == nil {
				t.Fatalf("expected DaemonSet validation to reject %s", tc.name)
			}
		})
	}
}
