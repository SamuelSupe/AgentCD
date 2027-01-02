package workflow

import (
	"strings"
	"testing"

	v "agentcd/api/v1alpha1"
)

func TestRound5OperatorVersionPathRejectsArtifactPolicy(t *testing.T) {
	baseApp := func(useVersionPath bool, mode string) v.Application {
		mf := &v.ManagedFieldsSpec{ImagePath: ".spec.imageName"}
		img := "registry.example.org/data/pg@sha256:" + strings.Repeat("a", 64)
		if useVersionPath {
			mf = &v.ManagedFieldsSpec{VersionPath: ".spec.kafka.version"}
			img = "3.8.0"
		}
		return v.Application{
			Target:   v.Target{Namespace: "data", App: "kafka"},
			Strategy: v.StrategyOperator,
			Workload: &v.WorkloadSpec{
				Kind:          v.WorkloadCustomResource,
				Name:          "kafka",
				APIVersion:    "kafka.strimzi.io/v1beta2",
				ResourceKind:  "Kafka",
				ManagedFields: mf,
				Readiness:     &v.CRReadinessSpec{Conditions: []v.CRCondition{{Path: ".status.phase", Equals: "Ready"}}},
			},
			Approval:       v.ApprovalPolicy{Mode: "independent", RequireHuman: true, StartUTC: "00:00", EndUTC: "23:59"},
			ArtifactPolicy: v.ArtifactPolicy{Mode: mode},
			Versions:       []v.Artifact{{Version: "v1", Image: img}},
		}
	}

	for _, mode := range []string{"enforce", "monitor"} {
		if err := Application(baseApp(true, mode)); err == nil {
			t.Fatalf("expected error for versionPath with artifactPolicy.mode=%q", mode)
		}
	}
	if err := Application(baseApp(true, "")); err != nil {
		t.Fatalf("expected valid versionPath without artifactPolicy, got %v", err)
	}
	if err := Application(baseApp(false, "enforce")); err != nil {
		t.Fatalf("expected valid imagePath with artifactPolicy.mode=enforce, got %v", err)
	}
}
