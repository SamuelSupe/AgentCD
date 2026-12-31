package contract

import (
	"strings"
	"testing"

	v "agentcd/api/v1alpha1"
)

func TestRound2OperationRejectsExtendedActions(t *testing.T) {
	op, ok := Lookup("operation_submit")
	if !ok {
		t.Fatal("operation_submit not found")
	}
	tgt := v.Target{Namespace: "data", App: "redis"}
	img := "registry.example.org/data/redis@sha256:" + strings.Repeat("a", 64)
	extended := []v.Action{
		{Type: "statefulPatch", Name: "redis", Image: img, Replicas: new(3), Partition: new(3)},
		{Type: "statefulPartition", Name: "redis", Partition: new(1)},
		{Type: "crPatch", Name: "pg", APIVersion: "postgresql.cnpg.io/v1", ResourceKind: "Cluster", Image: img},
		{Type: "daemonPatch", Name: "agent", Image: img},
		{Type: "daemonWave", Name: "agent", Wave: &v.DaemonWaveSpec{Name: "all", Percent: 100}},
		{Type: "bundleApply", Name: "infra", BundleVersion: "v1", BundleDigest: "sha256:" + strings.Repeat("b", 64)},
	}
	for _, a := range extended {
		act := a
		if err := op.Validate(Args{Input: v.Input{Target: &tgt, Action: &act}}); err == nil {
			t.Errorf("operation_submit.Validate unexpectedly accepted extended action %q", a.Type)
		}
		if err := ValidateCommand(v.Command{Kind: "operation", Input: v.Input{Target: &tgt, Action: &act}}); err == nil {
			t.Errorf("ValidateCommand(operation) unexpectedly accepted extended action %q", a.Type)
		}
	}
	// Rollback via ValidateCommand(operation) for release_rollback must remain valid.
	rb := v.Action{Type: "rollback", SourceRunID: "run-123"}
	if err := ValidateCommand(v.Command{Kind: "operation", Input: v.Input{Target: &tgt, Action: &rb}}); err != nil {
		t.Fatalf("ValidateCommand(operation rollback) failed: %v", err)
	}
}
