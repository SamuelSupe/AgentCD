package workflow

import (
	"testing"

	v "agentcd/api/v1alpha1"
)

func TestIdleSlotPolicyValidationAndTopologyInvariance(t *testing.T) {
	base := func() v.Application {
		return v.Application{
			Target: v.Target{Namespace: "shop", App: "catalog"}, Strategy: "blueGreen",
			Slots:   []v.Slot{{Deployment: "blue", Track: "blue"}, {Deployment: "green", Track: "green"}},
			Service: "catalog", PreviewService: "catalog-preview", Container: "app", Port: 8080,
			MinReady: 1, DrainSeconds: 3,
			Versions: []v.Artifact{{Version: "v1", Image: "shop:v1", Replicas: 2}},
			Risk:     v.RiskPolicy{OnBreach: "rollback", MaxStepPercent: 100, MaxReplicas: 4, MaxScaleDelta: 2, MaxChangedResources: 5},
		}
	}

	app := base()
	baseTopo := Topology(app)
	if err := Application(app); err != nil {
		t.Fatalf("baseline app rejected: %v", err)
	}

	// Default replicas (omitted -> 0) and explicit replicas within 0..maxReplicas are valid and preserve Topology.
	for _, tc := range []struct {
		delay    int
		replicas *int
		wantRep  int
	}{
		{5, nil, 0},
		{300, new(0), 0},
		{604800, new(1), 1},
		{60, new(4), 4},
	} {
		a := base()
		a.IdleSlot = &v.IdleSlotPolicy{ScaleDownDelaySeconds: tc.delay, Replicas: tc.replicas}
		if err := Application(a); err != nil {
			t.Fatalf("valid idleSlot (%+v) rejected: %v", a.IdleSlot, err)
		}
		if a.IdleSlot.TargetReplicas() != tc.wantRep {
			t.Fatalf("TargetReplicas = %d, want %d", a.IdleSlot.TargetReplicas(), tc.wantRep)
		}
		if Topology(a) != baseTopo {
			t.Fatalf("changing idleSlot altered Topology digest")
		}
	}

	// Invalid ranges must be rejected.
	for _, bad := range []*v.IdleSlotPolicy{
		{ScaleDownDelaySeconds: 0},
		{ScaleDownDelaySeconds: 4},
		{ScaleDownDelaySeconds: 604801},
		{ScaleDownDelaySeconds: 60, Replicas: new(-1)},
		{ScaleDownDelaySeconds: 60, Replicas: new(5)}, // exceeds risk.maxReplicas=4
		{ScaleDownDelaySeconds: 60, Replicas: new(10001)},
	} {
		a := base()
		a.IdleSlot = bad
		if err := Application(a); err == nil {
			t.Fatalf("expected invalid idleSlot %+v to fail validation", bad)
		}
	}
}
