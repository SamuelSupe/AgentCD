package workflow

import (
	"slices"
	"strings"
	"testing"

	v "agentcd/api/v1alpha1"
)

func TestRound4CanaryRestoreOrderDefersRetainedConfigMap(t *testing.T) {
	run := &v.Run{
		Release: &v.ReleaseRecord{Strategy: v.StrategyCanary},
		Steps: []v.Attempt{
			{
				StepID: "config",
				Operation: v.Operation{
					ID: "op-cfg", Type: "config", State: v.Succeeded,
					Change: &v.Change{Resource: v.Resource{Kind: "ConfigMap", Name: "cfg-v2"}, UID: "uid-cfg", Created: true},
				},
			},
			{
				StepID: "candidate",
				Operation: v.Operation{
					ID: "op-cand", Type: "deploy", State: v.Succeeded,
					Change: &v.Change{Resource: v.Resource{Kind: "Deployment", Name: "app-green"}, UID: "uid-dep", Created: true},
				},
			},
			{
				StepID: "traffic25",
				Operation: v.Operation{
					ID: "op-route", Type: "traffic", State: v.Succeeded,
					Change: &v.Change{Resource: v.Resource{Kind: "HTTPRoute", Name: "app-route"}, UID: "uid-rt", Created: false},
				},
			},
		},
	}
	order := RestoreOrder(run)
	routeIdx := slices.Index(order, "op-route")
	cfgIdx := slices.Index(order, "op-cfg")
	if routeIdx < 0 || cfgIdx < 0 {
		t.Fatalf("missing ops in RestoreOrder: %v", order)
	}
	if routeIdx > cfgIdx {
		t.Fatalf("canary RestoreOrder checked retained ConfigMap before shifting HTTPRoute traffic back: %v", order)
	}
}

func TestRound4SplitDeploymentTemplateKeepsExecAndExpansionEnvInCore(t *testing.T) {
	makeSpec := func(extraEnv map[string]any) map[string]any {
		env := []any{map[string]any{"name": "LOG_LEVEL", "value": "info"}}
		if extraEnv != nil {
			env = append(env, extraEnv)
		}
		return map[string]any{
			"selector": map[string]any{"matchLabels": map[string]any{"app": "orders"}},
			"template": map[string]any{
				"metadata": map[string]any{"labels": map[string]any{"app": "orders"}},
				"spec": map[string]any{
					"containers": []any{map[string]any{
						"name":  "orders",
						"image": "registry.example.org/shop/orders:v1",
						"env":   env,
					}},
				},
			},
		}
	}
	baseCore, _, _, err := SplitDeploymentTemplate(makeSpec(nil), "orders", "")
	if err != nil {
		t.Fatalf("base SplitDeploymentTemplate: %v", err)
	}

	// Mutating benign literal env leaves coreDigest unchanged.
	benignCore, _, _, err := SplitDeploymentTemplate(makeSpec(map[string]any{"name": "FEATURE_X", "value": "true"}), "orders", "")
	if err != nil || benignCore != baseCore {
		t.Fatalf("benign env unexpectedly changed coreDigest: err=%v base=%s got=%s", err, baseCore, benignCore)
	}

	// Execution-hijacking and secret-expanding env vars MUST stay in coreDigest (fail closed).
	for _, risky := range []map[string]any{
		{"name": "LD_PRELOAD", "value": "/scratch/evil.so"},
		{"name": "LD_LIBRARY_PATH", "value": "/scratch"},
		{"name": "PATH", "value": "/scratch:/usr/bin"},
		{"name": "AGENTCD_INTERNAL", "value": "1"},
		{"name": "EXFIL", "value": "$(API_TOKEN)"},
	} {
		gotCore, _, _, err := SplitDeploymentTemplate(makeSpec(risky), "orders", "")
		if err != nil {
			t.Fatalf("SplitDeploymentTemplate(%v): unexpected error %v", risky, err)
		}
		if gotCore == baseCore {
			t.Fatalf("risky env %v did not change coreDigest (escaped into reviewedDigest)", risky)
		}
	}
}

func TestRound4OperatorRejectsProtectedCRD(t *testing.T) {
	img := "registry.example.org/app@sha256:" + strings.Repeat("a", 64)
	app := v.Application{
		Target:   v.Target{Namespace: "ops", App: "crd-hack"},
		Strategy: v.StrategyOperator,
		Workload: &v.WorkloadSpec{
			Kind:         v.WorkloadCustomResource,
			Name:         "foos.example.org",
			APIVersion:   "apiextensions.k8s.io/v1",
			ResourceKind: "CustomResourceDefinition",
			ManagedFields: &v.ManagedFieldsSpec{
				ImagePath: ".spec.image",
			},
			Readiness: &v.CRReadinessSpec{
				Conditions: []v.CRCondition{{Path: ".status.phase", Equals: "Ready"}},
			},
		},
		Versions: []v.Artifact{{Version: "v1", Image: img}},
	}
	if err := Application(app); err == nil {
		t.Fatal("workflow.Application unexpectedly accepted CustomResourceDefinition as Operator CR")
	}
	plan := v.Plan{Steps: []v.Step{{
		ID: "patch",
		Action: v.Action{
			Type:          "crPatch",
			Name:          "foos.example.org",
			APIVersion:    "apiextensions.k8s.io/v1",
			ResourceKind:  "CustomResourceDefinition",
			Image:         img,
			ManagedFields: &v.ManagedFieldsSpec{ImagePath: ".spec.image"},
		},
	}}}
	if err := Plan(plan); err == nil {
		t.Fatal("workflow.Plan unexpectedly accepted crPatch targeting CustomResourceDefinition")
	}
}
