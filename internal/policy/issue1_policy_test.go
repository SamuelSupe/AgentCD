package policy

import (
	"errors"
	"fmt"
	"testing"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/workflow"
)

// TestProperty_INV_POLICY_PER_SVC_GRANT verifies INV-POLICY-PER-SVC-GRANT:
// Missing service or endpoints grant for ANY declared Service (or previewService)
// rejects CheckPlan (both fast and slow paths) and CheckRestore with 403 FORBIDDEN.
func TestProperty_INV_POLICY_PER_SVC_GRANT(t *testing.T) {
	ctx := t.Context()
	target := v.Target{Namespace: "edge", App: "rgnix"}
	ports := []v.PortSpec{
		{Name: "http", Port: 80, ContainerPort: 8080, TargetPortName: "http"},
		{Name: "https", Port: 443, ContainerPort: 8443, TargetPortName: "https"},
	}

	assertForbidden := func(t *testing.T, err error, desc string) {
		t.Helper()
		var fault *v.Error
		if !errors.As(err, &fault) || fault.Status != 403 || fault.Code != "FORBIDDEN" {
			t.Fatalf("%s: got %v, want 403 FORBIDDEN", desc, err)
		}
	}

	for sCount := 2; sCount <= 6; sCount++ {
		svcs := make([]v.ServiceSpec, sCount)
		allSvcNames := make([]string, 0, sCount+1)
		for i := range sCount {
			name := fmt.Sprintf("rgnix-svc-%d", i+1)
			svcs[i] = v.ServiceSpec{Name: name}
			allSvcNames = append(allSvcNames, name)
		}
		allSvcNames = append(allSvcNames, "rgnix-preview")

		app := v.Application{
			Target:         target,
			Strategy:       "blueGreen",
			Slots:          []v.Slot{{Deployment: "rgnix", Track: "blue"}, {Deployment: "rgnix-green", Track: "green"}},
			Services:       svcs,
			PreviewService: "rgnix-preview",
			Container:      "gateway",
			Ports:          ports,
			MinReady:       2,
			DrainSeconds:   10,
			Versions:       []v.Artifact{{Version: "v2", Image: "registry.example.org/edge/rgnix@sha256:2222222222222222222222222222222222222222222222222222222222222222", Replicas: 2}},
			Risk:           v.RiskPolicy{OnBreach: "rollback", DecisionTimeoutSeconds: 300, OnDecisionTimeout: "rollback", MaxStepPercent: 100, MaxReplicas: 4, MaxScaleDelta: 2, MaxChangedResources: 10},
		}
		plan, err := workflow.ApplicationPlan(app, app.Versions[0], app.Slots[1], false, false)
		if err != nil {
			t.Fatalf("ApplicationPlan(S=%d): %v", sCount, err)
		}

		makeRules := func(svcGrant []string, actions []string, slowPath bool) *snapshot {
			r := v.Rule{
				Subjects:   []string{"agent"},
				Namespaces: []string{target.Namespace},
				Apps:       []string{target.App},
				Actions:    actions,
				Resources: map[string][]string{
					"Deployment": {"rgnix", "rgnix-green"},
					"Service":    svcGrant,
				},
				Images:      []string{"registry.example.org/edge/rgnix@sha256:*"},
				MaxReplicas: 4,
			}
			if !slowPath {
				return compile(acl("rgnix", r))
			}
			// Two docs forces CheckPlan onto the slow path.
			other := v.Rule{Subjects: []string{"other"}, Namespaces: []string{target.Namespace}, Apps: []string{target.App}, Actions: []string{"read"}}
			return compile(acl("rgnix", r), acl("other", other))
		}
		fullActions := []string{"deploy", "ready", "service", "endpoints", "decision", "drain", "rollback", "observe", "image", "scale", "rollbackCreated"}

		for _, slowPath := range []bool{false, true} {
			// Full grant passes CheckPlan.
			fullSnap := makeRules(allSvcNames, fullActions, slowPath)
			if err := CheckPlan(ctx, fullSnap, "agent", target, plan); err != nil {
				t.Fatalf("S=%d slow=%v full grant failed CheckPlan: %v", sCount, slowPath, err)
			}

			// Omitting ANY single Service (live or preview) blocks CheckPlan with 403 FORBIDDEN.
			for dropIdx, dropName := range allSvcNames {
				partial := make([]string, 0, len(allSvcNames)-1)
				for i, n := range allSvcNames {
					if i != dropIdx {
						partial = append(partial, n)
					}
				}
				partialSnap := makeRules(partial, fullActions, slowPath)
				assertForbidden(t, CheckPlan(ctx, partialSnap, "agent", target, plan),
					fmt.Sprintf("S=%d slow=%v missing Service %s", sCount, slowPath, dropName))

				// Also test CheckPlan on a protect-only plan (e.g. direct endpoints protection) when a protected Service is missing.
				if dropName != "rgnix-preview" {
					protectOnly := v.Plan{
						Protect: plan.Protect,
						Steps:   []v.Step{{ID: "wait", Action: v.Action{Type: "decision"}}},
					}
					assertForbidden(t, CheckPlan(ctx, partialSnap, "agent", target, protectOnly),
						fmt.Sprintf("S=%d slow=%v Protect-only missing %s", sCount, slowPath, dropName))
				}
			}

			// Omitting "endpoints" action blocks CheckPlan even with all Services listed.
			noEP := makeRules(allSvcNames, []string{"deploy", "ready", "service", "decision", "drain", "rollback"}, slowPath)
			assertForbidden(t, CheckPlan(ctx, noEP, "agent", target, plan),
				fmt.Sprintf("S=%d slow=%v missing endpoints action", sCount, slowPath))

			// CheckRestore for every Service: missing grant on any single Service blocks restore.
			for dropIdx, dropName := range allSvcNames {
				partial := make([]string, 0, len(allSvcNames)-1)
				for i, n := range allSvcNames {
					if i != dropIdx {
						partial = append(partial, n)
					}
				}
				partialSnap := makeRules(partial, fullActions, slowPath)
				svcCh := &v.Change{
					Resource: v.Resource{Kind: "Service", Name: dropName},
					Before:   v.Patch{"selector": M{"app": "rgnix"}},
					After:    v.Patch{"selector": M{"agentcd.io/app": "rgnix", "agentcd.io/track": "green"}},
				}
				assertForbidden(t, CheckRestore(ctx, partialSnap, "agent", target, svcCh),
					fmt.Sprintf("S=%d slow=%v CheckRestore missing %s", sCount, slowPath, dropName))
			}
		}

		// CheckRestore for multi-port Deployment (`containerPorts`): requires deploy + observe (+ rollbackCreated when Created).
		multiPortDeploy := &v.Change{
			Resource: v.Resource{Kind: "Deployment", Name: "rgnix-green"},
			Created:  true,
			After: v.Patch{
				"image":          app.Versions[0].Image,
				"replicas":       int64(2),
				"containerPorts": []any{M{"name": "http", "containerPort": int64(8080), "protocol": "TCP"}},
			},
		}
		if err := CheckRestore(ctx, makeRules(allSvcNames, fullActions, false), "agent", target, multiPortDeploy); err != nil {
			t.Fatalf("CheckRestore created multi-port Deployment failed: %v", err)
		}
		noDeploy := makeRules(allSvcNames, []string{"observe", "image", "scale", "rollbackCreated"}, false)
		assertForbidden(t, CheckRestore(ctx, noDeploy, "agent", target, multiPortDeploy),
			"CheckRestore created multi-port Deployment without deploy")

		updateContainerPorts := &v.Change{
			Resource: v.Resource{Kind: "Deployment", Name: "rgnix"},
			Before:   v.Patch{"containerPorts": []any{M{"name": "http", "containerPort": int64(8080)}}},
			After:    v.Patch{"containerPorts": []any{M{"name": "http", "containerPort": int64(8080)}, M{"name": "https", "containerPort": int64(8443)}}},
		}
		if err := CheckRestore(ctx, makeRules(allSvcNames, []string{"observe", "deploy"}, false), "agent", target, updateContainerPorts); err != nil {
			t.Fatalf("CheckRestore updated containerPorts failed: %v", err)
		}
		assertForbidden(t, CheckRestore(ctx, makeRules(allSvcNames, []string{"observe", "image", "scale"}, false), "agent", target, updateContainerPorts),
			"CheckRestore updated containerPorts without deploy")
	}
}
