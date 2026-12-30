package policy

import (
	"context"
	"encoding/json"
	"testing"

	v "agentcd/api/v1alpha1"
)

func TestPolicyManagedPinAllowsAndRestoreChecks(t *testing.T) {
	ctx := context.Background()
	target := v.Target{Namespace: "shop", App: "orders"}
	rule := v.Rule{
		Subjects:    []string{"agent"},
		Namespaces:  []string{"shop"},
		Apps:        []string{"orders"},
		Actions:     []string{"observe", "deploy", "image", "scale", "job", "rollback", "rollbackCreated"},
		Resources:   map[string][]string{"Deployment": {"blue", "green"}},
		Images:      []string{"shop:loader"},
		MaxReplicas: 4,
		Jobs: []v.JobTemplate{{
			Name:           "diag",
			ServiceAccount: "diag-sa",
			Image:          "registry.example.org/tools/diag@sha256:" + "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
			Purpose:        "check",
			ReadOnly:       true,
			Interpreter:    "/bin/sh",
			Script:         "echo ok",
		}},
	}
	access := compile(acl("managed-pin", rule))

	// deploy with managed pin fields is allowed when deploy/image/replicas match.
	reps := 2
	if _, err := access.Check(ctx, "agent", target, v.Action{
		Type: "deploy", Name: "green", Container: "app", Image: "shop:loader", Replicas: &reps,
		Track: "green", Port: 8080, VersionEnv: "ARTIFACT", VersionPin: "build-42", InitContainer: "fetch",
	}); err != nil {
		t.Fatalf("valid managed deploy denied: %v", err)
	}
	// Baseline check: job without pin fields is allowed.
	if _, err := access.Check(ctx, "agent", target, v.Action{Type: "job", Template: "diag"}); err != nil {
		t.Fatalf("valid job denied: %v", err)
	}

	// Non-deploy actions (including job and job:readOnly) carrying managed pin fields MUST be denied.
	roJobRule := rule
	roJobRule.Actions = []string{"job:readOnly"}
	roJobAccess := compile(acl("managed-pin-ro-job", roJobRule))
	if _, err := roJobAccess.Check(ctx, "agent", target, v.Action{Type: "job", Template: "diag"}); err != nil {
		t.Fatalf("valid readOnly job denied: %v", err)
	}
	for _, act := range []v.Action{
		{Type: "scale", Name: "green", Replicas: &reps, VersionEnv: "ARTIFACT", VersionPin: "build-42"},
		{Type: "image", Name: "green", Image: "shop:loader", VersionPin: "build-42"},
		{Type: "observe", Name: "green", InitContainer: "fetch"},
		{Type: "job", Template: "diag", VersionEnv: "ARTIFACT", VersionPin: "build-42"},
		{Type: "job", Template: "diag", InitContainer: "fetch"},
	} {
		if _, err := access.Check(ctx, "agent", target, act); err == nil {
			t.Errorf("non-deploy action with pin field allowed: %+v", act)
		}
		if act.Type == "job" {
			if _, err := roJobAccess.Check(ctx, "agent", target, act); err == nil {
				t.Errorf("job:readOnly action with pin field allowed: %+v", act)
			}
		}
	}

	// CheckRestore on Deployment with versionPin + initVersionPin requires deploy permission.
	noDeployRule := rule
	noDeployRule.Actions = []string{"observe", "image", "scale", "rollback"}
	noDeploy := compile(acl("no-deploy", noDeployRule))
	ch := &v.Change{
		Resource: v.Resource{Kind: "Deployment", Name: "blue"},
		Before: v.Patch{
			"versionPin":     M{"env": "ARTIFACT", "value": "build-41"},
			"initVersionPin": M{"container": "fetch", "env": "ARTIFACT", "value": "build-41"},
		},
	}
	if err := CheckRestore(ctx, noDeploy, "agent", target, ch); err == nil {
		t.Fatal("CheckRestore allowed versionPin restore without deploy permission")
	}

	// Round-trip through JSON to match persisted store format.
	raw, err := json.Marshal(ch)
	if err != nil {
		t.Fatal(err)
	}
	var decoded v.Change
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatal(err)
	}
	if err := CheckRestore(ctx, access, "agent", target, &decoded); err != nil {
		t.Fatalf("CheckRestore rejected valid pin restore: %v", err)
	}

	// Malformed versionPin or initVersionPin in restore Change MUST fail closed.
	for name, patch := range map[string]v.Patch{
		"empty versionPin env":        {"versionPin": M{"value": "build-41"}},
		"empty versionPin value":      {"versionPin": M{"env": "ARTIFACT"}},
		"non-map versionPin":          {"versionPin": "build-41"},
		"missing init container":      {"initVersionPin": M{"env": "ARTIFACT", "value": "build-41"}},
		"missing init env":            {"initVersionPin": M{"container": "fetch", "value": "build-41"}},
		"missing init value":          {"initVersionPin": M{"container": "fetch", "env": "ARTIFACT"}},
		"created with bad versionPin": {"image": "shop:loader", "replicas": 2, "track": "green", "versionPin": M{"env": "ARTIFACT"}},
	} {
		bad := &v.Change{Resource: v.Resource{Kind: "Deployment", Name: "blue"}, Before: patch}
		if name == "created with bad versionPin" {
			bad.Created, bad.Before, bad.After = true, nil, patch
		}
		if err := CheckRestore(ctx, access, "agent", target, bad); err == nil {
			t.Errorf("CheckRestore accepted malformed patch %s", name)
		}
	}
}
