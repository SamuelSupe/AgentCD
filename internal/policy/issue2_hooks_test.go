package policy

import (
	"context"
	"encoding/json"
	"testing"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/store"
)

func hookPolicyJSON(t *testing.T, val any) []byte {
	t.Helper()
	b, err := json.Marshal(val)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestHookSecretRefsValidation(t *testing.T) {
	img := "ghcr.io/shop/probe@sha256:1111111111111111111111111111111111111111111111111111111111111111"
	tgt := v.Target{Namespace: "shop", App: "orders"}
	mkPolicy := func(secretRes []string, refs []string) []store.Record {
		pol := v.Policy{Rules: []v.Rule{{
			Subjects:   []string{"agent"},
			Namespaces: []string{"shop"},
			Apps:       []string{"orders"},
			Actions:    []string{"job"},
			Resources:  map[string][]string{"Secret": secretRes},
			Jobs: []v.JobTemplate{{
				Name:           "guance-check",
				Purpose:        "check",
				Image:          img,
				ServiceAccount: "probe-sa",
				Interpreter:    "/bin/sh",
				Script:         "exit 0",
				SecretRefs:     refs,
			}},
		}}}
		return []store.Record{{Name: "p1", UID: "u1", Version: "1", Spec: hookPolicyJSON(t, pol)}}
	}

	// Valid: 0, 1, 2 authorized secrets.
	g0, err := Evaluate(mkPolicy(nil, nil), "agent", tgt, v.Action{Type: "job", Template: "guance-check"})
	if err != nil || g0.Job == nil {
		t.Fatalf("0 secretRefs should succeed: %v", err)
	}
	g1, err := Evaluate(mkPolicy([]string{"guance-creds"}, []string{"guance-creds"}), "agent", tgt, v.Action{Type: "job", Template: "guance-check"})
	if err != nil || g1.Job == nil || len(g1.Job.SecretRefs) != 1 {
		t.Fatalf("1 authorized secretRef should succeed: %v", err)
	}
	g2, err := Evaluate(mkPolicy([]string{"guance-creds", "prom-creds"}, []string{"guance-creds", "prom-creds"}), "agent", tgt, v.Action{Type: "job", Template: "guance-check"})
	if err != nil || g2.Job == nil || len(g2.Job.SecretRefs) != 2 {
		t.Fatalf("2 authorized secretRefs should succeed: %v", err)
	}
	// Wildcard Secret grant works too.
	if _, err := Evaluate(mkPolicy([]string{"*"}, []string{"guance-creds"}), "agent", tgt, v.Action{Type: "job", Template: "guance-check"}); err != nil {
		t.Fatalf("wildcard secret grant should succeed: %v", err)
	}
	// Digest pins exact secretRefs!
	if v.Digest(g0.Job) == v.Digest(g1.Job) || v.Digest(g1.Job) == v.Digest(g2.Job) {
		t.Fatalf("TemplateDigest must pin SecretRefs")
	}

	// Invalid cases: >2, duplicate, invalid DNS label, unauthorized.
	invalid := []struct {
		name string
		res  []string
		refs []string
	}{
		{"unauthorized", []string{"other-secret"}, []string{"guance-creds"}},
		{"no-secret-grant", nil, []string{"guance-creds"}},
		{"too-many", []string{"*"}, []string{"s1", "s2", "s3"}},
		{"duplicate", []string{"*"}, []string{"s1", "s1"}},
		{"invalid-dns", []string{"*"}, []string{"BAD_SECRET"}},
		{"empty-name", []string{"*"}, []string{""}},
	}
	for _, tc := range invalid {
		if _, err := Evaluate(mkPolicy(tc.res, tc.refs), "agent", tgt, v.Action{Type: "job", Template: "guance-check"}); err == nil {
			t.Errorf("%s: expected error for secretRefs=%v", tc.name, tc.refs)
		}
	}
}

func TestHookTemplateEligible(t *testing.T) {
	img := "ghcr.io/shop/probe@sha256:1111111111111111111111111111111111111111111111111111111111111111"
	base := func() *v.JobTemplate {
		return &v.JobTemplate{
			Name:           "smoke",
			Purpose:        "check",
			Image:          img,
			ServiceAccount: "probe-sa",
			Interpreter:    "/bin/sh",
			Script:         "exit 0",
			SecretRefs:     []string{"guance-creds"},
		}
	}
	if !HookTemplateEligible(base()) {
		t.Fatal("standard check JobTemplate with SecretRefs should be eligible")
	}
	if HookTemplateEligible(nil) {
		t.Fatal("nil template must not be eligible")
	}
	ineligible := []struct {
		name   string
		mutate func(*v.JobTemplate)
	}{
		{"migration", func(j *v.JobTemplate) { j.Purpose = "migration" }},
		{"direct", func(j *v.JobTemplate) { j.Direct = true }},
		{"requireEvidence", func(j *v.JobTemplate) { j.RequireEvidence = true }},
		{"externalEffect", func(j *v.JobTemplate) {
			j.Effect = &v.JobEffect{Type: "external", Reversibility: "irreversible", Verification: "externalReceipt"}
		}},
		{"externalReceipt", func(j *v.JobTemplate) {
			j.Effect = &v.JobEffect{Type: "none", Reversibility: "notApplicable", Verification: "externalReceipt"}
		}},
		{"clusterEffect", func(j *v.JobTemplate) {
			j.Effect = &v.JobEffect{Type: "cluster", Reversibility: "compensatable", Verification: "externalReceipt"}
		}},
	}
	for _, tc := range ineligible {
		j := base()
		tc.mutate(j)
		if HookTemplateEligible(j) {
			t.Errorf("%s: expected HookTemplateEligible == false", tc.name)
		}
	}
	// Verify CheckPlan allows postPromote OnFailure="review" without rollback grant.
	pol := v.Policy{Rules: []v.Rule{{
		Subjects:   []string{"agent"},
		Namespaces: []string{"shop"},
		Apps:       []string{"orders"},
		Actions:    []string{"job", "decision"},
		Jobs:       []v.JobTemplate{{Name: "smoke", Purpose: "check", Image: img, ServiceAccount: "probe-sa", Interpreter: "/bin/sh", Script: "exit 0"}},
	}}}
	snap := compile(store.Record{Name: "p1", UID: "u1", Version: "1", Spec: hookPolicyJSON(t, pol)})
	plan := v.Plan{Steps: []v.Step{
		{ID: "hook_postPromote", Action: v.Action{Type: "job", Template: "smoke"}, OnFailure: "review"},
		{ID: "review100", Action: v.Action{Type: "decision"}},
	}}
	if err := CheckPlan(context.Background(), snap, "agent", v.Target{Namespace: "shop", App: "orders"}, plan); err != nil {
		t.Fatalf("CheckPlan rejected review hook without rollback grant: %v", err)
	}
}
