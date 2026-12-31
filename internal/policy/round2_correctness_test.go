package policy

import (
	"strings"
	"testing"

	v "agentcd/api/v1alpha1"
)

func TestRound2CheckRestoreCRCollidingKindAndEmptyImage(t *testing.T) {
	ctx := t.Context()
	tgt := v.Target{Namespace: "prod", App: "knative-svc"}
	img := "registry.example.org/prod/svc@sha256:" + strings.Repeat("a", 64)

	// Rule grants ONLY built-in Service (NOT crPatch) — must NOT authorize Knative Service CR!
	svcOnly := compile(acl("svc-only", v.Rule{
		Subjects: []string{"human:ops"}, Namespaces: []string{"prod"}, Apps: []string{"knative-svc"},
		Actions: []string{"service"}, Resources: map[string][]string{"Service": {"api"}},
	}))
	knativeCh := &v.Change{
		Resource: v.Resource{Kind: "Service", Name: "api"},
		Before:   v.Patch{"apiVersion": "serving.knative.dev/v1", "image": img},
	}
	if err := CheckRestore(ctx, svcOnly, "human:ops", tgt, knativeCh); err == nil {
		t.Fatal("CheckRestore misclassified Knative Service CR as built-in Service")
	}

	// Rule granting crPatch + exact CR GVK + matching image MUST succeed.
	crAllowed := compile(acl("cr-ok", v.Rule{
		Subjects: []string{"human:ops"}, Namespaces: []string{"prod"}, Apps: []string{"knative-svc"},
		Actions:   []string{"crPatch"},
		Resources: map[string][]string{"serving.knative.dev/v1/Service": {"api"}},
		Images:    []string{img},
	}))
	if err := CheckRestore(ctx, crAllowed, "human:ops", tgt, knativeCh); err != nil {
		t.Fatalf("CheckRestore rejected valid Knative Service CR restore: %v", err)
	}

	// Empty or missing image on CR restore must fail closed (cannot bypass Images allowlist).
	for _, bad := range []*v.Change{
		{Resource: v.Resource{Kind: "Service", Name: "api"}, Before: v.Patch{"apiVersion": "serving.knative.dev/v1", "image": ""}},
		{Resource: v.Resource{Kind: "Service", Name: "api"}, Before: v.Patch{"apiVersion": "serving.knative.dev/v1"}},
		{Resource: v.Resource{Kind: "Service", Name: "api"}, Before: v.Patch{"apiVersion": "serving.knative.dev/v1", "image": "evil.io/rogue:latest"}},
	} {
		if err := CheckRestore(ctx, crAllowed, "human:ops", tgt, bad); err == nil {
			t.Fatalf("CheckRestore unexpectedly accepted invalid CR patch %+v", bad.Before)
		}
	}
}

func TestRound2IsHumanActorChecksContextSAGroupAndExplicitClass(t *testing.T) {
	hp := &v.HumanPolicy{Prefixes: []string{"oidc:"}}
	// Context carries system:serviceaccounts group even though groups argument is nil.
	saGroupCtx := v.WithPrincipal(t.Context(), v.Principal{
		Subject: "oidc:alice@example.com",
		Groups:  []string{"system:serviceaccounts:ops"},
		IsHuman: false,
	})
	if IsHumanActor(saGroupCtx, hp, "oidc:alice@example.com", nil) {
		t.Fatal("IsHumanActor bypassed ServiceAccount group present on context Principal")
	}
	// Explicit PrincipalClassAgent with IsHuman=false must not fall back to HumanPolicy prefix.
	agentCtx := v.WithPrincipal(t.Context(), v.Principal{
		Subject:        "oidc:alice@example.com",
		IsHuman:        false,
		PrincipalClass: v.PrincipalClassAgent,
	})
	if IsHumanActor(agentCtx, hp, "oidc:alice@example.com", nil) {
		t.Fatal("IsHumanActor overrode explicit PrincipalClassAgent via HumanPolicy prefix")
	}
}

func TestRound2BundleActionWithoutManifestBundleResourceStillWorksAndChecksImages(t *testing.T) {
	ctx := t.Context()
	tgt := v.Target{Namespace: "shop", App: "infra"}
	goodDig := "registry.example.org/shop/infra@sha256:" + strings.Repeat("a", 64)
	badDig := "registry.example.org/other/evil@sha256:" + strings.Repeat("b", 64)
	// CI rule grants explicit bundleRegister + images allowlist WITHOUT resources.ManifestBundle.
	ciSnap := compile(acl("ci-bnd", v.Rule{
		Subjects:   []string{"ci-bot"},
		Namespaces: []string{"shop"},
		Apps:       []string{"infra"},
		Actions:    []string{"read", "bundleRegister", "bundlePlan"},
		Images:     []string{"registry.example.org/shop/infra@sha256:*"},
	}))
	if _, err := ciSnap.Check(ctx, "ci-bot", tgt, v.Action{Type: "bundleRegister", Name: "infra", BundleDigest: goodDig}); err != nil {
		t.Fatalf("explicit bundleRegister rule without resources.ManifestBundle unexpectedly denied: %v", err)
	}
	if _, err := ciSnap.Check(ctx, "ci-bot", tgt, v.Action{Type: "bundleRegister", Name: "infra", BundleDigest: badDig}); err == nil {
		t.Fatal("bundleRegister bypassed rules[].images check")
	}
}
