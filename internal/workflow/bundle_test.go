package workflow

import (
	"errors"
	"strings"
	"testing"

	v "agentcd/api/v1alpha1"
)

func testManifestBundle() v.ManifestBundle {
	return v.ManifestBundle{
		Target: v.Target{Namespace: "shop", App: "infra"},
		Source: v.BundleSource{
			Repository: "registry.example.org/platform/shop-infra",
			TagPattern: `v[0-9]+\.[0-9]+\.[0-9]+`,
		},
		Scope: v.BundleScope{
			Namespaces: []string{"shop"},
			AllowedGVKs: []v.GVK{
				{Group: "", Version: "v1", Kind: "Namespace"},
				{Group: "", Version: "v1", Kind: "ServiceAccount"},
				{Group: "", Version: "v1", Kind: "ConfigMap"},
				{Group: "policy", Version: "v1", Kind: "PodDisruptionBudget"},
				{Group: "autoscaling", Version: "v2", Kind: "HorizontalPodAutoscaler"},
				{Group: "networking.k8s.io", Version: "v1", Kind: "NetworkPolicy"},
				{Group: "batch", Version: "v1", Kind: "CronJob"},
				{Group: "external-secrets.io", Version: "v1beta1", Kind: "ExternalSecret"},
				{Group: "rbac.authorization.k8s.io", Version: "v1", Kind: "ClusterRole"},
			},
		},
		PrunePolicy: v.PrunePolicyManual,
		Patrol:      v.PatrolPolicy{Mode: "notify", IntervalSeconds: 300},
		Approval:    v.ApprovalPolicy{Mode: "independent", RequireHuman: true, TTLSeconds: 1800},
	}
}

func TestManifestBundleSpecValidationAndSecurityRedLines(t *testing.T) {
	b := testManifestBundle()
	if err := ManifestBundle(b); err != nil {
		t.Fatalf("valid ManifestBundle rejected: %v", err)
	}
	if b.EffectivePrunePolicy() != v.PrunePolicyManual {
		t.Fatalf("expected manual prunePolicy, got %s", b.EffectivePrunePolicy())
	}

	// Default prunePolicy is never.
	bDefault := testManifestBundle()
	bDefault.PrunePolicy = ""
	if err := ManifestBundle(bDefault); err != nil || bDefault.EffectivePrunePolicy() != v.PrunePolicyNever {
		t.Fatalf("default prunePolicy failed: %v %q", err, bDefault.EffectivePrunePolicy())
	}

	badSpecs := []struct {
		name string
		edit func(*v.ManifestBundle)
		code string
	}{
		{"wildcard-group", func(x *v.ManifestBundle) {
			x.Scope.AllowedGVKs = []v.GVK{{Group: "*", Version: "v1", Kind: "ConfigMap"}}
		}, v.CodeUnsupportedResource},
		{"wildcard-version", func(x *v.ManifestBundle) {
			x.Scope.AllowedGVKs = []v.GVK{{Group: "", Version: "*", Kind: "ConfigMap"}}
		}, v.CodeUnsupportedResource},
		{"wildcard-kind", func(x *v.ManifestBundle) {
			x.Scope.AllowedGVKs = []v.GVK{{Group: "", Version: "v1", Kind: "*"}}
		}, v.CodeUnsupportedResource},
		{"partial-wildcard-kind", func(x *v.ManifestBundle) {
			x.Scope.AllowedGVKs = []v.GVK{{Group: "", Version: "v1", Kind: "Secret*"}}
		}, v.CodeUnsupportedResource},
		{"plaintext-v1-secret", func(x *v.ManifestBundle) {
			x.Scope.AllowedGVKs = append(x.Scope.AllowedGVKs, v.GVK{Group: "", Version: "v1", Kind: "Secret"})
		}, v.CodeUnsupportedResource},
		{"secret-case-variant", func(x *v.ManifestBundle) {
			x.Scope.AllowedGVKs = append(x.Scope.AllowedGVKs, v.GVK{Group: "", Version: "V1", Kind: "secret"})
		}, v.CodeUnsupportedResource},
		{"empty-allowedGVKs", func(x *v.ManifestBundle) { x.Scope.AllowedGVKs = nil }, "INVALID_PLAN"},
		{"duplicate-gvk", func(x *v.ManifestBundle) {
			x.Scope.AllowedGVKs = append(x.Scope.AllowedGVKs, x.Scope.AllowedGVKs[0])
		}, "INVALID_PLAN"},
		{"wildcard-namespace", func(x *v.ManifestBundle) { x.Scope.Namespaces = []string{"*"} }, "INVALID_PLAN"},
		{"empty-namespaces", func(x *v.ManifestBundle) { x.Scope.Namespaces = nil }, "INVALID_PLAN"},
		{"duplicate-namespace", func(x *v.ManifestBundle) { x.Scope.Namespaces = []string{"shop", "shop"} }, "INVALID_PLAN"},
		{"bad-prunePolicy", func(x *v.ManifestBundle) { x.PrunePolicy = "auto" }, "INVALID_PLAN"},
		{"patrol-auto-selfHeal-forbidden", func(x *v.ManifestBundle) { x.Patrol.Mode = "auto" }, "INVALID_PLAN"},
		{"bad-repository", func(x *v.ManifestBundle) { x.Source.Repository = "not-a-repo" }, "INVALID_PLAN"},
		{"dual-without-window", func(x *v.ManifestBundle) { x.Approval.Mode = "dual" }, "INVALID_PLAN"},
	}
	for _, tc := range badSpecs {
		t.Run(tc.name, func(t *testing.T) {
			x := testManifestBundle()
			tc.edit(&x)
			err := ManifestBundle(x)
			if err == nil {
				t.Fatalf("%s: expected error, got nil", tc.name)
			}
			var verr *v.Error
			if !errors.As(err, &verr) || verr.Code != tc.code {
				t.Fatalf("%s: got %v, want code %s", tc.name, err, tc.code)
			}
		})
	}
}

func TestManifestBundleProtectedKindsAndObjectBoundaries(t *testing.T) {
	b := testManifestBundle()

	// 1. Protected kinds can NEVER be deleted even when prunePolicy == manual.
	for _, kind := range []string{"PersistentVolumeClaim", "PersistentVolume", "Namespace", "CustomResourceDefinition"} {
		if CanBundleDelete(kind) {
			t.Fatalf("CanBundleDelete(%s) must be false", kind)
		}
		err := ValidateBundleDelete(b, v.GVK{Version: "v1", Kind: kind}, "shop", "res-1")
		var verr *v.Error
		if !errors.As(err, &verr) || verr.Code != v.CodeProtectedResource {
			t.Fatalf("ValidateBundleDelete(%s) = %v, want PROTECTED_RESOURCE", kind, err)
		}
	}

	// 2. Non-protected kind allowed under manual, denied under never.
	cmGVK := v.GVK{Group: "", Version: "v1", Kind: "ConfigMap"}
	if !CanBundleDelete("ConfigMap") {
		t.Fatal("ConfigMap should be deletable when manual prune is enabled")
	}
	if err := ValidateBundleDelete(b, cmGVK, "shop", "old-cm"); err != nil {
		t.Fatalf("expected manual prune of ConfigMap to succeed: %v", err)
	}
	bNever := testManifestBundle()
	bNever.PrunePolicy = v.PrunePolicyNever
	if err := ValidateBundleDelete(bNever, cmGVK, "shop", "old-cm"); err == nil {
		t.Fatal("prunePolicy=never must reject deleting ConfigMap")
	}
	// ValidateBundleDelete must also enforce allowedGVKs, scope.namespaces, and valid names!
	for _, tc := range []struct {
		name string
		gvk  v.GVK
		ns   string
		obj  string
		code string
	}{
		{"delete-unlisted-gvk", v.GVK{Group: "apps", Version: "v1", Kind: "Deployment"}, "shop", "orders", v.CodeUnsupportedResource},
		{"delete-out-of-scope-ns", cmGVK, "kube-system", "coredns", v.CodeUnsupportedResource},
		{"delete-empty-ns-namespaced", cmGVK, "", "old-cm", v.CodeUnsupportedResource},
		{"delete-secret", v.GVK{Group: "", Version: "v1", Kind: "Secret"}, "shop", "db-creds", v.CodeUnsupportedResource},
		{"delete-empty-name", cmGVK, "shop", "", "INVALID_PLAN"},
		{"delete-traversal-name", cmGVK, "shop", "../evil", "INVALID_PLAN"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := ValidateBundleDelete(b, tc.gvk, tc.ns, tc.obj)
			var verr *v.Error
			if !errors.As(err, &verr) || verr.Code != tc.code {
				t.Fatalf("%s: ValidateBundleDelete = %v, want %s", tc.name, err, tc.code)
			}
		})
	}

	// 3. ValidateBundleObject enforces GVK allowlist, Secret ban, and Namespace scope.
	if err := ValidateBundleObject(b, cmGVK, "shop", "app-cfg"); err != nil {
		t.Fatalf("valid ConfigMap rejected: %v", err)
	}
	if err := ValidateBundleObject(b, v.GVK{Group: "", Version: "v1", Kind: "Namespace"}, "", "shop"); err != nil {
		t.Fatalf("in-scope Namespace/shop rejected: %v", err)
	}
	if err := ValidateBundleObject(b, v.GVK{Group: "rbac.authorization.k8s.io", Version: "v1", Kind: "ClusterRole"}, "", "shop-reader"); err != nil {
		t.Fatalf("cluster-scoped ClusterRole rejected: %v", err)
	}
	for _, tc := range []struct {
		name string
		gvk  v.GVK
		ns   string
		obj  string
	}{
		{"secret-forbidden", v.GVK{Group: "", Version: "v1", Kind: "Secret"}, "shop", "db-pass"},
		{"unlisted-gvk", v.GVK{Group: "apps", Version: "v1", Kind: "Deployment"}, "shop", "orders"},
		{"wrong-namespace", cmGVK, "kube-system", "coredns"},
		{"empty-ns-for-namespaced", cmGVK, "", "app-cfg"},
		{"out-of-scope-namespace-obj", v.GVK{Group: "", Version: "v1", Kind: "Namespace"}, "", "kube-system"},
		{"ns-on-cluster-scoped", v.GVK{Group: "rbac.authorization.k8s.io", Version: "v1", Kind: "ClusterRole"}, "shop", "bad"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := ValidateBundleObject(b, tc.gvk, tc.ns, tc.obj); err == nil {
				t.Fatalf("%s: expected rejection", tc.name)
			}
		})
	}
}

func TestBundlePlanAndRollbackPlan(t *testing.T) {
	b := testManifestBundle()
	digest := b.Source.Repository + "@sha256:" + strings.Repeat("a", 64)

	// Single logical bundleApply step without review gate.
	p1, err := BundlePlan(b, "v1.2.0", digest, true, false)
	if err != nil {
		t.Fatalf("BundlePlan(prune=true) failed: %v", err)
	}
	if len(p1.Steps) != 1 || p1.Steps[0].ID != "bundleApply" || p1.Steps[0].Action.Type != "bundleApply" || !p1.Steps[0].Action.Prune {
		t.Fatalf("unexpected BundlePlan steps: %+v", p1.Steps)
	}

	// With review gate.
	p2, err := BundlePlan(b, "v1.2.0", digest, false, true)
	if err != nil || len(p2.Steps) != 2 || p2.Steps[1].ID != "reviewBundle" || p2.Steps[1].Action.Type != "decision" {
		t.Fatalf("unexpected BundlePlan with review gate: steps=%+v err=%v", p2.Steps, err)
	}

	// prune=true rejected when prunePolicy=never or without human-gated approval.
	bNever := testManifestBundle()
	bNever.PrunePolicy = v.PrunePolicyNever
	if _, err := BundlePlan(bNever, "v1.2.0", digest, true, false); err == nil {
		t.Fatal("expected prune=true to fail when prunePolicy=never")
	}
	bAuto := testManifestBundle()
	bAuto.Approval = v.ApprovalPolicy{Mode: "autonomous"}
	if _, err := BundlePlan(bAuto, "v1.2.0", digest, true, false); err == nil {
		t.Fatal("expected prune=true to fail under autonomous approval without requireHuman")
	}
	bNoHuman := testManifestBundle()
	bNoHuman.Approval = v.ApprovalPolicy{Mode: "independent", RequireHuman: false}
	if _, err := BundlePlan(bNoHuman, "v1.2.0", digest, true, false); err == nil {
		t.Fatal("expected prune=true to fail when requireHuman=false")
	}

	// Unpinned digest rejected.
	if _, err := BundlePlan(b, "v1.2.0", b.Source.Repository+":v1.2.0", false, false); err == nil {
		t.Fatal("expected unpinned bundle digest to fail")
	}

	// Rollback plan uses previous digest with prune=false.
	prevDigest := "sha256:" + strings.Repeat("b", 64)
	rb, err := BundleRollbackPlan(b, "v1.1.0", prevDigest)
	if err != nil || len(rb.Steps) != 1 || rb.Steps[0].Action.Prune || rb.Steps[0].Action.BundleDigest != prevDigest {
		t.Fatalf("unexpected BundleRollbackPlan: %+v err=%v", rb, err)
	}
}

func TestBundleHealthPlan(t *testing.T) {
	b := testManifestBundle()
	b.WaitReady, b.TimeoutSeconds = true, 42
	b.HealthChecks = []v.BundleHealthCheck{{GVK: v.GVK{Group: "external-secrets.io", Version: "v1beta1", Kind: "ExternalSecret"},
		Namespace: "shop", Name: "settings", Conditions: []v.CRCondition{{Path: ".status.conditions[type=Ready].status", Equals: "True"}}}}
	plan, err := BundleRollbackPlan(b, "v1", "sha256:"+strings.Repeat("a", 64))
	if err != nil || plan.Steps[0].Timeout != 42 {
		t.Fatalf("invalid rollback deadline: %v %+v", err, plan)
	}
	for _, edit := range []func(*v.ManifestBundle){
		func(b *v.ManifestBundle) { b.WaitReady = false },
		func(b *v.ManifestBundle) { b.TimeoutSeconds = 86401 },
		func(b *v.ManifestBundle) { b.HealthChecks = append(b.HealthChecks, b.HealthChecks[0]) },
		func(b *v.ManifestBundle) { b.HealthChecks[0].Conditions[0].Path = ".spec.enabled" },
	} {
		candidate := b
		edit(&candidate)
		if err := ManifestBundle(candidate); err == nil {
			t.Fatalf("accepted invalid health policy: %+v", candidate)
		}
	}
}
