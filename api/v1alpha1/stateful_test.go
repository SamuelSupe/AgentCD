package v1alpha1

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"
)

func TestWorkloadBackwardCompatibilityAndDefaults(t *testing.T) {
	legacy := Application{
		Target:         Target{Namespace: "shop", App: "orders"},
		Strategy:       StrategyCanary,
		Slots:          []Slot{{Deployment: "orders-a", Track: "blue"}, {Deployment: "orders-b", Track: "green"}},
		Service:        "orders",
		PreviewService: "orders-preview",
		Container:      "app",
		Port:           8080,
		MinReady:       1,
		DrainSeconds:   5,
		Versions:       []Artifact{{Version: "v1", Image: "shop:v1", Replicas: 2}},
		Risk:           RiskPolicy{OnBreach: "rollback", MaxStepPercent: 100, MaxReplicas: 10, MaxChangedResources: 4},
	}
	if got := legacy.EffectiveWorkloadKind(); got != WorkloadDeployment {
		t.Fatalf("legacy EffectiveWorkloadKind() = %q, want %q", got, WorkloadDeployment)
	}
	if legacy.IsStateful() || legacy.IsDaemonSet() {
		t.Fatal("legacy Deployment misclassified as stateful or daemonset")
	}
	if got := legacy.EffectiveRollbackScope(); got != RollbackScopeManagedKubernetesOnly {
		t.Fatalf("legacy EffectiveRollbackScope() = %q, want %q", got, RollbackScopeManagedKubernetesOnly)
	}
	if got := legacy.EffectiveDataCompatibility(); got != "" {
		t.Fatalf("legacy EffectiveDataCompatibility() = %q, want empty", got)
	}
	raw, err := json.Marshal(legacy)
	if err != nil {
		t.Fatal(err)
	}
	for _, omitted := range []string{`"workload"`, `"partitions"`, `"waves"`, `"dataCompatibility"`, `"requireHuman"`} {
		if strings.Contains(string(raw), omitted) {
			t.Fatalf("legacy Application JSON unexpectedly contains %s: %s", omitted, raw)
		}
	}

	sts := Application{
		Target:   Target{Namespace: "data", App: "redis"},
		Workload: &WorkloadSpec{Kind: WorkloadStatefulSet, Name: "redis-sts", ServiceName: "redis-headless"},
		Strategy: StrategyPartition,
	}
	if !sts.IsStateful() || sts.WorkloadName() != "redis-sts" {
		t.Fatalf("unexpected StatefulSet classification: stateful=%v name=%q", sts.IsStateful(), sts.WorkloadName())
	}
	if got := sts.EffectiveDataCompatibility(); got != DataCompatibilityForwardOnly {
		t.Fatalf("default stateful dataCompatibility = %q, want %q", got, DataCompatibilityForwardOnly)
	}
	if got := sts.EffectiveRollbackScope(); got != RollbackScopeFreezeOnlyDataIrreversible {
		t.Fatalf("forwardOnly rollbackScope = %q, want %q", got, RollbackScopeFreezeOnlyDataIrreversible)
	}
	sts.DataCompatibility = DataCompatibilityBackwardCompatible
	if got := sts.EffectiveRollbackScope(); got != RollbackScopeInPlaceCompatibleOnly {
		t.Fatalf("backwardCompatible rollbackScope = %q, want %q", got, RollbackScopeInPlaceCompatibleOnly)
	}

	ds := Application{
		Target:   Target{Namespace: "obs", App: "agent"},
		Workload: &WorkloadSpec{Kind: WorkloadDaemonSet},
		Strategy: StrategyWave,
	}
	if !ds.IsDaemonSet() || ds.IsStateful() || ds.WorkloadName() != "agent" {
		t.Fatalf("unexpected DaemonSet helpers: ds=%v stateful=%v name=%q", ds.IsDaemonSet(), ds.IsStateful(), ds.WorkloadName())
	}
}

func TestReleaseHooksPostPartition(t *testing.T) {
	var nilHooks *ReleaseHooks
	if !nilHooks.Empty() || nilHooks.Spec("postPartition") != nil {
		t.Fatal("nil hooks must be empty")
	}
	h := &ReleaseHooks{PostPartition: &HookSpec{Template: "repl-check", TimeoutSeconds: 120, OnFailure: "pause"}}
	if h.Empty() {
		t.Fatal("hooks with postPartition reported empty")
	}
	if got := h.Spec("postPartition"); got == nil || got.Template != "repl-check" {
		t.Fatalf("Spec(postPartition) = %+v", got)
	}
}

func TestHumanPolicyHardInvariantServiceAccountNeverHuman(t *testing.T) {
	// Even under maximally permissive / adversarial configs, system:serviceaccount: MUST NEVER be human.
	configs := []HumanPolicy{
		{},
		{Prefixes: []string{"", "system:", "system:serviceaccount:", "oidc:", "s"}},
		{Groups: []string{"", "system:authenticated", "system:serviceaccounts", "system:serviceaccounts:ops", "dba-team"}},
		{Prefixes: []string{"system:serviceaccount:prod:deployer"}, Groups: []string{"dba-team", "sre-admins"}},
	}
	saSubjects := []string{
		"system:serviceaccount:default:ai-copilot",
		"  system:serviceaccount:prod:deployer  ",
		"SYSTEM:SERVICEACCOUNT:prod:bot",
		"System:ServiceAccount:kube-system:admin",
		"",
		"   ",
		"system:anonymous",
		"  SYSTEM:ANONYMOUS ",
	}
	groups := []string{"dba-team", "sre-admins", "system:authenticated", "system:serviceaccounts", "system:serviceaccounts:ops"}
	for ci, cfg := range configs {
		for _, sub := range saSubjects {
			if cfg.IsHuman(sub, groups) {
				t.Fatalf("SECURITY VIOLATION cfg[%d] classified %q as human", ci, sub)
			}
			p := cfg.Classify(sub, groups)
			if p.IsHuman {
				t.Fatalf("SECURITY VIOLATION cfg[%d] Classify(%q).IsHuman=true", ci, sub)
			}
			if strings.HasPrefix(strings.ToLower(sub), ServiceAccountPrefix) && p.PrincipalClass != PrincipalClassServiceAccount {
				t.Fatalf("cfg[%d] Classify(%q).PrincipalClass=%q, want %q", ci, sub, p.PrincipalClass, PrincipalClassServiceAccount)
			}
		}
	}

	// Valid human subjects match via prefix or group.
	pol := HumanPolicy{
		Prefixes: ParseCSVList(" oidc: , , sso: "),
		Groups:   ParseCSVList(" dba-team , sre-humans "),
	}
	if p := pol.Classify("oidc:alice@example.com", nil); !p.IsHuman || p.PrincipalClass != PrincipalClassHuman {
		t.Fatalf("OIDC prefix user should be human: %+v", p)
	}
	if p := pol.Classify("bob@example.com", []string{"dba-team"}); !p.IsHuman || p.PrincipalClass != PrincipalClassHuman {
		t.Fatalf("group member should be human: %+v", p)
	}
	if p := pol.Classify("bot-user", []string{"other-group"}); p.IsHuman || p.PrincipalClass != PrincipalClassAgent {
		t.Fatalf("non-matching user should be agent: %+v", p)
	}

	// Any caller in system:serviceaccounts or system:serviceaccounts:* is never human even with non-SA username.
	if pol.IsHuman("oidc:alice@example.com", []string{"dba-team", "system:serviceaccounts"}) ||
		pol.IsHuman("oidc:alice@example.com", []string{"dba-team", "system:serviceaccounts:ops"}) {
		t.Fatal("SECURITY VIOLATION: caller with system:serviceaccounts group classified as human")
	}
	if p := pol.Classify("oidc:alice@example.com", []string{"dba-team", "system:serviceaccounts:ops"}); p.IsHuman || p.PrincipalClass != PrincipalClassServiceAccount {
		t.Fatalf("caller with system:serviceaccounts group not classified as serviceAccount: %+v", p)
	}

	// Context hardening: forged Principal with IsHuman=true for SA, empty, anonymous, or SA group is neutralized.
	for _, forged := range []Principal{
		{Subject: "system:serviceaccount:ops:agent", IsHuman: true, PrincipalClass: PrincipalClassHuman},
		{Subject: "  system:serviceaccount:ops:agent ", IsHuman: true, PrincipalClass: PrincipalClassHuman},
		{Subject: "", IsHuman: true, PrincipalClass: PrincipalClassHuman},
		{Subject: "   ", IsHuman: true, PrincipalClass: PrincipalClassHuman},
		{Subject: "System:Anonymous", IsHuman: true, PrincipalClass: PrincipalClassHuman},
		{Subject: "oidc:alice", Groups: []string{"system:serviceaccounts:default"}, IsHuman: true, PrincipalClass: PrincipalClassHuman},
	} {
		forgedCtx := WithPrincipal(context.Background(), forged)
		if ContextIsHuman(forgedCtx, forged.Subject) || ContextIsHuman(forgedCtx, "") {
			t.Fatalf("SECURITY VIOLATION: WithPrincipal/ContextIsHuman allowed forged %+v", forged)
		}
		if p, ok := PrincipalFromContext(forgedCtx); !ok || p.IsHuman {
			t.Fatalf("forged principal %+v not neutralized: %+v", forged, p)
		}
	}

	// Mismatched subject in ContextIsHuman must return false.
	humanCtx := WithPrincipal(context.Background(), pol.Classify("oidc:alice", nil))
	if !ContextIsHuman(humanCtx, "oidc:alice") || ContextIsHuman(humanCtx, "oidc:bob") {
		t.Fatal("ContextIsHuman subject matching failed")
	}

	// Request.SubjectIsHuman omits when false and round-trips when true.
	if raw, err := json.Marshal(Request{ID: "req-1", Subject: "system:serviceaccount:ops:bot"}); err != nil || strings.Contains(string(raw), "subjectIsHuman") {
		t.Fatalf("non-human Request should omit subjectIsHuman: %s %v", raw, err)
	}
	reqRaw, err := json.Marshal(Request{ID: "req-2", Subject: "bob@example.com", SubjectIsHuman: true})
	if err != nil || !strings.Contains(string(reqRaw), `"subjectIsHuman":true`) {
		t.Fatalf("human Request missing subjectIsHuman=true: %s %v", reqRaw, err)
	}
	var decodedReq Request
	if err := json.Unmarshal(reqRaw, &decodedReq); err != nil || !decodedReq.SubjectIsHuman {
		t.Fatalf("Request.SubjectIsHuman round-trip failed: %+v %v", decodedReq, err)
	}
}

func TestBundleInvariantsAndStateBudget(t *testing.T) {
	for _, k := range []string{"PersistentVolumeClaim", "persistentvolumeclaim", "  PersistentVolume ", "NAMESPACE", "customResourceDefinition"} {
		if !IsProtectedBundleKind(k) {
			t.Fatalf("%q must be protected from deletion", k)
		}
	}
	if IsProtectedBundleKind("ConfigMap") || IsProtectedBundleKind("CronJob") {
		t.Fatal("ConfigMap/CronJob should not be marked protected")
	}
	for _, bad := range []GVK{
		{Group: "", Version: "v1", Kind: "Secret"},
		{Group: "", Version: "V1", Kind: "Secret"},
		{Group: "", Version: "", Kind: "Secret"},
		{Group: "", Version: "v1", Kind: "secret"},
		{Group: "*", Version: "v1", Kind: "ConfigMap"},
		{Group: "apps*", Version: "v1", Kind: "Deployment"},
		{Group: "apps", Version: "v*", Kind: "Deployment"},
		{Group: "batch", Version: "v1", Kind: "Secret*"},
	} {
		if !IsForbiddenBundleGVK(bad) {
			t.Fatalf("GVK %+v must be forbidden", bad)
		}
	}
	for _, good := range []GVK{
		{Group: "", Version: "v1", Kind: "ConfigMap"},
		{Group: "external-secrets.io", Version: "v1beta1", Kind: "ExternalSecret"},
		{Group: "policy", Version: "v1", Kind: "PodDisruptionBudget"},
	} {
		if IsForbiddenBundleGVK(good) {
			t.Fatalf("valid GVK %+v rejected", good)
		}
	}

	// Verify 64-object ManifestBundle TargetState fits comfortably inside 780 KiB budget.
	now := time.Now().UTC()
	diffs := make([]BundleResourceDiff, MaxBundleResources)
	digests := make([]BundleManifestDigest, MaxBundleResources)
	hex64 := strings.Repeat("a", 64)
	for i := range MaxBundleResources {
		gvk := GVK{Group: "networking.k8s.io", Version: "v1", Kind: "NetworkPolicy"}
		name := fmt.Sprintf("policy-%02d", i)
		diffs[i] = BundleResourceDiff{GVK: gvk, Namespace: "shop", Name: name, UID: fmt.Sprintf("uid-%02d", i), BeforeDigest: hex64, AfterDigest: hex64, Op: BundleOpUpdate}
		digests[i] = BundleManifestDigest{GVK: gvk, Namespace: "shop", Name: name, UID: fmt.Sprintf("uid-%02d", i), Digest: hex64}
	}
	ref := &BundleVersionRef{Version: "v1.2.3", Digest: "registry.example.org/platform/shop-infra@sha256:" + hex64, RunID: "run-1", AppliedAt: &now, Resources: digests}
	st := TargetState{
		Bundle: &BundleState{Mode: "active", Generation: 1, Stable: ref, Previous: ref, LastRunID: "run-1"},
		Run: &Run{
			ID: "run-1", Target: Target{Namespace: "shop", App: "infra"}, Subject: "oidc:sre", State: Completed,
			Bundle: &BundleRecord{
				BundleSpecDigest: hex64, Generation: 1, Stable: ref, Candidate: *ref,
				Summary: &BundleSummary{Version: "v1.2.3", Digest: ref.Digest, ResourceCount: MaxBundleResources, Updated: MaxBundleResources, Diffs: diffs},
			},
		},
	}
	// Realistic compact form: BundleState stores resource inventory; Run.Bundle.Summary stores diffs.
	compactRef := &BundleVersionRef{Version: "v1.2.3", Digest: ref.Digest, RunID: "run-1", AppliedAt: &now}
	compactState := TargetState{
		Bundle: &BundleState{Mode: "active", Generation: 1, Stable: ref, Previous: ref, LastRunID: "run-1"},
		Run: &Run{
			ID: "run-1", Target: Target{Namespace: "shop", App: "infra"}, Subject: "oidc:sre", State: Completed,
			Bundle: &BundleRecord{
				BundleSpecDigest: hex64, Generation: 1, Stable: compactRef, Candidate: *compactRef,
				Summary: &BundleSummary{Version: "v1.2.3", Digest: ref.Digest, ResourceCount: MaxBundleResources, Updated: MaxBundleResources, Diffs: diffs},
			},
		},
	}
	if sz := Size(compactState); sz > 48<<10 {
		t.Fatalf("compact 64-object ManifestBundle TargetState is %d bytes (expected <= 48 KiB)", sz)
	}
	if sz := Size(st); sz > 96<<10 {
		t.Fatalf("worst-case duplicated 64-object ManifestBundle TargetState is %d bytes (expected <= 96 KiB for 780 KiB budget)", sz)
	}
}

func TestActionResourceAndReadOnly(t *testing.T) {
	if got := (Action{Type: "statefulPatch", Name: "redis"}).Resource(); got != (Resource{Kind: "StatefulSet", Name: "redis"}) {
		t.Fatalf("statefulPatch Resource() = %+v", got)
	}
	if got := (Action{Type: "crPatch", Name: "orders-pg", ResourceKind: "Cluster"}).Resource(); got != (Resource{Kind: "Cluster", Name: "orders-pg"}) {
		t.Fatalf("crPatch Resource() = %+v", got)
	}
	if !(Action{Type: "statefulReady"}).ReadOnly() || !(Action{Type: "crReady"}).ReadOnly() {
		t.Fatal("statefulReady and crReady must be ReadOnly")
	}
	if (Action{Type: "statefulPatch"}).ReadOnly() || (Action{Type: "bundleApply"}).ReadOnly() {
		t.Fatal("mutating actions must not be ReadOnly")
	}
	if !(Action{Type: "bundleApply"}).Exclusive() {
		t.Fatal("bundleApply must be Exclusive")
	}
	for _, k := range []string{"deploy", "statefulPatch", "statefulPartition", "statefulReady", "crPatch", "crReady", "daemonPatch", "daemonWave", "bundleApply"} {
		if _, ok := ActionSpec(k); !ok {
			t.Fatalf("ActionSpec(%q) not found", k)
		}
	}
}
