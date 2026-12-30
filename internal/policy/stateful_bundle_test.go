package policy

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"strings"
	"testing"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/store"
	"agentcd/internal/workflow"
)

func assertErrStatusCode(t *testing.T, err error, status int, code string, desc string) {
	t.Helper()
	var verr *v.Error
	if !errors.As(err, &verr) || verr.Status != status || verr.Code != code {
		t.Fatalf("%s: got %v, want %d %s", desc, err, status, code)
	}
}

func TestStatefulDaemonCRAndBundleActionGrants(t *testing.T) {
	ctx := t.Context()
	img := "registry.example.org/data/redis@sha256:" + strings.Repeat("a", 64)
	bundleDig := "registry.example.org/platform/shop-infra@sha256:" + strings.Repeat("b", 64)

	// 1. AI copilot zero-write policy: read, subscribe, propose, assess, job:readOnly.
	roJob := v.JobTemplate{
		Name: "redis-health", Purpose: "check", Image: img, ServiceAccount: "diag-sa",
		Interpreter: "/bin/sh", Script: "echo ok", ReadOnly: true,
	}
	mutJob := v.JobTemplate{
		Name: "redis-stepdown", Purpose: "check", Image: img, ServiceAccount: "ops-sa",
		Interpreter: "/bin/sh", Script: "redis-cli failover", ReadOnly: false,
		Effect: &v.JobEffect{Type: "cluster", Reversibility: "compensatable", Verification: "externalReceipt"},
	}
	aiTarget := v.Target{Namespace: "data", App: "redis"}
	aiRule := v.Rule{
		Subjects: []string{"system:serviceaccount:ai:copilot"}, Namespaces: []string{"data"}, Apps: []string{"redis"},
		Actions: []string{"read", "subscribe", "propose", "assess", "job:readOnly"},
		Jobs:    []v.JobTemplate{roJob, mutJob},
	}
	aiSnap := compile(acl("ai-copilot", aiRule))

	if _, err := aiSnap.Check(ctx, "system:serviceaccount:ai:copilot", aiTarget, v.Action{Type: "assess"}); err != nil {
		t.Fatalf("AI copilot assess denied: %v", err)
	}
	gRO, err := aiSnap.Check(ctx, "system:serviceaccount:ai:copilot", aiTarget, v.Action{Type: "job", Template: "redis-health"})
	if err != nil || !JobIsReadOnly(gRO.Job) {
		t.Fatalf("AI copilot readOnly job denied: g=%+v err=%v", gRO, err)
	}
	// Mutating job denied under job:readOnly!
	_, err = aiSnap.Check(ctx, "system:serviceaccount:ai:copilot", aiTarget, v.Action{Type: "job", Template: "redis-stepdown"})
	assertErrStatusCode(t, err, 403, "FORBIDDEN", "job:readOnly must reject mutating template")
	// Describe hides mutating templates under job:readOnly and tags readOnly=true.
	desc, err := Describe(aiSnap, "system:serviceaccount:ai:copilot", aiTarget)
	if err != nil || len(desc) != 1 {
		t.Fatalf("Describe failed: %v %+v", err, desc)
	}
	jts := desc[0]["jobTemplates"].([]M)
	if len(jts) != 1 || jts[0]["name"] != "redis-health" || jts[0]["readOnly"] != true {
		t.Fatalf("Describe under job:readOnly leaked mutating job: %+v", jts)
	}

	// Misconfigured ReadOnly:true on migration/direct/mutating job must fail closed!
	for _, bad := range []v.JobTemplate{
		{Name: "m1", Purpose: "migration", Image: img, ServiceAccount: "sa", Interpreter: "/bin/sh", Script: "echo", ReadOnly: true},
		{Name: "m2", Purpose: "check", Image: img, ServiceAccount: "sa", Interpreter: "/bin/sh", Script: "echo", Direct: true, BoundTarget: &aiTarget, ReadOnly: true},
		{Name: "m3", Purpose: "check", Image: img, ServiceAccount: "sa", Interpreter: "/bin/sh", Script: "echo", RequireEvidence: true, ReadOnly: true},
		{Name: "m4", Purpose: "check", Image: img, ServiceAccount: "sa", Interpreter: "/bin/sh", Script: "echo", ReadOnly: true, Effect: &v.JobEffect{Type: "cluster", Reversibility: "irreversible", Verification: "externalReceipt"}},
	} {
		r := v.Rule{Subjects: []string{"dba"}, Namespaces: []string{"data"}, Apps: []string{"redis"}, Actions: []string{"job"}, Jobs: []v.JobTemplate{bad}}
		_, err := Evaluate([]store.Record{acl("bad-ro", r)}, "dba", aiTarget, v.Action{Type: "job", Template: bad.Name})
		assertErrStatusCode(t, err, 403, "FORBIDDEN", "misconfigured readOnly job "+bad.Name)
	}

	// 2. StatefulSet resource allowlist & negative partition rejection.
	stsRule := v.Rule{
		Subjects: []string{"human:dba"}, Namespaces: []string{"data"}, Apps: []string{"redis"},
		Actions:     []string{"statefulPatch", "statefulPartition", "statefulReady", "decision", "job"},
		Resources:   map[string][]string{"StatefulSet": {"redis"}, "ConfigMap": {"redis-cfg-v2"}},
		Images:      []string{"registry.example.org/data/redis@sha256:*"},
		MaxReplicas: 5,
		Jobs:        []v.JobTemplate{roJob},
	}
	stsSnap := compile(acl("sts", stsRule))
	if _, err := stsSnap.Check(ctx, "human:dba", aiTarget, v.Action{Type: "statefulPatch", Name: "redis", Image: img, Replicas: new(5), Partition: new(5), ConfigMap: "redis-cfg-v2"}); err != nil {
		t.Fatalf("authorized statefulPatch denied: %v", err)
	}
	if _, err := stsSnap.Check(ctx, "human:dba", aiTarget, v.Action{Type: "statefulPartition", Name: "redis", Partition: new(2)}); err != nil {
		t.Fatalf("authorized statefulPartition denied: %v", err)
	}
	if _, err := stsSnap.Check(ctx, "human:dba", aiTarget, v.Action{Type: "statefulReady", Name: "redis", Partition: new(2), Image: img, Replicas: new(5)}); err != nil {
		t.Fatalf("authorized statefulReady denied: %v", err)
	}
	// Wrong StatefulSet name, negative partition, replicas > maxReplicas, wrong image all fail closed.
	for _, act := range []v.Action{
		{Type: "statefulPatch", Name: "other-sts", Image: img, Replicas: new(5), Partition: new(5)},
		{Type: "statefulPartition", Name: "redis", Partition: new(-1)},
		{Type: "statefulPatch", Name: "redis", Image: img, Replicas: new(6), Partition: new(6)},
		{Type: "statefulPatch", Name: "redis", Image: "evil.io/redis:latest", Replicas: new(5), Partition: new(5)},
	} {
		_, err := stsSnap.Check(ctx, "human:dba", aiTarget, act)
		assertErrStatusCode(t, err, 403, "FORBIDDEN", fmt.Sprintf("invalid stateful action %+v", act))
	}

	// 3. CustomResource allowlist (CustomResource / Kind / apiVersion+Kind) & hard Secret ban.
	crTarget := v.Target{Namespace: "db", App: "orders-pg"}
	for _, resMap := range []map[string][]string{
		{"CustomResource": {"orders-pg"}},
		{"Cluster": {"orders-pg"}},
		{"postgresql.cnpg.io/v1/Cluster": {"orders-pg"}},
	} {
		crRule := v.Rule{
			Subjects: []string{"human:dba"}, Namespaces: []string{"db"}, Apps: []string{"orders-pg"},
			Actions:   []string{"crPatch", "crReady"},
			Resources: resMap,
			Images:    []string{img},
		}
		crSnap := compile(acl("cr", crRule))
		if _, err := crSnap.Check(ctx, "human:dba", crTarget, v.Action{Type: "crPatch", Name: "orders-pg", APIVersion: "postgresql.cnpg.io/v1", ResourceKind: "Cluster", Image: img}); err != nil {
			t.Fatalf("crPatch denied for resources=%v: %v", resMap, err)
		}
		if _, err := crSnap.Check(ctx, "human:dba", crTarget, v.Action{Type: "crReady", Name: "orders-pg", APIVersion: "postgresql.cnpg.io/v1", ResourceKind: "Cluster"}); err != nil {
			t.Fatalf("crReady denied for resources=%v: %v", resMap, err)
		}
	}
	// Secret smuggling via crPatch MUST fail even under wildcard Secret & CustomResource grants!
	wildSecretRule := v.Rule{
		Subjects: []string{"human:dba"}, Namespaces: []string{"*"}, Apps: []string{"*"},
		Actions: []string{"*"}, Resources: map[string][]string{"Secret": {"*"}, "CustomResource": {"*"}}, Images: []string{"*"},
	}
	_, err = compile(acl("wild-sec", wildSecretRule)).Check(ctx, "human:dba", crTarget, v.Action{Type: "crPatch", Name: "db-creds", APIVersion: "v1", ResourceKind: "Secret", Image: img})
	assertErrStatusCode(t, err, 403, "FORBIDDEN", "crPatch must hard-forbid Secret")

	// 4. DaemonSet actions require Resources["DaemonSet"].
	dsTarget := v.Target{Namespace: "obs", App: "fluent-bit"}
	dsRule := v.Rule{
		Subjects: []string{"human:sre"}, Namespaces: []string{"obs"}, Apps: []string{"fluent-bit"},
		Actions: []string{"daemonPatch", "daemonWave", "decision"}, Resources: map[string][]string{"DaemonSet": {"fluent-bit"}}, Images: []string{img},
	}
	dsSnap := compile(acl("ds", dsRule))
	if _, err := dsSnap.Check(ctx, "human:sre", dsTarget, v.Action{Type: "daemonPatch", Name: "fluent-bit", Image: img}); err != nil {
		t.Fatalf("daemonPatch denied: %v", err)
	}
	if _, err := dsSnap.Check(ctx, "human:sre", dsTarget, v.Action{Type: "daemonWave", Name: "fluent-bit", Image: img}); err != nil {
		t.Fatalf("daemonWave denied: %v", err)
	}
	_, err = dsSnap.Check(ctx, "human:sre", dsTarget, v.Action{Type: "daemonWave", Name: "other-ds"})
	assertErrStatusCode(t, err, 403, "FORBIDDEN", "daemonWave wrong DaemonSet")

	// 5. Legacy Deployment wildcard policy MUST NOT grant StatefulSet, DaemonSet, CR, or ManifestBundle actions!
	legacyDep := compile(acl("legacy-dep", v.Rule{
		Subjects: []string{"agent"}, Namespaces: []string{"*"}, Apps: []string{"*"},
		Actions: []string{"*"}, Resources: map[string][]string{"Deployment": {"*"}, "Service": {"*"}}, Images: []string{"*"}, MaxReplicas: 10,
	}))
	for _, act := range []v.Action{
		{Type: "statefulPatch", Name: "redis", Image: img, Replicas: new(3)},
		{Type: "statefulPartition", Name: "redis", Partition: new(2)},
		{Type: "statefulReady", Name: "redis", Partition: new(2)},
		{Type: "crPatch", Name: "orders-pg", APIVersion: "postgresql.cnpg.io/v1", ResourceKind: "Cluster", Image: img},
		{Type: "crReady", Name: "orders-pg", APIVersion: "postgresql.cnpg.io/v1", ResourceKind: "Cluster"},
		{Type: "daemonPatch", Name: "fluent-bit", Image: img},
		{Type: "daemonWave", Name: "fluent-bit"},
		{Type: "bundleApply", Name: "infra", BundleDigest: bundleDig},
		{Type: "bundleApply"},
		{Type: "bundleRegister"},
		{Type: "bundleAdopt"},
		{Type: "bundleRepair"},
		{Type: "bundleRollback"},
	} {
		_, err := legacyDep.Check(ctx, "agent", v.Target{Namespace: "shop", App: "infra"}, act)
		assertErrStatusCode(t, err, 403, "FORBIDDEN", "legacy Deployment wildcard leaked "+act.Type)
	}

	// 6. Explicit ManifestBundle policy grants all 6 bundle actions & rejects unpinned digest.
	bndTarget := v.Target{Namespace: "shop", App: "infra"}
	bndSnap := compile(acl("bnd", v.Rule{
		Subjects: []string{"human:sre"}, Namespaces: []string{"shop"}, Apps: []string{"infra"},
		Actions:   []string{"read", "bundlePlan", "bundleRegister", "bundleApply", "bundleAdopt", "bundleRepair", "bundleRollback"},
		Resources: map[string][]string{"ManifestBundle": {"infra"}},
		Images:    []string{"registry.example.org/platform/shop-infra@sha256:*"},
	}))
	for _, actType := range []string{"bundlePlan", "bundleRegister", "bundleApply", "bundleAdopt", "bundleRepair", "bundleRollback"} {
		if _, err := bndSnap.Check(ctx, "human:sre", bndTarget, v.Action{Type: actType, Name: "infra", BundleDigest: bundleDig}); err != nil {
			t.Fatalf("bundle action %s denied: %v", actType, err)
		}
		if _, err := bndSnap.Check(ctx, "human:sre", bndTarget, v.Action{Type: actType}); err != nil {
			t.Fatalf("command-level bundle action %s denied: %v", actType, err)
		}
	}
	_, err = bndSnap.Check(ctx, "human:sre", bndTarget, v.Action{Type: "bundleApply", Name: "infra", BundleDigest: "registry.example.org/platform/shop-infra:v1"})
	assertErrStatusCode(t, err, 403, "FORBIDDEN", "bundleApply must reject unpinned tag digest")
	_, err = bndSnap.Check(ctx, "human:sre", bndTarget, v.Action{Type: "bundleApply", Name: "other-bundle", BundleDigest: bundleDig})
	assertErrStatusCode(t, err, 403, "FORBIDDEN", "bundleApply must reject unauthorized bundle name")
}

func TestPropertyHumanAuthorityAndServiceAccountHardExclusion(t *testing.T) {
	reqHuman := v.ApprovalPolicy{Mode: "independent", RequireHuman: true}
	noHuman := v.ApprovalPolicy{Mode: "independent", RequireHuman: false}
	hp := &v.HumanPolicy{
		Prefixes: []string{"oidc:", "human:"},
		Groups:   []string{"dba-team", "system:serviceaccounts", "system:serviceaccounts:ops"},
	}

	// Verified human succeeds in context and via subject check.
	humanCtx := v.WithPrincipal(t.Context(), v.Principal{
		Subject: "oidc:alice@example.com", Groups: []string{"dba-team"}, IsHuman: true, PrincipalClass: v.PrincipalClassHuman,
	})
	if err := RequireHumanAuthority(humanCtx, reqHuman, "oidc:alice@example.com"); err != nil {
		t.Fatalf("verified human denied: %v", err)
	}
	if err := RequireHumanSubject(reqHuman, "oidc:alice@example.com", true); err != nil {
		t.Fatalf("RequireHumanSubject denied verified human: %v", err)
	}
	if !IsHumanActor(humanCtx, hp, "oidc:alice@example.com", []string{"dba-team"}) {
		t.Fatal("IsHumanActor returned false for verified human")
	}

	// Mismatched actor vs context principal MUST fail with 403 HUMAN_APPROVAL_REQUIRED.
	assertErrStatusCode(t, RequireHumanAuthority(humanCtx, reqHuman, "oidc:bob@example.com"), 403, v.CodeHumanApprovalRequired, "actor mismatch")

	// Property: 200 randomized ServiceAccount / anonymous / AI agent identities MUST NEVER pass RequireHuman,
	// even if caller attempts to forge IsHuman=true or adds human groups!
	rng := rand.New(rand.NewPCG(0x48554d41, 0x4e4f4e4c))
	namespaces := []string{"default", "ops", "ai", "agentcd", "prod"}
	saNames := []string{"agent-a", "agent-b", "reviewer-bot", "deployer", "dba-bot"}
	for i := range 200 {
		var sub string
		switch rng.IntN(6) {
		case 0:
			sub = fmt.Sprintf("system:serviceaccount:%s:%s", namespaces[rng.IntN(len(namespaces))], saNames[rng.IntN(len(saNames))])
		case 1:
			sub = fmt.Sprintf(" SYSTEM:ServiceAccount:%s:%s ", namespaces[rng.IntN(len(namespaces))], saNames[rng.IntN(len(saNames))])
		case 2:
			sub = "system:anonymous"
		case 3:
			sub = ""
		case 4:
			sub = "   "
		case 5:
			sub = fmt.Sprintf("bot-agent-%d", i)
		}
		// Even with forged Principal{IsHuman: true} in context:
		forgedCtx := v.WithPrincipal(t.Context(), v.Principal{Subject: sub, Groups: []string{"dba-team"}, IsHuman: true, PrincipalClass: v.PrincipalClassHuman})
		if v.IsNonHumanSubject(sub) {
			assertErrStatusCode(t, RequireHumanAuthority(forgedCtx, reqHuman, sub), 403, v.CodeHumanApprovalRequired, fmt.Sprintf("case %d forged ctx %q", i, sub))
			assertErrStatusCode(t, RequireHumanSubject(reqHuman, sub, true), 403, v.CodeHumanApprovalRequired, fmt.Sprintf("case %d forged subject %q", i, sub))
			if IsHumanActor(forgedCtx, hp, sub, []string{"dba-team"}) {
				t.Fatalf("case %d: IsHumanActor classified %q as human", i, sub)
			}
		} else {
			// Non-human agent without forged human ctx fails closed.
			agentCtx := v.WithPrincipal(t.Context(), hp.Classify(sub, []string{"bots"}))
			assertErrStatusCode(t, RequireHumanAuthority(agentCtx, reqHuman, sub), 403, v.CodeHumanApprovalRequired, fmt.Sprintf("case %d agent %q", i, sub))
			assertErrStatusCode(t, RequireHumanSubject(reqHuman, sub, false), 403, v.CodeHumanApprovalRequired, fmt.Sprintf("case %d agent subj %q", i, sub))
		}
		// Caller in system:serviceaccounts* group must never be classified as human even with human username prefix.
		if IsHumanActor(t.Context(), hp, "oidc:alice@example.com", []string{"dba-team", "system:serviceaccounts:ops"}) {
			t.Fatal("IsHumanActor allowed system:serviceaccounts group")
		}
		// Prune=true requires human even when pol.RequireHuman=false.
		saCtx2 := v.WithPrincipal(t.Context(), hp.Classify("system:serviceaccount:ai:bot", nil))
		assertErrStatusCode(t, RequireHumanForPrune(saCtx2, noHuman, true, "system:serviceaccount:ai:bot"), 403, v.CodeHumanApprovalRequired, "prune=true must require human")
		// When RequireHuman == false and prune == false, enforcement does not reject.
		if err := RequireHumanAuthority(t.Context(), noHuman, sub); err != nil {
			t.Fatalf("case %d: RequireHuman=false unexpectedly failed: %v", i, err)
		}
	}

	// CheckJobAccess: AI Agent can run readOnly job under RequireHuman=true, CANNOT run mutating job!
	img := "registry.example.org/data/redis@sha256:" + strings.Repeat("c", 64)
	tgt := v.Target{Namespace: "data", App: "redis"}
	snap := compile(acl("jobs", v.Rule{
		Subjects: []string{"*"}, Namespaces: []string{"data"}, Apps: []string{"redis"},
		Actions: []string{"job"},
		Jobs: []v.JobTemplate{
			{Name: "diag", Purpose: "check", Image: img, ServiceAccount: "ro-sa", Interpreter: "/bin/sh", Script: "echo ok", ReadOnly: true},
			{Name: "failover", Purpose: "check", Image: img, ServiceAccount: "rw-sa", Interpreter: "/bin/sh", Script: "echo failover", Effect: &v.JobEffect{Type: "cluster", Reversibility: "compensatable", Verification: "externalReceipt"}},
		},
	}))
	saCtx := v.WithPrincipal(t.Context(), hp.Classify("system:serviceaccount:ai:copilot", []string{"system:serviceaccounts:ai"}))
	if _, err := CheckJobAccess(saCtx, snap, reqHuman, "system:serviceaccount:ai:copilot", tgt, "diag"); err != nil {
		t.Fatalf("AI Agent denied readOnly diagnostic job: %v", err)
	}
	_, err := CheckJobAccess(saCtx, snap, reqHuman, "system:serviceaccount:ai:copilot", tgt, "failover")
	assertErrStatusCode(t, err, 403, v.CodeHumanApprovalRequired, "AI Agent must be denied mutating job under requireHuman")
	if _, err := CheckJobAccess(humanCtx, snap, reqHuman, "oidc:alice@example.com", tgt, "failover"); err != nil {
		t.Fatalf("verified human denied mutating job: %v", err)
	}
}

func TestBundleGVKPolicyEnforcementAndCheckRestore(t *testing.T) {
	ctx := t.Context()
	b := v.ManifestBundle{
		Target: v.Target{Namespace: "shop", App: "infra"},
		Source: v.BundleSource{Repository: "registry.example.org/platform/shop-infra", TagPattern: "v[0-9]+"},
		Scope: v.BundleScope{
			Namespaces: []string{"shop"},
			AllowedGVKs: []v.GVK{
				{Group: "", Version: "v1", Kind: "ConfigMap"},
				{Group: "policy", Version: "v1", Kind: "PodDisruptionBudget"},
			},
		},
	}
	snap := compile(acl("bnd", v.Rule{
		Subjects: []string{"human:sre"}, Namespaces: []string{"shop"}, Apps: []string{"infra"},
		Actions: []string{"bundlePlan", "bundleApply", "bundleRollback"}, Resources: map[string][]string{"ManifestBundle": {"infra"}},
	}))

	// Valid GVKs pass.
	if _, err := CheckBundleAccess(ctx, snap, "human:sre", b, "bundleApply", []v.GVK{{Version: "v1", Kind: "ConfigMap"}}); err != nil {
		t.Fatalf("valid bundle access denied: %v", err)
	}
	// Plaintext v1/Secret hard-forbidden.
	_, err := CheckBundleAccess(ctx, snap, "human:sre", b, "bundleApply", []v.GVK{{Version: "v1", Kind: "Secret"}})
	assertErrStatusCode(t, err, 403, v.CodeUnsupportedResource, "v1/Secret must be forbidden")
	// Unlisted GVK rejected.
	_, err = CheckBundleAccess(ctx, snap, "human:sre", b, "bundleApply", []v.GVK{{Group: "apps", Version: "v1", Kind: "Deployment"}})
	assertErrStatusCode(t, err, 403, v.CodeUnsupportedResource, "unlisted GVK must be rejected")
	// Wildcard (exact or partial) in bundle allowedGVKs hard-forbidden even for valid target GVK.
	for _, wildGVK := range []v.GVK{
		{Group: "*", Version: "v1", Kind: "ConfigMap"},
		{Group: "", Version: "v1", Kind: "Secret*"},
		{Group: "", Version: "V1", Kind: "secret"},
	} {
		bWild := b
		bWild.Scope.AllowedGVKs = []v.GVK{wildGVK}
		_, err = CheckBundleAccess(ctx, snap, "human:sre", bWild, "bundleApply", []v.GVK{{Version: "v1", Kind: "ConfigMap"}})
		assertErrStatusCode(t, err, 403, v.CodeUnsupportedResource, fmt.Sprintf("forbidden allowedGVK %+v must be rejected", wildGVK))
	}

	// CheckRestore across StatefulSet, DaemonSet, CustomResource, ManifestBundle (positive & negative).
	img := "registry.example.org/data/redis@sha256:" + strings.Repeat("a", 64)
	fullSnap := compile(acl("restore-all", v.Rule{
		Subjects: []string{"human:dba"}, Namespaces: []string{"*"}, Apps: []string{"*"},
		Actions: []string{"statefulPatch", "statefulPartition", "daemonPatch", "daemonWave", "crPatch", "bundleApply"},
		Resources: map[string][]string{
			"StatefulSet":    {"redis"},
			"DaemonSet":      {"fluent-bit"},
			"CustomResource": {"orders-pg"},
			"ManifestBundle": {"infra"},
			"ConfigMap":      {"redis-cfg-v1"},
		},
		Images:      []string{img},
		MaxReplicas: 5,
	}))
	for _, ch := range []*v.Change{
		{Resource: v.Resource{Kind: "StatefulSet", Name: "redis"}, Before: v.Patch{"image": img, "replicas": 5, "partition": 4, "envFrom": []any{map[string]any{"configMapRef": map[string]any{"name": "redis-cfg-v1"}}}}},
		{Resource: v.Resource{Kind: "DaemonSet", Name: "fluent-bit"}, Before: v.Patch{"image": img, "wave": "wave-1"}},
		{Resource: v.Resource{Kind: "Cluster", Name: "orders-pg"}, Before: v.Patch{"apiVersion": "postgresql.cnpg.io/v1", "image": img}},
		{Resource: v.Resource{Kind: "ManifestBundle", Name: "infra"}, Before: v.Patch{"bundleDigest": "sha256:" + strings.Repeat("9", 64)}},
	} {
		if err := CheckRestore(ctx, fullSnap, "human:dba", v.Target{Namespace: "data", App: "redis"}, ch); err != nil {
			t.Fatalf("CheckRestore(%s) denied: %v", ch.Resource, err)
		}
	}
	// Negative restore cases must fail closed.
	for _, bad := range []*v.Change{
		{Resource: v.Resource{Kind: "StatefulSet", Name: "redis"}, Before: v.Patch{"partition": -1}},
		{Resource: v.Resource{Kind: "StatefulSet", Name: "redis"}, Before: v.Patch{"image": "rogue:latest"}},
		{Resource: v.Resource{Kind: "ManifestBundle", Name: "infra"}, Before: v.Patch{"bundleDigest": "unpinned:v1"}},
		{Resource: v.Resource{Kind: "ManifestBundle", Name: "infra"}, Before: v.Patch{}},
		{Resource: v.Resource{Kind: "Secret", Name: "db-creds"}, Before: v.Patch{"apiVersion": "v1", "image": img}},
	} {
		err := CheckRestore(ctx, fullSnap, "human:dba", v.Target{Namespace: "data", App: "redis"}, bad)
		assertErrStatusCode(t, err, 403, "FORBIDDEN", fmt.Sprintf("CheckRestore must reject %+v", bad))
	}

	// Verify CheckPlan fast-path & slow-path agree on a generated StatefulPartitionPlan.
	stsApp := v.Application{
		Target: v.Target{Namespace: "data", App: "redis"},
		Workload: &v.WorkloadSpec{
			Kind: v.WorkloadStatefulSet, Name: "redis", ServiceName: "redis-headless",
		},
		Strategy:   v.StrategyPartition,
		Partitions: []int{2, 0},
		Container:  "redis",
		Approval:   v.ApprovalPolicy{Mode: "independent", RequireHuman: true, StartUTC: "01:00", EndUTC: "05:00"},
		Versions:   []v.Artifact{{Version: "v2", Image: img, Replicas: 3}},
	}
	plan, err := workflow.StatefulPartitionPlan(stsApp, stsApp.Versions[0], false, false)
	if err != nil {
		t.Fatal(err)
	}
	planRule := v.Rule{
		Subjects: []string{"human:dba"}, Namespaces: []string{"data"}, Apps: []string{"redis"},
		Actions:     []string{"statefulPatch", "statefulPartition", "statefulReady", "decision"},
		Resources:   map[string][]string{"StatefulSet": {"redis"}},
		Images:      []string{img},
		MaxReplicas: 5,
	}
	fastSnap := compile(acl("fast", planRule))
	slowSnap := compile(acl("fast", planRule), acl("extra", v.Rule{Subjects: []string{"other"}, Namespaces: []string{"x"}, Apps: []string{"y"}, Actions: []string{"read"}}))
	if err := CheckPlan(ctx, fastSnap, "human:dba", stsApp.Target, plan); err != nil {
		t.Fatalf("CheckPlan fast-path failed: %v", err)
	}
	if err := CheckPlan(ctx, slowSnap, "human:dba", stsApp.Target, plan); err != nil {
		t.Fatalf("CheckPlan slow-path failed: %v", err)
	}
}
