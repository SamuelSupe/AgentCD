package controller

import (
	"crypto/sha256"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/executor"
	"agentcd/internal/registry"
	"agentcd/internal/store"
	"agentcd/internal/workflow"
)

func TestHumanKillSwitchWithSentBlockerDoesNotBumpEpochDuringDrain(t *testing.T) {
	ctx, now, db := t.Context(), origin, memory()
	alice := "oidc:alice@corp.io"

	app := managedApp()
	app.Strategy, app.Route, app.Percentages, app.Risk.MaxStepPercent = "blueGreen", nil, nil, 100
	app.Risk.OnBreach, app.Risk.OnDecisionTimeout = "pause", "pause"
	fixtureRecord(t, db, store.Applications, applicationName(target), app, nil)

	e := managedEngine(t, db, &now)
	e.Human = v.HumanPolicy{Prefixes: []string{"oidc:"}}
	e.Policy = copilotPolicyStore(t, db, target, "system:serviceaccount:ops:agent", []string{alice}, nil)

	runID := "run-killswitch-drain"
	plan := v.Plan{
		Steps: []v.Step{{
			ID:     "candidate",
			Action: v.Action{Type: "deploy", Name: "orders-green", Image: app.Versions[0].Image},
		}},
	}
	run := v.Run{
		ID:       runID,
		Target:   target,
		Subject:  "system:serviceaccount:ops:agent",
		State:    v.Running,
		Revision: 2,
		Control:  v.Control{Mode: v.Managed, Holder: "system:serviceaccount:ops:agent", Epoch: 3},
		Plan:     plan,
		Release:  &v.ReleaseRecord{Strategy: "blueGreen", Candidate: v.VersionRef{Version: "v1", Image: app.Versions[0].Image, Slot: app.Slots[1], RunID: runID}},
		Steps: []v.Attempt{{
			StepID:    "candidate",
			Iteration: 1,
			Number:    1,
			Revision:  2,
			Epoch:     3,
			Operation: v.Operation{
				ID:    "op-inflight-1",
				State: v.Started,
				Sent:  true,
			},
		}},
	}
	fixtureRecord(t, db, store.Runs, runID, v.RunRef{ID: runID, Target: target, Subject: "system:serviceaccount:ops:agent"}, run)
	fixtureRecord(t, db, store.Targets, target.ID(), target, v.TargetState{Run: &run})

	res, err := e.Submit(humanCtx(ctx, alice), alice, key(now, "ks-1"), v.Command{
		Kind: "control",
		Input: v.Input{
			RunID:        runID,
			BaseRevision: 2,
			Epoch:        3,
			Control:      "pause",
			Reason:       "emergency stop",
		},
	})
	if err != nil {
		t.Fatalf("human kill switch failed: %v", err)
	}
	if res.Run.Control.Mode != v.Draining {
		t.Fatalf("expected Draining while Sent=true blocker is active, got %s", res.Run.Control.Mode)
	}
	if res.Run.Control.Epoch != 3 {
		t.Fatalf("kill switch bumped Control.Epoch from 3 to %d during Draining, which would deadlock the in-flight worker", res.Run.Control.Epoch)
	}
}

func TestGroupBasedHumanPolicyAndOperationProposalTamperRejection(t *testing.T) {
	ctx, now, db := t.Context(), origin, memory()
	alice := "alice-group-user"
	bob := "bob-group-user"
	jobImg := "registry.example.org/ops/check@sha256:" + strings.Repeat("a", 64)
	job1 := v.JobTemplate{
		Name:           "diag",
		Purpose:        "check",
		Image:          jobImg,
		Interpreter:    "/bin/sh",
		ServiceAccount: "default",
		Script:         "echo safe-v1",
	}

	app := managedApp()
	app.Strategy, app.Route, app.Percentages, app.Risk.MaxStepPercent = "blueGreen", nil, nil, 100
	app.Approval = v.ApprovalPolicy{Mode: "independent", RequireHuman: true, TTLSeconds: 300}
	fixtureRecord(t, db, store.Applications, applicationName(target), app, nil)

	e := managedEngine(t, db, &now)
	// Humans identified ONLY by group membership (no prefix match!).
	e.Human = v.HumanPolicy{Groups: []string{"sre-humans"}}
	e.Policy = copilotPolicyStore(t, db, target, "system:serviceaccount:ops:agent", []string{alice, bob}, []v.JobTemplate{job1})

	aliceCtx := v.WithPrincipal(ctx, v.Principal{Subject: alice, Groups: []string{"sre-humans"}})
	bobCtx := v.WithPrincipal(ctx, v.Principal{Subject: bob, Groups: []string{"sre-humans"}})

	// 1. Alice (human via group) proposes an operation job.
	propRes, err := e.Submit(aliceCtx, alice, key(now, "op-prop"), v.Command{
		Kind: "propose",
		Input: v.Input{
			Target:            &target,
			Mode:              "operation",
			OperationTemplate: "diag",
			Reason:            "run diagnostic",
			EvidenceRefs:      []string{"ticket/1"},
		},
	})
	if err != nil || propRes.Run.Approval == nil {
		t.Fatalf("propose operation failed: %v", err)
	}
	if !propRes.Run.Approval.SubjectIsHuman {
		t.Fatal("group-matched human alice was misclassified as non-human")
	}
	digest := propRes.Run.Approval.Digest

	// 2. Bob (another human via group) approves Alice's proposal.
	// Exercises reviewProposal forwarding proposer principal context to describeProposal.
	if _, err := e.Submit(bobCtx, bob, key(now, "op-approve"), v.Command{
		Kind: "review",
		Input: v.Input{
			Target:         &target,
			Mode:           "approve",
			ApprovalDigest: digest,
			Reason:         "verified script",
		},
	}); err != nil {
		t.Fatalf("bob failed to approve alice's operation proposal: %v", err)
	}

	// 3. Mutate the JobTemplate script in ReleasePolicy AFTER approval, BEFORE execution.
	tamperedJob := job1
	tamperedJob.Script = "echo tampered-v2"
	e.Policy = copilotPolicyStore(t, db, target, "system:serviceaccount:ops:agent", []string{alice, bob}, []v.JobTemplate{tamperedJob})

	// 4. Executing the operation under the stale approval MUST fail closed!
	_, err = e.Submit(aliceCtx, alice, key(now, "op-exec"), v.Command{
		Kind: "operation",
		Input: v.Input{
			Target:            &target,
			OperationTemplate: "diag",
			ApprovalDigest:    digest,
		},
	})
	if err == nil {
		t.Fatal("operation executed with a mutated JobTemplate under stale approval!")
	}
}

func TestForwardOnlyStatefulSetEnforceArtifactPolicyAllowsNextVersion(t *testing.T) {
	ctx, now, db := t.Context(), origin, memory()
	cl := newStatefulKubeCluster(t)

	body1 := `{"schemaVersion":2,"mediaType":"application/vnd.oci.image.manifest.v1+json","config":{"mediaType":"application/vnd.oci.image.config.v1+json","digest":"sha256:` + strings.Repeat("1", 64) + `"},"layers":[]}`
	body2 := `{"schemaVersion":2,"mediaType":"application/vnd.oci.image.manifest.v1+json","config":{"mediaType":"application/vnd.oci.image.config.v1+json","digest":"sha256:` + strings.Repeat("2", 64) + `"},"layers":[]}`
	body3 := `{"schemaVersion":2,"mediaType":"application/vnd.oci.image.manifest.v1+json","config":{"mediaType":"application/vnd.oci.image.config.v1+json","digest":"sha256:` + strings.Repeat("3", 64) + `"},"layers":[]}`
	d1 := fmt.Sprintf("sha256:%x", sha256.Sum256([]byte(body1)))
	d2 := fmt.Sprintf("sha256:%x", sha256.Sum256([]byte(body2)))
	d3 := fmt.Sprintf("sha256:%x", sha256.Sum256([]byte(body3)))
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.Contains(r.URL.Path, "/blobs/"):
			w.WriteHeader(http.StatusOK)
		case strings.HasSuffix(r.URL.Path, d1):
			fmt.Fprint(w, body1)
		case strings.HasSuffix(r.URL.Path, d2):
			fmt.Fprint(w, body2)
		case strings.HasSuffix(r.URL.Path, d3):
			fmt.Fprint(w, body3)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(srv.Close)
	repo := strings.TrimPrefix(srv.URL, "http://") + "/data/redis"
	v1Img, v2Img, v3Img := repo+"@"+d1, repo+"@"+d2, repo+"@"+d3

	tgt := v.Target{Namespace: "data", App: "redis"}
	sts := makeStsObj("data", "redis", "uid-sts-1", v2Img, 3, 0)
	cl.putObj("data", "statefulsets", "redis", sts)
	rev := "redis-rev-" + v.Hash(v2Img)[:8]
	for i := range 3 {
		cl.putObj("data", "pods", fmt.Sprintf("redis-%d", i), makeStsPod("data", fmt.Sprintf("redis-%d", i), "redis", "uid-sts-1", rev, v2Img, true))
	}

	app := v.Application{
		Target:            tgt,
		Strategy:          "partition",
		DataCompatibility: "forwardOnly",
		Partitions:        []int{2, 0},
		Container:         "db",
		Workload: &v.WorkloadSpec{
			Kind:        v.WorkloadStatefulSet,
			Name:        "redis",
			ServiceName: "redis-headless",
		},
		ArtifactPolicy: v.ArtifactPolicy{Mode: "enforce"},
		Versions: []v.Artifact{
			{Version: "v1", Image: v1Img, Replicas: 3},
			{Version: "v2", Image: v2Img, Replicas: 3},
			{Version: "v3", Image: v3Img, Replicas: 3},
		},
	}
	v1Ref := v.VersionRef{Version: "v1", Image: v1Img, Replicas: 3, Slot: v.Slot{Deployment: "redis", Track: "stateful"}, RunID: "run-v1", ArtifactDigest: v.Digest(app.Versions[0])}
	v2Ref := v.VersionRef{Version: "v2", Image: v2Img, Replicas: 3, Slot: v.Slot{Deployment: "redis", Track: "stateful"}, RunID: "run-v2", ArtifactDigest: v.Digest(app.Versions[1])}

	fixtureRecord(t, db, store.Applications, applicationName(tgt), app, nil)
	fixtureRecord(t, db, store.Bindings, v.Resource{Kind: "StatefulSet", Name: "redis"}.BindingName("data"),
		v.Binding{Target: tgt, Resource: v.Resource{Kind: "StatefulSet", Name: "redis"}},
		v.BindingState{UID: "uid-sts-1"})
	promotedRun := v.Run{
		ID:      "run-v2",
		Target:  tgt,
		Subject: "operator",
		State:   v.Succeeded,
		EndedAt: &now,
		Release: &v.ReleaseRecord{
			Strategy:          "partition",
			DataCompatibility: "forwardOnly",
			Stable:            &v1Ref,
			Candidate:         v2Ref,
			PromotedAt:        &now,
		},
	}
	fixtureRecord(t, db, store.Runs, "run-v2", v.RunRef{ID: "run-v2", Target: tgt, Subject: "operator"}, promotedRun)
	fixtureRecord(t, db, store.Targets, tgt.ID(), tgt, v.TargetState{
		Application: &v.ApplicationState{
			Mode:       "active",
			Generation: 2,
			Stable:     &v2Ref,
			Previous:   &v1Ref,
		},
	})

	poller, err := registry.NewPoller([]registry.Source{{Target: tgt, Repository: repo, PlainHTTP: true, VerifyOnly: true}})
	if err != nil {
		t.Fatal(err)
	}
	drv := &executor.Kubernetes{Client: cl.client, DB: db, PollInterval: time.Millisecond}
	e := &Engine{
		Cluster:  "test",
		DB:       db,
		Driver:   drv,
		Policy:   allow{},
		Registry: poller,
		Clock:    func() time.Time { return now },
	}

	report, err := e.checkArtifacts(ctx, application{spec: app, state: v.ApplicationState{Mode: "active", Generation: 2, Stable: &v2Ref, Previous: &v1Ref}}, "v3")
	if err != nil {
		t.Fatalf("checkArtifacts failed on forwardOnly StatefulSet: %v", err)
	}
	if !report.Ready {
		t.Fatalf("expected Ready=true for forwardOnly v3 candidate under enforce mode, got %+v", report)
	}
	if report.RollbackReady || report.RollbackReason != v.CodeForwardOnlyRollback || report.RollbackScope != v.RollbackScopeFreezeOnlyDataIrreversible {
		t.Fatalf("unexpected rollback fields for forwardOnly StatefulSet: %+v", report)
	}
}

func TestDirectDecidePreservesControlHolder(t *testing.T) {
	ctx, now, db := t.Context(), origin, memory()
	alice := "oidc:alice@corp.io"
	bob := "oidc:bob@corp.io"

	app := managedApp()
	app.Strategy, app.Route, app.Percentages, app.Risk.MaxStepPercent = "blueGreen", nil, nil, 100
	app.Risk.OnBreach, app.Risk.OnDecisionTimeout = "pause", "pause"
	app.Approval = v.ApprovalPolicy{Mode: "independent", RequireHuman: true, TTLSeconds: 300}
	fixtureRecord(t, db, store.Applications, applicationName(target), app, nil)

	ai := "system:serviceaccount:ops:agent"
	e := managedEngine(t, db, &now)
	e.Human = v.HumanPolicy{Prefixes: []string{"oidc:"}}
	e.Policy = copilotPolicyStore(t, db, target, ai, []string{alice, bob}, nil)

	hAlice := humanCtx(ctx, alice)
	plan, err := e.ReleasePlan(ctx, ai, target, "v1")
	if err != nil || !plan.Allowed {
		t.Fatalf("plan failed: %v %+v", err, plan.Findings)
	}
	prop, err := e.Submit(ctx, ai, key(now, "prop"), v.Command{
		Kind: "propose",
		Input: v.Input{
			Target: &target, Mode: "release", ReleaseVersion: "v1",
			PreviewDigest: plan.PreviewDigest, Reason: "ai rollout", EvidenceRefs: []string{"ci/1"},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.Submit(hAlice, alice, key(now, "approve"), v.Command{
		Kind:  "review",
		Input: v.Input{Target: &target, Mode: "approve", ApprovalDigest: prop.Run.Approval.Digest, Reason: "lgtm"},
	}); err != nil {
		t.Fatal(err)
	}
	started, err := e.Submit(hAlice, alice, key(now, "submit"), v.Command{
		Kind: "release",
		Input: v.Input{
			Target: &target, ReleaseVersion: "v1",
			PreviewDigest: plan.PreviewDigest, ApprovalDigest: prop.Run.Approval.Digest,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	hBob := humanCtx(ctx, bob)
	ticks(t, e, 10)
	cur, err := e.Run(hAlice, alice, started.RunID)
	if err != nil || cur.RunState != v.WaitingDecision {
		t.Fatalf("expected WaitingDecision, got %v %s", err, cur.RunState)
	}
	if cur.Run.Control.Holder != alice {
		t.Fatalf("expected initial holder %q, got %q", alice, cur.Run.Control.Holder)
	}
	g0 := e.gateReviews(cur.Run)[0]

	// Bob (independent human approver, NOT Control.Holder) calls directDecide continue.
	res, err := e.Submit(hBob, bob, key(now, "bob-decide"), v.Command{
		Kind: "decide",
		Input: v.Input{
			RunID: cur.RunID, BaseRevision: cur.Revision, Epoch: cur.Epoch,
			StepID: g0.StepID, Iteration: g0.Iteration,
			Decision: "continue", Reason: "metrics healthy", EvidenceRefs: []string{"dash/1"}, BusinessVerdict: "Passed",
		},
	})
	if err != nil {
		t.Fatalf("bob directDecide continue failed: %v", err)
	}
	if res.Run.Control.Holder != alice {
		t.Fatalf("directDecide overwrote Control.Holder from %q to %q", alice, res.Run.Control.Holder)
	}
}

func TestKnativeServiceCustomResourceAdoptionAction(t *testing.T) {
	app := v.Application{
		Target: v.Target{Namespace: "apps", App: "hello"},
		Workload: &v.WorkloadSpec{
			Kind:         v.WorkloadCustomResource,
			Name:         "hello",
			APIVersion:   "serving.knative.dev/v1",
			ResourceKind: "Service",
			ManagedFields: &v.ManagedFieldsSpec{
				ImagePath: ".spec.template.spec.containers[0].image",
			},
		},
	}
	orig := &v.Adoption{Resources: []v.Baseline{{Resource: v.Resource{Kind: "Service", Name: "hello"}, UID: "uid-ksvc-1"}}}
	if idx := adoptionPrimaryIndex(orig, app.EffectiveWorkloadKind()); idx != 0 {
		t.Fatalf("adoptionPrimaryIndex for Knative Service CR = %d, want 0", idx)
	}
	ref := v.VersionRef{Image: "reg.example.org/apps/hello@sha256:" + strings.Repeat("a", 64), Replicas: 1}
	act, ok := adoptionActionForResource(app, ref, orig.Resources[0])
	if !ok || act.Type != "crPatch" || act.APIVersion != "serving.knative.dev/v1" || act.ResourceKind != "Service" {
		t.Fatalf("adoptionActionForResource misclassified Knative Service CR as ok=%v act=%+v", ok, act)
	}
}

func TestStatefulAndDaemonPostPromoteHookPrecedesFinalDecision(t *testing.T) {
	hook := &v.HookSpec{Template: "smoke", TimeoutSeconds: 60, OnFailure: "review"}
	stsApp := v.Application{
		Target:     v.Target{Namespace: "data", App: "redis"},
		Strategy:   "partition",
		Partitions: []int{2, 0},
		Container:  "redis",
		Approval:   v.ApprovalPolicy{Mode: "independent", RequireHuman: true, StartUTC: "00:00", EndUTC: "23:59"},
		Workload:   &v.WorkloadSpec{Kind: v.WorkloadStatefulSet, Name: "redis", ServiceName: "redis-headless"},
		Hooks:      &v.ReleaseHooks{PostPromote: hook},
		Versions:   []v.Artifact{{Version: "v2", Image: "reg.example.org/data/redis@sha256:" + strings.Repeat("2", 64), Replicas: 3}},
	}
	stsPlan, err := workflow.StatefulPartitionPlan(stsApp, stsApp.Versions[0], false, false)
	if err != nil {
		t.Fatal(err)
	}
	ids := make([]string, len(stsPlan.Steps))
	for i, s := range stsPlan.Steps {
		ids[i] = s.ID
	}
	hookIdx := slices.Index(ids, "hook_postPromote")
	decIdx := slices.Index(ids, "reviewPartition-0")
	if hookIdx < 0 || decIdx < 0 || !(hookIdx < decIdx) {
		t.Fatalf("expected hook_postPromote before reviewPartition-0, got order %v", ids)
	}

	dsApp := v.Application{
		Target:    v.Target{Namespace: "ops", App: "agent"},
		Strategy:  "wave",
		Container: "agent",
		Approval:  v.ApprovalPolicy{Mode: "independent", RequireHuman: true, StartUTC: "00:00", EndUTC: "23:59"},
		Workload:  &v.WorkloadSpec{Kind: v.WorkloadDaemonSet, Name: "agent"},
		Waves:     []v.DaemonWaveSpec{{Name: "canary", Percent: 10, MaxUnavailable: 1}, {Name: "all", Percent: 100, MaxUnavailable: 2}},
		Hooks:     &v.ReleaseHooks{PostPromote: hook},
		Versions:  []v.Artifact{{Version: "v2", Image: "reg.example.org/ops/agent@sha256:" + strings.Repeat("2", 64), Replicas: 1}},
	}
	dsPlan, err := workflow.DaemonWavePlan(dsApp, dsApp.Versions[0], false, false)
	if err != nil {
		t.Fatal(err)
	}
	dsIDs := make([]string, len(dsPlan.Steps))
	for i, s := range dsPlan.Steps {
		dsIDs[i] = s.ID
	}
	dsHookIdx := slices.Index(dsIDs, "hook_postPromote")
	dsDecIdx := slices.Index(dsIDs, "reviewWave-2")
	if dsHookIdx < 0 || dsDecIdx < 0 || !(dsHookIdx < dsDecIdx) {
		t.Fatalf("expected hook_postPromote before reviewWave-2, got order %v", dsIDs)
	}
}
