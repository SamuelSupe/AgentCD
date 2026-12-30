package controller

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/contract"
	"agentcd/internal/executor"
	"agentcd/internal/policy"
	"agentcd/internal/store"
	"agentcd/internal/workflow"
)

func setupIssue1012Env(t *testing.T, initName, initialPin string, withInitialExecProbe bool) (*Engine, *managedPinCluster, v.Application, v.Target) {
	t.Helper()
	cluster := newManagedPinCluster(t)
	cluster.seedAdopted(initName, initialPin)
	if withInitialExecProbe {
		cluster.mu.Lock()
		dep := cluster.objects["deployments"]["first"]
		ct := dep["spec"].(M)["template"].(M)["spec"].(M)["containers"].([]any)[0].(M)
		ct["startupProbe"] = M{"exec": M{"command": []any{"/app/check", "initial"}}}
		ct["resources"] = M{"requests": M{"memory": "128Mi"}, "limits": M{"memory": "256Mi"}}
		cluster.reconcileLocked()
		cluster.mu.Unlock()
	}

	tgt := v.Target{Namespace: "shop", App: "orders"}
	db := memory()
	app := v.Application{
		Target:         tgt,
		Strategy:       "blueGreen",
		Container:      "app",
		Port:           8080,
		MinReady:       2,
		DrainSeconds:   1,
		Service:        "public",
		PreviewService: "preview",
		Slots: []v.Slot{
			{Deployment: "first", Track: "blue"},
			{Deployment: "second", Track: "green"},
		},
		Approval: v.ApprovalPolicy{Mode: "independent"},
		Patrol:   v.PatrolPolicy{Mode: "notify", IntervalSeconds: 60},
		Versions: []v.Artifact{
			{Version: "v1", Image: "shop:loader", Replicas: 2},
			{Version: "v2", Image: "shop:loader", Replicas: 2},
			{Version: "v3", Image: "shop:loader", Replicas: 2},
		},
		Risk: v.RiskPolicy{
			OnBreach: "rollback", DecisionTimeoutSeconds: 60, OnDecisionTimeout: "rollback",
			MaxStepPercent: 100, MaxReplicas: 4, MaxScaleDelta: 4, MaxChangedResources: 4,
		},
	}
	if initName != "" {
		app.Rebaseline = &v.RebaselinePolicy{
			Managed:       false,
			InitContainer: initName,
			VersionEnv:    "ARTIFACT",
			Pins:          map[string]string{"v1": "build-41", "v2": "build-42", "v3": "build-43"},
		}
	}
	fixtureRecord(t, db, store.Applications, applicationName(tgt), app, nil)

	pol := v.Policy{Rules: []v.Rule{
		{
			Subjects:    []string{"agent"},
			Namespaces:  []string{"shop"},
			Apps:        []string{"orders"},
			Actions:     []string{"read", "subscribe", "repair", "adopt", "rebaseline", "propose", "submit", "release", "deploy", "image", "service", "endpoints", "ready", "drain", "decision", "decide", "observe", "scale", "rollback", "rollbackCreated", "job", "operation", "control", "cancel"},
			Resources:   map[string][]string{"Deployment": {"first", "second"}, "Service": {"public", "preview"}},
			Images:      []string{"*"},
			MaxReplicas: 4,
			Jobs: []v.JobTemplate{
				{
					Name: "migrate-direct", Purpose: "migration",
					Image: "shop/ops@sha256:" + strings.Repeat("a", 64), ServiceAccount: "ops-sa",
					Interpreter: "/bin/sh", Script: "echo migrate", Direct: true, BoundTarget: &tgt,
					Effect: &v.JobEffect{Type: "cluster", Reversibility: "irreversible", Verification: "externalReceipt"},
				},
				{
					Name: "cluster-indirect", Purpose: "check",
					Image: "shop/ops@sha256:" + strings.Repeat("a", 64), ServiceAccount: "ops-sa",
					Interpreter: "/bin/sh", Script: "echo cluster-effect", Direct: false, RequireEvidence: true,
					Effect: &v.JobEffect{Type: "cluster", Reversibility: "compensatable", Verification: "externalReceipt"},
				},
				{
					Name: "readonly-check", Purpose: "check",
					Image: "shop/ops@sha256:" + strings.Repeat("a", 64), ServiceAccount: "ops-sa",
					Interpreter: "/bin/sh", Script: "echo check", Direct: false,
				},
			},
		},
		{
			Subjects:   []string{"agent"},
			Namespaces: []string{"shop"},
			Apps:       []string{"orders"},
			Actions:    []string{"reconcileTemplate", "propose"},
			Resources:  map[string][]string{"Deployment": {"first"}},
		},
		{
			Subjects:   []string{"reviewer"},
			Namespaces: []string{"shop"},
			Apps:       []string{"orders"},
			Actions:    []string{"read", "approve"},
		},
	}}
	fixtureRecord(t, db, store.Policies, "policy-issue10-12", pol, nil)

	execDriver := &executor.Kubernetes{Client: cluster.client, DB: db}
	e := New(db, policy.Engine{DB: db}, execDriver)
	e.Ready.Store(true)
	e.Clock = func() time.Time { return origin }
	return e, cluster, app, tgt
}

func updateAppSpec(t *testing.T, e *Engine, tgt v.Target, mutate func(*v.Application)) {
	t.Helper()
	ctx := t.Context()
	row, err := e.DB.Get(ctx, store.Applications, applicationName(tgt))
	if err != nil {
		t.Fatal(err)
	}
	app := decSpec[v.Application](row)
	mutate(&app)
	if err := e.DB.Delete(ctx, store.Applications, row); err != nil {
		t.Fatal(err)
	}
	fixtureRecord(t, e.DB, store.Applications, applicationName(tgt), app, nil)
}

func adoptWithApproval(t *testing.T, e *Engine, tgt v.Target, version string) {
	t.Helper()
	ctx := t.Context()
	prev, err := e.AdoptionPlan(ctx, "agent", tgt, version)
	if err != nil || !prev.Allowed {
		t.Fatalf("AdoptPlan failed: %+v err=%v", prev, err)
	}
	propCmd := v.Command{Kind: "propose", Input: v.Input{
		Target: &tgt, Mode: "adopt", ReleaseVersion: version,
		PreviewDigest: prev.PreviewDigest, Reason: "adopt baseline",
		EvidenceRefs: []string{"ticket/adopt-1"},
	}}
	prop := applyCommand(t, e, key(origin, "adopt-prop-"+version), propCmd)
	approveCmd := v.Command{Kind: "review", Input: v.Input{
		Target: &tgt, Mode: "approve", ApprovalDigest: prop.Run.Approval.Digest, Reason: "verified baseline",
	}}
	if _, err := e.Submit(ctx, "reviewer", key(origin, "adopt-vote-"+version), approveCmd); err != nil {
		t.Fatal(err)
	}
	applyCmd := v.Command{Kind: "adopt", Input: v.Input{
		Target: &tgt, Mode: "apply", ReleaseVersion: version,
		PreviewDigest: prev.PreviewDigest, ApprovalDigest: prop.Run.Approval.Digest, Reason: "adopt baseline",
	}}
	res := applyCommand(t, e, key(origin, "adopt-apply-"+version), applyCmd)
	if res.Run == nil || res.Run.Release == nil || res.Run.Release.Result != "Adopted" {
		t.Fatalf("adopt failed: %+v", res)
	}
}

func reconcileTemplateWithApproval(t *testing.T, e *Engine, tgt v.Target, version, tag string, evidence []string) v.Response {
	t.Helper()
	ctx := t.Context()
	prev, err := e.TemplateReconciliationPlan(ctx, "agent", tgt, version, evidence)
	if err != nil || !prev.Allowed {
		t.Fatalf("TemplateReconciliationPlan failed: %+v err=%v", prev, err)
	}
	// Verify contract schema accepts the preview reply.
	op, _ := contract.Lookup("app reconcile-template")
	rawPrev, _ := json.Marshal(prev)
	if err := op.ValidateReply(rawPrev, contract.Args{Input: v.Input{Target: &tgt, Mode: "preview", ReleaseVersion: version, EvidenceRefs: evidence}}, ""); err != nil {
		t.Fatalf("ValidateReply failed on reconcile preview: %v", err)
	}
	propCmd := v.Command{Kind: "propose", Input: v.Input{
		Target: &tgt, Mode: reconcileTemplate, ReleaseVersion: version,
		PreviewDigest: prev.PreviewDigest, Reason: "verified reviewed template",
		EvidenceRefs: evidence,
	}}
	prop := applyCommand(t, e, key(origin, "rec-prop-"+tag), propCmd)
	approveCmd := v.Command{Kind: "review", Input: v.Input{
		Target: &tgt, Mode: "approve", ApprovalDigest: prop.Run.Approval.Digest, Reason: "independently reviewed",
	}}
	if _, err := e.Submit(ctx, "reviewer", key(origin, "rec-vote-"+tag), approveCmd); err != nil {
		t.Fatal(err)
	}
	applyCmd := v.Command{Kind: reconcileTemplate, Input: v.Input{
		Target: &tgt, Mode: "apply", ReleaseVersion: version,
		PreviewDigest: prev.PreviewDigest, ApprovalDigest: prop.Run.Approval.Digest,
		Reason: "verified reviewed template", EvidenceRefs: evidence,
	}}
	return applyCommand(t, e, key(origin, "rec-apply-"+tag), applyCmd)
}

func issueCodes(diag M) []string {
	raw, _ := json.Marshal(diag["issues"])
	var items []struct {
		Code string `json:"code"`
	}
	_ = json.Unmarshal(raw, &items)
	out := make([]string, len(items))
	for i, it := range items {
		out[i] = it.Code
	}
	return out
}

func TestIssue10EndToEndAndLegacyCoreDigestBackfill(t *testing.T) {
	ctx := t.Context()
	e, cluster, _, tgt := setupIssue1012Env(t, "", "build-41", false)
	adoptWithApproval(t, e, tgt, "v1")

	// 1. Adoption recorded CoreDigest.
	row, st, err := e.target(ctx, tgt, false)
	if err != nil || st.Application == nil || st.Application.Stable == nil || st.Application.Stable.Adopted == nil ||
		len(st.Application.Stable.Adopted.CoreDigest) != 64 {
		t.Fatalf("expected CoreDigest recorded at adoption: %+v err=%v", st.Application, err)
	}
	origCore := st.Application.Stable.Adopted.CoreDigest

	// 2. Legacy v1.1.6 seamless backfill: clear CoreDigest on a healthy baseline, run Patrol -> backfilled!
	ad := *st.Application.Stable.Adopted
	ad.CoreDigest = ""
	st.Application.Stable.Adopted = &ad
	if _, err := e.DB.Update(ctx, store.Targets, row, st); err != nil {
		t.Fatal(err)
	}
	if err := e.Patrol(ctx, tgt); err != nil {
		t.Fatalf("healthy Patrol failed: %v", err)
	}
	_, stAfter, err := e.target(ctx, tgt, false)
	if err != nil || stAfter.Application.Stable.Adopted.CoreDigest != origCore {
		t.Fatalf("expected healthy Patrol to backfill CoreDigest %q, got %q (err=%v)", origCore, stAfter.Application.Stable.Adopted.CoreDigest, err)
	}

	// 3. Apply all three Issue #10 non-topological edits externally:
	//    minReadySeconds=15, EXAMPLE_FORMAT=v2, bounded emptyDir 256Mi at /work/scratch.
	cluster.mu.Lock()
	dep := cluster.objects["deployments"]["first"]
	dep["spec"].(M)["minReadySeconds"] = int64(15)
	podSpec := dep["spec"].(M)["template"].(M)["spec"].(M)
	podSpec["volumes"] = []any{M{"name": "scratch", "emptyDir": M{"sizeLimit": "256Mi"}}}
	ct := podSpec["containers"].([]any)[0].(M)
	ct["env"] = append(ct["env"].([]any), M{"name": "EXAMPLE_FORMAT", "value": "v2"})
	ct["volumeMounts"] = []any{M{"name": "scratch", "mountPath": "/work/scratch"}}
	cluster.reconcileLocked()
	_, reviewedDig, _, err := workflow.SplitDeploymentTemplate(dep["spec"].(M), "app", "")
	cluster.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}

	// 4. app_inspect(view=diagnosis) classifies drift as RECONCILABLE_TEMPLATE_DRIFT!
	diag, err := e.ApplicationView(ctx, "agent", tgt, "diagnosis")
	if err != nil {
		t.Fatal(err)
	}
	inspectOp, _ := contract.Lookup("app inspect")
	rawDiag, _ := json.Marshal(diag)
	if err := inspectOp.ValidateReply(rawDiag, contract.Args{Namespace: tgt.Namespace, App: tgt.App, View: "diagnosis"}, ""); err != nil {
		t.Fatalf("ValidateReply failed on diagnosis: %v", err)
	}
	codes := issueCodes(diag)
	if !slices.Contains(codes, "RECONCILABLE_TEMPLATE_DRIFT") || slices.Contains(codes, "UNSUPPORTED_BASELINE_DRIFT") {
		t.Fatalf("expected RECONCILABLE_TEMPLATE_DRIFT, got %v", codes)
	}

	// 5. Reconcile template with reviewedDigest + independent approval (works seamlessly even after legacy backfill!).
	updateAppSpec(t, e, tgt, func(app *v.Application) {
		app.TemplateReconciliation = &v.TemplatePolicy{ReviewedDigest: reviewedDig}
	})
	evidence := []string{"sha256:" + v.Hash("verified-issue10-rollout")}
	res := reconcileTemplateWithApproval(t, e, tgt, "v1", "issue10", evidence)
	if res.Run == nil || res.Run.Release == nil || res.Run.Release.Result != "TemplateReconciled" {
		t.Fatalf("reconcileTemplate failed: %+v", res)
	}
	if res.Run.Release.Candidate.Template == nil || res.Run.Release.Candidate.Template.ReviewedDigest != reviewedDig {
		t.Fatalf("expected ReviewedDigest stored on stable: %+v", res.Run.Release.Candidate.Template)
	}

	// 6. Legacy drifted adoption without CoreDigest (both TargetState and historical
	//    WorkflowRun lack CoreDigest, as in v1.1.6) MUST NOT backfill on Patrol and
	//    MUST fail closed!
	row2, st2, err := e.target(ctx, tgt, false)
	if err != nil {
		t.Fatal(err)
	}
	ad2 := *st2.Application.Stable.Adopted
	ad2.CoreDigest = ""
	st2.Application.Stable.Adopted = &ad2
	if st2.Run != nil && st2.Run.Release != nil && st2.Run.Release.Candidate.Adopted != nil {
		runAd := *st2.Run.Release.Candidate.Adopted
		runAd.CoreDigest = ""
		st2.Run.Release.Candidate.Adopted = &runAd
	}
	if _, err := e.DB.Update(ctx, store.Targets, row2, st2); err != nil {
		t.Fatal(err)
	}
	if runRow, gerr := e.DB.Get(ctx, store.Runs, st2.Application.Stable.RunID); gerr == nil {
		var runStatus v.Run
		if uerr := runRow.Decode(nil, &runStatus); uerr == nil && runStatus.Release != nil && runStatus.Release.Candidate.Adopted != nil {
			runAd := *runStatus.Release.Candidate.Adopted
			runAd.CoreDigest = ""
			runStatus.Release.Candidate.Adopted = &runAd
			if _, uerr := e.DB.Update(ctx, store.Runs, runRow, runStatus); uerr != nil {
				t.Fatal(uerr)
			}
		}
	}
	cluster.mu.Lock()
	cluster.objects["deployments"]["first"]["spec"].(M)["minReadySeconds"] = int64(30)
	cluster.reconcileLocked()
	_, reviewedDig2, _, _ := workflow.SplitDeploymentTemplate(cluster.objects["deployments"]["first"]["spec"].(M), "app", "")
	cluster.mu.Unlock()
	if err := e.Patrol(ctx, tgt); err != nil {
		t.Fatalf("Patrol on drifted app failed: %v", err)
	}
	_, stDrifted, _ := e.target(ctx, tgt, false)
	if stDrifted.Application.Stable.Adopted.CoreDigest != "" {
		t.Fatalf("Patrol MUST NOT backfill CoreDigest on already-drifted baseline, got %q", stDrifted.Application.Stable.Adopted.CoreDigest)
	}
	updateAppSpec(t, e, tgt, func(app *v.Application) {
		app.TemplateReconciliation = &v.TemplatePolicy{ReviewedDigest: reviewedDig2}
	})
	_, err = e.TemplateReconciliationPlan(ctx, "agent", tgt, "v1", evidence)
	checkError(t, err, "TEMPLATE_CONFLICT")
}

func TestIssue12WarningsIdempotencyTriageAndExecApprovalEnforcement(t *testing.T) {
	ctx := t.Context()
	e, cluster, _, tgt := setupIssue1012Env(t, "fetch", "build-41", true)

	// Before adoption: NO BASELINE_IMPACT_UNKNOWN warning on permissions view.
	permBefore, err := e.ApplicationView(ctx, "agent", tgt, "permissions")
	if err != nil {
		t.Fatal(err)
	}
	if permBefore["warnings"] != nil {
		t.Fatalf("expected no baseline warning before adoption, got %v", permBefore["warnings"])
	}

	// Adopt v1 (with shared pin fetch/ARTIFACT=build-41 + initial exec startupProbe + memory).
	adoptWithApproval(t, e, tgt, "v1")
	_, stAdopted, err := e.target(ctx, tgt, false)
	if err != nil {
		t.Fatal(err)
	}
	stableRunID := stAdopted.Application.Stable.RunID

	// 1. After adoption: app_inspect(view=permissions) emits BASELINE_IMPACT_UNKNOWN for direct:true & cluster Jobs,
	//    and omits warning on readonly-check (direct:false, effect.type=none).
	permAfter, err := e.ApplicationView(ctx, "agent", tgt, "permissions")
	if err != nil {
		t.Fatal(err)
	}
	inspectOp, _ := contract.Lookup("app inspect")
	rawPerm, _ := json.Marshal(permAfter)
	if err := inspectOp.ValidateReply(rawPerm, contract.Args{Namespace: tgt.Namespace, App: tgt.App, View: "permissions"}, ""); err != nil {
		t.Fatalf("ValidateReply failed on permissions view: %v", err)
	}
	var topWarns []v.BaselineWarning
	rawTopW, _ := json.Marshal(permAfter["warnings"])
	_ = json.Unmarshal(rawTopW, &topWarns)
	if len(topWarns) != 1 || topWarns[0].Code != "BASELINE_IMPACT_UNKNOWN" ||
		topWarns[0].StableVersion != "v1" || topWarns[0].StableRunID != stableRunID {
		t.Fatalf("expected BASELINE_IMPACT_UNKNOWN top-level warning, got %+v", topWarns)
	}
	foundDirect, foundCluster, foundReadOnly := false, false, false
	for _, rule := range permAfter["rules"].([]M) {
		for _, jm := range rule["jobTemplates"].([]M) {
			switch jm["name"] {
			case "migrate-direct":
				foundDirect = jm["warnings"] != nil
			case "cluster-indirect":
				foundCluster = jm["warnings"] != nil
			case "readonly-check":
				foundReadOnly = jm["warnings"] == nil
			}
		}
	}
	if !foundDirect || !foundCluster || !foundReadOnly {
		t.Fatalf("unexpected per-template warning presence: direct=%v cluster=%v readonlyNoWarn=%v", foundDirect, foundCluster, foundReadOnly)
	}

	// 2. Standalone operation_submit receipt attaches BASELINE_IMPACT_UNKNOWN and is idempotent on replay!
	jobCmd := v.Command{Kind: "operation", Input: v.Input{
		Target: &tgt,
		Action: &v.Action{Type: "job", Template: "migrate-direct"},
	}}
	reqID := key(origin, "issue12-job-1")
	receipt1, err := e.Submit(ctx, "agent", reqID, jobCmd)
	if err != nil {
		t.Fatalf("operation_submit failed: %v", err)
	}
	opSubmit, _ := contract.Lookup("operation submit")
	compact1 := e.CompactReceipt(receipt1)
	if len(compact1.Warnings) != 1 || compact1.Warnings[0].Code != "BASELINE_IMPACT_UNKNOWN" {
		t.Fatalf("CompactReceipt dropped warnings: %+v", compact1)
	}
	rawRec1, _ := json.Marshal(compact1)
	if err := opSubmit.ValidateReply(rawRec1, contract.Args{Input: jobCmd.Input}, reqID); err != nil {
		t.Fatalf("ValidateReply failed on operation_submit receipt: %v", err)
	}
	if receipt1.Replayed || len(receipt1.Warnings) != 1 || receipt1.Warnings[0].Code != "BASELINE_IMPACT_UNKNOWN" ||
		receipt1.Warnings[0].StableVersion != "v1" || receipt1.Warnings[0].StableRunID != stableRunID {
		t.Fatalf("unexpected receipt1 warnings: %+v", receipt1)
	}
	// Replay same requestId -> Replayed=true, identical RunID & warning!
	receipt2, err := e.Submit(ctx, "agent", reqID, jobCmd)
	if err != nil {
		t.Fatalf("replay failed: %v", err)
	}
	if !receipt2.Replayed || receipt2.RunID != receipt1.RunID || len(receipt2.Warnings) != 1 ||
		receipt2.Warnings[0] != receipt1.Warnings[0] {
		t.Fatalf("replay not idempotent: %+v vs %+v", receipt2, receipt1)
	}

	// Cancel the queued standalone Job so target becomes idle (simulating Job completion without advancing stable baseline).
	if _, err := e.Submit(ctx, "agent", key(origin, "cancel-job-1"), v.Command{
		Kind: "control",
		Input: v.Input{
			RunID: receipt1.RunID, BaseRevision: receipt1.Revision, Epoch: receipt1.Epoch,
			Control: "cancel", Reason: "job finished externally",
		},
	}); err != nil {
		t.Fatalf("cancel job failed: %v", err)
	}
	ticks(t, e, 2)

	// Non-impactful Job (readonly-check) emits NO BASELINE_IMPACT_UNKNOWN warning!
	roCmd := v.Command{Kind: "operation", Input: v.Input{
		Target: &tgt,
		Action: &v.Action{Type: "job", Template: "readonly-check"},
	}}
	roRec, err := e.Submit(ctx, "agent", key(origin, "ro-job-1"), roCmd)
	if err != nil || len(roRec.Warnings) != 0 {
		t.Fatalf("expected no warning for readonly-check, got %+v err=%v", roRec.Warnings, err)
	}
	if _, err := e.Submit(ctx, "agent", key(origin, "cancel-ro-1"), v.Command{
		Kind: "control",
		Input: v.Input{
			RunID: roRec.RunID, BaseRevision: roRec.Revision, Epoch: roRec.Epoch,
			Control: "cancel", Reason: "done",
		},
	}); err != nil {
		t.Fatal(err)
	}
	ticks(t, e, 2)

	// 3. Simulate migration Job editing exec startupProbe + memory requests/limits + shared pin build-41 -> build-42!
	cluster.mu.Lock()
	dep := cluster.objects["deployments"]["first"]
	podSpec := dep["spec"].(M)["template"].(M)["spec"].(M)
	ct := podSpec["containers"].([]any)[0].(M)
	ct["env"].([]any)[0].(M)["value"] = "build-42"
	ct["startupProbe"] = M{"exec": M{"command": []any{"/app/check", "migrated-v2"}}, "failureThreshold": int64(25)}
	ct["resources"] = M{"requests": M{"memory": "512Mi"}, "limits": M{"memory": "1Gi"}}
	podSpec["initContainers"].([]any)[0].(M)["env"].([]any)[0].(M)["value"] = "build-42"
	cluster.reconcileLocked()
	// Mark Pods started=true for exec startupProbe check.
	for _, pod := range cluster.objects["pods"] {
		pod["status"].(M)["containerStatuses"].([]any)[0].(M)["started"] = true
	}
	_, reviewedDig, hasExec, err := workflow.SplitDeploymentTemplate(dep["spec"].(M), "app", "ARTIFACT")
	cluster.mu.Unlock()
	if err != nil || !hasExec {
		t.Fatalf("SplitDeploymentTemplate failed: hasExec=%v err=%v", hasExec, err)
	}

	// 4. Diagnosis triages as RECONCILABLE_TEMPLATE_DRIFT!
	diagRec, err := e.ApplicationView(ctx, "agent", tgt, "diagnosis")
	if err != nil {
		t.Fatal(err)
	}
	if codes := issueCodes(diagRec); !slices.Contains(codes, "RECONCILABLE_TEMPLATE_DRIFT") || slices.Contains(codes, "UNSUPPORTED_BASELINE_DRIFT") {
		t.Fatalf("expected RECONCILABLE_TEMPLATE_DRIFT for Issue #12 migration, got %v", codes)
	}

	// 5. Reconcile with reviewedDigest + shared pin v2 + Job receipt digest evidence + independent approval!
	updateAppSpec(t, e, tgt, func(app *v.Application) {
		app.TemplateReconciliation = &v.TemplatePolicy{ReviewedDigest: reviewedDig}
	})
	jobReceiptDigest := "sha256:" + v.Digest(receipt1)
	recRes := reconcileTemplateWithApproval(t, e, tgt, "v2", "issue12", []string{jobReceiptDigest})
	if recRes.Run == nil || recRes.Run.Release == nil || recRes.Run.Release.Result != "TemplateReconciled" {
		t.Fatalf("Issue #12 reconcile failed: %+v", recRes)
	}
	candTmpl := recRes.Run.Release.Candidate.Template
	if candTmpl == nil || candTmpl.ReviewedDigest != reviewedDig || !candTmpl.HasExecStartupProbe {
		t.Fatalf("expected ReviewedDigest and HasExecStartupProbe=true, got %+v", candTmpl)
	}

	// 6. Enable managed pins for v3 release and verify HasExecStartupProbe STILL requires independent/dual approval!
	updateAppSpec(t, e, tgt, func(app *v.Application) {
		app.Rebaseline.Managed = true
		app.Approval = v.ApprovalPolicy{Mode: "autonomous"}
	})
	_, err = e.ReleasePlan(ctx, "agent", tgt, "v3")
	checkError(t, err, "APPROVAL_REQUIRED")
	permNoAppr, err := e.ApplicationView(ctx, "agent", tgt, "permissions")
	if err != nil || permNoAppr["canPlan"] != false {
		t.Fatalf("expected canPlan=false when HasExecStartupProbe without approval, got %v err=%v", permNoAppr["canPlan"], err)
	}

	// Re-enable independent approval -> release plan succeeds and Proposal binds ExecStartupProbeDigest == reviewedDig!
	updateAppSpec(t, e, tgt, func(app *v.Application) {
		app.Approval = v.ApprovalPolicy{Mode: "independent"}
	})
	planV3, err := e.ReleasePlan(ctx, "agent", tgt, "v3")
	if err != nil || !planV3.Allowed {
		t.Fatalf("ReleasePlan v3 with independent approval failed: %+v err=%v", planV3, err)
	}
	propV3 := applyCommand(t, e, key(origin, "v3-prop"), v.Command{Kind: "propose", Input: v.Input{
		Target: &tgt, Mode: "release", ReleaseVersion: "v3",
		PreviewDigest: planV3.PreviewDigest, Reason: "release v3 inheriting exec probe",
		EvidenceRefs: []string{"build/v3"},
	}})
	if propV3.Run.Approval.ExecStartupProbeDigest != reviewedDig {
		t.Fatalf("expected Proposal.ExecStartupProbeDigest=%q, got %q", reviewedDig, propV3.Run.Approval.ExecStartupProbeDigest)
	}

	// 7. Unsupported drift (unbounded emptyDir OR core field edit) -> UNSUPPORTED_BASELINE_DRIFT!
	for _, tc := range []struct {
		name   string
		mutate func(M)
	}{
		{
			name: "unbounded emptyDir",
			mutate: func(dep M) {
				ps := dep["spec"].(M)["template"].(M)["spec"].(M)
				ps["volumes"] = []any{M{"name": "bad-scratch", "emptyDir": M{}}}
				ps["containers"].([]any)[0].(M)["volumeMounts"] = []any{M{"name": "bad-scratch", "mountPath": "/work/bad"}}
			},
		},
		{
			name: "core field serviceAccountName",
			mutate: func(dep M) {
				dep["spec"].(M)["template"].(M)["spec"].(M)["serviceAccountName"] = "tampered-sa"
			},
		},
		{
			name: "deployment metadata label with minReadySeconds",
			mutate: func(dep M) {
				dep["spec"].(M)["minReadySeconds"] = int64(15)
				dep["metadata"].(M)["labels"] = M{"tampered": "yes"}
			},
		},
		{
			name: "deployment metadata annotation with minReadySeconds",
			mutate: func(dep M) {
				dep["spec"].(M)["minReadySeconds"] = int64(15)
				dep["metadata"].(M)["annotations"] = M{"example.com/inject": "true"}
			},
		},
		{
			name: "deployment metadata finalizer with minReadySeconds",
			mutate: func(dep M) {
				dep["spec"].(M)["minReadySeconds"] = int64(15)
				dep["metadata"].(M)["finalizers"] = []any{"example.com/hold"}
			},
		},
		{
			name: "deployment metadata non-controller ownerRef with minReadySeconds",
			mutate: func(dep M) {
				dep["spec"].(M)["minReadySeconds"] = int64(15)
				dep["metadata"].(M)["ownerReferences"] = []any{M{"apiVersion": "v1", "kind": "ConfigMap", "name": "cm", "uid": "u1", "controller": false}}
			},
		},
	} {
		t.Run("unsupported_"+tc.name, func(t *testing.T) {
			cluster.mu.Lock()
			saved := deepCopyMapM(cluster.objects["deployments"]["first"])
			tc.mutate(cluster.objects["deployments"]["first"])
			cluster.reconcileLocked()
			cluster.mu.Unlock()
			defer func() {
				cluster.mu.Lock()
				cluster.objects["deployments"]["first"] = saved
				cluster.reconcileLocked()
				cluster.mu.Unlock()
			}()

			diagBad, err := e.ApplicationView(ctx, "agent", tgt, "diagnosis")
			if err != nil {
				t.Fatal(err)
			}
			codes := issueCodes(diagBad)
			if !slices.Contains(codes, "UNSUPPORTED_BASELINE_DRIFT") || slices.Contains(codes, "RECONCILABLE_TEMPLATE_DRIFT") {
				t.Fatalf("expected UNSUPPORTED_BASELINE_DRIFT for %s, got %v", tc.name, codes)
			}
		})
	}
}

func deepCopyMapM(in M) M {
	b, _ := json.Marshal(in)
	var out M
	_ = json.Unmarshal(b, &out)
	return out
}

func TestLayer1InPlaceReviewedDigestUpdatesAndLegacyExecUpgrade(t *testing.T) {
	ctx := t.Context()
	e, cluster, _, tgt := setupIssue1012Env(t, "", "build-41", false)
	adoptWithApproval(t, e, tgt, "v1")

	// Seed an immutable telemetry Secret so we prove telemetry survives BOTH transitions!
	cluster.mu.Lock()
	if cluster.objects["secrets"] == nil {
		cluster.objects["secrets"] = map[string]M{}
	}
	cluster.objects["secrets"]["otel-sec"] = M{
		"apiVersion": "v1", "kind": "Secret",
		"metadata":  M{"name": "otel-sec", "namespace": "shop", "uid": "sec-otel-1", "resourceVersion": "1"},
		"immutable": true,
		"data":      M{"otel.yaml": "c2VjcmV0"},
	}
	dep := cluster.objects["deployments"]["first"]
	ps := dep["spec"].(M)["template"].(M)["spec"].(M)
	ps["volumes"] = []any{M{"name": "telemetry", "secret": M{"secretName": "otel-sec", "defaultMode": int64(0644)}}}
	ct := ps["containers"].([]any)[0].(M)
	ct["startupProbe"] = M{"exec": M{"command": []any{"/app/check", "legacy-v1"}}}
	ct["volumeMounts"] = []any{M{"name": "telemetry", "mountPath": "/etc/otel", "readOnly": true}}
	cluster.reconcileLocked()
	for _, pod := range cluster.objects["pods"] {
		pod["status"].(M)["containerStatuses"].([]any)[0].(M)["started"] = true
	}
	execDig, err := workflow.ExecProbeDigest(ct["startupProbe"].(M))
	cluster.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}

	// Grant Secret: [otel-sec] on reconcileTemplate rule.
	polRow, err := e.DB.Get(ctx, store.Policies, "policy-issue10-12")
	if err != nil {
		t.Fatal(err)
	}
	pol := decSpec[v.Policy](polRow)
	pol.Rules[0].Resources["Secret"] = []string{"otel-sec"}
	pol.Rules[1].Resources["Secret"] = []string{"otel-sec"}
	if err := e.DB.Delete(ctx, store.Policies, polRow); err != nil {
		t.Fatal(err)
	}
	fixtureRecord(t, e.DB, store.Policies, "policy-issue10-12", pol, nil)

	// Step A: Reconcile legacy ExecStartupProbe + Telemetry (v1.1.5 style).
	telMount := &v.TelemetryMount{VolumeName: "telemetry", SecretName: "otel-sec", MountPath: "/etc/otel"}
	updateAppSpec(t, e, tgt, func(app *v.Application) {
		app.TemplateReconciliation = &v.TemplatePolicy{
			ExecStartupProbe: &v.ExecStartupProbe{Digest: execDig},
			Telemetry:        telMount,
		}
	})
	resLegacy := reconcileTemplateWithApproval(t, e, tgt, "v1", "legacy-exec", []string{"sha256:" + v.Hash("legacy-exec")})
	if resLegacy.Run.Release.Candidate.Template == nil || resLegacy.Run.Release.Candidate.Template.Policy.ExecStartupProbe == nil ||
		resLegacy.Run.Release.Candidate.Template.SecretUID != "sec-otel-1" {
		t.Fatalf("legacy exec+telemetry reconcile unexpected: %+v", resLegacy.Run.Release.Candidate.Template)
	}

	// Step B: Upgrade legacy ExecStartupProbe -> ReviewedDigest v1 (changing exec probe command + memory limits, preserving Telemetry!).
	cluster.mu.Lock()
	dep = cluster.objects["deployments"]["first"]
	ct = dep["spec"].(M)["template"].(M)["spec"].(M)["containers"].([]any)[0].(M)
	ct["startupProbe"] = M{"exec": M{"command": []any{"/app/check", "upgraded-v2"}}, "failureThreshold": int64(10)}
	ct["resources"] = M{"requests": M{"memory": "256Mi"}, "limits": M{"memory": "512Mi"}}
	cluster.reconcileLocked()
	for _, pod := range cluster.objects["pods"] {
		pod["status"].(M)["containerStatuses"].([]any)[0].(M)["started"] = true
	}
	_, revV1, hasExecV1, err := workflow.SplitDeploymentTemplate(dep["spec"].(M), "app", "")
	cluster.mu.Unlock()
	if err != nil || !hasExecV1 {
		t.Fatalf("SplitDeploymentTemplate v1 failed: hasExec=%v err=%v", hasExecV1, err)
	}
	updateAppSpec(t, e, tgt, func(app *v.Application) {
		app.TemplateReconciliation = &v.TemplatePolicy{ReviewedDigest: revV1, Telemetry: telMount}
	})
	resUp := reconcileTemplateWithApproval(t, e, tgt, "v1", "upgrade-to-reviewed", []string{"sha256:" + v.Hash("upgrade-to-reviewed")})
	tmpl1 := resUp.Run.Release.Candidate.Template
	if tmpl1 == nil || tmpl1.ReviewedDigest != revV1 || !tmpl1.HasExecStartupProbe ||
		tmpl1.Policy.ExecStartupProbe != nil || tmpl1.Policy.StartupProbe != nil || tmpl1.ProbeDigest != "" ||
		tmpl1.Policy.Telemetry == nil || tmpl1.SecretUID != "sec-otel-1" {
		t.Fatalf("legacy ExecStartupProbe -> ReviewedDigest failed: %+v", tmpl1)
	}

	// Step C: Update ReviewedDigest v1 -> ReviewedDigest v2 (probe command + memory + minReadySeconds + env + scratch emptyDir, preserving Telemetry!).
	cluster.mu.Lock()
	dep = cluster.objects["deployments"]["first"]
	dep["spec"].(M)["minReadySeconds"] = int64(15)
	ps = dep["spec"].(M)["template"].(M)["spec"].(M)
	ps["volumes"] = append(ps["volumes"].([]any), M{"name": "scratch", "emptyDir": M{"sizeLimit": "256Mi"}})
	ct = ps["containers"].([]any)[0].(M)
	ct["startupProbe"] = M{"exec": M{"command": []any{"/app/check", "updated-v3"}}, "periodSeconds": int64(5)}
	ct["resources"] = M{"requests": M{"memory": "512Mi"}, "limits": M{"memory": "1Gi"}}
	ct["env"] = append(ct["env"].([]any), M{"name": "EXAMPLE_FORMAT", "value": "v2"})
	ct["volumeMounts"] = append(ct["volumeMounts"].([]any), M{"name": "scratch", "mountPath": "/work/scratch"})
	cluster.reconcileLocked()
	for _, pod := range cluster.objects["pods"] {
		pod["status"].(M)["containerStatuses"].([]any)[0].(M)["started"] = true
	}
	_, revV2, hasExecV2, err := workflow.SplitDeploymentTemplate(dep["spec"].(M), "app", "")
	cluster.mu.Unlock()
	if err != nil || !hasExecV2 || revV2 == revV1 {
		t.Fatalf("SplitDeploymentTemplate v2 failed: rev=%q hasExec=%v err=%v", revV2, hasExecV2, err)
	}
	updateAppSpec(t, e, tgt, func(app *v.Application) {
		app.TemplateReconciliation = &v.TemplatePolicy{ReviewedDigest: revV2} // omit Telemetry; must carry forward!
	})
	resV2 := reconcileTemplateWithApproval(t, e, tgt, "v1", "reviewed-v2", []string{"sha256:" + v.Hash("reviewed-v2")})
	tmpl2 := resV2.Run.Release.Candidate.Template
	if tmpl2 == nil || tmpl2.ReviewedDigest != revV2 || !tmpl2.HasExecStartupProbe ||
		tmpl2.Policy.Telemetry == nil || tmpl2.SecretUID != "sec-otel-1" {
		t.Fatalf("ReviewedDigest v1 -> v2 failed: %+v", tmpl2)
	}

	// Verify HasExecStartupProbe still enforces independent/dual approval on next release!
	updateAppSpec(t, e, tgt, func(app *v.Application) {
		app.Approval = v.ApprovalPolicy{Mode: "autonomous"}
		app.Versions[1].Image = "shop:v2"
	})
	_, err = e.ReleasePlan(ctx, "agent", tgt, "v2")
	checkError(t, err, "APPROVAL_REQUIRED")
}

func TestLayer2StructuredReleasePlanDriftAndNoMisleadingAppRepair(t *testing.T) {
	ctx := t.Context()
	e, cluster, _, tgt := setupIssue1012Env(t, "", "build-41", false)
	updateAppSpec(t, e, tgt, func(app *v.Application) {
		app.Versions[1].Image = "shop:v2"
		app.Patrol = v.PatrolPolicy{Mode: "approval", IntervalSeconds: 60}
	})
	adoptWithApproval(t, e, tgt, "v1")

	// Introduce healthy non-topological drift (minReadySeconds=15 + EXAMPLE_FORMAT=v2) WITHOUT pre-declaring reviewedDigest.
	cluster.mu.Lock()
	dep := cluster.objects["deployments"]["first"]
	dep["spec"].(M)["minReadySeconds"] = int64(15)
	ct := dep["spec"].(M)["template"].(M)["spec"].(M)["containers"].([]any)[0].(M)
	ct["env"] = append(ct["env"].([]any), M{"name": "EXAMPLE_FORMAT", "value": "v2"})
	cluster.reconcileLocked()
	_, liveRev, _, err := workflow.SplitDeploymentTemplate(dep["spec"].(M), "app", "")
	cluster.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}

	// 1. release_plan returns HTTP 200 Preview (allowed: false) with RECONCILABLE_TEMPLATE_DRIFT (severity "error")!
	plan, err := e.ReleasePlan(ctx, "agent", tgt, "v2")
	if err != nil {
		t.Fatalf("expected structured Preview (no 409 error) for NonTopoDrift, got %v", err)
	}
	if plan.Allowed || plan.PreviewDigest != "" || plan.Release == nil || plan.Release.BaselineTemplateTransition == nil ||
		plan.Release.BaselineTemplateTransition.ProposedDigest != liveRev {
		t.Fatalf("unexpected Layer-2 preview: %+v", plan)
	}
	if !slices.ContainsFunc(plan.Findings, func(f v.Finding) bool {
		return f.Code == "RECONCILABLE_TEMPLATE_DRIFT" && f.Severity == "error" && strings.Contains(f.Message, liveRev)
	}) {
		t.Fatalf("missing RECONCILABLE_TEMPLATE_DRIFT error finding: %+v", plan.Findings)
	}
	planOp, _ := contract.Lookup("release plan")
	rawPlan, _ := json.Marshal(plan)
	if err := planOp.ValidateReply(rawPlan, contract.Args{Namespace: tgt.Namespace, App: tgt.App, Input: v.Input{ReleaseVersion: "v2"}}, ""); err != nil {
		t.Fatalf("ValidateReply failed on Layer-2 preview: %v", err)
	}

	// 2. Patrol records drift -> diagnosis and agent_inbox(actionable) MUST NOT recommend app_repair!
	if err := e.Patrol(ctx, tgt); err != nil {
		t.Fatal(err)
	}
	diag, err := e.ApplicationView(ctx, "agent", tgt, "diagnosis")
	if err != nil {
		t.Fatal(err)
	}
	inspectOp, _ := contract.Lookup("app inspect")
	rawDiag, _ := json.Marshal(diag)
	if err := inspectOp.ValidateReply(rawDiag, contract.Args{Namespace: tgt.Namespace, App: tgt.App, View: "diagnosis"}, ""); err != nil {
		t.Fatalf("ValidateReply failed on diagnosis: %v", err)
	}
	acts := diag["actions"].([]invocation)
	if slices.ContainsFunc(acts, func(inv invocation) bool { return inv.Tool == "app_repair" }) {
		t.Fatalf("diagnosis MUST NOT recommend app_repair for adopted drift: %+v", acts)
	}
	recIdx := slices.IndexFunc(acts, func(inv invocation) bool { return inv.Tool == "app_reconcile_template" })
	if recIdx < 0 || acts[recIdx].RequiresRole != "onboarding" || acts[recIdx].Available == nil {
		t.Fatalf("expected app_reconcile_template with onboarding role & available flag, got %+v", acts)
	}

	// Even if agent holds repair permission, actionable inbox MUST NOT recommend app_repair for adopted drift!
	// When TemplateReconciliation is nil, actionable MUST NOT emit app_reconcile_template; it falls back to app_rebaseline.
	actPage, err := e.Actionable(ctx, "agent", &tgt, "", 10, 0)
	if err != nil {
		t.Fatal(err)
	}
	rawInbox, _ := json.Marshal(actPage)
	if strings.Contains(string(rawInbox), `"app_repair"`) {
		t.Fatalf("actionable inbox MUST NOT recommend app_repair for adopted drift: %s", rawInbox)
	}
	if strings.Contains(string(rawInbox), `"app_reconcile_template"`) {
		t.Fatalf("actionable inbox MUST NOT emit app_reconcile_template when spec.templateReconciliation is nil: %s", rawInbox)
	}
	if !strings.Contains(string(rawInbox), `"app_rebaseline"`) {
		t.Fatalf("expected app_rebaseline fallback in actionable inbox when templateReconciliation is nil: %s", rawInbox)
	}

	// With TemplateReconciliation declared but autonomous approval (Approval.Required() == 0),
	// actionable MUST STILL NOT emit app_reconcile_template.
	updateAppSpec(t, e, tgt, func(app *v.Application) {
		app.Approval = v.ApprovalPolicy{Mode: "autonomous"}
		app.TemplateReconciliation = &v.TemplatePolicy{ReviewedDigest: liveRev}
	})
	actNoAppr, err := e.Actionable(ctx, "agent", &tgt, "", 10, 0)
	if err != nil {
		t.Fatal(err)
	}
	rawNoAppr, _ := json.Marshal(actNoAppr)
	if strings.Contains(string(rawNoAppr), `"app_reconcile_template"`) || strings.Contains(string(rawNoAppr), `"app_repair"`) {
		t.Fatalf("actionable inbox MUST NOT emit app_reconcile_template/app_repair when approval is autonomous: %s", rawNoAppr)
	}

	// With TemplateReconciliation + independent approval, verify templateAction() Deployment/Secret scope check:
	// ungranted Deployment name on reconcileTemplate rule must NOT emit app_reconcile_template.
	updateAppSpec(t, e, tgt, func(app *v.Application) {
		app.Approval = v.ApprovalPolicy{Mode: "independent"}
		app.TemplateReconciliation = &v.TemplatePolicy{ReviewedDigest: liveRev}
	})
	polRow, err := e.DB.Get(ctx, store.Policies, "policy-issue10-12")
	if err != nil {
		t.Fatal(err)
	}
	origPol := decSpec[v.Policy](polRow)
	scopedPol := origPol
	scopedPol.Rules = append([]v.Rule(nil), origPol.Rules...)
	scopedPol.Rules[1].Resources = map[string][]string{"Deployment": {"other-dep"}}
	if err := e.DB.Delete(ctx, store.Policies, polRow); err != nil {
		t.Fatal(err)
	}
	fixtureRecord(t, e.DB, store.Policies, "policy-issue10-12", scopedPol, nil)
	actWrongDep, err := e.Actionable(ctx, "agent", &tgt, "", 10, 0)
	if err != nil {
		t.Fatal(err)
	}
	rawWrongDep, _ := json.Marshal(actWrongDep)
	if strings.Contains(string(rawWrongDep), `"app_reconcile_template"`) || strings.Contains(string(rawWrongDep), `"app_repair"`) {
		t.Fatalf("actionable inbox MUST check Deployment scope in templateAction(): %s", rawWrongDep)
	}

	// Restore Deployment grant -> actionable inbox now emits app_reconcile_template (available: true, onboarding).
	polRow2, err := e.DB.Get(ctx, store.Policies, "policy-issue10-12")
	if err != nil {
		t.Fatal(err)
	}
	if err := e.DB.Delete(ctx, store.Policies, polRow2); err != nil {
		t.Fatal(err)
	}
	fixtureRecord(t, e.DB, store.Policies, "policy-issue10-12", origPol, nil)
	actGranted, err := e.Actionable(ctx, "agent", &tgt, "", 10, 0)
	if err != nil {
		t.Fatal(err)
	}
	actItems, _ := actGranted["items"].([]M)
	var grantedWork []v.PendingWork
	if len(actItems) > 0 {
		grantedWork, _ = actItems[0]["pending"].([]v.PendingWork)
	}
	if len(grantedWork) == 0 || grantedWork[0].Tool != "app_reconcile_template" ||
		grantedWork[0].Available == nil || !*grantedWork[0].Available ||
		grantedWork[0].RequiresRole != "onboarding" {
		t.Fatalf("expected available app_reconcile_template in actionable inbox when policy & grant match, got %+v", actGranted)
	}
	updateAppSpec(t, e, tgt, func(app *v.Application) {
		app.TemplateReconciliation = nil
	})

	// 3. CoreDrift (e.g. serviceAccountName changed) MUST remain hard-blocked with 409 RESOURCE_DRIFT!
	cluster.mu.Lock()
	cluster.objects["deployments"]["first"]["spec"].(M)["template"].(M)["spec"].(M)["serviceAccountName"] = "evil-sa"
	cluster.reconcileLocked()
	cluster.mu.Unlock()
	_, err = e.ReleasePlan(ctx, "agent", tgt, "v2")
	checkError(t, err, "RESOURCE_DRIFT")
	if !strings.Contains(err.Error(), "UNSUPPORTED_BASELINE_DRIFT") {
		t.Fatalf("expected UNSUPPORTED_BASELINE_DRIFT detail in CoreDrift error, got %v", err)
	}
	diagCore, err := e.ApplicationView(ctx, "agent", tgt, "diagnosis")
	if err != nil {
		t.Fatal(err)
	}
	coreActs := diagCore["actions"].([]invocation)
	if slices.ContainsFunc(coreActs, func(inv invocation) bool { return inv.Tool == "app_repair" }) {
		t.Fatalf("diagnosis MUST NOT recommend app_repair for CoreDrift: %+v", coreActs)
	}
	if !slices.ContainsFunc(coreActs, func(inv invocation) bool { return inv.Tool == "app_rebaseline" && inv.RequiresRole == "onboarding" }) {
		t.Fatalf("expected app_rebaseline onboarding action on CoreDrift, got %+v", coreActs)
	}
}

func TestLayer3SingleApprovalReleaseConvergenceAndRollback(t *testing.T) {
	ctx := t.Context()
	e, cluster, _, tgt := setupIssue1012Env(t, "", "build-41", false)
	updateAppSpec(t, e, tgt, func(app *v.Application) {
		app.Versions[1].Image = "shop:v2"
		app.Versions[2].Image = "shop:v3"
	})
	adoptWithApproval(t, e, tgt, "v1")

	_, stOrig, err := e.target(ctx, tgt, false)
	if err != nil {
		t.Fatal(err)
	}
	origStableDigest := v.Digest(stOrig.Application.Stable)

	// Introduce healthy non-topological edits (minReadySeconds=15, memory limits, exec startupProbe)
	// and pre-declare spec.templateReconciliation.reviewedDigest matching live!
	cluster.mu.Lock()
	dep := cluster.objects["deployments"]["first"]
	dep["spec"].(M)["minReadySeconds"] = int64(15)
	ct := dep["spec"].(M)["template"].(M)["spec"].(M)["containers"].([]any)[0].(M)
	ct["resources"] = M{"requests": M{"memory": "256Mi"}, "limits": M{"memory": "512Mi"}}
	ct["startupProbe"] = M{"exec": M{"command": []any{"/app/check", "layer3-exec"}}}
	cluster.reconcileLocked()
	for _, pod := range cluster.objects["pods"] {
		pod["status"].(M)["containerStatuses"].([]any)[0].(M)["started"] = true
	}
	_, liveRev, hasExec, err := workflow.SplitDeploymentTemplate(dep["spec"].(M), "app", "")
	cluster.mu.Unlock()
	if err != nil || !hasExec {
		t.Fatalf("SplitDeploymentTemplate failed: hasExec=%v err=%v", hasExec, err)
	}

	// 1. With autonomous approval (Approval.Required() == 0), Layer 3 MUST refuse convergence (APPROVAL_REQUIRED)!
	updateAppSpec(t, e, tgt, func(app *v.Application) {
		app.Approval = v.ApprovalPolicy{Mode: "autonomous"}
		app.TemplateReconciliation = &v.TemplatePolicy{ReviewedDigest: liveRev}
	})
	planNoAppr, err := e.ReleasePlan(ctx, "agent", tgt, "v2")
	if err != nil || planNoAppr.Allowed || planNoAppr.PreviewDigest != "" ||
		!slices.ContainsFunc(planNoAppr.Findings, func(f v.Finding) bool { return f.Code == "APPROVAL_REQUIRED" && f.Severity == "block" }) {
		t.Fatalf("expected APPROVAL_REQUIRED block when autonomous, got %+v err=%v", planNoAppr, err)
	}
	// Verify Stable was NOT modified!
	_, stCheck, _ := e.target(ctx, tgt, false)
	if v.Digest(stCheck.Application.Stable) != origStableDigest {
		t.Fatal("failed Layer-3 preview mutated Stable")
	}

	// 2. With independent approval, even a release Agent WITHOUT reconcileTemplate permission
	//    can plan, propose, get independent approval, and submit in ONE approval!
	polRow, err := e.DB.Get(ctx, store.Policies, "policy-issue10-12")
	if err != nil {
		t.Fatal(err)
	}
	pol := decSpec[v.Policy](polRow)
	pol.Rules = []v.Rule{pol.Rules[0], pol.Rules[2]} // drop rule[1] (reconcileTemplate) from agent!
	if err := e.DB.Delete(ctx, store.Policies, polRow); err != nil {
		t.Fatal(err)
	}
	fixtureRecord(t, e.DB, store.Policies, "policy-issue10-12", pol, nil)

	updateAppSpec(t, e, tgt, func(app *v.Application) {
		app.Approval = v.ApprovalPolicy{Mode: "independent"}
		app.TemplateReconciliation = &v.TemplatePolicy{ReviewedDigest: liveRev}
	})

	plan, err := e.ReleasePlan(ctx, "agent", tgt, "v2")
	if err != nil || !plan.Allowed || plan.PreviewDigest == "" {
		t.Fatalf("Layer-3 ReleasePlan failed: %+v err=%v", plan, err)
	}
	if plan.Release == nil || plan.Release.BaselineTemplateTransition == nil ||
		plan.Release.BaselineTemplateTransition.ProposedDigest != liveRev ||
		plan.Release.Candidate.Template == nil || plan.Release.Candidate.Template.ReviewedDigest != liveRev ||
		!plan.Release.Candidate.Template.HasExecStartupProbe {
		t.Fatalf("Layer-3 ReleaseRecord missing transition or template inheritance: %+v", plan.Release)
	}
	if !slices.ContainsFunc(plan.Findings, func(f v.Finding) bool { return f.Code == "BASELINE_TEMPLATE_CONVERGENCE" && f.Severity == "info" }) {
		t.Fatalf("missing BASELINE_TEMPLATE_CONVERGENCE finding: %+v", plan.Findings)
	}
	planOp, _ := contract.Lookup("release plan")
	rawPlan, _ := json.Marshal(plan)
	if err := planOp.ValidateReply(rawPlan, contract.Args{Namespace: tgt.Namespace, App: tgt.App, Input: v.Input{ReleaseVersion: "v2"}}, ""); err != nil {
		t.Fatalf("ValidateReply failed on Layer-3 plan: %v", err)
	}

	// 3. Create Proposal -> binds BaselineTemplateTransition & ExecStartupProbeDigest; reject first -> Stable untouched!
	propRej := applyCommand(t, e, key(origin, "l3-prop-rej"), v.Command{Kind: "propose", Input: v.Input{
		Target: &tgt, Mode: "release", ReleaseVersion: "v2",
		PreviewDigest: plan.PreviewDigest, Reason: "converge template and release v2",
		EvidenceRefs: []string{"build/v2"},
	}})
	if propRej.Run.Approval.BaselineTemplateTransition == nil ||
		propRej.Run.Approval.BaselineTemplateTransition.ProposedDigest != liveRev ||
		propRej.Run.Approval.ExecStartupProbeDigest != liveRev {
		t.Fatalf("Proposal did not bind BaselineTemplateTransition and ExecStartupProbeDigest: %+v", propRej.Run.Approval)
	}
	if _, err := e.Submit(ctx, "reviewer", key(origin, "l3-rej"), v.Command{Kind: "review", Input: v.Input{
		Target: &tgt, Mode: "reject", ApprovalDigest: propRej.Run.Approval.Digest, Reason: "wait",
	}}); err != nil {
		t.Fatal(err)
	}
	_, stAfterRej, _ := e.target(ctx, tgt, false)
	if v.Digest(stAfterRej.Application.Stable) != origStableDigest {
		t.Fatal("rejected Layer-3 proposal mutated Stable")
	}

	// 4. Propose again & approve; if live Pod/Deployment changes before submit -> PREVIEW_STALE and Stable untouched!
	propOK := applyCommand(t, e, key(origin, "l3-prop-ok"), v.Command{Kind: "propose", Input: v.Input{
		Target: &tgt, Mode: "release", ReleaseVersion: "v2",
		PreviewDigest: plan.PreviewDigest, Reason: "converge template and release v2",
		EvidenceRefs: []string{"build/v2"},
	}})
	if _, err := e.Submit(ctx, "reviewer", key(origin, "l3-approve"), v.Command{Kind: "review", Input: v.Input{
		Target: &tgt, Mode: "approve", ApprovalDigest: propOK.Run.Approval.Digest, Reason: "approved",
	}}); err != nil {
		t.Fatal(err)
	}

	// Mutate live Deployment minReadySeconds transiently -> release_submit MUST fail PREVIEW_STALE without touching Stable!
	cluster.mu.Lock()
	cluster.objects["deployments"]["first"]["spec"].(M)["minReadySeconds"] = int64(20)
	cluster.reconcileLocked()
	for _, pod := range cluster.objects["pods"] {
		pod["status"].(M)["containerStatuses"].([]any)[0].(M)["started"] = true
	}
	cluster.mu.Unlock()
	_, err = e.Submit(ctx, "agent", key(origin, "l3-stale-sub"), v.Command{Kind: "release", Input: v.Input{
		Target: &tgt, ReleaseVersion: "v2", PreviewDigest: plan.PreviewDigest, ApprovalDigest: propOK.Run.Approval.Digest,
	}})
	checkError(t, err, "PREVIEW_STALE")
	_, stAfterStale, _ := e.target(ctx, tgt, false)
	if v.Digest(stAfterStale.Application.Stable) != origStableDigest {
		t.Fatal("stale Layer-3 release_submit mutated Stable")
	}

	// Restore exact live state and re-plan/approve cleanly (since resourceVersion bumped during restore), then submit & promote!
	cluster.mu.Lock()
	cluster.objects["deployments"]["first"]["spec"].(M)["minReadySeconds"] = int64(15)
	cluster.reconcileLocked()
	for _, pod := range cluster.objects["pods"] {
		pod["status"].(M)["containerStatuses"].([]any)[0].(M)["started"] = true
	}
	cluster.mu.Unlock()
	// Withdraw old proposal first.
	if _, err := e.Submit(ctx, "agent", key(origin, "l3-withdraw"), v.Command{Kind: "review", Input: v.Input{
		Target: &tgt, Mode: "withdraw", ApprovalDigest: propOK.Run.Approval.Digest, Reason: "refresh preview",
	}}); err != nil {
		t.Fatal(err)
	}
	plan2, err := e.ReleasePlan(ctx, "agent", tgt, "v2")
	if err != nil || !plan2.Allowed {
		t.Fatalf("refreshed Layer-3 plan failed: %+v err=%v", plan2, err)
	}
	prop2 := applyCommand(t, e, key(origin, "l3-prop-2"), v.Command{Kind: "propose", Input: v.Input{
		Target: &tgt, Mode: "release", ReleaseVersion: "v2",
		PreviewDigest: plan2.PreviewDigest, Reason: "converge template and release v2",
		EvidenceRefs: []string{"build/v2"},
	}})
	if _, err := e.Submit(ctx, "reviewer", key(origin, "l3-approve-2"), v.Command{Kind: "review", Input: v.Input{
		Target: &tgt, Mode: "approve", ApprovalDigest: prop2.Run.Approval.Digest, Reason: "approved",
	}}); err != nil {
		t.Fatal(err)
	}
	// Ensure candidate Pods created during deploy also get started=true for exec startupProbe verification.
	cluster.mu.Lock()
	cluster.mutatePod = func(_ string, _ int, pod M) {
		pod["status"].(M)["containerStatuses"].([]any)[0].(M)["started"] = true
	}
	cluster.mu.Unlock()

	sub := applyCommand(t, e, key(origin, "l3-submit"), v.Command{Kind: "release", Input: v.Input{
		Target: &tgt, ReleaseVersion: "v2", PreviewDigest: plan2.PreviewDigest, ApprovalDigest: prop2.Run.Approval.Digest,
	}})
	// Verify Stable was atomically converged on release_submit!
	_, stSub, _ := e.target(ctx, tgt, false)
	if stSub.Application.Stable.Template == nil || stSub.Application.Stable.Template.ReviewedDigest != liveRev ||
		!stSub.Application.Stable.Template.HasExecStartupProbe {
		t.Fatalf("Stable was not atomically converged on release_submit: %+v", stSub.Application.Stable)
	}

	// Drive release to WaitingDecision (review100), approve gate, promote v2!
	ticks(t, e, 24)
	run, err := e.Run(ctx, "agent", sub.RunID)
	if err != nil || run.RunState != v.WaitingDecision {
		t.Fatalf("expected WaitingDecision at review100, got state=%s run=%+v err=%v", run.RunState, run.Run, err)
	}
	// Gate review required under independent approval: reviewer votes, then agent continues.
	gr := e.gateReviews(run.Run)
	if len(gr) != 1 {
		t.Fatalf("expected 1 gate review, got %+v", gr)
	}
	if _, err := e.Submit(ctx, "reviewer", key(origin, "l3-gate-vote"), v.Command{Kind: "vote", Input: v.Input{
		RunID: run.RunID, BaseRevision: run.Revision, Epoch: run.Epoch,
		StepID: gr[0].StepID, Iteration: gr[0].Iteration, ApprovalDigest: gr[0].Digest,
		Mode: "approve", Reason: "candidate healthy", EvidenceRefs: []string{"obs/v2"},
	}}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.Submit(ctx, "agent", key(origin, "l3-continue"), v.Command{Kind: "decide", Input: v.Input{
		RunID: run.RunID, BaseRevision: run.Revision, Epoch: run.Epoch,
		StepID: "review100", Iteration: 1, Decision: "continue", BusinessVerdict: "Passed",
		Reason: "metrics healthy", EvidenceRefs: []string{"obs/v2"},
	}}); err != nil {
		t.Fatal(err)
	}
	// Advance clock past 1s drain window and finish promotion.
	now := origin.Add(5 * time.Second)
	e.Clock = func() time.Time { return now }
	ticks(t, e, 24)
	promoted, err := e.Run(ctx, "agent", sub.RunID)
	if err != nil || promoted.RunState != v.Completed || promoted.Run.Release.Result != "Promoted" {
		t.Fatalf("expected Promoted release, got %+v err=%v", promoted.Run, err)
	}

	// 5. Verify RollbackReadiness recognizes converged v1 history (not ROLLBACK_EXPIRED/SOURCE_UNAVAILABLE)
	//    and historical release_rollback back to the converged v1 baseline SUCCEEDS!
	rr, err := e.RollbackReadiness(ctx, "agent", tgt, "")
	if err != nil || rr.RollbackReason == "ROLLBACK_EXPIRED" || rr.RollbackReason == "SOURCE_UNAVAILABLE" || rr.RollbackMode != "warm" {
		t.Fatalf("expected valid warm rollback history after Layer-3 promotion, got %+v err=%v", rr, err)
	}
	rb := applyCommand(t, e, key(now, "l3-rollback"), v.Command{Kind: "operation", Input: v.Input{
		Target: &tgt, Action: &v.Action{Type: "rollback", SourceRunID: sub.RunID},
	}})
	now = now.Add(5 * time.Second)
	ticks(t, e, 24)
	rbRun, err := e.Run(ctx, "agent", rb.RunID)
	if err != nil || rbRun.RunState != v.Completed || rbRun.Run.Restore == nil || rbRun.Run.Restore.State != v.Completed {
		t.Fatalf("expected rollback to converged v1 to succeed, got %+v err=%v", rbRun.Run, err)
	}
	_, stRolledBack, _ := e.target(ctx, tgt, false)
	if stRolledBack.Application.Stable.Version != "v1" || stRolledBack.Application.Stable.Template == nil ||
		stRolledBack.Application.Stable.Template.ReviewedDigest != liveRev {
		t.Fatalf("expected stable back on converged v1, got %+v", stRolledBack.Application.Stable)
	}
}

func TestLayer3LegacyV116BackfillConvergenceAndRollback(t *testing.T) {
	ctx := t.Context()
	e, cluster, _, tgt := setupIssue1012Env(t, "", "build-41", false)
	updateAppSpec(t, e, tgt, func(app *v.Application) {
		app.Versions[1].Image = "shop:v2"
		app.Versions[2].Image = "shop:v3"
	})
	adoptWithApproval(t, e, tgt, "v1")

	// Simulate a genuine legacy v1.1.6 adoption where CoreDigest == "" in BOTH
	// TargetState and the historical adoption WorkflowRun!
	row, st, err := e.target(ctx, tgt, false)
	if err != nil {
		t.Fatal(err)
	}
	adoptRunID := st.Application.Stable.RunID
	ad := *st.Application.Stable.Adopted
	ad.CoreDigest = ""
	st.Application.Stable.Adopted = &ad
	if st.Run != nil && st.Run.Release != nil && st.Run.Release.Candidate.Adopted != nil {
		runAd := *st.Run.Release.Candidate.Adopted
		runAd.CoreDigest = ""
		st.Run.Release.Candidate.Adopted = &runAd
	}
	if _, err := e.DB.Update(ctx, store.Targets, row, st); err != nil {
		t.Fatal(err)
	}
	runRow, err := e.DB.Get(ctx, store.Runs, adoptRunID)
	if err != nil {
		t.Fatal(err)
	}
	var adoptRun v.Run
	if err := runRow.Decode(nil, &adoptRun); err != nil {
		t.Fatal(err)
	}
	recAd := *adoptRun.Release.Candidate.Adopted
	recAd.CoreDigest = ""
	adoptRun.Release.Candidate.Adopted = &recAd
	if _, err := e.DB.Update(ctx, store.Runs, runRow, adoptRun); err != nil {
		t.Fatal(err)
	}

	// Healthy Patrol backfills CoreDigest into TargetState while adoption WorkflowRun still has CoreDigest == "".
	if err := e.Patrol(ctx, tgt); err != nil {
		t.Fatalf("healthy Patrol backfill failed: %v", err)
	}
	_, stBackfilled, err := e.target(ctx, tgt, false)
	if err != nil {
		t.Fatal(err)
	}
	if !contract.IsHex64(stBackfilled.Application.Stable.Adopted.CoreDigest) {
		t.Fatalf("expected CoreDigest backfilled on healthy Patrol, got %q", stBackfilled.Application.Stable.Adopted.CoreDigest)
	}

	// Apply non-topological drift (minReadySeconds=15, resources, exec startupProbe)
	// and pre-declare spec.templateReconciliation.reviewedDigest under independent approval.
	cluster.mu.Lock()
	dep := cluster.objects["deployments"]["first"]
	dep["spec"].(M)["minReadySeconds"] = int64(15)
	ct := dep["spec"].(M)["template"].(M)["spec"].(M)["containers"].([]any)[0].(M)
	ct["resources"] = M{"requests": M{"memory": "256Mi"}, "limits": M{"memory": "512Mi"}}
	ct["startupProbe"] = M{"exec": M{"command": []any{"/app/check", "legacy-l3"}}}
	cluster.reconcileLocked()
	cluster.mutatePod = func(_ string, _ int, pod M) {
		pod["status"].(M)["containerStatuses"].([]any)[0].(M)["started"] = true
	}
	for _, pod := range cluster.objects["pods"] {
		pod["status"].(M)["containerStatuses"].([]any)[0].(M)["started"] = true
	}
	_, liveRev, hasExec, err := workflow.SplitDeploymentTemplate(dep["spec"].(M), "app", "")
	cluster.mu.Unlock()
	if err != nil || !hasExec {
		t.Fatalf("SplitDeploymentTemplate failed: hasExec=%v err=%v", hasExec, err)
	}
	updateAppSpec(t, e, tgt, func(app *v.Application) {
		app.Approval = v.ApprovalPolicy{Mode: "independent"}
		app.TemplateReconciliation = &v.TemplatePolicy{ReviewedDigest: liveRev}
	})

	// Layer-3 convergence release: plan -> propose -> approve -> submit -> promote v2!
	plan, err := e.ReleasePlan(ctx, "agent", tgt, "v2")
	if err != nil || !plan.Allowed || plan.Release == nil || plan.Release.BaselineTemplateTransition == nil {
		t.Fatalf("Layer-3 plan on backfilled legacy adoption failed: %+v err=%v", plan, err)
	}
	prop := applyCommand(t, e, key(origin, "leg-l3-prop"), v.Command{Kind: "propose", Input: v.Input{
		Target: &tgt, Mode: "release", ReleaseVersion: "v2",
		PreviewDigest: plan.PreviewDigest, Reason: "converge legacy baseline and release v2",
		EvidenceRefs: []string{"build/v2"},
	}})
	if _, err := e.Submit(ctx, "reviewer", key(origin, "leg-l3-approve"), v.Command{Kind: "review", Input: v.Input{
		Target: &tgt, Mode: "approve", ApprovalDigest: prop.Run.Approval.Digest, Reason: "approved",
	}}); err != nil {
		t.Fatal(err)
	}
	sub := applyCommand(t, e, key(origin, "leg-l3-submit"), v.Command{Kind: "release", Input: v.Input{
		Target: &tgt, ReleaseVersion: "v2", PreviewDigest: plan.PreviewDigest, ApprovalDigest: prop.Run.Approval.Digest,
	}})
	ticks(t, e, 24)
	run, err := e.Run(ctx, "agent", sub.RunID)
	if err != nil || run.RunState != v.WaitingDecision {
		t.Fatalf("expected WaitingDecision at review100, got state=%s err=%v", run.RunState, err)
	}
	gr := e.gateReviews(run.Run)
	if _, err := e.Submit(ctx, "reviewer", key(origin, "leg-l3-vote"), v.Command{Kind: "vote", Input: v.Input{
		RunID: run.RunID, BaseRevision: run.Revision, Epoch: run.Epoch,
		StepID: gr[0].StepID, Iteration: gr[0].Iteration, ApprovalDigest: gr[0].Digest,
		Mode: "approve", Reason: "healthy", EvidenceRefs: []string{"obs/v2"},
	}}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.Submit(ctx, "agent", key(origin, "leg-l3-cont"), v.Command{Kind: "decide", Input: v.Input{
		RunID: run.RunID, BaseRevision: run.Revision, Epoch: run.Epoch,
		StepID: "review100", Iteration: 1, Decision: "continue", BusinessVerdict: "Passed",
		Reason: "healthy", EvidenceRefs: []string{"obs/v2"},
	}}); err != nil {
		t.Fatal(err)
	}
	now := origin.Add(5 * time.Second)
	e.Clock = func() time.Time { return now }
	ticks(t, e, 24)
	promoted, err := e.Run(ctx, "agent", sub.RunID)
	if err != nil || promoted.RunState != v.Completed || promoted.Run.Release.Result != "Promoted" {
		t.Fatalf("expected Promoted release, got %+v err=%v", promoted.Run, err)
	}

	// Verify RollbackReadiness and release_rollback BOTH succeed despite legacy adoption WorkflowRun having CoreDigest == ""!
	rr, err := e.RollbackReadiness(ctx, "agent", tgt, "")
	if err != nil || rr.RollbackReason == "SOURCE_UNAVAILABLE" || rr.RollbackReason == "ROLLBACK_EXPIRED" || rr.RollbackMode != "warm" {
		t.Fatalf("expected warm rollback readiness after legacy backfill + Layer-3 convergence, got %+v err=%v", rr, err)
	}
	rb := applyCommand(t, e, key(now, "leg-l3-rollback"), v.Command{Kind: "operation", Input: v.Input{
		Target: &tgt, Action: &v.Action{Type: "rollback", SourceRunID: sub.RunID},
	}})
	now = now.Add(5 * time.Second)
	ticks(t, e, 24)
	rbRun, err := e.Run(ctx, "agent", rb.RunID)
	if err != nil || rbRun.RunState != v.Completed || rbRun.Run.Restore == nil || rbRun.Run.Restore.State != v.Completed {
		t.Fatalf("expected rollback to converged legacy v1 to succeed, got %+v err=%v", rbRun.Run, err)
	}
	_, stRolledBack, _ := e.target(ctx, tgt, false)
	if stRolledBack.Application.Stable.Version != "v1" || stRolledBack.Application.Stable.Template == nil ||
		stRolledBack.Application.Stable.Template.ReviewedDigest != liveRev ||
		!stRolledBack.Application.Stable.Template.HasExecStartupProbe {
		t.Fatalf("expected stable back on converged v1 with exec startup flag, got %+v", stRolledBack.Application.Stable)
	}

	// Negative sameVersionRef invariants:
	recordedLegacy := adoptRun.Release.Candidate
	converged := *promoted.Run.Release.Stable
	if !sameVersionRef(recordedLegacy, converged) {
		t.Fatal("expected sameVersionRef(recordedLegacy, converged) to be true")
	}
	// 1. Wiping CoreDigest on current MUST fail.
	wiped := converged
	wipedAd := *converged.Adopted
	wipedAd.CoreDigest = ""
	wiped.Adopted = &wipedAd
	if sameVersionRef(converged, wiped) || sameVersionRef(recordedLegacy, wiped) {
		t.Fatal("sameVersionRef MUST reject empty current CoreDigest")
	}
	// 2. Different non-empty CoreDigest MUST fail.
	diffCore := converged
	diffAd := *converged.Adopted
	diffAd.CoreDigest = v.Hash("other-core")
	diffCore.Adopted = &diffAd
	if sameVersionRef(converged, diffCore) {
		t.Fatal("sameVersionRef MUST reject mismatched non-empty CoreDigest")
	}
	// 3. Mutating ServiceSelectorDigest on converged legacy adoption MUST fail.
	badSel := converged
	badSelAd := *converged.Adopted
	badSelAd.ServiceSelectorDigest = v.Hash("tampered-sel")
	badSel.Adopted = &badSelAd
	if sameVersionRef(recordedLegacy, badSel) {
		t.Fatal("sameVersionRef MUST reject ServiceSelectorDigest change on legacy convergence")
	}
	// 4. Sneaking Telemetry onto converged legacy adoption MUST fail.
	badTel := converged
	badTelTmpl := *converged.Template
	badTelTmpl.Policy.Telemetry = &v.TelemetryMount{SecretName: "sec", VolumeName: "v", MountPath: "/m"}
	badTel.Template = &badTelTmpl
	if sameVersionRef(recordedLegacy, badTel) {
		t.Fatal("sameVersionRef MUST reject unapproved Telemetry addition on legacy convergence")
	}
}

func TestProjectionFastPathBaselineTemplateTransition(t *testing.T) {
	base := &v.Run{
		ID:      "run-p-base",
		Target:  v.Target{Namespace: "prod", App: "shop"},
		Subject: "agent",
		State:   v.Running,
		Release: &v.ReleaseRecord{Strategy: "canary"},
	}
	ent := snapshotProjEntry(store.Record{Name: "run-p-base"}, v.RunRef{ID: "run-p-base"}, base)
	if ent == nil {
		t.Fatal("expected snapshotProjEntry to cache minimal release run")
	}
	if !runsJSONEqual(base, ent) {
		t.Fatal("expected runsJSONEqual true for identical minimal release run")
	}

	withTransition := *base
	rel := *base.Release
	rel.BaselineTemplateTransition = &v.TemplateChange{
		PreviousDigest: v.Hash("old"),
		ProposedDigest: "sha256:" + v.Hash("new"),
	}
	withTransition.Release = &rel
	if snapshotProjEntry(store.Record{Name: "run-p-trans"}, v.RunRef{ID: "run-p-trans"}, &withTransition) != nil {
		t.Fatal("snapshotProjEntry MUST bail out when Release.BaselineTemplateTransition != nil")
	}
	if runsJSONEqual(&withTransition, ent) {
		t.Fatal("runsJSONEqual MUST return false when Release.BaselineTemplateTransition != nil")
	}
}
