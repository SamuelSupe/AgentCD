package controller

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/contract"
	"agentcd/internal/policy"
	"agentcd/internal/store"
)

func TestArtifactPodTemplateCIRegistration(t *testing.T) {
	ctx, now, db := t.Context(), origin, memory()
	app := autoApp()
	app.Approval.Mode = "independent"
	app.Retention.KeepVersions = 1
	fixtureRecord(t, db, store.Applications, applicationName(target), app, nil)
	rule := v.Rule{Subjects: []string{"agent"}, Namespaces: []string{target.Namespace}, Apps: []string{target.App},
		Actions: []string{"read", "register", "*"}, Images: []string{repository + "@sha256:*"}}
	fixtureRecord(t, db, store.Policies, "legacy", v.Policy{Rules: []v.Rule{rule}}, nil)
	e := managedEngine(t, db, &now)
	e.Policy = policy.Engine{DB: db}
	image := repository + "@sha256:" + strings.Repeat("a", 64)
	cmd := ci("v2", image)
	cmd.Input.PodTemplate = &v.ArtifactPodTemplate{Env: map[string]string{"REGION": "west"}}
	_, err := e.Submit(ctx, "agent", key(now, "legacy"), cmd)
	checkError(t, err, "FORBIDDEN")
	rule.Actions = []string{"registerTemplate"}
	fixtureRecord(t, db, store.Policies, "split", v.Policy{Rules: []v.Rule{rule}}, nil)
	_, err = e.Submit(ctx, "agent", key(now, "split"), cmd)
	checkError(t, err, "FORBIDDEN")
	rule.Actions = []string{"register", "registerTemplate"}
	fixtureRecord(t, db, store.Policies, "explicit", v.Policy{Rules: []v.Rule{rule}}, nil)
	bad := cmd
	bad.Input.Image = "registry.example.org/other@sha256:" + strings.Repeat("b", 64)
	_, err = e.Submit(ctx, "agent", key(now, "wrong-repo"), bad)
	checkError(t, err, "FORBIDDEN")
	bad = cmd
	bad.Input.PodTemplate = &v.ArtifactPodTemplate{Env: map[string]string{"API_TOKEN": "private"}}
	_, err = e.Submit(ctx, "agent", key(now, "private"), bad)
	checkError(t, err, "INVALID_PLAN")
	updateAppSpec(t, e, target, func(app *v.Application) { app.Approval.Mode = "autonomous" })
	_, err = e.Submit(ctx, "agent", key(now, "no-review"), cmd)
	checkError(t, err, "APPROVAL_REQUIRED")
	updateAppSpec(t, e, target, func(app *v.Application) { app.Approval.Mode = "independent" })
	if requests, _ := db.List(ctx, store.Requests); len(requests) != 0 {
		t.Fatal("rejected CI template was written to ChangeRequest")
	}
	id := key(now, "register-ci-settings")
	first := applyCommand(t, e, id, cmd)
	e = managedEngine(t, db, &now)
	e.Policy = policy.Engine{DB: db}
	replay := applyCommand(t, e, id, cmd)
	if !replay.Replayed || first.RunID != replay.RunID {
		t.Fatal("lost registration replay after restart")
	}
	list, err := e.Artifacts(ctx, "agent", target, "", 10)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := json.Marshal(list)
	op, _ := contract.Lookup("artifact_list")
	items, _ := list["items"].([]M)
	if err := op.ValidateReply(body, contract.Args{}, ""); err != nil || len(items) != 1 || !v.JSONEqual(items[0]["podTemplate"], cmd.Input.PodTemplate) {
		t.Fatal(string(body), err)
	}
	claim, err := e.application(ctx, "agent", target)
	if err != nil || claim.artifact("v2") == nil || !v.JSONEqual(claim.artifact("v2").PodTemplate, cmd.Input.PodTemplate) {
		t.Fatal("CI template was not rehydrated", err)
	}
	altered := cmd
	altered.Input.PodTemplate = &v.ArtifactPodTemplate{Env: map[string]string{"REGION": "east"}}
	_, err = e.Submit(ctx, "agent", key(now, "conflicting-template"), altered)
	checkError(t, err, "ARTIFACT_CONFLICT")
	applyCommand(t, e, key(now, "fill"), ci("v3", image))
	_, s, err := e.target(ctx, target, false)
	if err != nil || len(s.Catalog) != 1 || s.PinHistory.Count != 1 {
		t.Fatal("CI pin was not archived", s.Catalog, s.PinHistory, err)
	}
	_, err = e.Submit(ctx, "agent", key(now, "archived-conflict"), ci("v2", image))
	checkError(t, err, "ARTIFACT_CONFLICT")
	applyCommand(t, e, key(now, "reactivate-template"), cmd)
	claim, err = e.application(ctx, "agent", target)
	if err != nil || claim.artifact("v2") == nil || !v.JSONEqual(claim.artifact("v2").PodTemplate, cmd.Input.PodTemplate) {
		t.Fatal("CI template could not be reactivated", err)
	}
}

func recoverTemplateEngine(t *testing.T, e *Engine) *Engine {
	t.Helper()
	next := New(e.DB, e.Policy, e.Driver)
	next.Clock = e.Clock
	if err := next.Recover(t.Context()); err != nil {
		t.Fatal(err)
	}
	next.Ready.Store(true)
	return next
}

func promoteReviewedTemplate(t *testing.T, e *Engine, plan v.Preview, beforeGate func()) (*Engine, v.Response) {
	t.Helper()
	ctx, tgt, ver := t.Context(), plan.Target, plan.Release.Candidate.Version
	op, _ := contract.Lookup("release plan")
	body, _ := json.Marshal(plan)
	if err := op.ValidateReply(body, contract.Args{Namespace: tgt.Namespace, App: tgt.App, Input: v.Input{ReleaseVersion: ver}}, ""); err != nil {
		t.Fatal(err)
	}
	in := v.Input{Target: &tgt, ReleaseVersion: ver, PreviewDigest: plan.PreviewDigest}
	_, err := e.Submit(ctx, "agent", key(e.now(), ver+"-template-missing"), v.Command{Kind: "release", Input: in})
	checkError(t, err, "APPROVAL_REQUIRED")
	proposal := in
	proposal.Mode, proposal.Reason, proposal.EvidenceRefs = "release", "review template", []string{"checks/" + ver}
	approval := applyCommand(t, e, key(e.now(), ver+"-template-propose"), v.Command{Kind: "propose", Input: proposal}).Run.Approval
	if !v.JSONEqual(approval.ReviewedTemplate, plan.Release.Candidate.Template) {
		t.Fatal("proposal did not bind the exact template")
	}
	if _, err := e.Submit(ctx, "reviewer", key(e.now(), ver+"-template-review"), v.Command{Kind: "review", Input: v.Input{
		Target: &tgt, Mode: "approve", ApprovalDigest: approval.Digest, Reason: "reviewed candidate",
	}}); err != nil {
		t.Fatal(err)
	}
	in.ApprovalDigest = approval.Digest
	e = recoverTemplateEngine(t, e)
	sub := applyCommand(t, e, key(e.now(), ver+"-template-release"), v.Command{Kind: "release", Input: in})
	ticks(t, e, 24)
	run, err := e.Run(ctx, "agent", sub.RunID)
	if err != nil || run.RunState != v.WaitingDecision {
		t.Fatalf("expected review gate, got %v %+v", err, run.Run.Steps)
	}
	if beforeGate != nil {
		beforeGate()
	}
	gate := e.gateReviews(run.Run)[0]
	if _, err := e.Submit(ctx, "reviewer", key(e.now(), ver+"-template-vote"), v.Command{Kind: "vote", Input: v.Input{
		RunID: run.RunID, BaseRevision: run.Revision, Epoch: run.Epoch,
		StepID: gate.StepID, Iteration: gate.Iteration, ApprovalDigest: gate.Digest,
		Mode: "approve", Reason: "candidate healthy", EvidenceRefs: []string{"obs/" + ver},
	}}); err != nil {
		t.Fatal(err)
	}
	applyCommand(t, e, key(e.now(), ver+"-template-promote"), v.Command{Kind: "decide", Input: v.Input{
		RunID: run.RunID, BaseRevision: run.Revision, Epoch: run.Epoch, StepID: gate.StepID, Iteration: gate.Iteration,
		Decision: "continue", BusinessVerdict: "Passed", Reason: "metrics healthy", EvidenceRefs: []string{"obs/" + ver},
	}})
	now := e.now().Add(5 * time.Second)
	e.Clock = func() time.Time { return now }
	ticks(t, e, 24)
	return e, sub
}

func registerTemplateVersionTwo(t *testing.T, e *Engine, tgt v.Target, template *v.ArtifactPodTemplate) {
	t.Helper()
	updateAppSpec(t, e, tgt, func(app *v.Application) {
		app.Versions = []v.Artifact{app.Versions[0], app.Versions[2]}
		app.ArtifactSource = &v.ArtifactSource{Repository: repository, TagPattern: "v[0-9]+", Replicas: 2}
	})
	fixtureRecord(t, e.DB, store.Policies, "template-ci", v.Policy{Rules: []v.Rule{{
		Subjects: []string{"agent"}, Namespaces: []string{tgt.Namespace}, Apps: []string{tgt.App},
		Actions: []string{"register", "registerTemplate"}, Images: []string{repository + "@sha256:*"},
	}}}, nil)
	cmd := ci("v2", repository+"@sha256:"+strings.Repeat("c", 64))
	cmd.Input.Target, cmd.Input.PodTemplate = &tgt, template
	applyCommand(t, e, key(origin, "template-ci"), cmd)
}

func TestArtifactPodTemplateBootstrapAndRemovalAfterRestart(t *testing.T) {
	ctx := t.Context()
	e, cluster, _, tgt := setupIssue1012Env(t, "", "", false)
	cluster.mu.Lock()
	cluster.objects = map[string]map[string]M{}
	cluster.mu.Unlock()
	remove := &v.TemplateRemoval{Env: []string{"REGION"}, Requests: []string{"cpu"}, Limits: []string{"cpu"}, ReadinessProbe: true}
	updateAppSpec(t, e, tgt, func(app *v.Application) {
		app.Versions[0].PodTemplate = &v.ArtifactPodTemplate{
			Env: map[string]string{"REGION": "west"}, Resources: &v.TemplateResources{Limits: map[string]string{"cpu": "100m"}},
			ReadinessProbe: &v.HTTPStartupProbe{Path: "/ready", Port: 8080},
		}
		app.Approval.Mode = "autonomous"
	})
	_, err := e.ReleasePlan(ctx, "agent", tgt, "v1")
	checkError(t, err, "APPROVAL_REQUIRED")
	updateAppSpec(t, e, tgt, func(app *v.Application) { app.Approval.Mode = "independent" })
	registerTemplateVersionTwo(t, e, tgt, &v.ArtifactPodTemplate{Remove: remove})
	e = recoverTemplateEngine(t, e)
	for _, version := range []string{"v1", "v2", "v3"} {
		p, err := e.ReleasePlan(ctx, "agent", tgt, version)
		if err != nil || !p.Allowed {
			t.Fatalf("%s preview failed: %v %+v", version, err, p.Findings)
		}
		if version == "v1" && p.Release.Candidate.Template.PodTemplate.Resources.Requests["cpu"] != "100m" {
			t.Fatal("initial approval did not include the defaulted request")
		}
		if version != "v1" && !v.JSONEqual(p.Release.Candidate.Template.PodTemplate.Remove, remove) {
			t.Fatalf("%s lost removal intent: %+v", version, p.Release.Candidate.Template)
		}
		e, _ = promoteReviewedTemplate(t, e, p, nil)
		e = recoverTemplateEngine(t, e)
		_, state, err := e.target(ctx, tgt, false)
		if err != nil || state.Application == nil || state.Application.Stable == nil || state.Application.Stable.Version != version ||
			!v.JSONEqual(p.Release.Candidate.Template, state.Application.Stable.Template) {
			t.Fatalf("%s stable settings not recovered: %v %+v", version, err, state.Application)
		}
	}
	cluster.mu.Lock()
	defer cluster.mu.Unlock()
	if len(cluster.objects["deployments"]) != 2 {
		t.Fatal("expected both slots after reuse")
	}
	for name, dep := range cluster.objects["deployments"] {
		main := dep["spec"].(M)["template"].(M)["spec"].(M)["containers"].([]any)[0].(M)
		if main["env"] != nil || main["readinessProbe"] != nil || len(contract.As[M](main["resources"])) != 0 {
			t.Fatalf("%s resurrected an explicitly removed setting: %+v", name, main)
		}
	}
}

func TestArtifactPodTemplateReleaseAndRollback(t *testing.T) {
	t.Run("fixed", func(t *testing.T) { artifactTemplateReleaseAndRollback(t, false) })
	t.Run("HPA", func(t *testing.T) { artifactTemplateReleaseAndRollback(t, true) })
}

func artifactTemplateReleaseAndRollback(t *testing.T, autoscale bool) {
	ctx := t.Context()
	e, cluster, _, tgt := setupIssue1012Env(t, "", "build-41", false)
	if autoscale {
		scaler := cluster.seedHPA("first")
		updateAppSpec(t, e, tgt, func(app *v.Application) { app.Autoscaling = scaler })
		fixtureRecord(t, e.DB, store.Policies, "template-scaler", v.Policy{Rules: []v.Rule{{
			Subjects: []string{"agent"}, Namespaces: []string{"shop"}, Apps: []string{"orders"},
			Actions: []string{v.RetargetAutoscaler}, Resources: map[string][]string{
				"Deployment": {"first", "second"}, scaler.Kind: {scaler.Name},
			},
		}}}, nil)
	}
	change := &v.ArtifactPodTemplate{
		Env:                           map[string]string{"LOG_LEVEL": "info"},
		Resources:                     &v.TemplateResources{Requests: map[string]string{"cpu": "20m", "memory": "16Mi"}},
		ReadinessProbe:                &v.HTTPStartupProbe{Path: "/health", Port: 8080},
		TerminationGracePeriodSeconds: 15,
	}
	updateAppSpec(t, e, tgt, func(app *v.Application) {
		app.Versions[1].Image, app.Versions[1].PodTemplate = "shop:v2", change
		app.Versions[2].Image = "shop:v3"
	})
	if !autoscale {
		registerTemplateVersionTwo(t, e, tgt, change)
	}
	adoptWithApproval(t, e, tgt, "v1")
	updateAppSpec(t, e, tgt, func(app *v.Application) { app.Approval.Mode = "autonomous" })
	_, err := e.ReleasePlan(ctx, "agent", tgt, "v2")
	checkError(t, err, "APPROVAL_REQUIRED")
	updateAppSpec(t, e, tgt, func(app *v.Application) { app.Approval.Mode = "independent" })
	plan, err := e.ReleasePlan(ctx, "agent", tgt, "v2")
	if err != nil || !plan.Allowed {
		t.Fatalf("preview: %v %+v", err, plan.Findings)
	}
	b := plan.Release.Candidate.Template
	if b == nil || b.ReviewedDigest == "" || !v.JSONEqual(b.PodTemplate, change) || plan.Impacts[0].After["podTemplate"] == nil {
		t.Fatalf("missing bounded template in preview: %+v %+v", b, plan.Impacts)
	}
	e, sub := promoteReviewedTemplate(t, e, plan, func() {
		if autoscale {
			cluster.scaleSlot("second", 3)
		}
	})
	now := e.now()
	e.Clock = func() time.Time { return now }
	_, state, err := e.target(ctx, tgt, false)
	if err != nil || state.Application.Stable.Version != "v2" || !v.JSONEqual(state.Application.Stable.Template, b) {
		t.Fatalf("stable did not retain the reviewed settings: %v %+v", err, state.Application)
	}
	cluster.mu.Lock()
	pod := cluster.objects["pods"]["second-pod-0"]["spec"].(M)
	pod["terminationGracePeriodSeconds"] = int64(17)
	cluster.mu.Unlock()
	_, err = e.ReleasePlan(ctx, "agent", tgt, "v3")
	checkError(t, err, "RESOURCE_DRIFT")
	cluster.mu.Lock()
	cluster.reconcileLocked()
	cluster.mu.Unlock()
	older, err := e.ReleasePlan(ctx, "agent", tgt, "v3")
	if err != nil || !older.Allowed || !v.JSONEqual(older.Release.Candidate.Template, b) {
		t.Fatalf("image-only release did not inherit approved settings: %v %+v", err, older.Findings)
	}
	restore := applyCommand(t, e, key(now, "template-restore"), v.Command{Kind: "operation", Input: v.Input{
		Target: &tgt, Action: &v.Action{Type: "rollback", SourceRunID: sub.RunID},
	}})
	now = now.Add(5 * time.Second)
	ticks(t, e, 24)
	done, err := e.Run(ctx, "agent", restore.RunID)
	if err != nil || done.RunState != v.Completed || done.Run.Release.Result != "Restored" {
		t.Fatalf("rollback: %v %+v", err, done.Run.Steps)
	}
	_, state, _ = e.target(ctx, tgt, false)
	if state.Application.Stable.Version != "v1" || state.Application.Stable.Template != nil {
		t.Fatalf("rollback changed the original template binding: %+v", state.Application)
	}
}
