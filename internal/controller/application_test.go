package controller

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/store"
	"agentcd/internal/workflow"
)

type appDriver struct{ driver }

func (*appDriver) Preview(_ context.Context, p *v.Preview) error {
	for i, s := range p.Plan.Steps {
		if !s.Action.ReadOnly() {
			p.Impacts[i].Effect = "create"
		}
	}
	return nil
}
func (*appDriver) ReuseConfig(context.Context, v.Target, v.Artifact) (bool, error) { return false, nil }
func (*appDriver) VerifyGate(context.Context, *v.Run) error                        { return nil }
func (*appDriver) CheckStable(context.Context, v.Application, v.VersionRef) error  { return nil }
func (*appDriver) GatewayStatus(context.Context, v.Target, string) error           { return nil }

func managedApp() v.Application {
	return v.Application{Target: target, Strategy: "canary", Slots: []v.Slot{{Deployment: "first", Track: "blue"}, {Deployment: "second", Track: "green"}}, Service: "public", PreviewService: "preview", Container: "app", Port: 8080, MinReady: 1, DrainSeconds: 3, Percentages: []int{25, 50, 100}, Route: &v.GatewayRoute{Name: "route", Gateway: "gateway", Host: "orders.test", Path: "/"},
		Versions: []v.Artifact{{Version: "v1", Image: "shop:v1", Replicas: 2}, {Version: "v2", Image: "shop:v2", Replicas: 3}},
		Risk:     v.RiskPolicy{OnBreach: "rollback", MaxStepPercent: 50, MaxReplicas: 4, MaxScaleDelta: 1, MaxChangedResources: 5}}
}
func managedEngine(t *testing.T, db store.Store, now *time.Time) *Engine {
	t.Helper()
	return testEngine(t, db, &appDriver{}, now)
}

func TestCatalogIndexPreservesPublishedAndUnreleasedApps(t *testing.T) {
	now, db := origin, memory()
	for i := range 20 {
		app := managedApp()
		app.Target.App = fmt.Sprintf("orders-%02d", i)
		fixtureRecord(t, db, store.Applications, applicationName(app.Target), app, nil)
		if i == 2 {
			state := v.TargetState{Application: &v.ApplicationState{Mode: "suspended", Generation: 12, Stable: &v.VersionRef{Version: "v2"}}}
			fixtureRecord(t, db, store.Targets, app.Target.ID(), app.Target, state)
		}
	}
	meter := &gateBatch{countedStore: &countedStore{Store: db}}
	e := managedEngine(t, meter, &now)
	meter.gets = 0
	page, err := e.Applications(t.Context(), "agent", "", 16)
	if err != nil || meter.gets != 1 {
		t.Fatal("catalog state reads", meter.gets, err)
	}
	e.DB = db
	full, err := e.Applications(t.Context(), "agent", "", 16)
	if err != nil || v.Digest(page) != v.Digest(full) {
		t.Fatal("catalog lost state, digest or continuation", err)
	}
	// Every new request observes newly created targets.
	app := v.Target{Namespace: "shop", App: "orders-00"}
	fixtureRecord(t, db, store.Targets, app.ID(), app, v.TargetState{Application: &v.ApplicationState{Mode: "archived"}})
	e.DB = meter
	changed, err := e.Applications(t.Context(), "agent", "", 16)
	if err != nil || v.Digest(page) == v.Digest(changed) {
		t.Fatal("stale catalog after lifecycle update", err)
	}
}

func TestManagedJobLifecycle(t *testing.T) {
	for _, mode := range []string{"active", "suspended", "archived"} {
		t.Run(mode, func(t *testing.T) {
			now, db, d := origin, memory(), &driver{}
			fixtureRecord(t, db, store.Applications, applicationName(target), managedApp(), nil)
			fixtureRecord(t, db, store.Targets, target.ID(), target, v.TargetState{
				Application: &v.ApplicationState{Mode: mode},
			})
			e := testEngine(t, db, d, &now)
			e.Policy = testJobs("echo verify")
			cmd := once(v.Action{Type: "job", Template: "verify"})
			id := key(now, "managed-job")
			_, err := e.Submit(t.Context(), "agent", id, cmd)
			if mode != "active" {
				checkError(t, err, "APP_INACTIVE")
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			ticks(t, e, 3)
			out := applyCommand(t, e, id, cmd)
			page, err := e.eventPage(t.Context(), "agent", target, "", "start", 10)
			if err != nil {
				t.Fatal(err)
			}
			events := page["events"].([]v.DeliveryEvent)
			if len(events) != 1 || events[0].Type != "operation.completed" || events[0].OperationID != out.Run.Steps[0].ID {
				t.Fatalf("standalone job completion: %+v", events)
			}
			if !out.Replayed || out.RunState != v.Completed || d.dispatches != 1 {
				t.Fatal("registered check must run exactly once", out.RunState, d.dispatches, out.Run.Steps)
			}
		})
	}
}

func TestLifecycleAdmissionReplayAndDiscovery(t *testing.T) {
	now, db, app := origin, memory(), managedApp()
	app.Strategy, app.Route, app.Percentages, app.Risk.MaxStepPercent = "blueGreen", nil, nil, 100
	e := managedEngine(t, db, &now)
	ctx := t.Context()
	if _, err := db.Create(ctx, store.Applications, applicationName(target), app); err != nil {
		t.Fatal(err)
	}
	p, err := e.ReleasePlan(ctx, "agent", target, "v1")
	if err != nil || !p.Allowed || p.PreviewDigest == "" || p.Release.Candidate.Slot.Track != "blue" {
		t.Fatal(err, p.Findings)
	}
	for _, kind := range []string{store.Targets, store.Bindings, store.Revisions, store.Requests, store.Runs} {
		if rows, _ := db.List(ctx, kind); len(rows) != 0 {
			t.Fatal("planning wrote to", kind)
		}
	}
	// Even on a target with unrestricted underlying CRUD, the lifecycle
	// declaration fences off raw writes and cannot be disabled with a new plan.
	_, err = e.Submit(ctx, "agent", key(now, "raw"), once(v.Action{Type: "restart", Name: "orders"}))
	checkError(t, err, "MANAGED_APPLICATION")
	info, err := e.ApplicationView(ctx, "agent", target, "summary")
	if err != nil {
		t.Fatal(err)
	}
	manage := v.Command{Kind: "manage", Input: v.Input{Target: &target, Mode: "suspended", Reason: "maintenance", AppDigest: info["appDigest"].(string)}}
	paused := applyCommand(t, e, key(now, "pause"), manage)
	if paused.RunState != v.Completed {
		t.Fatal(paused)
	}
	_, err = e.ReleasePlan(ctx, "agent", target, "v1")
	checkError(t, err, "APP_INACTIVE")
	_, err = e.Submit(ctx, "agent", key(now, "stale"), manage)
	checkError(t, err, "APP_STALE")
	e = managedEngine(t, db, &now)
	replay := applyCommand(t, e, key(now, "pause"), manage)
	if !replay.Replayed || replay.RunID != paused.RunID {
		t.Fatal(replay)
	}
	info, err = e.ApplicationView(ctx, "agent", target, "summary")
	if err != nil {
		t.Fatal(err)
	}
	manage.Input.Mode, manage.Input.AppDigest = "active", info["appDigest"].(string)
	applyCommand(t, e, key(now, "active"), manage)
	release := v.Command{Kind: "release", Input: v.Input{Target: &target, PreviewDigest: p.PreviewDigest, ReleaseVersion: "v1"}}
	_, err = e.Submit(ctx, "agent", key(now, "stale-release"), release)
	checkError(t, err, "PREVIEW_STALE")
	p, err = e.ReleasePlan(ctx, "agent", target, "v1")
	if err != nil {
		t.Fatal(err)
	}
	release.Input.PreviewDigest = p.PreviewDigest
	accepted := applyCommand(t, e, key(now, "publish"), release)
	if accepted.Run.Release.Candidate.RunID != accepted.RunID || accepted.Run.Release.Result != "InProgress" {
		t.Fatal(accepted)
	}
	_, err = e.Submit(ctx, "agent", key(now, "busy"), release)
	checkError(t, err, "TARGET_BUSY")
	restarted := managedEngine(t, db, &now)
	history, err := restarted.ReleaseHistory(ctx, "agent", target, "", 1)
	if err != nil || history["items"].([]map[string]any)[0]["runId"] != accepted.RunID {
		t.Fatal(err, history)
	}
}

func TestPromotionCommitAndRollbackAreAtomic(t *testing.T) {
	now, db := origin, memory()
	e := managedEngine(t, db, &now)
	rec, state, err := e.target(t.Context(), target, true)
	if err != nil {
		t.Fatal(err)
	}
	prior := &v.VersionRef{Version: "v2", RunID: "run-two", Slot: v.Slot{Track: "green"}}
	next := v.VersionRef{Version: "v3", RunID: "run-three", Slot: v.Slot{Track: "blue"}}
	state.Application = &v.ApplicationState{Mode: "active", Stable: prior, Generation: 2, LastRelease: next.RunID}
	state.Run = &v.Run{Target: target, ID: next.RunID, State: v.Running, Release: &v.ReleaseRecord{Stable: prior, Candidate: next, Generation: 2, Result: "InProgress"}, Plan: v.Plan{Steps: []v.Step{{ID: "review100", Action: v.Action{Type: "decision"}}}}}
	rec, err = e.save(t.Context(), rec, &state)
	if err != nil {
		t.Fatal(err)
	}
	state.Run.Steps = []v.Attempt{{StepID: "review100", Decision: "continue", DecidedBy: "agent", DecisionReason: "External authorization", EvidenceRefs: []string{"change/123"}, BusinessVerdict: "Passed", Operation: v.Operation{Type: "decision", State: v.Succeeded}}}
	workflow.End(state.Run, v.Completed, now)
	if _, err = e.save(t.Context(), rec, &state); err != nil {
		t.Fatal(err)
	}
	// Crash before WorkflowRun projection. Repair twice without republishing.
	for range 2 {
		e = managedEngine(t, db, &now)
	}
	rec, state, err = e.target(t.Context(), target, false)
	if err != nil || state.Application.Generation != 3 || state.Application.Stable.Version != "v3" || state.Application.Previous.Version != "v2" {
		t.Fatal(err, state.Application)
	}
	if !state.Run.Finished() || state.Run.Release.PromotedAt == nil || state.Run.Release.Protection != nil {
		t.Fatal("restart lost the final promotion", state.Run)
	}
	state.Run.Control.Holder = "agent"
	cmd := v.Command{Kind: "control", Input: v.Input{RunID: state.Run.ID, Control: "rollback", BaseRevision: state.Run.Revision, Epoch: state.Run.Control.Epoch}}
	checkError(t, e.transition(t.Context(), &state, v.Request{Subject: "agent", Command: cmd}, &v.RequestState{}), "RELEASE_PROMOTED")
	var options v.Response
	e.describe(t.Context(), e.Policy, "agent", state.Run, &options)
	actions := e.actions(t.Context(), e.Policy, "agent", state.Run, options.Next)
	if len(actions) != 1 || actions[0].Tool != "release_rollback" || actions[0].Arguments["sourceRunId"] != state.Run.ID || state.Run.Release.Result != "Promoted" {
		t.Fatal("expected separate reversal of the unchanged promotion", actions)
	}
	stale := clone(*state.Run)
	stale.ID = "run-two"
	r := &v.Run{ID: "undo", Target: target}
	checkError(t, prepareHistoricalRestore(&state, r, &stale), "STALE_RELEASE")
	if err = prepareHistoricalRestore(&state, r, state.Run); err != nil {
		t.Fatal(err)
	}
	state.Run = r
	r.Restore = &v.Restore{State: v.Failed}
	workflow.End(r, v.Failed, now)
	rec, err = e.save(t.Context(), rec, &state)
	if err != nil || state.Application.RecoveryRun != "undo" || state.Application.Stable.Version != "v3" {
		t.Fatal(err, state.Application)
	}
	r.EndedAt = nil
	r.Restore.State = v.Running
	rec, err = e.save(t.Context(), rec, &state)
	if err != nil {
		t.Fatal(err)
	}
	r.Restore.State = v.Completed
	workflow.End(r, v.Completed, now.Add(time.Minute))
	if _, err = e.save(t.Context(), rec, &state); err != nil {
		t.Fatal(err)
	}
	_, state, err = e.target(t.Context(), target, false)
	if err != nil || state.Application.Stable.Version != "v2" || state.Application.Previous.Version != "v3" || state.Application.RecoveryRun != "" || state.Application.Generation != 5 {
		t.Fatal(err, state.Application)
	}
}

func TestReleaseExecutionFailureAndFences(t *testing.T) {
	now := origin
	e := managedEngine(t, memory(), &now)
	r := guardedRun(t, e, now)
	checkError(t, releaseCommand(r, v.Input{Action: &v.Action{Type: "scale"}}), "MANAGED_APPLICATION")
	checkError(t, releaseCommand(r, v.Input{Decision: "continue"}), "EVIDENCE_REQUIRED")
	r.Steps[len(r.Steps)-1].State = v.Failed
	r.Steps[len(r.Steps)-1].Code = "READINESS_FAILED"
	e.guardRelease(r, now)
	e.guardRelease(r, now)
	if r.Release.Incident == nil || r.Release.Incident.Code != "STEP_FAILED" || r.Control.Handoff == nil || r.Control.Handoff.To != "rollback" {
		t.Fatal("execution failure was not protected", r.Release.Incident, r.Control)
	}
	checkError(t, releaseCommand(r, v.Input{Control: "resume"}), "CIRCUIT_OPEN")
}

func TestImpactBudgetBlocksUnsafePlan(t *testing.T) {
	app := managedApp()
	app.Risk.MaxChangedResources = 1
	app.Percentages = []int{90, 100}
	p := v.Preview{Allowed: true, Release: &v.ReleaseRecord{Risk: app.Risk, Stable: &v.VersionRef{Replicas: 2}, Candidate: v.VersionRef{Replicas: 5}}, Impacts: []v.Impact{{Effect: "create", Resource: "Deployment/d"}, {Effect: "update", Resource: "Service/s", Recovery: "additionalPermission"}}}
	checkImpact(&p, app)
	for _, code := range []string{"SCALE_DELTA", "REPLICA_LIMIT", "TRAFFIC_STEP", "BLAST_RADIUS", "AUTO_ROLLBACK_DENIED"} {
		if p.Allowed || !slices.ContainsFunc(p.Findings, func(f v.Finding) bool { return f.Code == code && f.Severity == "block" }) {
			t.Fatal(code, p)
		}
	}
}
