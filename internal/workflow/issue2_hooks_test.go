package workflow

import (
	"fmt"
	"slices"
	"testing"
	"time"

	v "agentcd/api/v1alpha1"
)

func hookTestBGApp(hooks *v.ReleaseHooks) v.Application {
	return v.Application{
		Target:         v.Target{Namespace: "shop", App: "shipping"},
		Strategy:       "blueGreen",
		Slots:          []v.Slot{{Deployment: "shipping-blue", Track: "blue"}, {Deployment: "shipping-green", Track: "green"}},
		Service:        "shipping",
		PreviewService: "shipping-preview",
		Container:      "app",
		Port:           8080,
		MinReady:       1,
		DrainSeconds:   5,
		Hooks:          hooks,
		Versions: []v.Artifact{
			{Version: "v1", Image: "ghcr.io/shop/shipping@sha256:1111111111111111111111111111111111111111111111111111111111111111", Replicas: 2},
			{Version: "v2", Image: "ghcr.io/shop/shipping@sha256:2222222222222222222222222222222222222222222222222222222222222222", Replicas: 2},
		},
		Risk: v.RiskPolicy{
			OnBreach:               "rollback",
			DecisionTimeoutSeconds: 300,
			OnDecisionTimeout:      "rollback",
			MaxStepPercent:         100,
			MaxReplicas:            10,
			MaxScaleDelta:          5,
			MaxChangedResources:    10,
		},
	}
}

func allHooks() *v.ReleaseHooks {
	return &v.ReleaseHooks{
		PreDeploy:    &v.HookSpec{Template: "baseline-capture", TimeoutSeconds: 30},
		PostDeploy:   &v.HookSpec{Template: "post-deploy-check", TimeoutSeconds: 30},
		PrePromote:   &v.HookSpec{Template: "preview-smoke", TimeoutSeconds: 45},
		PostPromote:  &v.HookSpec{Template: "post-promote-regression", TimeoutSeconds: 60, OnFailure: "review", OnInconclusive: "review"},
		PostRollback: &v.HookSpec{Template: "post-rollback-verify", TimeoutSeconds: 45},
	}
}

// TestProperty_HookStepBudgetAndCanaryCoupling verifies INV-HOOK-CANARY-STEP-BUDGET and CE-4:
// For all canary stage counts k in [1..7], all 32 hook combinations, hasConfig, bootstrap, reuse:
// Application(app) == nil iff 10 + 3*k + forwardHooks <= MaxSteps (32),
// and whenever Application(app) == nil, ApplicationPlan succeeds with len(Steps) <= 32.
func TestProperty_HookStepBudgetAndCanaryCoupling(t *testing.T) {
	slot := v.Slot{Deployment: "orders-green", Track: "green"}
	for k := 1; k <= 7; k++ {
		pcts := make([]int, k)
		for i := range k - 1 {
			pcts[i] = (i + 1) * 10
		}
		pcts[k-1] = 100
		for mask := range 32 {
			h := &v.ReleaseHooks{}
			if mask&1 != 0 {
				h.PreDeploy = &v.HookSpec{Template: "h-pre"}
			}
			if mask&2 != 0 {
				h.PostDeploy = &v.HookSpec{Template: "h-post"}
			}
			if mask&4 != 0 {
				h.PrePromote = &v.HookSpec{Template: "h-preprom"}
			}
			if mask&8 != 0 {
				h.PostPromote = &v.HookSpec{Template: "h-postprom", TimeoutSeconds: 60}
			}
			if mask&16 != 0 {
				h.PostRollback = &v.HookSpec{Template: "h-postrb"}
			}
			fwd := ForwardHookCount(h)
			wantOK := 10+3*k+fwd <= v.MaxSteps
			for _, hasCfg := range []bool{false, true} {
				app := invPropCanaryApp(pcts, hasCfg)
				app.Hooks = h
				err := Application(app)
				if wantOK && err != nil {
					t.Fatalf("k=%d mask=%05b fwd=%d hasCfg=%v: expected valid canary, got %v", k, mask, fwd, hasCfg, err)
				}
				if !wantOK && err == nil {
					t.Fatalf("INV-HOOK-CANARY-STEP-BUDGET violated: k=%d mask=%05b fwd=%d accepted (10+3*k+fwd=%d > 32)", k, mask, fwd, 10+3*k+fwd)
				}
				if !wantOK {
					continue
				}
				for _, boot := range []bool{false, true} {
					for _, reuse := range []bool{false, true} {
						p, perr := ApplicationPlan(app, app.Versions[1], slot, boot, reuse)
						if perr != nil {
							t.Fatalf("CE-4 violation: k=%d mask=%05b boot=%v reuse=%v: %v", k, mask, boot, reuse, perr)
						}
						if len(p.Steps) < 1 || len(p.Steps) > v.MaxSteps {
							t.Fatalf("k=%d mask=%05b: len(Steps)=%d out of [1,%d]", k, mask, len(p.Steps), v.MaxSteps)
						}
						if err := Plan(p); err != nil {
							t.Fatalf("Plan() rejected generated canary+hooks plan: %v", err)
						}
					}
				}
			}
		}
	}

	// Blue-green with 1..8 services and all 5 hooks must always stay <= MaxSteps (32).
	for sCount := 1; sCount <= MaxServices; sCount++ {
		app := hookTestBGApp(allHooks())
		app.Service = ""
		app.Services = make([]v.ServiceSpec, sCount)
		for i := range sCount {
			app.Services[i] = v.ServiceSpec{Name: fmt.Sprintf("svc-%d", i+1)}
		}
		if err := Application(app); err != nil {
			t.Fatalf("blueGreen s=%d with all hooks rejected: %v", sCount, err)
		}
		p, err := ApplicationPlan(app, app.Versions[1], app.Slots[1], false, false)
		if err != nil || len(p.Steps) > v.MaxSteps {
			t.Fatalf("blueGreen s=%d plan failed or exceeded MaxSteps: len=%d err=%v", sCount, len(p.Steps), err)
		}
	}
}

func TestHookValidationTopologyAndBootstrapParity(t *testing.T) {
	noHooks := hookTestBGApp(nil)
	emptyHooks := hookTestBGApp(&v.ReleaseHooks{})
	withHooks := hookTestBGApp(allHooks())

	// 1. Topology(app) MUST NOT change when hooks are added or modified!
	if Topology(noHooks) != Topology(withHooks) || Topology(noHooks) != Topology(emptyHooks) {
		t.Fatal("hooks must NOT enter workflow.Topology(app)")
	}
	// 2. Hookless parity: nil and empty ReleaseHooks produce identical Plan & Digest.
	pNil, err := ApplicationPlan(noHooks, noHooks.Versions[1], noHooks.Slots[1], false, false)
	if err != nil {
		t.Fatal(err)
	}
	pEmpty, err := ApplicationPlan(emptyHooks, emptyHooks.Versions[1], emptyHooks.Slots[1], false, false)
	if err != nil {
		t.Fatal(err)
	}
	if v.Digest(pNil) != v.Digest(pEmpty) {
		t.Fatal("nil and empty hooks produced different plans")
	}
	// 3. Full blue-green DAG order with all hooks.
	pFull, err := ApplicationPlan(withHooks, withHooks.Versions[1], withHooks.Slots[1], false, false)
	if err != nil {
		t.Fatal(err)
	}
	var ids []string
	for _, s := range pFull.Steps {
		ids = append(ids, s.ID)
	}
	wantIDs := []string{"hook_preDeploy", "candidate", "ready", "previewService", "backends", "hook_postDeploy", "hook_prePromote", "switch", "routed", "hook_postPromote", "review100", "drain"}
	if !slices.Equal(ids, wantIDs) {
		t.Fatalf("step order = %v, want %v", ids, wantIDs)
	}
	// 4. Bootstrap honors RunOnBootstrap and skips prePromote unconditionally.
	bootApp := hookTestBGApp(&v.ReleaseHooks{
		PreDeploy:    &v.HookSpec{Template: "h1", RunOnBootstrap: true},
		PostDeploy:   &v.HookSpec{Template: "h2", RunOnBootstrap: false},
		PrePromote:   &v.HookSpec{Template: "h3"},
		PostPromote:  &v.HookSpec{Template: "h4", TimeoutSeconds: 30, RunOnBootstrap: true},
		PostRollback: &v.HookSpec{Template: "h5"},
	})
	pBoot, err := ApplicationPlan(bootApp, bootApp.Versions[0], bootApp.Slots[0], true, false)
	if err != nil {
		t.Fatal(err)
	}
	ids = ids[:0]
	for _, s := range pBoot.Steps {
		ids = append(ids, s.ID)
	}
	wantBoot := []string{"hook_preDeploy", "candidate", "ready", "switch", "routed", "hook_postPromote", "review100"}
	if !slices.Equal(ids, wantBoot) {
		t.Fatalf("bootstrap step order = %v, want %v", ids, wantBoot)
	}
	bootApp.Hooks.PostDeploy.RunOnBootstrap = true
	pBoot, err = ApplicationPlan(bootApp, bootApp.Versions[0], bootApp.Slots[0], true, false)
	if err != nil {
		t.Fatal(err)
	}
	preview, ready, post := Index(pBoot, "previewService"), Index(pBoot, "backends"), Index(pBoot, "hook_postDeploy")
	if preview < 0 || ready <= preview || post <= ready || post >= Index(pBoot, "switch") ||
		pBoot.Steps[preview].Action.Track != bootApp.Slots[0].Track || pBoot.Steps[ready].Action.Name != bootApp.PreviewService {
		t.Fatalf("bootstrap hook must see ready candidate backends before cutover: %+v", pBoot.Steps)
	}

	// 5. Validation failures.
	badCases := []struct {
		name string
		edit func(*v.Application)
	}{
		{"postPromote-timeout-equals-decision", func(a *v.Application) {
			a.Risk.DecisionTimeoutSeconds = 60
			a.Hooks = &v.ReleaseHooks{PostPromote: &v.HookSpec{Template: "h", TimeoutSeconds: 60}}
		}},
		{"postPromote-default-timeout-ge-decision", func(a *v.Application) {
			a.Risk.DecisionTimeoutSeconds = 60
			a.Hooks = &v.ReleaseHooks{PostPromote: &v.HookSpec{Template: "h"}} // defaults to 60 >= 60
		}},
		{"prePromote-runOnBootstrap", func(a *v.Application) {
			a.Hooks = &v.ReleaseHooks{PrePromote: &v.HookSpec{Template: "h", RunOnBootstrap: true}}
		}},
		{"postRollback-runOnBootstrap", func(a *v.Application) {
			a.Hooks = &v.ReleaseHooks{PostRollback: &v.HookSpec{Template: "h", RunOnBootstrap: true}}
		}},
		{"preDeploy-invalid-onFailure", func(a *v.Application) {
			a.Hooks = &v.ReleaseHooks{PreDeploy: &v.HookSpec{Template: "h", OnFailure: "review"}}
		}},
		{"postPromote-invalid-onInconclusive", func(a *v.Application) {
			a.Hooks = &v.ReleaseHooks{PostPromote: &v.HookSpec{Template: "h", OnInconclusive: "block"}}
		}},
		{"postRollback-invalid-onTimeout", func(a *v.Application) {
			a.Hooks = &v.ReleaseHooks{PostRollback: &v.HookSpec{Template: "h", OnTimeout: "pause"}}
		}},
		{"timeout-too-small", func(a *v.Application) {
			a.Hooks = &v.ReleaseHooks{PreDeploy: &v.HookSpec{Template: "h", TimeoutSeconds: 4}}
		}},
		{"timeout-too-large", func(a *v.Application) {
			a.Hooks = &v.ReleaseHooks{PreDeploy: &v.HookSpec{Template: "h", TimeoutSeconds: 3601}}
		}},
		{"bad-template-name", func(a *v.Application) {
			a.Hooks = &v.ReleaseHooks{PreDeploy: &v.HookSpec{Template: "BAD_NAME"}}
		}},
	}
	for _, tc := range badCases {
		app := hookTestBGApp(nil)
		tc.edit(&app)
		if err := Application(app); err == nil {
			t.Errorf("%s: expected Application() to reject invalid hooks", tc.name)
		}
	}
}

func TestHookSettledAndCutoverDeadlineAnchor(t *testing.T) {
	t0 := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)
	app := hookTestBGApp(&v.ReleaseHooks{
		PostPromote: &v.HookSpec{Template: "reg-check", TimeoutSeconds: 40, OnFailure: "review"},
	})
	app.Risk.DecisionTimeoutSeconds = 120
	plan, err := ApplicationPlan(app, app.Versions[1], app.Slots[1], false, false)
	if err != nil {
		t.Fatal(err)
	}
	r := &v.Run{
		ID:       "run-settled",
		Target:   app.Target,
		Subject:  "agent",
		State:    v.Running,
		Revision: 1,
		Plan:     plan,
		Control:  v.Control{Mode: v.Managed, Epoch: 1, Holder: "agent"},
		Release: &v.ReleaseRecord{
			Strategy: "blueGreen",
			Risk:     app.Risk,
			Stable:   &v.VersionRef{Version: "v1", RunID: "r0"},
		},
	}
	// Complete steps up through routed at t0.
	for _, s := range plan.Steps {
		if s.ID == "hook_postPromote" {
			break
		}
		a := Start(r, s, 1, 1, 1, "agent", t0)
		a.State, a.EndedAt = v.Succeeded, &t0
		r.Steps = append(r.Steps, a)
	}
	lookup := func(a *v.Attempt) v.Step { return plan.Steps[Index(plan, a.StepID)] }
	cutDL := t0.Add(120 * time.Second)

	// Start hook_postPromote at t0+10s -> deadline = min(t0+50s, t0+120s) = t0+50s.
	if !Advance(r, t0.Add(10*time.Second), lookup) {
		t.Fatal("Advance did not start hook_postPromote")
	}
	pp := Latest(r, "hook_postPromote")
	if pp == nil || pp.Deadline == nil || !pp.Deadline.Equal(t0.Add(50*time.Second)) {
		t.Fatalf("unexpected hook_postPromote deadline: %+v", pp)
	}
	// Simulate pause/resume at t0+100s -> deadline MUST be clamped to cutDL (t0+120s), NOT t0+140s!
	pp.State = v.Ready
	if !Advance(r, t0.Add(100*time.Second), lookup) {
		t.Fatal("Advance did not resume Ready hook_postPromote")
	}
	if !pp.Deadline.Equal(cutDL) {
		t.Fatalf("hook_postPromote deadline = %v, want clamped %v", pp.Deadline, cutDL)
	}
	// Mark hook_postPromote Failed with OnFailure="review" at t0+105s.
	pp.State, pp.Code, pp.OnFailure = v.Failed, "HOOK_FAILED", "review"
	Finish(pp, lookup(pp), t0.Add(105*time.Second))

	if !Settled(lookup(pp), pp) {
		t.Fatal("Settled must be true for Failed postPromote with OnFailure=review")
	}
	// Advance must start review100 with Deadline == cutDL (NOT t0+105+120)!
	if !Advance(r, t0.Add(105*time.Second), lookup) {
		t.Fatal("Advance did not advance past review-failed hook_postPromote to review100")
	}
	rev := Latest(r, "review100")
	if rev == nil || rev.State != v.Waiting || rev.Deadline == nil || !rev.Deadline.Equal(cutDL) {
		t.Fatalf("review100 = %+v, want Waiting with anchored cutoverDL %v", rev, cutDL)
	}
	// CheckResume allows resuming at review100 and rejects re-resuming settled hook_postPromote.
	if err := CheckResume(r, &v.Position{StepID: "review100", Iteration: 1}); err != nil {
		t.Fatalf("CheckResume rejected review100 after settled hook_postPromote: %v", err)
	}
	if err := CheckResume(r, &v.Position{StepID: "hook_postPromote", Iteration: 1}); err == nil {
		t.Fatal("CheckResume should reject already-settled hook_postPromote")
	}
}
