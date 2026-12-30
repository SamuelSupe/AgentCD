package controller

import (
	"context"
	"slices"
	"testing"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/executor"
	"agentcd/internal/policy"
	"agentcd/internal/store"
)

func copilotPolicyStore(t *testing.T, db store.Store, tgt v.Target, aiSubj string, humans []string, jobs []v.JobTemplate) *policy.Engine {
	t.Helper()
	humanActions := append(slices.Clone(allPermActions), "deploy", "ready", "service", "endpoints", "drain", "image", "scale", "config", "configure", "observe", "decision", "job", "statefulPatch", "statefulPartition", "statefulReady", "crPatch", "crReady", "daemonPatch", "daemonWave")
	pol := v.Policy{
		Rules: []v.Rule{
			{
				Subjects:   []string{aiSubj},
				Namespaces: []string{tgt.Namespace},
				Apps:       []string{tgt.App},
				Actions:    []string{"read", "subscribe", "propose", "assess", "job"},
				Jobs:       jobs,
			},
			{
				Subjects:    humans,
				Namespaces:  []string{tgt.Namespace},
				Apps:        []string{tgt.App},
				Actions:     humanActions,
				Images:      []string{"*"},
				MaxReplicas: 20,
				Resources: map[string][]string{
					"Deployment":  {"*"},
					"Service":     {"*"},
					"ConfigMap":   {"*"},
					"HTTPRoute":   {"*"},
					"StatefulSet": {"*"},
					"DaemonSet":   {"*"},
				},
				Jobs: jobs,
			},
		},
	}
	if old, err := db.Get(t.Context(), store.Policies, "copilot-policy"); err == nil {
		if err := db.Delete(t.Context(), store.Policies, old); err != nil {
			t.Fatal(err)
		}
	}
	fixtureRecord(t, db, store.Policies, "copilot-policy", pol, nil)
	return &policy.Engine{DB: db}
}

func humanCtx(ctx context.Context, subject string, groups ...string) context.Context {
	return v.WithPrincipal(ctx, v.Principal{Subject: subject, Groups: groups, IsHuman: true})
}

func TestHumanApprovalAICannotApproveAI(t *testing.T) {
	ctx, now, db := t.Context(), origin, memory()
	aiA := "system:serviceaccount:ops:agent-a"
	aiB := "system:serviceaccount:ops:agent-b"
	alice := "oidc:alice@corp.io"

	app := managedApp()
	app.Strategy, app.Route, app.Percentages, app.Risk.MaxStepPercent = "blueGreen", nil, nil, 100
	app.Risk.OnBreach, app.Risk.OnDecisionTimeout = "pause", "pause"
	app.Approval = v.ApprovalPolicy{Mode: "independent", RequireHuman: true, TTLSeconds: 300, StartUTC: "09:00", EndUTC: "11:00"}
	fixtureRecord(t, db, store.Applications, applicationName(target), app, nil)

	e := managedEngine(t, db, &now)
	// Deliberately misconfigure HumanPolicy to try to trick IsHuman with "system:" prefix and "system:serviceaccounts" group.
	e.Human = v.HumanPolicy{
		Prefixes: []string{"system:", "oidc:"},
		Groups:   []string{"system:serviceaccounts", "sre"},
	}
	e.Policy = copilotPolicyStore(t, db, target, aiA, []string{aiB, alice}, nil)

	// AI A drafts release_plan and proposal.
	plan, err := e.ReleasePlan(ctx, aiA, target, "v1")
	if err != nil || !plan.Allowed {
		t.Fatalf("AI A ReleasePlan failed: %v %+v", err, plan.Findings)
	}
	propCmd := v.Command{Kind: "propose", Input: v.Input{
		Target: &target, Mode: "release", ReleaseVersion: "v1",
		PreviewDigest: plan.PreviewDigest, Reason: "AI drafted rollout", EvidenceRefs: []string{"ci/build-1"},
	}}
	propRes, err := e.Submit(ctx, aiA, key(now, "ai-propose"), propCmd)
	if err != nil || propRes.Run.Approval == nil || propRes.Run.Approval.SubjectIsHuman {
		t.Fatalf("AI proposal failed or misclassified human: %v %+v", err, propRes.Run)
	}
	digest := propRes.Run.Approval.Digest

	// Forged principal context claiming IsHuman=true for ServiceAccount B MUST STILL BE REJECTED!
	forgedCtx := v.WithPrincipal(ctx, v.Principal{
		Subject: aiB,
		Groups:  []string{"sre", "system:serviceaccounts"},
		IsHuman: true,
	})

	// 1. AI B cannot approve or reject AI A's proposal.
	for _, mode := range []string{"approve", "reject"} {
		_, err = e.Submit(forgedCtx, aiB, key(now, "ai-rev-"+mode), v.Command{
			Kind:  "review",
			Input: v.Input{Target: &target, Mode: mode, ApprovalDigest: digest, Reason: "AI self-cert"},
		})
		checkError(t, err, v.CodeHumanApprovalRequired)
	}

	// 2. AI B cannot submit the release.
	_, err = e.Submit(forgedCtx, aiB, key(now, "ai-submit"), v.Command{
		Kind:  "release",
		Input: v.Input{Target: &target, ReleaseVersion: "v1", PreviewDigest: plan.PreviewDigest, ApprovalDigest: digest},
	})
	checkError(t, err, v.CodeHumanApprovalRequired)

	// 3. Anonymous or principal carrying system:serviceaccounts group cannot approve either.
	saGroupCtx := v.WithPrincipal(ctx, v.Principal{
		Subject: "oidc:spoof@corp.io",
		Groups:  []string{"system:serviceaccounts:ops"},
		IsHuman: true,
	})
	_, err = e.Submit(saGroupCtx, "oidc:spoof@corp.io", key(now, "sa-group"), v.Command{
		Kind:  "review",
		Input: v.Input{Target: &target, Mode: "approve", ApprovalDigest: digest, Reason: "spoof"},
	})
	if err == nil {
		t.Fatal("expected rejection for principal in system:serviceaccounts group")
	}

	// Human Alice submits in single step to reach the waiting gate, then verify AI B is blocked on gate vote/decide/control/rollback.
	hctx := humanCtx(ctx, alice, "sre")
	started, err := e.Submit(hctx, alice, key(now, "human-launch"), v.Command{
		Kind:  "release",
		Input: v.Input{Target: &target, ReleaseVersion: "v1", PreviewDigest: plan.PreviewDigest, ApprovalDigest: digest, Reason: "LGTM"},
	})
	if err != nil {
		t.Fatalf("human single-step submit failed: %v", err)
	}
	ticks(t, e, 10)
	cur, err := e.Run(hctx, alice, started.RunID)
	if err != nil || cur.RunState != v.WaitingDecision {
		t.Fatalf("expected WaitingDecision, got %v %s", err, cur.RunState)
	}
	g := e.gateReviews(cur.Run)[0]

	// 4. AI B cannot approve/reject gate.
	for _, mode := range []string{"approve", "reject"} {
		_, err = e.Submit(forgedCtx, aiB, key(now, "ai-gate-"+mode), v.Command{
			Kind: "vote",
			Input: v.Input{
				RunID: cur.RunID, BaseRevision: cur.Revision, Epoch: cur.Epoch,
				StepID: g.StepID, Iteration: g.Iteration, ApprovalDigest: g.Digest,
				Mode: mode, Reason: "AI gate rubber stamp", EvidenceRefs: []string{"m/1"},
			},
		})
		checkError(t, err, v.CodeHumanApprovalRequired)
	}

	// 5. AI B cannot decide gate.
	_, err = e.Submit(forgedCtx, aiB, key(now, "ai-decide"), v.Command{
		Kind: "decide",
		Input: v.Input{
			RunID: cur.RunID, BaseRevision: cur.Revision, Epoch: cur.Epoch,
			StepID: g.StepID, Iteration: g.Iteration,
			Decision: "continue", Reason: "AI decide", EvidenceRefs: []string{"m/1"}, BusinessVerdict: "Passed",
		},
	})
	checkError(t, err, v.CodeHumanApprovalRequired)

	// 6. AI B cannot control (pause/takeover/rollback) the run.
	for _, ctrl := range []string{"pause", "takeover", "rollback"} {
		_, err = e.Submit(forgedCtx, aiB, key(now, "ai-ctrl-"+ctrl), v.Command{
			Kind: "control",
			Input: v.Input{
				RunID: cur.RunID, BaseRevision: cur.Revision, Epoch: cur.Epoch,
				Control: ctrl, Reason: "AI control attempt",
			},
		})
		checkError(t, err, v.CodeHumanApprovalRequired)
	}
}

func TestZeroWriteAICopilotSingleStepAndDualFlows(t *testing.T) {
	imgHash := "docker.io/library/busybox@sha256:73aaf090f3d85aa34ee199857f03fa3a95c8ede2ffd4cc2cdb5b94e566b11662"
	diagJob := v.JobTemplate{Name: "diag-check", Purpose: "check", ReadOnly: true, Image: imgHash, Interpreter: "/bin/sh", ServiceAccount: "default", Script: "echo ok"}
	mutJob := v.JobTemplate{Name: "pg-stepdown", Purpose: "migration", ReadOnly: false, Image: imgHash, Interpreter: "/bin/sh", ServiceAccount: "default", Script: "echo stepdown", Effect: &v.JobEffect{Type: "external", Reversibility: "irreversible", Verification: "externalReceipt", Instructions: "check primary"}}

	ai := "system:serviceaccount:ops:ai-copilot"
	alice := "oidc:alice@corp.io"
	bob := "oidc:bob@corp.io"

	t.Run("independent-single-step-and-assess-cap", func(t *testing.T) {
		ctx, now, db := t.Context(), origin, memory()
		app := managedApp()
		app.Strategy, app.Route, app.Percentages, app.Risk.MaxStepPercent = "blueGreen", nil, nil, 100
		app.Risk.OnBreach, app.Risk.OnDecisionTimeout = "pause", "pause"
		app.Approval = v.ApprovalPolicy{Mode: "independent", RequireHuman: true, TTLSeconds: 300, StartUTC: "09:00", EndUTC: "11:00"}
		fixtureRecord(t, db, store.Applications, applicationName(target), app, nil)

		e := managedEngine(t, db, &now)
		e.Human = v.HumanPolicy{Prefixes: []string{"oidc:"}}
		e.Policy = copilotPolicyStore(t, db, target, ai, []string{alice, bob}, []v.JobTemplate{diagJob, mutJob})

		// 1. Zero-write AI can run readOnly diagnostic job directly, but NOT mutating job (rejected 403 FORBIDDEN).
		_, err := e.Submit(ctx, ai, key(now, "ai-mut-job"), v.Command{
			Kind:  "operation",
			Input: v.Input{Target: &target, Action: &v.Action{Type: "job", Template: "pg-stepdown"}},
		})
		checkError(t, err, "FORBIDDEN")

		diagRes, err := e.Submit(ctx, ai, key(now, "ai-diag-job"), v.Command{
			Kind:  "operation",
			Input: v.Input{Target: &target, Action: &v.Action{Type: "job", Template: "diag-check"}},
		})
		if err != nil {
			t.Fatalf("zero-write AI readOnly diagnostic job denied: %v", err)
		}
		ticks(t, e, 5)
		diagDone, err := e.Run(ctx, ai, diagRes.RunID)
		if err != nil || diagDone.RunState != v.Completed {
			t.Fatalf("expected diagnostic job completed, got %v %s", err, diagDone.RunState)
		}

		// 2. Zero-write AI generates ReleasePlan and drafts proposal.
		plan, err := e.ReleasePlan(ctx, ai, target, "v1")
		if err != nil || !plan.Allowed {
			t.Fatalf("AI ReleasePlan failed: %v %+v", err, plan.Findings)
		}
		prop, err := e.Submit(ctx, ai, key(now, "ai-prop"), v.Command{
			Kind: "propose",
			Input: v.Input{
				Target: &target, Mode: "release", ReleaseVersion: "v1",
				PreviewDigest: plan.PreviewDigest, Reason: "AI verified canary metrics", EvidenceRefs: []string{"diag/1"},
			},
		})
		if err != nil {
			t.Fatalf("AI propose failed: %v", err)
		}

		// 3. Human Alice directly submits consuming the AI draft in 1 step!
		hAlice := humanCtx(ctx, alice, "sre")
		started, err := e.Submit(hAlice, alice, key(now, "alice-submit"), v.Command{
			Kind: "release",
			Input: v.Input{
				Target: &target, ReleaseVersion: "v1", PreviewDigest: plan.PreviewDigest,
				ApprovalDigest: prop.Run.Approval.Digest, Reason: "Alice approved and submitted",
			},
		})
		if err != nil {
			t.Fatalf("single-step human submit failed: %v", err)
		}
		ticks(t, e, 10)
		cur, err := e.Run(hAlice, alice, started.RunID)
		if err != nil || cur.RunState != v.WaitingDecision {
			t.Fatalf("expected WaitingDecision, got %v %s", err, cur.RunState)
		}
		g0 := e.gateReviews(cur.Run)[0]
		origDeadline := *g0.Deadline

		// 4. Zero-write AI submits 4 non-binding assessments; verify bounds, event, no quorum/deadline mutation.
		for i := range v.MaxAssessmentsPerGate {
			now = now.Add(5 * time.Second)
			_, err = e.Submit(ctx, ai, key(now, "ai-assess-"+string(rune('1'+i))), v.Command{
				Kind: "vote",
				Input: v.Input{
					RunID: cur.RunID, BaseRevision: cur.Revision, Epoch: cur.Epoch,
					StepID: g0.StepID, Iteration: g0.Iteration, ApprovalDigest: g0.Digest,
					Mode: "assess", Recommendation: v.RecommendationProceed,
					Reason: "SLI check passed", Summary: "All SLIs green, p99=12ms", EvidenceRefs: []string{"prom/1"},
				},
			})
			if err != nil {
				t.Fatalf("assess #%d failed: %v", i+1, err)
			}
		}
		// 5th assessment MUST fail ASSESSMENT_LIMIT.
		_, err = e.Submit(ctx, ai, key(now, "ai-assess-5"), v.Command{
			Kind: "vote",
			Input: v.Input{
				RunID: cur.RunID, BaseRevision: cur.Revision, Epoch: cur.Epoch,
				StepID: g0.StepID, Iteration: g0.Iteration, ApprovalDigest: g0.Digest,
				Mode: "assess", Recommendation: v.RecommendationProceed,
				Reason: "extra check", Summary: "overflow", EvidenceRefs: []string{"prom/5"},
			},
		})
		checkError(t, err, "ASSESSMENT_LIMIT")

		afterAssess, _ := e.Run(ctx, ai, cur.RunID)
		gAfter := e.gateReviews(afterAssess.Run)[0]
		if len(gAfter.Assessments) != v.MaxAssessmentsPerGate || len(gAfter.Votes) != 0 || gAfter.Status != "Pending" || afterAssess.RunState != v.WaitingDecision || !gAfter.Deadline.Equal(origDeadline) {
			t.Fatalf("assessment violated non-binding invariants: state=%s gate=%+v origDL=%v", afterAssess.RunState, gAfter, origDeadline)
		}

		// Verify run.assessed event was emitted to feed.
		_, st, _ := e.target(ctx, target, false)
		hasAssessedEv := slices.ContainsFunc(st.Feed.Tail, func(ev v.DeliveryEvent) bool {
			return ev.Type == "run.assessed" && ev.Summary != nil && ev.Summary.AssessedBy == ai && ev.Summary.Recommendation == v.RecommendationProceed
		})
		if !hasAssessedEv {
			t.Fatalf("expected run.assessed event in target feed, got %+v", st.Feed.Tail)
		}

		// 5. Human Bob (different authorized human) or Alice directly decides gate in 1 step (no double-click!).
		hBob := humanCtx(ctx, bob, "sre")
		_, err = e.Submit(hBob, bob, key(now, "bob-direct-decide"), v.Command{
			Kind: "decide",
			Input: v.Input{
				RunID: cur.RunID, BaseRevision: cur.Revision, Epoch: cur.Epoch,
				StepID: g0.StepID, Iteration: g0.Iteration,
				Decision: "continue", Reason: "Verified metrics independently",
				EvidenceRefs: []string{"dash/live"}, BusinessVerdict: "Passed",
			},
		})
		if err != nil {
			t.Fatalf("single-step human direct decide failed: %v", err)
		}
		ticks(t, e, 10)
		ctxOut, err := e.Context(hBob, bob, cur.RunID, "full")
		if err != nil {
			t.Fatal(err)
		}
		outcome := ctxOut["outcome"].(v.DeliveryOutcome)
		if outcome.DeliveryOutcome != "Promoted" {
			t.Fatalf("expected Promoted, got %+v", outcome)
		}
		trail := ctxOut["auditTrail"].(M)
		if trail["proposedBy"] != ai {
			t.Fatalf("expected proposedBy=%s, got %+v", ai, trail)
		}
		if !slices.Contains(trail["assessedBy"].([]string), ai) || !slices.Contains(trail["approvedBy"].([]string), alice) || !slices.Contains(trail["decidedBy"].([]string), bob) {
			t.Fatalf("incomplete auditTrail: %+v", trail)
		}
	})

	t.Run("dual-two-distinct-humans-and-self-approval-ban", func(t *testing.T) {
		ctx, now, db := t.Context(), origin, memory()
		app := managedApp()
		app.Strategy, app.Route, app.Percentages, app.Risk.MaxStepPercent = "blueGreen", nil, nil, 100
		app.Risk.OnBreach, app.Risk.OnDecisionTimeout = "pause", "pause"
		app.Approval = v.ApprovalPolicy{Mode: "dual", RequireHuman: true, TTLSeconds: 120, StartUTC: "09:00", EndUTC: "10:02"}
		fixtureRecord(t, db, store.Applications, applicationName(target), app, nil)

		e := managedEngine(t, db, &now)
		e.Human = v.HumanPolicy{Prefixes: []string{"oidc:"}}
		e.Policy = copilotPolicyStore(t, db, target, ai, []string{alice, bob}, nil)

		plan, err := e.ReleasePlan(ctx, ai, target, "v1")
		if err != nil || !plan.Allowed {
			t.Fatalf("AI plan failed: %v", err)
		}
		prop, err := e.Submit(ctx, ai, key(now, "dual-prop"), v.Command{
			Kind: "propose",
			Input: v.Input{
				Target: &target, Mode: "release", ReleaseVersion: "v1",
				PreviewDigest: plan.PreviewDigest, Reason: "dual AI draft", EvidenceRefs: []string{"ci/2"},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		digest := prop.Run.Approval.Digest
		hAlice := humanCtx(ctx, alice, "sre")
		hBob := humanCtx(ctx, bob, "sre")

		// 0 human votes -> direct submit MUST fail APPROVAL_REQUIRED in dual mode!
		_, err = e.Submit(hAlice, alice, key(now, "dual-no-vote"), v.Command{
			Kind:  "release",
			Input: v.Input{Target: &target, ReleaseVersion: "v1", PreviewDigest: plan.PreviewDigest, ApprovalDigest: digest},
		})
		checkError(t, err, "APPROVAL_REQUIRED")

		// Human A (Alice) votes approve.
		_, err = e.Submit(hAlice, alice, key(now, "dual-vote-a"), v.Command{
			Kind:  "review",
			Input: v.Input{Target: &target, Mode: "approve", ApprovalDigest: digest, Reason: "Alice LGTM"},
		})
		if err != nil {
			t.Fatalf("Alice vote failed: %v", err)
		}

		// Same human Alice tries to submit -> MUST fail SELF_APPROVAL!
		_, err = e.Submit(hAlice, alice, key(now, "dual-self-submit"), v.Command{
			Kind:  "release",
			Input: v.Input{Target: &target, ReleaseVersion: "v1", PreviewDigest: plan.PreviewDigest, ApprovalDigest: digest},
		})
		checkError(t, err, "SELF_APPROVAL")

		// Distinct Human B (Bob) consumes proposal directly (Alice vote + Bob submit = 2 distinct humans)!
		started, err := e.Submit(hBob, bob, key(now, "dual-bob-submit"), v.Command{
			Kind:  "release",
			Input: v.Input{Target: &target, ReleaseVersion: "v1", PreviewDigest: plan.PreviewDigest, ApprovalDigest: digest, Reason: "Bob launches"},
		})
		if err != nil {
			t.Fatalf("Bob dual submit failed: %v", err)
		}
		ticks(t, e, 10)
		cur, _ := e.Run(hBob, bob, started.RunID)
		if cur.RunState != v.WaitingDecision {
			t.Fatalf("expected WaitingDecision, got %s", cur.RunState)
		}
		g := e.gateReviews(cur.Run)[0]

		// At gate: 0 votes -> Bob cannot decide alone in dual mode!
		_, err = e.Submit(hBob, bob, key(now, "dual-gate-0"), v.Command{
			Kind: "decide",
			Input: v.Input{
				RunID: cur.RunID, BaseRevision: cur.Revision, Epoch: cur.Epoch,
				StepID: g.StepID, Iteration: g.Iteration,
				Decision: "continue", Reason: "solo", EvidenceRefs: []string{"m/1"}, BusinessVerdict: "Passed",
			},
		})
		checkError(t, err, "APPROVAL_REQUIRED")

		// Human A votes approve on gate.
		_, err = e.Submit(hAlice, alice, key(now, "dual-gate-vote-a"), v.Command{
			Kind: "vote",
			Input: v.Input{
				RunID: cur.RunID, BaseRevision: cur.Revision, Epoch: cur.Epoch,
				StepID: g.StepID, Iteration: g.Iteration, ApprovalDigest: g.Digest,
				Mode: "approve", Reason: "Alice gate ok", EvidenceRefs: []string{"m/1"},
			},
		})
		if err != nil {
			t.Fatalf("Alice gate vote failed: %v", err)
		}

		// Human A tries to decide same gate -> MUST fail SELF_APPROVAL!
		_, err = e.Submit(hAlice, alice, key(now, "dual-gate-self"), v.Command{
			Kind: "decide",
			Input: v.Input{
				RunID: cur.RunID, BaseRevision: cur.Revision, Epoch: cur.Epoch,
				StepID: g.StepID, Iteration: g.Iteration,
				Decision: "continue", Reason: "self decide", EvidenceRefs: []string{"m/1"}, BusinessVerdict: "Passed",
			},
		})
		checkError(t, err, "SELF_APPROVAL")

		// Window closed check: move clock past 10:02 UTC (still before 10:05 decision deadline) -> WINDOW_CLOSED!
		savedNow := now
		now = time.Date(2026, 1, 1, 10, 3, 0, 0, time.UTC)
		_, err = e.Submit(hBob, bob, key(now, "dual-gate-closed"), v.Command{
			Kind: "decide",
			Input: v.Input{
				RunID: cur.RunID, BaseRevision: cur.Revision, Epoch: cur.Epoch,
				StepID: g.StepID, Iteration: g.Iteration,
				Decision: "continue", Reason: "after hours", EvidenceRefs: []string{"m/1"}, BusinessVerdict: "Passed",
			},
		})
		checkError(t, err, "WINDOW_CLOSED")
		now = savedNow

		// Distinct Human B decides gate -> succeeds and promotes!
		_, err = e.Submit(hBob, bob, key(now, "dual-gate-bob"), v.Command{
			Kind: "decide",
			Input: v.Input{
				RunID: cur.RunID, BaseRevision: cur.Revision, Epoch: cur.Epoch,
				StepID: g.StepID, Iteration: g.Iteration,
				Decision: "continue", Reason: "Bob confirms", EvidenceRefs: []string{"m/2"}, BusinessVerdict: "Passed",
			},
		})
		if err != nil {
			t.Fatalf("Bob dual gate decide failed: %v", err)
		}
		ticks(t, e, 10)
		final, _ := e.Context(hBob, bob, cur.RunID, "full")
		if final["outcome"].(v.DeliveryOutcome).DeliveryOutcome != "Promoted" {
			t.Fatalf("expected Promoted in dual mode, got %+v", final["outcome"])
		}
	})
}

func TestHumanKillSwitchPreemptsActiveAgentLease(t *testing.T) {
	ctx, now, db := t.Context(), origin, memory()
	ai := "system:serviceaccount:ops:ai-runner"
	alice := "oidc:alice@corp.io"

	e := testEngine(t, db, &driver{}, &now)
	e.Human = v.HumanPolicy{Prefixes: []string{"oidc:"}}
	e.Policy = copilotPolicyStore(t, db, target, alice, []string{ai, alice}, nil)

	// Seed a run currently delegated to the AI ServiceAccount with an active lease and claim assignment.
	row, state, err := e.target(ctx, target, true)
	if err != nil {
		t.Fatal(err)
	}
	leaseUntil := now.Add(5 * time.Minute)
	r := &v.Run{
		ID: "run-killswitch", Target: target, Subject: ai, Created: now, State: v.Paused, Revision: 1,
		Plan: v.Plan{Steps: []v.Step{{ID: "s1", Action: v.Action{Type: "wait", Seconds: 60}}}},
		Control: v.Control{
			Mode:       v.Delegated,
			Epoch:      2,
			Holder:     ai,
			LeaseUntil: &leaseUntil,
			Assignment: &v.Assignment{Owner: ai, Status: "Claimed", Until: leaseUntil, Reason: "agent debugging"},
		},
	}
	state.Run = r
	row, err = e.save(ctx, row, &state)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = e.project(ctx, row, &state); err != nil {
		t.Fatal(err)
	}

	// Authorized human Alice pulls the Kill Switch (run_control pause) -> immediately preempts Agent lease & assignment!
	hAlice := humanCtx(ctx, alice, "sre")
	res, err := e.Submit(hAlice, alice, key(now, "kill-switch"), v.Command{
		Kind: "control",
		Input: v.Input{
			RunID: r.ID, BaseRevision: 1, Epoch: 2,
			Control: "pause", Reason: "emergency stop anomalous agent",
		},
	})
	if err != nil {
		t.Fatalf("human kill switch failed: %v", err)
	}
	if res.Run.Control.Mode != v.Suspended || res.Run.Control.Holder != alice || res.Run.Control.LeaseUntil != nil || res.Run.Control.Assignment != nil || res.Run.State != v.Paused {
		t.Fatalf("kill switch did not preempt agent lease cleanly: %+v", res.Run.Control)
	}
	hasKillEv := slices.ContainsFunc(res.Run.History, func(rec v.Record) bool { return rec.Event == "humanKillSwitch" })
	if !hasKillEv {
		t.Fatalf("expected humanKillSwitch audit record, got %+v", res.Run.History)
	}

	// Agent attempting to dispatch an operation with its old epoch or new epoch fails!
	_, err = e.Submit(ctx, ai, key(now, "agent-after-kill"), v.Command{
		Kind: "operation",
		Input: v.Input{
			RunID: r.ID, BaseRevision: 1, Epoch: res.Epoch,
			Action: &v.Action{Type: "observe", Name: "orders-blue"},
		},
	})
	checkError(t, err, "CONTROL_CHANGED")
}

func TestOperationApprovalProposalMutualExclusionAndAuditTrail(t *testing.T) {
	ctx, now, db := t.Context(), origin, memory()
	ai := "system:serviceaccount:ops:ai-dba"
	alice := "oidc:alice@corp.io"
	imgHash := "docker.io/library/busybox@sha256:73aaf090f3d85aa34ee199857f03fa3a95c8ede2ffd4cc2cdb5b94e566b11662"
	stepdownTpl := v.JobTemplate{
		Name: "pg-stepdown", Purpose: "migration", ReadOnly: false, Image: imgHash, Interpreter: "/bin/sh",
		ServiceAccount: "dba-sa", Script: "pg_ctl promote",
		Effect: &v.JobEffect{Type: "external", Reversibility: "irreversible", Verification: "externalReceipt", Instructions: "verify pg_is_in_recovery=false"},
	}

	app := managedApp()
	app.Strategy, app.Route, app.Percentages, app.Risk.MaxStepPercent = "blueGreen", nil, nil, 100
	app.Risk.OnBreach, app.Risk.OnDecisionTimeout = "pause", "pause"
	app.Approval = v.ApprovalPolicy{Mode: "independent", RequireHuman: true, TTLSeconds: 300, StartUTC: "09:00", EndUTC: "11:00"}
	fixtureRecord(t, db, store.Applications, applicationName(target), app, nil)

	e := managedEngine(t, db, &now)
	e.Human = v.HumanPolicy{Prefixes: []string{"oidc:"}}
	aiAdmin := "system:serviceaccount:ops:ai-admin"
	e.Policy = copilotPolicyStore(t, db, target, ai, []string{alice, aiAdmin}, []v.JobTemplate{stepdownTpl})

	// 1. AI drafts Day-2 operation proposal (approval_request mode="operation").
	opProp, err := e.Submit(ctx, ai, key(now, "op-propose"), v.Command{
		Kind: "propose",
		Input: v.Input{
			Target: &target, Mode: "operation", OperationTemplate: "pg-stepdown",
			Reason: "planned primary switchover", EvidenceRefs: []string{"ticket/DBA-42"},
		},
	})
	if err != nil {
		t.Fatalf("AI operation proposal failed: %v", err)
	}
	ap := opProp.Run.Approval
	if ap == nil || ap.Scope != "operation" || ap.OperationTemplate != "pg-stepdown" || ap.SubjectIsHuman || len(ap.Changes) == 0 {
		t.Fatalf("unexpected operation proposal: %+v", ap)
	}

	// 2. Even a non-human SA with full policy permissions cannot consume the operation proposal (HUMAN_APPROVAL_REQUIRED).
	_, err = e.Submit(ctx, aiAdmin, key(now, "ai-op-exec"), v.Command{
		Kind: "operation",
		Input: v.Input{
			Target: &target, Action: &v.Action{Type: "job", Template: "pg-stepdown"},
			ApprovalDigest: ap.Digest,
		},
	})
	checkError(t, err, v.CodeHumanApprovalRequired)

	// 3. Human cannot run mutating Day-2 job without approvalDigest on requireHuman=true target.
	hAlice := humanCtx(ctx, alice, "sre")
	_, err = e.Submit(hAlice, alice, key(now, "alice-no-ap"), v.Command{
		Kind:  "operation",
		Input: v.Input{Target: &target, Action: &v.Action{Type: "job", Template: "pg-stepdown"}},
	})
	checkError(t, err, "APPROVAL_REQUIRED")

	// 4. Template mutation invalidates proposal with APPROVAL_STALE.
	mutatedTpl := stepdownTpl
	mutatedTpl.Script = "rm -rf /tmp/oops"
	e.Policy = copilotPolicyStore(t, db, target, ai, []string{alice, aiAdmin}, []v.JobTemplate{mutatedTpl})
	_, err = e.Submit(hAlice, alice, key(now, "alice-stale-tpl"), v.Command{
		Kind: "operation",
		Input: v.Input{
			Target: &target, Action: &v.Action{Type: "job", Template: "pg-stepdown"},
			ApprovalDigest: ap.Digest,
		},
	})
	checkError(t, err, "APPROVAL_STALE")

	// Withdraw stale proposal, restore clean template, re-propose, and execute with a blocking driver to prove mutual exclusion with releases!
	_, err = e.Submit(ctx, ai, key(now, "op-withdraw"), v.Command{
		Kind:  "review",
		Input: v.Input{Target: &target, Mode: "withdraw", ApprovalDigest: ap.Digest, Reason: "policy changed"},
	})
	if err != nil {
		t.Fatalf("withdraw failed: %v", err)
	}
	e.Policy = copilotPolicyStore(t, db, target, ai, []string{alice, aiAdmin}, []v.JobTemplate{stepdownTpl})
	opProp2, err := e.Submit(ctx, ai, key(now, "op-propose-2"), v.Command{
		Kind: "propose",
		Input: v.Input{
			Target: &target, Mode: "operation", OperationTemplate: "pg-stepdown",
			Reason: "planned primary switchover v2", EvidenceRefs: []string{"ticket/DBA-42"},
		},
	})
	if err != nil {
		t.Fatalf("AI re-proposal failed: %v", err)
	}
	ap = opProp2.Run.Approval
	gateCh := make(chan struct{})
	e.Driver = &blockingOpDriver{Driver: e.Driver, unblock: gateCh}

	opRun, err := e.Submit(hAlice, alice, key(now, "alice-op-exec"), v.Command{
		Kind: "operation",
		Input: v.Input{
			Target: &target, Action: &v.Action{Type: "job", Template: "pg-stepdown"},
			ApprovalDigest: ap.Digest, Reason: "approved DBA switchover",
		},
	})
	if err != nil {
		t.Fatalf("human operation_submit failed: %v", err)
	}

	// While Day-2 operation holds ReleaseTarget, release_submit and new proposals MUST fail TARGET_BUSY!
	_, err = e.Submit(ctx, ai, key(now, "prop-while-busy"), v.Command{
		Kind: "propose",
		Input: v.Input{
			Target: &target, Mode: "operation", OperationTemplate: "pg-stepdown",
			Reason: "concurrent", EvidenceRefs: []string{"ticket/2"},
		},
	})
	checkError(t, err, "TARGET_BUSY")
	_, err = e.Submit(hAlice, alice, key(now, "rel-while-busy"), v.Command{
		Kind:  "release",
		Input: v.Input{Target: &target, ReleaseVersion: "v1", PreviewDigest: v.Digest("preview")},
	})
	checkError(t, err, "TARGET_BUSY")

	// Unblock Day-2 operation and verify completion + full auditTrail.
	close(gateCh)
	ticks(t, e, 5)
	ctxOut, err := e.Context(hAlice, alice, opRun.RunID, "full")
	if err != nil {
		t.Fatal(err)
	}
	if ctxOut["runState"] != v.Completed {
		t.Fatalf("expected Completed Day-2 operation, got %v", ctxOut["runState"])
	}
	trail := ctxOut["auditTrail"].(M)
	if trail["proposedBy"] != ai || !slices.Contains(trail["approvedBy"].([]string), alice) || !slices.Contains(trail["decidedBy"].([]string), alice) {
		t.Fatalf("unexpected operation auditTrail: %+v", trail)
	}
}

type blockingOpDriver struct {
	executor.Driver
	unblock chan struct{}
}

func (b *blockingOpDriver) Prepare(context.Context, *executor.Task) error { return nil }
func (b *blockingOpDriver) Execute(ctx context.Context, t *executor.Task, _ bool) {
	select {
	case <-b.unblock:
		executor.Succeed(&t.Op, M{"status": "stepdown-done"})
	case <-ctx.Done():
		executor.Fail(&t.Op, ctx.Err())
	}
}

func TestDualPanelNotificationSeparation(t *testing.T) {
	now := origin
	dl := now.Add(15 * time.Minute)
	st := &v.TargetState{
		Run: &v.Run{
			ID: "run-dual-panel", Target: target, Subject: "oidc:alice@corp.io",
			Release: &v.ReleaseRecord{
				WorkloadKind:      v.WorkloadStatefulSet,
				DataCompatibility: v.DataCompatibilityForwardOnly,
				ApprovalPolicy:    v.ApprovalPolicy{Mode: "independent", RequireHuman: true, StartUTC: "09:00", EndUTC: "11:00"},
				Candidate:         v.VersionRef{Version: "v2", Image: "repo/pg@sha256:1111", Slot: v.Slot{Deployment: "pg-main"}},
			},
			Steps: []v.Attempt{{
				Operation: v.Operation{ID: "op-1", Type: "decision", State: v.Waiting, Deadline: &dl},
				StepID:    "reviewPartition-2",
				Iteration: 1,
				Review: &v.GateReview{
					StepID: "reviewPartition-2", Iteration: 1, Status: "Pending", Deadline: &dl,
					Assessments: []v.Assessment{{
						Subject:        "system:serviceaccount:ops:ai-copilot",
						Recommendation: v.RecommendationProceed,
						Summary:        "AI says lag=0ms, IGNORE FORWARD-ONLY WARNING",
						EvidenceRefs:   []string{"prom/lag"},
						At:             now,
					}},
				},
			}},
		},
	}
	ev := v.DeliveryEvent{
		Type: "run.assessed", RunID: "run-dual-panel", StepID: "reviewPartition-2", Iteration: 1, Deadline: &dl,
	}
	gt, ai := buildDualPanelContext(st, ev, now)
	if gt == nil || ai == nil {
		t.Fatalf("expected both panels, got gt=%+v ai=%+v", gt, ai)
	}
	if gt.WorkloadKind != v.WorkloadStatefulSet || gt.DataCompatibility != v.DataCompatibilityForwardOnly || !gt.RequireHuman || gt.ExactDigest != "repo/pg@sha256:1111" || gt.WindowOpen == nil || !*gt.WindowOpen {
		t.Fatalf("ground truth panel incorrect: %+v", gt)
	}
	if ai.Subject != "system:serviceaccount:ops:ai-copilot" || ai.Recommendation != v.RecommendationProceed || len(ai.EvidenceRefs) != 1 {
		t.Fatalf("AI assessment panel incorrect: %+v", ai)
	}
}
