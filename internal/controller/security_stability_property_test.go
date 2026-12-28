package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/executor"
	"agentcd/internal/policy"
	"agentcd/internal/store"
	"agentcd/internal/workflow"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/rest"
)

// --- Shared helpers for security & stability property tests ---

type propSecAccess struct{}

func (propSecAccess) Check(_ context.Context, who string, _ v.Target, _ v.Action) (policy.Grant, error) {
	if who == "" {
		return policy.Grant{}, v.Err(403, "FORBIDDEN", "anonymous")
	}
	return policy.Grant{Version: "prop-v1"}, nil
}

// --- STAB-01: verifyRelease transient vs definitive error classification ---

type propStab01Driver struct {
	appDriver
	mu             sync.Mutex
	verifyErr      error
	checkStableErr error
}

func (d *propStab01Driver) Verify(context.Context, *v.Run) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.verifyErr
}
func (d *propStab01Driver) CheckStable(context.Context, v.Application, v.VersionRef) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.checkStableErr
}
func (d *propStab01Driver) clear() {
	d.mu.Lock()
	d.verifyErr, d.checkStableErr = nil, nil
	d.mu.Unlock()
}

type propStab01DB struct {
	store.Store
	mu        sync.Mutex
	appGetErr error
}

func (db *propStab01DB) Get(ctx context.Context, kind, name string) (store.Record, error) {
	db.mu.Lock()
	err := db.appGetErr
	db.mu.Unlock()
	if kind == store.Applications && err != nil {
		return store.Record{}, err
	}
	return db.Store.Get(ctx, kind, name)
}

func TestPropertySTAB01VerifyReleaseTransientVsDefinitive(t *testing.T) {
	rng := rand.New(rand.NewPCG(0x57ab01a1, 0x0e71f101))
	ctx := t.Context()

	transientErrs := []struct {
		name string
		err  error
	}{
		{"429-k8s", apierrors.NewTooManyRequests("throttled", 1)},
		{"500-k8s", apierrors.NewInternalError(errors.New("apiserver 500"))},
		{"502-k8s", &apierrors.StatusError{ErrStatus: metav1.Status{Code: 502, Message: "bad gateway"}}},
		{"503-k8s", apierrors.NewServiceUnavailable("unavailable")},
		{"504-k8s", apierrors.NewServerTimeout(schema.GroupResource{Resource: "deployments"}, "get", 1)},
		{"net-closed", net.ErrClosed},
		{"io-eof", io.EOF},
		{"inner-deadline", context.DeadlineExceeded},
		{"vErr-503", v.Err(503, "EXECUTOR_UNAVAILABLE", "temporary outage")},
		{"vErr-429", v.Err(429, "RATE_LIMITED", "too many requests")},
	}
	definitiveErrs := []struct {
		name string
		err  error
	}{
		{"409-RESOURCE_DRIFT", v.Err(409, "RESOURCE_DRIFT", "deployment drifted")},
		{"409-APP_STALE", v.Err(409, "APP_STALE", "application definition changed")},
		{"409-GATE_REQUIRED", v.Err(409, "GATE_REQUIRED", "promotion gate missing")},
	}

	const iterations = 90
	for i := range iterations {
		now := origin.Add(time.Duration(i) * time.Minute)
		baseDB := memory()
		db := &propStab01DB{Store: baseDB}
		drv := &propStab01Driver{}
		e := testEngine(t, db, drv, &now)

		isRestore := rng.IntN(2) == 0
		strategy := []string{"blueGreen", "canary"}[rng.IntN(2)]
		onBreach := []string{"rollback", "pause"}[rng.IntN(2)]
		isTransient := i%3 != 2 // 60 transient + 30 definitive cases

		tTarget := v.Target{Namespace: "shop", App: fmt.Sprintf("stab01-%d", i)}
		app := managedApp()
		app.Target = tTarget
		app.Strategy = strategy
		app.Risk.OnBreach = onBreach
		if strategy == "blueGreen" {
			app.Route, app.Percentages, app.Risk.MaxStepPercent = nil, nil, 100
		}
		fixtureRecord(t, baseDB, store.Applications, applicationName(tTarget), app, nil)
		_, appDigest, err := e.appSpec(ctx, tTarget)
		if err != nil {
			t.Fatal(err)
		}
		topoDigest := workflow.Topology(app)

		prior := &v.VersionRef{Version: "v1", RunID: "run-prev", Image: "shop:v1", Replicas: 2, Slot: app.Slots[0]}
		cand := v.VersionRef{Version: "v2", RunID: fmt.Sprintf("run-stab01-%d", i), Image: "shop:v2", Replicas: 3, Slot: app.Slots[1]}

		run := &v.Run{
			ID:      cand.RunID,
			Target:  tTarget,
			Subject: "agent",
			State:   v.Running,
			Control: v.Control{Mode: v.Managed, Holder: "agent", Epoch: 1},
			Release: &v.ReleaseRecord{
				Strategy:          strategy,
				ApplicationDigest: appDigest,
				TopologyDigest:    topoDigest,
				Generation:        1,
				Stable:            prior,
				Candidate:         cand,
				Risk:              workflow.EffectiveRisk(app),
				Result:            "InProgress",
			},
		}

		// Plan with a completed write step (so OnBreach=rollback can actually enter rollback) + completed review100 gate.
		rep := 3
		writeStep := v.Step{ID: "deploy", Action: v.Action{Type: "deploy", Name: app.Slots[1].Deployment, Image: "shop:v2", Replicas: &rep, Port: 8080, Track: app.Slots[1].Track}}
		gateStep := v.Step{ID: "review100", Action: v.Action{Type: "decision"}}
		if err := e.setPlan(ctx, run, v.Plan{Steps: []v.Step{writeStep, gateStep}}, "agent"); err != nil {
			t.Fatal(err)
		}
		ended := now.Add(-time.Second)
		run.Steps = []v.Attempt{
			{
				StepID: "deploy", Revision: 1, Iteration: 1, Number: 1, Actor: "agent",
				Operation: v.Operation{
					ID: "op-deploy", Type: "deploy", State: v.Succeeded, Sent: true, EndedAt: &ended,
					Change: &v.Change{Resource: v.Resource{Kind: "Deployment", Name: app.Slots[1].Deployment}, UID: "dep-uid", After: v.Patch{"image": "shop:v2"}},
				},
			},
			{
				StepID: "review100", Revision: 1, Iteration: 1, Number: 1, Actor: "agent",
				Decision: "continue", DecidedBy: "agent", DecisionReason: "verified", EvidenceRefs: []string{"ev/1"}, BusinessVerdict: "Passed",
				Operation: v.Operation{ID: "op-review", Type: "decision", State: v.Succeeded, EndedAt: &ended},
			},
		}

		if isRestore {
			run.Release.Result = "Restoring"
			run.Restore = &v.Restore{
				StartedAt:  ended,
				Actor:      "agent",
				State:      v.Running,
				Operations: []string{"op-deploy"},
				Cursor:     1, // All undo ops done; next tick completes Restore and triggers verifyRelease.
			}
		}

		appState := &v.ApplicationState{Mode: "active", Generation: 1, Stable: prior, LastRelease: run.ID}
		if isRestore {
			appState.Stable = &cand
		}
		fixtureRecord(t, baseDB, store.Targets, tTarget.ID(), tTarget, v.TargetState{Run: run, Application: appState})

		if isTransient {
			te := transientErrs[rng.IntN(len(transientErrs))]
			injPoint := rng.IntN(3)
			switch injPoint {
			case 0:
				drv.verifyErr = te.err
			case 1:
				drv.checkStableErr = te.err
			case 2:
				db.appGetErr = te.err
			}

			// First tick MUST return a non-nil error and NOT open an Incident or fail Restore.
			terr := e.tick(ctx, tTarget.ID())
			if terr == nil {
				t.Fatalf("case=%d restore=%v strat=%s onBreach=%s inj=%d err=%s: expected transient tick error, got nil",
					i, isRestore, strategy, onBreach, injPoint, te.name)
			}
			_, stAfterErr, gerr := e.target(ctx, tTarget, false)
			if gerr != nil {
				t.Fatal(gerr)
			}
			if stAfterErr.Run.Release.Incident != nil {
				t.Fatalf("STAB-01 violation case=%d restore=%v err=%s: transient error opened Incident: %+v",
					i, isRestore, te.name, stAfterErr.Run.Release.Incident)
			}
			if isRestore && stAfterErr.Run.Restore.State == v.Failed {
				t.Fatalf("STAB-01 violation case=%d err=%s: transient error set Restore.State=Failed", i, te.name)
			}
			if stAfterErr.Application.RecoveryRun != "" {
				t.Fatalf("STAB-01 violation case=%d err=%s: transient error set RecoveryRun=%q", i, te.name, stAfterErr.Application.RecoveryRun)
			}

			// Clear transient error -> subsequent healthy tick MUST promote/restore cleanly with RecoveryRun == "".
			drv.clear()
			db.mu.Lock()
			db.appGetErr = nil
			db.mu.Unlock()
			if herr := e.tick(ctx, tTarget.ID()); herr != nil {
				t.Fatalf("case=%d restore=%v err=%s: healthy retry tick failed: %v", i, isRestore, te.name, herr)
			}
			_, stHealthy, gerr := e.target(ctx, tTarget, false)
			if gerr != nil {
				t.Fatal(gerr)
			}
			if stHealthy.Application.RecoveryRun != "" || stHealthy.Run.Release.Incident != nil || stHealthy.Run.State != v.Completed {
				t.Fatalf("case=%d restore=%v err=%s: unhealthy final state after retry: state=%s recovery=%q incident=%+v",
					i, isRestore, te.name, stHealthy.Run.State, stHealthy.Application.RecoveryRun, stHealthy.Run.Release.Incident)
			}
			wantResult := "Promoted"
			if isRestore {
				wantResult = "Restored"
				if stHealthy.Run.Restore.State != v.Completed {
					t.Fatalf("case=%d: Restore.State=%s want Completed", i, stHealthy.Run.Restore.State)
				}
			}
			if stHealthy.Run.Release.Result != wantResult {
				t.Fatalf("case=%d restore=%v: Result=%q want %q", i, isRestore, stHealthy.Run.Release.Result, wantResult)
			}
		} else {
			de := definitiveErrs[rng.IntN(len(definitiveErrs))]
			// For definitive errors, inject via Verify or CheckStable (or real GATE_REQUIRED / APP_STALE).
			if de.name == "409-GATE_REQUIRED" && !isRestore {
				// Clear approval evidence on review100 so real approvedRelease(r) fails with GATE_REQUIRED.
				rec, st, _ := e.target(ctx, tTarget, false)
				st.Run.Steps[1].DecisionReason = ""
				if _, uerr := baseDB.Update(ctx, store.Targets, rec, st); uerr != nil {
					t.Fatal(uerr)
				}
			} else if rng.IntN(2) == 0 {
				drv.verifyErr = de.err
			} else {
				drv.checkStableErr = de.err
			}

			// Definitive 409 domain error MUST be handled (tick returns nil) and trip incident / fail restore.
			if derr := e.tick(ctx, tTarget.ID()); derr != nil {
				t.Fatalf("case=%d restore=%v defErr=%s: definitive error returned tick err=%v (want nil)", i, isRestore, de.name, derr)
			}
			_, stAfter, gerr := e.target(ctx, tTarget, false)
			if gerr != nil {
				t.Fatal(gerr)
			}
			if isRestore {
				if stAfter.Run.Restore.State != v.Failed || stAfter.Run.State != v.Failed || stAfter.Application.RecoveryRun != run.ID {
					t.Fatalf("case=%d defErr=%s: definitive restore error did not fail restore: state=%s restore=%s recovery=%q",
						i, de.name, stAfter.Run.State, stAfter.Run.Restore.State, stAfter.Application.RecoveryRun)
				}
			} else {
				if stAfter.Run.Release.Incident == nil || stAfter.Run.Release.Incident.Code != "PROMOTION_BLOCKED" {
					t.Fatalf("case=%d defErr=%s: definitive forward error did not open PROMOTION_BLOCKED incident: %+v",
						i, de.name, stAfter.Run.Release.Incident)
				}
				if stAfter.Run.Release.Incident.Action != onBreach {
					t.Fatalf("case=%d defErr=%s: incident action=%q want %q", i, de.name, stAfter.Run.Release.Incident.Action, onBreach)
				}
			}
		}
	}
}

// --- SEC-02: Sticky "Rejected" gate review across arbitrary control/coordination traces ---

func TestPropertySEC02StickyRejectedGateReview(t *testing.T) {
	rng := rand.New(rand.NewPCG(0x5ec02b11, 0x0e1ec702))
	ctx := t.Context()

	const traces = 60
	for tr := range traces {
		now, db := origin, memory()
		mode := []string{"independent", "dual"}[rng.IntN(2)]
		ttlSec := []int{30, 60, 120, 300}[rng.IntN(4)]

		app := managedApp()
		app.Target = v.Target{Namespace: "shop", App: fmt.Sprintf("sec02-%d", tr)}
		app.Approval = v.ApprovalPolicy{Mode: mode, TTLSeconds: ttlSec}
		if mode == "dual" {
			app.Approval.StartUTC, app.Approval.EndUTC = "00:00", "23:59"
		}
		fixtureRecord(t, db, store.Applications, applicationName(app.Target), app, nil)

		e := managedEngine(t, db, &now)
		e.Policy = propSecAccess{}
		_, digest, err := e.appSpec(ctx, app.Target)
		if err != nil {
			t.Fatal(err)
		}

		// Build a live managed canary run waiting at decision gate review25 with plenty of deadline headroom.
		risk := workflow.EffectiveRisk(app)
		risk.DecisionTimeoutSeconds = 3600
		r := &v.Run{
			Target: app.Target, ID: fmt.Sprintf("run-sec02-%d", tr), Subject: "agent", State: v.WaitingDecision,
			Control: v.Control{Mode: v.Managed, Epoch: 1, Holder: "agent"},
			Release: &v.ReleaseRecord{
				Strategy: "canary", Risk: risk, ApplicationDigest: digest, TopologyDigest: workflow.Topology(app),
				ApprovalPolicy: app.Approval,
				Stable:         &v.VersionRef{Version: "v1", RunID: "first"},
				Candidate:      v.VersionRef{Version: "v2", RunID: fmt.Sprintf("run-sec02-%d", tr), ArtifactDigest: "art-v2"},
			},
			Steps: []v.Attempt{{
				StepID: "traffic25",
				Operation: v.Operation{
					ID: "cutover", Sent: true, EndedAt: &now, Type: "traffic", State: v.Succeeded,
					Change: &v.Change{Resource: v.Resource{Kind: "HTTPRoute", Name: "public"}},
				},
			}},
		}
		proposal := v.Proposal{Subject: "agent", Policy: app.Approval, Target: app.Target}
		propVotes := []v.Vote{{Reviewer: "alice", Mode: "approve", PolicyVersion: "prop-v1"}}
		if mode == "dual" {
			propVotes = append(propVotes, v.Vote{Reviewer: "bob", Mode: "approve", PolicyVersion: "prop-v1"})
		}
		r.Release.Approval = &v.Approval{
			Proposal: proposal, Digest: v.Digest(proposal), Status: "Consumed", ConsumedBy: r.ID, Votes: propVotes,
		}
		weight := 25
		routeStep := v.Step{ID: "traffic25", Action: v.Action{Type: "traffic", Name: "public", Traffic: &v.Traffic{Percent: &weight}}}
		acceptedStep := v.Step{ID: "accepted25", Action: v.Action{Type: "routeReady", Name: "public"}}
		reviewStep := v.Step{ID: "review25", Action: v.Action{Type: "decision"}, Timeout: risk.DecisionTimeoutSeconds}
		if err := e.setPlan(ctx, r, v.Plan{Steps: []v.Step{routeStep, acceptedStep, reviewStep}}, "agent"); err != nil {
			t.Fatal(err)
		}
		r.Steps[0].Revision = r.Revision
		readyAtt := workflow.Start(r, acceptedStep, 1, 1, r.Revision, "agent", now)
		readyAtt.State, readyAtt.EndedAt = v.Succeeded, &now
		r.Steps = append(r.Steps, readyAtt, workflow.Start(r, reviewStep, 1, 1, r.Revision, "agent", now))
		armProtection(r, now)

		row, _, err := e.target(ctx, app.Target, true)
		if err != nil {
			t.Fatal(err)
		}
		state := v.TargetState{Run: r, Application: &v.ApplicationState{Mode: "active", LastRelease: r.ID, Stable: r.Release.Stable}}
		if row, err = e.save(ctx, row, &state); err != nil {
			t.Fatal(err)
		}
		if _, err = e.project(ctx, row, &state); err != nil {
			t.Fatal(err)
		}

		// Optionally cast one approval vote before rejection (exercises dual partial-approval -> reject).
		gate := e.gateReview(r, &r.Steps[len(r.Steps)-1])
		if gate == nil || gate.Status != "Pending" {
			t.Fatalf("trace=%d: initial gate=%+v", tr, gate)
		}
		if mode == "dual" && rng.IntN(2) == 0 {
			_, err := e.Submit(ctx, "alice", key(now, fmt.Sprintf("pre-app-%d", tr)), v.Command{
				Kind: "vote",
				Input: v.Input{
					RunID: r.ID, BaseRevision: r.Revision, Epoch: r.Control.Epoch,
					StepID: gate.StepID, Iteration: gate.Iteration,
					ApprovalDigest: gate.Digest, Mode: "approve",
					Reason: "first check ok", EvidenceRefs: []string{"ev/pre"},
				},
			})
			if err != nil {
				t.Fatalf("trace=%d pre-approve: %v", tr, err)
			}
		}

		// Independent reviewer rejects the gate.
		rejecter := []string{"bob", "carol"}[rng.IntN(2)]
		if _, err := e.Submit(ctx, rejecter, key(now, fmt.Sprintf("rej-%d", tr)), v.Command{
			Kind: "vote",
			Input: v.Input{
				RunID: r.ID, BaseRevision: r.Revision, Epoch: r.Control.Epoch,
				StepID: gate.StepID, Iteration: gate.Iteration,
				ApprovalDigest: gate.Digest, Mode: "reject",
				Reason: "canary error rate spiked", EvidenceRefs: []string{"metrics/5xx"},
			},
		}); err != nil {
			t.Fatalf("trace=%d reject: %v", tr, err)
		}

		// Execute randomized trace of length 5..15 across all coordination/control/vote/decide actions.
		// Subjects "agent" and "backup" are eligible operators (neither voted on the proposal).
		operators := []string{"agent", "backup"}
		reviewers := []string{"alice", "bob", "carol", "dave"}
		actions := []string{"claim", "renew", "release", "offer", "accept", "pause", "resume", "takeover", "handback", "approve", "continue"}
		traceLen := 5 + rng.IntN(11) // [5, 15]
		var history []string

		for stepIdx := range traceLen {
			// Occasionally advance clock (even past TTLSeconds, staying well within 3600s gate deadline).
			if rng.IntN(3) == 0 {
				now = now.Add(time.Duration(1+rng.IntN(ttlSec+30)) * time.Second)
			}
			_, curState, err := e.target(ctx, app.Target, false)
			if err != nil {
				t.Fatal(err)
			}
			cur := curState.Run
			curAtt := workflow.Latest(cur, "review25")
			act := actions[rng.IntN(len(actions))]
			// Ensure we explicitly test continue and approve frequently.
			if stepIdx == traceLen-1 {
				act = "continue"
			} else if stepIdx == traceLen-2 {
				act = "approve"
			}

			holder := cur.Control.Holder
			if holder == "" {
				holder = "agent"
			}
			otherOp := "backup"
			if holder == "backup" {
				otherOp = "agent"
			}
			reqID := key(now, fmt.Sprintf("t%d-s%d-%s", tr, stepIdx, act))
			var cmdErr error

			switch act {
			case "claim":
				who := operators[rng.IntN(len(operators))]
				_, cmdErr = e.Submit(ctx, who, reqID, v.Command{
					Kind: "coordinate",
					Input: v.Input{
						RunID: cur.ID, BaseRevision: cur.Revision, Epoch: cur.Control.Epoch,
						Mode: "claim", LeaseSeconds: 300, Reason: "claim gate",
					},
				})
				history = append(history, fmt.Sprintf("claim(%s)->%v", who, cmdErr == nil))
			case "renew":
				if cur.Control.Mode == v.Delegated {
					_, cmdErr = e.Submit(ctx, holder, reqID, v.Command{
						Kind: "control",
						Input: v.Input{
							RunID: cur.ID, BaseRevision: cur.Revision, Epoch: cur.Control.Epoch,
							Control: "renew", LeaseSeconds: 300, Reason: "renew delegation",
						},
					})
				} else {
					_, cmdErr = e.Submit(ctx, holder, reqID, v.Command{
						Kind: "coordinate",
						Input: v.Input{
							RunID: cur.ID, BaseRevision: cur.Revision, Epoch: cur.Control.Epoch,
							Mode: "renew", LeaseSeconds: 300, Reason: "renew claim",
						},
					})
				}
				history = append(history, fmt.Sprintf("renew(%s)->%v", holder, cmdErr == nil))
			case "release":
				_, cmdErr = e.Submit(ctx, holder, reqID, v.Command{
					Kind: "coordinate",
					Input: v.Input{
						RunID: cur.ID, BaseRevision: cur.Revision, Epoch: cur.Control.Epoch,
						Mode: "release", Reason: "release claim",
					},
				})
				history = append(history, fmt.Sprintf("release(%s)->%v", holder, cmdErr == nil))
			case "offer":
				_, cmdErr = e.Submit(ctx, holder, reqID, v.Command{
					Kind: "coordinate",
					Input: v.Input{
						RunID: cur.ID, BaseRevision: cur.Revision, Epoch: cur.Control.Epoch,
						Mode: "offer", Assignee: otherOp, Reason: "handoff offer",
					},
				})
				history = append(history, fmt.Sprintf("offer(%s->%s)->%v", holder, otherOp, cmdErr == nil))
			case "accept":
				who := otherOp
				if cur.Control.Assignment != nil && cur.Control.Assignment.OfferedTo != "" {
					who = cur.Control.Assignment.OfferedTo
				}
				_, cmdErr = e.Submit(ctx, who, reqID, v.Command{
					Kind: "coordinate",
					Input: v.Input{
						RunID: cur.ID, BaseRevision: cur.Revision, Epoch: cur.Control.Epoch,
						Mode: "accept", LeaseSeconds: 300, Reason: "accept offer",
					},
				})
				history = append(history, fmt.Sprintf("accept(%s)->%v", who, cmdErr == nil))
			case "pause":
				_, cmdErr = e.Submit(ctx, holder, reqID, v.Command{
					Kind: "control",
					Input: v.Input{
						RunID: cur.ID, BaseRevision: cur.Revision, Epoch: cur.Control.Epoch,
						Control: "pause", Reason: "pause run",
					},
				})
				ticks(t, e, 2)
				history = append(history, fmt.Sprintf("pause(%s)->%v", holder, cmdErr == nil))
			case "resume":
				_, cmdErr = e.Submit(ctx, holder, reqID, v.Command{
					Kind: "control",
					Input: v.Input{
						RunID: cur.ID, BaseRevision: cur.Revision, Epoch: cur.Control.Epoch,
						Control: "resume", ResumeAt: &v.Position{StepID: "review25", Iteration: 1}, Reason: "resume run",
					},
				})
				ticks(t, e, 2)
				history = append(history, fmt.Sprintf("resume(%s)->%v", holder, cmdErr == nil))
			case "takeover":
				who := otherOp
				if cur.Control.Mode == v.Managed && rng.IntN(2) == 0 {
					who = holder
				}
				_, cmdErr = e.Submit(ctx, who, reqID, v.Command{
					Kind: "control",
					Input: v.Input{
						RunID: cur.ID, BaseRevision: cur.Revision, Epoch: cur.Control.Epoch,
						Control: "takeover", LeaseSeconds: 600, Reason: "takeover run",
					},
				})
				ticks(t, e, 2)
				history = append(history, fmt.Sprintf("takeover(%s)->%v", who, cmdErr == nil))
			case "handback":
				_, cmdErr = e.Submit(ctx, holder, reqID, v.Command{
					Kind: "control",
					Input: v.Input{
						RunID: cur.ID, BaseRevision: cur.Revision, Epoch: cur.Control.Epoch,
						Control: "handback", ResumeAt: &v.Position{StepID: "review25", Iteration: 1}, Reason: "handback run",
					},
				})
				ticks(t, e, 2)
				history = append(history, fmt.Sprintf("handback(%s)->%v", holder, cmdErr == nil))
			case "approve":
				rev := reviewers[rng.IntN(len(reviewers))]
				gNow := e.gateReview(cur, curAtt)
				dig := gate.Digest
				if gNow != nil {
					dig = gNow.Digest
				}
				_, cmdErr = e.Submit(ctx, rev, reqID, v.Command{
					Kind: "vote",
					Input: v.Input{
						RunID: cur.ID, BaseRevision: cur.Revision, Epoch: cur.Control.Epoch,
						StepID: "review25", Iteration: 1, ApprovalDigest: dig,
						Mode: "approve", Reason: "attempt override", EvidenceRefs: []string{"ev/override"},
					},
				})
				if cmdErr == nil {
					t.Fatalf("SEC-02 violation trace=%d step=%d history=%v: approve succeeded after reject!", tr, stepIdx, history)
				}
				history = append(history, fmt.Sprintf("approve(%s)->rejected", rev))
			case "continue":
				_, cmdErr = e.Submit(ctx, holder, reqID, v.Command{
					Kind: "decide",
					Input: v.Input{
						RunID: cur.ID, BaseRevision: cur.Revision, Epoch: cur.Control.Epoch,
						StepID: "review25", Iteration: 1, Decision: "continue",
						BusinessVerdict: "Passed", Reason: "attempt bypass", EvidenceRefs: []string{"ev/bypass"},
					},
				})
				if cmdErr == nil {
					t.Fatalf("SEC-02 violation trace=%d step=%d history=%v: continue succeeded after gate rejection!", tr, stepIdx, history)
				}
				history = append(history, fmt.Sprintf("continue(%s)->denied", holder))
			}

			// Re-read persisted run and verify sticky rejection invariant after EVERY step!
			_, afterState, err := e.target(ctx, app.Target, false)
			if err != nil {
				t.Fatal(err)
			}
			after := afterState.Run
			att := workflow.Latest(after, "review25")
			if att == nil || att.State != v.Waiting || att.Decision != "" {
				t.Fatalf("SEC-02 violation trace=%d step=%d history=%v: waiting gate mutated: %+v", tr, stepIdx, history, att)
			}
			if att.Review == nil || att.Review.Status != "Rejected" {
				t.Fatalf("SEC-02 violation trace=%d step=%d history=%v: persisted Review lost Rejected status: %+v", tr, stepIdx, history, att.Review)
			}
			if g := e.gateReview(after, att); g != nil && g.Status != "Rejected" {
				t.Fatalf("SEC-02 violation trace=%d step=%d mode=%s epoch=%d history=%v: gateReview().Status=%q (want Rejected)",
					tr, stepIdx, mode, after.Control.Epoch, history, g.Status)
			}
		}
	}
}

// --- SEC-05: Engine.Request must not block under e.mu during store reads ---

type propSec05DelayedDB struct {
	store.Store
	delay     time.Duration
	gate      chan struct{} // if non-nil, block store.Requests Get calls until closed
	entered   atomic.Int32
	allIn     chan struct{}
	targetN   int32
	signaled  atomic.Bool
	blockKind string
}

func (db *propSec05DelayedDB) Get(ctx context.Context, kind, name string) (store.Record, error) {
	if kind == db.blockKind || (kind == store.Targets && name == watermark) {
		if db.gate != nil && kind == db.blockKind {
			if db.entered.Add(1) >= db.targetN && db.signaled.CompareAndSwap(false, true) {
				close(db.allIn)
			}
			select {
			case <-db.gate:
			case <-ctx.Done():
				return store.Record{}, ctx.Err()
			}
		} else if db.delay > 0 {
			select {
			case <-time.After(db.delay):
			case <-ctx.Done():
				return store.Record{}, ctx.Err()
			}
		}
	}
	return db.Store.Get(ctx, kind, name)
}

func TestPropertySEC05RequestDoesNotHoldGlobalMu(t *testing.T) {
	rng := rand.New(rand.NewPCG(0x5ec05c05, 0x10c0f7ee))
	ctx := t.Context()

	// Subtest 1: Deterministic barrier proof — all K in [8, 16] concurrent unprivileged Request calls
	// simultaneously enter DB.Get and block on a gate while an unrelated tenant's mutation (which acquires e.mu)
	// completes cleanly BEFORE the gate is released.
	t.Run("DeterministicBarrierZeroMuStarvation", func(t *testing.T) {
		for trial := range 3 {
			k := 8 + rng.IntN(9) // K in [8, 16]
			now := origin
			base := memory()
			delayed := &propSec05DelayedDB{
				Store:     base,
				gate:      make(chan struct{}),
				allIn:     make(chan struct{}),
				targetN:   int32(k),
				blockKind: store.Requests,
			}
			e := testEngine(t, delayed, &driver{}, &now)
			// Seed one request owned by "agent" so unprivileged "intruder" hits replay/NotFound paths too.
			fixtureRecord(t, base, store.Requests, v.RequestName("agent", key(now, "secret-req")), v.Request{
				ID: key(now, "secret-req"), Subject: "agent", Target: target,
			}, v.RequestState{State: "Applied"})

			var wg sync.WaitGroup
			for i := range k {
				who := fmt.Sprintf("unpriv-%d-%d", trial, i)
				id := key(now, fmt.Sprintf("probe-%d-%d", trial, i))
				wg.Go(func() {
					_, _ = e.Request(ctx, who, id)
				})
			}

			// Wait until ALL K concurrent Request calls are simultaneously inside DB.Get.
			// If Engine.Request held e.mu (or any global mutex), goroutine #2 could never enter DB.Get.
			select {
			case <-delayed.allIn:
			case <-time.After(2 * time.Second):
				close(delayed.gate)
				wg.Wait()
				t.Fatalf("SEC-05 violation trial=%d K=%d: only %d/%d Request calls entered DB.Get concurrently (global lock serialization)",
					trial, k, delayed.entered.Load(), k)
			}

			// While all K Request calls are STILL blocked inside DB.Get, an unrelated tenant's mutation
			// acquiring e.mu (markPending / queueTarget / Submit on a separate target via base.Create) must complete!
			unrelatedDone := make(chan error, 1)
			unrelatedTarget := v.Target{Namespace: "other", App: fmt.Sprintf("tenant-%d", trial)}
			go func() {
				// Use Submit on unrelatedTarget: hits e.mu (markPending, active/dirty, queueTarget) without calling delayed Requests Get?
				// Wait: Submit calls e.getOpt(Requests) first, so test markPending + queueTarget + e.Tick directly while Requests Get is gated,
				// AND test Submit in Subtest 2 with finite 40ms delay!
				rec, st, err := e.target(ctx, unrelatedTarget, true)
				if err != nil {
					unrelatedDone <- err
					return
				}
				st.Run = &v.Run{
					ID: fmt.Sprintf("run-other-%d", trial), Target: unrelatedTarget, Subject: "agent",
					State: v.Running, Control: v.Control{Mode: v.Managed, Holder: "agent", Epoch: 1},
					Plan: v.Plan{Steps: []v.Step{{ID: "op", Action: v.Action{Type: "observe", Name: "orders"}}}},
				}
				if _, err := e.save(ctx, rec, &st); err != nil {
					unrelatedDone <- err
					return
				}
				e.queueTarget(unrelatedTarget.ID())
				e.Tick(ctx)
				e.workers.Wait()
				unrelatedDone <- nil
			}()

			select {
			case err := <-unrelatedDone:
				if err != nil {
					close(delayed.gate)
					wg.Wait()
					t.Fatalf("trial=%d unrelated tenant mutation failed: %v", trial, err)
				}
			case <-time.After(2 * time.Second):
				close(delayed.gate)
				wg.Wait()
				t.Fatalf("SEC-05 violation trial=%d K=%d: unrelated tenant starved on e.mu while Request calls were in store read", trial, k)
			}

			close(delayed.gate)
			wg.Wait()
		}
	})

	// Subtest 2: 40ms delayed store reads with K in [8, 16] concurrent unprivileged Request calls
	// + concurrent unrelated tenant Submit proving O(L) parallel overlap (NOT O(K*L) serialization).
	t.Run("ParallelOverlapLatencyUnder40msDelay", func(t *testing.T) {
		const readDelay = 40 * time.Millisecond
		for trial := range 3 {
			k := 8 + rng.IntN(9) // K in [8, 16]
			now := origin
			base := memory()
			delayed := &propSec05DelayedDB{
				Store:     base,
				delay:     readDelay,
				blockKind: store.Requests,
			}
			e := testEngine(t, delayed, &driver{}, &now)
			unrelatedTarget := v.Target{Namespace: "tenant-b", App: fmt.Sprintf("app-%d", trial)}

			start := time.Now()
			var wg sync.WaitGroup
			for i := range k {
				who := fmt.Sprintf("unpriv-%d-%d", trial, i)
				id := key(now, fmt.Sprintf("req-%d-%d", trial, i))
				wg.Go(func() {
					_, err := e.Request(ctx, who, id)
					if !errors.Is(err, store.NotFound) {
						t.Errorf("trial=%d i=%d: expected NotFound, got %v", trial, i, err)
					}
				})
			}
			// Concurrent unrelated tenant Submit.
			var subErr error
			var subDur time.Duration
			wg.Go(func() {
				t0 := time.Now()
				cmd := v.Command{Kind: "operation", Input: v.Input{Target: &unrelatedTarget, Action: &v.Action{Type: "observe", Name: "orders"}}}
				_, subErr = e.Submit(ctx, "agent", key(now, fmt.Sprintf("tenant-sub-%d", trial)), cmd)
				subDur = time.Since(t0)
			})
			wg.Wait()
			total := time.Since(start)
			if subErr != nil {
				t.Fatalf("trial=%d unrelated tenant Submit failed: %v", trial, subErr)
			}
			// Serialized execution of K>=8 requests each taking >= 2*40ms (Requests Get + watermark Get) would exceed K*readDelay (>= 320ms..640ms).
			// Parallel execution takes ~2*readDelay (~80ms). Allow generous headroom (< K*readDelay/2 + 120ms, strictly < K*readDelay).
			serialFloor := time.Duration(k) * readDelay
			if total >= serialFloor {
				t.Fatalf("SEC-05 violation trial=%d K=%d delay=%v: total=%v >= serialized floor %v (subDur=%v)",
					trial, k, readDelay, total, serialFloor, subDur)
			}
		}
	})
}

// --- STAB-03: Binding safety across dispatch checkpoint faults ---

type propStab03Fault int

const (
	faultCommitThenDrop propStab03Fault = iota
	faultReject4xx
	faultClockAdvanceAfterCommit
)

type propStab03DB struct {
	store.Store
	mu          sync.Mutex
	fault       propStab03Fault
	triggered   bool
	advanceClk  func()
	rejectErr   error
	dropSecond  bool
	updateCount int
	violation   string
}

func (db *propStab03DB) checkInvariantLocked(ctx context.Context) {
	if db.violation != "" {
		return
	}
	targets, err := db.Store.List(ctx, store.Targets)
	if err != nil {
		return
	}
	for _, row := range targets {
		if row.Name == watermark {
			continue
		}
		var t v.Target
		var st v.TargetState
		if row.Decode(&t, &st) != nil || st.Run == nil {
			continue
		}
		for _, a := range st.Run.Steps {
			if a.Sent && a.Change != nil && (a.State == v.Started || a.State == v.Unknown || a.State == v.Succeeded) {
				bname := a.Change.Resource.BindingName(t.Namespace)
				brow, berr := db.Store.Get(ctx, store.Bindings, bname)
				if berr != nil {
					db.violation = fmt.Sprintf("missing ResourceBinding %s while step %s has Sent=true State=%s", bname, a.ID, a.State)
					return
				}
				var b v.Binding
				if brow.Decode(&b, nil) != nil || b.Target != t {
					db.violation = fmt.Sprintf("ResourceBinding %s owned by %v != %v while step %s Sent=true State=%s", bname, b.Target, t, a.ID, a.State)
					return
				}
			}
		}
	}
}

func (db *propStab03DB) Create(ctx context.Context, kind, name string, spec any) (store.Record, error) {
	row, err := db.Store.Create(ctx, kind, name, spec)
	db.mu.Lock()
	db.checkInvariantLocked(ctx)
	db.mu.Unlock()
	return row, err
}

func (db *propStab03DB) Delete(ctx context.Context, kind string, row store.Record) error {
	err := db.Store.Delete(ctx, kind, row)
	db.mu.Lock()
	db.checkInvariantLocked(ctx)
	db.mu.Unlock()
	return err
}

func (db *propStab03DB) Update(ctx context.Context, kind string, row store.Record, status any) (store.Record, error) {
	if kind == store.Targets {
		if st, ok := status.(v.TargetState); ok && st.Run != nil && len(st.Run.Steps) > 0 {
			hasSent := slices.ContainsFunc(st.Run.Steps, func(a v.Attempt) bool { return a.Sent && a.Change != nil })
			db.mu.Lock()
			firstDispatch := hasSent && !db.triggered
			fault := db.fault
			rejErr := db.rejectErr
			adv := db.advanceClk
			db.updateCount++
			drop2 := db.dropSecond && db.triggered && !hasSent
			if firstDispatch {
				db.triggered = true
			}
			db.mu.Unlock()

			if firstDispatch {
				switch fault {
				case faultReject4xx:
					// Reject BEFORE committing Sent=true (simulating 422 STATE_LIMIT or Conflict).
					return store.Record{}, rejErr
				case faultCommitThenDrop:
					// Commit Sent=true durably, verify invariant, THEN drop connection!
					out, err := db.Store.Update(ctx, kind, row, status)
					db.mu.Lock()
					db.checkInvariantLocked(ctx)
					db.mu.Unlock()
					if err != nil {
						return out, err
					}
					return store.Record{}, io.EOF
				case faultClockAdvanceAfterCommit:
					// Commit Sent=true durably, then advance clock past deadline/lease!
					out, err := db.Store.Update(ctx, kind, row, status)
					if err == nil && adv != nil {
						adv()
					}
					db.mu.Lock()
					db.checkInvariantLocked(ctx)
					db.mu.Unlock()
					return out, err
				}
			}
			if drop2 {
				return store.Record{}, context.Canceled
			}
		}
	}
	out, err := db.Store.Update(ctx, kind, row, status)
	db.mu.Lock()
	db.checkInvariantLocked(ctx)
	db.mu.Unlock()
	return out, err
}

func newPropKubeDeploymentServer(t *testing.T) (*httptest.Server, dynamic.Interface) {
	t.Helper()
	var mu sync.Mutex
	deps := map[string]map[string]any{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		mu.Lock()
		defer mu.Unlock()
		switch r.Method {
		case http.MethodGet:
			if dep, ok := deps[r.URL.Path]; ok {
				_ = json.NewEncoder(w).Encode(dep)
				return
			}
			dep := map[string]any{
				"apiVersion": "apps/v1", "kind": "Deployment",
				"metadata": map[string]any{"name": "orders", "namespace": "shop", "uid": "dep-uid-1", "resourceVersion": "1", "generation": int64(1)},
				"spec": map[string]any{
					"replicas": int64(2),
					"template": map[string]any{
						"metadata": map[string]any{"labels": map[string]any{"app": "orders"}},
						"spec":     map[string]any{"containers": []any{map[string]any{"name": "app", "image": "shop:v1"}}},
					},
				},
				"status": map[string]any{"replicas": int64(2), "availableReplicas": int64(2)},
			}
			deps[r.URL.Path] = dep
			_ = json.NewEncoder(w).Encode(dep)
		case http.MethodPut:
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			deps[r.URL.Path] = body
			_ = json.NewEncoder(w).Encode(body)
		default:
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{}`))
		}
	}))
	t.Cleanup(srv.Close)
	cl, err := dynamic.NewForConfig(&rest.Config{Host: srv.URL, QPS: -1})
	if err != nil {
		t.Fatal(err)
	}
	return srv, cl
}

func TestPropertySTAB03BindingSafetyAcrossDispatchFaults(t *testing.T) {
	rng := rand.New(rand.NewPCG(0x57ab03d3, 0x0b1ad103))
	_, dynClient := newPropKubeDeploymentServer(t)

	faults := []propStab03Fault{faultCommitThenDrop, faultReject4xx, faultClockAdvanceAfterCommit}
	const iterations = 45
	for i := range iterations {
		fault := faults[i%len(faults)]
		var clockMu sync.Mutex
		now := origin.Add(time.Duration(i) * time.Minute)
		base := memory()
		fdb := &propStab03DB{
			Store: base,
			fault: fault,
		}
		if fault == faultReject4xx {
			if rng.IntN(2) == 0 {
				fdb.rejectErr = v.Err(422, "STATE_LIMIT", "target state full")
			} else {
				fdb.rejectErr = store.Conflict
			}
		}
		if fault == faultClockAdvanceAfterCommit {
			fdb.advanceClk = func() {
				clockMu.Lock()
				now = now.Add(10 * time.Minute) // push strictly past step deadline / delegation lease
				clockMu.Unlock()
			}
			// Half of FaultClockAdvanceAfterCommit trials ALSO simulate worker crash before final persist
			// so Sent=true stays committed in store.Targets -> binding MUST remain owned by T1!
			fdb.dropSecond = rng.IntN(2) == 0
		}

		kubeDrv := &executor.Kubernetes{Client: dynClient, DB: fdb}
		e := New(fdb, allow{}, kubeDrv)
		e.Clock = func() time.Time {
			clockMu.Lock()
			defer clockMu.Unlock()
			return now
		}
		e.Ready.Store(true)

		t1 := v.Target{Namespace: "shop", App: fmt.Sprintf("owner-%d", i)}
		t2 := v.Target{Namespace: "shop", App: fmt.Sprintf("thief-%d", i)}
		depRes := v.Resource{Kind: "Deployment", Name: "orders"}

		var act v.Action
		if rng.IntN(2) == 0 {
			rep := 3 + rng.IntN(4)
			act = v.Action{Type: "scale", Name: "orders", Replicas: &rep}
		} else {
			act = v.Action{Type: "restart", Name: "orders"}
		}

		// Submit standalone write on T1 with a finite timeout so FaultClockAdvanceAfterCommit triggers stopExp(false).
		cmd := v.Command{Kind: "operation", Input: v.Input{Target: &t1, Action: &act, Timeout: 60}}
		_, err := e.Submit(t.Context(), "agent", key(now, fmt.Sprintf("stab03-%d", i)), cmd)
		if err != nil {
			t.Fatalf("case=%d fault=%d submit: %v", i, fault, err)
		}

		// Run tick + worker under a cancellable context if dropSecond simulates crash before final persist.
		wctx, wcancel := context.WithCancel(t.Context())
		if fdb.dropSecond {
			// Give worker a short window to hit drop2 and exit cleanly instead of retrying 350ms loops.
			go func() {
				deadline := time.Now().Add(time.Second)
				for time.Now().Before(deadline) {
					fdb.mu.Lock()
					hit := fdb.triggered && fdb.updateCount >= 2
					fdb.mu.Unlock()
					if hit {
						wcancel()
						return
					}
					time.Sleep(2 * time.Millisecond)
				}
				wcancel()
			}()
		}
		e.Tick(wctx)
		e.workers.Wait()
		wcancel()

		fdb.mu.Lock()
		viol := fdb.violation
		triggered := fdb.triggered
		fdb.mu.Unlock()
		if !triggered {
			t.Fatalf("case=%d fault=%d: dispatch checkpoint fault was not exercised", i, fault)
		}
		if viol != "" {
			t.Fatalf("STAB-03 invariant violated case=%d fault=%d: %s", i, fault, viol)
		}

		// Verify persisted state + binding safety against theft by second target T2.
		_, st1, err := e.target(t.Context(), t1, false)
		if err != nil {
			t.Fatal(err)
		}
		hasCommittedSent := slices.ContainsFunc(st1.Run.Steps, func(a v.Attempt) bool {
			return a.Sent && a.Change != nil && (a.State == v.Started || a.State == v.Unknown || a.State == v.Succeeded)
		})
		if hasCommittedSent {
			// Binding MUST exist and be owned by T1.
			brow, berr := base.Get(t.Context(), store.Bindings, depRes.BindingName(t1.Namespace))
			if berr != nil {
				t.Fatalf("STAB-03 violation case=%d fault=%d: binding missing while T1 has Sent=true", i, fault)
			}
			var b v.Binding
			if brow.Decode(&b, nil) != nil || b.Target != t1 {
				t.Fatalf("STAB-03 violation case=%d fault=%d: binding owner=%v want=%v", i, fault, b.Target, t1)
			}
			// Second target T2 MUST NOT be able to steal the resource!
			thiefKube := &executor.Kubernetes{Client: dynClient, DB: base}
			thiefTask := &executor.Task{
				Target: t2,
				Action: act,
				Op:     v.Operation{ID: fmt.Sprintf("thief-%d", i)},
			}
			if perr := thiefKube.Prepare(t.Context(), thiefTask); perr == nil {
				t.Fatalf("STAB-03 violation case=%d fault=%d: second target T2 stole Deployment/orders while T1 had committed Sent=true!", i, fault)
			}
		} else if fault == faultReject4xx {
			// On clean 4xx pre-commit rejection, unused binding claim MUST have been released cleanly.
			if _, berr := base.Get(t.Context(), store.Bindings, depRes.BindingName(t1.Namespace)); !errors.Is(berr, store.NotFound) {
				t.Fatalf("case=%d faultReject4xx: expected unused binding to be released, got err=%v", i, berr)
			}
		}
	}
}

// --- STAB-05: Engine.Collect with missing ReleaseTargets ---

func TestPropertySTAB05CollectHandlesMissingTargets(t *testing.T) {
	rng := rand.New(rand.NewPCG(0x57ab05e5, 0xc011ec75))
	ctx := t.Context()

	const trials = 40
	for tr := range trials {
		now, db := origin.Add(time.Duration(tr)*24*time.Hour), memory()
		e := managedEngine(t, db, &now)
		e.Retention = 24 * time.Hour

		numTargets := 4 + rng.IntN(7) // [4, 10]
		targets := make([]v.Target, numTargets)
		missing := make([]bool, numTargets)
		missingCount := 0
		for j := range numTargets {
			targets[j] = v.Target{Namespace: "shop", App: fmt.Sprintf("collect-%d-%d", tr, j)}
			if rng.IntN(2) == 0 {
				missing[j] = true
				missingCount++
			}
		}
		// Guarantee a non-empty subset of targets has NO ReleaseTarget record.
		if missingCount == 0 {
			missing[rng.IntN(numTargets)] = true
		}

		// Create existing targets with random run/pending states.
		activeRunID := make([]string, numTargets)
		pendingReqName := make([]string, numTargets)
		for j := range numTargets {
			if missing[j] {
				continue
			}
			var st v.TargetState
			switch rng.IntN(4) {
			case 0: // idle target (no run)
			case 1: // finished run (not draining, no blockers)
				ended := now.Add(-48 * time.Hour)
				st.Run = &v.Run{
					ID: fmt.Sprintf("run-done-%d-%d", tr, j), Target: targets[j], Subject: "agent",
					State: v.Completed, EndedAt: &ended, Control: v.Control{Mode: v.Managed},
				}
			case 2: // active/unfinished or draining run
				rid := fmt.Sprintf("run-live-%d-%d", tr, j)
				activeRunID[j] = rid
				mode := v.Managed
				if rng.IntN(2) == 0 {
					mode = v.Draining
				}
				st.Run = &v.Run{
					ID: rid, Target: targets[j], Subject: "agent",
					State: v.Running, Control: v.Control{Mode: mode},
				}
			case 3: // target with a Pending receipt pointing to a specific request
				pname := fmt.Sprintf("req-pendreceipt-%d-%d", tr, j)
				pendingReqName[j] = pname
				st.Pending = &v.Receipt{Name: pname, Result: v.RequestState{State: "Applied"}}
			}
			fixtureRecord(t, db, store.Targets, targets[j].ID(), targets[j], st)
		}

		collectTime := now.Add(e.Retention + 2*time.Hour)
		cutoff := collectTime.Add(-e.Retention)

		numReqs := 20 + rng.IntN(31) // [20, 50]
		wantDeleted := map[string]bool{}
		reqDesc := map[string]string{}

		for k := range numReqs {
			tIdx := rng.IntN(numTargets)
			tgt := targets[tIdx]
			stateStr := []string{"Applied", "Rejected", "Pending", ""}[rng.IntN(4)]
			expired := rng.IntN(2) == 0

			var recv, exp time.Time
			if expired {
				recv = cutoff.Add(-time.Duration(1+rng.IntN(3600)) * time.Second)
				exp = collectTime.Add(-time.Duration(1+rng.IntN(3600)) * time.Second)
			} else {
				if rng.IntN(2) == 0 {
					// Unexpired Expires
					recv = cutoff.Add(-time.Hour)
					exp = collectTime.Add(time.Duration(1+rng.IntN(3600)) * time.Second)
				} else {
					// reqTime after cutoff
					recv = cutoff.Add(time.Duration(1+rng.IntN(3600)) * time.Second)
					exp = collectTime.Add(-time.Minute)
				}
			}

			reqName := fmt.Sprintf("req-%d-%d", tr, k)
			runID := fmt.Sprintf("run-req-%d-%d", tr, k)
			heldByTarget := false

			if !missing[tIdx] && activeRunID[tIdx] != "" && rng.IntN(3) == 0 {
				runID = activeRunID[tIdx]
				heldByTarget = true
			}
			if !missing[tIdx] && pendingReqName[tIdx] != "" && k == tIdx {
				reqName = pendingReqName[tIdx]
				heldByTarget = true
			}

			reqID := key(recv, fmt.Sprintf("c%d-%d", tr, k))
			reqObj := v.Request{
				ID: reqID, RunID: runID, Subject: "agent", Target: tgt,
				Received: recv, Expires: exp, Command: v.Command{Kind: "submit"},
			}
			fixtureRecord(t, db, store.Requests, reqName, reqObj, v.RequestState{State: stateStr})

			eligible := (stateStr == "Applied" || stateStr == "Rejected") && !exp.After(collectTime) && !reqTime(reqID, recv).After(cutoff) && !heldByTarget
			wantDeleted[reqName] = eligible
			reqDesc[reqName] = fmt.Sprintf("targetMissing=%v state=%q expired=%v held=%v", missing[tIdx], stateStr, expired, heldByTarget)
		}

		now = collectTime
		if err := e.Collect(ctx); err != nil {
			t.Fatalf("STAB-05 violation trial=%d: Collect failed with missing targets: %v", tr, err)
		}

		for reqName, shouldDel := range wantDeleted {
			_, gerr := db.Get(ctx, store.Requests, reqName)
			deleted := errors.Is(gerr, store.NotFound)
			if deleted != shouldDel {
				t.Fatalf("STAB-05 violation trial=%d req=%s (%s): deleted=%v want=%v (err=%v)",
					tr, reqName, reqDesc[reqName], deleted, shouldDel, gerr)
			}
		}
	}
}

// --- SEC-06: Multi-subject subscription & _inbox isolation ---

func TestPropertySEC06SubscriptionQuotaAndInboxIsolation(t *testing.T) {
	rng := rand.New(rand.NewPCG(0x5ec06f06, 0x1ab0c006))
	ctx := t.Context()

	const trials = 6
	for tr := range trials {
		now, db := origin.Add(time.Duration(tr)*time.Hour), memory()
		e := managedEngine(t, db, &now)
		e.Policy = propSecAccess{}
		tgt := v.Target{Namespace: "shop", App: fmt.Sprintf("sec06-%d", tr)}

		var s v.TargetState
		nEv := 1 + rng.IntN(6)
		for range nEv {
			if err := e.emit(ctx, tgt, &s.Feed, v.DeliveryEvent{Type: "application.drift"}); err != nil {
				t.Fatal(err)
			}
		}
		cursor := s.Feed.Tail[0].ID
		fixtureRecord(t, db, store.Targets, tgt.ID(), tgt, s)

		// 1. Single attacker floods F in [15, 100] event_subscribe calls on the target.
		flood := 15 + rng.IntN(86) // [15, 100]
		succeeded := 0
		for j := range flood {
			cmd := v.Command{Kind: "subscribe", Input: v.Input{Target: &tgt, Subscription: fmt.Sprintf("flood-%d", j), Cursor: "start"}}
			_, err := e.Submit(ctx, "attacker", key(now, fmt.Sprintf("atk-%d-%d", tr, j)), cmd)
			if err == nil {
				succeeded++
			} else {
				checkError(t, err, "SUBSCRIPTION_LIMIT")
			}
		}
		if succeeded != vMaxSubjectSubs {
			t.Fatalf("SEC-06 violation trial=%d flood=%d: attacker created %d subs, want exactly %d", tr, flood, succeeded, vMaxSubjectSubs)
		}

		// 2. S in [3, 12] distinct legitimate subjects can STILL perform inbox_ack AND event_subscribe!
		numSubjects := 3 + rng.IntN(10) // [3, 12]
		for u := range numSubjects {
			who := fmt.Sprintf("legit-%d-%d", tr, u)
			// Every distinct subject up to the reserved 16 _inbox slots must succeed at inboxAck.
			ackCmd := v.Command{Kind: "inboxAck", Input: v.Input{Target: &tgt, Cursor: cursor}}
			if _, err := e.Submit(ctx, who, key(now, fmt.Sprintf("ack-%d-%d", tr, u)), ackCmd); err != nil {
				t.Fatalf("SEC-06 violation trial=%d subj=%s: inbox_ack failed after attacker flood: %v", tr, who, err)
			}
			// Named subscribe must also succeed while totalNamed < vMaxNamedSubs (48).
			// With attacker using 8 and each legit subject using 1..3 (<= 8+12*3 = 44 <= 48), all must succeed!
			wantSubs := 1 + rng.IntN(3) // [1, 3]
			for k := range wantSubs {
				subName := fmt.Sprintf("s-%d", k)
				subCmd := v.Command{Kind: "subscribe", Input: v.Input{Target: &tgt, Subscription: subName, Cursor: "start"}}
				if _, err := e.Submit(ctx, who, key(now, fmt.Sprintf("sub-%d-%d-%d", tr, u, k)), subCmd); err != nil {
					t.Fatalf("SEC-06 violation trial=%d subj=%s k=%d: event_subscribe blocked by attacker flood: %v", tr, who, k, err)
				}
			}
		}

		// 3. Fill remaining named subscription slots up to vMaxNamedSubs (48) across extra subjects,
		// then verify a fresh subject's named subscribe is capped while its default _inbox ack STILL succeeds!
		_, curState, err := e.target(ctx, tgt, false)
		if err != nil {
			t.Fatal(err)
		}
		namedCount := 0
		for _, sub := range curState.Feed.Subscriptions {
			if sub.Name != inboxName {
				namedCount++
			}
		}
		for extra := 0; namedCount < vMaxNamedSubs; extra++ {
			filler := fmt.Sprintf("filler-%d-%d", tr, extra/vMaxSubjectSubs)
			subName := fmt.Sprintf("f-%d", extra%vMaxSubjectSubs)
			cmd := v.Command{Kind: "subscribe", Input: v.Input{Target: &tgt, Subscription: subName, Cursor: "start"}}
			if _, err := e.Submit(ctx, filler, key(now, fmt.Sprintf("fill-%d-%d", tr, extra)), cmd); err != nil {
				t.Fatalf("trial=%d filler=%s sub=%s: %v", tr, filler, subName, err)
			}
			namedCount++
		}
		fresh := fmt.Sprintf("fresh-%d", tr)
		_, err = e.Submit(ctx, fresh, key(now, fmt.Sprintf("fresh-named-%d", tr)), v.Command{
			Kind: "subscribe", Input: v.Input{Target: &tgt, Subscription: "blocked", Cursor: "start"},
		})
		checkError(t, err, "SUBSCRIPTION_LIMIT")
		if _, err := e.Submit(ctx, fresh, key(now, fmt.Sprintf("fresh-inbox-%d", tr)), v.Command{
			Kind: "inboxAck", Input: v.Input{Target: &tgt, Cursor: cursor},
		}); err != nil {
			t.Fatalf("SEC-06 violation trial=%d: fresh subject _inbox ack blocked when named cap (48) is full: %v", tr, err)
		}
	}
}

// --- STAB-06: Bounded dead-letter pages & Compact TTL eviction ---

func TestPropertySTAB06BoundedDeadLetterPagesAndCompactEviction(t *testing.T) {
	rng := rand.New(rand.NewPCG(0x57ab06f6, 0xdead0006))
	ctx := t.Context()

	const stateBudget = maxState - (64 << 10)
	const trials = 6
	for tr := range trials {
		now, db := origin.Add(time.Duration(tr)*100*24*time.Hour), memory()
		e := managedEngine(t, db, &now)
		tgt := v.Target{Namespace: "shop", App: fmt.Sprintf("stab06-%d", tr)}

		archiveDays := []int{7, 14, 30}[rng.IntN(3)]
		app := managedApp()
		app.Target = tgt
		app.Retention = v.Retention{HistoryDays: 7, ArchiveDays: archiveDays, KeepRuns: 5, KeepVersions: 5, WarnPercent: 80}
		fixtureRecord(t, db, store.Applications, applicationName(tgt), app, nil)

		var state v.TargetState
		fixtureRecord(t, db, store.Targets, tgt.ID(), tgt, state)

		totalEvents := 200 + rng.IntN(2801) // N in [200, 3000]
		compactEvery := max(64, totalEvents/(2+rng.IntN(4)))
		var seq int64

		verifyInvariants := func(stage string, st *v.TargetState) {
			t.Helper()
			if sz := v.Size(*st); sz >= stateBudget {
				t.Fatalf("STAB-06 violation trial=%d stage=%s: v.Size(TargetState)=%d >= budget %d (maxState=%d)",
					tr, stage, sz, stateBudget, maxState)
			}
			for _, lane := range []deliveryLane{standardLane, incidentLane} {
				q := lane.state(&st.Feed)
				if len(q.Pages) > vMaxDeadPages {
					t.Fatalf("STAB-06 violation trial=%d stage=%s lane=%d: len(Pages)=%d > vMaxDeadPages=%d",
						tr, stage, lane, len(q.Pages), vMaxDeadPages)
				}
				var pageSum, prevSeq int64
				for idx := range q.Pages {
					items := e.deadPage(ctx, tgt, q, idx)
					pageSum += int64(len(items))
					for _, d := range items {
						if d.Event.Sequence <= prevSeq {
							t.Fatalf("STAB-06 violation trial=%d stage=%s lane=%d: non-ascending dead seq %d <= %d",
								tr, stage, lane, d.Event.Sequence, prevSeq)
						}
						prevSeq = d.Event.Sequence
					}
				}
				for _, d := range q.Tail {
					if d.Event.Sequence <= prevSeq {
						t.Fatalf("STAB-06 violation trial=%d stage=%s lane=%d: non-ascending tail seq %d <= %d",
							tr, stage, lane, d.Event.Sequence, prevSeq)
					}
					prevSeq = d.Event.Sequence
				}
				if want := pageSum + int64(len(q.Tail)); q.DeadCount != want {
					t.Fatalf("STAB-06 violation trial=%d stage=%s lane=%d: DeadCount=%d != pageSum(%d)+tail(%d)=%d",
						tr, stage, lane, q.DeadCount, pageSum, len(q.Tail), want)
				}
			}
		}

		for j := 1; j <= totalEvents; j++ {
			seq++
			// Advance time gradually across days so older dead-letter pages cross ArchiveDays during sweeps.
			if j%32 == 0 {
				now = now.Add(time.Duration(1+rng.IntN(48)) * time.Hour)
			}
			q := &state.Feed.Webhook
			evType := "application.drift"
			if rng.IntN(5) == 0 {
				q = &state.Feed.Incidents
				evType = "release.incident"
			}
			ev := v.DeliveryEvent{
				Sequence: seq,
				ID:       fmt.Sprintf("%d.dead-%d", seq, tr),
				Type:     evType,
				At:       now,
				Hook:     "route-a",
			}
			if err := e.quarantine(ctx, tgt, q, v.DeadLetter{Event: ev, Attempts: 6, Error: "Timeout", FailedAt: now}); err != nil {
				t.Fatalf("trial=%d j=%d quarantine: %v", tr, j, err)
			}
			state.Feed.Sequence = seq
			state.Feed.Webhook.Delivery.Ack = seq
			state.Feed.Incidents.Delivery.Ack = seq

			if j%compactEvery == 0 || j == totalEvents {
				// Persist TargetState and run Compact sweep.
				rec, _, err := e.target(ctx, tgt, false)
				if err != nil {
					t.Fatal(err)
				}
				// Occasionally test with active Replay (must prevent eviction) followed by Done Replay.
				activeReplay := j == compactEvery && len(state.Feed.Webhook.Pages) > 0 && rng.IntN(2) == 0
				if activeReplay {
					state.Feed.Webhook.Replay = &v.Redrive{RouteTransfer: v.RouteTransfer{From: "route-a", To: "route-a", Through: seq}}
				}
				if _, err := e.updateTarget(ctx, rec, state, state.Feed.Sequence); err != nil {
					t.Fatalf("trial=%d j=%d updateTarget: %v", tr, j, err)
				}
				pagesBeforeReplay := len(state.Feed.Webhook.Pages)
				if err := e.Compact(ctx); err != nil {
					t.Fatalf("trial=%d j=%d Compact: %v", tr, j, err)
				}
				_, persisted, err := e.target(ctx, tgt, false)
				if err != nil {
					t.Fatal(err)
				}
				if activeReplay && len(persisted.Feed.Webhook.Pages) != pagesBeforeReplay {
					t.Fatalf("STAB-06 violation trial=%d j=%d: Compact evicted pages during active Replay (%d -> %d)",
						tr, j, pagesBeforeReplay, len(persisted.Feed.Webhook.Pages))
				}
				state = persisted
				verifyInvariants(fmt.Sprintf("sweep-%d", j), &state)

				if activeReplay {
					state.Feed.Webhook.Replay.Done = true
				}
			}
		}

		// Final TTL eviction sweep: jump ArchiveDays+1 past latest FailedAt with Replay nil/Done -> ALL sealed pages must be evicted!
		if state.Feed.Webhook.Replay != nil {
			state.Feed.Webhook.Replay.Done = true
		}
		if state.Feed.Incidents.Replay != nil {
			state.Feed.Incidents.Replay.Done = true
		}
		rec, _, err := e.target(ctx, tgt, false)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := e.updateTarget(ctx, rec, state, state.Feed.Sequence); err != nil {
			t.Fatal(err)
		}
		now = now.AddDate(0, 0, archiveDays+1)
		if err := e.Compact(ctx); err != nil {
			t.Fatalf("trial=%d final TTL Compact: %v", tr, err)
		}
		_, finalState, err := e.target(ctx, tgt, false)
		if err != nil {
			t.Fatal(err)
		}
		verifyInvariants("final-ttl-evict", &finalState)
		// Also directly exercise visitDead end-to-end on both lanes.
		for _, lane := range []deliveryLane{standardLane, incidentLane} {
			q := lane.state(&finalState.Feed)
			var visited int64
			if err := e.visitDead(ctx, tgt, q, 0, func(v.DeadLetter) bool {
				visited++
				return true
			}); err != nil {
				t.Fatalf("trial=%d lane=%d final visitDead: %v", tr, lane, err)
			}
			if visited != q.DeadCount {
				t.Fatalf("trial=%d lane=%d final visitDead=%d != DeadCount=%d", tr, lane, visited, q.DeadCount)
			}
		}
		if len(finalState.Feed.Webhook.Pages) != 0 || len(finalState.Feed.Incidents.Pages) != 0 {
			t.Fatalf("STAB-06 violation trial=%d: expired sealed pages not evicted: webhook=%d incidents=%d",
				tr, len(finalState.Feed.Webhook.Pages), len(finalState.Feed.Incidents.Pages))
		}
		if finalState.Feed.Webhook.DeadCount != int64(len(finalState.Feed.Webhook.Tail)) ||
			finalState.Feed.Incidents.DeadCount != int64(len(finalState.Feed.Incidents.Tail)) {
			t.Fatalf("STAB-06 violation trial=%d: DeadCount mismatch after full page eviction", tr)
		}
	}
}

// Regression test for eager-evaluation nil-pointer dereferences caught in reviewGate,
// transition, and prepareHistoricalRestore.
func TestPropertyEagerEvalNilGuardsNeverPanic(t *testing.T) {
	ctx, now, db := t.Context(), origin, memory()
	e := managedEngine(t, db, &now)
	e.Policy = propSecAccess{}
	app := managedApp()
	app.Approval = v.ApprovalPolicy{Mode: "independent"}
	fixtureRecord(t, db, store.Applications, applicationName(target), app, nil)

	// 1. reviewGate when g == nil: Paused, Delegated, Finished, or unknown stepId must return APPROVAL_STALE, never panic.
	baseRun := guardedRun(t, e, now)
	baseRun.Release.ApprovalPolicy = app.Approval
	for _, tc := range []struct {
		name   string
		mutate func(*v.Run)
		stepID string
	}{
		{"paused", func(r *v.Run) { r.Control.Mode = v.Suspended; r.State = v.Paused }, "review25"},
		{"delegated", func(r *v.Run) { r.Control.Mode = v.Delegated }, "review25"},
		{"finished", func(r *v.Run) { ended := now; r.State = v.Completed; r.EndedAt = &ended }, "review25"},
		{"missing-step", func(*v.Run) {}, "nonexistent-step"},
	} {
		r := clone(*baseRun)
		tc.mutate(&r)
		vote := v.Request{
			Target:  target,
			Subject: "alice",
			Command: v.Command{Kind: "vote", Input: v.Input{
				RunID: r.ID, StepID: tc.stepID, Iteration: 1, ApprovalDigest: "stale",
				Mode: "approve", Reason: "check", EvidenceRefs: []string{"ev/1"},
			}},
		}
		checkError(t, e.reviewGate(ctx, &r, vote), "APPROVAL_STALE")
	}

	// 2. transition with runId != "" when state.Run == nil must return RUN_INACTIVE, never panic.
	emptyState := v.TargetState{Application: &v.ApplicationState{Mode: "active"}}
	err := e.transition(ctx, &emptyState, v.Request{
		Target:  target,
		Subject: "agent",
		Command: v.Command{Kind: "control", Input: v.Input{RunID: "run-archived", Control: "pause", BaseRevision: 1, Epoch: 1}},
	}, &v.RequestState{})
	checkError(t, err, "RUN_INACTIVE")

	// 3. transition with inp.Action == nil on managed & recovery-locked targets must return INVALID_PLAN, never panic.
	for _, recov := range []string{"", "run-prev"} {
		st := v.TargetState{Application: &v.ApplicationState{Mode: "active", RecoveryRun: recov}}
		err := e.transition(ctx, &st, v.Request{
			Target:  target,
			Subject: "agent",
			Command: v.Command{Kind: "operation", Input: v.Input{Target: &target}},
		}, &v.RequestState{})
		checkError(t, err, "INVALID_PLAN")
	}

	// 4. prepareHistoricalRestore with source.Release == nil and active app (RecoveryRun == "") must return MANAGED_APPLICATION, never panic.
	st := v.TargetState{Application: &v.ApplicationState{Mode: "active", RecoveryRun: ""}}
	checkError(t, prepareHistoricalRestore(&st, &v.Run{ID: "undo", Target: target}, &v.Run{ID: "src", Target: target}), "MANAGED_APPLICATION")
}
