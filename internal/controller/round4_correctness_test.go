package controller

import (
	"context"
	"errors"
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/notification"
	"agentcd/internal/policy"
	"agentcd/internal/store"
)

type round4ErrGetStore struct {
	store.Store
	failKind string
	err      error
}

func (s round4ErrGetStore) Get(ctx context.Context, kind, name string) (store.Record, error) {
	if kind == s.failKind {
		return store.Record{}, s.err
	}
	return s.Store.Get(ctx, kind, name)
}

func TestRound4RecordProbeNeverRegressesUnknownToStarted(t *testing.T) {
	now := origin
	r := &v.Run{ID: "run-1", Control: v.Control{Epoch: 2}}
	ended := now.Add(-10 * time.Second)
	a := v.Attempt{
		StepID: "postRollback",
		Operation: v.Operation{
			ID:      "op-hook",
			Type:    "job",
			State:   v.Unknown,
			Sent:    true,
			EndedAt: &ended,
			Job:     &v.JobStatus{Name: "job-1"},
		},
		Epoch: 1, // Behind r.Control.Epoch=2 after suspend!
	}
	// ProbeOnly on a still-running K8s Job returns op.State == v.Started.
	probeOp := a.Operation
	probeOp.State, probeOp.EndedAt = v.Started, nil
	if changed := recordProbe(r, &a, v.Step{ID: "postRollback"}, probeOp, now); changed {
		t.Fatal("recordProbe unexpectedly reported change when ProbeOnly returned Started for Unknown Job")
	}
	if a.State != v.Unknown {
		t.Fatalf("recordProbe regressed Unknown Job to %s", a.State)
	}
}

func TestRound4TargetApprovalPolicyFailsClosedOnTransientError(t *testing.T) {
	ctx := t.Context()
	db := memory()
	tgt := v.Target{Namespace: "data", App: "pg"}
	errDB := round4ErrGetStore{Store: db, failKind: store.Applications, err: errors.New("apiserver timeout")}
	e := New(errDB, policy.Engine{DB: errDB}, &appDriver{})
	e.Clock = func() time.Time { return origin }
	_, _, err := e.targetApprovalPolicy(ctx, tgt)
	if err == nil {
		t.Fatal("targetApprovalPolicy swallowed transient store error (fail-open requireHuman bypass)")
	}
}

func TestRound4CheckImpactCoversOperatorCRSSA(t *testing.T) {
	app := v.Application{
		Target:   v.Target{Namespace: "data", App: "kafka"},
		Strategy: v.StrategyOperator,
		Workload: &v.WorkloadSpec{Kind: v.WorkloadCustomResource, Name: "kafka"},
		Risk:     v.RiskPolicy{MaxChangedResources: 1, OnBreach: "rollback"},
	}
	// backwardCompatible CR with additionalPermission + OnBreach=rollback must emit AUTO_ROLLBACK_DENIED.
	p := v.Preview{
		Allowed: true,
		Release: &v.ReleaseRecord{
			Strategy:          v.StrategyOperator,
			WorkloadKind:      v.WorkloadCustomResource,
			DataCompatibility: v.DataCompatibilityBackwardCompatible,
			Risk:              v.RiskPolicy{MaxChangedResources: 0, OnBreach: "rollback"},
		},
		Impacts: []v.Impact{{
			StepID: "patch", Type: "crPatch", Resource: "Kafka/kafka", Effect: "ssa", Recovery: "additionalPermission",
		}},
	}
	checkImpact(&p, app)
	hasAutoRB := slices.ContainsFunc(p.Findings, func(f v.Finding) bool { return f.Code == "AUTO_ROLLBACK_DENIED" })
	hasBlast := slices.ContainsFunc(p.Findings, func(f v.Finding) bool { return f.Code == "BLAST_RADIUS" })
	if !hasAutoRB || !hasBlast {
		t.Fatalf("expected AUTO_ROLLBACK_DENIED and BLAST_RADIUS for crPatch ssa impact, got %+v", p.Findings)
	}
}

func TestRound4RecordTransitionsNoSpuriousReviewedOnFirstAssess(t *testing.T) {
	now := origin
	before := &v.Run{
		ID:     "run-assess",
		Target: v.Target{Namespace: "shop", App: "orders"},
		State:  v.Waiting,
		Steps: []v.Attempt{{
			StepID:    "review100",
			Iteration: 1,
			Operation: v.Operation{ID: "op-1", State: v.Waiting},
		}},
	}
	after := clone(*before)
	after.Steps[0].Review = &v.GateReview{
		Status: "Pending",
		Digest: "dig-1",
		Assessments: []v.Assessment{{
			Subject: "system:serviceaccount:shop:ai", Recommendation: v.RecommendationProceed, Summary: "ok", At: now,
		}},
	}
	st := v.TargetState{Run: &after}
	e := New(memory(), policy.Engine{DB: memory()}, &appDriver{})
	e.Clock = func() time.Time { return now }
	e.recordTransitions(t.Context(), before, &st)
	var types []string
	for _, ev := range st.Feed.Tail {
		types = append(types, ev.Type)
	}
	if !slices.Contains(types, "run.assessed") {
		t.Fatalf("expected run.assessed event, got %v", types)
	}
	if slices.Contains(types, "run.reviewed") {
		t.Fatalf("spurious run.reviewed event emitted on first advisory assess: %v", types)
	}
}

func TestRound4NotificationValidateURLAndUninitializedControlAndPinSync(t *testing.T) {
	ctx := t.Context()
	db := memory()
	tgt := v.Target{Namespace: "shop", App: "orders"}
	polName, dstName := "ops", "ding"
	key := polName + "/" + dstName
	fixtureRecord(t, db, store.NotificationPolicies, polName, v.NotificationPolicy{
		Targets:      v.NotificationTargets{Namespaces: []string{tgt.Namespace}, Apps: []string{tgt.App}},
		Destinations: []v.NotificationDestination{{Name: dstName, Type: "dingtalk", SecretRef: "ding-sec"}},
	}, nil)
	fixtureRecord(t, db, store.Targets, tgt.ID(), tgt, v.TargetState{
		Feed: v.EventLog{
			Sequence: 2,
			Tail: []v.DeliveryEvent{
				{ID: "1.ev", Sequence: 1, At: origin, Type: "release.started", Routes: []string{key}},
				{ID: "2.ev", Sequence: 2, At: origin.Add(time.Second), Type: "release.completed", Routes: nil},
			},
			PolicyPins: []v.PolicyDeliveryPin{{Key: key, Ack: 1, Pending: 1}},
		},
	})

	// DingTalk secret WITHOUT signingSecret and WITHOUT allowUnsigned must fail resolveDestCreds (not ready!).
	e := New(db, policy.Engine{DB: db}, &appDriver{})
	e.Clock = func() time.Time { return origin }
	e.NotificationSecrets = notification.StaticSecrets{
		"ding-sec": {URL: "https://oapi.dingtalk.com/robot/send?access_token=tok123"},
	}
	if _, status, err := e.resolveDestCreds(ctx, "dingtalk", "ding-sec", false); err == nil || status != "secret_unavailable" {
		t.Fatalf("expected unsigned dingtalk to fail resolveDestCreds as secret_unavailable, got status=%q err=%v", status, err)
	}

	// syncPolicyPin with zero pending matching events must advance Ack to f.Sequence (preventing stuck pin).
	if err := e.syncPolicyPin(ctx, tgt, key, 1); err != nil {
		t.Fatalf("syncPolicyPin failed: %v", err)
	}
	_, st, err := e.target(ctx, tgt, false)
	if err != nil {
		t.Fatal(err)
	}
	if len(st.Feed.PolicyPins) != 1 || st.Feed.PolicyPins[0].Ack != 2 || st.Feed.PolicyPins[0].Pending != 0 {
		t.Fatalf("expected PolicyPin advanced to Ack=2 Pending=0, got %+v", st.Feed.PolicyPins)
	}

	// applyNotifyControl must reject an uninitialized NotificationDelivery (empty Status).
	ndName := v.NotificationDeliveryName(tgt, polName, dstName)
	if _, err := store.Ensure(ctx, db, store.NotificationDeliveries, ndName, v.NotificationDeliverySpec{Target: tgt, Policy: polName, Destination: dstName}); err != nil {
		t.Fatal(err)
	}
	err = e.applyNotifyControl(ctx, tgt, &st.Feed, v.Request{
		RunID: "req-iso",
		Command: v.Command{
			Kind: "notifyControl",
			Input: v.Input{
				Policy:      polName,
				Destination: dstName,
				Mode:        "isolate",
				EventID:     "1.ev",
				Reason:      "test",
			},
		},
	})
	if err == nil || !strings.Contains(err.Error(), "not initialized") {
		t.Fatalf("expected applyNotifyControl to reject uninitialized NotificationDelivery, got %v", err)
	}
	_ = policy.Grant{}
	_ = url.URL{}
}

func TestRound4RunActionsDirectDecideAndExpiredVoteGuards(t *testing.T) {
	ctx := t.Context()
	now := origin
	tgt := v.Target{Namespace: "data", App: "pg"}
	img := "registry.example.org/data/pg@sha256:" + strings.Repeat("a", 64)
	human := "oidc:alice@example.com"
	ai := "system:serviceaccount:data:ai"
	db := memory()
	fixtureRecord(t, db, store.Policies, "allow-all", v.Policy{
		Rules: []v.Rule{{
			Subjects:   []string{human},
			Namespaces: []string{"data"},
			Apps:       []string{"pg"},
			Actions:    []string{"read", "decide", "approve", "control", "takeover", "rollback", "coordinate"},
			Images:     []string{img},
		}},
	}, nil)
	e := New(db, policy.Engine{DB: db}, &appDriver{})
	e.Human = v.HumanPolicy{Prefixes: []string{"oidc:"}}
	e.Clock = func() time.Time { return now }
	r := &v.Run{
		ID:     "run-human-gate",
		Target: tgt,
		State:  v.Waiting,
		Control: v.Control{
			Mode:   v.Managed,
			Holder: ai, // Alice is NOT holder; directDecide=true because AI-drafted requireHuman!
			Assignment: &v.Assignment{
				Status: "Claimed",
				Owner:  "oidc:bob@example.com",
				Until:  now.Add(5 * time.Minute),
			},
		},
		Release: &v.ReleaseRecord{
			ApprovalPolicy: v.ApprovalPolicy{Mode: "dual", RequireHuman: true, TTLSeconds: 60},
			Approval: &v.Approval{
				Proposal: v.Proposal{
					Subject: ai,
					Policy:  v.ApprovalPolicy{Mode: "dual", RequireHuman: true, TTLSeconds: 60},
				},
			},
			Candidate: v.VersionRef{Version: "v2", Image: img},
			Stable:    &v.VersionRef{Version: "v1", Image: img},
		},
		Steps: []v.Attempt{
			{
				StepID:    "deploy",
				Iteration: 1,
				Operation: v.Operation{
					ID:     "op-deploy",
					Type:   "deploy",
					State:  v.Succeeded,
					Sent:   true,
					Change: &v.Change{Resource: v.Resource{Kind: "Deployment", Name: "pg"}, Before: v.Patch{"image": img}},
				},
			},
			{
				StepID:    "review100",
				Iteration: 1,
				Operation: v.Operation{
					ID:    "op-gate",
					Type:  "decision",
					State: v.Waiting,
				},
			},
		},
	}
	// Populate gate review with the live gate digest so gateReview genuinely evaluates Status="Expired".
	gate := e.gateReview(r, &r.Steps[1])
	if gate == nil {
		t.Fatal("expected active gateReview")
	}
	r.Steps[1].Review = &v.GateReview{
		Digest: gate.Digest,
		Status: "Pending",
		Votes:  []v.Vote{{Reviewer: "oidc:bob@example.com", Mode: "approve", IsHuman: true, At: now.Add(-2 * time.Minute)}},
	}
	if !e.humanCanDirectDecide(ctx, r, human) {
		t.Fatal("expected humanCanDirectDecide=true for AI-drafted requireHuman release")
	}
	if got := e.gateReview(r, &r.Steps[1]); got == nil || got.Status != "Expired" {
		t.Fatalf("expected Expired gateReview, got %+v", got)
	}
	auth, err := policy.Snapshot(ctx, e.Policy)
	if err != nil {
		t.Fatal(err)
	}
	inv := e.runActions(ctx, auth, human, r, nil, &v.Response{}, true)
	for _, it := range inv {
		if it.Tool == "release_rollback" {
			t.Fatalf("runActions advertised unexecutable release_rollback to non-holder %s: %+v", human, it)
		}
		if it.Tool == "run_decide" && slices.Contains(it.Choices, "continue") {
			t.Fatalf("runActions advertised run_decide(continue) with Expired dual vote: %+v", it)
		}
		if it.Tool == "run_control" && it.Arguments["control"] == "takeover" {
			t.Fatalf("runActions advertised takeover without replace under active foreign assignment: %+v", it)
		}
	}
}
