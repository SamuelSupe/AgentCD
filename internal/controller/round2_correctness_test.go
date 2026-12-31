package controller

import (
	"context"
	"encoding/json"
	"errors"
	"net/url"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/notification"
	"agentcd/internal/policy"
	"agentcd/internal/store"
)

type round2ListErrStore struct {
	store.Store
	failKind string
	err      error
}

func (s round2ListErrStore) List(ctx context.Context, kind string) ([]store.Record, error) {
	if kind == s.failKind {
		return nil, s.err
	}
	return s.Store.List(ctx, kind)
}

type round2InterceptTargetStore struct {
	store.Store
	onGet func(kind, name string)
}

func (s round2InterceptTargetStore) Get(ctx context.Context, kind, name string) (store.Record, error) {
	rec, err := s.Store.Get(ctx, kind, name)
	if err == nil && s.onGet != nil {
		s.onGet(kind, name)
	}
	return rec, err
}

type round2SinkFunc func(ctx context.Context, creds notification.ResolvedCreds, rc notification.RenderContext) notification.DeliveryResult

func (f round2SinkFunc) Type() string                                           { return "webhook" }
func (f round2SinkFunc) ValidateURL(*url.URL, notification.ResolvedCreds) error { return nil }

func (f round2SinkFunc) Deliver(ctx context.Context, creds notification.ResolvedCreds, rc notification.RenderContext) notification.DeliveryResult {
	return f(ctx, creds, rc)
}

func TestRound2DeliverPolicyEventDoesNotDropConcurrentEmitOrDuplicateAcrossLanes(t *testing.T) {
	ctx := t.Context()
	db := memory()
	tgt := v.Target{Namespace: "shop", App: "orders"}
	polName, dstName := "ops-pol", "ops-hook"
	key := polName + "/" + dstName
	fixtureRecord(t, db, store.NotificationPolicies, polName, v.NotificationPolicy{
		Targets:      v.NotificationTargets{Namespaces: []string{tgt.Namespace}, Apps: []string{tgt.App}},
		Destinations: []v.NotificationDestination{{Name: dstName, Type: "webhook", SecretRef: "hook-sec"}},
	}, nil)

	// 1. Concurrent emit arriving between item.ID == "" scan and lockDelivery must NOT be skipped.
	now := origin
	state := v.TargetState{
		Feed: v.EventLog{
			Sequence: 1,
			Tail: []v.DeliveryEvent{{
				ID: "1.ev", Sequence: 1, At: now, Type: "release.started", Routes: []string{key},
			}},
			PolicyPins: []v.PolicyDeliveryPin{{Key: key, Ack: 0, Pending: 1}},
		},
	}
	fixtureRecord(t, db, store.Targets, tgt.ID(), tgt, state)

	var injected bool
	wrapped := round2InterceptTargetStore{
		Store: db,
		onGet: func(kind, name string) {
			// Inject a new incident event right before deliverPolicyEvent reloads curLog under lockDelivery.
			if kind == store.NotificationDeliveries && !injected {
				injected = true
				row, err := db.Get(ctx, store.Targets, tgt.ID())
				if err != nil {
					return
				}
				st := decStat[v.TargetState](row)
				st.Feed.Sequence = 2
				st.Feed.Tail = append(st.Feed.Tail, v.DeliveryEvent{
					ID: "2.inc", Sequence: 2, At: now.Add(time.Second), Type: "recovery.failed", Routes: []string{key},
				})
				st.Feed.PolicyPins[0].Pending = 2
				_, _ = db.Update(ctx, store.Targets, row, st)
			}
		},
	}
	e := New(wrapped, policy.Engine{DB: db}, &appDriver{})
	e.Clock = func() time.Time { return now }
	e.NotificationSecrets = notification.StaticSecrets{"hook-sec": {URL: "https://hooks.example.org/a"}}
	var delivered []string
	var mu sync.Mutex
	e.NotificationSinks = map[string]notification.Sink{
		"webhook": round2SinkFunc(func(_ context.Context, _ notification.ResolvedCreds, rc notification.RenderContext) notification.DeliveryResult {
			mu.Lock()
			delivered = append(delivered, rc.Event.ID)
			mu.Unlock()
			return notification.DeliveryResult{}
		}),
	}
	e.Ready.Store(true)

	// Incident lane initially sees seq 1 (standard event -> item.ID == ""), while seq 2 (incident) arrives concurrently.
	delay, err := e.deliverPolicyEvent(ctx, tgt, key, incidentLane)
	if err != nil {
		t.Fatalf("deliverPolicyEvent(incident) failed: %v", err)
	}
	if delay < 0 {
		t.Fatalf("expected incident lane to remain due for concurrently emitted seq 2, got delay=%v", delay)
	}
	ndName := v.NotificationDeliveryName(tgt, polName, dstName)
	ndRow, err := db.Get(ctx, store.NotificationDeliveries, ndName)
	if err != nil {
		t.Fatal(err)
	}
	nd := decStat[v.NotificationDeliveryStatus](ndRow)
	if nd.Incidents.Delivery.Ack != 1 || nd.Incidents.Pending != 1 {
		t.Fatalf("concurrent incident event was dropped! Incidents=%+v", nd.Incidents)
	}

	// 2. Cross-lane refreshOtherPolicyLane advancing standard.Ack from 0 to 1 while standard delivers seq 3
	// must NOT abort ack persistence and cause duplicate delivery!
	row, _ := db.Get(ctx, store.Targets, tgt.ID())
	st := decStat[v.TargetState](row)
	st.Feed.Sequence = 3
	st.Feed.Tail = append(st.Feed.Tail, v.DeliveryEvent{
		ID: "3.std", Sequence: 3, At: now.Add(2 * time.Second), Type: "release.completed", Routes: []string{key},
	})
	st.Feed.Tail = st.Feed.Tail[1:] // drop seq 1 so seq 2 (incident) and seq 3 (standard) remain
	st.Feed.Floor = 1
	_, _ = db.Update(ctx, store.Targets, row, st)
	ndRow, _ = db.Get(ctx, store.NotificationDeliveries, ndName)
	nd = decStat[v.NotificationDeliveryStatus](ndRow)
	nd.Standard.Delivery = v.EventDelivery{Ack: 1}
	nd.Incidents.Delivery = v.EventDelivery{Ack: 1}
	_, _ = db.Update(ctx, store.NotificationDeliveries, ndRow, nd)

	e2 := New(db, policy.Engine{DB: db}, &appDriver{})
	e2.Clock = func() time.Time { return now }
	e2.NotificationSecrets = e.NotificationSecrets
	var stdCount int
	e2.NotificationSinks = map[string]notification.Sink{
		"webhook": round2SinkFunc(func(_ context.Context, _ notification.ResolvedCreds, rc notification.RenderContext) notification.DeliveryResult {
			if rc.Event.ID == "3.std" {
				stdCount++
				// Simulate incident lane running concurrently and fast-forwarding standard.Delivery.Ack from 1 -> 2.
				r, _ := db.Get(ctx, store.NotificationDeliveries, ndName)
				cur := decStat[v.NotificationDeliveryStatus](r)
				cur.Standard.Delivery.Ack = 2
				_, _ = db.Update(ctx, store.NotificationDeliveries, r, cur)
			}
			return notification.DeliveryResult{}
		}),
	}
	e2.Ready.Store(true)
	if _, err := e2.deliverPolicyEvent(ctx, tgt, key, standardLane); err != nil {
		t.Fatalf("standard deliverPolicyEvent failed: %v", err)
	}
	if _, err := e2.deliverPolicyEvent(ctx, tgt, key, standardLane); err != nil {
		t.Fatalf("second standard deliverPolicyEvent failed: %v", err)
	}
	if stdCount != 1 {
		t.Fatalf("expected 3.std delivered once despite benign cross-lane ack advance, got %d", stdCount)
	}
}

func TestRound2ApplyNotifyControlMigratesBothLanesAndPropagatesRouterErrors(t *testing.T) {
	ctx := t.Context()
	db := memory()
	tgt := v.Target{Namespace: "shop", App: "orders"}
	polName, dstName := "ops-pol", "ops-hook"
	key := polName + "/" + dstName
	fixtureRecord(t, db, store.NotificationPolicies, polName, v.NotificationPolicy{
		Targets:      v.NotificationTargets{Namespaces: []string{tgt.Namespace}, Apps: []string{tgt.App}},
		Destinations: []v.NotificationDestination{{Name: dstName, Type: "webhook", SecretRef: "hook-sec"}},
	}, nil)
	fixtureRecord(t, db, store.Policies, "allow", v.Policy{Rules: []v.Rule{{
		Subjects: []string{"ops"}, Namespaces: []string{tgt.Namespace}, Apps: []string{tgt.App},
		Actions: []string{"read", "delivery"},
	}}}, nil)

	oldCreds := notification.ResolvedCreds{URL: "https://hooks.example.org/old"}
	newCreds := notification.ResolvedCreds{URL: "https://hooks.example.org/new"}
	oldRoute, newRoute := oldCreds.RouteFor("webhook"), newCreds.RouteFor("webhook")

	log := &v.EventLog{
		Sequence: 2,
		Tail: []v.DeliveryEvent{
			{ID: "1.std", Sequence: 1, At: origin, Type: "release.started", Routes: []string{key}},
			{ID: "2.inc", Sequence: 2, At: origin, Type: "recovery.failed", Routes: []string{key}},
		},
		PolicyPins: []v.PolicyDeliveryPin{{Key: key, Ack: 0, Pending: 2}},
	}
	ndName := v.NotificationDeliveryName(tgt, polName, dstName)
	fixtureRecord(t, db, store.NotificationDeliveries, ndName,
		v.NotificationDeliverySpec{Target: tgt, Policy: polName, Destination: dstName},
		v.NotificationDeliveryStatus{
			Provider:  "webhook",
			Route:     oldRoute,
			Standard:  v.WebhookState{Pending: 1, Delivery: v.EventDelivery{Ack: 0}},
			Incidents: v.WebhookState{Pending: 1, Delivery: v.EventDelivery{Ack: 0}},
		},
	)

	e := New(db, policy.Engine{DB: db}, &appDriver{})
	e.Clock = func() time.Time { return origin }
	e.NotificationSecrets = notification.StaticSecrets{"hook-sec": newCreds}
	e.Ready.Store(true)

	// Migrate standard lane first, then incident lane — second call must NOT fail after nd.Route updates.
	reqStd := v.Request{RunID: "run-mig-std", Command: v.Command{Kind: "notifyControl", Input: v.Input{
		Target: &tgt, Policy: polName, Destination: dstName, Lane: "standard", Mode: "migrate",
		FromRoute: oldRoute, ToRoute: newRoute, Reason: "rotate secret",
	}}}
	if err := e.applyNotifyControl(ctx, tgt, log, reqStd); err != nil {
		t.Fatalf("standard lane migration failed: %v", err)
	}
	// Simulate standard lane completing and clearing Standard.Transfer before incident lane migrates!
	ndRow, _ := db.Get(ctx, store.NotificationDeliveries, ndName)
	nd := decStat[v.NotificationDeliveryStatus](ndRow)
	nd.Standard.Transfer = nil
	nd.Standard.Pending = 0
	_, _ = db.Update(ctx, store.NotificationDeliveries, ndRow, nd)
	reqInc := v.Request{RunID: "run-mig-inc", Command: v.Command{Kind: "notifyControl", Input: v.Input{
		Target: &tgt, Policy: polName, Destination: dstName, Lane: "incident", Mode: "migrate",
		FromRoute: oldRoute, ToRoute: newRoute, Reason: "rotate secret",
	}}}
	if err := e.applyNotifyControl(ctx, tgt, log, reqInc); err != nil {
		t.Fatalf("incident lane migration failed after standard lane finished draining: %v", err)
	}

	// Transient NotificationPolicies DB list error must propagate rather than silently returning 0 policies.
	errDB := round2ListErrStore{Store: db, failKind: store.NotificationPolicies, err: errors.New("apiserver unavailable")}
	eErr := New(errDB, policy.Engine{DB: db}, &appDriver{})
	eErr.Clock = func() time.Time { return origin }
	if _, err := eErr.NotificationPreview(ctx, "ops", tgt, ""); err == nil {
		t.Fatal("NotificationPreview swallowed transient NotificationPolicies list error")
	}
	if err := eErr.emit(ctx, tgt, &v.EventLog{}, v.DeliveryEvent{Type: "release.started"}); err == nil {
		t.Fatal("emit swallowed transient NotificationPolicies list error")
	}
}

func TestRound2RecoveryRequiredAllowsReplacementActorAndRecheckableSkipsBundleApply(t *testing.T) {
	ctx := t.Context()
	db := memory()
	tgt := v.Target{Namespace: "shop", App: "orders"}
	fixtureRecord(t, db, store.Policies, "replace-pol", v.Policy{Rules: []v.Rule{{
		Subjects: []string{"backup-sre"}, Namespaces: []string{tgt.Namespace}, Apps: []string{tgt.App},
		Actions: []string{"read", "control", "rollback", "resolve", "replace"},
	}}}, nil)

	// Finished run in RecoveryRequired held by original-sre whose rollback failed on step 0.
	ended := origin
	run := &v.Run{
		ID: "run-rec", Target: tgt, Subject: "original-sre", State: v.Failed, Revision: 1, Created: origin, EndedAt: &ended,
		Control: v.Control{Mode: v.Managed, Epoch: 2, Holder: "original-sre"},
		Plan:    v.Plan{Steps: []v.Step{{ID: "s1", Action: v.Action{Type: "deploy", Name: "orders", Image: "img:v2", Replicas: new(2), Track: "green", Port: 8080}}}},
		Steps: []v.Attempt{
			{StepID: "s1", Operation: v.Operation{ID: "op-1", Type: "deploy", State: v.Succeeded, Sent: true, Change: &v.Change{Resource: v.Resource{Kind: "Deployment", Name: "orders"}}}},
			{StepID: "rollback", UndoOf: "op-1", Operation: v.Operation{ID: "op-rb", Type: "rollback", State: v.Failed}},
		},
		Restore: &v.Restore{StartedAt: origin, Actor: "original-sre", State: v.Failed, Operations: []string{"op-1"}, Cursor: 0},
	}
	fixtureRecord(t, db, store.Targets, tgt.ID(), tgt, v.TargetState{Run: run})
	fixtureRecord(t, db, store.Runs, run.ID, v.RunRef{ID: run.ID, Target: tgt, Subject: run.Subject}, run)

	e := New(db, policy.Engine{DB: db}, &appDriver{})
	e.Clock = func() time.Time { return origin.Add(time.Minute) }
	e.Ready.Store(true)

	// runActions must advertise release_rollback for backup-sre holding "replace".
	auth, err := policy.Snapshot(ctx, e.Policy)
	if err != nil {
		t.Fatal(err)
	}
	actions := e.runActions(ctx, auth, "backup-sre", run, nil, nil, true)
	if !slices.ContainsFunc(actions, func(a invocation) bool { return a.Tool == "release_rollback" }) {
		t.Fatalf("expected runActions to advertise release_rollback for replacement actor, got %+v", actions)
	}

	// Submitting rollback as backup-sre must succeed (no permanent deadlock on Control.Holder).
	res, err := e.Submit(ctx, "backup-sre", key(origin, "replace-rb"), v.Command{
		Kind: "control",
		Input: v.Input{
			RunID: run.ID, BaseRevision: 1, Epoch: 2, Control: "rollback", Reason: "original holder unavailable",
		},
	})
	if err != nil {
		t.Fatalf("replacement actor rollback failed: %v", err)
	}
	if res.Run == nil || res.Run.Control.Handoff == nil || res.Run.Control.Handoff.To != "rollback" {
		t.Fatalf("expected rollback handoff for replacement actor, got %+v", res.Run)
	}

	// recheckable must skip Unknown bundleApply attempts so recovery diagnostics aren't clobbered.
	if recheckable(&v.Attempt{Operation: v.Operation{Type: "bundleApply", State: v.Unknown, Sent: true, Change: &v.Change{}}}) {
		t.Fatal("recheckable must return false for bundleApply")
	}
}

func TestRound2IdleSlotPreservesScaledDownAndDeduplicatesBlockedEvents(t *testing.T) {
	ctx := t.Context()
	db := memory()
	now := origin
	drv := newIdleSlotTestDriver()
	app := idleBlueGreenApp(300, new(0))
	fixtureRecord(t, db, store.Applications, app.Target.Namespace+"."+app.Target.App, app, nil)
	e := testEngine(t, db, drv, &now)

	promoteVersion(t, e, &now, "v1")
	promoteVersion(t, e, &now, "v2")

	// 1. Scale idle slot down after warm window, then simulate a transient InspectIdleSlot error
	// during a subsequent warm-window check (after extending ScaleDownDelaySeconds).
	now = now.Add(301 * time.Second)
	if err := e.ReconcileIdleSlot(ctx, app.Target); err != nil {
		t.Fatalf("initial ReconcileIdleSlot failed: %v", err)
	}
	// Extend warm window so now < warmUntil and inject InspectIdleSlot error; ScaledDown MUST NOT become Scheduled.
	app2 := idleBlueGreenApp(3600, new(0))
	appRow, _ := db.Get(ctx, store.Applications, app.Target.Namespace+"."+app.Target.App)
	app2.IdleSlot.TargetReplicas()
	// Lower targetReplicas check wouldn't trigger since already 0, so simulate ScalingDown state with inspect failure.
	tgtRow, _ := db.Get(ctx, store.Targets, app.Target.ID())
	st := decStat[v.TargetState](tgtRow)
	st.IdleSlot.Status = "ScalingDown"
	_, _ = db.Update(ctx, store.Targets, tgtRow, st)
	appRow.Spec, _ = json.Marshal(app2)
	_, _ = db.Update(ctx, store.Applications, appRow, nil)
	drv.inspectErr = errors.New("transient apiserver timeout")
	if err := e.ReconcileIdleSlot(ctx, app.Target); err == nil {
		t.Fatal("expected ReconcileIdleSlot to propagate InspectIdleSlot error during warm window")
	}
	tgtRow, _ = db.Get(ctx, store.Targets, app.Target.ID())
	if got := decStat[v.TargetState](tgtRow).IdleSlot.Status; got != "ScalingDown" {
		t.Fatalf("transient error clobbered IdleSlot.Status to %q, want ScalingDown", got)
	}

	// 2. Repeated ScaleIdleSlot failures with same error code must emit only ONE Blocked event!
	drv.inspectErr = nil
	drv.replicas["first"] = 2
	drv.scaleErr = v.Err(403, "FORBIDDEN", "denied")
	now = now.Add(4000 * time.Second)
	if err := e.ReconcileIdleSlot(ctx, app.Target); err != nil {
		t.Fatalf("first blocked ReconcileIdleSlot failed: %v", err)
	}
	now = now.Add(120 * time.Second)
	if err := e.ReconcileIdleSlot(ctx, app.Target); err != nil {
		t.Fatalf("second blocked ReconcileIdleSlot failed: %v", err)
	}
	tgtRow, _ = db.Get(ctx, store.Targets, app.Target.ID())
	blockedEvents := 0
	for _, ev := range decStat[v.TargetState](tgtRow).Feed.Tail {
		if ev.Type == "application.idle_slot_scaled" && ev.Status == "Blocked" {
			blockedEvents++
		}
	}
	if blockedEvents != 1 {
		t.Fatalf("expected 1 deduplicated Blocked event across retries, got %d", blockedEvents)
	}

	// 3. Partial scale-down during warm window (targetReplicas < liveReplicas < prev.Replicas):
	// records ScaledDown with TargetReplicas=liveReplicas AND still scales down to targetReplicas after warmUntil!
	drv.scaleErr = nil
	appRow, _ = db.Get(ctx, store.Applications, app.Target.Namespace+"."+app.Target.App)
	app3 := idleBlueGreenApp(7200, new(0))
	appRow.Spec, _ = json.Marshal(app3)
	_, _ = db.Update(ctx, store.Applications, appRow, nil)
	tgtRow, _ = db.Get(ctx, store.Targets, app.Target.ID())
	st = decStat[v.TargetState](tgtRow)
	st.IdleSlot = nil
	_, _ = db.Update(ctx, store.Targets, tgtRow, st)
	drv.replicas["first"] = 1 // prev.Replicas is 2, targetReplicas is 0 -> 0 < 1 < 2
	if err := e.ReconcileIdleSlot(ctx, app.Target); err != nil {
		t.Fatalf("partial warm-window ReconcileIdleSlot failed: %v", err)
	}
	tgtRow, _ = db.Get(ctx, store.Targets, app.Target.ID())
	partial := decStat[v.TargetState](tgtRow).IdleSlot
	if partial == nil || partial.Status != "ScaledDown" || partial.TargetReplicas != 1 {
		t.Fatalf("expected partial ScaledDown with TargetReplicas=1, got %+v", partial)
	}
	// Once warmUntil elapses, ReconcileIdleSlot MUST still scale from 1 down to 0!
	now = now.Add(8000 * time.Second)
	if err := e.ReconcileIdleSlot(ctx, app.Target); err != nil {
		t.Fatalf("post-warm scale-down from partial replicas failed: %v", err)
	}
	if drv.replicas["first"] != 0 {
		t.Fatalf("expected idle slot scaled down from 1 to 0 after warmUntil, still at %d", drv.replicas["first"])
	}
}

func TestRound2IsHumanExplicitClassAndHumanKillSwitch(t *testing.T) {
	e := New(memory(), policy.Engine{}, &appDriver{})
	e.Human = v.HumanPolicy{Prefixes: []string{"oidc:"}}

	// Explicit PrincipalClassAgent with IsHuman=false must NOT fall back to prefix matching.
	agentCtx := v.WithPrincipal(t.Context(), v.Principal{
		Subject: "oidc:alice@example.com", IsHuman: false, PrincipalClass: v.PrincipalClassAgent,
	})
	if e.isHuman(agentCtx, "oidc:alice@example.com") {
		t.Fatal("Engine.isHuman ignored explicit PrincipalClassAgent")
	}

	// Expired assignment on a Suspended run must NOT trigger humanKillSwitch hijack.
	expired := origin.Add(-time.Minute)
	r := &v.Run{
		ID: "run-susp", Target: target, State: v.Paused,
		Control: v.Control{
			Mode:       v.Suspended,
			Holder:     "oidc:owner",
			Assignment: &v.Assignment{Owner: "agent-a", Until: expired},
		},
	}
	reqRow := v.Request{
		ID: "req-1", Subject: "oidc:other",
		Command: v.Command{Kind: "control", Input: v.Input{Control: "pause", Reason: "check"}},
	}
	if e.humanKillSwitch(humanCtx(t.Context(), "oidc:other"), r, reqRow, origin) {
		t.Fatal("humanKillSwitch hijacked Suspended run with expired assignment")
	}

	// A human who previously approved the release MUST still be allowed to trigger emergency pause.
	rManaged := &v.Run{
		ID: "run-live", Target: target, State: v.Running,
		Control: v.Control{Mode: v.Managed, Holder: "agent-a"},
		Release: &v.ReleaseRecord{
			Approval: &v.Approval{Votes: []v.Vote{{Reviewer: "oidc:approver", IsHuman: true, Mode: "approve"}}},
		},
	}
	reqStop := v.Request{
		ID: "req-stop", Subject: "oidc:approver",
		Command: v.Command{Kind: "control", Input: v.Input{Control: "pause", Reason: "emergency stop"}},
	}
	if !e.humanKillSwitch(humanCtx(t.Context(), "oidc:approver"), rManaged, reqStop, origin) {
		t.Fatal("humanKillSwitch blocked approving human from emergency pause")
	}
}

func TestRound2BundlePoliciesRollbackAlreadyStableStandaloneOpAndExitScope(t *testing.T) {
	f := newRollbackBundleTest(t)
	e, b, human, finish := f.engine, f.spec, f.human, f.finish
	ctx, db, tgt, hctx := t.Context(), e.DB, b.Target, humanCtx(t.Context(), human)

	// 1. Standalone mutating operation_submit on a ManifestBundle target must fail with 409 BUNDLE_TARGET.
	_, err := e.Submit(hctx, human, key(origin, "raw-deploy-on-bundle"), v.Command{
		Kind: "operation",
		Input: v.Input{
			Target: &tgt,
			Action: &v.Action{Type: "config", Name: "rogue", Data: map[string]string{"a": "b"}},
		},
	})
	checkError(t, err, "BUNDLE_TARGET")

	// 2. Promote v1 -> v2, then reject rollback to currently Stable version v2 with ALREADY_STABLE.
	f.submit("v1", "v1", true)
	finish("v1")
	f.submit("v2", "v2", false)
	finish("v2")
	_, err = e.BundleRollbackPlan(ctx, human, tgt, "v2")
	checkError(t, err, "ALREADY_STABLE")

	// 3. Least-privilege bundleRollback actor (WITHOUT bundleApply grant!) must succeed end-to-end.
	rbOnly := "oidc:rb-only"
	fixtureRecord(t, db, store.Policies, "rb-only-pol", v.Policy{Rules: []v.Rule{{
		Subjects:   []string{rbOnly},
		Namespaces: []string{tgt.Namespace},
		Apps:       []string{tgt.App},
		Actions:    []string{"read", "bundleRollback"},
		Resources:  map[string][]string{"ManifestBundle": {tgt.App}},
		Images:     []string{b.Source.Repository + "@sha256:*"},
	}}}, nil)
	if _, err := e.Submit(humanCtx(ctx, rbOnly), rbOnly, key(origin, "lp-rb"), v.Command{
		Kind: "bundleRollback", Input: v.Input{Target: &tgt, BundleVersion: "v1", Reason: "least privilege rollback"},
	}); err != nil {
		t.Fatalf("least-privilege bundleRollback submission failed: %v", err)
	}
	finish("v1")

	// 4. ReleasePolicy.rules[].images MUST reject bundleRegister when repository is not allowed.
	badRepoUser := "oidc:wrong-repo"
	fixtureRecord(t, db, store.Policies, "wrong-repo-pol", v.Policy{Rules: []v.Rule{{
		Subjects:   []string{badRepoUser},
		Namespaces: []string{tgt.Namespace},
		Apps:       []string{tgt.App},
		Actions:    []string{"read", "bundleRegister"},
		Resources:  map[string][]string{"ManifestBundle": {tgt.App}},
		Images:     []string{"registry.example.org/other/repo@sha256:*"},
	}}}, nil)
	_, err = e.Submit(humanCtx(ctx, badRepoUser), badRepoUser, key(origin, "bad-repo-reg"), v.Command{
		Kind: "bundleRegister", Input: v.Input{Target: &tgt, BundleVersion: "v9", BundleDigest: "sha256:" + strings.Repeat("9", 64)},
	})
	checkError(t, err, "FORBIDDEN")

	// 5. checkImpact must NOT fail CustomResource workloads on maxScaleDelta.
	crApp := v.Application{
		Target:   v.Target{Namespace: "db", App: "pg"},
		Workload: &v.WorkloadSpec{Kind: v.WorkloadCustomResource, Name: "pg", APIVersion: "postgresql.cnpg.io/v1", ResourceKind: "Cluster"},
		Strategy: v.StrategyOperator,
		Risk:     v.RiskPolicy{MaxReplicas: 5, MaxScaleDelta: 0, MaxChangedResources: 5},
	}
	prev := v.Preview{
		Allowed: true,
		Release: &v.ReleaseRecord{
			WorkloadKind: v.WorkloadCustomResource,
			Strategy:     v.StrategyOperator,
			Risk:         crApp.Risk,
			Stable:       &v.VersionRef{Version: "v1", Replicas: 3},
			Candidate:    v.VersionRef{Version: "v2", Replicas: 0},
		},
	}
	checkImpact(&prev, crApp)
	if !prev.Allowed {
		t.Fatalf("checkImpact unexpectedly blocked CustomResource on maxScaleDelta: %+v", prev.Findings)
	}

	// 6. bundleInventory must propagate updated BindingState.BundleGVK when UID matches.
	oldGVK := v.GVK{Group: "external-secrets.io", Version: "v1beta1", Kind: "ExternalSecret"}
	newGVK := v.GVK{Group: "external-secrets.io", Version: "v1", Kind: "ExternalSecret"}
	invDB := memory()
	invTgt := v.Target{Namespace: "shop", App: "es-bnd"}
	esRes := v.Resource{Kind: "ExternalSecret", Name: "db-creds"}
	fixtureRecord(t, invDB, store.Bindings, esRes.BindingName("shop"), v.Binding{Target: invTgt, Resource: esRes},
		v.BindingState{UID: "u-es", BundleGVK: newGVK, BundleNamespace: "shop", Created: true})
	invEng := New(invDB, policy.Engine{DB: invDB}, &appDriver{})
	inv := invEng.bundleInventory(ctx, invTgt, &v.BundleState{
		Stable: &v.BundleVersionRef{Resources: []v.BundleManifestDigest{{GVK: oldGVK, Namespace: "shop", Name: "db-creds", UID: "u-es", Digest: "d1"}}},
	})
	if len(inv) != 1 || inv[0].GVK != newGVK || !inv[0].Created || inv[0].Digest != "d1" {
		t.Fatalf("bundleInventory dropped updated BundleGVK/Created: %+v", inv)
	}

	// 7. Narrowing scope.namespaces must retain out-of-scope created objects instead of failing bundleUninstall preview.
	row, _ := db.Get(ctx, store.Bundles, bundleName(tgt))
	narrowed := b
	narrowed.Scope.Namespaces = []string{"platform"} // drops "edge" namespace!
	row.Spec, _ = json.Marshal(narrowed)
	_, _ = db.Update(ctx, store.Bundles, row, nil)
	fixtureRecord(t, db, store.Policies, "uninstall-pol", v.Policy{Rules: []v.Rule{{
		Subjects: []string{human}, Namespaces: []string{tgt.Namespace}, Apps: []string{tgt.App},
		Actions: []string{"read", "bundleUninstall"}, Resources: map[string][]string{"ManifestBundle": {tgt.App}},
	}}}, nil)
	exitPlan, err := e.EnvironmentPlan(hctx, human, v.Input{Target: &tgt, Mode: "preview", EnvironmentAction: "bundleUninstall"})
	if err != nil {
		t.Fatalf("bundleUninstall preview failed after scope narrowing: %v", err)
	}
	for _, item := range exitPlan.Resources {
		if item.Namespace == "edge" && item.Operation == "delete" {
			t.Fatalf("out-of-scope object in namespace edge was planned for delete instead of retain: %+v", item)
		}
	}
}
