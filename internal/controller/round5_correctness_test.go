package controller

import (
	"context"
	"errors"
	"net/url"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/executor"
	"agentcd/internal/notification"
	"agentcd/internal/policy"
	"agentcd/internal/registry"
	"agentcd/internal/store"
)

type round5ExecDriver struct {
	driver
	fn func(context.Context, *executor.Task, bool)
}

func (d *round5ExecDriver) Execute(ctx context.Context, task *executor.Task, recovering bool) {
	d.fn(ctx, task, recovering)
}

type round5HookStore struct {
	store.Store
	onGet    func(kind, name string)
	onUpdate func(kind string, rec store.Record, status any) error
}

func (s round5HookStore) Get(ctx context.Context, kind, name string) (store.Record, error) {
	if s.onGet != nil {
		s.onGet(kind, name)
	}
	return s.Store.Get(ctx, kind, name)
}

func (s round5HookStore) Update(ctx context.Context, kind string, rec store.Record, status any) (store.Record, error) {
	if s.onUpdate != nil {
		if err := s.onUpdate(kind, rec, status); err != nil {
			return store.Record{}, err
		}
	}
	return s.Store.Update(ctx, kind, rec, status)
}

func TestRound5RecoverAndReconcileBackoffOnPendingBundleFault(t *testing.T) {
	ctx := t.Context()
	now := origin
	db := memory()
	tgt := v.Target{Namespace: "platform", App: "infra"}
	human := "oidc:alice@example.com"
	hctx := humanCtx(ctx, human, "sre")

	// Install valid ManifestBundle + ReleasePolicy + pending ChangeRequest for bundleSubmit.
	dig := "sha256:" + strings.Repeat("a", 64)
	bnd := v.ManifestBundle{
		Target: tgt,
		Source: v.BundleSource{Repository: "registry.example.org/platform/infra", TagPattern: "v[0-9]+"},
		Scope: v.BundleScope{
			Namespaces:  []string{"platform"},
			AllowedGVKs: []v.GVK{{Version: "v1", Kind: "ConfigMap"}},
		},
	}
	fixtureRecord(t, db, store.Bundles, bundleName(tgt), bnd, nil)
	fixtureRecord(t, db, store.Targets, tgt.ID(), tgt, v.TargetState{
		Catalog: []v.Registration{{Version: "v1", Digest: dig, ArtifactDigest: bundlePinDigest(bnd, "v1", dig), At: now}},
	})
	fixtureRecord(t, db, store.Policies, "allow", v.Policy{
		Rules: []v.Rule{{
			Subjects: []string{human}, Namespaces: []string{"platform"}, Apps: []string{"infra"},
			Actions:   []string{"read", "bundlePlan", "bundleApply"},
			Resources: map[string][]string{"ManifestBundle": {"infra"}},
		}},
	}, nil)
	cmd := v.Command{
		Kind:  "bundleSubmit",
		Input: v.Input{Target: &tgt, BundleVersion: "v1", PreviewDigest: v.Digest("dummy")},
	}
	reqID := key(now, "pending-bundle")
	reqName := v.RequestName(human, reqID)
	fixtureRecord(t, db, store.Requests, reqName, v.Request{
		ID:             reqID,
		RunID:          "run-" + reqName[4:],
		Subject:        human,
		SubjectIsHuman: true,
		Target:         tgt,
		Digest:         v.Digest(cmd),
		Command:        cmd,
		Received:       now,
		Expires:        now.Add(time.Hour),
	}, v.RequestState{State: "Pending"})

	var fetchCalls atomic.Int32
	e := New(db, policy.Engine{DB: db}, &appDriver{})
	e.Human = v.HumanPolicy{Prefixes: []string{"oidc:"}}
	e.Clock = func() time.Time { return now }
	e.BundleFetcher = func(context.Context, v.Target, string) (*registry.Bundle, error) {
		fetchCalls.Add(1)
		return nil, errors.New("registry temporarily unreachable")
	}

	// 1. Recover() MUST NOT fail startup when pending bundle request hits a transient 5xx/network error!
	if err := e.Recover(hctx); err != nil {
		t.Fatalf("Recover aborted on transient pending bundle error: %v", err)
	}
	if fetchCalls.Load() != 1 {
		t.Fatalf("expected 1 fetch during Recover, got %d", fetchCalls.Load())
	}

	// 2. First reconcile tick retries immediately and sets exponential backoff; immediate second tick MUST be skipped!
	e.Tick(hctx)
	if fetchCalls.Load() != 2 {
		t.Fatalf("expected first reconcile tick to retry once, got %d", fetchCalls.Load())
	}
	e.Tick(hctx)
	if fetchCalls.Load() != 2 {
		t.Fatalf("expected exponential backoff to skip immediate second tick, got %d", fetchCalls.Load())
	}
	// Advancing clock by 1s allows the next retry (which backs off to 2s).
	now = now.Add(time.Second)
	e.Tick(hctx)
	if fetchCalls.Load() != 3 {
		t.Fatalf("expected retry after 1s backoff, got %d", fetchCalls.Load())
	}
	now = now.Add(time.Second) // Only 1s elapsed < 2s backoff -> skipped!
	e.Tick(hctx)
	if fetchCalls.Load() != 3 {
		t.Fatalf("expected 2s backoff to skip tick at +1s, got %d", fetchCalls.Load())
	}
}

func TestRound5SubmitCanceledCtxNoPhantomPendingAndCompactNoGlobalLock(t *testing.T) {
	ctx := t.Context()
	now := origin
	db := memory()
	tgt := v.Target{Namespace: "shop", App: "orders"}
	fixtureRecord(t, db, store.Policies, "allow", v.Policy{
		Rules: []v.Rule{{
			Subjects: []string{"agent"}, Namespaces: []string{"shop"}, Apps: []string{"orders"},
			Actions:   []string{"read", "operation", "observe"},
			Resources: map[string][]string{"Deployment": {"orders"}},
		}},
	}, nil)

	// 1. Submit with already-cancelled context while waiting on target lock MUST NOT add a phantom pending entry!
	e := New(db, policy.Engine{DB: db}, &appDriver{})
	e.Clock = func() time.Time { return now }
	e.Ready.Store(true)

	kl := e.lockTarget(tgt)
	cctx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() {
		_, err := e.Submit(cctx, "agent", key(now, "canceled-before-create"), v.Command{
			Kind:  "operation",
			Input: v.Input{Target: &tgt, Action: &v.Action{Type: "observe", Name: "orders"}},
		})
		done <- err
	}()
	// Wait briefly until goroutine blocks on lockTarget, cancel ctx, then release lock.
	time.Sleep(15 * time.Millisecond)
	cancel()
	e.unlockTarget(kl)
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	e.withMu(func() {
		if len(e.pending) != 0 {
			t.Fatalf("canceled Submit polluted e.pending: %+v", e.pending)
		}
	})

	// 2. Compact() orphan revision cleanup MUST NOT hold globalMu.Lock() across K8s RPCs!
	rev := v.Revision{RunID: "run-orphan-1", Number: 1, Author: "agent", Plan: v.Plan{Steps: []v.Step{{ID: "s1"}}}}
	revName := v.RevisionName(rev.RunID, rev.Number, v.Digest(rev))
	fixtureRecord(t, db, store.Revisions, revName, rev, nil)

	var lockAcquiredDuringGet atomic.Bool
	var e2 *Engine
	hookDB := round5HookStore{
		Store: db,
		onGet: func(kind, name string) {
			if kind == store.Runs && name == "run-orphan-1" {
				// If Compact held globalMu.Lock(), lockTarget(other) (which calls globalMu.RLock()) would deadlock!
				kl := e2.lockTarget(v.Target{Namespace: "other", App: "svc"})
				e2.unlockTarget(kl)
				lockAcquiredDuringGet.Store(true)
			}
		},
	}
	e2 = New(hookDB, policy.Engine{DB: hookDB}, &appDriver{})
	e2.Clock = func() time.Time { return now }
	if err := e2.Compact(ctx); err != nil {
		t.Fatalf("Compact failed: %v", err)
	}
	if !lockAcquiredDuringGet.Load() {
		t.Fatal("expected Compact orphan revision check to execute without holding globalMu.Lock()")
	}
	if _, err := db.Get(ctx, store.Revisions, revName); !errors.Is(err, store.NotFound) {
		t.Fatalf("expected orphaned revision to be deleted, err=%v", err)
	}
}

func TestRound5WorkerCheckpointShedsPayloadAndStopsOnPermanent4xx(t *testing.T) {
	ctx := t.Context()
	now := origin
	db := memory()
	tgt := v.Target{Namespace: "shop", App: "orders"}
	runID := "run-shed"
	opID := "op-shed"
	r := &v.Run{
		ID:      runID,
		Target:  tgt,
		Subject: "agent",
		State:   v.Running,
		Control: v.Control{Mode: v.Managed, Epoch: 1, Holder: "agent"},
		Plan:    v.Plan{Steps: []v.Step{{ID: "s1", Action: v.Action{Type: "observe", Name: "orders"}}}},
		Steps: []v.Attempt{{
			StepID: "s1", Iteration: 1, Number: 1, Epoch: 1,
			Operation: v.Operation{ID: opID, Type: "observe", State: v.Started, Sent: true},
		}},
	}
	fixtureRecord(t, db, store.Targets, tgt.ID(), tgt, v.TargetState{Run: r})
	fixtureRecord(t, db, store.Policies, "allow", v.Policy{
		Rules: []v.Rule{{
			Subjects: []string{"agent"}, Namespaces: []string{"shop"}, Apps: []string{"orders"},
			Actions: []string{"read", "observe"}, Resources: map[string][]string{"Deployment": {"orders"}},
		}},
	}, nil)

	// Case A: First terminal update hits STATE_LIMIT -> worker sheds Result and succeeds on retry!
	var attempts atomic.Int32
	var shedSeen atomic.Bool
	shedDB := round5HookStore{
		Store: db,
		onUpdate: func(kind string, _ store.Record, status any) error {
			if kind != store.Targets {
				return nil
			}
			n := attempts.Add(1)
			if n == 1 {
				return v.Err(422, "STATE_LIMIT", "target state exceeds capacity")
			}
			if st, ok := status.(v.TargetState); ok && st.Run != nil && len(st.Run.Steps) > 0 {
				if omitted, _ := st.Run.Steps[0].Result["omitted"].(bool); omitted {
					shedSeen.Store(true)
				}
			}
			return nil
		},
	}
	d := &round5ExecDriver{fn: func(_ context.Context, task *executor.Task, _ bool) {
		executor.Succeed(&task.Op, M{"big": strings.Repeat("x", 1024)})
	}}
	e := New(shedDB, policy.Engine{DB: shedDB}, d)
	e.Clock = func() time.Time { return now }
	w := workItem{
		RunID:   runID,
		Target:  tgt,
		Step:    r.Plan.Steps[0],
		Attempt: r.Steps[0],
	}
	if ok := e.worker(ctx, w); !ok || !shedSeen.Load() {
		t.Fatalf("expected worker to shed Result on STATE_LIMIT and succeed, ok=%v shedSeen=%v", ok, shedSeen.Load())
	}

	// Case B: Permanent 422 persists even after shedding -> worker exits cleanly instead of infinite 350ms spin!
	permCalls := atomic.Int32{}
	permDB := round5HookStore{
		Store: db,
		onUpdate: func(kind string, _ store.Record, _ any) error {
			if kind == store.Targets {
				permCalls.Add(1)
				return v.Err(422, "STATE_LIMIT", "still too large")
			}
			return nil
		},
	}
	// Reset target state back to Started.
	rec, _ := db.Get(ctx, store.Targets, tgt.ID())
	_, _ = db.Update(ctx, store.Targets, rec, v.TargetState{Run: r})
	ePerm := New(permDB, policy.Engine{DB: permDB}, d)
	ePerm.Clock = func() time.Time { return now }
	wctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if ok := ePerm.worker(wctx, w); ok {
		t.Fatal("expected worker to return false on persistent permanent 422")
	}
	if permCalls.Load() != 2 {
		t.Fatalf("expected exactly 2 persist attempts (original + shed retry), got %d", permCalls.Load())
	}
}

func TestRound5HumanEmergencyControlsAndCrossTargetOracleAndReadOnlyJob(t *testing.T) {
	ctx := t.Context()
	now := origin
	db := memory()
	tgt := v.Target{Namespace: "data", App: "pg"}
	otherTgt := v.Target{Namespace: "other", App: "app"}
	human := "oidc:alice@example.com"
	ai := "system:serviceaccount:other:bot"
	hctx := humanCtx(ctx, human, "sre")

	// Corrupt/conflicting DeliveryApplication + ManifestBundle on tgt (so targetApprovalPolicy returns 409 OWNERSHIP_CONFLICT).
	fixtureRecord(t, db, store.Applications, applicationName(tgt), v.Application{Target: tgt}, nil)
	fixtureRecord(t, db, store.Bundles, bundleName(tgt), v.ManifestBundle{Target: tgt}, nil)

	// Active run on tgt that human must be able to pause in an emergency AND run read-only diagnostic job on!
	imgHash := "registry.example.org/data/pg@sha256:" + strings.Repeat("a", 64)
	roTpl := v.JobTemplate{
		Name: "diag", Purpose: "check", ReadOnly: true, Image: imgHash, Interpreter: "/bin/sh",
		ServiceAccount: "diag-sa", Script: "echo ok",
	}
	fixtureRecord(t, db, store.Policies, "allow", v.Policy{
		Rules: []v.Rule{
			{
				Subjects: []string{human}, Namespaces: []string{"data"}, Apps: []string{"pg"},
				Actions: []string{"read", "control", "pause", "operation", "job"},
				Jobs:    []v.JobTemplate{roTpl},
			},
			{
				Subjects: []string{ai}, Namespaces: []string{"other"}, Apps: []string{"app"},
				Actions: []string{"read", "operation", "rollback"},
			},
		},
	}, nil)
	run := &v.Run{
		ID:      "run-emergency",
		Target:  tgt,
		Subject: human,
		State:   v.Waiting,
		Control: v.Control{Mode: v.Managed, Epoch: 1, Holder: human},
		Plan:    v.Plan{Steps: []v.Step{{ID: "s1", Action: v.Action{Type: "decision"}}}},
		Steps:   []v.Attempt{{StepID: "s1", Iteration: 1, Operation: v.Operation{ID: "op-1", Type: "decision", State: v.Waiting}}},
	}
	fixtureRecord(t, db, store.Targets, tgt.ID(), tgt, v.TargetState{Run: run})
	fixtureRecord(t, db, store.Runs, run.ID, v.RunRef{ID: run.ID, Target: tgt, Subject: human}, *run)

	e := New(db, policy.Engine{DB: db}, &appDriver{})
	e.Human = v.HumanPolicy{Prefixes: []string{"oidc:"}}
	e.Clock = func() time.Time { return now }
	e.Ready.Store(true)

	// 1. Verified human emergency pause MUST succeed even though target has conflicting App+Bundle declarations!
	if _, err := e.Submit(hctx, human, key(now, "human-pause"), v.Command{
		Kind:  "control",
		Input: v.Input{RunID: run.ID, BaseRevision: 0, Epoch: 1, Control: "pause", Reason: "emergency"},
	}); err != nil {
		t.Fatalf("verified human emergency pause blocked by broken targetApprovalPolicy: %v", err)
	}

	// 2. Non-human cross-target rollback SourceRunID MUST return 404 NOT_FOUND (NOT HUMAN_APPROVAL_REQUIRED oracle)!
	secretHumanRun := &v.Run{
		ID:      "run-secret-human",
		Target:  tgt,
		Subject: human,
		State:   v.Completed,
		Release: &v.ReleaseRecord{ApprovalPolicy: v.ApprovalPolicy{Mode: "independent", RequireHuman: true}},
	}
	fixtureRecord(t, db, store.Runs, secretHumanRun.ID, v.RunRef{ID: secretHumanRun.ID, Target: tgt, Subject: human}, *secretHumanRun)
	_, err := e.Submit(ctx, ai, key(now, "oracle-probe"), v.Command{
		Kind:  "operation",
		Input: v.Input{Target: &otherTgt, Action: &v.Action{Type: "rollback", SourceRunID: secretHumanRun.ID}},
	})
	checkError(t, err, "NOT_FOUND")

	// 3. Standalone read-only diagnostic job MUST skip targetApprovalPolicy and succeed even on conflicted target!
	// Clear the paused run on tgt so standalone operation can start.
	rec, _ := db.Get(ctx, store.Targets, tgt.ID())
	_, _ = db.Update(ctx, store.Targets, rec, v.TargetState{})
	if _, err := e.Submit(hctx, human, key(now, "ro-diag"), v.Command{
		Kind:  "operation",
		Input: v.Input{Target: &tgt, Action: &v.Action{Type: "job", Template: "diag"}},
	}); err != nil {
		t.Fatalf("read-only diagnostic job failed due to targetApprovalPolicy: %v", err)
	}
}

func TestRound5DelegatedOperationAndStandaloneEvidenceRequireHumanGuards(t *testing.T) {
	ctx := t.Context()
	// Start at 10:00 UTC (inside 09:00-11:00 window, outside 01:00-05:00 window).
	now := origin
	db := memory()
	tgt := v.Target{Namespace: "data", App: "pg"}
	human := "oidc:alice@example.com"
	hctx := humanCtx(ctx, human, "sre")
	imgHash := "registry.example.org/data/pg@sha256:" + strings.Repeat("a", 64)
	mutTpl := v.JobTemplate{
		Name: "pg-stepdown", Purpose: "migration", ReadOnly: false, Image: imgHash, Interpreter: "/bin/sh",
		ServiceAccount: "dba-sa", Script: "echo mut",
		Effect: &v.JobEffect{Type: "external", Reversibility: "irreversible", Verification: "externalReceipt", Instructions: "verify"},
	}

	makeApp := func(ap v.ApprovalPolicy) v.Application {
		app := managedApp()
		app.Target = tgt
		app.Approval = ap
		return app
	}
	fixtureRecord(t, db, store.Policies, "allow", v.Policy{
		Rules: []v.Rule{{
			Subjects: []string{human}, Namespaces: []string{"data"}, Apps: []string{"pg"},
			Actions:   []string{"read", "operation", "job", "observe", "restart", "control", "takeover"},
			Resources: map[string][]string{"Deployment": {"pg"}},
			Jobs:      []v.JobTemplate{mutTpl},
		}},
	}, nil)

	e := New(db, policy.Engine{DB: db}, &appDriver{})
	e.Human = v.HumanPolicy{Prefixes: []string{"oidc:"}}
	e.Clock = func() time.Time { return now }
	e.Ready.Store(true)

	// 1. Standalone operation on RequireHuman=true, Mode="evidence", StartUTC="01:00", EndUTC="05:00" (closed at 10:00!)
	// MUST reject WINDOW_CLOSED even though Required() == 0!
	fixtureRecord(t, db, store.Applications, applicationName(tgt), makeApp(v.ApprovalPolicy{
		Mode: "evidence", RequireHuman: true, StartUTC: "01:00", EndUTC: "05:00",
	}), nil)
	_, err := e.Submit(hctx, human, key(now, "closed-win"), v.Command{
		Kind:  "operation",
		Input: v.Input{Target: &tgt, Action: &v.Action{Type: "job", Template: "pg-stepdown"}, Reason: "switchover", EvidenceRefs: []string{"ticket/1"}},
	})
	checkError(t, err, "WINDOW_CLOSED")

	// Open the window (09:00-11:00) -> missing evidence MUST fail EVIDENCE_REQUIRED!
	appRec, _ := db.Get(ctx, store.Applications, applicationName(tgt))
	_ = db.Delete(ctx, store.Applications, appRec)
	fixtureRecord(t, db, store.Applications, applicationName(tgt), makeApp(v.ApprovalPolicy{
		Mode: "evidence", RequireHuman: true, StartUTC: "09:00", EndUTC: "11:00",
	}), nil)
	_, err = e.Submit(hctx, human, key(now, "no-ev"), v.Command{
		Kind:  "operation",
		Input: v.Input{Target: &tgt, Action: &v.Action{Type: "job", Template: "pg-stepdown"}},
	})
	checkError(t, err, "EVIDENCE_REQUIRED")

	// With evidence inside window -> Submit succeeds; if window closes before dispatch, authorizeWork MUST reject WINDOW_CLOSED!
	resp, err := e.Submit(hctx, human, key(now, "with-ev"), v.Command{
		Kind:  "operation",
		Input: v.Input{Target: &tgt, Action: &v.Action{Type: "job", Template: "pg-stepdown"}, Reason: "planned", EvidenceRefs: []string{"ticket/1"}},
	})
	if err != nil {
		t.Fatalf("expected evidence standalone op to succeed inside window, got %v", err)
	}
	// Close window before worker dispatches!
	now = now.Add(2 * time.Hour)
	ticks(t, e, 2)
	gotRun, err := e.Run(hctx, human, resp.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if len(gotRun.Run.Steps) == 0 || gotRun.Run.Steps[0].Code != "WINDOW_CLOSED" || gotRun.Run.Steps[0].Sent {
		t.Fatalf("expected authorizeWork to block dispatch with WINDOW_CLOSED, got step=%+v", gotRun.Run.Steps)
	}

	// 2. Delegated operation_submit (runId != "") on RequireHuman=true, Mode="independent" run MUST reject unapproved mutating op!
	now = origin
	delRun := &v.Run{
		ID:      "run-delegated-gated",
		Target:  tgt,
		Subject: human,
		State:   v.Running,
		Control: v.Control{Mode: v.Delegated, Epoch: 2, Holder: human},
		Release: &v.ReleaseRecord{
			ApprovalPolicy: v.ApprovalPolicy{Mode: "independent", RequireHuman: true, StartUTC: "09:00", EndUTC: "11:00"},
		},
		Plan: v.Plan{Steps: []v.Step{{ID: "s1", Action: v.Action{Type: "decision"}}}},
	}
	tRec, _ := db.Get(ctx, store.Targets, tgt.ID())
	_, _ = db.Update(ctx, store.Targets, tRec, v.TargetState{Run: delRun})
	fixtureRecord(t, db, store.Runs, delRun.ID, v.RunRef{ID: delRun.ID, Target: tgt, Subject: human}, *delRun)

	_, err = e.Submit(hctx, human, key(now, "del-mut"), v.Command{
		Kind: "operation",
		Input: v.Input{
			RunID: delRun.ID, BaseRevision: 0, Epoch: 2,
			Action: &v.Action{Type: "job", Template: "pg-stepdown"},
		},
	})
	checkError(t, err, "APPROVAL_REQUIRED")

	// Read-only observe on the same delegated run MUST STILL be allowed!
	if _, err := e.Submit(hctx, human, key(now, "del-ro"), v.Command{
		Kind: "operation",
		Input: v.Input{
			RunID: delRun.ID, BaseRevision: 0, Epoch: 2,
			Action: &v.Action{Type: "observe", Name: "pg"},
		},
	}); err != nil {
		t.Fatalf("read-only delegated observe should remain allowed: %v", err)
	}
}

type failingNotificationSink struct {
	onSend func()
}

func (s *failingNotificationSink) Type() string                                           { return "webhook" }
func (s *failingNotificationSink) ValidateURL(*url.URL, notification.ResolvedCreds) error { return nil }
func (s *failingNotificationSink) Deliver(context.Context, notification.ResolvedCreds, notification.RenderContext) notification.DeliveryResult {
	if s.onSend != nil {
		s.onSend()
	}
	return notification.DeliveryResult{FailureCode: "HTTP_500", Retryable: true}
}

func TestRound5PolicyDeliveryFloorGuardAndVoteReplacementAndRunActionsParity(t *testing.T) {
	ctx := t.Context()
	now := origin
	db := memory()
	tgt := v.Target{Namespace: "shop", App: "orders"}
	polName, dstName := "ops", "hook"
	keyStr := polName + "/" + dstName

	// 1. deliverPolicyEvent MUST NOT regress Ack below curLog.Floor when an in-flight event is trimmed while failing!
	fixtureRecord(t, db, store.NotificationPolicies, polName, v.NotificationPolicy{
		Targets:      v.NotificationTargets{Namespaces: []string{tgt.Namespace}, Apps: []string{tgt.App}},
		Destinations: []v.NotificationDestination{{Name: dstName, Type: "webhook", SecretRef: "sec"}},
	}, nil)
	fixtureRecord(t, db, store.Targets, tgt.ID(), tgt, v.TargetState{
		Feed: v.EventLog{
			Floor:    0,
			Sequence: 5,
			Tail: []v.DeliveryEvent{
				{ID: "1.ev", Sequence: 1, At: now, Type: "release.started", Routes: []string{keyStr}},
				{ID: "2.ev", Sequence: 2, At: now.Add(time.Second), Type: "release.progress"},
				{ID: "3.ev", Sequence: 3, At: now.Add(2 * time.Second), Type: "release.progress"},
				{ID: "4.ev", Sequence: 4, At: now.Add(3 * time.Second), Type: "release.progress"},
				{ID: "5.ev", Sequence: 5, At: now.Add(4 * time.Second), Type: "release.completed", Routes: []string{keyStr}},
			},
			PolicyPins: []v.PolicyDeliveryPin{{Key: keyStr, Ack: 0, Pending: 2}},
		},
	})
	ndName := v.NotificationDeliveryName(tgt, polName, dstName)
	fixtureRecord(t, db, store.NotificationDeliveries, ndName,
		v.NotificationDeliverySpec{Target: tgt, Policy: polName, Destination: dstName},
		v.NotificationDeliveryStatus{Route: "https://hook.example.com/events", Standard: v.WebhookState{Pending: 2}},
	)
	e := New(db, policy.Engine{DB: db}, &appDriver{})
	e.Clock = func() time.Time { return now }
	e.NotificationSecrets = notification.StaticSecrets{"sec": {URL: "https://hook.example.com/events"}}
	e.NotificationSinks = map[string]notification.Sink{
		"webhook": &failingNotificationSink{
			onSend: func() {
				// Simulate trimEvents advancing curLog.Floor to 3 while sequence 1 is in flight!
				rec, _ := db.Get(ctx, store.Targets, tgt.ID())
				st := decStat[v.TargetState](rec)
				st.Feed.Floor = 3
				st.Feed.Tail = st.Feed.Tail[3:]
				_, _ = db.Update(ctx, store.Targets, rec, st)
			},
		},
	}
	if _, err := e.deliverPolicyEvent(ctx, tgt, keyStr, standardLane); err != nil {
		t.Fatalf("deliverPolicyEvent failed: %v", err)
	}
	ndRow, err := db.Get(ctx, store.NotificationDeliveries, ndName)
	if err != nil {
		t.Fatal(err)
	}
	nd := decStat[v.NotificationDeliveryStatus](ndRow)
	if nd.Standard.Delivery.Ack < 3 {
		t.Fatalf("deliverPolicyEvent regressed Ack=%d below curLog.Floor=3", nd.Standard.Delivery.Ack)
	}
	if nd.Standard.DeadCount != 1 {
		t.Fatalf("expected failed trimmed event to be quarantined as dead letter, got DeadCount=%d", nd.Standard.DeadCount)
	}

	// 2. recordTransitions MUST emit run.reviewed when a replacement vote replaces an expired vote of equal length (1 == 1)!
	before := &v.Run{
		ID: "run-vote", Target: tgt, State: v.Waiting,
		Steps: []v.Attempt{{
			StepID: "review100", Iteration: 1,
			Operation: v.Operation{ID: "op-g", Type: "decision", State: v.Waiting},
			Review: &v.GateReview{
				Status: "Pending", Digest: "dig-1",
				Votes: []v.Vote{{Reviewer: "oidc:bob@example.com", Mode: "approve", IsHuman: true, At: now.Add(-10 * time.Minute)}},
			},
		}},
	}
	after := clone(*before)
	after.Steps[0].Review.Votes = []v.Vote{{Reviewer: "oidc:carol@example.com", Mode: "approve", IsHuman: true, At: now}}
	st := v.TargetState{Run: &after}
	e.recordTransitions(ctx, before, &st)
	if !slices.ContainsFunc(st.Feed.Tail, func(ev v.DeliveryEvent) bool { return ev.Type == "run.reviewed" }) {
		t.Fatalf("recordTransitions missed run.reviewed on replacement vote: %+v", st.Feed.Tail)
	}

	// 3. runActions MUST advertise run_decide(continue) for:
	// (a) already-Approved dual gate even for a voter/human without approve permission;
	// (b) independent AI-drafted gate whose prior vote expired (gate deadline still open).
	img := "registry.example.org/shop/orders@sha256:" + strings.Repeat("a", 64)
	alice, bob, ai := "oidc:alice@example.com", "oidc:bob@example.com", "system:serviceaccount:shop:ai"
	db2 := memory()
	fixtureRecord(t, db2, store.Policies, "p", v.Policy{
		Rules: []v.Rule{
			{Subjects: []string{alice}, Namespaces: []string{"shop"}, Apps: []string{"orders"}, Actions: []string{"read", "decide", "approve"}},
			{Subjects: []string{bob}, Namespaces: []string{"shop"}, Apps: []string{"orders"}, Actions: []string{"read", "decide"}}, // no approve!
		},
	}, nil)
	e2 := New(db2, policy.Engine{DB: db2}, &appDriver{})
	e2.Human = v.HumanPolicy{Prefixes: []string{"oidc:"}}
	e2.Clock = func() time.Time { return now }
	auth2, _ := policy.Snapshot(ctx, e2.Policy)

	// (a) Dual already-Approved gate: bob (no approve perm) should still see continue!
	dl := now.Add(10 * time.Minute)
	rDual := &v.Run{
		ID: "run-dual-ok", Target: tgt, State: v.Waiting,
		Control: v.Control{Mode: v.Managed, Holder: ai},
		Release: &v.ReleaseRecord{
			ApprovalPolicy: v.ApprovalPolicy{Mode: "dual", RequireHuman: true, TTLSeconds: 600},
			Approval:       &v.Approval{Proposal: v.Proposal{Subject: ai, Policy: v.ApprovalPolicy{Mode: "dual", RequireHuman: true, TTLSeconds: 600}}},
			Candidate:      v.VersionRef{Version: "v2", Image: img},
		},
		Steps: []v.Attempt{{StepID: "review100", Iteration: 1, Operation: v.Operation{ID: "op-g", Type: "decision", State: v.Waiting, Deadline: &dl}}},
	}
	gDual := e2.gateReview(rDual, &rDual.Steps[0])
	rDual.Steps[0].Review = &v.GateReview{
		Digest: gDual.Digest, Status: "Approved",
		Votes: []v.Vote{
			{Reviewer: alice, Mode: "approve", IsHuman: true, At: now},
			{Reviewer: "oidc:carol@example.com", Mode: "approve", IsHuman: true, At: now},
		},
	}
	invDual := e2.runActions(ctx, auth2, bob, rDual, nil, &v.Response{}, true)
	if !slices.ContainsFunc(invDual, func(it invocation) bool {
		return it.Tool == "run_decide" && slices.Contains(it.Choices, "continue")
	}) {
		t.Fatalf("runActions hid run_decide(continue) for already-Approved dual gate: %+v", invDual)
	}

	// (b) Independent AI-drafted gate with an expired prior vote: alice (has approve) CAN still continue!
	rIndep := clone(*rDual)
	rIndep.Release.ApprovalPolicy = v.ApprovalPolicy{Mode: "independent", RequireHuman: true, TTLSeconds: 60}
	rIndep.Release.Approval.Policy = rIndep.Release.ApprovalPolicy
	rIndep.Steps[0].Review = nil
	gIndep := e2.gateReview(&rIndep, &rIndep.Steps[0])
	rIndep.Steps[0].Review = &v.GateReview{
		Digest: gIndep.Digest, Status: "Pending",
		Votes: []v.Vote{{Reviewer: "oidc:carol@example.com", Mode: "approve", IsHuman: true, At: now.Add(-2 * time.Minute)}},
	}
	invIndep := e2.runActions(ctx, auth2, alice, &rIndep, nil, &v.Response{}, true)
	if !slices.ContainsFunc(invIndep, func(it invocation) bool {
		return it.Tool == "run_decide" && slices.Contains(it.Choices, "continue")
	}) {
		t.Fatalf("runActions hid run_decide(continue) for independent gate with expired prior vote: %+v", invIndep)
	}
}

func TestRound5InboxWatchBurstCoalescing(t *testing.T) {
	e := New(memory(), policy.Engine{DB: memory()}, &appDriver{})
	var probes atomic.Int32
	done := make(chan error, 1)
	go func() {
		done <- e.pollWait(t.Context(), inboxWatch, 350*time.Millisecond, 5*time.Second, func(_ context.Context, _ bool) (bool, error) {
			probes.Add(1)
			return false, nil
		})
	}()
	// Spam 30 global inboxWatch broadcasts over 150ms.
	for range 30 {
		time.Sleep(5 * time.Millisecond)
		e.broadcast(inboxWatch)
	}
	if err := <-done; err != nil {
		t.Fatalf("pollWait error: %v", err)
	}
	// Initial probe + 1 immediate wakeup + final deadline probe = ~3 probes (NOT 30!).
	if got := probes.Load(); got > 5 {
		t.Fatalf("inboxWatch burst triggered %d probes (expected coalesced <= 5)", got)
	}
}
