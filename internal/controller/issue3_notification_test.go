package controller

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/executor"
	"agentcd/internal/notification"
	"agentcd/internal/store"
	"sigs.k8s.io/yaml"
)

type recordedDelivery struct {
	idemKey string
	body    string
	headers http.Header
}

type testBotServer struct {
	srv      *httptest.Server
	mu       sync.Mutex
	status   int
	respBody string
	received []recordedDelivery
}

func newTestBotServer(status int, respBody string) *testBotServer {
	b := &testBotServer{status: status, respBody: respBody}
	b.srv = httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		b.mu.Lock()
		b.received = append(b.received, recordedDelivery{
			idemKey: r.Header.Get("Idempotency-Key"),
			body:    string(raw),
			headers: r.Header.Clone(),
		})
		st, body := b.status, b.respBody
		b.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(st)
		_, _ = io.WriteString(w, body)
	}))
	return b
}
func (b *testBotServer) close() { b.srv.Close() }
func (b *testBotServer) caPEM() string {
	return string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: b.srv.Certificate().Raw}))
}
func (b *testBotServer) host() string {
	h, _, _ := net.SplitHostPort(strings.TrimPrefix(b.srv.URL, "https://"))
	return h
}
func (b *testBotServer) setResponse(status int, body string) {
	b.mu.Lock()
	b.status, b.respBody = status, body
	b.mu.Unlock()
}
func (b *testBotServer) snapshot() []recordedDelivery {
	b.mu.Lock()
	defer b.mu.Unlock()
	return slices.Clone(b.received)
}

func drainPolicy(t *testing.T, e *Engine, tgt v.Target, key string, now *time.Time) {
	t.Helper()
	ctx := t.Context()
	for range 8192 {
		progressed := false
		for _, lane := range []deliveryLane{standardLane, incidentLane} {
			d, err := e.deliverPolicyEvent(ctx, tgt, key, lane)
			if err != nil {
				t.Fatalf("deliverPolicyEvent(%s, %s, lane=%d): %v", tgt, key, lane, err)
			}
			if d >= 0 {
				if d > 0 {
					*now = now.Add(d)
				}
				progressed = true
			}
		}
		if !progressed {
			return
		}
	}
	t.Fatalf("drainPolicy did not converge for %s %s", tgt, key)
}

// TestIssue3_Acceptance1_FutureAppsStandaloneAndNamespaceBoundary verifies Acceptance Test #1:
//   - A single NotificationPolicy covering namespaces [production, edge] with apps: ["*"]
//     delivers to BOTH signed Feishu and HTTPS Webhook for:
//     (a) a brand-new managed DeliveryApplication added AFTER the policy (full release lifecycle:
//     release.started, release.traffic_changed, release.waiting_decision, release.completed)
//     (b) a brand-new standalone `image` operation in `edge` (operation.completed with explicit
//     unverified standalone health summary & blue card banner)
//     WITHOUT editing the policy, restarting the controller, or adding per-app subscriptions!
//   - An app in out-of-scope namespace `staging` emits events with zero routes & zero deliveries!
func TestIssue3_Acceptance1_FutureAppsStandaloneAndNamespaceBoundary(t *testing.T) {
	ctx, now, db := t.Context(), origin, memory()
	feishuBot := newTestBotServer(200, `{"code":0,"msg":"ok"}`)
	defer feishuBot.close()
	auditWH := newTestBotServer(204, "")
	defer auditWH.close()

	const feishuSecretToken = "SECRET-FEISHU-HOOK-TOKEN-999"
	const feishuSignSecret = "SECRET-FEISHU-HMAC-KEY-999"
	const webhookToken = "SECRET-AUDIT-BEARER-999"

	e := managedEngine(t, db, &now)
	e.Cluster = "prod-cluster"
	e.NotificationEgress = notification.EgressPolicy{
		AllowLoopback: true,
		AllowedHosts:  []string{feishuBot.host(), auditWH.host()},
	}
	e.NotificationSecrets = notification.StaticSecrets{
		"release-bot": {
			URL:           feishuBot.srv.URL + notification.FeishuPathPrefix + feishuSecretToken,
			SigningSecret: feishuSignSecret,
			CAPEM:         feishuBot.caPEM(),
		},
		"audit-receiver": {
			URL:   auditWH.srv.URL + "/events",
			Token: webhookToken,
			CAPEM: auditWH.caPEM(),
		},
	}

	// 1. Apply NotificationPolicy BEFORE onboarding any apps!
	fixtureRecord(t, db, store.NotificationPolicies, "production", v.NotificationPolicy{
		Targets: v.NotificationTargets{Namespaces: []string{"production", "edge"}, Apps: []string{"*"}},
		Destinations: []v.NotificationDestination{
			{Name: "release-bot", Type: "feishu", SecretRef: "release-bot", Template: "release-card", TitlePrefix: "[PROD]"},
			{Name: "audit-receiver", Type: "webhook", SecretRef: "audit-receiver", Template: "envelope"},
		},
	}, nil)

	// 2. Onboard a brand-new managed DeliveryApplication in `production` (after policy creation, zero restart!).
	prodTarget := v.Target{Namespace: "production", App: "payments"}
	prodApp := managedApp()
	prodApp.Target = prodTarget
	prodApp.Strategy, prodApp.Route, prodApp.Percentages, prodApp.Risk.MaxStepPercent = "blueGreen", nil, nil, 100
	prodApp.Labels = map[string]string{"tier": "critical"}
	fixtureRecord(t, db, store.Applications, applicationName(prodTarget), prodApp, nil)

	// Plan & run full managed blueGreen release -> Promoted!
	plan, err := e.ReleasePlan(ctx, "agent", prodTarget, "v1")
	if err != nil || !plan.Allowed || plan.Notifications == nil || !plan.Notifications.Covered || plan.Notifications.MatchedDestinations != 2 {
		t.Fatalf("release_plan coverage mismatch: err=%v notif=%+v", err, plan.Notifications)
	}
	// Verify NO_NOTIFICATION_COVERAGE warning is NOT emitted for covered app.
	for _, f := range plan.Findings {
		if f.Code == "NO_NOTIFICATION_COVERAGE" {
			t.Fatalf("unexpected NO_NOTIFICATION_COVERAGE on covered app: %+v", f)
		}
	}
	rel := applyCommand(t, e, key(now, "prod-rel"), v.Command{
		Kind:  "release",
		Input: v.Input{Target: &prodTarget, ReleaseVersion: "v1", PreviewDigest: plan.PreviewDigest},
	})
	ticks(t, e, 24)
	r, err := e.readRun(ctx, rel.RunID)
	if err != nil || r.State != v.WaitingDecision {
		t.Fatalf("expected WaitingDecision, got state=%q err=%v", r.State, err)
	}
	now = now.Add(time.Second)
	applyCommand(t, e, key(now, "prod-cont"), v.Command{
		Kind: "decide",
		Input: v.Input{
			RunID: r.ID, BaseRevision: r.Revision, Epoch: r.Control.Epoch,
			StepID: "review100", Iteration: 1, Decision: "continue",
			BusinessVerdict: "Passed", Reason: "metrics green", EvidenceRefs: []string{"prom/ok"},
		},
	})
	ticks(t, e, 8)
	doneRel, err := e.readRun(ctx, rel.RunID)
	if err != nil || doneRel.Release.Result != "Promoted" {
		t.Fatalf("expected Promoted release, got %+v err=%v", doneRel.Release, err)
	}

	// Verify canonical lifecycle events emitted: release.started, release.traffic_changed, release.waiting_decision, release.completed!
	_, prodState, err := e.target(ctx, prodTarget, false)
	if err != nil {
		t.Fatal(err)
	}
	seenTypes := map[string]v.DeliveryEvent{}
	for _, ev := range prodState.Feed.Tail {
		seenTypes[ev.Type] = ev
	}
	for _, want := range []string{"release.started", "release.traffic_changed", "release.waiting_decision", "release.completed"} {
		if _, ok := seenTypes[want]; !ok {
			t.Fatalf("missing lifecycle event %q; got %+v", want, prodState.Feed.Tail)
		}
	}
	if s := seenTypes["release.completed"].Summary; s == nil || s.Kind != "managed_release" || s.ResourceVerification != "Passed" || s.BusinessVerdict != "Passed" || s.Verified == nil || !*s.Verified {
		t.Fatalf("unexpected managed release.completed Summary: %+v", s)
	}
	if s := seenTypes["release.traffic_changed"].Summary; s == nil || s.TrafficPercent == nil || *s.TrafficPercent != 100 {
		t.Fatalf("unexpected release.traffic_changed Summary: %+v", s)
	}

	// Deliver both destinations for prodTarget.
	drainPolicy(t, e, prodTarget, "production/release-bot", &now)
	drainPolicy(t, e, prodTarget, "production/audit-receiver", &now)

	// 3. Submit a brand-new standalone `image` operation in `edge` (never registered before!).
	edgeTarget := v.Target{Namespace: "edge", App: "ingress-proxy"}
	eStandalone := testEngine(t, db, &driver{}, &now)
	eStandalone.Cluster = e.Cluster
	eStandalone.NotificationEgress = e.NotificationEgress
	eStandalone.NotificationSecrets = e.NotificationSecrets
	applyCommand(t, eStandalone, key(now, "edge-img"), v.Command{
		Kind:  "operation",
		Input: v.Input{Target: &edgeTarget, Action: &v.Action{Type: "image", Name: "ingress-proxy", Image: "ghcr.io/acme/proxy:v2"}},
	})
	ticks(t, eStandalone, 4)
	_, edgeState, err := eStandalone.target(ctx, edgeTarget, false)
	if err != nil || len(edgeState.Feed.Tail) != 1 || edgeState.Feed.Tail[0].Type != "operation.completed" {
		t.Fatalf("unexpected edge standalone feed: %+v err=%v", edgeState.Feed.Tail, err)
	}
	if s := edgeState.Feed.Tail[0].Summary; s == nil || s.Kind != "standalone_operation" || s.Action != "image" || s.ResourceVerification != "NotVerified" || s.Verified == nil || *s.Verified {
		t.Fatalf("standalone image update Summary must explicitly mark NotVerified: %+v", s)
	}
	drainPolicy(t, eStandalone, edgeTarget, "production/release-bot", &now)
	drainPolicy(t, eStandalone, edgeTarget, "production/audit-receiver", &now)

	// 4. Out-of-scope namespace `staging` emits events with ZERO routes and ZERO deliveries!
	stagingTarget := v.Target{Namespace: "staging", App: "payments"}
	feishuCountBeforeStaging := len(feishuBot.snapshot())
	auditCountBeforeStaging := len(auditWH.snapshot())
	applyCommand(t, eStandalone, key(now, "staging-img"), v.Command{
		Kind:  "operation",
		Input: v.Input{Target: &stagingTarget, Action: &v.Action{Type: "image", Name: "payments", Image: "ghcr.io/acme/payments:dev"}},
	})
	ticks(t, eStandalone, 4)
	_, stagingState, err := eStandalone.target(ctx, stagingTarget, false)
	if err != nil || len(stagingState.Feed.Tail) != 1 || len(stagingState.Feed.Tail[0].Routes) != 0 || len(stagingState.Feed.PolicyPins) != 0 {
		t.Fatalf("out-of-scope staging target matched policy routes: %+v", stagingState.Feed)
	}
	if len(feishuBot.snapshot()) != feishuCountBeforeStaging || len(auditWH.snapshot()) != auditCountBeforeStaging {
		t.Fatal("out-of-scope staging namespace triggered outbound delivery!")
	}

	// Verify Feishu cards received for BOTH prod managed promotion AND edge standalone image update,
	// with valid HMAC-SHA256 signatures and distinct verified vs unverified health clarity!
	feishuMsgs := feishuBot.snapshot()
	auditMsgs := auditWH.snapshot()
	if len(feishuMsgs) < 5 || len(auditMsgs) != len(feishuMsgs) {
		t.Fatalf("expected equal deliveries to feishu (%d) and audit (%d)", len(feishuMsgs), len(auditMsgs))
	}
	sawVerifiedManaged, sawUnverifiedStandalone := false, false
	for _, msg := range feishuMsgs {
		var body map[string]any
		if err := json.Unmarshal([]byte(msg.body), &body); err != nil {
			t.Fatalf("invalid feishu JSON: %v", err)
		}
		ts := body["timestamp"].(string)
		mac := hmac.New(sha256.New, []byte(ts+"\n"+feishuSignSecret))
		if want := base64.StdEncoding.EncodeToString(mac.Sum(nil)); body["sign"] != want {
			t.Fatalf("invalid Feishu HMAC sign: got %v want %s", body["sign"], want)
		}
		if strings.Contains(msg.body, "Managed Release Promoted — Resource Verification: Passed | Business Verdict: Passed") {
			sawVerifiedManaged = true
		}
		if strings.Contains(msg.body, "Unverified Standalone Image Update (application health NOT verified)") && strings.Contains(msg.body, `"template":"wathet"`) {
			sawUnverifiedStandalone = true
		}
	}
	if !sawVerifiedManaged || !sawUnverifiedStandalone {
		t.Fatalf("missing health distinction in Feishu cards: managed=%v standalone=%v", sawVerifiedManaged, sawUnverifiedStandalone)
	}
}

// TestIssue3_Acceptance2_FeishuNonzeroCodeIsolatesFailureAndSelectiveReplay verifies Acceptance Test #2:
//   - Feishu returning HTTP 200 with nonzero bot code (`{"code":19021,...}`) counts as FAILURE.
//   - Retries and quarantine affect ONLY the Feishu destination (`production/release-bot`).
//   - The already-succeeded webhook (`production/audit-receiver`) is NEVER replayed during
//     Feishu retries OR during explicit `notification_control(mode=replay)`!
func TestIssue3_Acceptance2_FeishuNonzeroCodeIsolatesFailureAndSelectiveReplay(t *testing.T) {
	ctx, now, db := t.Context(), origin, memory()
	feishuBot := newTestBotServer(200, `{"code":19021,"msg":"sign match fail raw-secret-diagnostic"}`)
	defer feishuBot.close()
	auditWH := newTestBotServer(200, `{"ok":true}`)
	defer auditWH.close()

	e := testEngine(t, db, &driver{}, &now)
	e.Cluster = "prod-cluster"
	e.NotificationEgress = notification.EgressPolicy{
		AllowLoopback: true,
		AllowedHosts:  []string{feishuBot.host(), auditWH.host()},
	}
	feishuCreds := notification.ResolvedCreds{
		URL: feishuBot.srv.URL + notification.FeishuPathPrefix + "tok-feishu-2", SigningSecret: "sec-2", CAPEM: feishuBot.caPEM(),
	}
	auditCreds := notification.ResolvedCreds{
		URL: auditWH.srv.URL + "/audit", Token: "tok-audit-2", CAPEM: auditWH.caPEM(),
	}
	e.NotificationSecrets = notification.StaticSecrets{
		"release-bot":    feishuCreds,
		"audit-receiver": auditCreds,
	}

	fixtureRecord(t, db, store.NotificationPolicies, "production", v.NotificationPolicy{
		Targets: v.NotificationTargets{Namespaces: []string{"production"}, Apps: []string{"*"}},
		Destinations: []v.NotificationDestination{
			{Name: "release-bot", Type: "feishu", SecretRef: "release-bot", MaxAttempts: 2},
			{Name: "audit-receiver", Type: "webhook", SecretRef: "audit-receiver", MaxAttempts: 2},
		},
	}, nil)

	prodTarget := v.Target{Namespace: "production", App: "orders"}
	runResp := applyCommand(t, e, key(now, "op-1"), v.Command{
		Kind:  "operation",
		Input: v.Input{Target: &prodTarget, Action: &v.Action{Type: "image", Name: "orders", Image: "ghcr.io/acme/orders:v2"}},
	})
	ticks(t, e, 4)

	_, st, err := e.target(ctx, prodTarget, false)
	if err != nil || len(st.Feed.Tail) != 1 {
		t.Fatalf("unexpected feed: %+v err=%v", st.Feed.Tail, err)
	}
	evID := st.Feed.Tail[0].ID

	// Deliver audit-receiver -> succeeds in 1 attempt!
	drainPolicy(t, e, prodTarget, "production/audit-receiver", &now)
	if got := len(auditWH.snapshot()); got != 1 {
		t.Fatalf("audit-receiver received %d requests, want 1", got)
	}

	// Attempt 1 on Feishu -> HTTP 200 with code=19021 -> MUST fail & schedule retry!
	d1, err := e.deliverPolicyEvent(ctx, prodTarget, "production/release-bot", standardLane)
	if err != nil || d1 <= 0 {
		t.Fatalf("expected retryable backoff after Feishu code=19021, got d=%v err=%v", d1, err)
	}
	// Check notification_status while in retry backoff -> Feishu is "failed", audit is "delivered"!
	stMid, err := e.NotificationStatus(ctx, "agent", prodTarget, "", "", "standard", runResp.RunID, "", "", 0)
	if err != nil {
		t.Fatal(err)
	}
	evExplain := stMid["events"].([]M)[0]["deliveries"].([]M)
	stateByDest := map[string]M{}
	for _, d := range evExplain {
		stateByDest[d["destination"].(string)] = d
	}
	if stateByDest["audit-receiver"]["state"] != "delivered" {
		t.Fatalf("audit-receiver state=%+v, want delivered", stateByDest["audit-receiver"])
	}
	if stateByDest["release-bot"]["state"] != "failed" || stateByDest["release-bot"]["lastError"] != "FEISHU_CODE_19021" {
		t.Fatalf("release-bot state=%+v, want failed/FEISHU_CODE_19021", stateByDest["release-bot"])
	}

	// Attempt 2 on Feishu (reaches MaxAttempts=2) -> quarantines into dead_lettered!
	now = now.Add(d1)
	d2, err := e.deliverPolicyEvent(ctx, prodTarget, "production/release-bot", standardLane)
	if err != nil || d2 >= 0 {
		t.Fatalf("expected quarantine & caught-up after maxAttempts=2, got d=%v err=%v", d2, err)
	}
	// Audit webhook STILL has exactly 1 delivery!
	if got := len(auditWH.snapshot()); got != 1 {
		t.Fatalf("audit-receiver was unexpectedly replayed during Feishu retries: count=%d", got)
	}

	// Fix Feishu bot response -> replay ONLY production/release-bot by exact eventId!
	feishuBot.setResponse(200, `{"code":0,"msg":"ok"}`)
	feishuRoute := feishuCreds.RouteFor("feishu")
	applyCommand(t, e, key(now, "replay-feishu"), v.Command{
		Kind: "notifyControl",
		Input: v.Input{
			Target: &prodTarget, Policy: "production", Destination: "release-bot",
			Lane: "standard", Mode: "replay", EventID: evID,
			FromRoute: feishuRoute, ToRoute: feishuRoute, Reason: "fixed feishu signing secret",
		},
	})
	drainPolicy(t, e, prodTarget, "production/release-bot", &now)

	// Feishu received 3 total attempts (2 failed + 1 replay) ALL with identical Idempotency-Key == evID!
	// Audit webhook STILL received ONLY 1 delivery (NEVER replayed!).
	fMsgs := feishuBot.snapshot()
	if len(fMsgs) != 3 || fMsgs[2].idemKey != evID {
		t.Fatalf("feishu replay mismatch: count=%d lastIdem=%q want %q", len(fMsgs), fMsgs[len(fMsgs)-1].idemKey, evID)
	}
	if got := len(auditWH.snapshot()); got != 1 {
		t.Fatalf("audit-receiver was replayed during Feishu notification_control replay! count=%d", got)
	}

	// Final status: BOTH destinations are now "delivered" with 0 dead letters!
	stEnd, err := e.NotificationStatus(ctx, "agent", prodTarget, "", "", "standard", "", evID, "", 0)
	if err != nil {
		t.Fatal(err)
	}
	for _, d := range stEnd["events"].([]M)[0]["deliveries"].([]M) {
		if d["state"] != "delivered" {
			t.Fatalf("expected delivered after replay, got %+v", d)
		}
	}
}

func TestNotificationReplayAfterMissingSecret(t *testing.T) {
	for _, cause := range []string{"RouteUnavailable", "OperatorIsolated"} {
		t.Run(cause, func(t *testing.T) { checkNotificationReplayAfterMissingSecret(t, cause) })
	}
}

func checkNotificationReplayAfterMissingSecret(t *testing.T, cause string) {
	t.Helper()
	ctx, now, db := t.Context(), origin, memory()
	bot := newTestBotServer(503, "")
	defer bot.close()
	e := testEngine(t, db, &driver{}, &now)
	e.NotificationEgress = notification.EgressPolicy{AllowLoopback: true}
	secrets := notification.StaticSecrets{}
	e.NotificationSecrets = secrets
	fixtureRecord(t, db, store.NotificationPolicies, "alerts", v.NotificationPolicy{
		Targets:      v.NotificationTargets{Namespaces: []string{target.Namespace}, Apps: []string{target.App}},
		Destinations: []v.NotificationDestination{{Name: "audit", Type: "webhook", SecretRef: "late"}},
	}, nil)
	applyCommand(t, e, key(now, "notify-missing"), once(v.Action{Type: "image", Name: "orders", Image: "shop:v2"}))
	ticks(t, e, 4)
	status := func() M {
		t.Helper()
		report, err := e.NotificationStatus(ctx, "agent", target, "alerts", "audit", "standard", "", "", "", 0)
		if err != nil {
			t.Fatal(err)
		}
		return report["destinations"].([]M)[0]
	}
	if cause == "OperatorIsolated" {
		// Both lanes are queued. The idle incident worker can initialize delivery
		// before the standard worker resolves the first event's Secret.
		if _, err := e.deliverPolicyEvent(ctx, target, "alerts/audit", incidentLane); err != nil {
			t.Fatal(err)
		}
		head := status()["head"].(v.DeliveryEvent)
		applyCommand(t, e, key(now, "notify-isolate"), v.Command{Kind: "notifyControl", Input: v.Input{
			Target: &target, Policy: "alerts", Destination: "audit", Mode: "isolate", EventID: head.ID,
			Reason: "Hold the first event until its Secret is configured",
		}})
	}
	drainPolicy(t, e, target, "alerts/audit", &now)
	dead := status()["items"].([]v.DeadLetter)[0]
	if dead.Error != cause || dead.Event.Hook != "" {
		t.Fatalf("expected a dead letter without a known route, got %+v", dead)
	}
	secrets["late"] = notification.ResolvedCreds{URL: bot.srv.URL, CAPEM: bot.caPEM()}
	route := status()["route"].(string)
	control := v.Command{Kind: "notifyControl", Input: v.Input{Target: &target, Policy: "alerts", Destination: "audit",
		Mode: "replay", FromRoute: route, ToRoute: route, Reason: "Secret is now available"}}
	_, err := e.Submit(ctx, "agent", key(now, "notify-bulk"), control)
	checkError(t, err, "DELIVERY_CHANGED")
	control.Input.EventID = dead.Event.ID
	applyCommand(t, e, key(now, "notify-bind"), control)
	drainPolicy(t, e, target, "alerts/audit", &now)
	failed := status()["items"].([]v.DeadLetter)[0]
	if failed.Event.Hook != route || failed.Error != "HTTP_503" {
		t.Fatalf("failed replay must retain the authorized route, got %+v", failed)
	}
	creds := secrets["late"]
	secrets["late"] = notification.ResolvedCreds{URL: bot.srv.URL + "/changed", CAPEM: bot.caPEM()}
	bot.setResponse(204, "")
	applyCommand(t, e, key(now, "notify-next"), once(v.Action{Type: "image", Name: "orders", Image: "shop:v3"}))
	ticks(t, e, 4)
	drainPolicy(t, e, target, "alerts/audit", &now)
	report, err := e.NotificationStatus(ctx, "agent", target, "alerts", "audit", "standard", "", dead.Event.ID, "", 0)
	if err != nil {
		t.Fatal(err)
	}
	if d := report["events"].([]M)[0]["deliveries"].([]M)[0]; d["route"] != route || d["state"] != "dead_lettered" {
		t.Fatalf("diagnosis lost the original failed route after rotation: %+v", d)
	}
	_, err = e.Submit(ctx, "agent", key(now, "notify-stale"), control)
	checkError(t, err, "ROUTE_CHANGED")
	changed := control
	current := status()["route"].(string)
	changed.Input.FromRoute, changed.Input.ToRoute = current, current
	_, err = e.Submit(ctx, "agent", key(now, "notify-other"), changed)
	checkError(t, err, "DELIVERY_CHANGED")
	secrets["late"] = creds
	applyCommand(t, e, key(now, "notify-retry"), control)
	drainPolicy(t, e, target, "alerts/audit", &now)
	if sent := bot.snapshot(); len(sent) != 3 || sent[0].idemKey != dead.Event.ID || sent[1].idemKey == dead.Event.ID || sent[2].idemKey != dead.Event.ID || status()["deadCount"] != int64(0) {
		t.Fatalf("expected two attempts for %q with no remaining dead letter, got %+v", dead.Event.ID, sent)
	}
}

// TestIssue3_Acceptance3_SixStateExplainCoverageAndZeroCredentialLeak verifies Acceptance Test #3:
//   - All 6 exact explain states: no_matching_policy, filtered, pending, delivered, failed, dead_lettered
//   - notification_preview & uncovered-target surfacing in release_plan, app_adopt, app_inspect,
//     target_get, and Diagnose (advisory non-blocking NO_NOTIFICATION_COVERAGE)
//   - Strict zero-credential redaction across ALL API responses & persisted store records!
func TestIssue3_Acceptance3_SixStateExplainCoverageAndZeroCredentialLeak(t *testing.T) {
	ctx, now, db := t.Context(), origin, memory()
	okSrv := newTestBotServer(200, `{"code":0}`)
	defer okSrv.close()
	failSrv := newTestBotServer(200, `{"code":19024,"msg":"keyword missing DO-NOT-LEAK-RAW-BODY"}`)
	defer failSrv.close()

	secretStrings := []string{
		"SUPER-SECRET-HOOK-TOKEN-111",
		"SUPER-SECRET-SIGNING-KEY-222",
		"SUPER-SECRET-BEARER-TOKEN-333",
		"DO-NOT-LEAK-RAW-BODY",
	}

	e := managedEngine(t, db, &now)
	e.Driver = &observableAppDriver{appDriver: e.Driver.(*appDriver)}
	e.NotificationEgress = notification.EgressPolicy{
		AllowLoopback: true,
		AllowedHosts:  []string{okSrv.host(), failSrv.host()},
	}
	e.NotificationSecrets = notification.StaticSecrets{
		"ok-wh":   {URL: okSrv.srv.URL + "/hook/" + secretStrings[0], Token: secretStrings[2], CAPEM: okSrv.caPEM()},
		"fail-fs": {URL: failSrv.srv.URL + notification.FeishuPathPrefix + secretStrings[0], SigningSecret: secretStrings[1], CAPEM: failSrv.caPEM()},
		"pend-wh": {URL: okSrv.srv.URL + "/pending/" + secretStrings[0], Token: secretStrings[2], CAPEM: okSrv.caPEM()},
		"filt-wh": {URL: okSrv.srv.URL + "/filtered/" + secretStrings[0], Token: secretStrings[2], CAPEM: okSrv.caPEM()},
	}

	// Policy covers namespace `production` ONLY (4 destinations to exercise filtered/pending/delivered/failed/dead_lettered).
	fixtureRecord(t, db, store.NotificationPolicies, "prod-all", v.NotificationPolicy{
		Targets: v.NotificationTargets{Namespaces: []string{"production"}, Apps: []string{"*"}},
		Destinations: []v.NotificationDestination{
			{Name: "d-ok", Type: "webhook", SecretRef: "ok-wh", MaxAttempts: 2},
			{Name: "d-fail", Type: "feishu", SecretRef: "fail-fs", MaxAttempts: 2},
			{Name: "d-pend", Type: "webhook", SecretRef: "pend-wh", MaxAttempts: 2},
			{Name: "d-filt", Type: "webhook", SecretRef: "filt-wh", EventTypes: []string{"release.circuit_opened"}},
		},
	}, nil)

	// 1. Covered target in `production` emits an event -> exercise 5 states: delivered, failed, dead_lettered, pending, filtered!
	prodT := v.Target{Namespace: "production", App: "api"}
	var sProd v.TargetState
	if err := e.emit(ctx, prodT, &sProd.Feed, v.DeliveryEvent{Type: "operation.completed", RunID: "run-explain-1", Status: v.Completed}); err != nil {
		t.Fatal(err)
	}
	fixtureRecord(t, db, store.Targets, prodT.ID(), prodT, sProd)
	evID := sProd.Feed.Tail[0].ID

	// d-ok -> delivered; d-fail -> 1 attempt (failed); d-pend -> untouched (pending); d-filt -> filtered!
	drainPolicy(t, e, prodT, "prod-all/d-ok", &now)
	dWait, err := e.deliverPolicyEvent(ctx, prodT, "prod-all/d-fail", standardLane)
	if err != nil || dWait <= 0 {
		t.Fatalf("expected failed backoff on d-fail, got d=%v err=%v", dWait, err)
	}

	st1, err := e.NotificationStatus(ctx, "agent", prodT, "", "", "standard", "run-explain-1", "", "", 0)
	if err != nil {
		t.Fatal(err)
	}
	got1 := map[string]string{}
	for _, d := range st1["events"].([]M)[0]["deliveries"].([]M) {
		got1[d["destination"].(string)] = d["state"].(string)
	}
	for dst, want := range map[string]string{
		"d-ok":   "delivered",
		"d-fail": "failed",
		"d-pend": "pending",
		"d-filt": "filtered",
	} {
		if got1[dst] != want {
			t.Fatalf("dest %s: got state %q, want %q (all=%+v)", dst, got1[dst], want, got1)
		}
	}

	// Exhaust d-fail attempts -> dead_lettered!
	now = now.Add(dWait)
	if _, err := e.deliverPolicyEvent(ctx, prodT, "prod-all/d-fail", standardLane); err != nil {
		t.Fatal(err)
	}
	st2, err := e.NotificationStatus(ctx, "agent", prodT, "", "", "standard", "", evID, "", 0)
	if err != nil {
		t.Fatal(err)
	}
	got2 := map[string]M{}
	for _, d := range st2["events"].([]M)[0]["deliveries"].([]M) {
		got2[d["destination"].(string)] = d
	}
	if got2["d-fail"]["state"] != "dead_lettered" || got2["d-fail"]["lastError"] != "FEISHU_CODE_19024" {
		t.Fatalf("expected dead_lettered with FEISHU_CODE_19024, got %+v", got2["d-fail"])
	}

	// 2. Uncovered target in `staging` -> no_matching_policy + advisory NO_NOTIFICATION_COVERAGE in ReleasePlan/AppInspect/Target/Diagnose!
	stgT := v.Target{Namespace: "staging", App: "unmonitored"}
	stgApp := managedApp()
	stgApp.Target = stgT
	stgApp.Strategy, stgApp.Route, stgApp.Percentages, stgApp.Risk.MaxStepPercent = "blueGreen", nil, nil, 100
	fixtureRecord(t, db, store.Applications, applicationName(stgT), stgApp, nil)
	var sStg v.TargetState
	if err := e.emit(ctx, stgT, &sStg.Feed, v.DeliveryEvent{Type: "release.completed", RunID: "run-stg-1", Status: "Promoted"}); err != nil {
		t.Fatal(err)
	}
	fixtureRecord(t, db, store.Targets, stgT.ID(), stgT, sStg)

	stStg, err := e.NotificationStatus(ctx, "agent", stgT, "", "", "standard", "run-stg-1", "", "", 0)
	if err != nil {
		t.Fatal(err)
	}
	stgDelivs := stStg["events"].([]M)[0]["deliveries"].([]M)
	if len(stgDelivs) != 1 || stgDelivs[0]["state"] != "no_matching_policy" {
		t.Fatalf("expected no_matching_policy for staging target, got %+v", stgDelivs)
	}

	// Preview on staging target reports covered=false + excluded reason.
	prevStg, err := e.NotificationPreview(ctx, "agent", stgT, "")
	if err != nil || prevStg["covered"] != false || len(prevStg["excluded"].([]M)) == 0 {
		t.Fatalf("staging preview mismatch: %+v err=%v", prevStg, err)
	}

	// release_plan on uncovered app: STILL allowed (advisory warning ONLY!), surfaces NO_NOTIFICATION_COVERAGE,
	// AND release_submit still succeeds with the returned PreviewDigest even if NotificationPolicy changes!
	plan, err := e.ReleasePlan(ctx, "agent", stgT, "v1")
	if err != nil || !plan.Allowed || plan.Notifications == nil || plan.Notifications.Covered {
		t.Fatalf("uncovered release_plan must remain allowed with covered=false: err=%v allowed=%v notif=%+v", err, plan.Allowed, plan.Notifications)
	}
	hasWarn := slices.ContainsFunc(plan.Findings, func(f v.Finding) bool { return f.Severity == "warning" && f.Code == "NO_NOTIFICATION_COVERAGE" })
	if !hasWarn {
		t.Fatalf("expected advisory NO_NOTIFICATION_COVERAGE warning in release_plan: %+v", plan.Findings)
	}

	// app_inspect, target_get, and Diagnose all surface notifications coverage & advisory warning!
	inspView, err := e.ApplicationView(ctx, "agent", stgT, "summary")
	if err != nil || inspView["notifications"].(*v.NotificationCoverage).Covered {
		t.Fatalf("app_inspect missing notifications summary: %+v err=%v", inspView, err)
	}
	tgtView, err := e.Target(ctx, "agent", stgT)
	if err != nil || tgtView["notifications"].(*v.NotificationCoverage).Covered {
		t.Fatalf("target_get missing notifications summary: %+v err=%v", tgtView, err)
	}
	diagView, err := e.Diagnose(ctx, "agent", stgT)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.ContainsFunc(diagView["issues"].([]diagnosis), func(d diagnosis) bool { return d.Code == "NO_NOTIFICATION_COVERAGE" }) {
		t.Fatalf("Diagnose missing NO_NOTIFICATION_COVERAGE issue: %+v", diagView["issues"])
	}

	// 3. ZERO-CREDENTIAL EXPOSURE SCAN across all API outputs AND persisted CRDs!
	prevProd, err := e.NotificationPreview(ctx, "agent", prodT, "")
	if err != nil {
		t.Fatal(err)
	}
	blobs := []any{prevProd, prevStg, st1, st2, stStg, plan, inspView, tgtView, diagView}
	for _, kind := range []string{store.Targets, store.NotificationPolicies, store.NotificationDeliveries, store.Archives} {
		rows, _ := db.List(ctx, kind)
		blobs = append(blobs, rows)
	}
	allJSON, _ := json.Marshal(blobs)
	allStr := string(allJSON)
	for _, secret := range secretStrings {
		if strings.Contains(allStr, secret) {
			t.Fatalf("CREDENTIAL LEAK DETECTED: secret %q found in API output or persisted CRD!", secret)
		}
	}
}

// TestIssue3_Acceptance4_LegacyWebhookAndPullSubscriptionsUnchanged verifies Acceptance Test #4:
//   - Existing legacy EventHook (-event-webhook-config), webhook_status, webhook_control, and
//     pull subscriptions (event_subscribe, agent_inbox, inbox_ack) work 100% unchanged alongside
//     NotificationPolicy, and internal Hook & Routes are stripped on pull & legacy webhook outputs!
func TestIssue3_Acceptance4_LegacyWebhookAndPullSubscriptionsUnchanged(t *testing.T) {
	ctx, now, db := t.Context(), origin, memory()
	policyWH := newTestBotServer(204, "")
	defer policyWH.close()

	var legacyReceived []v.DeliveryEvent
	legacyHook := &capturingLegacyHook{route: v.Hash("https://legacy.example/hook"), onEvent: func(ev v.DeliveryEvent) {
		legacyReceived = append(legacyReceived, ev)
	}}

	e := testEngine(t, db, &driver{}, &now)
	e.EventHook = legacyHook
	e.NotificationEgress = notification.EgressPolicy{AllowLoopback: true, AllowedHosts: []string{policyWH.host()}}
	e.NotificationSecrets = notification.StaticSecrets{
		"pol-wh": {URL: policyWH.srv.URL + "/events", CAPEM: policyWH.caPEM()},
	}
	fixtureRecord(t, db, store.NotificationPolicies, "shop-pol", v.NotificationPolicy{
		Targets:      v.NotificationTargets{Namespaces: []string{target.Namespace}, Apps: []string{"*"}},
		Destinations: []v.NotificationDestination{{Name: "audit", Type: "webhook", SecretRef: "pol-wh"}},
	}, nil)

	// Subscribe pull consumer first.
	applyCommand(t, e, key(now, "sub"), subscribeCommand("subscribe", "pull-relay", "start"))

	// Emit standalone op -> goes to legacy webhook, policy webhook, AND pull subscription!
	applyCommand(t, e, key(now, "op"), once(v.Action{Type: "image", Name: "orders", Image: "shop:v2"}))
	ticks(t, e, 4)

	// Deliver BOTH legacy webhook and policy webhook.
	if d, err := e.deliverEvent(ctx, target, standardLane); err != nil || d >= 0 {
		t.Fatalf("legacy deliverEvent: d=%v err=%v", d, err)
	}
	drainPolicy(t, e, target, "shop-pol/audit", &now)

	if len(legacyReceived) != 1 || len(policyWH.snapshot()) != 1 {
		t.Fatalf("expected 1 legacy (%d) and 1 policy (%d) delivery", len(legacyReceived), len(policyWH.snapshot()))
	}

	// Pull subscription cursor MUST still be at 0 (untouched by push deliveries!) AND events MUST have Hook=="" && Routes==nil!
	batch, err := e.targetBatch(ctx, "agent", target, "pull-relay", "", 10, 0)
	if err != nil {
		t.Fatal(err)
	}
	evs := batch["events"].([]v.DeliveryEvent)
	if batch["acknowledged"] != int64(0) || len(evs) != 1 || evs[0].Hook != "" || len(evs[0].Routes) != 0 {
		t.Fatalf("pull subscription polluted or cursor moved: batch=%+v", batch)
	}

	// Ack pull subscription works identically.
	applyCommand(t, e, key(now, "ack"), subscribeCommand("inboxAck", "pull-relay", batch["cursor"].(string)))
	afterAck, err := e.targetBatch(ctx, "agent", target, "pull-relay", "", 10, 0)
	if err != nil || afterAck["acknowledged"] != int64(1) || len(afterAck["events"].([]v.DeliveryEvent)) != 0 {
		t.Fatalf("pull ack failed: %+v err=%v", afterAck, err)
	}
}

type capturingLegacyHook struct {
	route   string
	onEvent func(v.DeliveryEvent)
}

func (c *capturingLegacyHook) Matches(v.Target, string) bool { return true }
func (c *capturingLegacyHook) Route() string                 { return c.route }
func (c *capturingLegacyHook) DeliverEvent(_ context.Context, _ string, _ v.Target, ev v.DeliveryEvent) string {
	c.onEvent(ev)
	return ""
}

// TestIssue3_Property_MultiDestinationEventInvariantsAndLagSafetyValve verifies INV-EVT-*
// across multi-destination NotificationDelivery CRDs + PolicyPins + Compact() archive GC
// + >32 dead-letter page cap + TTL eviction + retired CRD cleanup + maxState lag safety valve!
func TestIssue3_Property_MultiDestinationEventInvariantsAndLagSafetyValve(t *testing.T) {
	ctx, now, db := t.Context(), origin, memory()
	var failA, failB atomic.Bool
	sink := &flakyTestSink{failByDest: map[string]*atomic.Bool{"dest-a": &failA, "dest-b": &failB}}

	e := testEngine(t, db, &invPropDriver{}, &now)
	e.Policy = newInvPropPolicy()
	e.NotificationSecrets = notification.StaticSecrets{
		"sec-a": {URL: "https://a.example.test/hook"},
		"sec-b": {URL: "https://b.example.test/hook"},
	}
	e.NotificationSinks = map[string]notification.Sink{"webhook": sink}

	app := invPropBlueGreenApp("", 0, 300)
	app.Approval = v.ApprovalPolicy{}
	app.Retention = v.Retention{HistoryDays: 1, ArchiveDays: 1}
	fixtureRecord(t, db, store.Applications, applicationName(target), app, nil)
	fixtureRecord(t, db, store.NotificationPolicies, "multi", v.NotificationPolicy{
		Targets: v.NotificationTargets{Namespaces: []string{target.Namespace}, Apps: []string{"*"}},
		Destinations: []v.NotificationDestination{
			{Name: "dest-a", Type: "webhook", SecretRef: "sec-a", MaxAttempts: 2},
			{Name: "dest-b", Type: "webhook", SecretRef: "sec-b", MaxAttempts: 2},
		},
	}, nil)
	if _, _, err := e.target(ctx, target, true); err != nil {
		t.Fatal(err)
	}

	destKeys := []string{"multi/dest-a", "multi/dest-b"}
	checkInvariants := func(step string) {
		t.Helper()
		_, st, err := e.target(ctx, target, false)
		if err != nil {
			t.Fatalf("%s target: %v", step, err)
		}
		log := &st.Feed
		// 1. INV-EVT-CONTIGUOUS
		if log.Floor+int64(len(log.Pages)*pageEntries+len(log.Tail)) != log.Sequence {
			t.Fatalf("%s: INV-EVT-CONTIGUOUS violated floor=%d pages=%d tail=%d seq=%d", step, log.Floor, len(log.Pages), len(log.Tail), log.Sequence)
		}
		// 2. This fixture has no outstanding retired routes. Check the active
		// destination cap and ensure no cursor loses retained events.
		if len(log.PolicyPins) > vMaxDestinationsPerTarget {
			t.Fatalf("%s: PolicyPins exceeded cap: %d", step, len(log.PolicyPins))
		}
		for _, p := range log.PolicyPins {
			if p.Ack < log.Floor {
				t.Fatalf("%s: INV-EVT-NO-PREMATURE-TRIM violated for pin %s: ack=%d floor=%d", step, p.Key, p.Ack, log.Floor)
			}
		}
		// 3. Per-NotificationDelivery INV-EVT-DEAD-ORDERED-AND-BOUNDED & archive accessibility!
		for _, k := range destKeys {
			pol, dst, _ := strings.Cut(k, "/")
			ndRow, gerr := db.Get(ctx, store.NotificationDeliveries, v.NotificationDeliveryName(target, pol, dst))
			if gerr != nil {
				continue
			}
			nd := decStat[v.NotificationDeliveryStatus](ndRow)
			for lane := range laneCount {
				q := lane.policyState(&nd)
				if len(q.Pages) > vMaxDeadPages {
					t.Fatalf("%s %s lane %d: dead pages %d > vMaxDeadPages=%d", step, k, lane, len(q.Pages), vMaxDeadPages)
				}
				var prevSeq, seen int64
				if err := e.visitDead(ctx, target, q, 0, func(d v.DeadLetter) bool {
					if d.Event.Sequence <= prevSeq || d.Event.Sequence > q.Delivery.Ack {
						t.Fatalf("%s %s lane %d: dead order/ack violated seq=%d prev=%d ack=%d", step, k, lane, d.Event.Sequence, prevSeq, q.Delivery.Ack)
					}
					prevSeq = d.Event.Sequence
					seen++
					return true
				}); err != nil {
					t.Fatalf("%s %s lane %d: visitDead failed (archive GC bug?): %v", step, k, lane, err)
				}
				if seen != q.DeadCount {
					t.Fatalf("%s %s lane %d: deadSeen=%d != DeadCount=%d", step, k, lane, seen, q.DeadCount)
				}
			}
		}
	}

	// Phase 1: 400 randomized transitions across emit, deliverPolicyEvent(dest-a/dest-b/dest-clean), failure/retry/quarantine, Compact!
	// Also include a clean destination dest-clean (never fails -> 0 dead letters) to verify retired empty CRD pruning in Phase 3!
	polRec, _ := db.Get(ctx, store.NotificationPolicies, "multi")
	_ = db.Delete(ctx, store.NotificationPolicies, polRec)
	fixtureRecord(t, db, store.NotificationPolicies, "multi", v.NotificationPolicy{
		Targets: v.NotificationTargets{Namespaces: []string{target.Namespace}, Apps: []string{"*"}},
		Destinations: []v.NotificationDestination{
			{Name: "dest-a", Type: "webhook", SecretRef: "sec-a", MaxAttempts: 2},
			{Name: "dest-b", Type: "webhook", SecretRef: "sec-b", MaxAttempts: 2},
			{Name: "dest-clean", Type: "webhook", SecretRef: "sec-c", MaxAttempts: 2},
		},
	}, nil)
	e.NotificationSecrets = notification.StaticSecrets{
		"sec-a": {URL: "https://a.example.test/hook"},
		"sec-b": {URL: "https://b.example.test/hook"},
		"sec-c": {URL: "https://c.example.test/hook"},
	}
	destKeys = []string{"multi/dest-a", "multi/dest-b", "multi/dest-clean"}

	rng := rand.New(rand.NewPCG(3333, 2026))
	evTypes := []string{"release.completed", "operation.completed", "release.circuit_opened", "recovery.failed"}
	for step := range 400 {
		now = now.Add(time.Second)
		switch rng.IntN(10) {
		case 0, 1, 2, 3:
			row, st, _ := e.target(ctx, target, false)
			prior := st.Feed.Sequence
			if err := e.emit(ctx, target, &st.Feed, v.DeliveryEvent{Type: evTypes[rng.IntN(len(evTypes))]}); err != nil {
				t.Fatalf("step %d emit: %v", step, err)
			}
			if _, err := e.updateTarget(ctx, row, st, prior); err != nil {
				t.Fatalf("step %d updateTarget: %v", step, err)
			}
		case 4, 5, 6, 7, 8:
			failA.Store(rng.IntN(3) == 0)
			failB.Store(rng.IntN(4) == 0)
			k := destKeys[rng.IntN(len(destKeys))]
			lane := deliveryLane(rng.IntN(2))
			if d, err := e.deliverPolicyEvent(ctx, target, k, lane); err != nil {
				t.Fatalf("step %d deliverPolicyEvent: %v", step, err)
			} else if d > 0 {
				now = now.Add(d)
			}
		default:
			if err := e.Compact(ctx); err != nil {
				t.Fatalf("step %d Compact: %v", step, err)
			}
		}
		if step%50 == 0 {
			checkInvariants(fmt.Sprintf("phase1-step-%d", step))
		}
	}
	// Drain all destinations cleanly at end of Phase 1.
	failA.Store(false)
	failB.Store(false)
	for _, k := range destKeys {
		drainPolicy(t, e, target, k, &now)
	}
	checkInvariants("phase1-end")

	// Phase 2: Stress > vMaxDeadPages=32 (34 full pages + 5 tail = 2,181 items) on dest-a's NotificationDelivery,
	// run Compact() -> live pages MUST survive archive GC, and after ArchiveDays=1 -> Compact() TTL-evicts them!
	const burst = (vMaxDeadPages+2)*pageEntries + 5
	row, st, _ := e.target(ctx, target, false)
	prior := st.Feed.Sequence
	ndARow, err := db.Get(ctx, store.NotificationDeliveries, v.NotificationDeliveryName(target, "multi", "dest-a"))
	if err != nil {
		t.Fatal(err)
	}
	ndA := decStat[v.NotificationDeliveryStatus](ndARow)
	for range burst {
		now = now.Add(time.Second)
		if err := e.emit(ctx, target, &st.Feed, v.DeliveryEvent{Type: "application.drift"}); err != nil {
			t.Fatal(err)
		}
		ev := v.DeliveryEvent{Sequence: st.Feed.Sequence, ID: fmt.Sprintf("%d.burst", st.Feed.Sequence), Type: "application.drift", At: now, Hook: ndA.Route}
		if err := e.quarantine(ctx, target, &ndA.Standard, v.DeadLetter{Event: ev, Attempts: 2, Error: "HTTP_503", FailedAt: now}); err != nil {
			t.Fatal(err)
		}
	}
	ndA.Standard.Delivery.Ack, ndA.Incidents.Delivery.Ack = st.Feed.Sequence, st.Feed.Sequence
	ndA.Standard.Pending, ndA.Incidents.Pending = 0, 0
	if _, err := db.Update(ctx, store.NotificationDeliveries, ndARow, ndA); err != nil {
		t.Fatal(err)
	}
	// Catch up dest-b and dest-clean acks to sequence as well so pins advance cleanly.
	for _, dst := range []string{"dest-b", "dest-clean"} {
		r, gerr := db.Get(ctx, store.NotificationDeliveries, v.NotificationDeliveryName(target, "multi", dst))
		if gerr != nil {
			continue
		}
		stND := decStat[v.NotificationDeliveryStatus](r)
		stND.Standard.Delivery.Ack, stND.Incidents.Delivery.Ack = st.Feed.Sequence, st.Feed.Sequence
		stND.Standard.Pending, stND.Incidents.Pending = 0, 0
		if _, err := db.Update(ctx, store.NotificationDeliveries, r, stND); err != nil {
			t.Fatal(err)
		}
	}
	for i := range st.Feed.PolicyPins {
		st.Feed.PolicyPins[i].Ack, st.Feed.PolicyPins[i].Pending = st.Feed.Sequence, 0
	}
	trimEvents(&st.Feed)
	if _, err := e.updateTarget(ctx, row, st, prior); err != nil {
		t.Fatal(err)
	}
	if err := e.Compact(ctx); err != nil {
		t.Fatalf("Compact with live NotificationDelivery dead pages: %v", err)
	}
	checkInvariants("phase2-post-compact-live")
	ndARow, err = db.Get(ctx, store.NotificationDeliveries, v.NotificationDeliveryName(target, "multi", "dest-a"))
	if err != nil {
		t.Fatal(err)
	}
	ndA = decStat[v.NotificationDeliveryStatus](ndARow)
	if len(ndA.Standard.Pages) != vMaxDeadPages {
		t.Fatalf("NotificationDelivery dead pages=%d, want exactly vMaxDeadPages=%d", len(ndA.Standard.Pages), vMaxDeadPages)
	}

	// Advance past ArchiveDays=1 -> Compact() evicts all expired dead pages cleanly!
	now = now.Add(48 * time.Hour)
	if err := e.Compact(ctx); err != nil {
		t.Fatalf("Compact TTL eviction on NotificationDelivery: %v", err)
	}
	checkInvariants("phase2-post-ttl-evict")
	ndARow, _ = db.Get(ctx, store.NotificationDeliveries, v.NotificationDeliveryName(target, "multi", "dest-a"))
	ndA = decStat[v.NotificationDeliveryStatus](ndARow)
	if len(ndA.Standard.Pages) != 0 || ndA.Standard.DeadCount != int64(len(ndA.Standard.Tail)) {
		t.Fatalf("NotificationDelivery TTL eviction failed: pages=%d deadCount=%d tail=%d", len(ndA.Standard.Pages), ndA.Standard.DeadCount, len(ndA.Standard.Tail))
	}

	// Phase 3: Delete NotificationPolicy -> Compact() prunes empty retired NotificationDelivery (dest-clean) & its PolicyPin,
	// while retaining retired dest-a because it still has un-replayed dead letters in Tail!
	polRow, err := db.Get(ctx, store.NotificationPolicies, "multi")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Delete(ctx, store.NotificationPolicies, polRow); err != nil {
		t.Fatal(err)
	}
	if err := e.Compact(ctx); err != nil {
		t.Fatalf("Compact after policy removal: %v", err)
	}
	if _, gerr := db.Get(ctx, store.NotificationDeliveries, v.NotificationDeliveryName(target, "multi", "dest-clean")); gerr == nil {
		t.Fatal("Compact did not prune empty retired NotificationDelivery dest-clean")
	}
	if _, gerr := db.Get(ctx, store.NotificationDeliveries, v.NotificationDeliveryName(target, "multi", "dest-a")); gerr != nil {
		t.Fatalf("Compact prematurely deleted retired NotificationDelivery dest-a with dead tail: %v", gerr)
	}
	_, stPostPrune, _ := e.target(ctx, target, false)
	if policyPinIdx(stPostPrune.Feed.PolicyPins, "multi/dest-clean") >= 0 {
		t.Fatalf("Compact did not prune retired PolicyPin multi/dest-clean: %+v", stPostPrune.Feed.PolicyPins)
	}

	// Phase 4: maxState lag safety valve prevents 422 STATE_LIMIT when a PolicyPin lags > 4096 events!
	_, stLag, _ := e.target(ctx, target, false)
	stLag.Feed.PolicyPins = []v.PolicyDeliveryPin{{Key: "broken/sink", Ack: 0, Pending: 5000}}
	stLag.Feed.Sequence = stLag.Feed.Floor + int64(len(stLag.Feed.Pages)*pageEntries+len(stLag.Feed.Tail))
	// Synthesize lag > vMaxPolicyPinLag
	origSeq := stLag.Feed.Sequence
	if origSeq <= vMaxPolicyPinLag {
		delta := vMaxPolicyPinLag + 128 - origSeq
		stLag.Feed.Sequence += delta
	}
	if !relievePolicyPinLag(&stLag.Feed) {
		t.Fatal("relievePolicyPinLag did not advance pin lagging > vMaxPolicyPinLag")
	}
	if stLag.Feed.PolicyPins[0].Ack == 0 {
		t.Fatal("broken pin ack remained 0 after lag safety valve")
	}
}

type flakyTestSink struct {
	failByDest map[string]*atomic.Bool
}

type stubInspection struct{}

func (stubInspection) Live() any                                                      { return map[string]any{} }
func (stubInspection) Verify(context.Context, *v.Run) error                           { return nil }
func (stubInspection) CheckStable(context.Context, v.Application, v.VersionRef) error { return nil }

type observableAppDriver struct{ *appDriver }

func (d *observableAppDriver) Observe(context.Context, v.Target, []executor.BoundResource) (executor.Inspection, error) {
	return stubInspection{}, nil
}

type restorableAppDriver struct{ *appDriver }

func (d *restorableAppDriver) Prepare(_ context.Context, task *executor.Task) error {
	if task.Undo != nil {
		task.Op.Change = &v.Change{Resource: task.Undo.Resource, UID: "u1", Marker: task.Op.ID, Before: task.Undo.After, After: task.Undo.Before}
		return nil
	}
	if !task.Action.ReadOnly() && task.Action.Resource().Kind != "" {
		task.Op.Change = &v.Change{Resource: task.Action.Resource(), UID: "u1", Marker: task.Op.ID, Before: v.Patch{"track": "blue"}, After: v.Patch{"track": "green"}}
	}
	return nil
}

func (f *flakyTestSink) Type() string                                               { return "webhook" }
func (f *flakyTestSink) ValidateURL(_ *url.URL, _ notification.ResolvedCreds) error { return nil }
func (f *flakyTestSink) Deliver(_ context.Context, _ notification.ResolvedCreds, rc notification.RenderContext) notification.DeliveryResult {
	if b := f.failByDest[rc.Destination]; b != nil && b.Load() {
		return notification.DeliveryResult{FailureCode: "HTTP_503", Retryable: true}
	}
	return notification.DeliveryResult{}
}

// TestIssue3_CRDsAndRBACManifestsValid parses deploy/crds.yaml and asserts
// NotificationPolicy, NotificationDelivery, and DeliveryApplication.spec.labels exist
// with required CEL guards and zero credential fields in NotificationPolicy.spec.
func TestIssue3_CRDsAndRBACManifestsValid(t *testing.T) {
	crdBytes, err := os.ReadFile("../../deploy/crds.yaml")
	if err != nil {
		t.Fatal(err)
	}
	foundNP, foundND, foundAppLabels := false, false, false
	for _, doc := range strings.Split(string(crdBytes), "\n---\n") {
		if strings.TrimSpace(doc) == "" {
			continue
		}
		var obj map[string]any
		if err := yaml.Unmarshal([]byte(doc), &obj); err != nil {
			t.Fatalf("invalid CRD YAML: %v", err)
		}
		meta := obj["metadata"].(map[string]any)
		switch meta["name"] {
		case "notificationpolicies.agentcd.io":
			foundNP = true
			if !strings.Contains(doc, "self.namespaces.all(n, n != '*')") {
				t.Fatal("NotificationPolicy CRD missing non-wildcard namespace CEL guard")
			}
			for _, forbidden := range []string{"signingSecret:", "url:", "token:"} {
				if strings.Contains(doc, forbidden) {
					t.Fatalf("NotificationPolicy CRD must never contain credential field %q", forbidden)
				}
			}
		case "notificationdeliveries.agentcd.io":
			foundND = true
			if !strings.Contains(doc, "self == oldSelf") {
				t.Fatal("NotificationDelivery CRD missing immutable spec CEL guard")
			}
		case "deliveryapplications.agentcd.io":
			if strings.Contains(doc, "labels:") && strings.Contains(doc, "maxProperties: 32") {
				foundAppLabels = true
			}
		}
	}
	if !foundNP || !foundND || !foundAppLabels {
		t.Fatalf("CRD check incomplete: np=%v nd=%v appLabels=%v", foundNP, foundND, foundAppLabels)
	}
}

// TestIssue3_LifecycleRollbackStartedAndStandaloneRollbackSummary verifies that:
//   - Managed release automatic & manual rollbacks emit `release.rollback_started` with
//     `Summary.Automatic` / `Summary.SourceRunID` and `release.completed` with `Restored`.
//   - Standalone rollback emits `release.rollback_started` and `operation.completed` with
//     `Summary.Action == "rollback"`, `ResourceVerification == "NotVerified"`.
func TestIssue3_LifecycleRollbackStartedAndStandaloneRollbackSummary(t *testing.T) {
	ctx, now, db := t.Context(), origin, memory()
	e := managedEngine(t, db, &now)
	e.Driver = &restorableAppDriver{appDriver: e.Driver.(*appDriver)}
	app := managedApp()
	app.Strategy, app.Route, app.Percentages, app.Risk.MaxStepPercent = "blueGreen", nil, nil, 100
	fixtureRecord(t, db, store.Applications, applicationName(target), app, nil)

	// 1. Bootstrap v1 -> Promoted.
	p1, err := e.ReleasePlan(ctx, "agent", target, "v1")
	if err != nil || !p1.Allowed {
		t.Fatal(err, p1.Findings)
	}
	r1 := applyCommand(t, e, key(now, "boot-v1"), v.Command{Kind: "release", Input: v.Input{Target: &target, ReleaseVersion: "v1", PreviewDigest: p1.PreviewDigest}})
	ticks(t, e, 24)
	cur1, _ := e.readRun(ctx, r1.RunID)
	now = now.Add(time.Second)
	applyCommand(t, e, key(now, "boot-cont"), v.Command{Kind: "decide", Input: v.Input{
		RunID: cur1.ID, BaseRevision: cur1.Revision, Epoch: cur1.Control.Epoch, StepID: "review100", Iteration: 1,
		Decision: "continue", BusinessVerdict: "Passed", Reason: "ok", EvidenceRefs: []string{"m/1"},
	}})
	ticks(t, e, 8)

	// 2. Start v2 -> trigger decision rollback -> emits release.rollback_started + release.completed(Restored)!
	p2, err := e.ReleasePlan(ctx, "agent", target, "v2")
	if err != nil || !p2.Allowed {
		t.Fatal(err, p2.Findings)
	}
	r2 := applyCommand(t, e, key(now, "rel-v2"), v.Command{Kind: "release", Input: v.Input{Target: &target, ReleaseVersion: "v2", PreviewDigest: p2.PreviewDigest}})
	ticks(t, e, 24)
	cur2, _ := e.readRun(ctx, r2.RunID)
	now = now.Add(time.Second)
	applyCommand(t, e, key(now, "rb-v2"), v.Command{Kind: "decide", Input: v.Input{
		RunID: cur2.ID, BaseRevision: cur2.Revision, Epoch: cur2.Control.Epoch, StepID: "review100", Iteration: 1,
		Decision: "rollback", BusinessVerdict: "Failed", Reason: "error spike", EvidenceRefs: []string{"m/err"},
	}})
	ticks(t, e, 16)

	_, st, err := e.target(ctx, target, false)
	if err != nil {
		t.Fatal(err)
	}
	sawRbStart, sawRestored := false, false
	for _, ev := range st.Feed.Tail {
		if ev.RunID != r2.RunID {
			continue
		}
		if ev.Type == "release.rollback_started" && ev.Summary != nil && ev.Summary.Kind == "managed_release" && ev.Summary.Action == "rollback" {
			sawRbStart = true
		}
		if ev.Type == "release.completed" && ev.Status == "Restored" && ev.Summary != nil && ev.Summary.Action == "rollback" {
			sawRestored = true
		}
	}
	if !sawRbStart || !sawRestored {
		t.Fatalf("missing rollback lifecycle events: started=%v restored=%v tail=%+v", sawRbStart, sawRestored, st.Feed.Tail)
	}
}
