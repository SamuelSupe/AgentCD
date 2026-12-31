package notification

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	v "agentcd/api/v1alpha1"
)

func testTLSServer(t *testing.T, handler http.HandlerFunc) (*httptest.Server, string, string) {
	t.Helper()
	srv := httptest.NewTLSServer(handler)
	t.Cleanup(srv.Close)
	caPEM := string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw}))
	u, err := url.Parse(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	return srv, caPEM, u.Hostname()
}

func TestValidatePolicySupportsAllIMProvidersAndWebhook(t *testing.T) {
	p := v.NotificationPolicy{
		Targets: v.NotificationTargets{Namespaces: []string{"shop"}, Apps: []string{"*"}},
		Destinations: []v.NotificationDestination{
			{Name: "feishu-bot", Type: "feishu", SecretRef: "s-feishu", Template: "release-card"},
			{Name: "slack-bot", Type: "slack", SecretRef: "s-slack", Template: "release-card"},
			{Name: "ding-bot", Type: "dingtalk", SecretRef: "s-ding", Template: "summary"},
			{Name: "wecom-bot", Type: "wecom", SecretRef: "s-wecom"},
			{Name: "wh-audit", Type: "webhook", SecretRef: "s-wh", Template: "envelope"},
		},
	}
	if err := ValidatePolicy(p); err != nil {
		t.Fatalf("expected all 5 providers to validate, got %v", err)
	}
	bad := p
	bad.Destinations = []v.NotificationDestination{{Name: "slack-bad", Type: "slack", SecretRef: "s-slack", Template: "envelope"}}
	if err := ValidatePolicy(bad); err == nil {
		t.Fatalf("expected envelope template on slack to fail")
	}
}

func TestWebhookSinkCustomHeadersSignatureAndDualPanel(t *testing.T) {
	now := time.Date(2026, 12, 31, 12, 0, 0, 0, time.UTC)
	var gotHeaders http.Header
	var gotBody []byte
	srv, caPEM, host := testTLSServer(t, func(w http.ResponseWriter, r *http.Request) {
		gotHeaders = r.Header.Clone()
		gotBody, _ = io.ReadAll(r.Body)
		w.WriteHeader(http.StatusOK)
	})

	egress := EgressPolicy{AllowedHosts: []string{host}, AllowLoopback: true}
	sink := &WebhookSink{Egress: egress, Now: func() time.Time { return now }}
	creds := ResolvedCreds{
		URL:             srv.URL + "/events",
		CAPEM:           caPEM,
		SigningSecret:   "wh-secret-123",
		SignatureHeader: "X-Custom-Sig",
		TimestampHeader: "X-Custom-Ts",
		CustomHeaders:   map[string]string{"X-Tenant": "platform-core"},
	}
	rc := RenderContext{
		Cluster:     "prod-a",
		Target:      v.Target{Namespace: "data", App: "pg"},
		Policy:      "ops",
		Destination: "audit",
		Template:    "envelope",
		Event:       v.DeliveryEvent{ID: "ev-1", Type: "release.waiting_decision", Status: "WaitingDecision", RunID: "run-1"},
		GroundTruth: &GroundTruthPanel{Resource: "StatefulSet/pg", RequireHuman: true, DataCompatibility: v.DataCompatibilityForwardOnly},
		AIAssessment: &AIAssessmentPanel{
			Subject: "system:serviceaccount:data:copilot", Recommendation: v.RecommendationProceed, Summary: "replication lag 0ms",
		},
	}
	res := sink.Deliver(t.Context(), creds, rc)
	if res.FailureCode != "" {
		t.Fatalf("unexpected webhook failure: %+v", res)
	}
	if gotHeaders.Get("X-Tenant") != "platform-core" {
		t.Fatalf("expected custom header X-Tenant, got %v", gotHeaders)
	}
	wantTS := "1798718400"
	if gotHeaders.Get("X-Custom-Ts") != wantTS {
		t.Fatalf("expected custom timestamp header %s, got %q", wantTS, gotHeaders.Get("X-Custom-Ts"))
	}
	mac := hmac.New(sha256.New, []byte(creds.SigningSecret))
	mac.Write([]byte(wantTS + "."))
	mac.Write(gotBody)
	wantSig := "sha256=" + hex.EncodeToString(mac.Sum(nil))
	if gotHeaders.Get("X-Custom-Sig") != wantSig {
		t.Fatalf("expected custom signature %s, got %q", wantSig, gotHeaders.Get("X-Custom-Sig"))
	}
	var decoded map[string]any
	if err := json.Unmarshal(gotBody, &decoded); err != nil {
		t.Fatal(err)
	}
	if decoded["schemaVersion"] != "v1" || decoded["panels"] == nil {
		t.Fatalf("expected schemaVersion=v1 and dual panels in webhook payload: %v", decoded)
	}

	// Reserved headers must be rejected.
	badCreds := creds
	badCreds.CustomHeaders = map[string]string{"Authorization": "spoof"}
	if badRes := sink.Deliver(t.Context(), badCreds, rc); badRes.FailureCode != "RouteUnavailable" {
		t.Fatalf("expected reserved custom header rejection, got %+v", badRes)
	}
}

func TestSlackDingTalkWeComSinks(t *testing.T) {
	now := time.Date(2026, 12, 31, 12, 0, 0, 0, time.UTC)
	rc := RenderContext{
		Cluster:     "prod-a",
		Target:      v.Target{Namespace: "shop", App: "orders"},
		Policy:      "prod-alerts",
		Destination: "im",
		Template:    "release-card",
		TitlePrefix: "[PROD]",
		Event:       v.DeliveryEvent{ID: "ev-2", Type: "approval.requested", Status: "Pending", RunID: "run-2", Version: "v2"},
		GroundTruth: &GroundTruthPanel{Resource: "Deployment/orders", RequireHuman: true},
		AIAssessment: &AIAssessmentPanel{
			Subject: "system:serviceaccount:shop:agent", Recommendation: v.RecommendationProceed, Summary: "error rate < 0.1%",
		},
	}

	t.Run("slack", func(t *testing.T) {
		var body map[string]any
		srv, caPEM, host := testTLSServer(t, func(w http.ResponseWriter, r *http.Request) {
			_ = json.NewDecoder(r.Body).Decode(&body)
			_, _ = w.Write([]byte("ok"))
		})
		sink := &SlackSink{Egress: EgressPolicy{AllowedHosts: []string{host}, AllowLoopback: true}, Now: func() time.Time { return now }}
		creds := ResolvedCreds{URL: srv.URL + "/services/T000/B000/XXXX", CAPEM: caPEM}
		if res := sink.Deliver(t.Context(), creds, rc); res.FailureCode != "" {
			t.Fatalf("slack delivery failed: %+v", res)
		}
		blocks, ok := body["blocks"].([]any)
		if !ok || len(blocks) < 4 {
			t.Fatalf("expected Block Kit dual-panel blocks, got %v", body)
		}
		if err := sink.ValidateURL(mustParseURL(t, "https://hooks.slack.com/bad"), creds); err == nil {
			t.Fatalf("expected invalid slack path rejection")
		}
	})

	t.Run("dingtalk", func(t *testing.T) {
		var gotQuery url.Values
		var body map[string]any
		respCode := 0
		srv, caPEM, host := testTLSServer(t, func(w http.ResponseWriter, r *http.Request) {
			gotQuery = r.URL.Query()
			_ = json.NewDecoder(r.Body).Decode(&body)
			_ = json.NewEncoder(w).Encode(map[string]int{"errcode": respCode})
		})
		sink := &DingTalkSink{Egress: EgressPolicy{AllowedHosts: []string{host}, AllowLoopback: true}, Now: func() time.Time { return now }}
		creds := ResolvedCreds{URL: srv.URL + "/robot/send?access_token=tok123", SigningSecret: "SEC-ding", CAPEM: caPEM}
		if res := sink.Deliver(t.Context(), creds, rc); res.FailureCode != "" {
			t.Fatalf("dingtalk delivery failed: %+v", res)
		}
		wantTS := "1798718400000"
		mac := hmac.New(sha256.New, []byte(creds.SigningSecret))
		mac.Write([]byte(wantTS + "\n" + creds.SigningSecret))
		wantSign := base64.StdEncoding.EncodeToString(mac.Sum(nil))
		if gotQuery.Get("timestamp") != wantTS || gotQuery.Get("sign") != wantSign {
			t.Fatalf("dingtalk signature mismatch: query=%v wantSign=%s", gotQuery, wantSign)
		}
		if body["msgtype"] != "markdown" {
			t.Fatalf("expected markdown payload, got %v", body)
		}
		// Non-zero DingTalk errcode on HTTP 200 must trigger retryable failure.
		respCode = 310000
		if res := sink.Deliver(t.Context(), creds, rc); res.FailureCode != "DINGTALK_CODE_310000" || !res.Retryable {
			t.Fatalf("expected retryable DINGTALK_CODE_310000, got %+v", res)
		}
		// Missing signing secret without AllowUnsigned must fail validation.
		if err := sink.ValidateURL(mustParseURL(t, creds.URL), ResolvedCreds{URL: creds.URL, CAPEM: caPEM}); err == nil {
			t.Fatalf("expected unsigned dingtalk rejection")
		}
	})

	t.Run("wecom", func(t *testing.T) {
		var body map[string]any
		respCode := 0
		srv, caPEM, host := testTLSServer(t, func(w http.ResponseWriter, r *http.Request) {
			_ = json.NewDecoder(r.Body).Decode(&body)
			_ = json.NewEncoder(w).Encode(map[string]int{"errcode": respCode})
		})
		sink := &WeComSink{Egress: EgressPolicy{AllowedHosts: []string{host}, AllowLoopback: true}, Now: func() time.Time { return now }}
		creds := ResolvedCreds{URL: srv.URL + "/cgi-bin/webhook/send?key=botkey99", CAPEM: caPEM}
		if res := sink.Deliver(t.Context(), creds, rc); res.FailureCode != "" {
			t.Fatalf("wecom delivery failed: %+v", res)
		}
		if body["msgtype"] != "markdown" {
			t.Fatalf("expected wecom markdown payload, got %v", body)
		}
		md, _ := body["markdown"].(map[string]any)
		if !strings.Contains(md["content"].(string), "AI Agent Assessment") {
			t.Fatalf("expected dual-panel content in wecom markdown: %v", md)
		}
		respCode = 93000
		if res := sink.Deliver(t.Context(), creds, rc); res.FailureCode != "WECOM_CODE_93000" || !res.Retryable {
			t.Fatalf("expected retryable WECOM_CODE_93000, got %+v", res)
		}
	})
}

func mustParseURL(t *testing.T, raw string) *url.URL {
	t.Helper()
	u, err := url.Parse(raw)
	if err != nil {
		t.Fatal(err)
	}
	return u
}
