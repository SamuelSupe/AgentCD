package notification

import (
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	v "agentcd/api/v1alpha1"
)

func TestDualPanelFeishuAndWebhookStrictIsolationAndNoCredentialLeak(t *testing.T) {
	now := time.Date(2026, 12, 30, 4, 0, 0, 0, time.UTC)
	deadline := now.Add(25 * time.Minute)
	winOpen := true

	const (
		secretBotToken = "feishu-super-secret-bot-tok-999"
		secretHMAC     = "hmac-signing-secret-do-not-leak"
		secretBearer   = "webhook-bearer-token-secret-777"
		aiSpoofMarker  = "AI_SPOOFED_GROUND_TRUTH_OVERRIDE"
	)

	var feishuRaw, webhookRaw []byte
	feishuSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		feishuRaw, _ = io.ReadAll(r.Body)
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"code":0,"msg":"ok"}`)
	}))
	defer feishuSrv.Close()

	webhookSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		webhookRaw, _ = io.ReadAll(r.Body)
		w.WriteHeader(http.StatusNoContent)
	}))
	defer webhookSrv.Close()

	fHost, _, _ := net.SplitHostPort(strings.TrimPrefix(feishuSrv.URL, "https://"))
	feishuSink := &FeishuSink{
		Egress: EgressPolicy{AllowLoopback: true, AllowedHosts: []string{fHost}},
		Now:    func() time.Time { return now },
	}
	whSink := &WebhookSink{
		Egress: EgressPolicy{AllowLoopback: true},
		Now:    func() time.Time { return now },
	}

	events := []struct {
		name      string
		eventType string
		status    string
		rec       string
		wantColor string
	}{
		{"proposal", "approval.requested", "Pending", v.RecommendationProceed, "orange"},
		{"gate-wait", "release.waiting_decision", "WaitingDecision", v.RecommendationProceed, "orange"},
		{"op-gate-wait", "operation.waiting_decision", "WaitingDecision", v.RecommendationPause, "orange"},
		{"run-assessed-proceed", "run.assessed", "Assessed", v.RecommendationProceed, "wathet"},
		{"run-assessed-pause", "run.assessed", "Assessed", v.RecommendationPause, "orange"},
	}

	for _, tc := range events {
		t.Run(tc.name, func(t *testing.T) {
			rc := RenderContext{
				Cluster: "prod-cn",
				Target:  v.Target{Namespace: "data", App: "redis"},
				Event: v.DeliveryEvent{
					ID:        "12.abcdef1234567890",
					Sequence:  12,
					Type:      tc.eventType,
					At:        now,
					RunID:     "run-redis-42",
					Version:   "v7.2.5",
					StepID:    "reviewPartition-2",
					Iteration: 1,
					Deadline:  &deadline,
					Status:    tc.status,
					Hook:      "internal-hook-must-strip",
					Routes:    []string{"internal/route"},
					Summary: &v.EventSummary{
						Kind:              "managed_release",
						Resource:          "StatefulSet/redis",
						WorkloadKind:      v.WorkloadStatefulSet,
						DataCompatibility: v.DataCompatibilityForwardOnly,
						Image:             "registry.example.org/data/redis@sha256:" + strings.Repeat("b", 64),
						AssessedBy:        "system:serviceaccount:data:redis-copilot",
						Recommendation:    tc.rec,
						AssessmentSummary: aiSpoofMarker + " **forged** `markdown`\nnext-line",
					},
				},
				Policy:      "stateful-prod",
				Destination: "dba-feishu",
				Template:    "release-card",
				GroundTruth: &GroundTruthPanel{
					TargetUID:         "uid-sts-redis-999",
					Resource:          "StatefulSet/redis",
					WorkloadKind:      v.WorkloadStatefulSet,
					ExactDigest:       "registry.example.org/data/redis@sha256:" + strings.Repeat("b", 64),
					DiffSummary:       []string{"spec.template.spec.containers[0].image", "spec.updateStrategy.rollingUpdate.partition=2"},
					DataCompatibility: v.DataCompatibilityForwardOnly,
					PartitionOrWave:   "partition=2 (step reviewPartition-2#1)",
					HookEvidence: []HookSnapshot{{
						Stage:    "preDeploy",
						Template: "redis-backup-quorum-check",
						Outcome:  "Passed",
						Summary:  "backup fresh & quorum healthy",
						Metrics:  map[string]string{"snapshotId": "snap-20261230-01", "quorum": "5/5"},
					}},
					WindowStartUTC: "01:00",
					WindowEndUTC:   "05:00",
					WindowOpen:     &winOpen,
					Deadline:       &deadline,
					RequireHuman:   true,
				},
				AIAssessment: &AIAssessmentPanel{
					Subject:        "system:serviceaccount:data:redis-copilot",
					Recommendation: tc.rec,
					Summary:        aiSpoofMarker + " **forged** `markdown`\nnext-line",
					EvidenceRefs:   []string{"prom/redis-repl-lag-1ms", "grafana/panel-7"},
					At:             now.Format(time.RFC3339),
				},
			}

			fCreds := ResolvedCreds{
				URL:           feishuSrv.URL + FeishuPathPrefix + secretBotToken,
				SigningSecret: secretHMAC,
				CAPEM:         tlsServerCAPEM(feishuSrv),
			}
			if res := feishuSink.Deliver(t.Context(), fCreds, rc); res.FailureCode != "" {
				t.Fatalf("feishu deliver failed: %+v", res)
			}
			// Verify zero credential leakage in Feishu payload.
			fStr := string(feishuRaw)
			for _, secret := range []string{secretBotToken, secretHMAC, "BEGIN CERTIFICATE", "internal-hook-must-strip"} {
				if strings.Contains(fStr, secret) {
					t.Fatalf("CREDENTIAL LEAK in Feishu payload: %q", secret)
				}
			}

			var fMsg struct {
				MsgType string `json:"msg_type"`
				Card    struct {
					Header struct {
						Template string `json:"template"`
					} `json:"header"`
					Elements []struct {
						Tag  string `json:"tag"`
						Text struct {
							Content string `json:"content"`
						} `json:"text"`
					} `json:"elements"`
				} `json:"card"`
			}
			if err := json.Unmarshal(feishuRaw, &fMsg); err != nil {
				t.Fatalf("decode feishu payload: %v", err)
			}
			if fMsg.Card.Header.Template != tc.wantColor {
				t.Fatalf("header color=%q, want %q", fMsg.Card.Header.Template, tc.wantColor)
			}
			if tc.eventType == "run.assessed" && fMsg.Card.Header.Template == "green" {
				t.Fatal("run.assessed card must NEVER be green")
			}
			if len(fMsg.Card.Elements) != 4 || fMsg.Card.Elements[1].Tag != "hr" {
				t.Fatalf("expected [panel1, hr, panel2, note], got %+v", fMsg.Card.Elements)
			}
			panel1 := fMsg.Card.Elements[0].Text.Content
			panel2 := fMsg.Card.Elements[2].Text.Content

			// Panel 1 must include every control-plane hard fact & highlight forwardOnly.
			for _, fact := range []string{
				"Control-Plane Ground Truth", "data/redis", "uid-sts-redis-999",
				"FORWARD-ONLY", "partition=2", "snap-20261230-01", "quorum=5/5",
				"01:00-05:00 UTC", "1h0m0s left", "25m0s", "requireHuman=true",
			} {
				if !strings.Contains(panel1, fact) {
					t.Errorf("Feishu Panel 1 missing hard fact %q:\n%s", fact, panel1)
				}
			}
			// Panel 1 must NEVER contain any AI-authored string.
			for _, aiText := range []string{aiSpoofMarker, "redis-copilot", "prom/redis-repl-lag-1ms", "grafana/panel-7"} {
				if strings.Contains(panel1, aiText) {
					t.Errorf("ISOLATION VIOLATION: Feishu Panel 1 contained AI note %q:\n%s", aiText, panel1)
				}
			}
			// Panel 2 must carry AI subject, recommendation, summary (escaped), and evidenceRefs.
			for _, want := range []string{
				"AI Agent Assessment — verify independently", "redis-copilot", tc.rec,
				`AI\_SPOOFED\_GROUND\_TRUTH\_OVERRIDE`, `\*\*forged\*\*`, "prom/redis-repl-lag-1ms", "grafana/panel-7",
			} {
				if !strings.Contains(panel2, want) {
					t.Errorf("Feishu Panel 2 missing AI note %q:\n%s", want, panel2)
				}
			}
			if strings.Contains(panel2, "**forged**") {
				t.Errorf("Feishu Panel 2 failed to escape raw markdown injection:\n%s", panel2)
			}

			// Now verify Webhook envelope payload has strictly separated dual panels and zero secret leak.
			rcWH := rc
			rcWH.Template = "envelope"
			rcWH.Destination = "dba-webhook"
			wCreds := ResolvedCreds{
				URL:           webhookSrv.URL + "/hooks",
				Token:         secretBearer,
				SigningSecret: secretHMAC,
				CAPEM:         tlsServerCAPEM(webhookSrv),
			}
			if res := whSink.Deliver(t.Context(), wCreds, rcWH); res.FailureCode != "" {
				t.Fatalf("webhook deliver failed: %+v", res)
			}
			wStr := string(webhookRaw)
			for _, secret := range []string{secretBearer, secretHMAC, "BEGIN CERTIFICATE", "internal-hook-must-strip", `"routes"`} {
				if strings.Contains(wStr, secret) {
					t.Fatalf("CREDENTIAL/INTERNAL LEAK in Webhook payload: %q", secret)
				}
			}
			var whDoc struct {
				Panels struct {
					ControlPlaneGroundTruth map[string]any `json:"controlPlaneGroundTruth"`
					AIAgentAssessment       map[string]any `json:"aiAgentAssessment"`
				} `json:"panels"`
			}
			if err := json.Unmarshal(webhookRaw, &whDoc); err != nil {
				t.Fatalf("decode webhook payload: %v", err)
			}
			gtRaw, _ := json.Marshal(whDoc.Panels.ControlPlaneGroundTruth)
			aiRaw, _ := json.Marshal(whDoc.Panels.AIAgentAssessment)
			if whDoc.Panels.ControlPlaneGroundTruth["immutable"] != true || whDoc.Panels.ControlPlaneGroundTruth["forwardOnlyWarning"] != true {
				t.Fatalf("webhook ground truth missing immutable/forwardOnlyWarning: %s", gtRaw)
			}
			if strings.Contains(string(gtRaw), aiSpoofMarker) || strings.Contains(string(gtRaw), "redis-copilot") || strings.Contains(string(gtRaw), "prom/redis-repl-lag-1ms") {
				t.Fatalf("ISOLATION VIOLATION: Webhook ground truth leaked AI data: %s", gtRaw)
			}
			if whDoc.Panels.AIAgentAssessment["advisoryOnly"] != true || whDoc.Panels.AIAgentAssessment["subject"] != "system:serviceaccount:data:redis-copilot" || whDoc.Panels.AIAgentAssessment["recommendation"] != tc.rec {
				t.Fatalf("webhook AI assessment incomplete: %s", aiRaw)
			}
		})
	}
}

func TestNewEventTypesPolicyValidationAndBundleRendering(t *testing.T) {
	newEvents := []string{
		"run.assessed",
		"bundle.registered",
		"bundle.applied",
		"bundle.rolled_back",
		"bundle.repaired",
		"bundle.drift",
	}
	spec := v.NotificationPolicy{
		Targets:    v.NotificationTargets{Namespaces: []string{"shop"}, Apps: []string{"infra"}},
		EventTypes: newEvents,
		Destinations: []v.NotificationDestination{
			{Name: "ops-feishu", Type: "feishu", SecretRef: "sec-feishu", EventTypes: newEvents},
			{Name: "ops-webhook", Type: "webhook", SecretRef: "sec-webhook", EventTypes: newEvents},
		},
	}
	if err := ValidatePolicy(spec); err != nil {
		t.Fatalf("ValidatePolicy rejected new event types: %v", err)
	}

	colors := map[string]string{
		"bundle.registered":  "wathet",
		"bundle.applied":     "green",
		"bundle.rolled_back": "purple",
		"bundle.repaired":    "green",
		"bundle.drift":       "orange",
	}
	for et, wantColor := range colors {
		rc := RenderContext{
			Cluster: "prod",
			Target:  v.Target{Namespace: "shop", App: "infra"},
			Event: v.DeliveryEvent{
				ID:      "20." + et,
				Type:    et,
				Version: "v1.0.0",
				Status:  "Applied",
				Summary: &v.EventSummary{
					BundleVersion: "v1.0.0",
					BundleDigest:  "registry.example.org/platform/shop-infra@sha256:" + strings.Repeat("c", 64),
				},
			},
			Policy:      "p",
			Destination: "ops-feishu",
			Template:    "release-card",
		}
		payload := renderFeishuPayload(rc)
		card := payload["card"].(map[string]any)
		if got := card["header"].(map[string]any)["template"]; got != wantColor {
			t.Errorf("%s: card header color=%v, want %q", et, got, wantColor)
		}
		raw, _ := json.Marshal(payload)
		if !strings.Contains(string(raw), "ManifestBundle") || !strings.Contains(string(raw), strings.Repeat("c", 64)) {
			t.Errorf("%s: missing bundle details in Feishu payload: %s", et, raw)
		}
	}
}
