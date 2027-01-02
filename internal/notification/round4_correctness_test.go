package notification

import (
	"net/url"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	v "agentcd/api/v1alpha1"
)

func TestRound4SlackFormattingAnd3000RuneCap(t *testing.T) {
	now := time.Date(2026, 12, 31, 12, 0, 0, 0, time.UTC)
	longRefs := make([]string, 8)
	for i := range longRefs {
		longRefs[i] = "https://grafana.example.org/d/slo?orgId=1&var-a=1&var-b=2&expr=" + strings.Repeat("a<b&c>d", 30)
	}
	longDiffs := make([]string, 8)
	for i := range longDiffs {
		longDiffs[i] = "Deployment/orders: " + strings.Repeat("x<y&z>w", 18)
	}
	rc := RenderContext{
		Cluster:     "prod-a",
		Target:      v.Target{Namespace: "shop", App: "orders_api"},
		Policy:      "prod-alerts",
		Destination: "slack",
		Template:    "release-card",
		Event:       v.DeliveryEvent{ID: "ev-slack", Type: "approval.requested", Status: "Pending", RunID: "run_1", Version: "v2"},
		GroundTruth: &GroundTruthPanel{
			Resource:     "Deployment/orders_api",
			DiffSummary:  longDiffs,
			RequireHuman: true,
		},
		AIAssessment: &AIAssessmentPanel{
			Subject:        "system:serviceaccount:shop:agent_1",
			Recommendation: v.RecommendationProceed,
			Summary:        "error rate < 0.1% & p99 < 100ms " + strings.Repeat("a&b<c>d", 70),
			EvidenceRefs:   longRefs,
		},
		Now: now,
	}

	payload := renderSlackPayload(rc)
	blocks, ok := payload["blocks"].([]any)
	if !ok || len(blocks) < 4 {
		t.Fatalf("expected Block Kit blocks, got %#v", payload)
	}
	gtBlock := blocks[1].(map[string]any)["text"].(map[string]any)["text"].(string)
	aiBlock := blocks[3].(map[string]any)["text"].(map[string]any)["text"].(string)

	// Newlines must be preserved, Lark backslashes must NOT leak, and rune count must be <= 3000.
	if !strings.Contains(gtBlock, "\n") || !strings.Contains(aiBlock, "\n") {
		t.Fatalf("expected newlines preserved in Slack mrkdwn:\nGT=%q\nAI=%q", gtBlock, aiBlock)
	}
	if strings.Contains(gtBlock, `\_`) || strings.Contains(aiBlock, `\&lt;`) || strings.Contains(aiBlock, `**`) {
		t.Fatalf("Lark markdown escaped into Slack mrkdwn:\nGT=%q\nAI=%q", gtBlock, aiBlock)
	}
	if !strings.Contains(aiBlock, "error rate &lt; 0.1% &amp; p99 &lt; 100ms") {
		t.Fatalf("expected clean Slack HTML escaping in AI block, got %q", aiBlock)
	}
	if utf8.RuneCountInString(gtBlock) > 3000 || utf8.RuneCountInString(aiBlock) > 3000 {
		t.Fatalf("Slack section exceeded 3000 runes: gt=%d ai=%d", utf8.RuneCountInString(gtBlock), utf8.RuneCountInString(aiBlock))
	}
	// Truncation must never leave a broken trailing HTML entity.
	cut := truncateSlackMrkdwn(strings.Repeat("&amp;", 700), 3000)
	if utf8.RuneCountInString(cut) > 3000 || strings.HasSuffix(cut, "&") || strings.HasSuffix(cut, "&a") || strings.HasSuffix(cut, "&am") || strings.HasSuffix(cut, "&amp") {
		t.Fatalf("truncateSlackMrkdwn split HTML entity: len=%d suffix=%q", utf8.RuneCountInString(cut), cut[len(cut)-10:])
	}
}

func TestRound4WeComSummaryLimitAndSinkURLQueryValidation(t *testing.T) {
	longRefs := make([]string, 8)
	for i := range longRefs {
		longRefs[i] = "https://obs.example.org/trace/" + strings.Repeat("中文证据", 40)
	}
	rc := RenderContext{
		Cluster:     "prod",
		Target:      v.Target{Namespace: "shop", App: "orders"},
		Policy:      "ops",
		Destination: "wecom",
		Template:    "summary",
		Event:       v.DeliveryEvent{ID: "ev-wc", Type: "approval.requested", Status: "Pending"},
		GroundTruth: &GroundTruthPanel{
			Resource:    "Deployment/orders",
			DiffSummary: []string{strings.Repeat("diff ", 30), strings.Repeat("change ", 30)},
		},
		AIAssessment: &AIAssessmentPanel{
			Subject:      "agent",
			Summary:      strings.Repeat("验证通过 ", 120),
			EvidenceRefs: longRefs,
		},
	}
	p := renderWeComPayload(rc)
	content := p["text"].(map[string]any)["content"].(string)
	if len(content) > 2000 || !utf8.ValidString(content) {
		t.Fatalf("WeCom summary exceeded 2000 UTF-8 bytes or split rune: bytes=%d valid=%v", len(content), utf8.ValidString(content))
	}

	// DingTalk & WeCom ValidateURL must reject malformed queries and extra/stale query parameters.
	dt := &DingTalkSink{}
	dtCreds := ResolvedCreds{SigningSecret: "sec"}
	for _, bad := range []string{
		"https://oapi.dingtalk.com/robot/send?access_token=tok&bad=%ZZ",
		"https://oapi.dingtalk.com/robot/send?access_token=tok&timestamp=123&sign=abc",
		"https://oapi.dingtalk.com/robot/send?access_token=tok&extra=1",
	} {
		u, err := url.Parse(bad)
		if err != nil {
			t.Fatal(err)
		}
		if dt.ValidateURL(u, dtCreds) == nil {
			t.Fatalf("expected DingTalk ValidateURL to reject %q", bad)
		}
	}

	wc := &WeComSink{}
	for _, bad := range []string{
		"https://qyapi.weixin.qq.com/cgi-bin/webhook/send?key=k1&bad=%ZZ",
		"https://qyapi.weixin.qq.com/cgi-bin/webhook/send?key=k1&extra=1",
	} {
		u, err := url.Parse(bad)
		if err != nil {
			t.Fatal(err)
		}
		if wc.ValidateURL(u, ResolvedCreds{}) == nil {
			t.Fatalf("expected WeCom ValidateURL to reject %q", bad)
		}
	}
}

func TestRound4WebhookHeaderCollisionInParseAndValidateURL(t *testing.T) {
	// Setting signatureHeader to default timestamp header while omitting timestampHeader must fail parse AND ValidateURL.
	if _, err := parseCredFieldsExt("https://hooks.example.org/ev", "sec", "", "", "", "", "X-Agentcd-Timestamp", "", nil, "1"); err == nil {
		t.Fatal("expected parseCredFieldsExt to reject signatureHeader colliding with default X-Agentcd-Timestamp")
	}
	if _, err := parseCredFieldsExt("https://hooks.example.org/ev", "sec", "", "", "", "", "", "X-Agentcd-Signature-256", nil, "1"); err == nil {
		t.Fatal("expected parseCredFieldsExt to reject timestampHeader colliding with default X-Agentcd-Signature-256")
	}

	wh := &WebhookSink{}
	u, _ := url.Parse("https://hooks.example.org/ev")
	if err := wh.ValidateURL(u, ResolvedCreds{SignatureHeader: "X-Agentcd-Timestamp"}); err == nil {
		t.Fatal("expected WebhookSink.ValidateURL to reject default header collision")
	}
	if err := wh.ValidateURL(u, ResolvedCreds{CustomHeaders: map[string]string{"Authorization": "bad"}}); err == nil {
		t.Fatal("expected WebhookSink.ValidateURL to reject reserved CustomHeaders")
	}
}
