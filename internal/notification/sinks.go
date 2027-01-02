package notification

import (
	"bytes"
	"cmp"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

const (
	SlackPathPrefix = "/services/"
	DingTalkPath    = "/robot/send"
	WeComPath       = "/cgi-bin/webhook/send"
)

var (
	DefaultSlackHosts    = []string{"hooks.slack.com"}
	DefaultDingTalkHosts = []string{"oapi.dingtalk.com"}
	DefaultWeComHosts    = []string{"qyapi.weixin.qq.com"}
	slackMDEscaper       = strings.NewReplacer("&", "&amp;", "<", "&lt;", ">", "&gt;")
)

type (
	// SlackSink delivers structured Block Kit / text messages to Slack incoming webhooks.
	SlackSink struct {
		Egress EgressPolicy
		Now    func() time.Time
	}
	// DingTalkSink delivers signed markdown / text messages to DingTalk custom bots.
	DingTalkSink struct {
		Egress EgressPolicy
		Now    func() time.Time
	}
	// WeComSink delivers markdown / text messages to WeCom (Enterprise WeChat) group bots.
	WeComSink struct {
		Egress EgressPolicy
		Now    func() time.Time
	}
)

func escSlack(s string, maxLen int) string { return slackMDEscaper.Replace(cleanText(s, maxLen)) }

// truncateSlackMrkdwn bounds an already-escaped Slack mrkdwn string to maxRunes
// without splitting an HTML entity (&amp;, &lt;, &gt;).
func truncateSlackMrkdwn(s string, maxRunes int) string {
	if maxRunes <= 0 || utf8.RuneCountInString(s) <= maxRunes {
		return s
	}
	cut := 0
	for count := 0; cut < len(s) && count < maxRunes; count++ {
		_, size := utf8.DecodeRuneInString(s[cut:])
		cut += size
	}
	out := s[:cut]
	// Never leave a partial entity (&amp;, &lt;, &gt;) at the end of the string.
	if amp := strings.LastIndexByte(out, '&'); amp >= 0 && amp >= len(out)-5 {
		tail := out[amp:]
		if tail != "&amp;" && tail != "&lt;" && tail != "&gt;" && !strings.ContainsAny(tail, " \n;") {
			out = out[:amp]
		}
	}
	return out
}

func truncateUTF8Bytes(s string, maxBytes int) string {
	if maxBytes <= 0 || len(s) <= maxBytes {
		return s
	}
	cut := maxBytes
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut]
}

func formatSlackGenericLines(rc RenderContext, banner string) []string {
	ev := rc.Event
	md := []string{
		"*" + escSlack(banner, 200) + "*",
		fmt.Sprintf("*Cluster:* %s  |  *Target:* `%s`", escSlack(rc.Cluster, 64), escSlack(rc.Target.String(), 128)),
		fmt.Sprintf("*Event:* `%s`  |  *Status:* %s", escSlack(ev.Type, 64), escSlack(cmp.Or(ev.Status, "-"), 48)),
	}
	if ev.RunID != "" {
		line := fmt.Sprintf("*Run ID:* `%s`", escSlack(ev.RunID, 80))
		if ev.ExternalTaskID != "" {
			line += fmt.Sprintf("  |  *Task:* `%s`", escSlack(ev.ExternalTaskID, 128))
		}
		md = append(md, line)
	}
	if ev.Version != "" {
		md = append(md, fmt.Sprintf("*Version:* `%s`", escSlack(ev.Version, 64)))
	}
	if ev.Summary != nil {
		s := ev.Summary
		if s.TrafficPercent != nil {
			md = append(md, fmt.Sprintf("*Traffic:* %d%%", *s.TrafficPercent))
		}
		if s.Resource != "" {
			md = append(md, fmt.Sprintf("*Resource:* `%s`", escSlack(s.Resource, 128)))
		}
		if s.Image != "" {
			md = append(md, fmt.Sprintf("*Image:* `%s`", escSlack(s.Image, 160)))
		}
		if s.BundleVersion != "" {
			md = append(md, fmt.Sprintf("*Bundle Version:* `%s`", escSlack(s.BundleVersion, 64)))
		}
		if s.BundleDigest != "" {
			md = append(md, fmt.Sprintf("*Bundle Digest:* `%s`", escSlack(s.BundleDigest, 160)))
		}
		if s.DataCompatibility != "" {
			md = append(md, fmt.Sprintf("*DataCompatibility:* `%s`", escSlack(s.DataCompatibility, 32)))
		}
		if s.Template != "" {
			md = append(md, fmt.Sprintf("*Template:* `%s`", escSlack(s.Template, 64)))
		}
		if s.SourceRunID != "" {
			md = append(md, fmt.Sprintf("*Source Run:* `%s`", escSlack(s.SourceRunID, 80)))
		}
	}
	if ev.StepID != "" {
		stepLine := fmt.Sprintf("*Step:* `%s`", escSlack(ev.StepID, 64))
		if ev.Deadline != nil {
			stepLine += fmt.Sprintf("  |  *Deadline:* %s", ev.Deadline.UTC().Format(time.RFC3339))
		}
		md = append(md, stepLine)
	}
	if ev.Code != "" {
		md = append(md, fmt.Sprintf("*Code:* `%s`", escSlack(ev.Code, 64)))
	}
	return md
}

func formatSlackDualPanelLines(rc RenderContext, banner string, dp dualPanelData) (gtText, aiText string) {
	gt := dp.GroundTruth
	str := func(m map[string]any, k string) string {
		s, _ := m[k].(string)
		return s
	}
	gtLines := []string{
		"*" + escSlack(banner, 200) + "*",
		"*[Panel 1] Control-Plane Ground Truth (Immutable)*",
		fmt.Sprintf("*Cluster:* %s  |  *Target:* `%s`", escSlack(str(gt, "cluster"), 64), escSlack(str(gt, "target"), 128)),
	}
	var wlParts []string
	if wk := str(gt, "workloadKind"); wk != "" {
		wlParts = append(wlParts, "*Workload:* `"+escSlack(wk, 48)+"`")
	}
	if res := str(gt, "resource"); res != "" {
		wlParts = append(wlParts, "*Resource:* `"+escSlack(res, 128)+"`")
	}
	if uid := str(gt, "targetUid"); uid != "" {
		wlParts = append(wlParts, "*UID:* `"+escSlack(uid, 80)+"`")
	}
	if len(wlParts) > 0 {
		gtLines = append(gtLines, strings.Join(wlParts, "  |  "))
	}
	gtLines = append(gtLines, fmt.Sprintf("*Event:* `%s`  |  *Status:* %s", escSlack(str(gt, "eventType"), 64), escSlack(cmp.Or(str(gt, "status"), "-"), 48)))
	var idParts []string
	if runID := str(gt, "runId"); runID != "" {
		idParts = append(idParts, "*Run ID:* `"+escSlack(runID, 80)+"`")
	}
	if ver := str(gt, "version"); ver != "" {
		idParts = append(idParts, "*Version:* `"+escSlack(ver, 64)+"`")
	}
	if len(idParts) > 0 {
		gtLines = append(gtLines, strings.Join(idParts, "  |  "))
	}
	if dig := str(gt, "exactDigest"); dig != "" {
		gtLines = append(gtLines, fmt.Sprintf("*Exact Digest:* `%s`", escSlack(dig, 200)))
	}
	if diffs, ok := gt["diffSummary"].([]string); ok && len(diffs) > 0 {
		var clean []string
		for _, d := range diffs[:min(len(diffs), 8)] {
			clean = append(clean, "`"+escSlack(d, 140)+"`")
		}
		gtLines = append(gtLines, "*Managed Diff:* "+strings.Join(clean, "; "))
	}
	if dc := str(gt, "dataCompatibility"); dc != "" {
		if fwd, _ := gt["forwardOnlyWarning"].(bool); fwd {
			gtLines = append(gtLines, "*DataCompatibility:* :warning: *FORWARD-ONLY* (`forwardOnly` — irreversible data; auto-rollback forbidden, freeze on anomaly)")
		} else {
			gtLines = append(gtLines, fmt.Sprintf("*DataCompatibility:* `%s`", escSlack(dc, 32)))
		}
	}
	if pw := str(gt, "partitionOrWave"); pw != "" {
		gtLines = append(gtLines, fmt.Sprintf("*Partition / Wave:* `%s`", escSlack(pw, 80)))
	}
	if rh, _ := gt["requireHuman"].(bool); rh {
		gtLines = append(gtLines, "*Human Gate:* `requireHuman=true` (ServiceAccounts blocked)")
	}
	if hooks, ok := gt["hookEvidence"].([]map[string]any); ok && len(hooks) > 0 {
		var hParts []string
		for _, h := range hooks[:min(len(hooks), 6)] {
			seg := fmt.Sprintf("%s=%s", escSlack(cmp.Or(str(h, "stage"), "hook"), 32), escSlack(cmp.Or(str(h, "outcome"), "-"), 32))
			if tmpl := str(h, "template"); tmpl != "" {
				seg += "(" + escSlack(tmpl, 48) + ")"
			}
			if sum := str(h, "summary"); sum != "" {
				seg += ": " + escSlack(sum, 120)
			}
			hParts = append(hParts, seg)
		}
		gtLines = append(gtLines, "*Hook Snapshot Evidence (fail-closed):* "+strings.Join(hParts, "; "))
	}
	var wParts []string
	if win := str(gt, "utcWindow"); win != "" {
		seg := "*UTC Window:* " + escSlack(win, 48)
		if rem := str(gt, "remainingWindow"); rem != "" {
			seg += " (" + escSlack(rem, 24) + " left)"
		}
		wParts = append(wParts, seg)
	}
	if dl := str(gt, "remainingDeadline"); dl != "" {
		wParts = append(wParts, "*Deadline:* "+escSlack(dl, 64))
	}
	if len(wParts) > 0 {
		gtLines = append(gtLines, strings.Join(wParts, "  |  "))
	}
	if rc.Event.Code != "" {
		gtLines = append(gtLines, fmt.Sprintf("*Code:* `%s`", escSlack(rc.Event.Code, 64)))
	}

	ai := dp.AIAssessment
	aiSubj, aiRec, aiSum := str(ai, "subject"), str(ai, "recommendation"), str(ai, "summary")
	aiRefs, _ := ai["evidenceRefs"].([]string)
	aiLines := []string{"*[Panel 2] AI Agent Assessment — verify independently*"}
	if aiSubj == "" && aiRec == "" && aiSum == "" && len(aiRefs) == 0 {
		aiLines = append(aiLines, "_No AI agent assessment attached yet._")
	} else {
		if aiSubj != "" {
			aiLines = append(aiLines, fmt.Sprintf("*Agent Subject:* `%s`", escSlack(aiSubj, 128)))
		}
		if aiRec != "" {
			aiLines = append(aiLines, fmt.Sprintf("*Recommendation:* `%s`", escSlack(aiRec, 32)))
		}
		if aiSum != "" {
			aiLines = append(aiLines, fmt.Sprintf("*Summary:* %s", escSlack(aiSum, 512)))
		}
		if len(aiRefs) > 0 {
			var refs []string
			for _, ref := range aiRefs[:min(len(aiRefs), 8)] {
				refs = append(refs, "`"+escSlack(ref, 256)+"`")
			}
			aiLines = append(aiLines, "*Evidence Refs:* "+strings.Join(refs, ", "))
		}
	}
	return truncateSlackMrkdwn(strings.Join(gtLines, "\n"), 3000), truncateSlackMrkdwn(strings.Join(aiLines, "\n"), 3000)
}

func formatIMTitleAndFooter(rc RenderContext) (title, banner, footer string) {
	ev := rc.Event
	_, banner = eventVerificationBanner(ev)
	prefix := cleanText(rc.TitlePrefix, 48)
	title = fmt.Sprintf("%s %s (%s)", rc.Target.String(), ev.Type, cmp.Or(cleanText(ev.Status, 32), "update"))
	if prefix != "" {
		title = prefix + " " + title
	}
	title = cleanText(title, 140)
	footer = fmt.Sprintf("Event ID: %s | Policy: %s/%s", cleanText(ev.ID, 80), cleanText(rc.Policy, 63), cleanText(rc.Destination, 63))
	return title, banner, footer
}

func formatPlainSummaryLines(rc RenderContext, title, banner, footer string) []string {
	ev := rc.Event
	if isDualPanelEvent(rc) {
		dp := buildDualPanelData(rc)
		lines := []string{title, banner, "--- Control-Plane Ground Truth (Immutable) ---"}
		lines = append(lines, dp.GTLines[1:]...)
		lines = append(lines, "--- AI Agent Assessment (verify independently) ---")
		lines = append(lines, dp.AILines[1:]...)
		lines = append(lines, footer)
		return lines
	}
	lines := []string{
		title,
		banner,
		fmt.Sprintf("Cluster: %s | Target: %s", cleanText(rc.Cluster, 64), rc.Target.String()),
	}
	if ev.RunID != "" {
		lines = append(lines, "Run: "+cleanText(ev.RunID, 80))
	}
	if ev.Version != "" {
		lines = append(lines, "Version: "+cleanText(ev.Version, 64))
	}
	if ev.Summary != nil && ev.Summary.Image != "" {
		lines = append(lines, "Image: "+cleanText(ev.Summary.Image, 160))
	}
	if ev.Summary != nil && ev.Summary.BundleDigest != "" {
		lines = append(lines, "BundleDigest: "+cleanText(ev.Summary.BundleDigest, 160))
	}
	if ev.Code != "" {
		lines = append(lines, "Code: "+cleanText(ev.Code, 64))
	}
	lines = append(lines, footer)
	return lines
}

func formatGenericMDLines(rc RenderContext, banner string) []string {
	ev := rc.Event
	md := []string{
		"**" + escLark(banner, 200) + "**",
		fmt.Sprintf("**Cluster:** %s  |  **Target:** `%s`", escLark(rc.Cluster, 64), escLark(rc.Target.String(), 128)),
		fmt.Sprintf("**Event:** `%s`  |  **Status:** %s", escLark(ev.Type, 64), escLark(cmp.Or(ev.Status, "-"), 48)),
	}
	if ev.RunID != "" {
		line := fmt.Sprintf("**Run ID:** `%s`", escLark(ev.RunID, 80))
		if ev.ExternalTaskID != "" {
			line += fmt.Sprintf("  |  **Task:** `%s`", escLark(ev.ExternalTaskID, 128))
		}
		md = append(md, line)
	}
	if ev.Version != "" {
		md = append(md, fmt.Sprintf("**Version:** `%s`", escLark(ev.Version, 64)))
	}
	if ev.Summary != nil {
		s := ev.Summary
		if s.TrafficPercent != nil {
			md = append(md, fmt.Sprintf("**Traffic:** %d%%", *s.TrafficPercent))
		}
		if s.Resource != "" {
			md = append(md, fmt.Sprintf("**Resource:** `%s`", escLark(s.Resource, 128)))
		}
		if s.Image != "" {
			md = append(md, fmt.Sprintf("**Image:** `%s`", escLark(s.Image, 160)))
		}
		if s.BundleVersion != "" {
			md = append(md, fmt.Sprintf("**Bundle Version:** `%s`", escLark(s.BundleVersion, 64)))
		}
		if s.BundleDigest != "" {
			md = append(md, fmt.Sprintf("**Bundle Digest:** `%s`", escLark(s.BundleDigest, 160)))
		}
		if s.DataCompatibility != "" {
			md = append(md, fmt.Sprintf("**DataCompatibility:** `%s`", escLark(s.DataCompatibility, 32)))
		}
		if s.Template != "" {
			md = append(md, fmt.Sprintf("**Template:** `%s`", escLark(s.Template, 64)))
		}
		if s.SourceRunID != "" {
			md = append(md, fmt.Sprintf("**Source Run:** `%s`", escLark(s.SourceRunID, 80)))
		}
	}
	if ev.StepID != "" {
		stepLine := fmt.Sprintf("**Step:** `%s`", escLark(ev.StepID, 64))
		if ev.Deadline != nil {
			stepLine += fmt.Sprintf("  |  **Deadline:** %s", ev.Deadline.UTC().Format(time.RFC3339))
		}
		md = append(md, stepLine)
	}
	if ev.Code != "" {
		md = append(md, fmt.Sprintf("**Code:** `%s`", escLark(ev.Code, 64)))
	}
	return md
}

func imHostAllowed(host string, defaultHosts []string, egress EgressPolicy, creds ResolvedCreds) (allowPrivate bool, ok bool) {
	if hostMatchesList(host, defaultHosts) {
		return false, true
	}
	if hostMatchesList(host, egress.AllowedHosts) && creds.CAPEM != "" {
		return true, true
	}
	return false, false
}

// ---------- SlackSink ----------

func (s *SlackSink) Type() string { return "slack" }

func (s *SlackSink) ValidateURL(u *url.URL, creds ResolvedCreds) error {
	if u == nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.Fragment != "" || u.RawQuery != "" || u.ForceQuery {
		return errors.New("invalid_url")
	}
	if u.EscapedPath() != u.Path || !strings.HasPrefix(u.Path, SlackPathPrefix) {
		return errors.New("invalid_slack_path")
	}
	rest := strings.TrimPrefix(u.Path, SlackPathPrefix)
	parts := strings.Split(rest, "/")
	if len(parts) < 3 {
		return errors.New("invalid_slack_path")
	}
	for _, seg := range parts {
		if seg == "" || seg == "." || seg == ".." || strings.ContainsAny(seg, `\%`) {
			return errors.New("invalid_slack_path")
		}
	}
	if _, ok := imHostAllowed(u.Hostname(), DefaultSlackHosts, s.Egress, creds); !ok {
		return errors.New("slack_host_not_allowed")
	}
	return nil
}

func renderSlackPayload(rc RenderContext) map[string]any {
	title, banner, footer := formatIMTitleAndFooter(rc)
	if rc.Template == "summary" {
		return map[string]any{
			"text": strings.Join(formatPlainSummaryLines(rc, title, banner, footer), "\n"),
		}
	}
	var blocks []any
	blocks = append(blocks, map[string]any{
		"type": "header",
		"text": map[string]any{"type": "plain_text", "text": cleanText(title, 140), "emoji": true},
	})
	if isDualPanelEvent(rc) {
		dp := buildDualPanelData(rc)
		gtText, aiText := formatSlackDualPanelLines(rc, banner, dp)
		blocks = append(blocks,
			map[string]any{"type": "section", "text": map[string]any{"type": "mrkdwn", "text": gtText}},
			map[string]any{"type": "divider"},
			map[string]any{"type": "section", "text": map[string]any{"type": "mrkdwn", "text": aiText}},
		)
	} else {
		body := truncateSlackMrkdwn(strings.Join(formatSlackGenericLines(rc, banner), "\n"), 3000)
		blocks = append(blocks, map[string]any{
			"type": "section",
			"text": map[string]any{"type": "mrkdwn", "text": body},
		})
	}
	blocks = append(blocks, map[string]any{
		"type":     "context",
		"elements": []any{map[string]any{"type": "plain_text", "text": footer}},
	})
	return map[string]any{
		"text":   title + " — " + banner,
		"blocks": blocks,
	}
}

func (s *SlackSink) Deliver(ctx context.Context, creds ResolvedCreds, rc RenderContext) DeliveryResult {
	u, err := url.Parse(creds.URL)
	if err != nil || s.ValidateURL(u, creds) != nil {
		return DeliveryResult{FailureCode: "RouteUnavailable", Retryable: false}
	}
	allowPrivate, _ := imHostAllowed(u.Hostname(), DefaultSlackHosts, s.Egress, creds)
	client, cerr := buildNotificationClient(s.Egress, creds, allowPrivate, u.Hostname(), rc.TimeoutSeconds)
	if cerr != nil {
		return DeliveryResult{FailureCode: "RouteUnavailable", Retryable: false}
	}
	rc.Event.Hook, rc.Event.Routes = "", nil
	if rc.Now.IsZero() && s.Now != nil {
		rc.Now = s.Now()
	}
	data, merr := json.Marshal(renderSlackPayload(rc))
	if merr != nil {
		return DeliveryResult{FailureCode: "EncodeFailed", Retryable: false}
	}
	req, rerr := http.NewRequestWithContext(ctx, http.MethodPost, creds.URL, bytes.NewReader(data))
	if rerr != nil {
		return DeliveryResult{FailureCode: "RequestFailed", Retryable: false}
	}
	req.Header = http.Header{"Content-Type": {"application/json"}, "Idempotency-Key": {rc.Event.ID}}
	req.GetBody = nil
	resp, derr := client.Do(req)
	if derr != nil {
		return DeliveryResult{FailureCode: "TransportError", Retryable: true}
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, MaxResponseBody))
	if resp.StatusCode/100 != 2 {
		return DeliveryResult{FailureCode: fmt.Sprintf("HTTP_%d", resp.StatusCode), Retryable: true}
	}
	return DeliveryResult{}
}

// ---------- DingTalkSink ----------

func (s *DingTalkSink) Type() string { return "dingtalk" }

func (s *DingTalkSink) ValidateURL(u *url.URL, creds ResolvedCreds) error {
	if u == nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.Fragment != "" {
		return errors.New("invalid_url")
	}
	if u.EscapedPath() != u.Path || u.Path != DingTalkPath {
		return errors.New("invalid_dingtalk_path")
	}
	q, qerr := url.ParseQuery(u.RawQuery)
	tok := q.Get("access_token")
	if qerr != nil || len(q) != 1 || tok == "" || len(q["access_token"]) != 1 || strings.ContainsAny(tok, " \t\r\n/\\") {
		return errors.New("invalid_dingtalk_token")
	}
	if creds.SigningSecret == "" && !creds.AllowUnsigned {
		return errors.New("dingtalk_signing_required")
	}
	if _, ok := imHostAllowed(u.Hostname(), DefaultDingTalkHosts, s.Egress, creds); !ok {
		return errors.New("dingtalk_host_not_allowed")
	}
	return nil
}

func renderDingTalkPayload(rc RenderContext) map[string]any {
	title, banner, footer := formatIMTitleAndFooter(rc)
	if rc.Template == "summary" {
		return map[string]any{
			"msgtype": "text",
			"text":    map[string]any{"content": strings.Join(formatPlainSummaryLines(rc, title, banner, footer), "\n")},
		}
	}
	var lines []string
	lines = append(lines, "### "+escLark(title, 140))
	if isDualPanelEvent(rc) {
		dp := buildDualPanelData(rc)
		lines = append(lines, "**"+escLark(banner, 200)+"**")
		lines = append(lines, dp.GTLines...)
		lines = append(lines, "---")
		lines = append(lines, dp.AILines...)
	} else {
		lines = append(lines, formatGenericMDLines(rc, banner)...)
	}
	lines = append(lines, "", "> "+escLark(footer, 200))
	return map[string]any{
		"msgtype": "markdown",
		"markdown": map[string]any{
			"title": title,
			"text":  strings.Join(lines, "\n\n"),
		},
	}
}

func (s *DingTalkSink) Deliver(ctx context.Context, creds ResolvedCreds, rc RenderContext) DeliveryResult {
	u, err := url.Parse(creds.URL)
	if err != nil || s.ValidateURL(u, creds) != nil {
		return DeliveryResult{FailureCode: "RouteUnavailable", Retryable: false}
	}
	allowPrivate, _ := imHostAllowed(u.Hostname(), DefaultDingTalkHosts, s.Egress, creds)
	client, cerr := buildNotificationClient(s.Egress, creds, allowPrivate, u.Hostname(), rc.TimeoutSeconds)
	if cerr != nil {
		return DeliveryResult{FailureCode: "RouteUnavailable", Retryable: false}
	}
	rc.Event.Hook, rc.Event.Routes = "", nil
	if rc.Now.IsZero() && s.Now != nil {
		rc.Now = s.Now()
	}
	reqURL := *u
	if creds.SigningSecret != "" {
		nowFn := s.Now
		if nowFn == nil {
			nowFn = time.Now
		}
		ts := strconv.FormatInt(nowFn().UTC().UnixMilli(), 10)
		mac := hmac.New(sha256.New, []byte(creds.SigningSecret))
		mac.Write([]byte(ts + "\n" + creds.SigningSecret))
		sign := base64.StdEncoding.EncodeToString(mac.Sum(nil))
		q := reqURL.Query()
		q.Set("timestamp", ts)
		q.Set("sign", sign)
		reqURL.RawQuery = q.Encode()
	}
	data, merr := json.Marshal(renderDingTalkPayload(rc))
	if merr != nil {
		return DeliveryResult{FailureCode: "EncodeFailed", Retryable: false}
	}
	req, rerr := http.NewRequestWithContext(ctx, http.MethodPost, reqURL.String(), bytes.NewReader(data))
	if rerr != nil {
		return DeliveryResult{FailureCode: "RequestFailed", Retryable: false}
	}
	req.Header = http.Header{"Content-Type": {"application/json"}, "Idempotency-Key": {rc.Event.ID}}
	req.GetBody = nil
	resp, derr := client.Do(req)
	if derr != nil {
		return DeliveryResult{FailureCode: "TransportError", Retryable: true}
	}
	defer resp.Body.Close()
	raw, rerr := io.ReadAll(io.LimitReader(resp.Body, MaxResponseBody+1))
	if resp.StatusCode/100 != 2 {
		return DeliveryResult{FailureCode: fmt.Sprintf("HTTP_%d", resp.StatusCode), Retryable: true}
	}
	if rerr != nil || len(raw) > MaxResponseBody {
		return DeliveryResult{FailureCode: "INVALID_BOT_RESPONSE", Retryable: true}
	}
	var body struct {
		ErrCode *int `json:"errcode"`
	}
	if err := json.Unmarshal(raw, &body); err != nil || body.ErrCode == nil {
		return DeliveryResult{FailureCode: "INVALID_BOT_RESPONSE", Retryable: true}
	}
	if *body.ErrCode != 0 {
		return DeliveryResult{FailureCode: fmt.Sprintf("DINGTALK_CODE_%d", *body.ErrCode), Retryable: true}
	}
	return DeliveryResult{}
}

// ---------- WeComSink ----------

func (s *WeComSink) Type() string { return "wecom" }

func (s *WeComSink) ValidateURL(u *url.URL, creds ResolvedCreds) error {
	if u == nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.Fragment != "" {
		return errors.New("invalid_url")
	}
	if u.EscapedPath() != u.Path || u.Path != WeComPath {
		return errors.New("invalid_wecom_path")
	}
	q, qerr := url.ParseQuery(u.RawQuery)
	key := q.Get("key")
	if qerr != nil || len(q) != 1 || key == "" || len(q["key"]) != 1 || strings.ContainsAny(key, " \t\r\n/\\") {
		return errors.New("invalid_wecom_key")
	}
	if _, ok := imHostAllowed(u.Hostname(), DefaultWeComHosts, s.Egress, creds); !ok {
		return errors.New("wecom_host_not_allowed")
	}
	return nil
}

func renderWeComPayload(rc RenderContext) map[string]any {
	title, banner, footer := formatIMTitleAndFooter(rc)
	if rc.Template == "summary" {
		return map[string]any{
			"msgtype": "text",
			"text":    map[string]any{"content": truncateUTF8Bytes(strings.Join(formatPlainSummaryLines(rc, title, banner, footer), "\n"), 2000)},
		}
	}
	var lines []string
	lines = append(lines, "### "+escLark(title, 140))
	if isDualPanelEvent(rc) {
		dp := buildDualPanelData(rc)
		lines = append(lines, "**"+escLark(banner, 200)+"**")
		lines = append(lines, dp.GTLines...)
		lines = append(lines, "> ---", "")
		lines = append(lines, dp.AILines...)
	} else {
		lines = append(lines, formatGenericMDLines(rc, banner)...)
	}
	lines = append(lines, "> "+escLark(footer, 200))
	content := truncateUTF8Bytes(strings.Join(lines, "\n"), 4000)
	return map[string]any{
		"msgtype":  "markdown",
		"markdown": map[string]any{"content": content},
	}
}

func (s *WeComSink) Deliver(ctx context.Context, creds ResolvedCreds, rc RenderContext) DeliveryResult {
	u, err := url.Parse(creds.URL)
	if err != nil || s.ValidateURL(u, creds) != nil {
		return DeliveryResult{FailureCode: "RouteUnavailable", Retryable: false}
	}
	allowPrivate, _ := imHostAllowed(u.Hostname(), DefaultWeComHosts, s.Egress, creds)
	client, cerr := buildNotificationClient(s.Egress, creds, allowPrivate, u.Hostname(), rc.TimeoutSeconds)
	if cerr != nil {
		return DeliveryResult{FailureCode: "RouteUnavailable", Retryable: false}
	}
	rc.Event.Hook, rc.Event.Routes = "", nil
	if rc.Now.IsZero() && s.Now != nil {
		rc.Now = s.Now()
	}
	data, merr := json.Marshal(renderWeComPayload(rc))
	if merr != nil {
		return DeliveryResult{FailureCode: "EncodeFailed", Retryable: false}
	}
	req, rerr := http.NewRequestWithContext(ctx, http.MethodPost, creds.URL, bytes.NewReader(data))
	if rerr != nil {
		return DeliveryResult{FailureCode: "RequestFailed", Retryable: false}
	}
	req.Header = http.Header{"Content-Type": {"application/json"}, "Idempotency-Key": {rc.Event.ID}}
	req.GetBody = nil
	resp, derr := client.Do(req)
	if derr != nil {
		return DeliveryResult{FailureCode: "TransportError", Retryable: true}
	}
	defer resp.Body.Close()
	raw, rerr := io.ReadAll(io.LimitReader(resp.Body, MaxResponseBody+1))
	if resp.StatusCode/100 != 2 {
		return DeliveryResult{FailureCode: fmt.Sprintf("HTTP_%d", resp.StatusCode), Retryable: true}
	}
	if rerr != nil || len(raw) > MaxResponseBody {
		return DeliveryResult{FailureCode: "INVALID_BOT_RESPONSE", Retryable: true}
	}
	var body struct {
		ErrCode *int `json:"errcode"`
	}
	if err := json.Unmarshal(raw, &body); err != nil || body.ErrCode == nil {
		return DeliveryResult{FailureCode: "INVALID_BOT_RESPONSE", Retryable: true}
	}
	if *body.ErrCode != 0 {
		return DeliveryResult{FailureCode: fmt.Sprintf("WECOM_CODE_%d", *body.ErrCode), Retryable: true}
	}
	return DeliveryResult{}
}
