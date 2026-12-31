package notification

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/store"
	core "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
)

type stubIPResolver struct {
	ips map[string][]net.IPAddr
}

func (r stubIPResolver) LookupIPAddr(_ context.Context, host string) ([]net.IPAddr, error) {
	if res, ok := r.ips[host]; ok {
		return res, nil
	}
	return nil, errors.New("nxdomain")
}

func tlsServerCAPEM(srv *httptest.Server) string {
	return string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw}))
}

func policyRow(t *testing.T, name, ver string, spec v.NotificationPolicy) store.Record {
	t.Helper()
	b, err := json.Marshal(spec)
	if err != nil {
		t.Fatal(err)
	}
	return store.Record{Name: name, UID: "uid-" + name, Version: ver, Spec: b}
}

func TestNotificationPolicyValidationAndPrecedence(t *testing.T) {
	// 1. Admission validation guards (defense-in-depth matching CRD CEL rules).
	validDest := v.NotificationDestination{Name: "bot", Type: "feishu", SecretRef: "feishu-bot"}
	invalidPolicies := []struct {
		name string
		spec v.NotificationPolicy
	}{
		{"wildcard-ns", v.NotificationPolicy{Targets: v.NotificationTargets{Namespaces: []string{"*"}, Apps: []string{"*"}}, Destinations: []v.NotificationDestination{validDest}}},
		{"empty-ns", v.NotificationPolicy{Targets: v.NotificationTargets{Apps: []string{"*"}}, Destinations: []v.NotificationDestination{validDest}}},
		{"empty-apps-and-labels", v.NotificationPolicy{Targets: v.NotificationTargets{Namespaces: []string{"production"}}, Destinations: []v.NotificationDestination{validDest}}},
		{"mixed-wildcard-apps", v.NotificationPolicy{Targets: v.NotificationTargets{Namespaces: []string{"production"}, Apps: []string{"*", "orders"}}, Destinations: []v.NotificationDestination{validDest}}},
		{"dup-dest-name", v.NotificationPolicy{Targets: v.NotificationTargets{Namespaces: []string{"production"}, Apps: []string{"*"}}, Destinations: []v.NotificationDestination{validDest, validDest}}},
		{"too-many-dests", v.NotificationPolicy{Targets: v.NotificationTargets{Namespaces: []string{"production"}, Apps: []string{"*"}}, Destinations: func() []v.NotificationDestination {
			out := make([]v.NotificationDestination, 9)
			for i := range out {
				out[i] = v.NotificationDestination{Name: fmt.Sprintf("d-%d", i), Type: "webhook", SecretRef: fmt.Sprintf("s-%d", i)}
			}
			return out
		}()}},
		{"bad-provider", v.NotificationPolicy{Targets: v.NotificationTargets{Namespaces: []string{"production"}, Apps: []string{"*"}}, Destinations: []v.NotificationDestination{{Name: "d", Type: "unsupported-im", SecretRef: "s"}}}},
		{"bad-secret-traversal", v.NotificationPolicy{Targets: v.NotificationTargets{Namespaces: []string{"production"}, Apps: []string{"*"}}, Destinations: []v.NotificationDestination{{Name: "d", Type: "webhook", SecretRef: "../etc"}}}},
		{"feishu-envelope-incompatible", v.NotificationPolicy{Targets: v.NotificationTargets{Namespaces: []string{"production"}, Apps: []string{"*"}}, Destinations: []v.NotificationDestination{{Name: "d", Type: "feishu", SecretRef: "s", Template: "envelope"}}}},
		{"webhook-card-incompatible", v.NotificationPolicy{Targets: v.NotificationTargets{Namespaces: []string{"production"}, Apps: []string{"*"}}, Destinations: []v.NotificationDestination{{Name: "d", Type: "webhook", SecretRef: "s", Template: "release-card"}}}},
		{"control-char-title", v.NotificationPolicy{Targets: v.NotificationTargets{Namespaces: []string{"production"}, Apps: []string{"*"}}, Destinations: []v.NotificationDestination{{Name: "d", Type: "feishu", SecretRef: "s", TitlePrefix: "bad\nline"}}}},
		{"bad-timeout", v.NotificationPolicy{Targets: v.NotificationTargets{Namespaces: []string{"production"}, Apps: []string{"*"}}, Destinations: []v.NotificationDestination{{Name: "d", Type: "webhook", SecretRef: "s", TimeoutSeconds: 99}}}},
		{"bad-event-type", v.NotificationPolicy{Targets: v.NotificationTargets{Namespaces: []string{"production"}, Apps: []string{"*"}}, EventTypes: []string{"not.a.real.event"}, Destinations: []v.NotificationDestination{validDest}}},
	}
	for _, tc := range invalidPolicies {
		if err := ValidatePolicy(tc.spec); err == nil {
			t.Errorf("%s: expected validation error, got nil", tc.name)
		}
	}

	// 2. Precedence exact > label > wildcard, same-(type, secretRef) dedup, disabled opt-out,
	//    distinct destination union, excludeApps, kinds, and 8-destination cap.
	rows := []store.Record{
		policyRow(t, "p-wild", "1", v.NotificationPolicy{
			Targets: v.NotificationTargets{Namespaces: []string{"production", "edge"}, Apps: []string{"*"}, ExcludeApps: []string{"noisy"}},
			Destinations: []v.NotificationDestination{
				{Name: "shared-bot", Type: "feishu", SecretRef: "sec-shared", TitlePrefix: "[WILD]"},
				{Name: "audit", Type: "webhook", SecretRef: "sec-audit"},
				{Name: "optout-bot", Type: "feishu", SecretRef: "sec-optout"},
			},
		}),
		policyRow(t, "p-label", "1", v.NotificationPolicy{
			Targets: v.NotificationTargets{Namespaces: []string{"production"}, MatchLabels: map[string]string{"tier": "critical"}},
			Destinations: []v.NotificationDestination{
				{Name: "shared-bot", Type: "feishu", SecretRef: "sec-shared", TitlePrefix: "[LABEL]"},
				{Name: "pager", Type: "webhook", SecretRef: "sec-pager"},
			},
		}),
		policyRow(t, "p-exact", "1", v.NotificationPolicy{
			Targets: v.NotificationTargets{Namespaces: []string{"production"}, Apps: []string{"checkout"}},
			Destinations: []v.NotificationDestination{
				{Name: "shared-bot", Type: "feishu", SecretRef: "sec-shared", TitlePrefix: "[EXACT]", EventTypes: []string{"release.completed"}},
				{Name: "optout-bot", Type: "feishu", SecretRef: "sec-optout", Disabled: true},
			},
		}),
		policyRow(t, "p-managed-only", "1", v.NotificationPolicy{
			Targets: v.NotificationTargets{Namespaces: []string{"edge"}, Apps: []string{"*"}, Kinds: []string{"managed"}},
			Destinations: []v.NotificationDestination{
				{Name: "only-managed", Type: "webhook", SecretRef: "sec-managed"},
			},
		}),
	}
	router := CompilePolicies(rows)
	if router.PolicyCount() != 4 {
		t.Fatalf("PolicyCount=%d, want 4", router.PolicyCount())
	}

	// Managed checkout with tier=critical: exact overrides label & wildcard for sec-shared;
	// exact disabled silences sec-optout; audit (wildcard) + pager (label) union cleanly!
	res := router.Resolve(v.Target{Namespace: "production", App: "checkout"}, map[string]string{"tier": "critical"}, true)
	gotKeys := make([]string, len(res.Matches))
	for i, m := range res.Matches {
		gotKeys[i] = m.Key
	}
	wantKeys := []string{"p-exact/shared-bot", "p-label/pager", "p-wild/audit"}
	if !slices.Equal(gotKeys, wantKeys) {
		t.Fatalf("checkout matches=%v, want %v (excluded=%+v)", gotKeys, wantKeys, res.Excluded)
	}
	if res.Matches[0].MatchTier != "exact" || res.Matches[0].Spec.TitlePrefix != "[EXACT]" || !res.Matches[0].MatchesEvent("release.completed") || res.Matches[0].MatchesEvent("application.drift") {
		t.Fatalf("exact override lost config: %+v", res.Matches[0])
	}
	// Disabled opt-out MUST prevent fallback to p-wild/optout-bot!
	if slices.Contains(gotKeys, "p-wild/optout-bot") || slices.Contains(gotKeys, "p-exact/optout-bot") {
		t.Fatalf("disabled opt-out fell through: %v", gotKeys)
	}

	// Excluded app matches nothing in p-wild.
	resNoisy := router.Resolve(v.Target{Namespace: "production", App: "noisy"}, nil, false)
	if len(resNoisy.Matches) != 0 {
		t.Fatalf("excluded app matched: %+v", resNoisy.Matches)
	}

	// Standalone target in edge: matches p-wild (not p-managed-only), and p-label reports explicit standalone label_mismatch.
	resEdge := router.Resolve(v.Target{Namespace: "edge", App: "edge-proxy"}, nil, false)
	if len(resEdge.Matches) != 3 {
		t.Fatalf("edge standalone matches=%+v, want 3 from p-wild", resEdge.Matches)
	}
	resProdStandalone := router.Resolve(v.Target{Namespace: "production", App: "adhoc"}, nil, false)
	foundStandaloneReason := false
	for _, ex := range resProdStandalone.Excluded {
		if ex.Policy == "p-label" && strings.Contains(ex.Reason, "standalone target has no DeliveryApplication labels") {
			foundStandaloneReason = true
		}
	}
	if !foundStandaloneReason {
		t.Fatalf("expected explicit standalone label_mismatch reason, got %+v", resProdStandalone.Excluded)
	}

	// Out-of-scope namespace staging matches ZERO policies.
	resStaging := router.Resolve(v.Target{Namespace: "staging", App: "checkout"}, map[string]string{"tier": "critical"}, true)
	if len(resStaging.Matches) != 0 {
		t.Fatalf("staging matched out-of-scope policies: %+v", resStaging.Matches)
	}

	// Hard cap at 8 destinations + AMBIGUOUS_DESTINATION_OVERRIDE warning on equal-tier clash.
	var capRows []store.Record
	for i := range 2 {
		dests := make([]v.NotificationDestination, 5)
		for j := range 5 {
			dests[j] = v.NotificationDestination{Name: fmt.Sprintf("d%d", j), Type: "webhook", SecretRef: fmt.Sprintf("s-%d-%d", i, j)}
		}
		capRows = append(capRows, policyRow(t, fmt.Sprintf("cap-%d", i), "1", v.NotificationPolicy{
			Targets:      v.NotificationTargets{Namespaces: []string{"prod"}, Apps: []string{"*"}},
			Destinations: dests,
		}))
	}
	capRows = append(capRows, policyRow(t, "cap-clash", "1", v.NotificationPolicy{
		Targets:      v.NotificationTargets{Namespaces: []string{"prod"}, Apps: []string{"*"}},
		Destinations: []v.NotificationDestination{{Name: "clash", Type: "webhook", SecretRef: "s-0-0"}},
	}))
	capRes := CompilePolicies(capRows).Resolve(v.Target{Namespace: "prod", App: "api"}, nil, true)
	if len(capRes.Matches) != MaxDestinationsPerTarget {
		t.Fatalf("cap matches=%d, want %d", len(capRes.Matches), MaxDestinationsPerTarget)
	}
	hasLimitWarn, hasClashWarn := false, false
	for _, w := range capRes.Warnings {
		hasLimitWarn = hasLimitWarn || w.Code == "DESTINATION_LIMIT_EXCEEDED"
		hasClashWarn = hasClashWarn || w.Code == "AMBIGUOUS_DESTINATION_OVERRIDE"
	}
	if !hasLimitWarn || !hasClashWarn {
		t.Fatalf("missing expected warnings: %+v", capRes.Warnings)
	}
}

func TestSecretResolverIsolationAndConfinement(t *testing.T) {
	ctx := t.Context()
	// 1. Control-plane K8s Secret Get-only resolver with mandatory dual guard (type + label).
	cs := fake.NewClientset(
		&core.Secret{
			ObjectMeta: metav1.ObjectMeta{
				Name: "valid-feishu", Namespace: "agentcd", ResourceVersion: "1",
				Labels: map[string]string{SecretRoleLabel: SecretRoleValue},
			},
			Type: core.SecretType(SecretType),
			Data: map[string][]byte{
				"url":           []byte("https://open.feishu.cn/open-apis/bot/v2/hook/secret-token-1"),
				"signingSecret": []byte("sign-secret-1"),
			},
		},
		&core.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: "agentcd-tls", Namespace: "agentcd"},
			Type:       core.SecretTypeTLS,
			Data:       map[string][]byte{"url": []byte("https://open.feishu.cn/open-apis/bot/v2/hook/should-not-read")},
		},
		&core.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: "wrong-type", Namespace: "agentcd", Labels: map[string]string{SecretRoleLabel: SecretRoleValue}},
			Type:       core.SecretTypeOpaque,
			Data:       map[string][]byte{"url": []byte("https://open.feishu.cn/open-apis/bot/v2/hook/x")},
		},
		&core.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: "missing-label", Namespace: "agentcd"},
			Type:       core.SecretType(SecretType),
			Data:       map[string][]byte{"url": []byte("https://open.feishu.cn/open-apis/bot/v2/hook/x")},
		},
		&core.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: "http-only", Namespace: "agentcd", Labels: map[string]string{SecretRoleLabel: SecretRoleValue}},
			Type:       core.SecretType(SecretType),
			Data:       map[string][]byte{"url": []byte("http://open.feishu.cn/open-apis/bot/v2/hook/x")},
		},
	)
	now := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)
	res := NewKubeSecretResolver(cs.CoreV1().Secrets("agentcd")).(*kubeSecretResolver)
	res.now = func() time.Time { return now }

	// All disallowed/missing/invalid secrets return identical redacted ErrSecretUnavailable (no oracle).
	for _, ref := range []string{"nonexistent", "agentcd-tls", "wrong-type", "missing-label", "http-only", "../escape"} {
		if _, err := res.Resolve(ctx, ref, false); !errors.Is(err, ErrSecretUnavailable) {
			t.Errorf("ref %q: got %v, want ErrSecretUnavailable", ref, err)
		}
	}

	// Valid secret succeeds, caches for 30s, and rotates immediately on forceRefresh=true!
	creds, err := res.Resolve(ctx, "valid-feishu", false)
	if err != nil || creds.SigningSecret != "sign-secret-1" || creds.SecretVersion != "1" {
		t.Fatalf("valid resolve failed: %+v err=%v", creds, err)
	}
	actionsBefore := len(cs.Actions())
	if _, err := res.Resolve(ctx, "valid-feishu", false); err != nil {
		t.Fatal(err)
	}
	if len(cs.Actions()) != actionsBefore {
		t.Fatalf("expected cache hit within 30s TTL, got %d new K8s calls", len(cs.Actions())-actionsBefore)
	}
	// Rotate secret in K8s.
	updated, _ := cs.CoreV1().Secrets("agentcd").Get(ctx, "valid-feishu", metav1.GetOptions{})
	updated.ResourceVersion = "2"
	updated.Data["signingSecret"] = []byte("sign-secret-2")
	_, _ = cs.CoreV1().Secrets("agentcd").Update(ctx, updated, metav1.UpdateOptions{})
	creds2, err := res.Resolve(ctx, "valid-feishu", true)
	if err != nil || creds2.SigningSecret != "sign-secret-2" || creds2.SecretVersion != "2" {
		t.Fatalf("forceRefresh did not observe rotated secret: %+v err=%v", creds2, err)
	}
	// Verify ONLY get/update actions ever occurred (zero list/watch from resolver!).
	for _, act := range cs.Actions() {
		if act.GetVerb() == "list" || act.GetVerb() == "watch" {
			t.Fatalf("resolver performed forbidden verb %s on secrets", act.GetVerb())
		}
	}

	// 2. Zero-Secret-RBAC DirSecretResolver with os.OpenRoot confinement.
	parent := t.TempDir()
	secretDir := filepath.Join(parent, "secrets")
	if err := os.MkdirAll(filepath.Join(secretDir, "proj-bot"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(parent, "outside.json"), []byte(`{"url":"https://evil.example/hook"}`), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(parent, "outside.json"), filepath.Join(secretDir, "sym-escape.json")); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(secretDir, "json-hook.json"), []byte(`{"url":"https://hooks.example.com/v1","token":"tok-1"}`), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(secretDir, "proj-bot", "url"), []byte("https://open.feishu.cn/open-apis/bot/v2/hook/dir-tok\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(secretDir, "proj-bot", "signingSecret"), []byte("dir-sign\n"), 0600); err != nil {
		t.Fatal(err)
	}
	dRes, err := NewDirSecretResolver(secretDir)
	if err != nil {
		t.Fatal(err)
	}
	defer dRes.(*dirSecretResolver).Close()
	if c, err := dRes.Resolve(ctx, "json-hook", false); err != nil || c.Token != "tok-1" {
		t.Fatalf("json-hook dir resolve: %+v err=%v", c, err)
	}
	if c, err := dRes.Resolve(ctx, "proj-bot", false); err != nil || c.SigningSecret != "dir-sign" {
		t.Fatalf("proj-bot dir resolve: %+v err=%v", c, err)
	}
	for _, bad := range []string{"../outside", "sym-escape", "missing", "/etc/passwd"} {
		if _, err := dRes.Resolve(ctx, bad, false); !errors.Is(err, ErrSecretUnavailable) {
			t.Errorf("dir traversal/escape %q returned %v, want ErrSecretUnavailable", bad, err)
		}
	}
}

func TestPropertySSRFDNSRebindingAndRedirectBlocking(t *testing.T) {
	k8sIP := netip.MustParseAddr("10.96.0.1")
	podIP := netip.MustParseAddr("10.244.1.9")
	egress := EgressPolicy{BlockedIPs: []netip.Addr{k8sIP, podIP}}

	alwaysBlocked := []string{
		"169.254.169.254", "169.254.170.2", "fe80::1", "fd00:ec2::254",
		"127.0.0.1", "127.0.0.2", "::1",
		"0.0.0.0", "0.1.2.3", "::",
		"224.0.0.1", "ff02::1",
		"10.96.0.1", "10.244.1.9",
		"::ffff:169.254.169.254", "::ffff:127.0.0.1",
	}
	for _, s := range alwaysBlocked {
		ip := netip.MustParseAddr(s)
		for _, allowPrivate := range []bool{false, true} {
			if err := egress.checkIP(ip, allowPrivate); err == nil {
				t.Errorf("SSRF VIOLATION: IP %s allowed with allowPrivate=%v", s, allowPrivate)
			}
		}
	}

	privateIPs := []string{"10.0.0.5", "172.16.0.1", "192.168.1.50", "100.64.0.1", "fc00::1"}
	for _, s := range privateIPs {
		ip := netip.MustParseAddr(s)
		if err := egress.checkIP(ip, false); err == nil {
			t.Errorf("SSRF VIOLATION: private IP %s allowed when allowPrivate=false", s)
		}
		if err := egress.checkIP(ip, true); err != nil {
			t.Errorf("expected private IP %s allowed with pinned CA allowPrivate=true, got %v", s, err)
		}
	}

	// DNS rebinding against open.feishu.cn (both pure metadata and mixed public+metadata A records)
	// MUST fail BEFORE any TCP connection is attempted.
	rebindCases := [][]net.IPAddr{
		{{IP: net.ParseIP("169.254.169.254")}},
		{{IP: net.ParseIP("10.0.0.5")}},
		{{IP: net.ParseIP("93.184.216.34")}, {IP: net.ParseIP("169.254.169.254")}},
		{{IP: net.ParseIP("10.96.0.1")}},
	}
	for i, addrs := range rebindCases {
		sink := &FeishuSink{Egress: EgressPolicy{
			BlockedIPs: []netip.Addr{k8sIP, podIP},
			Resolver:   stubIPResolver{ips: map[string][]net.IPAddr{"open.feishu.cn": addrs}},
		}}
		res := sink.Deliver(t.Context(), ResolvedCreds{
			URL:           "https://open.feishu.cn/open-apis/bot/v2/hook/tok",
			SigningSecret: "sec",
		}, RenderContext{
			Cluster: "prod", Target: v.Target{Namespace: "production", App: "api"},
			Event: v.DeliveryEvent{ID: "1.abc", Type: "release.completed"}, Policy: "p", Destination: "d", Template: "release-card",
		})
		if res.FailureCode != "TransportError" {
			t.Fatalf("rebind case %d: expected TransportError, got %+v", i, res)
		}
	}

	// Private on-prem Feishu host without AllowedHosts or without CAPEM is rejected as RouteUnavailable.
	feishuDefault := &FeishuSink{Egress: egress}
	for _, tc := range []struct {
		url, ca string
	}{
		{"https://evil.example.com/open-apis/bot/v2/hook/tok", ""},
		{"https://open.feishu.cn/wrong/path/tok", ""},
		{"https://feishu.corp.internal/open-apis/bot/v2/hook/tok", ""},
	} {
		u, _ := url.Parse(tc.url)
		if err := feishuDefault.ValidateURL(u, ResolvedCreds{URL: tc.url, CAPEM: tc.ca}); err == nil {
			t.Errorf("FeishuSink accepted disallowed URL %q", tc.url)
		}
	}

	// Redirect blocking: receiver returning 302 MUST NOT be followed!
	var redirectTargetHits atomic.Int32
	targetSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		redirectTargetHits.Add(1)
		w.WriteHeader(200)
	}))
	defer targetSrv.Close()
	redirSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, targetSrv.URL, http.StatusFound)
	}))
	defer redirSrv.Close()

	ws := &WebhookSink{Egress: EgressPolicy{AllowLoopback: true}}
	res := ws.Deliver(t.Context(), ResolvedCreds{
		URL:   redirSrv.URL + "/hook",
		CAPEM: tlsServerCAPEM(redirSrv),
	}, RenderContext{
		Cluster: "prod", Target: v.Target{Namespace: "production", App: "api"},
		Event: v.DeliveryEvent{ID: "1.abc", Type: "release.completed"}, Policy: "p", Destination: "audit", Template: "envelope",
	})
	if res.FailureCode != "HTTP_302" || redirectTargetHits.Load() != 0 {
		t.Fatalf("redirect was not blocked: res=%+v targetHits=%d", res, redirectTargetHits.Load())
	}
}

func TestFeishuSigningHTTP200BotCodesAndHealthClarity(t *testing.T) {
	fixedNow := time.Date(2026, 12, 28, 15, 0, 0, 0, time.UTC)
	var responseBody string
	var statusCode int
	var lastPayload map[string]any
	var lastIdemKey string

	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		lastIdemKey = r.Header.Get("Idempotency-Key")
		raw, _ := io.ReadAll(r.Body)
		lastPayload = nil
		_ = json.Unmarshal(raw, &lastPayload)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(statusCode)
		_, _ = io.WriteString(w, responseBody)
	}))
	defer srv.Close()

	host := strings.TrimPrefix(srv.URL, "https://")
	host, _, _ = net.SplitHostPort(host)
	sink := &FeishuSink{
		Egress: EgressPolicy{AllowLoopback: true, AllowedHosts: []string{host}},
		Now:    func() time.Time { return fixedNow },
	}
	creds := ResolvedCreds{
		URL:           srv.URL + FeishuPathPrefix + "bot-secret-token",
		SigningSecret: "my-feishu-hmac-secret",
		CAPEM:         tlsServerCAPEM(srv),
	}

	// 1. Standalone image update: MUST render blue (wathet) card + explicit unverified banner + valid HMAC signature!
	statusCode, responseBody = 200, `{"code":0,"msg":"success"}`
	verifiedFalse := false
	rcStandalone := RenderContext{
		Cluster: "prod-cn", Target: v.Target{Namespace: "edge", App: "gateway-proxy"},
		Event: v.DeliveryEvent{
			ID: "7.abcdef0123456789", Sequence: 7, Type: "operation.completed", At: fixedNow,
			RunID: "run-img-1", Status: v.Completed, Hook: "should-be-stripped", Routes: []string{"prod/release-bot"},
			Summary: &v.EventSummary{
				Kind: "standalone_operation", Action: "image", Resource: "Deployment/gateway-proxy",
				Image: "ghcr.io/acme/proxy:v2*_[test]", ResourceVerification: "NotVerified",
				BusinessVerdict: "NotEvaluated", Verified: &verifiedFalse,
			},
		},
		Policy: "production", Destination: "release-bot", Template: "release-card", TitlePrefix: "[PROD]",
	}
	if res := sink.Deliver(t.Context(), creds, rcStandalone); res.FailureCode != "" {
		t.Fatalf("expected Feishu code=0 success, got %+v", res)
	}
	if lastIdemKey != rcStandalone.Event.ID {
		t.Fatalf("Idempotency-Key=%q, want %q", lastIdemKey, rcStandalone.Event.ID)
	}
	// Verify Feishu v2 HMAC-SHA256 signature: key = timestamp + "\n" + signingSecret, message = "".
	ts := fmt.Sprintf("%d", fixedNow.Unix())
	wantMAC := hmac.New(sha256.New, []byte(ts+"\n"+creds.SigningSecret))
	wantSign := base64.StdEncoding.EncodeToString(wantMAC.Sum(nil))
	if lastPayload["timestamp"] != ts || lastPayload["sign"] != wantSign {
		t.Fatalf("Feishu HMAC signature mismatch: got ts=%v sign=%v, want ts=%s sign=%s", lastPayload["timestamp"], lastPayload["sign"], ts, wantSign)
	}
	card := lastPayload["card"].(map[string]any)
	header := card["header"].(map[string]any)
	if header["template"] != "wathet" {
		t.Fatalf("standalone image update card color=%v, want wathet (never green!)", header["template"])
	}
	rawCard, _ := json.Marshal(card)
	cardStr := string(rawCard)
	if !strings.Contains(cardStr, "Unverified Standalone Image Update (application health NOT verified)") {
		t.Fatalf("missing explicit unverified standalone banner: %s", cardStr)
	}
	if !strings.Contains(cardStr, "Event ID: 7.abcdef0123456789 | Policy: production/release-bot") {
		t.Fatalf("missing event ID footer: %s", cardStr)
	}
	if strings.Contains(cardStr, "bot-secret-token") || strings.Contains(cardStr, "my-feishu-hmac-secret") {
		t.Fatalf("credential leaked into card payload: %s", cardStr)
	}

	// 2. Managed release Promoted: MUST render green card + Resource Verification: Passed!
	verifiedTrue := true
	rcManaged := rcStandalone
	rcManaged.Event = v.DeliveryEvent{
		ID: "8.1234567890abcdef", Sequence: 8, Type: "release.completed", At: fixedNow,
		RunID: "run-rel-1", Version: "v2.0.0", Status: "Promoted", Code: v.Completed,
		Summary: &v.EventSummary{
			Kind: "managed_release", Action: "canary", Resource: "Deployment/orders-green",
			ResourceVerification: "Passed", BusinessVerdict: "Passed", Verified: &verifiedTrue,
		},
	}
	if res := sink.Deliver(t.Context(), creds, rcManaged); res.FailureCode != "" {
		t.Fatalf("managed card failed: %+v", res)
	}
	mCard := lastPayload["card"].(map[string]any)
	if mCard["header"].(map[string]any)["template"] != "green" {
		t.Fatalf("promoted release color=%v, want green", mCard["header"])
	}
	mRaw, _ := json.Marshal(mCard)
	if !strings.Contains(string(mRaw), "Managed Release Promoted — Resource Verification: Passed | Business Verdict: Passed") {
		t.Fatalf("missing managed verification banner: %s", mRaw)
	}

	// 3. HTTP 200 nonzero bot code & malformed JSON MUST count as failure with redacted code!
	botCases := []struct {
		status int
		body   string
		want   string
	}{
		{200, `{"StatusCode":0,"StatusMessage":"success"}`, ""},
		{200, `{"code":19021,"msg":"sign match fail raw-untrusted-error"}`, "FEISHU_CODE_19021"},
		{200, `{"StatusCode":11232,"StatusMessage":"rate limit exceeded"}`, "FEISHU_CODE_11232"},
		{200, `{"code":0,"StatusCode":19024,"msg":"keyword not found"}`, "FEISHU_CODE_19024"},
		{200, `{}`, "INVALID_BOT_RESPONSE"},
		{200, `<html>proxy error</html>`, "INVALID_BOT_RESPONSE"},
		{503, `service unavailable`, "HTTP_503"},
	}
	for _, tc := range botCases {
		statusCode, responseBody = tc.status, tc.body
		res := sink.Deliver(t.Context(), creds, rcManaged)
		if res.FailureCode != tc.want {
			t.Errorf("status=%d body=%q: got FailureCode=%q, want %q", tc.status, tc.body, res.FailureCode, tc.want)
		}
		if strings.Contains(res.FailureCode, "raw-untrusted-error") || strings.Contains(res.FailureCode, "rate limit") {
			t.Fatalf("raw bot error body leaked into FailureCode: %q", res.FailureCode)
		}
	}

	// 4. WebhookSink HMAC-SHA256 header + Hook/Routes stripping!
	var gotWebhookSig, gotWebhookTS, gotAuth string
	var gotWebhookBody []byte
	whSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotWebhookSig = r.Header.Get("X-Agentcd-Signature-256")
		gotWebhookTS = r.Header.Get("X-Agentcd-Timestamp")
		gotAuth = r.Header.Get("Authorization")
		gotWebhookBody, _ = io.ReadAll(r.Body)
		w.WriteHeader(204)
	}))
	defer whSrv.Close()
	whSink := &WebhookSink{Egress: EgressPolicy{AllowLoopback: true}, Now: func() time.Time { return fixedNow }}
	whCreds := ResolvedCreds{
		URL: whSrv.URL + "/audit", Token: "bearer-123", SigningSecret: "wh-hmac-key", CAPEM: tlsServerCAPEM(whSrv),
	}
	rcWH := rcStandalone
	rcWH.Destination, rcWH.Template = "audit-receiver", "envelope"
	if res := whSink.Deliver(t.Context(), whCreds, rcWH); res.FailureCode != "" {
		t.Fatalf("webhook deliver failed: %+v", res)
	}
	if gotAuth != "Bearer bearer-123" || gotWebhookTS != ts {
		t.Fatalf("webhook headers mismatch: auth=%q ts=%q", gotAuth, gotWebhookTS)
	}
	mac := hmac.New(sha256.New, []byte(whCreds.SigningSecret))
	mac.Write([]byte(ts + "." + string(gotWebhookBody)))
	if want := "sha256=" + hex.EncodeToString(mac.Sum(nil)); gotWebhookSig != want {
		t.Fatalf("webhook HMAC mismatch: got %q want %q", gotWebhookSig, want)
	}
	if strings.Contains(string(gotWebhookBody), "should-be-stripped") || strings.Contains(string(gotWebhookBody), `"routes"`) {
		t.Fatalf("internal Hook or Routes leaked into webhook envelope: %s", gotWebhookBody)
	}
}
