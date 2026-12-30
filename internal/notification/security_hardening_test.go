package notification

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	v "agentcd/api/v1alpha1"
	core "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
)

func TestWebhookAllowedHostsNotBypassedByCAPEM(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()
	ca := tlsServerCAPEM(srv)

	ws := &WebhookSink{Egress: EgressPolicy{
		AllowLoopback: true,
		AllowedHosts:  []string{"hooks.approved.example"},
	}}
	disallowedURL, _ := url.Parse(srv.URL + "/hook")
	if err := ws.ValidateURL(disallowedURL, ResolvedCreds{URL: srv.URL + "/hook", CAPEM: ca}); err == nil {
		t.Fatal("WebhookSink allowed host outside AllowedHosts when CAPEM was provided")
	}
	res := ws.Deliver(t.Context(), ResolvedCreds{URL: srv.URL + "/hook", CAPEM: ca}, RenderContext{
		Cluster: "prod", Target: v.Target{Namespace: "shop", App: "orders"},
		Event: v.DeliveryEvent{ID: "1.abc", Type: "release.completed"}, Policy: "p", Destination: "d",
	})
	if res.FailureCode != "RouteUnavailable" || res.Retryable {
		t.Fatalf("expected non-retryable RouteUnavailable for disallowed host, got %+v", res)
	}

	host, _, _ := net.SplitHostPort(strings.TrimPrefix(srv.URL, "https://"))
	wsAllowed := &WebhookSink{Egress: EgressPolicy{
		AllowLoopback: true,
		AllowedHosts:  []string{host},
	}}
	if res := wsAllowed.Deliver(t.Context(), ResolvedCreds{URL: srv.URL + "/hook", CAPEM: ca}, RenderContext{
		Cluster: "prod", Target: v.Target{Namespace: "shop", App: "orders"},
		Event: v.DeliveryEvent{ID: "1.abc", Type: "release.completed"}, Policy: "p", Destination: "d",
	}); res.FailureCode != "" {
		t.Fatalf("expected listed host with CAPEM to succeed, got %+v", res)
	}
}

func TestFeishuValidateURLPathTraversalQueryAndSigning(t *testing.T) {
	sink := &FeishuSink{}
	signed := ResolvedCreds{SigningSecret: "hmac-secret"}

	badURLs := []string{
		"https://open.feishu.cn/open-apis/bot/v2/hook/",
		"https://open.feishu.cn/open-apis/bot/v2/hook/.",
		"https://open.feishu.cn/open-apis/bot/v2/hook/..",
		"https://open.feishu.cn/open-apis/bot/v2/hook/../auth/v3/token",
		"https://open.feishu.cn/open-apis/bot/v2/hook/tok/extra",
		"https://open.feishu.cn/open-apis/bot/v2/hook/%2e%2e/other",
		"https://open.feishu.cn/open-apis/bot/v2/hook/tok%2fextra",
		"https://open.feishu.cn/open-apis/bot/v2/hook/tok%20space",
		"https://open.feishu.cn/open-apis/bot/v2/hook/tok?foo=bar",
		"https://open.feishu.cn/open-apis/bot/v2/hook/tok?",
		`https://open.feishu.cn/open-apis/bot/v2/hook/tok\evil`,
	}
	for _, raw := range badURLs {
		u, err := url.Parse(raw)
		if err != nil {
			continue
		}
		if err := sink.ValidateURL(u, signed); err == nil {
			t.Errorf("FeishuSink accepted unsafe URL %q", raw)
		}
	}

	validURL, _ := url.Parse("https://open.feishu.cn/open-apis/bot/v2/hook/valid-token_123")
	if err := sink.ValidateURL(validURL, ResolvedCreds{}); err == nil {
		t.Fatal("FeishuSink accepted unsigned credentials without AllowUnsigned=true")
	}
	if err := sink.ValidateURL(validURL, ResolvedCreds{AllowUnsigned: true}); err != nil {
		t.Fatalf("FeishuSink rejected explicit AllowUnsigned=true: %v", err)
	}
	if err := sink.ValidateURL(validURL, signed); err != nil {
		t.Fatalf("FeishuSink rejected valid signed URL: %v", err)
	}
}

func TestEgressPolicyBlocksAlibabaIMDSNAT64TunnelAndSpecialRanges(t *testing.T) {
	egress := EgressPolicy{}
	alwaysBlocked := []string{
		"100.100.100.200",           // Alibaba Cloud IMDS
		"255.255.255.255",           // IPv4 broadcast
		"240.0.0.1",                 // Class E reserved
		"64:ff9b::169.254.169.254",  // NAT64 well-known wrapping IMDS
		"64:ff9b::127.0.0.1",        // NAT64 well-known wrapping loopback
		"64:ff9b:1::10.0.0.1",       // NAT64 local-use
		"2002:a9fe:a9fe::1",         // 6to4 wrapping IMDS
		"2001::1",                   // Teredo
		"100::1",                    // Discard-only
		"fe80::1%eth0",              // Zoned link-local IPv6
		"2001:4860:4860::8888%eth0", // Zoned public IPv6
	}
	for _, s := range alwaysBlocked {
		ip := netip.MustParseAddr(s)
		if err := egress.checkIP(ip, false); err == nil {
			t.Errorf("SSRF VIOLATION: %s allowed with allowPrivate=false", s)
		}
		if err := egress.checkIP(ip, true); err == nil {
			t.Errorf("SSRF VIOLATION: %s allowed with allowPrivate=true", s)
		}
	}

	specialPublicBlocked := []string{
		"192.0.0.1",
		"192.0.2.1",
		"198.18.0.1",
		"198.51.100.1",
		"203.0.113.1",
		"2001:db8::1",
	}
	for _, s := range specialPublicBlocked {
		ip := netip.MustParseAddr(s)
		if err := egress.checkIP(ip, false); err == nil {
			t.Errorf("SSRF VIOLATION: special-purpose %s allowed with allowPrivate=false", s)
		}
	}

	// Verify dialContext rejects zoned IPv6 returned by IPResolver.
	zonedPolicy := EgressPolicy{
		Resolver: stubIPResolver{ips: map[string][]net.IPAddr{
			"zoned.example": {{IP: net.ParseIP("2001:4860:4860::8888"), Zone: "eth0"}},
		}},
	}
	if _, err := zonedPolicy.dialContext(true)(t.Context(), "tcp", "zoned.example:443"); err == nil {
		t.Fatal("dialContext allowed zoned IPv6 address from resolver")
	}
}

func TestBuildNotificationClientUseSystemRootsWithCAPEM(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()
	host, _, _ := net.SplitHostPort(strings.TrimPrefix(srv.URL, "https://"))
	creds := ResolvedCreds{
		URL:            srv.URL + "/hook",
		CAPEM:          tlsServerCAPEM(srv),
		UseSystemRoots: true,
	}
	cli, err := buildNotificationClient(EgressPolicy{AllowLoopback: true}, creds, true, host, 5)
	if err != nil {
		t.Fatalf("buildNotificationClient(UseSystemRoots=true, CAPEM!=empty): %v", err)
	}
	resp, err := cli.Get(srv.URL + "/hook")
	if err != nil {
		t.Fatalf("request with UseSystemRoots+CAPEM failed: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("status=%d want 204", resp.StatusCode)
	}
}

func TestSecretResolverVersionHashReadLimitAndBoundedCache(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	sub := filepath.Join(dir, "bot-dir")
	if err := os.MkdirAll(sub, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(sub, "url"), []byte("https://open.feishu.cn/open-apis/bot/v2/hook/tok"), 0600); err != nil {
		t.Fatal(err)
	}
	resAny, err := NewDirSecretResolver(dir)
	if err != nil {
		t.Fatal(err)
	}
	dirRes := resAny.(*dirSecretResolver)
	defer dirRes.Close()

	c1, err := dirRes.Resolve(ctx, "bot-dir", true)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(sub, "allowUnsigned"), []byte("true"), 0600); err != nil {
		t.Fatal(err)
	}
	c2, err := dirRes.Resolve(ctx, "bot-dir", true)
	if err != nil {
		t.Fatal(err)
	}
	if !c2.AllowUnsigned || c2.SecretVersion == c1.SecretVersion {
		t.Fatalf("SecretVersion did not change on allowUnsigned toggle: v1=%q v2=%q", c1.SecretVersion, c2.SecretVersion)
	}
	if err := os.WriteFile(filepath.Join(sub, "useSystemRoots"), []byte("true"), 0600); err != nil {
		t.Fatal(err)
	}
	c3, err := dirRes.Resolve(ctx, "bot-dir", true)
	if err != nil {
		t.Fatal(err)
	}
	if !c3.UseSystemRoots || c3.SecretVersion == c2.SecretVersion {
		t.Fatalf("SecretVersion did not change on useSystemRoots toggle: v2=%q v3=%q", c2.SecretVersion, c3.SecretVersion)
	}

	// Verify readRootFile rejects files > maxBytes and accepts exact maxBytes.
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	if err := os.WriteFile(filepath.Join(dir, "exact.txt"), []byte("12345"), 0600); err != nil {
		t.Fatal(err)
	}
	if b, err := readRootFile(root, "exact.txt", 5); err != nil || len(b) != 5 {
		t.Fatalf("readRootFile exact boundary failed: len=%d err=%v", len(b), err)
	}
	if _, err := readRootFile(root, "exact.txt", 4); err == nil {
		t.Fatal("readRootFile accepted file exceeding maxBytes")
	}

	// Verify bounded secret caches for both dirSecretResolver and kubeSecretResolver.
	now := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)
	dirRes.now = func() time.Time { return now }
	cs := fake.NewSimpleClientset()
	kubeRes := NewKubeSecretResolver(cs.CoreV1().Secrets("agentcd")).(*kubeSecretResolver)
	kubeRes.now = func() time.Time { return now }
	for i := range maxSecretCacheEntries + 64 {
		name := fmt.Sprintf("sec-%04d", i)
		payload := fmt.Sprintf(`{"url":"https://open.feishu.cn/open-apis/bot/v2/hook/tok-%d","signingSecret":"s"}`, i)
		if err := os.WriteFile(filepath.Join(dir, name+".json"), []byte(payload), 0600); err != nil {
			t.Fatal(err)
		}
		if _, err := dirRes.Resolve(ctx, name, false); err != nil {
			t.Fatalf("dir resolve %s: %v", name, err)
		}
		if _, err := cs.CoreV1().Secrets("agentcd").Create(context.Background(), &core.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "agentcd", Labels: map[string]string{SecretRoleLabel: SecretRoleValue}},
			Type:       core.SecretType(SecretType),
			Data:       map[string][]byte{"url": []byte("https://open.feishu.cn/open-apis/bot/v2/hook/tok")},
		}, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
		if _, err := kubeRes.Resolve(ctx, name, false); err != nil {
			t.Fatalf("kube resolve %s: %v", name, err)
		}
	}
	if len(dirRes.cache) > maxSecretCacheEntries {
		t.Fatalf("dirSecretResolver cache grew unbounded: %d > %d", len(dirRes.cache), maxSecretCacheEntries)
	}
	if len(kubeRes.cache) > maxSecretCacheEntries {
		t.Fatalf("kubeSecretResolver cache grew unbounded: %d > %d", len(kubeRes.cache), maxSecretCacheEntries)
	}
}

func TestFeishuDeliverOversizedResponseBody(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = fmt.Fprintf(w, `{"code":0,"pad":"%s"}`, strings.Repeat("x", MaxResponseBody+128))
	}))
	defer srv.Close()
	host, _, _ := net.SplitHostPort(strings.TrimPrefix(srv.URL, "https://"))
	sink := &FeishuSink{Egress: EgressPolicy{AllowLoopback: true, AllowedHosts: []string{host}}}
	res := sink.Deliver(t.Context(), ResolvedCreds{
		URL:           srv.URL + FeishuPathPrefix + "tok-oversize",
		SigningSecret: "hmac-secret",
		CAPEM:         tlsServerCAPEM(srv),
	}, RenderContext{
		Cluster: "prod", Target: v.Target{Namespace: "shop", App: "orders"},
		Event: v.DeliveryEvent{ID: "1.abc", Type: "release.completed"}, Policy: "p", Destination: "d",
	})
	if res.FailureCode != "INVALID_BOT_RESPONSE" || !res.Retryable {
		t.Fatalf("expected retryable INVALID_BOT_RESPONSE on oversized Feishu reply, got %+v", res)
	}
}
