package registry

import (
	"context"
	"crypto/sha256"
	"encoding/pem"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	v "agentcd/api/v1alpha1"
)

type staticResolver map[string][]net.IPAddr

func (r staticResolver) LookupIPAddr(_ context.Context, host string) ([]net.IPAddr, error) {
	if ips, ok := r[host]; ok {
		return ips, nil
	}
	return nil, fmt.Errorf("nxdomain: %s", host)
}

func TestParseBearerChallenge(t *testing.T) {
	for _, tc := range []struct {
		name                      string
		headers                   []string
		wantRealm, wantSvc, wantS string
		wantOK                    bool
	}{
		{
			name:      "standard",
			headers:   []string{`Bearer realm="https://auth.docker.io/token",service="registry.docker.io",scope="repository:team/orders:pull"`},
			wantRealm: "https://auth.docker.io/token", wantSvc: "registry.docker.io", wantS: "repository:team/orders:pull", wantOK: true,
		},
		{
			name:      "multi-challenge-and-quoted-comma",
			headers:   []string{`Basic realm="unused", bearer realm="https://auth.example.com/tok", error_description="expired, retry", service="reg", scope="repository:team/orders:pull"`},
			wantRealm: "https://auth.example.com/tok", wantSvc: "reg", wantS: "repository:team/orders:pull", wantOK: true,
		},
		{
			name:    "non-bearer-only",
			headers: []string{`Basic realm="registry"`},
			wantOK:  false,
		},
		{
			name:    "unclosed-quote",
			headers: []string{`Bearer realm="https://auth.example.com/tok`},
			wantOK:  false,
		},
		{
			name:    "conflicting-realm",
			headers: []string{`Bearer realm="https://a.example/tok",realm="https://b.example/tok"`},
			wantOK:  false,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, s, sc, ok := parseBearerChallenge(tc.headers)
			if ok != tc.wantOK || r != tc.wantRealm || s != tc.wantSvc || sc != tc.wantS {
				t.Fatalf("got (%q,%q,%q,%v), want (%q,%q,%q,%v)", r, s, sc, ok, tc.wantRealm, tc.wantSvc, tc.wantS, tc.wantOK)
			}
		})
	}
}

func TestBearerTokenExchangeCachingRefreshAndSecurity(t *testing.T) {
	pin := fmt.Sprintf("sha256:%x", sha256.Sum256([]byte(fixtureManifest)))
	var tokenHits atomic.Int32
	var activeToken atomic.Value
	activeToken.Store("tok-1")
	var gotBasicUser, gotBasicPass atomic.Value

	authSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/token" {
			http.Error(w, "not found", 404)
			return
		}
		if r.URL.Query().Get("service") != "reg.test" || r.URL.Query().Get("scope") != "repository:team/orders:pull" {
			http.Error(w, "bad params", 400)
			return
		}
		u, p, ok := r.BasicAuth()
		if !ok {
			http.Error(w, "missing basic auth", 401)
			return
		}
		gotBasicUser.Store(u)
		gotBasicPass.Store(p)
		n := tokenHits.Add(1)
		tok := fmt.Sprintf("tok-%d", n)
		activeToken.Store(tok)
		// Test both access_token and token fields.
		if n == 1 {
			fmt.Fprintf(w, `{"token":%q,"expires_in":300}`, tok)
		} else {
			fmt.Fprintf(w, `{"access_token":%q,"expires_in":300}`, tok)
		}
	}))
	defer authSrv.Close()

	regSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		wantAuth := "Bearer " + activeToken.Load().(string)
		if r.Header.Get("Authorization") != wantAuth {
			w.Header().Set("WWW-Authenticate", fmt.Sprintf(`Bearer realm="%s/token",service="reg.test",scope="repository:team/orders:pull"`, authSrv.URL))
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		switch r.URL.Path {
		case "/v2/team/orders/tags/list":
			fmt.Fprint(w, `{"name":"team/orders","tags":["v1","v2","v3","v4"]}`)
		case "/v2/team/orders/manifests/v1", "/v2/team/orders/manifests/v2", "/v2/team/orders/manifests/v3", "/v2/team/orders/manifests/v4":
			w.Header().Set("Docker-Content-Digest", pin)
			fmt.Fprint(w, fixtureManifest)
		default:
			http.Error(w, "not found", 404)
		}
	}))
	defer regSrv.Close()

	ca := filepath.Join(t.TempDir(), "ca.pem")
	pemBytes := append(
		pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: regSrv.Certificate().Raw}),
		pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: authSrv.Certificate().Raw})...,
	)
	if err := os.WriteFile(ca, pemBytes, 0600); err != nil {
		t.Fatal(err)
	}

	repo := strings.TrimPrefix(regSrv.URL, "https://") + "/team/orders"
	target := v.Target{Namespace: "shop", App: "orders"}

	// Without AuthHosts, cross-port/cross-origin auth server must be rejected and NEVER receive credentials.
	deniedClient, err := newClient(Source{
		Target: target, Repository: repo, Interval: 5, CAFile: ca,
		Username: "ci-bot", Password: "secret-password",
	})
	if err != nil {
		t.Fatal(err)
	}
	deniedClient.allowLoopback = true
	data := &catalog{src: v.ArtifactSource{Repository: repo, TagPattern: "v[0-9]+"}}
	if st := deniedClient.poll(t.Context(), data); st.Error != "LIST_FAILED" || tokenHits.Load() != 0 {
		t.Fatalf("expected denied cross-origin realm without AuthHosts, got %+v hits=%d", st, tokenHits.Load())
	}

	// With AuthHosts configured, token exchange succeeds, caches across all parallel manifest reads, and refreshes on revocation.
	c, err := newClient(Source{
		Target: target, Repository: repo, Interval: 5, CAFile: ca,
		Username: "ci-bot", Password: "secret-password",
		AuthHosts: []string{"127.0.0.1"},
	})
	if err != nil {
		t.Fatal(err)
	}
	c.allowLoopback = true
	st := c.poll(t.Context(), data)
	if st.Error != "" || st.Added != 4 || tokenHits.Load() != 1 {
		t.Fatalf("expected single cached token exchange, got status=%+v hits=%d", st, tokenHits.Load())
	}
	if gotBasicUser.Load() != "ci-bot" || gotBasicPass.Load() != "secret-password" {
		t.Fatalf("unexpected basic auth credentials forwarded: %v / %v", gotBasicUser.Load(), gotBasicPass.Load())
	}

	// Simulate early revocation on registry: client must refresh once using access_token and succeed.
	activeToken.Store("revoked-on-server")
	var wg sync.WaitGroup
	errs := make([]error, 4)
	for i := range 4 {
		wg.Go(func() {
			_, _, errs[i] = c.request(t.Context(), http.MethodGet, fmt.Sprintf("/manifests/v%d", i+1), accept, "")
		})
	}
	wg.Wait()
	for i, e := range errs {
		if e != nil {
			t.Fatalf("concurrent request %d failed after revocation: %v", i, e)
		}
	}
	if tokenHits.Load() != 2 {
		t.Fatalf("expected coalesced single refresh (total 2 hits), got %d", tokenHits.Load())
	}
}

func TestBearerChallengeRejectsEscalationAndDowngrade(t *testing.T) {
	c, err := newClient(Source{
		Target: v.Target{Namespace: "shop", App: "orders"}, Repository: "reg.example.com/team/orders",
		Interval: 5, AuthHosts: []string{"auth.example.com"},
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, realm, service, scope string
	}{
		{"http-downgrade", "http://auth.example.com/token", "reg", "repository:team/orders:pull"},
		{"unlisted-host", "https://evil.example.com/token", "reg", "repository:team/orders:pull"},
		{"same-host-different-port", "https://reg.example.com:9443/token", "reg", "repository:team/orders:pull"},
		{"push-scope-escalation", "https://auth.example.com/token", "reg", "repository:team/orders:pull,push"},
		{"wildcard-scope", "https://auth.example.com/token", "reg", "repository:team/orders:*"},
		{"foreign-repo-scope", "https://auth.example.com/token", "reg", "repository:other/secret:pull"},
		{"userinfo-in-realm", "https://user:pass@auth.example.com/token", "reg", "repository:team/orders:pull"},
		{"fragment-in-realm", "https://auth.example.com/token#frag", "reg", "repository:team/orders:pull"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := c.validateChallenge(tc.realm, tc.service, tc.scope); err == nil {
				t.Fatalf("expected challenge %s to be rejected", tc.name)
			}
		})
	}
	// Same host & default 443 port succeeds even without AuthHosts.
	if u, err := c.validateChallenge("https://reg.example.com/service/token", "reg", "repository:team/orders:pull"); err != nil || u.Host != "reg.example.com" {
		t.Fatalf("expected same-origin realm to be allowed, got u=%v err=%v", u, err)
	}
}

func TestControlledRedirectsStripAuthAndVerifyIntegrity(t *testing.T) {
	pin := fmt.Sprintf("sha256:%x", sha256.Sum256([]byte(fixtureManifest)))
	var storageAuthHeader atomic.Value
	storageAuthHeader.Store("")
	var storageHits atomic.Int32
	var corruptManifest atomic.Bool

	storageSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		storageHits.Add(1)
		if auth := r.Header.Get("Authorization"); auth != "" {
			storageAuthHeader.Store(auth)
		}
		switch r.URL.Path {
		case "/signed/blob":
			if r.URL.Query().Get("sig") != "ok" {
				http.Error(w, "bad sig", 403)
				return
			}
			w.WriteHeader(http.StatusOK)
		case "/signed/manifest":
			if corruptManifest.Load() {
				fmt.Fprint(w, fixtureManifest+" ")
				return
			}
			fmt.Fprint(w, fixtureManifest)
		case "/loop":
			http.Redirect(w, r, "/loop", http.StatusTemporaryRedirect)
		default:
			http.Error(w, "not found", 404)
		}
	}))
	defer storageSrv.Close()

	regSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer reg-secret-token" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		switch {
		case r.URL.Path == "/v2/team/orders/manifests/"+pin:
			http.Redirect(w, r, storageSrv.URL+"/signed/manifest", http.StatusFound)
		case strings.HasPrefix(r.URL.Path, "/v2/team/orders/blobs/"):
			http.Redirect(w, r, storageSrv.URL+"/signed/blob?sig=ok", http.StatusTemporaryRedirect)
		case r.URL.Path == "/v2/team/orders/manifests/loop":
			http.Redirect(w, r, storageSrv.URL+"/loop", http.StatusTemporaryRedirect)
		case r.URL.Path == "/v2/team/orders/manifests/downgrade":
			http.Redirect(w, r, "http://127.0.0.1/plain", http.StatusFound)
		default:
			http.Error(w, "not found", 404)
		}
	}))
	defer regSrv.Close()

	ca := filepath.Join(t.TempDir(), "ca.pem")
	pemBytes := append(
		pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: regSrv.Certificate().Raw}),
		pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: storageSrv.Certificate().Raw})...,
	)
	if err := os.WriteFile(ca, pemBytes, 0600); err != nil {
		t.Fatal(err)
	}

	repo := strings.TrimPrefix(regSrv.URL, "https://") + "/team/orders"
	target := v.Target{Namespace: "shop", App: "orders"}

	// Without RedirectHosts, CheckImage fails and storage server is NEVER hit.
	noRedir, err := newClient(Source{Target: target, Repository: repo, VerifyOnly: true, CAFile: ca, BearerToken: "reg-secret-token"})
	if err != nil {
		t.Fatal(err)
	}
	noRedir.allowLoopback = true
	if code := (&Poller{clients: []*client{noRedir}}).CheckImage(t.Context(), target, repo+"@"+pin); code != "MANIFEST_UNAVAILABLE" || storageHits.Load() != 0 {
		t.Fatalf("expected redirect blocked without RedirectHosts, code=%s hits=%d", code, storageHits.Load())
	}

	// With RedirectHosts, both manifest GET and blob HEAD redirects succeed AND Authorization header is stripped.
	c, err := newClient(Source{
		Target: target, Repository: repo, VerifyOnly: true, CAFile: ca,
		BearerToken: "reg-secret-token", RedirectHosts: []string{"127.0.0.1"},
	})
	if err != nil {
		t.Fatal(err)
	}
	c.allowLoopback = true
	if code := (&Poller{clients: []*client{c}}).CheckImage(t.Context(), target, repo+"@"+pin); code != "" {
		t.Fatalf("expected CheckImage to succeed across controlled redirects, got %s", code)
	}
	if got := storageAuthHeader.Load().(string); got != "" {
		t.Fatalf("Authorization header leaked to redirected storage host: %q", got)
	}

	// Corrupted manifest body from redirect host must still be rejected by SHA-256 verification.
	corruptManifest.Store(true)
	if code := (&Poller{clients: []*client{c}}).CheckImage(t.Context(), target, repo+"@"+pin); code != "MANIFEST_MISMATCH" {
		t.Fatalf("expected MANIFEST_MISMATCH for corrupted redirected manifest, got %s", code)
	}
	corruptManifest.Store(false)

	// Redirect loop (> maxRedirects) and HTTPS->HTTP downgrade must fail.
	if _, _, err := c.request(t.Context(), http.MethodGet, "/manifests/loop", accept, ""); err == nil {
		t.Fatal("expected redirect loop to fail")
	}
	if _, _, err := c.request(t.Context(), http.MethodGet, "/manifests/downgrade", accept, ""); err == nil {
		t.Fatal("expected HTTPS->HTTP redirect downgrade to fail")
	}
}

func TestRegistryEgressSSRFAndSourceValidation(t *testing.T) {
	c, err := newClient(Source{
		Target: v.Target{Namespace: "shop", App: "orders"}, Repository: "reg.example.com/team/orders",
		Interval: 5, AuthHosts: []string{"auth.example.com"}, RedirectHosts: []string{".storage.example.com"},
	})
	if err != nil {
		t.Fatal(err)
	}
	p := &Poller{clients: []*client{c}}
	p.SetPodIP("203.0.114.9")

	for _, blocked := range []string{
		"127.0.0.1", "::1",
		"169.254.169.254", "fd00:ec2::254", "100.100.100.200",
		"10.0.0.1", "172.16.0.1", "192.168.1.5", "100.64.0.1",
		"0.0.0.0", "255.255.255.255", "240.0.0.1", "64:ff9b::1",
		"203.0.114.9", // podIP
		"fe80::1%eth0",
	} {
		ip := netip.MustParseAddr(blocked)
		if err := c.checkEgressIP(ip); err == nil {
			t.Fatalf("expected SSRF IP %s to be blocked", blocked)
		}
	}
	if err := c.checkEgressIP(netip.MustParseAddr("93.184.216.34")); err != nil {
		t.Fatalf("expected public IP to be allowed, got %v", err)
	}

	// Mixed DNS A records (one public, one IMDS) must be rejected before dialing.
	c.resolver = staticResolver{
		"mixed.storage.example.com": {
			{IP: net.ParseIP("93.184.216.34")},
			{IP: net.ParseIP("169.254.169.254")},
		},
	}
	if _, err := c.egressDialContext(t.Context(), "tcp", "mixed.storage.example.com:443"); err == nil {
		t.Fatal("expected mixed DNS response containing IMDS IP to be rejected")
	}

	// Source config validation must reject wildcards, bare TLDs, ports, and UseSystemRoots without CAFile.
	base := Source{Target: v.Target{Namespace: "shop", App: "orders"}, Repository: "reg.example.com/team/orders", Interval: 5}
	for _, mutate := range []func(*Source){
		func(s *Source) { s.RedirectHosts = []string{"*.amazonaws.com"} },
		func(s *Source) { s.RedirectHosts = []string{".com"} },
		func(s *Source) { s.AuthHosts = []string{"https://auth.docker.io"} },
		func(s *Source) { s.AuthHosts = []string{"auth.docker.io:443"} },
		func(s *Source) { s.UseSystemRoots = true },
	} {
		bad := base
		mutate(&bad)
		if _, err := newClient(bad); err == nil {
			t.Fatalf("expected invalid source %+v to be rejected", bad)
		}
	}

	// Private IP is allowed only when CAFile is set, while IMDS and podIP remain blocked.
	ca := filepath.Join(t.TempDir(), "ca.pem")
	srv := httptest.NewTLSServer(http.NewServeMux())
	defer srv.Close()
	if err := os.WriteFile(ca, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw}), 0600); err != nil {
		t.Fatal(err)
	}
	priv, err := newClient(Source{
		Target: v.Target{Namespace: "shop", App: "orders"}, Repository: "reg.corp.internal/team/orders",
		Interval: 5, CAFile: ca, UseSystemRoots: true, RedirectHosts: []string{".corp.internal"},
	})
	if err != nil {
		t.Fatal(err)
	}
	(&Poller{clients: []*client{priv}}).SetPodIP("10.96.0.9")
	if err := priv.checkEgressIP(netip.MustParseAddr("10.20.0.5")); err != nil {
		t.Fatalf("expected private IP with CAFile to be allowed, got %v", err)
	}
	for _, stillBlocked := range []string{"169.254.169.254", "100.100.100.200", "fd00:ec2::254", "10.96.0.9", "127.0.0.1"} {
		if err := priv.checkEgressIP(netip.MustParseAddr(stillBlocked)); err == nil {
			t.Fatalf("expected %s to stay blocked even with CAFile", stillBlocked)
		}
	}
	_ = time.Second
}
