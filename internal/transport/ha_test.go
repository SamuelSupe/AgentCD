package transport

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"agentcd/internal/controller"
)

type testTerm struct {
	leader bool
	peer   string
}

type frozenPeer struct{ entered chan struct{} }

func (p frozenPeer) RoundTrip(r *http.Request) (*http.Response, error) {
	close(p.entered)
	<-r.Context().Done()
	return nil, r.Context().Err()
}

func TestPromotionUnblocksRelayToFrozenPeer(t *testing.T) {
	standby, elected := context.WithCancel(t.Context())
	defer elected()
	peer := frozenPeer{entered: make(chan struct{})}
	s := Server{Engine: &controller.Engine{}}
	handler := s.HA(standby, &testTerm{peer: "127.0.0.1"}, peer, "8443")
	rec := httptest.NewRecorder()
	done := make(chan struct{})
	go func() {
		defer close(done)
		req := httptest.NewRequestWithContext(t.Context(), "GET", "/v1/whoami", nil)
		req.Header.Set("Authorization", "Bearer sample")
		handler.ServeHTTP(rec, req)
	}()
	select {
	case <-peer.entered:
	case <-time.After(3 * time.Second):
		t.Fatal("no relay")
	}
	elected()
	select {
	case <-done:
		if rec.Code != 503 || rec.Header().Get("Retry-After") == "" {
			t.Fatal("missing recovery signal", rec.Code)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("relay outlived the standby term")
	}
}

func (t *testTerm) Active() bool                { return t.leader }
func (t *testTerm) Peer(context.Context) string { return t.peer }

func TestStandbyRelaysOneHopAndPreservesCommand(t *testing.T) {
	var calls atomic.Int32
	var ready atomic.Bool
	const body = `{"releaseVersion":"v4"}`
	upstream := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/leaderz" {
			if r.Header.Get("Authorization") != "" {
				t.Error("a readiness probe leaked the caller's credentials")
			}
			if !ready.Load() {
				w.WriteHeader(503)
			}
			return
		}
		calls.Add(1)
		raw, _ := io.ReadAll(r.Body)
		if r.Method != "POST" || r.RequestURI != "/v1/releases?param=1;2" || string(raw) != body ||
			r.Header.Get("Idempotency-Key") != "sample-key" || r.Header.Get("Authorization") != "Bearer sample" ||
			r.Header.Get("X-Agentcd-Relayed") != "1" {
			t.Errorf("command changed en route: %v %v %s", r.URL, r.Header, raw)
		}
		w.Header().Set("Location", "/v1/requests/sample-key")
		w.WriteHeader(202)
		io.WriteString(w, "accepted")
	}))
	defer upstream.Close()
	host, port, err := net.SplitHostPort(upstream.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	if _, err = PeerTransport(upstream.Certificate(), "other.invalid"); err == nil {
		t.Fatal("accepted certificate for unrelated service")
	}
	peers, err := PeerTransport(upstream.Certificate(), host)
	if err != nil {
		t.Fatal(err)
	}
	defer peers.CloseIdleConnections()
	s := Server{Engine: &controller.Engine{}}
	term := &testTerm{peer: host}
	handler := s.HA(t.Context(), term, peers, port)
	send := func(method, path string, relayed bool, code int) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer sample")
		req.Header.Set("Idempotency-Key", "sample-key")
		if relayed {
			req.Header.Set("X-Agentcd-Relayed", "1")
		}
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != code {
			t.Fatalf("%s: got %d, want %d. %s", path, rec.Code, code, rec.Body.String())
		}
		return rec
	}
	send("GET", "/healthz", false, 200)
	send("GET", "/leaderz", false, 503)
	send("GET", "/readyz", false, 503)
	ready.Store(true)
	send("GET", "/readyz", false, 200)
	reply := send("POST", "/v1/releases?param=1;2", false, 202)
	if reply.Body.String() != "accepted" || reply.Header().Get("Location") != "/v1/requests/sample-key" {
		t.Fatal("standby lost leader reply")
	}
	blocked := send("POST", "/v1/releases", true, 503)
	if blocked.Header().Get("Retry-After") == "" || !strings.Contains(blocked.Body.String(), "RECOVERING") {
		t.Fatal("relay loop did not return a retryable recovery response")
	}
	term.peer = ""
	time.Sleep(peerCacheTTL + 20*time.Millisecond)
	send("POST", "/v1/releases", false, 503)
	term.leader = true
	send("GET", "/leaderz", false, 503)
	s.Engine.Ready.Store(true)
	send("GET", "/leaderz", false, 200)
	if calls.Load() != 1 {
		t.Fatalf("unexpected forwarded commands: %d", calls.Load())
	}
}

type countingTerm struct {
	peer  string
	calls atomic.Int32
}

func (c *countingTerm) Active() bool { return false }
func (c *countingTerm) Peer(context.Context) string {
	c.calls.Add(1)
	return c.peer
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

type trackingBody struct {
	r      *strings.Reader
	eof    bool
	closed bool
}

func (b *trackingBody) Read(p []byte) (int, error) {
	n, err := b.r.Read(p)
	if err == io.EOF {
		b.eof = true
	}
	return n, err
}
func (b *trackingBody) Close() error { b.closed = true; return nil }

func TestStandbySec04AuthCacheAndReadyzDrain(t *testing.T) {
	s := Server{Engine: &controller.Engine{}}
	term := &countingTerm{peer: "127.0.0.1"}
	var relays atomic.Int32
	var failNext atomic.Bool
	var lastBody *trackingBody
	peers := roundTripFunc(func(r *http.Request) (*http.Response, error) {
		relays.Add(1)
		if r.URL.Path == "/leaderz" {
			lastBody = &trackingBody{r: strings.NewReader(`{"leader":true}`)}
			return &http.Response{StatusCode: 200, Header: make(http.Header), Body: lastBody}, nil
		}
		if failNext.Load() {
			return nil, io.EOF
		}
		return &http.Response{StatusCode: 200, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(`{"ok":true}`))}, nil
	})
	h := s.HA(t.Context(), term, peers, "8443")

	// 1. Unauthenticated requests must get 401 with 0 term.Peer calls and 0 relays.
	badHeaders := []string{"", "Basic dXNlcjpwYXNz", "Bearer", "Bearer ", "Bearer " + strings.Repeat("x", 16385)}
	for _, hdr := range badHeaders {
		for _, path := range []string{"/v1/whoami", "/v1/apps", "/v1/releases", "/unknown"} {
			req := httptest.NewRequest("GET", path, nil)
			if hdr != "" {
				req.Header.Set("Authorization", hdr)
			}
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != 401 || rec.Header().Get("WWW-Authenticate") == "" || !strings.Contains(rec.Body.String(), "UNAUTHENTICATED") {
				t.Fatalf("path=%s hdr=%q: got %d %s", path, hdr[:min(len(hdr), 20)], rec.Code, rec.Body.String())
			}
		}
	}
	if term.calls.Load() != 0 || relays.Load() != 0 {
		t.Fatalf("SEC-04 violation: unauthenticated traffic triggered peer=%d relays=%d", term.calls.Load(), relays.Load())
	}

	// 2. Burst of 20 authenticated requests reuses cached Peer (1 call).
	for range 20 {
		req := httptest.NewRequest("GET", "/v1/whoami", nil)
		req.Header.Set("Authorization", "Bearer valid-token")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != 200 {
			t.Fatalf("got %d", rec.Code)
		}
	}
	if got := term.calls.Load(); got != 1 {
		t.Fatalf("expected 1 cached Peer lookup, got %d", got)
	}

	// 3. Proxy error immediately invalidates cache so next request re-queries Peer.
	failNext.Store(true)
	req := httptest.NewRequest("GET", "/v1/whoami", nil)
	req.Header.Set("Authorization", "Bearer valid-token")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 503 {
		t.Fatalf("expected 503 on proxy error, got %d", rec.Code)
	}
	failNext.Store(false)
	req = httptest.NewRequest("GET", "/v1/whoami", nil)
	req.Header.Set("Authorization", "Bearer valid-token")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 200 || term.calls.Load() != 2 {
		t.Fatalf("expected cache invalidation + 2nd Peer lookup, code=%d calls=%d", rec.Code, term.calls.Load())
	}

	// 4. Standby /readyz drains response body before Close().
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("GET", "/readyz", nil))
	if rec.Code != 200 || lastBody == nil || !lastBody.eof || !lastBody.closed {
		t.Fatalf("/readyz did not drain+close body: code=%d body=%+v", rec.Code, lastBody)
	}
}

func BenchmarkParseReadQueryEmpty(b *testing.B) {
	req := httptest.NewRequest("GET", "/v1/apps/shop/orders", nil)
	allowed := []string{"view"}
	b.ReportAllocs()
	for b.Loop() {
		if _, _, _, err := parseReadQuery(req, allowed); err != nil {
			b.Fatal(err)
		}
	}
}
