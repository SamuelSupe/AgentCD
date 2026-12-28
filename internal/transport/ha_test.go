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
		handler.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), "GET", "/v1/whoami", nil))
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
	send("POST", "/v1/releases", false, 503)
	term.leader = true
	send("GET", "/leaderz", false, 503)
	s.Engine.Ready.Store(true)
	send("GET", "/leaderz", false, 200)
	if calls.Load() != 1 {
		t.Fatalf("unexpected forwarded commands: %d", calls.Load())
	}
}
