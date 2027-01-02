package transport

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"agentcd/internal/controller"
)

type slowEmptyTerm struct {
	calls atomic.Int32
	delay time.Duration
}

func (s *slowEmptyTerm) Active() bool { return false }
func (s *slowEmptyTerm) Peer(ctx context.Context) string {
	s.calls.Add(1)
	if s.delay > 0 {
		select {
		case <-time.After(s.delay):
		case <-ctx.Done():
		}
	}
	return ""
}

func TestRound5HANegativePeerCacheAndSingleflight(t *testing.T) {
	s := Server{Engine: &controller.Engine{}}
	term := &slowEmptyTerm{delay: 25 * time.Millisecond}
	peers := roundTripFunc(func(*http.Request) (*http.Response, error) {
		t.Error("unexpected upstream roundtrip when no leader exists")
		return nil, context.Canceled
	})
	ha := s.HA(t.Context(), term, peers, "8443")

	// Fire 20 concurrent standby requests while leader is absent.
	var wg sync.WaitGroup
	for range 20 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			req := httptest.NewRequest(http.MethodGet, "/v1/whoami", nil)
			req.Header.Set("Authorization", "Bearer tok")
			rec := httptest.NewRecorder()
			ha.ServeHTTP(rec, req)
			if rec.Code != http.StatusServiceUnavailable {
				t.Errorf("expected 503 RECOVERING, got %d", rec.Code)
			}
		}()
	}
	wg.Wait()

	// Single-flight + negative cache MUST coalesce all 20 concurrent misses into exactly 1 Peer() call!
	if got := term.calls.Load(); got != 1 {
		t.Fatalf("expected 1 coalesced Peer() lookup, got %d", got)
	}

	// An immediate sequential request within peerCacheTTL MUST also hit the negative cache.
	req := httptest.NewRequest(http.MethodGet, "/v1/whoami", nil)
	req.Header.Set("Authorization", "Bearer tok")
	rec := httptest.NewRecorder()
	ha.ServeHTTP(rec, req)
	if rec.Code != http.StatusServiceUnavailable || term.calls.Load() != 1 {
		t.Fatalf("negative cache did not prevent repeat Peer() call: code=%d calls=%d", rec.Code, term.calls.Load())
	}
}
