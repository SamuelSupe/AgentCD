package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"agentcd/internal/contract"
	"agentcd/internal/leadership"
	"agentcd/internal/store"
	authentication "k8s.io/api/authentication/v1"
	coordination "k8s.io/api/coordination/v1"
	core "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"
)

func propRandToken(rng *rand.Rand, n int) string {
	const alpha = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789._-"
	b := make([]byte, n)
	for i := range b {
		b[i] = alpha[rng.IntN(len(alpha))]
	}
	return string(b)
}

func propRegisteredRoutes() [][2]string {
	var routes [][2]string
	for _, op := range contract.Operations {
		if op.Method == "LOCAL" {
			continue
		}
		p := op.Path
		p = strings.ReplaceAll(p, "{namespace}", "shop")
		p = strings.ReplaceAll(p, "{app}", "orders")
		p = strings.ReplaceAll(p, "{runId}", "run-1")
		p = strings.ReplaceAll(p, "{revision}", "1")
		p = strings.ReplaceAll(p, "{id}", "req-1")
		routes = append(routes, [2]string{op.Method, p})
	}
	return routes
}

func TestPropertySEC04LeaderTokenReviewBypassesLeaseFencing(t *testing.T) {
	rng := rand.New(rand.NewPCG(0x5ec04a11, 0x1eade701))
	routes := propRegisteredRoutes()
	if len(routes) == 0 {
		t.Fatal("expected registered HTTP routes")
	}

	// Subtest 1: Deterministic 0-Lease.Get property across randomized batches of N in [1, 100].
	// Each trial uses a fresh service (fresh 200-burst authCfg rate limiter) so batches run in milliseconds.
	// Because term is inactive, ANY call through term.Wrap->term.Check immediately returns leadership.ErrLost;
	// TokenReview via authCfg (copied before term.Wrap) reaches /tokenreviews with 0 Lease.Get calls.
	t.Run("AuthCfgIsolatedFromTermWrap", func(t *testing.T) {
		var leaseGets, tokenReviews, nonAuthWrites atomic.Int32
		apiServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			switch {
			case strings.Contains(r.URL.Path, "/leases"):
				leaseGets.Add(1)
				w.WriteHeader(http.StatusNotFound)
				_, _ = w.Write([]byte(`{"kind":"Status","apiVersion":"v1","status":"Failure","reason":"NotFound","code":404}`))
			case strings.Contains(r.URL.Path, "/tokenreviews"):
				tokenReviews.Add(1)
				var tr authentication.TokenReview
				_ = json.NewDecoder(r.Body).Decode(&tr)
				ok := strings.HasPrefix(tr.Spec.Token, "valid-")
				resp := authentication.TokenReview{
					Status: authentication.TokenReviewStatus{
						Authenticated: ok,
						Audiences:     []string{"agentcd"},
					},
				}
				if ok {
					resp.Status.User = authentication.UserInfo{Username: "agent-prop"}
				}
				_ = json.NewEncoder(w).Encode(resp)
			default:
				if r.Method != http.MethodGet && r.Method != http.MethodHead {
					nonAuthWrites.Add(1)
				}
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`{}`))
			}
		}))
		defer apiServer.Close()

		const trials = 12
		var totalExpectedReviews int32
		for trial := range trials {
			cfg := &rest.Config{Host: apiServer.URL, QPS: 500, Burst: 1000, Timeout: 5 * time.Second, ContentConfig: rest.ContentConfig{ContentType: "application/json"}}
			opts := serverOptions{ns: "agentcd", cluster: "local", audience: "agentcd", maintenance: time.Hour, retention: time.Hour, interval: 100 * time.Millisecond}
			svc, err := newService(cfg, nil, fmt.Sprintf("pod-prop-%d", trial), opts)
			if err != nil {
				t.Fatal(err)
			}
			svc.api.Engine.Ready.Store(true)
			handler := svc.api.Handler()

			n := 1 + rng.IntN(100) // N in [1, 100]
			type sampleReq struct {
				method, path, auth string
				expectReview       bool
			}
			batch := make([]sampleReq, n)
			for i := range n {
				rt := routes[rng.IntN(len(routes))]
				var authHdr string
				var expectReview bool
				switch rng.IntN(5) {
				case 0: // missing Authorization
					authHdr = ""
				case 1: // non-Bearer scheme
					authHdr = "Basic " + propRandToken(rng, 1+rng.IntN(32))
				case 2: // empty Bearer
					authHdr = "Bearer "
				case 3: // oversized Bearer (>16384B)
					authHdr = "Bearer " + strings.Repeat("z", 16385+rng.IntN(512))
				case 4: // invalid Bearer token (must reach TokenReview and return 401)
					authHdr = "Bearer invalid-" + propRandToken(rng, 1+rng.IntN(64))
					expectReview = true
					totalExpectedReviews++
				}
				batch[i] = sampleReq{method: rt[0], path: rt[1], auth: authHdr, expectReview: expectReview}
			}

			var wg sync.WaitGroup
			for i, item := range batch {
				wg.Go(func() {
					req := httptest.NewRequest(item.method, item.path, nil)
					if item.auth != "" {
						req.Header.Set("Authorization", item.auth)
					}
					rec := httptest.NewRecorder()
					handler.ServeHTTP(rec, req)
					if rec.Code != http.StatusUnauthorized {
						t.Errorf("trial=%d req=%d method=%s path=%s expectReview=%v: got status %d want 401; body=%s",
							trial, i, item.method, item.path, item.expectReview, rec.Code, rec.Body.String())
					}
				})
			}
			wg.Wait()

			if got := leaseGets.Load(); got != 0 {
				t.Fatalf("SEC-04 violation trial=%d batchN=%d: TokenReview triggered %d Lease.Get calls (want 0)", trial, n, got)
			}

			// Mutating writes on cfg MUST invoke term.Check (returning ErrLost when inactive) and never reach API server.
			if _, cerr := svc.api.Engine.DB.Create(t.Context(), store.Targets, fmt.Sprintf("t-%d", trial), map[string]string{"app": "x"}); !errors.Is(cerr, leadership.ErrLost) {
				t.Fatalf("trial=%d: cfg DB.Create did not enforce term.Check: err=%v", trial, cerr)
			}
			if _, eerr := svc.events.Create(t.Context(), &core.Event{ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("ev-%d", trial)}}, metav1.CreateOptions{}); !errors.Is(eerr, leadership.ErrLost) {
				t.Fatalf("trial=%d: cfg events.Create did not enforce term.Check: err=%v", trial, eerr)
			}
			if got := nonAuthWrites.Load(); got != 0 {
				t.Fatalf("trial=%d: unfenced cfg write reached API server (%d writes)", trial, got)
			}
		}
		if got := tokenReviews.Load(); got != totalExpectedReviews {
			t.Fatalf("expected %d TokenReviews, got %d", totalExpectedReviews, got)
		}
		if got := leaseGets.Load(); got != 0 {
			t.Fatalf("SEC-04 violation: total Lease.Get=%d (want 0)", got)
		}
	})

	// Subtest 2: Active leader verifies real Lease.Get calls occur for mutating writes on cfg
	// while randomized TokenReview bursts on authCfg invoke 0 Lease.Get calls.
	t.Run("ActiveLeaderFencesCfgWritesNotTokenReview", func(t *testing.T) {
		var mu sync.Mutex
		lease := &coordination.Lease{
			TypeMeta: metav1.TypeMeta{APIVersion: "coordination.k8s.io/v1", Kind: "Lease"},
			ObjectMeta: metav1.ObjectMeta{
				Name:            leadership.Name,
				Namespace:       "agentcd",
				ResourceVersion: "1",
			},
		}
		var leaseGets, leaseUpdates, tokenReviews, cfgCreates atomic.Int32
		apiServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			switch {
			case strings.Contains(r.URL.Path, "/leases"):
				mu.Lock()
				defer mu.Unlock()
				if r.Method == http.MethodGet {
					leaseGets.Add(1)
					_ = json.NewEncoder(w).Encode(lease)
					return
				}
				if r.Method == http.MethodPut {
					leaseUpdates.Add(1)
					var updated coordination.Lease
					if err := json.NewDecoder(r.Body).Decode(&updated); err != nil {
						t.Errorf("decode lease PUT: %v", err)
						w.WriteHeader(http.StatusBadRequest)
						return
					}
					updated.TypeMeta = lease.TypeMeta
					updated.ResourceVersion = fmt.Sprint(leaseUpdates.Load() + 1)
					lease = &updated
					_ = json.NewEncoder(w).Encode(lease)
					return
				}
				t.Errorf("unexpected lease method %s %s", r.Method, r.URL.Path)
				w.WriteHeader(http.StatusMethodNotAllowed)
			case strings.Contains(r.URL.Path, "/tokenreviews"):
				tokenReviews.Add(1)
				_ = json.NewEncoder(w).Encode(authentication.TokenReview{
					Status: authentication.TokenReviewStatus{Authenticated: false},
				})
			default:
				if r.Method == http.MethodPost {
					cfgCreates.Add(1)
				}
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"Event","metadata":{"name":"ev"}}`))
			}
		}))
		defer apiServer.Close()

		cfg := &rest.Config{Host: apiServer.URL, QPS: 500, Burst: 1000, Timeout: 5 * time.Second, ContentConfig: rest.ContentConfig{ContentType: "application/json"}}
		opts := serverOptions{ns: "agentcd", cluster: "local", audience: "agentcd", maintenance: time.Hour, retention: time.Hour, interval: 100 * time.Millisecond}
		svc, err := newService(cfg, nil, "pod-leader", opts)
		if err != nil {
			t.Fatal(err)
		}

		leadCtx, cancelLead := context.WithCancel(t.Context())
		defer cancelLead()
		runDone := make(chan error, 1)
		entered := make(chan struct{})
		go func() {
			runDone <- svc.term.Run(leadCtx, func(lead context.Context) error {
				close(entered)
				<-lead.Done()
				return nil
			})
		}()

		select {
		case <-entered:
		case err := <-runDone:
			t.Fatalf("term.Run exited before acquiring leadership: %v (leaseGets=%d leaseUpdates=%d)", err, leaseGets.Load(), leaseUpdates.Load())
		case <-time.After(5 * time.Second):
			t.Fatalf("timed out waiting for active leadership (leaseGets=%d leaseUpdates=%d)", leaseGets.Load(), leaseUpdates.Load())
		}

		// Phase A: Fire a randomized batch of N in [30, 80] unauthenticated TokenReview requests.
		n := 30 + rng.IntN(51)
		beforeGets := leaseGets.Load()
		beforeReviews := tokenReviews.Load()
		t0 := time.Now()
		var wg sync.WaitGroup
		for i := range n {
			tok := "unauth-" + propRandToken(rng, 4+rng.IntN(40))
			wg.Go(func() {
				if _, aerr := svc.api.Auth(leadCtx, tok); aerr == nil {
					t.Errorf("req %d: invalid token authenticated", i)
				}
			})
		}
		wg.Wait()
		elapsed := time.Since(t0)
		gotReviews := tokenReviews.Load() - beforeReviews
		gotGets := leaseGets.Load() - beforeGets
		if gotReviews != int32(n) {
			t.Fatalf("expected %d TokenReviews, got %d", n, gotReviews)
		}
		if elapsed < 900*time.Millisecond {
			if gotGets != 0 {
				t.Fatalf("SEC-04 violation on active leader: N=%d TokenReviews triggered %d Lease.Get calls in %v (want 0)", n, gotGets, elapsed)
			}
		} else if gotGets >= int32(n) {
			t.Fatalf("SEC-04 violation on active leader: N=%d TokenReviews triggered %d Lease.Get calls in %v", n, gotGets, elapsed)
		}

		// Phase B: Fire M in [5, 15] mutating writes on cfg (events.Create) -> EVERY write MUST invoke term.Check -> Lease.Get!
		m := 5 + rng.IntN(11)
		getsBeforeWrites := leaseGets.Load()
		createsBeforeWrites := cfgCreates.Load()
		for i := range m {
			if _, eerr := svc.events.Create(leadCtx, &core.Event{ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("ev-%d", i)}}, metav1.CreateOptions{}); eerr != nil {
				t.Fatalf("mutating cfg write %d failed on active leader: %v", i, eerr)
			}
		}
		if delta := leaseGets.Load() - getsBeforeWrites; delta < int32(m) {
			t.Fatalf("cfg mutating writes (%d) only invoked %d Lease.Get fencing checks (want >= %d)", m, delta, m)
		}
		if delta := cfgCreates.Load() - createsBeforeWrites; delta != int32(m) {
			t.Fatalf("expected %d cfg writes to reach API server, got %d", m, delta)
		}

		cancelLead()
		select {
		case <-runDone:
		case <-time.After(5 * time.Second):
			t.Fatal("term.Run did not stop after cancellation")
		}
	})
}
