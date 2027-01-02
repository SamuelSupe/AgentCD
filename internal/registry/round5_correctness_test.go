package registry

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	v "agentcd/api/v1alpha1"
)

func TestRound5BearerChallengeQueryRejectionAndBoundedCaches(t *testing.T) {
	c, err := newClient(Source{
		Target:     v.Target{Namespace: "shop", App: "api"},
		Repository: "registry.example.org/shop/api",
		Interval:   60,
		AuthHosts:  []string{"auth.example.org"},
	})
	if err != nil {
		t.Fatal(err)
	}

	// 1. MaxResponseHeaderBytes must be bounded on both baseTransport and egressTransport.
	if c.baseTransport.MaxResponseHeaderBytes != maxResponseHeaderBytes || c.egressTransport.MaxResponseHeaderBytes != maxResponseHeaderBytes {
		t.Fatalf("expected MaxResponseHeaderBytes=%d, got base=%d egress=%d",
			maxResponseHeaderBytes, c.baseTransport.MaxResponseHeaderBytes, c.egressTransport.MaxResponseHeaderBytes)
	}

	// 2. validateChallenge MUST reject pre-existing query params, trailing '?', and oversized realm URLs.
	for _, badRealm := range []string{
		"https://auth.example.org/token?scope=repository:victim:pull,push",
		"https://auth.example.org/token?extra=1",
		"https://auth.example.org/token?",
		"https://auth.example.org/" + strings.Repeat("a", maxRealmLength),
	} {
		if _, err := c.validateChallenge(badRealm, "registry.example.org", "repository:shop/api:pull"); err == nil {
			t.Fatalf("validateChallenge accepted unsafe realm %q", badRealm)
		}
	}
	u, err := c.validateChallenge("https://auth.example.org/token", "registry.example.org", "repository:shop/api:pull")
	if err != nil || u.Query().Get("scope") != "repository:shop/api:pull" || u.Query().Get("service") != "registry.example.org" {
		t.Fatalf("validateChallenge rejected valid realm: u=%v err=%v", u, err)
	}

	// 3. exchangeToken MUST bound c.tokens at maxTokenCacheEntries+1 (defKey + bounded cache) and bound c.inflight.
	release := make(chan struct{})
	var blockOnce sync.Once
	blockFirst := false
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/slow-") {
			<-release
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{"token":"tok-%s","expires_in":300}`, strings.TrimPrefix(r.URL.Path, "/"))
	}))
	defer srv.Close()

	cl, err := newClient(Source{
		Target:     v.Target{Namespace: "shop", App: "api"},
		Repository: strings.TrimPrefix(srv.URL, "http://") + "/shop/api",
		Interval:   60,
		PlainHTTP:  true,
	})
	if err != nil {
		t.Fatal(err)
	}
	cl.allowLoopback = true

	// Saturate cache past maxTokenCacheEntries -> map must stay bounded.
	for i := range maxTokenCacheEntries + 20 {
		if _, err := cl.exchangeToken(t.Context(), fmt.Sprintf("%s/tok-%d", srv.URL, i), "svc", "repository:shop/api:pull", ""); err != nil {
			t.Fatalf("exchangeToken %d failed: %v", i, err)
		}
	}
	cl.tokenMu.Lock()
	cacheLen := len(cl.tokens)
	cl.tokenMu.Unlock()
	if cacheLen > maxTokenCacheEntries+1 {
		t.Fatalf("token cache grew unbounded: %d > %d", cacheLen, maxTokenCacheEntries+1)
	}

	// Saturate inflight detached goroutines -> next distinct realm must be rejected immediately.
	var wg sync.WaitGroup
	for i := range maxConcurrentReads {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			_, _ = cl.exchangeToken(ctx, fmt.Sprintf("%s/slow-%d", srv.URL, idx), "svc", "repository:shop/api:pull", "")
		}(i)
	}
	// Wait until all maxConcurrentReads slots are inflight.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		cl.tokenMu.Lock()
		n := len(cl.inflight)
		cl.tokenMu.Unlock()
		if n >= maxConcurrentReads {
			blockOnce.Do(func() { blockFirst = true })
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if !blockFirst {
		close(release)
		wg.Wait()
		t.Fatal("failed to saturate inflight token exchanges")
	}
	if _, err := cl.exchangeToken(t.Context(), srv.URL+"/slow-overflow", "svc", "repository:shop/api:pull", ""); err == nil || !strings.Contains(err.Error(), "too many concurrent token exchanges") {
		close(release)
		wg.Wait()
		t.Fatalf("expected inflight cap error, got %v", err)
	}
	close(release)
	wg.Wait()

	// 4. Poller.Run cleanly exits and closes idle connections even when all clients are VerifyOnly.
	vo, err := newClient(Source{
		VerifyOnly: true,
		Target:     v.Target{Namespace: "shop", App: "api"},
		Repository: "registry.example.org/shop/api",
	})
	if err != nil {
		t.Fatal(err)
	}
	p := &Poller{clients: []*client{vo}, status: map[v.Target]Status{}}
	runCtx, cancel := context.WithCancel(t.Context())
	cancel()
	p.Run(runCtx, nil, nil)
}
