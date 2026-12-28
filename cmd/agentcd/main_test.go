package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	authentication "k8s.io/api/authentication/v1"
	"k8s.io/client-go/rest"
)

func TestSec04TokenReviewDoesNotConsumeLeaseFencing(t *testing.T) {
	var leaseGets, tokenReviews atomic.Int32
	apiServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.Contains(r.URL.Path, "/leases"):
			leaseGets.Add(1)
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"kind":"Status","apiVersion":"v1","status":"Failure","reason":"NotFound","code":404}`))
		case strings.Contains(r.URL.Path, "/tokenreviews"):
			tokenReviews.Add(1)
			_ = json.NewEncoder(w).Encode(authentication.TokenReview{
				Status: authentication.TokenReviewStatus{
					Authenticated: true,
					User:          authentication.UserInfo{Username: "agent-a"},
					Audiences:     []string{"agentcd"},
				},
			})
		default:
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{}`))
		}
	}))
	defer apiServer.Close()

	cfg := &rest.Config{Host: apiServer.URL, QPS: 100, Burst: 200, Timeout: 5 * time.Second}
	opts := serverOptions{ns: "agentcd", cluster: "local", audience: "agentcd", maintenance: time.Hour, retention: time.Hour, interval: 100 * time.Millisecond}
	svc, err := newService(cfg, nil, "pod-a", opts)
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for range 25 {
		wg.Go(func() {
			who, err := svc.api.Auth(t.Context(), "valid-token")
			if err != nil || who != "agent-a" {
				t.Errorf("auth failed: who=%q err=%v", who, err)
			}
		})
	}
	wg.Wait()
	if got := tokenReviews.Load(); got != 25 {
		t.Fatalf("expected 25 TokenReviews, got %d", got)
	}
	if got := leaseGets.Load(); got != 0 {
		t.Fatalf("SEC-04 regression: TokenReview triggered %d Lease.Get calls (want 0)", got)
	}
}
