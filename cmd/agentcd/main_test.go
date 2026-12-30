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

	v "agentcd/api/v1alpha1"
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

func TestHumanPolicyFlagsWireTokenReviewGroupsAndExcludeSA(t *testing.T) {
	apiServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if !strings.Contains(r.URL.Path, "/tokenreviews") {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{}`))
			return
		}
		var tr authentication.TokenReview
		_ = json.NewDecoder(r.Body).Decode(&tr)
		var user authentication.UserInfo
		switch tr.Spec.Token {
		case "tok-oidc":
			user = authentication.UserInfo{Username: "oidc:alice@example.com", Groups: []string{"system:authenticated"}}
		case "tok-group":
			user = authentication.UserInfo{Username: "bob@example.com", Groups: []string{"platform-dba"}}
		case "tok-sa":
			user = authentication.UserInfo{Username: "system:serviceaccount:ops:copilot", Groups: []string{"platform-dba", "system:serviceaccounts"}}
		case "tok-anon-mixed":
			user = authentication.UserInfo{Username: "System:Anonymous", Groups: []string{"platform-dba"}}
		case "tok-sa-group":
			user = authentication.UserInfo{Username: "oidc:spoof", Groups: []string{"platform-dba", "system:serviceaccounts:ops"}}
		}
		_ = json.NewEncoder(w).Encode(authentication.TokenReview{
			Status: authentication.TokenReviewStatus{
				Authenticated: user.Username != "",
				User:          user,
				Audiences:     []string{"agentcd"},
			},
		})
	}))
	defer apiServer.Close()

	cfg := &rest.Config{Host: apiServer.URL, QPS: 100, Burst: 200, Timeout: 5 * time.Second, ContentConfig: rest.ContentConfig{ContentType: "application/json"}}
	opts := serverOptions{
		ns: "agentcd", cluster: "local", audience: "agentcd",
		humanPrefixes: "oidc:,system:", humanGroups: "platform-dba",
		maintenance: time.Hour, retention: time.Hour, interval: 100 * time.Millisecond,
	}
	svc, err := newService(cfg, nil, "pod-a", opts)
	if err != nil {
		t.Fatal(err)
	}
	if !svc.api.Engine.Human.IsHuman("oidc:alice@example.com", nil) || svc.api.Engine.Human.IsHuman("system:serviceaccount:ops:copilot", []string{"platform-dba"}) {
		t.Fatalf("Engine.Human not wired properly: %+v", svc.api.Engine.Human)
	}
	p1, err := svc.api.AuthPrincipal(t.Context(), "tok-oidc")
	if err != nil || !p1.IsHuman || p1.PrincipalClass != v.PrincipalClassHuman {
		t.Fatalf("OIDC user not classified human: %+v %v", p1, err)
	}
	p2, err := svc.api.AuthPrincipal(t.Context(), "tok-group")
	if err != nil || !p2.IsHuman || p2.PrincipalClass != v.PrincipalClassHuman {
		t.Fatalf("Group user not classified human: %+v %v", p2, err)
	}
	p3, err := svc.api.AuthPrincipal(t.Context(), "tok-sa")
	if err != nil || p3.IsHuman || p3.PrincipalClass != v.PrincipalClassServiceAccount {
		t.Fatalf("SECURITY VIOLATION: ServiceAccount classified as human: %+v %v", p3, err)
	}
	if _, err := svc.api.AuthPrincipal(t.Context(), "tok-anon-mixed"); err == nil {
		t.Fatal("SECURITY VIOLATION: mixed-case System:Anonymous authenticated")
	}
	p4, err := svc.api.AuthPrincipal(t.Context(), "tok-sa-group")
	if err != nil || p4.IsHuman || p4.PrincipalClass != v.PrincipalClassServiceAccount {
		t.Fatalf("SECURITY VIOLATION: caller in system:serviceaccounts group classified as human: %+v %v", p4, err)
	}
}
