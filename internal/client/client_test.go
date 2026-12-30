package client

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/contract"
)

func TestJournalPrecedesDispatchAndSurvivesLostResponse(t *testing.T) {
	for _, tc := range []struct{ code, body string }{
		{"INVALID_RESPONSE", "{"},
		{"INVALID_RESPONSE", "{}"},
		{"INVALID_RESPONSE", `{"requestId":"other","runId":"different","expiresAt":"2027-01-01T00:00:00Z","replayed":true,"commandState":"Pending"}`},
		{"TRANSPORT_ERROR", ""},
	} {
		t.Run(tc.code, func(t *testing.T) { testLostReply(t, tc.code, tc.body) })
	}
}

func testLostReply(t *testing.T, code, body string) {
	t.Helper()
	dir := t.TempDir()
	token := filepath.Join(dir, "token")
	if err := os.WriteFile(token, []byte("test-identity"), 0600); err != nil {
		t.Fatal(err)
	}
	var sent atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/whoami" {
			who := contract.Identity{Cluster: "local", Subject: r.Header.Get("Authorization")}
			if sent.Load() == 0 {
				who.RequestIDTag = "dr1234-"
			}
			_ = json.NewEncoder(w).Encode(who)
			return
		}
		if r.URL.Path != "/v1/operations" {
			t.Errorf("unexpected endpoint %s", r.URL.Path)
			return
		}
		files, err := filepath.Glob(filepath.Join(dir, "state", "*", "*.json"))
		if err != nil || len(files) != 1 {
			t.Error("journal missing at dispatch")
			return
		}
		data, err := os.ReadFile(files[0])
		if err != nil || strings.Contains(string(data), "test-identity") || strings.Contains(string(data), "no-journal-payload") {
			t.Error("journal contains a credential or command body")
			return
		}
		var entry JournalEntry
		if err = json.Unmarshal(data, &entry); err != nil || entry.ID != r.Header.Get("Idempotency-Key") || !strings.Contains(entry.ID, "Z-dr1234-") {
			t.Error("request ID not journaled before send")
			return
		}
		fi, _ := os.Stat(files[0])
		if fi.Mode().Perm() != 0600 {
			t.Error("journal entry must be private")
		}
		if sent.Add(1) == 1 {
			if code == "TRANSPORT_ERROR" {
				// The identity lookup warmed the connection. Lose the reply only
				// after the server has received the entire mutation.
				if _, err := io.Copy(io.Discard, r.Body); err != nil {
					t.Error(err)
					return
				}
				conn, _, err := w.(http.Hijacker).Hijack()
				if err != nil {
					t.Error(err)
					return
				}
				conn.Close()
				return
			}
			w.WriteHeader(202)
			_, _ = w.Write([]byte(body))
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"requestId": entry.ID, "replayed": true, "runId": "run-replayed", "commandState": "Pending", "expiresAt": time.Now().UTC()})
	}))
	defer server.Close()
	cfg := Config{Server: server.URL, TokenFile: token, StateDir: filepath.Join(dir, "state")}
	c, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	op, _ := contract.Lookup("operation_submit")
	args := contract.Args{Input: v.Input{Target: &v.Target{App: "orders", Namespace: "shop"}, Action: &v.Action{Type: "config", Name: "orders-config", Data: map[string]string{"private": "no-journal-payload"}}}}
	_, err = c.Call(t.Context(), op, args)
	var fault *v.Error
	if !errors.As(err, &fault) || fault.RequestID == "" || fault.Code != code || sent.Load() != 1 {
		t.Fatalf("expected one write and a recoverable %s, writes=%d err=%v", code, sent.Load(), err)
	}
	c, err = New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	page, err := c.journalPage(t.Context(), "", 0)
	entries := page.Items
	if err != nil || len(entries) != 1 || entries[0].ID != fault.RequestID {
		t.Fatal("session recovery failed")
	}
	args.RequestID = entries[0].ID
	if _, err = c.Call(t.Context(), op, args); err != nil || sent.Load() != 2 {
		t.Fatal("explicit replay failed", err)
	}
	if err = os.WriteFile(token, []byte("new-identity"), 0600); err != nil {
		t.Fatal(err)
	}
	other, err := c.journalPage(t.Context(), "", 0)
	if err != nil || len(other.Items) != 0 {
		t.Fatal("identity change exposed another subject's journal")
	}
}

func TestUnwritableJournalPreventsSubmission(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "occupied")
	if err := os.WriteFile(path, []byte("testing"), 0600); err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "GET" {
			t.Error("a mutation was sent before local durability")
		}
		_ = json.NewEncoder(w).Encode(contract.Identity{Subject: "test", Cluster: "local"})
	}))
	defer server.Close()
	c, err := New(Config{Server: server.URL, TokenFile: path, StateDir: path})
	if err != nil {
		t.Fatal(err)
	}
	op, _ := contract.Lookup("operation_submit")
	args := contract.Args{Input: v.Input{Target: &v.Target{Namespace: "shop", App: "orders"}, Action: &v.Action{Type: "restart", Name: "orders"}}}
	if _, err = c.Call(t.Context(), op, args); err == nil {
		t.Fatal("expected journal error")
	}
}

func TestJournalPagesIsolateDamageAndRotateOnlyOwnedEntries(t *testing.T) {
	who := contract.Identity{Subject: "agent", Cluster: "test"}
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _ = json.NewEncoder(w).Encode(who) }))
	defer s.Close()
	dir := t.TempDir()
	token := filepath.Join(dir, "token")
	if err := os.WriteFile(token, []byte("agent"), 0600); err != nil {
		t.Fatal(err)
	}
	c, err := New(Config{Server: s.URL, StateDir: dir, TokenFile: token})
	if err != nil {
		t.Fatal(err)
	}
	root := c.directory(who)
	for _, id := range []string{"first", "second", "expired"} {
		if err = c.save(who, id, v.Hash(id), "release_submit"); err != nil {
			t.Fatal(err)
		}
	}
	corrupt := filepath.Join(root, strings.Repeat("0", 64)+".json")
	if err = os.WriteFile(corrupt, []byte("{"), 0600); err != nil {
		t.Fatal(err)
	}
	old := time.Now().Add(-journalTTL - time.Hour)
	expired := filepath.Join(root, v.Hash("expired."+v.Hash("expired"))+".json")
	data, err := os.ReadFile(expired)
	if err != nil {
		t.Fatal(err)
	}
	var entry JournalEntry
	if err = json.Unmarshal(data, &entry); err != nil {
		t.Fatal(err)
	}
	entry.Created = old
	data, _ = json.Marshal(entry)
	if err = os.WriteFile(expired, data, 0600); err != nil {
		t.Fatal(err)
	}
	for _, file := range []string{expired, corrupt, filepath.Join(root, ".rotation")} {
		if err = os.Chtimes(file, old, old); err != nil {
			t.Fatal(err)
		}
	}
	if err = c.save(who, "first", v.Hash("first"), "release_submit"); err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	skipped := 0
	for after := ""; ; {
		page, err := c.journalPage(t.Context(), after, 1)
		if err != nil || len(page.Items) > 1 {
			t.Fatal(page, err)
		}
		for _, item := range page.Items {
			if seen[item.ID] {
				t.Fatal("duplicate journal item", item)
			}
			seen[item.ID] = true
		}
		skipped += page.Skipped
		if page.Next == "" {
			break
		}
		after = page.Next
	}
	if skipped != 1 || len(seen) != 2 || !seen["first"] || !seen["second"] {
		t.Fatalf("invalid rotation %+v skipped %d", seen, skipped)
	}
}

func TestClientRejectsNegativeTimeoutAndPreservesServerRequestID(t *testing.T) {
	dir := t.TempDir()
	token := filepath.Join(dir, "token")
	if err := os.WriteFile(token, []byte("tok"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := New(Config{Server: "http://127.0.0.1:8443", TokenFile: token, StateDir: dir, Timeout: -time.Second}); err == nil {
		t.Fatal("New accepted negative Timeout")
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusNotFound)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"error": v.Error{Status: 404, Code: "NOT_FOUND", Message: "missing", RequestID: "srv-req-123"},
		})
	}))
	defer srv.Close()
	c, err := New(Config{Server: srv.URL, TokenFile: token, StateDir: dir})
	if err != nil {
		t.Fatal(err)
	}
	op, ok := contract.Lookup("app_list")
	if !ok {
		t.Fatal("app_list lookup failed")
	}
	_, err = c.Call(t.Context(), op, contract.Args{})
	fault, ok := errors.AsType[*v.Error](err)
	if !ok || fault.RequestID != "srv-req-123" {
		t.Fatalf("expected server RequestID srv-req-123 to be preserved, got %#v", err)
	}
}

func TestBundleAndHumanGovernanceClientCallsAndMCPRole(t *testing.T) {
	dir := t.TempDir()
	token := filepath.Join(dir, "token")
	if err := os.WriteFile(token, []byte("copilot-tok"), 0600); err != nil {
		t.Fatal(err)
	}
	var gotPlanQuery, gotAssessBody, gotOpPropBody, gotBundleSubmitBody string
	digest := strings.Repeat("a", 64)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		body, _ := io.ReadAll(r.Body)
		switch r.URL.Path {
		case "/v1/whoami":
			_ = json.NewEncoder(w).Encode(contract.Identity{
				Cluster: "prod", Subject: "system:serviceaccount:shop:copilot",
				RequestIDTag: "cp1-", IsHuman: false, PrincipalClass: v.PrincipalClassServiceAccount,
				Extensions: []string{"bundle_list", "bundle_inspect", "bundle_plan", "bundle_register", "bundle_submit", "bundle_adopt", "bundle_repair", "bundle_rollback"},
			})
		case "/v1/bundles/shop/infra/plan":
			gotPlanQuery = r.URL.RawQuery
			_ = json.NewEncoder(w).Encode(map[string]any{
				"target":  map[string]string{"namespace": "shop", "app": "infra"},
				"allowed": true, "previewDigest": digest, "diffs": []any{}, "findings": []any{},
			})
		case "/v1/bundles/apply":
			gotBundleSubmitBody = string(body)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"requestId": r.Header.Get("Idempotency-Key"), "runId": "run-bundle-1",
				"expiresAt": time.Now().UTC(), "replayed": false, "commandState": "Pending",
			})
		case "/v1/bundles/adopt":
			if r.Header.Get("Idempotency-Key") != "" {
				t.Errorf("bundle_adopt preview must not send Idempotency-Key")
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"target":  map[string]string{"namespace": "shop", "app": "infra"},
				"allowed": true, "previewDigest": digest, "diffs": []any{}, "findings": []any{},
			})
		case "/v1/approvals":
			gotOpPropBody = string(body)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"requestId": r.Header.Get("Idempotency-Key"), "runId": "run-prop-op",
				"expiresAt": time.Now().UTC(), "replayed": false, "commandState": "Pending",
			})
		case "/v1/runs/run-sts-1/reviews":
			gotAssessBody = string(body)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"requestId": r.Header.Get("Idempotency-Key"), "runId": "run-sts-1",
				"expiresAt": time.Now().UTC(), "replayed": false, "commandState": "Pending",
			})
		default:
			t.Errorf("unexpected HTTP %s %s", r.Method, r.URL.Path)
			w.WriteHeader(404)
		}
	}))
	defer srv.Close()

	c, err := New(Config{Server: srv.URL, TokenFile: token, StateDir: filepath.Join(dir, "state")})
	if err != nil {
		t.Fatal(err)
	}

	// 1. bundle_plan forwards ?bundleVersion=... query param.
	planOp, ok := contract.Lookup("bundle_plan")
	if !ok {
		t.Fatal("bundle_plan lookup failed")
	}
	if _, err := c.Call(t.Context(), planOp, contract.Args{
		Namespace: "shop", App: "infra", Input: v.Input{BundleVersion: "v1.2.0"},
	}); err != nil {
		t.Fatalf("bundle_plan failed: %v", err)
	}
	if gotPlanQuery != "bundleVersion=v1.2.0" {
		t.Fatalf("bundle_plan query=%q, want bundleVersion=v1.2.0", gotPlanQuery)
	}

	// 2. bundle_adopt mode=preview does not journal or attach Idempotency-Key.
	adoptOp, _ := contract.Lookup("bundle_adopt")
	if _, err := c.Call(t.Context(), adoptOp, contract.Args{
		Input: v.Input{Target: &v.Target{Namespace: "shop", App: "infra"}, Mode: "preview", BundleVersion: "v1.2.0"},
	}); err != nil {
		t.Fatalf("bundle_adopt preview failed: %v", err)
	}

	// 3. bundle_submit with prune=true journals and posts JSON body.
	submitOp, _ := contract.Lookup("bundle_submit")
	if _, err := c.Call(t.Context(), submitOp, contract.Args{
		Input: v.Input{Target: &v.Target{Namespace: "shop", App: "infra"}, BundleVersion: "v1.2.0", PreviewDigest: digest, Prune: true, ApprovalDigest: digest},
	}); err != nil {
		t.Fatalf("bundle_submit failed: %v", err)
	}
	if !strings.Contains(gotBundleSubmitBody, `"prune":true`) || !strings.Contains(gotBundleSubmitBody, `"bundleVersion":"v1.2.0"`) {
		t.Fatalf("unexpected bundle_submit payload: %s", gotBundleSubmitBody)
	}

	// 4. approval_request mode=operation with operationTemplate.
	propOp, _ := contract.Lookup("approval_request")
	if _, err := c.Call(t.Context(), propOp, contract.Args{
		Input: v.Input{
			Target:            &v.Target{Namespace: "data", App: "redis"},
			Mode:              "operation",
			OperationTemplate: "redis-stepdown",
			Reason:            "step down primary before partition 0",
			EvidenceRefs:      []string{"prom/redis-quorum-ok"},
		},
	}); err != nil {
		t.Fatalf("approval_request mode=operation failed: %v", err)
	}
	if !strings.Contains(gotOpPropBody, `"mode":"operation"`) || !strings.Contains(gotOpPropBody, `"operationTemplate":"redis-stepdown"`) {
		t.Fatalf("unexpected approval_request payload: %s", gotOpPropBody)
	}

	// 5. run_review mode=assess with recommendation & summary.
	revOp, _ := contract.Lookup("run_review")
	if _, err := c.Call(t.Context(), revOp, contract.Args{
		Input: v.Input{
			RunID:          "run-sts-1",
			BaseRevision:   2,
			Epoch:          4,
			StepID:         "reviewPartition-2",
			Iteration:      1,
			Mode:           "assess",
			Recommendation: v.RecommendationProceed,
			Summary:        "replication lag < 1ms across all replicas",
			Reason:         "advisory telemetry check",
			EvidenceRefs:   []string{"prom/redis-lag"},
		},
	}); err != nil {
		t.Fatalf("run_review mode=assess failed: %v", err)
	}
	if !strings.Contains(gotAssessBody, `"mode":"assess"`) || !strings.Contains(gotAssessBody, `"recommendation":"proceed"`) {
		t.Fatalf("unexpected run_review payload: %s", gotAssessBody)
	}

	// 6. MCP --roles bundle constructs cleanly and includes the bundle role catalog.
	if _, err := c.MCP("test", "bundle"); err != nil {
		t.Fatalf("MCP(--roles bundle) failed: %v", err)
	}
}
