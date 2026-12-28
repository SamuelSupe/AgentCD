package client

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	v "agentcd/api/v1alpha1"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func TestRecoveringLeaderRetriesReadsOnly(t *testing.T) {
	var reads, writes atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			writes.Add(1)
		} else if reads.Add(1) > 1 {
			io.WriteString(w, `{"cluster":"test","subject":"agent"}`)
			return
		}
		w.WriteHeader(http.StatusServiceUnavailable)
		io.WriteString(w, `{"error":{"code":"RECOVERING","status":503}}`)
	}))
	defer server.Close()
	c, err := New(Config{Server: server.URL, TokenFile: "test", Timeout: 3 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	who, err := c.identity(t.Context(), "agent")
	if err != nil || who.Cluster != "test" || reads.Load() != 2 {
		t.Fatal(who, err, reads.Load())
	}
	_, err = c.send(t.Context(), "agent", "POST", "/v1/runs", "original", []byte("{}"))
	var fault *v.Error
	if !errors.As(err, &fault) || fault.Code != "RECOVERING" || writes.Load() != 1 {
		t.Fatal(err, writes.Load())
	}
}

func TestClientRejectsIncompleteOrNonObjectResponses(t *testing.T) {
	for _, tc := range []struct{ name, body string }{
		{"nil", "null"},
		{"array", "[]"},
		{"invalid-padding", "{}\u00a0"},
		{"over-limit", `{}` + strings.Repeat(" ", (4<<20)-2) + "x"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.WriteString(w, tc.body)
			}))
			defer server.Close()
			c, err := New(Config{Server: server.URL, TokenFile: "test"})
			if err != nil {
				t.Fatal(err)
			}
			_, err = c.send(t.Context(), "agent", "GET", "/v1/apps", "", nil)
			var fault *v.Error
			if !errors.As(err, &fault) || fault.Code != "INVALID_RESPONSE" {
				t.Fatal(err)
			}
		})
	}
}

func TestPreviewAcceptsCompleteResponseAtLimit(t *testing.T) {
	body := "{\"allowed\":true}"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Content-Type") != "application/json" || r.Header.Get("Idempotency-Key") != "" {
			t.Error("preview needs a JSON body without a mutation key")
		}
		_, _ = io.WriteString(w, body+strings.Repeat(" ", (4<<20)-len(body)))
	}))
	defer server.Close()
	c, err := New(Config{Server: server.URL, TokenFile: "test"})
	if err != nil {
		t.Fatal(err)
	}
	data, err := c.send(t.Context(), "agent", "POST", "/v1/releases/preview", "", []byte("{}"))
	if err != nil || string(data) != body {
		t.Fatalf("response size %d, err %v", len(data), err)
	}
}

func TestMCPWirePreservesControlEpoch(t *testing.T) {
	const epoch int64 = 9007199254740993
	response := json.RawMessage(`{"runId":"run-example","controlEpoch":9007199254740993}`)
	encoded, err := json.Marshal(toolResult(response, nil))
	if err != nil {
		t.Fatal(err)
	}
	var message struct {
		Structured struct {
			Epoch int64 `json:"controlEpoch"`
		} `json:"structuredContent"`
		Content []mcp.TextContent `json:"content"`
	}
	if err = json.Unmarshal(encoded, &message); err != nil {
		t.Fatal(err)
	}
	if message.Structured.Epoch != epoch || len(message.Content) != 1 || message.Content[0].Text != string(response) {
		t.Fatalf("text and structured content disagree: %s", encoded)
	}
}

func BenchmarkMCPResult(b *testing.B) {
	body := json.RawMessage(`{"steps":[` + strings.Repeat(`{"stepId":"check","result":{"ready":true,"replicas":3,"latency":1.75}},`, 128) + `{"stepId":"end"}]}`)
	b.ReportAllocs()
	for b.Loop() {
		out, err := json.Marshal(toolResult(body, nil))
		if err != nil || len(out) < len(body)*2 {
			b.Fatal(err)
		}
	}
}
