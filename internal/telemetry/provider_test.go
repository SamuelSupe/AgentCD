package telemetry

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	v "agentcd/api/v1alpha1"
	logpb "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	metricpb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	tracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	"google.golang.org/protobuf/proto"
)

// The SDK consumes standard environment variables directly. Do not send
// inherited headers to the fixture or let external sampling change its output.
func isolateOTEL(t *testing.T) {
	t.Helper()
	for _, entry := range os.Environ() {
		key, _, _ := strings.Cut(entry, "=")
		if strings.HasPrefix(key, "OTEL_") {
			t.Setenv(key, "")
		}
	}
}

func TestOTLPExport(t *testing.T) {
	isolateOTEL(t)
	// A fake Collector decodes the actual payload. Verify signal endpoints,
	// safe dimensions and correlation across a deferred operation.
	var mu sync.Mutex
	var spans tracepb.ExportTraceServiceRequest
	var logs logpb.ExportLogsServiceRequest
	var metrics metricpb.ExportMetricsServiceRequest
	collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "POST" || r.Header.Get("Content-Type") != "application/x-protobuf" || r.Header.Get("X-Test") != "collector-only" {
			t.Errorf("wrong OTLP transport on %s", r.URL.Path)
		}
		b, err := io.ReadAll(r.Body)
		if err != nil || bytes.Contains(b, []byte("sensitive")) || bytes.Contains(b, []byte("collector-only")) {
			t.Error("invalid or unsanitized telemetry")
		}
		mu.Lock()
		defer mu.Unlock()
		var msg proto.Message
		switch r.URL.Path {
		case "/ingest/v1/traces":
			msg = &spans
		case "/ingest/v1/logs":
			msg = &logs
		case "/custom-metrics":
			msg = &metrics
		default:
			t.Errorf("unexpected endpoint %s", r.URL.Path)
			w.WriteHeader(404)
			return
		}
		if err = (proto.UnmarshalOptions{Merge: true}).Unmarshal(b, msg); err != nil {
			t.Error(err)
		}
		w.Header().Set("Content-Type", "application/x-protobuf")
	}))
	defer collector.Close()
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", collector.URL+"/ingest")
	t.Setenv("OTEL_EXPORTER_OTLP_METRICS_ENDPOINT", collector.URL+"/custom-metrics")
	t.Setenv("OTEL_EXPORTER_OTLP_HEADERS", "x-test=collector-only")
	t.Setenv("OTEL_SERVICE_NAME", "cd-test")
	t.Setenv("OTEL_RESOURCE_ATTRIBUTES", "deployment.environment.name=test")
	t.Setenv("OTEL_TRACES_SAMPLER", "always_on")
	ctx := context.Background()
	p, err := New(ctx, "v-test", "local", "ns", "pod-a")
	if err != nil {
		t.Fatal(err)
	}
	p.Controller(ctx, true)
	recoverCtx, end := p.Recovery(ctx)
	end(nil)
	p.Queues(recoverCtx, 3, 1, 2, 4, 1)
	var saved string
	handler := p.Handler("POST /v1/apps/{app}", func(w http.ResponseWriter, r *http.Request) {
		cmd, finish := p.Command(r.Context(), "submit")
		saved = p.Parent(cmd)
		finish(v.Response{RunID: "run-01"}, nil)
		w.WriteHeader(202)
	})
	r := httptest.NewRequest("POST", "/v1/apps/sensitive?input=sensitive", strings.NewReader("sensitive"))
	r.Header.Set("Authorization", "Bearer sensitive")
	r.Header.Set("Baggage", "e=sensitive")
	r.Header.Set("traceparent", "00-11111111111111111111111111111111-2222222222222222-01")
	handler(httptest.NewRecorder(), r)
	wctx, stop := p.Operation(p.Resume(ctx, saved), "run-01", "deploy", false)
	now := time.Now()
	p.Committed(wctx, nil, &v.Run{ID: "run-01", Created: now.Add(-time.Second), EndedAt: &now, State: v.Completed, Target: v.Target{App: "sensitive"}})
	stop(v.Succeeded)
	p.Close()
	mu.Lock()
	defer mu.Unlock()
	if len(spans.ResourceSpans) == 0 || len(logs.ResourceLogs) == 0 || len(metrics.ResourceMetrics) == 0 {
		t.Fatal("missing telemetry after shutdown")
	}
	var commandID, opParent []byte
	for _, rs := range spans.ResourceSpans {
		res := map[string]string{}
		for _, a := range rs.Resource.Attributes {
			res[a.Key] = a.Value.GetStringValue()
		}
		if res["service.name"] != "cd-test" || res["service.version"] != "v-test" || res["k8s.cluster.name"] != "local" || res["service.instance.id"] == "" || res["deployment.environment.name"] != "test" {
			t.Errorf("resource identity missing %v", res)
		}
		for _, ss := range rs.ScopeSpans {
			for _, s := range ss.Spans {
				if s.Name == "agentcd.command" {
					commandID = s.SpanId
				}
				if s.Name == "agentcd.operation deploy" {
					opParent = s.ParentSpanId
				}
				if s.Name != "agentcd.controller.recovery" && !bytes.Equal(s.TraceId, bytes.Repeat([]byte{0x11}, 16)) {
					t.Errorf("lost incoming trace %s", s.Name)
				}
			}
		}
	}
	if len(opParent) == 0 || !bytes.Equal(commandID, opParent) {
		t.Error("worker lost the admission parent")
	}
	found := false
	for _, rl := range logs.ResourceLogs {
		for _, sl := range rl.ScopeLogs {
			for _, rec := range sl.LogRecords {
				if rec.EventName == "agentcd.command" && len(rec.SpanId) > 0 && bytes.Equal(rec.SpanId, commandID) {
					found = true
				}
			}
		}
	}
	if !found {
		t.Error("missing correlated command log")
	}
	names := map[string]bool{}
	for _, rm := range metrics.ResourceMetrics {
		for _, sm := range rm.ScopeMetrics {
			for _, m := range sm.Metrics {
				names[m.Name] = true
				if bytes.Contains([]byte(m.String()), []byte("run-01")) {
					t.Error("run ID exposed as a metric dimension")
				}
			}
		}
	}
	for _, name := range []string{"controller.leader", "api.requests", "commands", "controller.queue.depth", "operation.duration", "run.duration", "go.goroutines"} {
		if !names["agentcd."+name] {
			t.Errorf("missing %s", name)
		}
	}
}

func TestSelectiveExport(t *testing.T) {
	isolateOTEL(t)
	if p, err := New(t.Context(), "", "", "", ""); p != nil || err != nil {
		t.Fatalf("must be off by default: %v", err)
	}
	t.Setenv("OTEL_EXPORTER_OTLP_LOGS_ENDPOINT", "https://localhost:4318/v1/logs")
	if p, _ := signalProtocol("LOGS"); p != "http/protobuf" {
		t.Error(p)
	}
	if p, _ := signalProtocol("TRACES"); p != "" {
		t.Error("unexpected trace export")
	}
	t.Setenv("OTEL_EXPORTER_OTLP_LOGS_PROTOCOL", "grpc")
	if _, err := signalProtocol("LOGS"); err == nil {
		t.Error("gRPC path accepted")
	}
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "https://localhost:4317")
	t.Setenv("OTEL_EXPORTER_OTLP_PROTOCOL", "grpc")
	t.Setenv("OTEL_METRICS_EXPORTER", "none")
	if p, err := signalProtocol("METRICS"); p != "" || err != nil {
		t.Fatal("disabled metrics exporter inherited the common endpoint", err)
	}
	if p, err := signalProtocol("TRACES"); p != "grpc" || err != nil {
		t.Fatal("traces did not inherit the common protocol", err)
	}
	t.Setenv("OTEL_SDK_DISABLED", "true")
	if p, err := New(t.Context(), "", "", "", ""); p != nil || err != nil {
		t.Fatal("disabled SDK started")
	}
}
