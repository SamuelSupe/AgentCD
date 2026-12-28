package telemetry

import (
	"bytes"
	"maps"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/exemplar"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

type metricsTransport struct{}

func (metricsTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	code := http.StatusCreated
	if r.Method != "POST" {
		code = http.StatusForbidden
	}
	return &http.Response{StatusCode: code, Body: http.NoBody}, nil
}

func TestRequestMetricDimensions(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader), sdkmetric.WithExemplarFilter(exemplar.TraceBasedFilter))
	defer mp.Shutdown(t.Context())
	inst, err := newInstruments(mp.Meter(scope))
	if err != nil {
		t.Fatal(err)
	}
	signals := &Signals{metrics: inst}
	h := signals.Handler("GET /apps/{app}", func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/apps/first":
			w.WriteHeader(202)
			w.WriteHeader(502)
		case "/apps/implicit":
			w.Write([]byte("ok"))
			w.WriteHeader(503)
		case "/apps/hints":
			w.WriteHeader(103)
			w.WriteHeader(204)
		default:
			w.WriteHeader(409)
		}
	})
	rt := signals.Transport("kubernetes", metricsTransport{})
	var group sync.WaitGroup
	const count = 12
	for range count {
		group.Go(func() {
			for _, path := range []string{"first", "implicit", "hints", "conflict"} {
				req := httptest.NewRequest("GET", "/apps/"+path, nil)
				if path == "first" {
					req.Header.Set("traceparent", "00-11111111111111111111111111111111-2222222222222222-01")
				}
				h(httptest.NewRecorder(), req)
			}
			for _, method := range []string{"POST", "UNKNOWN"} {
				_, err := rt.RoundTrip(httptest.NewRequest(method, "/secret", nil))
				if err != nil {
					t.Error(err)
				}
			}
		})
	}
	group.Wait()
	var rm metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &rm); err != nil {
		t.Fatal(err)
	}
	type key struct {
		method, dimension string
		status            int64
	}
	got := map[key]int64{}
	linked := false
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			var attr attribute.Key
			switch m.Name {
			case "agentcd.api.requests":
				attr = "http.route"
			case "agentcd.client.requests":
				attr = "component"
			default:
				continue
			}
			for _, dp := range m.Data.(metricdata.Sum[int64]).DataPoints {
				if dp.Attributes.Len() != 3 {
					t.Fatal("unexpected request labels", dp.Attributes)
				}
				method, _ := dp.Attributes.Value("http.request.method")
				dim, _ := dp.Attributes.Value(attr)
				status, _ := dp.Attributes.Value("http.response.status_code")
				got[key{method.AsString(), dim.AsString(), status.AsInt64()}] += dp.Value
				if status.AsInt64() == 202 {
					for _, ex := range dp.Exemplars {
						if bytes.Equal(ex.TraceID, bytes.Repeat([]byte{0x11}, 16)) && bytes.Equal(ex.SpanID, bytes.Repeat([]byte{0x22}, 8)) {
							linked = true
						}
					}
				}
			}
		}
	}
	want := map[key]int64{
		{"GET", "/apps/{app}", 202}: count, {"GET", "/apps/{app}", 200}: count,
		{"GET", "/apps/{app}", 204}: count, {"GET", "/apps/{app}", 409}: count,
		{"POST", "kubernetes", 201}: count, {"_OTHER", "kubernetes", 403}: count,
	}
	if !linked {
		t.Error("metrics-only collection lost the sampled upstream trace")
	}
	if !maps.Equal(got, want) {
		t.Fatalf("wrong status or request dimensions: %v", got)
	}
}

func TestMaintenanceSignals(t *testing.T) {
	ctx := t.Context()
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	defer mp.Shutdown(ctx)
	inst, err := newInstruments(mp.Meter(scope))
	if err != nil {
		t.Fatal(err)
	}
	s := &Signals{metrics: inst}
	s.Published(ctx, 7)
	s.Removed(ctx, "workflowruns")
	s.Patrol(ctx, "approval", "Drifted")
	s.Sweep(ctx, time.Now().Add(-time.Second), false)
	var out metricdata.ResourceMetrics
	if err = reader.Collect(ctx, &out); err != nil {
		t.Fatal(err)
	}
	got := map[string]int64{}
	for _, group := range out.ScopeMetrics {
		for _, m := range group.Metrics {
			switch m.Name {
			case "agentcd.events.published", "agentcd.retention.removed", "agentcd.patrol.checks":
				points := m.Data.(metricdata.Sum[int64]).DataPoints
				if len(points) != 1 {
					t.Fatal(m.Name, points)
				}
				got[m.Name] = points[0].Value
				want := map[string]int{"agentcd.events.published": 0, "agentcd.retention.removed": 1, "agentcd.patrol.checks": 2}
				if points[0].Attributes.Len() != want[m.Name] {
					t.Fatal(m.Name, points[0].Attributes)
				}
			case "agentcd.retention.sweep.duration":
				p := m.Data.(metricdata.Histogram[float64]).DataPoints[0]
				success, ok := p.Attributes.Value("success")
				if !ok || success.AsBool() || p.Sum < 1 || m.Unit != "s" {
					t.Fatal(p)
				}
				got[m.Name] = int64(p.Count)
			}
		}
	}
	if !maps.Equal(got, map[string]int64{
		"agentcd.events.published": 7, "agentcd.retention.removed": 1, "agentcd.patrol.checks": 1, "agentcd.retention.sweep.duration": 1,
	}) {
		t.Fatal(got)
	}
}
