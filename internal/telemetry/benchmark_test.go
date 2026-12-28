package telemetry

import (
	"net/http"
	"net/http/httptest"
	"testing"

	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
)

type successfulTransport struct{}

func (successfulTransport) RoundTrip(*http.Request) (*http.Response, error) {
	return &http.Response{StatusCode: 200, Body: http.NoBody}, nil
}

// Isolate the SDK's synchronous request-path work from network and batch export.
func BenchmarkRequestMetrics(b *testing.B) {
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(sdkmetric.NewManualReader()))
	defer mp.Shutdown(b.Context())
	metrics, err := newInstruments(mp.Meter(scope))
	if err != nil {
		b.Fatal(err)
	}
	t := &Signals{metrics: metrics}
	req := httptest.NewRequest("GET", "/v1/apps/shop/orders", nil)
	b.Run("Kubernetes", func(b *testing.B) {
		rt := t.Transport("kubernetes", successfulTransport{})
		b.ReportAllocs()
		for b.Loop() {
			resp, err := rt.RoundTrip(req)
			if err != nil || resp.StatusCode != 200 {
				b.Fatal(err)
			}
		}
	})
	b.Run("API", func(b *testing.B) {
		h := t.Handler("GET /v1/apps/{namespace}/{app}", func(http.ResponseWriter, *http.Request) {})
		w := httptest.NewRecorder()
		b.ReportAllocs()
		for b.Loop() {
			h(w, req)
		}
	})
}
