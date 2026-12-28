// Package telemetry owns the controller's optional OpenTelemetry pipeline.
// No exporter, background reader or network connection is created by default.
package telemetry

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlplog/otlploggrpc"
	"go.opentelemetry.io/otel/exporters/otlp/otlplog/otlploghttp"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetricgrpc"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetrichttp"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/log"
	sdklog "go.opentelemetry.io/otel/sdk/log"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

const scope = "agentcd/controller"

type Signals struct {
	tracer  trace.Tracer
	logger  log.Logger
	metrics *instruments
	stops   []func(context.Context) error
}

// The SDK reports exporter failures asynchronously. Never echo collector
// addresses, response bodies, certificates or header values to controller logs.
func RedactedErrors() otel.ErrorHandler {
	var last atomic.Int64
	return otel.ErrorHandlerFunc(func(error) {
		now, prev := time.Now().Unix(), last.Load()
		if now-prev >= 30 && last.CompareAndSwap(prev, now) {
			slog.Warn("OpenTelemetry SDK error; check OTLP connectivity and configuration")
		}
	})
}

func signalProtocol(signal string) (string, error) {
	if strings.EqualFold(os.Getenv("OTEL_SDK_DISABLED"), "true") {
		return "", nil
	}
	exporter := os.Getenv("OTEL_" + signal + "_EXPORTER")
	if exporter == "none" {
		return "", nil
	}
	prefix := "OTEL_EXPORTER_OTLP_"
	value := func(k string) string {
		if s := os.Getenv(prefix + signal + "_" + k); s != "" {
			return s
		}
		return os.Getenv(prefix + k)
	}
	endpoint := value("ENDPOINT")
	if endpoint == "" && exporter == "" {
		return "", nil
	}
	if exporter != "" && exporter != "otlp" {
		return "", fmt.Errorf("OTEL_%s_EXPORTER must be otlp or none", signal)
	}
	protocol := value("PROTOCOL")
	if protocol == "" {
		protocol = "http/protobuf"
	}
	if protocol != "http/protobuf" && protocol != "grpc" {
		return "", fmt.Errorf("invalid OTLP %s protocol", signal)
	}
	if endpoint != "" {
		u, err := url.Parse(endpoint)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || (protocol == "grpc" && u.Path != "" && u.Path != "/") {
			return "", fmt.Errorf("invalid OTLP %s endpoint, use an HTTP(S) URL without credentials or query", signal)
		}
	}
	return protocol, nil
}

// New uses SDK-managed batching, retries, headers, TLS, sampling and export
// intervals. A signal-specific endpoint alone only enables that signal.
func New(ctx context.Context, version, cluster, namespace, pod string) (*Signals, error) {
	mode := map[string]string{}
	for _, s := range []string{"TRACES", "METRICS", "LOGS"} {
		p, err := signalProtocol(s)
		if err != nil {
			return nil, err
		}
		if p != "" {
			mode[s] = p
		}
	}
	if len(mode) == 0 {
		return nil, nil
	}
	res, err := resource.New(ctx, resource.WithTelemetrySDK(),
		resource.WithAttributes(attribute.String("service.name", "agentcd"), attribute.String("service.instance.id", uuid.NewString())),
		resource.WithFromEnv(), resource.WithAttributes(
			attribute.String("service.version", version), attribute.String("k8s.cluster.name", cluster),
			attribute.String("k8s.namespace.name", namespace), attribute.String("k8s.pod.name", pod)))
	if err != nil {
		return nil, errors.New("invalid OpenTelemetry resource attributes")
	}
	t := new(Signals)
	fail := func(signal string) (*Signals, error) {
		t.Close()
		return nil, fmt.Errorf("could not initialize OTLP %s exporter", signal)
	}
	if p := mode["TRACES"]; p != "" {
		var exp sdktrace.SpanExporter
		if p == "grpc" {
			exp, err = otlptracegrpc.New(ctx)
		} else {
			exp, err = otlptracehttp.New(ctx)
		}
		if err != nil {
			return fail("traces")
		}
		tp := sdktrace.NewTracerProvider(sdktrace.WithResource(res), sdktrace.WithBatcher(exp))
		t.tracer = tp.Tracer(scope)
		t.stops = append(t.stops, tp.Shutdown)
	}
	if p := mode["METRICS"]; p != "" {
		var exp sdkmetric.Exporter
		if p == "grpc" {
			exp, err = otlpmetricgrpc.New(ctx)
		} else {
			exp, err = otlpmetrichttp.New(ctx)
		}
		if err != nil {
			return fail("metrics")
		}
		mp := sdkmetric.NewMeterProvider(sdkmetric.WithResource(res), sdkmetric.WithReader(sdkmetric.NewPeriodicReader(exp)))
		t.stops = append(t.stops, mp.Shutdown)
		t.metrics, err = newInstruments(mp.Meter(scope))
		if err != nil {
			return fail("metrics")
		}
	}
	if p := mode["LOGS"]; p != "" {
		var exp sdklog.Exporter
		if p == "grpc" {
			exp, err = otlploggrpc.New(ctx)
		} else {
			exp, err = otlploghttp.New(ctx)
		}
		if err != nil {
			return fail("logs")
		}
		lp := sdklog.NewLoggerProvider(sdklog.WithResource(res), sdklog.WithProcessor(sdklog.NewBatchProcessor(exp)))
		t.logger = lp.Logger(scope)
		t.stops = append(t.stops, lp.Shutdown)
	}
	return t, nil
}

// Close gives all three queues the same shutdown budget, even when an
// exporter is unavailable. It runs after the controller releases its Lease.
func (t *Signals) Close() {
	if t == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	var wg sync.WaitGroup
	for _, stop := range t.stops {
		wg.Go(func() {
			if err := stop(ctx); err != nil {
				slog.Warn("OpenTelemetry shutdown incomplete")
			}
		})
	}
	wg.Wait()
}
