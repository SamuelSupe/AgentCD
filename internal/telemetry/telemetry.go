// Package telemetry owns the controller's optional OpenTelemetry pipeline.
// No exporter, background reader or network connection is created by default.
package telemetry

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"runtime/metrics"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	v "agentcd/api/v1alpha1"
	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/exporters/otlp/otlplog/otlploggrpc"
	"go.opentelemetry.io/otel/exporters/otlp/otlplog/otlploghttp"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetricgrpc"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetrichttp"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/log"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	sdklog "go.opentelemetry.io/otel/sdk/log"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

const scope = "agentcd/controller"

var (
	queueNames         = [...]string{"active_targets", "pending_commands", "waiting_decisions", "running_operations", "dirty_targets"}
	durationBucket     = metric.WithExplicitBucketBoundaries(.001, .005, .01, .025, .05, .1, .25, .5, 1, 2, 5, 10, 20, 30, 60, 120, 300, 600, 1800, 3600)
	capturePool        = sync.Pool{New: func() any { return new(capture) }}
	kvS, kvB, kvI, kvF = attribute.String, attribute.Bool, attribute.Int, attribute.Float64
	kvSet              = attribute.NewSet
)

func b2i(b bool) int64 {
	if b {
		return 1
	}
	return 0
}

type Signals struct {
	tracer  trace.Tracer
	logger  log.Logger
	metrics *instruments
	stops   []func(context.Context) error
}
type eventBacklog struct {
	pending, dead int64
	oldest        time.Time
}
type instruments struct {
	backlogs             sync.Map
	reqC, outC           metric.Int64Counter
	apiH, outH           metric.Float64Histogram
	c                    map[string]metric.Int64Counter
	h                    map[string]metric.Float64Histogram
	role, ready, notices atomic.Int64
	queues               [len(queueNames)]atomic.Int64
}

func RedactedErrors() otel.ErrorHandler {
	var last atomic.Int64
	return otel.ErrorHandlerFunc(func(error) {
		if now, prev := time.Now().Unix(), last.Load(); now-prev >= 30 && last.CompareAndSwap(prev, now) {
			slog.Warn("OpenTelemetry SDK error; check OTLP connectivity and configuration")
		}
	})
}

func signalProtocol(signal string) (string, error) {
	if strings.EqualFold(os.Getenv("OTEL_SDK_DISABLED"), "true") || os.Getenv("OTEL_"+signal+"_EXPORTER") == "none" {
		return "", nil
	}
	val := func(k string) string {
		if s := os.Getenv("OTEL_EXPORTER_OTLP_" + signal + "_" + k); s != "" {
			return s
		}
		return os.Getenv("OTEL_EXPORTER_OTLP_" + k)
	}
	exp, ep := os.Getenv("OTEL_"+signal+"_EXPORTER"), val("ENDPOINT")
	if ep == "" && exp == "" {
		return "", nil
	}
	if exp != "" && exp != "otlp" {
		return "", fmt.Errorf("OTEL_%s_EXPORTER must be otlp or none", signal)
	}
	proto := val("PROTOCOL")
	if proto == "" {
		proto = "http/protobuf"
	}
	if proto != "http/protobuf" && proto != "grpc" {
		return "", fmt.Errorf("invalid OTLP %s protocol", signal)
	}
	if ep != "" {
		if u, err := url.Parse(ep); err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || (proto == "grpc" && u.Path != "" && u.Path != "/") {
			return "", fmt.Errorf("invalid OTLP %s endpoint, use an HTTP(S) URL without credentials or query", signal)
		}
	}
	return proto, nil
}

func dialOTLP[T any](p string, g, h func() (T, error)) (T, error) {
	if p == "grpc" {
		return g()
	}
	return h()
}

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
	fail := func(sig string) (*Signals, error) {
		t.Close()
		return nil, fmt.Errorf("could not initialize OTLP %s exporter", sig)
	}
	if p := mode["TRACES"]; p != "" {
		exp, err := dialOTLP(p, func() (sdktrace.SpanExporter, error) { return otlptracegrpc.New(ctx) }, func() (sdktrace.SpanExporter, error) { return otlptracehttp.New(ctx) })
		if err != nil {
			return fail("traces")
		}
		tp := sdktrace.NewTracerProvider(sdktrace.WithResource(res), sdktrace.WithBatcher(exp))
		t.tracer, t.stops = tp.Tracer(scope), append(t.stops, tp.Shutdown)
	}
	if p := mode["METRICS"]; p != "" {
		exp, err := dialOTLP(p, func() (sdkmetric.Exporter, error) { return otlpmetricgrpc.New(ctx) }, func() (sdkmetric.Exporter, error) { return otlpmetrichttp.New(ctx) })
		if err != nil {
			return fail("metrics")
		}
		mp := sdkmetric.NewMeterProvider(sdkmetric.WithResource(res), sdkmetric.WithReader(sdkmetric.NewPeriodicReader(exp)))
		t.stops = append(t.stops, mp.Shutdown)
		if t.metrics, err = newInstruments(mp.Meter(scope)); err != nil {
			return fail("metrics")
		}
	}
	if p := mode["LOGS"]; p != "" {
		exp, err := dialOTLP(p, func() (sdklog.Exporter, error) { return otlploggrpc.New(ctx) }, func() (sdklog.Exporter, error) { return otlploghttp.New(ctx) })
		if err != nil {
			return fail("logs")
		}
		lp := sdklog.NewLoggerProvider(sdklog.WithResource(res), sdklog.WithProcessor(sdklog.NewBatchProcessor(exp)))
		t.logger, t.stops = lp.Logger(scope), append(t.stops, lp.Shutdown)
	}
	return t, nil
}

func (t *Signals) Close() {
	if t == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	var wg sync.WaitGroup
	for _, stop := range t.stops {
		wg.Go(func() {
			if stop(ctx) != nil {
				slog.Warn("OpenTelemetry shutdown incomplete")
			}
		})
	}
	wg.Wait()
}

func newInstruments(m metric.Meter) (*instruments, error) {
	i := &instruments{c: map[string]metric.Int64Counter{}, h: map[string]metric.Float64Histogram{}}
	var errs []error
	for spec := range strings.FieldsSeq("events.published:{event} retention.removed:{object} patrol.checks:{check} api.requests:{request} commands:{command} runs:{run} incidents:{incident} operations:{operation} notification.attempts:{attempt} reconcile.errors:{error} leadership.acquisitions:{election} registry.syncs:{sync} registry.versions:{version} client.requests:{request} run.transitions:{transition}") {
		name, unit, _ := strings.Cut(spec, ":")
		c, err := m.Int64Counter("agentcd."+name, metric.WithUnit(unit))
		i.c[name], errs = c, append(errs, err)
	}
	for name := range strings.FieldsSeq("events.delivery_lag retention.sweep api.request command run rollback operation reconcile controller.recovery notification.attempt client.request registry.sync") {
		h, err := m.Float64Histogram("agentcd."+name+".duration", metric.WithUnit("s"), durationBucket)
		i.h[name], errs = h, append(errs, err)
	}
	i.reqC, i.outC, i.apiH, i.outH = i.c["api.requests"], i.c["client.requests"], i.h["api.request"], i.h["client.request"]
	var gs []metric.Int64ObservableGauge
	var obs []metric.Observable
	for spec := range strings.FieldsSeq("go.goroutines:{goroutine} go.heap.alloc:By controller.leader:1 controller.ready:1 notification.pending:{notification} controller.queue.depth:{item} events.webhook.pending:{event} events.webhook.dead:{event} events.webhook.oldest:s") {
		name, unit, _ := strings.Cut(spec, ":")
		g, err := m.Int64ObservableGauge("agentcd."+name, metric.WithUnit(unit))
		gs, obs, errs = append(gs, g), append(obs, g), append(errs, err)
	}
	if err := errors.Join(errs...); err != nil {
		return nil, err
	}
	var qOpts [len(queueNames)]metric.ObserveOption
	for n, name := range queueNames {
		qOpts[n] = metric.WithAttributeSet(attribute.NewSet(attribute.String("queue", name)))
	}
	_, err := m.RegisterCallback(func(_ context.Context, o metric.Observer) error {
		var pending, failed, age int64
		i.backlogs.Range(func(_, val any) bool {
			x := val.(eventBacklog)
			pending, failed = pending+x.pending, failed+x.dead
			if x.pending > 0 && !x.oldest.IsZero() {
				age = max(age, int64(time.Since(x.oldest).Seconds()))
			}
			return true
		})
		for idx, v := range map[int]int64{2: i.role.Load(), 3: i.ready.Load(), 4: i.notices.Load(), 6: pending, 7: failed, 8: age} {
			o.ObserveInt64(gs[idx], v)
		}
		for n := range queueNames {
			o.ObserveInt64(gs[5], i.queues[n].Load(), qOpts[n])
		}
		sample := []metrics.Sample{{Name: "/sched/goroutines:goroutines"}, {Name: "/memory/classes/heap/objects:bytes"}}
		metrics.Read(sample)
		for n := range 2 {
			if sample[n].Value.Kind() == metrics.KindUint64 {
				o.ObserveInt64(gs[n], int64(sample[n].Value.Uint64()))
			}
		}
		return nil
	}, obs...)
	return i, err
}

func (t *Signals) HasMetrics() bool { return t != nil && t.metrics != nil }
func (t *Signals) inc(ctx context.Context, k string, n int64, kv ...attribute.KeyValue) {
	if t.HasMetrics() && n > 0 {
		t.metrics.c[k].Add(ctx, n, metric.WithAttributes(kv...))
	}
}
func (t *Signals) dur(ctx context.Context, k string, d float64, kv ...attribute.KeyValue) {
	if t.HasMetrics() {
		t.metrics.h[k].Record(ctx, d, metric.WithAttributes(kv...))
	}
}
func (t *Signals) EventBacklog(id string, pending, dead int64, oldest time.Time) {
	if !t.HasMetrics() {
		return
	}
	if pending == 0 && dead == 0 {
		t.metrics.backlogs.Delete(id)
	} else {
		t.metrics.backlogs.Store(id, eventBacklog{pending, dead, oldest})
	}
}
func (t *Signals) Leadership(_ context.Context, active, ready bool) {
	if !t.HasMetrics() {
		return
	}
	if !active {
		t.metrics.backlogs.Clear()
	}
	t.metrics.role.Store(b2i(active))
	t.metrics.ready.Store(b2i(ready))
}
func (t *Signals) Queues(_ context.Context, active, pending, waiting, workers, dirty int) {
	if t.HasMetrics() {
		for n, c := range [...]int{active, pending, waiting, workers, dirty} {
			t.metrics.queues[n].Store(int64(c))
		}
	}
}
func (t *Signals) PendingNotices(_ context.Context, n int) {
	if t.HasMetrics() {
		t.metrics.notices.Store(int64(n))
	}
}
func (t *Signals) EventLag(ctx context.Context, age time.Duration) {
	t.dur(ctx, "events.delivery_lag", max(0, age.Seconds()))
}
func (t *Signals) Reconcile(ctx context.Context, start time.Time, full bool) {
	t.dur(ctx, "reconcile", time.Since(start).Seconds(), kvB("full", full))
}
func (t *Signals) ReconcileError(ctx context.Context, stage string) {
	t.inc(ctx, "reconcile.errors", 1, kvS("stage", stage))
}
func (t *Signals) Published(ctx context.Context, n int64) { t.inc(ctx, "events.published", n) }
func (t *Signals) Patrol(ctx context.Context, mode, status string) {
	t.inc(ctx, "patrol.checks", 1, kvS("mode", mode), kvS("status", status))
}
func (t *Signals) Removed(ctx context.Context, kind string) {
	t.inc(ctx, "retention.removed", 1, kvS("kind", kind))
}
func (t *Signals) Sweep(ctx context.Context, start time.Time, ok bool) {
	t.dur(ctx, "retention.sweep", time.Since(start).Seconds(), kvB("success", ok))
}

type requestOptions func(int) metric.MeasurementOption

func newRequestOptions(method, dim attribute.KeyValue) requestOptions {
	build := func(status int) metric.MeasurementOption {
		return metric.WithAttributeSet(kvSet(method, dim, kvI("http.response.status_code", status)))
	}
	ok2xx := [...]metric.MeasurementOption{build(200), build(201), build(202)}
	common := map[int]metric.MeasurementOption{400: build(400), 401: build(401), 403: build(403), 404: build(404), 409: build(409), 422: build(422), 500: build(500), 503: build(503)}
	return func(status int) metric.MeasurementOption {
		if status >= 200 && status <= 202 {
			return ok2xx[status-200]
		}
		if opt, ok := common[status]; ok {
			return opt
		}
		return build(status)
	}
}

type clientMetrics struct {
	metrics *instruments
	options map[string]requestOptions
	next    http.RoundTripper
}

func (t *Signals) Transport(component string, next http.RoundTripper) http.RoundTripper {
	if !t.HasMetrics() {
		return next
	}
	opts, dim := make(map[string]requestOptions, 7), attribute.String("component", component)
	for _, m := range []string{http.MethodGet, http.MethodHead, http.MethodPatch, http.MethodPost, http.MethodPut, http.MethodDelete, "_OTHER"} {
		opts[m] = newRequestOptions(attribute.String("http.request.method", m), dim)
	}
	return &clientMetrics{t.metrics, opts, next}
}
func (c *clientMetrics) RoundTrip(r *http.Request) (*http.Response, error) {
	start, resp, err := time.Now(), (*http.Response)(nil), error(nil)
	resp, err = c.next.RoundTrip(r)
	status := 0
	if resp != nil {
		status = resp.StatusCode
	}
	fn := c.options[r.Method]
	if fn == nil {
		fn = c.options["_OTHER"]
	}
	opt := fn(status)
	c.metrics.outC.Add(r.Context(), 1, opt)
	c.metrics.outH.Record(r.Context(), time.Since(start).Seconds(), opt)
	return resp, err
}

func (t *Signals) event(ctx context.Context, name string, warn bool, fields ...attribute.KeyValue) {
	if t == nil || t.logger == nil {
		return
	}
	var r log.Record
	r.SetTimestamp(time.Now())
	r.SetEventName(name)
	r.SetBody(attribute.StringValue(name))
	sev, txt := log.SeverityInfo, "INFO"
	if warn {
		sev, txt = log.SeverityWarn, "WARN"
	}
	r.SetSeverity(sev)
	r.SetSeverityText(txt)
	r.AddAttributes(fields...)
	t.logger.Emit(ctx, r)
}
func (t *Signals) start(ctx context.Context, name string, kind trace.SpanKind, fields ...attribute.KeyValue) context.Context {
	if t != nil && t.tracer != nil {
		ctx, _ = t.tracer.Start(ctx, name, trace.WithSpanKind(kind), trace.WithAttributes(fields...))
	}
	return ctx
}
func (t *Signals) finish(ctx context.Context, failed bool, fields ...attribute.KeyValue) {
	if t == nil || t.tracer == nil {
		return
	}
	span := trace.SpanFromContext(ctx)
	span.SetAttributes(fields...)
	if failed {
		span.SetStatus(codes.Error, "")
	}
	span.End()
}
func (t *Signals) Parent(ctx context.Context) string {
	if t == nil || t.tracer == nil {
		return ""
	}
	h := propagation.MapCarrier{}
	propagation.TraceContext{}.Inject(ctx, h)
	return h.Get("traceparent")
}
func (t *Signals) Resume(ctx context.Context, parent string) context.Context {
	if t == nil || t.tracer == nil || parent == "" {
		return ctx
	}
	return propagation.TraceContext{}.Extract(ctx, propagation.MapCarrier{"traceparent": parent})
}

type capture struct {
	http.ResponseWriter
	status int
}

func (w *capture) WriteHeader(s int) {
	if w.status == 0 && (s >= 200 || s == http.StatusSwitchingProtocols) {
		w.status = s
	}
	w.ResponseWriter.WriteHeader(s)
}
func (w *capture) Write(b []byte) (int, error) {
	if w.status == 0 {
		w.status = http.StatusOK
	}
	return w.ResponseWriter.Write(b)
}
func (w *capture) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (t *Signals) Handler(pattern string, next http.HandlerFunc) http.HandlerFunc {
	if t == nil {
		return next
	}
	method, route, _ := strings.Cut(pattern, " ")
	attrs := []attribute.KeyValue{attribute.String("http.request.method", method), attribute.String("http.route", route)}
	var options requestOptions
	if t.metrics != nil {
		options = newRequestOptions(attrs[0], attrs[1])
	}
	return func(w http.ResponseWriter, r *http.Request) {
		started, ctx := time.Now(), r.Context()
		if t.tracer != nil || r.Header.Get("traceparent") != "" {
			ctx = t.start(propagation.TraceContext{}.Extract(ctx, propagation.HeaderCarrier(r.Header)), pattern, trace.SpanKindServer, attrs...)
			r = r.WithContext(ctx)
		}
		out := capturePool.Get().(*capture)
		out.ResponseWriter, out.status = w, 0
		defer func() {
			status := out.status
			out.ResponseWriter = nil
			capturePool.Put(out)
			if status == 0 {
				status = http.StatusOK
			}
			if options != nil {
				opt := options(status)
				t.metrics.reqC.Add(ctx, 1, opt)
				t.metrics.apiH.Record(ctx, time.Since(started).Seconds(), opt)
			}
			code := attribute.Int("http.response.status_code", status)
			if status >= 400 {
				t.event(ctx, "agentcd.api.rejected", true, attrs[0], attrs[1], code)
			}
			t.finish(ctx, status >= 500, code)
		}()
		next(out, r)
	}
}

func (t *Signals) done(ctx context.Context, ev string, start time.Time, cKey, hKey string, failed bool, mA, evA, spA []attribute.KeyValue) {
	if cKey != "" {
		t.inc(ctx, cKey, 1, mA...)
	}
	t.dur(ctx, hKey, time.Since(start).Seconds(), mA...)
	if ev != "" {
		t.event(ctx, ev, failed, evA...)
	}
	t.finish(ctx, failed, spA...)
}
func (t *Signals) Controller(ctx context.Context, leader bool) {
	if t == nil {
		return
	}
	t.Leadership(ctx, leader, false)
	if leader {
		t.inc(ctx, "leadership.acquisitions", 1)
	}
	t.event(ctx, "agentcd.leadership.changed", false, kvB("leader", leader))
}
func (t *Signals) Recovery(ctx context.Context) (context.Context, func(error)) {
	start, ctx := time.Now(), t.start(ctx, "agentcd.controller.recovery", trace.SpanKindInternal)
	return ctx, func(err error) {
		if t != nil {
			a := []attribute.KeyValue{kvB("success", err == nil)}
			t.done(ctx, "agentcd.controller.recovery", start, "", "controller.recovery", err != nil, a, a, a)
		}
	}
}
func (t *Signals) Command(ctx context.Context, kind string) (context.Context, func(v.Response, error)) {
	if t == nil {
		return ctx, func(v.Response, error) {}
	}
	start, cmd := time.Now(), kvS("command", kind)
	ctx = t.start(ctx, "agentcd.command", trace.SpanKindInternal, cmd)
	return ctx, func(reply v.Response, err error) {
		out := "accepted"
		if err != nil {
			out = "rejected"
		} else if reply.Replayed {
			out = "replayed"
		}
		m := []attribute.KeyValue{cmd, kvS("outcome", out)}
		f := append([]attribute.KeyValue{}, m...)
		var p *v.Error
		if errors.As(err, &p) {
			f = append(f, kvS("error.type", p.Code))
		}
		f = append(f, kvS("agentcd.run.id", reply.RunID))
		t.done(ctx, "agentcd.command", start, "commands", "command", err != nil, m, f, f)
	}
}
func (t *Signals) Operation(ctx context.Context, run, kind string, recovering bool) (context.Context, func(string)) {
	if t == nil {
		return ctx, func(string) {}
	}
	start, op, rec, id := time.Now(), kvS("operation", kind), kvB("recovering", recovering), kvS("agentcd.run.id", run)
	ctx = t.start(ctx, "agentcd.operation "+kind, trace.SpanKindInternal, op, rec, id)
	return ctx, func(state string) {
		if ctx.Err() != nil {
			state = "Interrupted"
		}
		failed, s := state == v.Failed || state == v.Unknown || state == "Interrupted", kvS("state", state)
		t.done(ctx, "agentcd.operation", start, "operations", "operation", failed, []attribute.KeyValue{op, s, rec}, []attribute.KeyValue{id, op, s, rec}, []attribute.KeyValue{s})
	}
}
func (t *Signals) Delivery(ctx context.Context, sink, run string) (context.Context, func(bool)) {
	if t == nil {
		return ctx, func(bool) {}
	}
	start, dest, id := time.Now(), kvS("sink", sink), kvS("agentcd.run.id", run)
	ctx = t.start(ctx, "agentcd.notification", trace.SpanKindClient, id, dest)
	return ctx, func(ok bool) {
		s := kvB("success", ok)
		t.done(ctx, "agentcd.notification", start, "notification.attempts", "notification.attempt", !ok, []attribute.KeyValue{dest, s}, []attribute.KeyValue{id, dest, s}, []attribute.KeyValue{s})
	}
}
func (t *Signals) Registry(ctx context.Context) (context.Context, func(string, int, int)) {
	if t == nil {
		return ctx, func(string, int, int) {}
	}
	start, ctx := time.Now(), t.start(ctx, "agentcd.registry.sync", trace.SpanKindClient)
	return ctx, func(code string, added, rejected int) {
		ok, s := code == "", kvB("success", code == "")
		t.inc(ctx, "registry.versions", int64(added), kvS("outcome", "added"))
		t.inc(ctx, "registry.versions", int64(rejected), kvS("outcome", "rejected"))
		f, ev := []attribute.KeyValue{s, kvI("added", added), kvI("rejected", rejected)}, ""
		if !ok {
			f, ev = append(f, kvS("error.type", code)), "agentcd.registry.sync"
		} else if added > 0 {
			ev = "agentcd.registry.sync"
		}
		t.done(ctx, ev, start, "registry.syncs", "registry.sync", !ok, []attribute.KeyValue{s}, f, f)
	}
}
func (t *Signals) Committed(ctx context.Context, prev, r *v.Run) {
	if t == nil || r == nil || (prev != nil && prev.ID == r.ID && prev.Finished()) {
		return
	}
	first, run, kind := prev == nil || prev.ID != r.ID, kvS("agentcd.run.id", r.ID), "workflow"
	switch {
	case r.Repair != nil:
		kind = "repair"
	case r.AppMode != "":
		kind = "management"
	case len(r.History) > 0 && (r.History[0].Event == "artifactRegistered" || r.History[0].Event == "alreadyRegistered"):
		kind = "registration"
	case len(r.History) > 0 && (r.History[0].Event == "subscribe" || r.History[0].Event == "ack" || r.History[0].Event == "unsubscribe"):
		kind = "subscription"
	}
	if rel := r.Release; rel != nil {
		kind = rel.Strategy
		if inc := rel.Incident; inc != nil && rel.Candidate.RunID == r.ID && (first || prev.Release == nil || prev.Release.Incident == nil) {
			code, act := kvS("reason", inc.Code), kvS("action", inc.Action)
			t.inc(ctx, "incidents", 1, code, act)
			t.event(ctx, "agentcd.release.incident", true, run, code, act)
		}
	}
	if first {
		t.event(ctx, "agentcd.run.started", false, run, kvS("strategy", kind))
	}
	if r.Restore != nil && (first || prev.Restore == nil || prev.Restore.State != r.Restore.State) {
		st, auto := kvS("state", r.Restore.State), kvB("automatic", r.Release != nil && r.Release.Incident != nil && r.Release.Candidate.RunID == r.ID && r.Release.Incident.Action == "rollback")
		t.event(ctx, "agentcd.rollback", r.Restore.State == v.Failed, run, st, auto)
		if r.EndedAt != nil && !r.Restore.StartedAt.IsZero() {
			t.dur(ctx, "rollback", max(0, r.EndedAt.Sub(r.Restore.StartedAt).Seconds()), st, auto)
		}
	}
	if first || prev.State != r.State || prev.Control.Mode != r.Control.Mode {
		st, mode := kvS("state", r.State), kvS("control", r.Control.Mode)
		t.inc(ctx, "run.transitions", 1, st, mode)
		if !r.Finished() && !first {
			t.event(ctx, "agentcd.run.changed", r.State == v.Paused, run, st, mode)
		}
	}
	if !r.Finished() {
		return
	}
	res := r.State
	if r.Release != nil {
		res = r.Release.Result
	}
	if r.Restore != nil && r.Restore.State == v.Completed {
		res = "Restored"
	}
	elapsed := max(0, r.EndedAt.Sub(r.Created).Seconds())
	attrs := []attribute.KeyValue{kvS("strategy", kind), kvS("result", res)}
	t.inc(ctx, "runs", 1, attrs...)
	t.dur(ctx, "run", elapsed, attrs...)
	t.event(ctx, "agentcd.run.finished", r.State != v.Completed, append(attrs, run, kvF("duration", elapsed))...)
}
