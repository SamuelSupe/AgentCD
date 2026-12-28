// Package telemetry owns the controller's optional OpenTelemetry pipeline.
// No exporter, background reader or network connection is created by default.
package telemetry

import (
	"cmp"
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

type (
	kvs     = []attribute.KeyValue
	Signals struct {
		tracer  trace.Tracer
		logger  log.Logger
		metrics *instruments
		stops   []func(context.Context) error
	}
	backlog struct {
		pending, dead int64
		oldest        time.Time
	}
	instruments struct {
		backlogs             sync.Map
		reqC, outC           metric.Int64Counter
		apiH, outH           metric.Float64Histogram
		c                    map[string]metric.Int64Counter
		h                    map[string]metric.Float64Histogram
		role, ready, notices atomic.Int64
		queues               [5]atomic.Int64
	}
	reqOpt struct {
		add []metric.AddOption
		rec []metric.RecordOption
	}
	reqOpts struct {
		ok [3]reqOpt
		m  map[int]reqOpt
		mk func(int) reqOpt
	}
	clientMetrics struct {
		metrics *instruments
		opts    [7]reqOpts
		next    http.RoundTripper
	}
	capture struct {
		http.ResponseWriter
		status int
	}
)

var (
	qNames             = [5]string{"active_targets", "pending_commands", "waiting_decisions", "running_operations", "dirty_targets"}
	methods            = [7]string{http.MethodGet, http.MethodHead, http.MethodPatch, http.MethodPost, http.MethodPut, http.MethodDelete, "_OTHER"}
	methodIdx          = map[string]int{http.MethodHead: 1, http.MethodPatch: 2, http.MethodPost: 3, http.MethodPut: 4, http.MethodDelete: 5}
	b2i                = map[bool]int64{true: 1}
	durBucket          = metric.WithExplicitBucketBoundaries(.001, .005, .01, .025, .05, .1, .25, .5, 1, 2, 5, 10, 20, 30, 60, 120, 300, 600, 1800, 3600)
	capturePool        = sync.Pool{New: func() any { return new(capture) }}
	kvS, kvB, kvI, kvF = attribute.String, attribute.Bool, attribute.Int, attribute.Float64
	runKinds           = map[string]string{"artifactRegistered": "registration", "alreadyRegistered": "registration", "subscribe": "subscription", "ack": "subscription", "unsubscribe": "subscription"}
)

func RedactedErrors() otel.ErrorHandler {
	var last atomic.Int64
	return otel.ErrorHandlerFunc(func(error) {
		if now, prev := time.Now().Unix(), last.Load(); now-prev >= 30 && last.CompareAndSwap(prev, now) {
			slog.Warn("OpenTelemetry SDK error; check OTLP connectivity and configuration")
		}
	})
}
func signalProtocol(sig string) (string, error) {
	if strings.EqualFold(os.Getenv("OTEL_SDK_DISABLED"), "true") || os.Getenv("OTEL_"+sig+"_EXPORTER") == "none" {
		return "", nil
	}
	env := func(k string) string {
		return cmp.Or(os.Getenv("OTEL_EXPORTER_OTLP_"+sig+"_"+k), os.Getenv("OTEL_EXPORTER_OTLP_"+k))
	}
	exp, ep, proto := os.Getenv("OTEL_"+sig+"_EXPORTER"), env("ENDPOINT"), cmp.Or(env("PROTOCOL"), "http/protobuf")
	switch {
	case ep == "" && exp == "":
		return "", nil
	case exp != "" && exp != "otlp":
		return "", fmt.Errorf("OTEL_%s_EXPORTER must be otlp or none", sig)
	case proto != "http/protobuf" && proto != "grpc":
		return "", fmt.Errorf("invalid OTLP %s protocol", sig)
	case ep != "":
		if u, err := url.Parse(ep); err != nil || u.Scheme != "http" && u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || proto == "grpc" && u.Path != "" && u.Path != "/" {
			return "", fmt.Errorf("invalid OTLP %s endpoint, use an HTTP(S) URL without credentials or query", sig)
		}
	}
	return proto, nil
}
func dial[A, B, GO, HO any](ctx context.Context, p string, g func(context.Context, ...GO) (A, error), h func(context.Context, ...HO) (B, error)) (any, error) {
	if p == "" {
		return nil, nil
	}
	if p == "grpc" {
		return g(ctx)
	}
	return h(ctx)
}
func New(ctx context.Context, version, cluster, namespace, pod string) (*Signals, error) {
	var proto [3]string
	for i, s := range [...]string{"TRACES", "METRICS", "LOGS"} {
		var err error
		if proto[i], err = signalProtocol(s); err != nil {
			return nil, err
		}
	}
	if proto == [3]string{} {
		return nil, nil
	}
	res, err := resource.New(ctx, resource.WithTelemetrySDK(), resource.WithAttributes(kvS("service.name", "agentcd"), kvS("service.instance.id", uuid.NewString())), resource.WithFromEnv(),
		resource.WithAttributes(kvS("service.version", version), kvS("k8s.cluster.name", cluster), kvS("k8s.namespace.name", namespace), kvS("k8s.pod.name", pod)))
	if err != nil {
		return nil, errors.New("invalid OpenTelemetry resource attributes")
	}
	t := new(Signals)
	fail := func(name string) (*Signals, error) {
		t.Close()
		return nil, fmt.Errorf("could not initialize OTLP %s exporter", name)
	}
	if e, err := dial(ctx, proto[0], otlptracegrpc.New, otlptracehttp.New); err != nil {
		return fail("traces")
	} else if e != nil {
		tp := sdktrace.NewTracerProvider(sdktrace.WithResource(res), sdktrace.WithBatcher(e.(sdktrace.SpanExporter)))
		t.tracer, t.stops = tp.Tracer(scope), append(t.stops, tp.Shutdown)
	}
	if e, err := dial(ctx, proto[1], otlpmetricgrpc.New, otlpmetrichttp.New); err != nil {
		return fail("metrics")
	} else if e != nil {
		mp := sdkmetric.NewMeterProvider(sdkmetric.WithResource(res), sdkmetric.WithReader(sdkmetric.NewPeriodicReader(e.(sdkmetric.Exporter))))
		t.stops = append(t.stops, mp.Shutdown)
		if t.metrics, err = newInstruments(mp.Meter(scope)); err != nil {
			return fail("metrics")
		}
	}
	if e, err := dial(ctx, proto[2], otlploggrpc.New, otlploghttp.New); err != nil {
		return fail("logs")
	} else if e != nil {
		lp := sdklog.NewLoggerProvider(sdklog.WithResource(res), sdklog.WithProcessor(sdklog.NewBatchProcessor(e.(sdklog.Exporter))))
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
	i, err, gs, obs := &instruments{c: map[string]metric.Int64Counter{}, h: map[string]metric.Float64Histogram{}}, error(nil), []metric.Int64ObservableGauge(nil), []metric.Observable(nil)
	for spec := range strings.FieldsSeq("events.published:{event} retention.removed:{object} patrol.checks:{check} api.requests:{request} commands:{command} runs:{run} incidents:{incident} operations:{operation} notification.attempts:{attempt} reconcile.errors:{error} leadership.acquisitions:{election} registry.syncs:{sync} registry.versions:{version} client.requests:{request} run.transitions:{transition}") {
		n, u, _ := strings.Cut(spec, ":")
		c, e := m.Int64Counter("agentcd."+n, metric.WithUnit(u))
		i.c[n], err = c, cmp.Or(err, e)
	}
	for n := range strings.FieldsSeq("events.delivery_lag retention.sweep api.request command run rollback operation reconcile controller.recovery notification.attempt client.request registry.sync") {
		h, e := m.Float64Histogram("agentcd."+n+".duration", metric.WithUnit("s"), durBucket)
		i.h[n], err = h, cmp.Or(err, e)
	}
	for spec := range strings.FieldsSeq("go.goroutines:{goroutine} go.heap.alloc:By controller.queue.depth:{item} controller.leader:1 controller.ready:1 notification.pending:{notification} events.webhook.pending:{event} events.webhook.dead:{event} events.webhook.oldest:s") {
		n, u, _ := strings.Cut(spec, ":")
		g, e := m.Int64ObservableGauge("agentcd."+n, metric.WithUnit(u))
		gs, obs, err = append(gs, g), append(obs, g), cmp.Or(err, e)
	}
	if err != nil {
		return nil, err
	}
	i.reqC, i.outC, i.apiH, i.outH = i.c["api.requests"], i.c["client.requests"], i.h["api.request"], i.h["client.request"]
	var qOpts [5]metric.ObserveOption
	for n, name := range qNames {
		qOpts[n] = metric.WithAttributeSet(attribute.NewSet(kvS("queue", name)))
	}
	_, err = m.RegisterCallback(func(_ context.Context, o metric.Observer) error {
		var p, f, age int64
		i.backlogs.Range(func(_, val any) bool {
			x := val.(backlog)
			p, f = p+x.pending, f+x.dead
			if x.pending > 0 && !x.oldest.IsZero() {
				age = max(age, int64(time.Since(x.oldest).Seconds()))
			}
			return true
		})
		for n, v := range [6]int64{i.role.Load(), i.ready.Load(), i.notices.Load(), p, f, age} {
			o.ObserveInt64(gs[n+3], v)
		}
		for n := range qNames {
			o.ObserveInt64(gs[2], i.queues[n].Load(), qOpts[n])
		}
		smp := [2]metrics.Sample{{Name: "/sched/goroutines:goroutines"}, {Name: "/memory/classes/heap/objects:bytes"}}
		metrics.Read(smp[:])
		for n := range 2 {
			if smp[n].Value.Kind() == metrics.KindUint64 {
				o.ObserveInt64(gs[n], int64(smp[n].Value.Uint64()))
			}
		}
		return nil
	}, obs...)
	return i, err
}

func (t *Signals) HasMetrics() bool                       { return t != nil && t.metrics != nil }
func (t *Signals) Published(ctx context.Context, n int64) { t.inc(ctx, "events.published", n) }
func (t *Signals) EventLag(ctx context.Context, age time.Duration) {
	t.dur(ctx, "events.delivery_lag", max(0, age.Seconds()))
}
func (t *Signals) Reconcile(ctx context.Context, s time.Time, full bool) {
	t.dur(ctx, "reconcile", time.Since(s).Seconds(), kvB("full", full))
}
func (t *Signals) ReconcileError(ctx context.Context, stage string) {
	t.inc(ctx, "reconcile.errors", 1, kvS("stage", stage))
}
func (t *Signals) Patrol(ctx context.Context, mode, status string) {
	t.inc(ctx, "patrol.checks", 1, kvS("mode", mode), kvS("status", status))
}
func (t *Signals) Removed(ctx context.Context, kind string) {
	t.inc(ctx, "retention.removed", 1, kvS("kind", kind))
}
func (t *Signals) Sweep(ctx context.Context, s time.Time, ok bool) {
	t.dur(ctx, "retention.sweep", time.Since(s).Seconds(), kvB("success", ok))
}
func (t *Signals) PendingNotices(_ context.Context, n int) {
	if t.HasMetrics() {
		t.metrics.notices.Store(int64(n))
	}
}
func (t *Signals) inc(ctx context.Context, k string, n int64, a ...attribute.KeyValue) {
	if t.HasMetrics() && k != "" && n > 0 {
		t.metrics.c[k].Add(ctx, n, metric.WithAttributes(a...))
	}
}
func (t *Signals) dur(ctx context.Context, k string, d float64, a ...attribute.KeyValue) {
	if t.HasMetrics() {
		t.metrics.h[k].Record(ctx, d, metric.WithAttributes(a...))
	}
}
func (t *Signals) EventBacklog(id string, p, d int64, old time.Time) {
	if !t.HasMetrics() {
		return
	}
	if p == 0 && d == 0 {
		t.metrics.backlogs.Delete(id)
	} else {
		t.metrics.backlogs.Store(id, backlog{p, d, old})
	}
}
func (t *Signals) Leadership(_ context.Context, active, ready bool) {
	if t.HasMetrics() {
		if !active {
			t.metrics.backlogs.Clear()
		}
		t.metrics.role.Store(b2i[active])
		t.metrics.ready.Store(b2i[ready])
	}
}
func (t *Signals) Queues(_ context.Context, a, p, w, wr, d int) {
	if t.HasMetrics() {
		for n, c := range [5]int{a, p, w, wr, d} {
			t.metrics.queues[n].Store(int64(c))
		}
	}
}

func newReqOpts(m, d attribute.KeyValue) reqOpts {
	mk := func(s int) reqOpt {
		o := metric.WithAttributeSet(attribute.NewSet(m, d, kvI("http.response.status_code", s)))
		return reqOpt{[]metric.AddOption{o}, []metric.RecordOption{o}}
	}
	o := reqOpts{[3]reqOpt{mk(200), mk(201), mk(202)}, make(map[int]reqOpt, 8), mk}
	for _, s := range [...]int{400, 401, 403, 404, 409, 422, 500, 503} {
		o.m[s] = mk(s)
	}
	return o
}
func (o *reqOpts) get(s int) reqOpt {
	if s >= 200 && s <= 202 {
		return o.ok[s-200]
	}
	if v, ok := o.m[s]; ok {
		return v
	}
	return o.mk(s)
}
func (t *Signals) Transport(component string, next http.RoundTripper) http.RoundTripper {
	if !t.HasMetrics() {
		return next
	}
	cm, dim := &clientMetrics{metrics: t.metrics, next: next}, kvS("component", component)
	for i, m := range methods {
		cm.opts[i] = newReqOpts(kvS("http.request.method", m), dim)
	}
	return cm
}
func (c *clientMetrics) RoundTrip(r *http.Request) (*http.Response, error) {
	start := time.Now()
	resp, err := c.next.RoundTrip(r)
	status, idx := 0, 0
	if resp != nil {
		status = resp.StatusCode
	}
	if r.Method != http.MethodGet {
		idx = cmp.Or(methodIdx[r.Method], 6)
	}
	opt, ctx := c.opts[idx].get(status), r.Context()
	c.metrics.outC.Add(ctx, 1, opt.add...)
	c.metrics.outH.Record(ctx, time.Since(start).Seconds(), opt.rec...)
	return resp, err
}

func (w *capture) Unwrap() http.ResponseWriter { return w.ResponseWriter }
func (w *capture) WriteHeader(s int) {
	if w.status == 0 && (s >= 200 || s == http.StatusSwitchingProtocols) {
		w.status = s
	}
	w.ResponseWriter.WriteHeader(s)
}
func (w *capture) Write(b []byte) (int, error) {
	w.status = cmp.Or(w.status, http.StatusOK)
	return w.ResponseWriter.Write(b)
}
func (t *Signals) finishHTTP(ctx context.Context, started time.Time, opts *reqOpts, attrs [2]attribute.KeyValue, out *capture) {
	status := cmp.Or(out.status, http.StatusOK)
	out.ResponseWriter = nil
	capturePool.Put(out)
	if opts != nil {
		opt := opts.get(status)
		t.metrics.reqC.Add(ctx, 1, opt.add...)
		t.metrics.apiH.Record(ctx, time.Since(started).Seconds(), opt.rec...)
	}
	if t.logger != nil && status >= 400 {
		t.event(ctx, "agentcd.api.rejected", true, attrs[0], attrs[1], kvI("http.response.status_code", status))
	}
	if t.tracer != nil {
		t.finish(ctx, status >= 500, kvI("http.response.status_code", status))
	}
}
func (t *Signals) Handler(pattern string, next http.HandlerFunc) http.HandlerFunc {
	if t == nil {
		return next
	}
	method, route, _ := strings.Cut(pattern, " ")
	attrs := [2]attribute.KeyValue{kvS("http.request.method", method), kvS("http.route", route)}
	var opts *reqOpts
	if t.metrics != nil {
		o := newReqOpts(attrs[0], attrs[1])
		opts = &o
	}
	return func(w http.ResponseWriter, r *http.Request) {
		started, ctx := time.Now(), r.Context()
		if t.tracer != nil || len(r.Header["Traceparent"]) > 0 && r.Header["Traceparent"][0] != "" {
			ctx = t.start(propagation.TraceContext{}.Extract(ctx, propagation.HeaderCarrier(r.Header)), pattern, trace.SpanKindServer, attrs[0], attrs[1])
			r = r.WithContext(ctx)
		}
		out := capturePool.Get().(*capture)
		out.ResponseWriter, out.status = w, 0
		defer t.finishHTTP(ctx, started, opts, attrs, out)
		next(out, r)
	}
}

func (t *Signals) event(ctx context.Context, name string, warn bool, a ...attribute.KeyValue) {
	if t == nil || t.logger == nil || name == "" {
		return
	}
	var r log.Record
	r.SetTimestamp(time.Now())
	r.SetEventName(name)
	r.SetBody(attribute.StringValue(name))
	r.SetSeverity(map[bool]log.Severity{false: log.SeverityInfo, true: log.SeverityWarn}[warn])
	r.SetSeverityText(map[bool]string{false: "INFO", true: "WARN"}[warn])
	r.AddAttributes(a...)
	t.logger.Emit(ctx, r)
}
func (t *Signals) start(ctx context.Context, name string, kind trace.SpanKind, a ...attribute.KeyValue) context.Context {
	if t != nil && t.tracer != nil {
		ctx, _ = t.tracer.Start(ctx, name, trace.WithSpanKind(kind), trace.WithAttributes(a...))
	}
	return ctx
}
func (t *Signals) finish(ctx context.Context, failed bool, a ...attribute.KeyValue) {
	if t != nil && t.tracer != nil {
		span := trace.SpanFromContext(ctx)
		span.SetAttributes(a...)
		if failed {
			span.SetStatus(codes.Error, "")
		}
		span.End()
	}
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
func (t *Signals) done(ctx context.Context, ev string, start time.Time, cKey, hKey string, failed bool, mA, evA, spA kvs) {
	t.inc(ctx, cKey, 1, mA...)
	t.dur(ctx, hKey, time.Since(start).Seconds(), mA...)
	t.event(ctx, ev, failed, evA...)
	t.finish(ctx, failed, spA...)
}
func (t *Signals) Controller(ctx context.Context, leader bool) {
	t.Leadership(ctx, leader, false)
	t.inc(ctx, "leadership.acquisitions", b2i[leader])
	t.event(ctx, "agentcd.leadership.changed", false, kvB("leader", leader))
}
func (t *Signals) Recovery(ctx context.Context) (context.Context, func(error)) {
	start, ctx := time.Now(), t.start(ctx, "agentcd.controller.recovery", trace.SpanKindInternal)
	return ctx, func(err error) {
		a := kvs{kvB("success", err == nil)}
		t.done(ctx, "agentcd.controller.recovery", start, "", "controller.recovery", err != nil, a, a, a)
	}
}
func (t *Signals) Command(ctx context.Context, kind string) (context.Context, func(v.Response, error)) {
	start, cmd := time.Now(), kvS("command", kind)
	ctx = t.start(ctx, "agentcd.command", trace.SpanKindInternal, cmd)
	return ctx, func(reply v.Response, err error) {
		out := map[bool]string{false: map[bool]string{false: "accepted", true: "replayed"}[reply.Replayed], true: "rejected"}[err != nil]
		f := kvs{cmd, kvS("outcome", out), kvS("agentcd.run.id", reply.RunID)}
		if p := (*v.Error)(nil); errors.As(err, &p) {
			f = append(f, kvS("error.type", p.Code))
		}
		t.done(ctx, "agentcd.command", start, "commands", "command", err != nil, f[:2], f, f)
	}
}
func (t *Signals) Operation(ctx context.Context, run, kind string, rec bool) (context.Context, func(string)) {
	start, op, rA, id := time.Now(), kvS("operation", kind), kvB("recovering", rec), kvS("agentcd.run.id", run)
	ctx = t.start(ctx, "agentcd.operation "+kind, trace.SpanKindInternal, op, rA, id)
	return ctx, func(state string) {
		if ctx.Err() != nil {
			state = "Interrupted"
		}
		s := kvS("state", state)
		t.done(ctx, "agentcd.operation", start, "operations", "operation", state == v.Failed || state == v.Unknown || state == "Interrupted", kvs{op, s, rA}, kvs{id, op, s, rA}, kvs{s})
	}
}
func (t *Signals) Delivery(ctx context.Context, sink, run string) (context.Context, func(bool)) {
	start, dest, id := time.Now(), kvS("sink", sink), kvS("agentcd.run.id", run)
	ctx = t.start(ctx, "agentcd.notification", trace.SpanKindClient, id, dest)
	return ctx, func(ok bool) {
		s := kvB("success", ok)
		t.done(ctx, "agentcd.notification", start, "notification.attempts", "notification.attempt", !ok, kvs{dest, s}, kvs{id, dest, s}, kvs{s})
	}
}
func (t *Signals) Registry(ctx context.Context) (context.Context, func(string, int, int)) {
	start, ctx := time.Now(), t.start(ctx, "agentcd.registry.sync", trace.SpanKindClient)
	return ctx, func(code string, added, rejected int) {
		ok, s := code == "", kvB("success", code == "")
		t.inc(ctx, "registry.versions", int64(added), kvS("outcome", "added"))
		t.inc(ctx, "registry.versions", int64(rejected), kvS("outcome", "rejected"))
		f, ev := kvs{s, kvI("added", added), kvI("rejected", rejected)}, map[bool]string{true: "agentcd.registry.sync"}[!ok || added > 0]
		if !ok {
			f = append(f, kvS("error.type", code))
		}
		t.done(ctx, ev, start, "registry.syncs", "registry.sync", !ok, kvs{s}, f, f)
	}
}
func (t *Signals) Committed(ctx context.Context, prev, r *v.Run) {
	if t == nil || r == nil || prev != nil && prev.ID == r.ID && prev.Finished() {
		return
	}
	first, run, kind := prev == nil || prev.ID != r.ID, kvS("agentcd.run.id", r.ID), "workflow"
	switch {
	case r.Release != nil:
		kind = r.Release.Strategy
		if inc := r.Release.Incident; inc != nil && r.Release.Candidate.RunID == r.ID && (first || prev.Release == nil || prev.Release.Incident == nil) {
			code, act := kvS("reason", inc.Code), kvS("action", inc.Action)
			t.inc(ctx, "incidents", 1, code, act)
			t.event(ctx, "agentcd.release.incident", true, run, code, act)
		}
	case r.Repair != nil:
		kind = "repair"
	case r.AppMode != "":
		kind = "management"
	case len(r.History) > 0:
		kind = cmp.Or(runKinds[r.History[0].Event], kind)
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
	if r.Restore != nil && r.Restore.State == v.Completed {
		res = "Restored"
	} else if r.Release != nil {
		res = r.Release.Result
	}
	elapsed, attrs := max(0, r.EndedAt.Sub(r.Created).Seconds()), kvs{kvS("strategy", kind), kvS("result", res)}
	t.inc(ctx, "runs", 1, attrs...)
	t.dur(ctx, "run", elapsed, attrs...)
	t.event(ctx, "agentcd.run.finished", r.State != v.Completed, append(attrs, run, kvF("duration", elapsed))...)
}
