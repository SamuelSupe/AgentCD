// Package telemetry owns the controller's optional OpenTelemetry pipeline.
// No exporter, background reader or network connection is created by default.
package telemetry

import (
	"cmp"
	"context"
	"errors"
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
	ctx     = context.Context
	kv      = attribute.KeyValue
	kvs     = []kv
	rtFunc  func(*http.Request) (*http.Response, error)
	Signals struct {
		tracer  trace.Tracer
		logger  log.Logger
		metrics *instruments
		stops   []func(ctx) error
	}
	instruments struct {
		backlogs sync.Map
		c        map[string]metric.Int64Counter
		h        map[string]metric.Float64Histogram
		vals     [8]atomic.Int64
	}
	reqOpt struct {
		add []metric.AddOption
		rec []metric.RecordOption
	}
	capture struct {
		http.ResponseWriter
		status int
	}
)

var (
	methodIdx, b2i, capturePool = map[string]int{"GET": 1, "HEAD": 2, "PATCH": 3, "POST": 4, "PUT": 5, "DELETE": 6}, map[bool]int64{true: 1}, sync.Pool{New: func() any { return new(capture) }}
	ks, kb, ki, kf              = attribute.String, attribute.Bool, attribute.Int, attribute.Float64
)

func (f rtFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
func sec(s time.Time) float64                                      { return time.Since(s).Seconds() }
func RedactedErrors() otel.ErrorHandler {
	var last atomic.Int64
	return otel.ErrorHandlerFunc(func(error) {
		if now, prev := time.Now().Unix(), last.Load(); now-prev >= 30 && last.CompareAndSwap(prev, now) {
			slog.Warn("OpenTelemetry SDK error; check OTLP connectivity and configuration")
		}
	})
}
func signalProtocol(sig string) (string, error) {
	exp, ep := os.Getenv("OTEL_"+sig+"_EXPORTER"), cmp.Or(os.Getenv("OTEL_EXPORTER_OTLP_"+sig+"_ENDPOINT"), os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT"))
	proto := cmp.Or(os.Getenv("OTEL_EXPORTER_OTLP_"+sig+"_PROTOCOL"), os.Getenv("OTEL_EXPORTER_OTLP_PROTOCOL"), "http/protobuf")
	if strings.EqualFold(os.Getenv("OTEL_SDK_DISABLED"), "true") || exp == "none" || ep == "" && exp == "" {
		return "", nil
	}
	switch u, uerr := url.Parse(ep); {
	case exp != "" && exp != "otlp":
		return "", errors.New("OTEL_" + sig + "_EXPORTER must be otlp or none")
	case proto != "http/protobuf" && proto != "grpc":
		return "", errors.New("invalid OTLP " + sig + " protocol")
	case ep != "" && (uerr != nil || u.Scheme != "http" && u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || proto == "grpc" && u.Path != "" && u.Path != "/"):
		return "", errors.New("invalid OTLP " + sig + " endpoint, use an HTTP(S) URL without credentials or query")
	}
	return proto, nil
}
func dial[A, B, GO, HO any](c ctx, p, name string, err *error, g func(ctx, ...GO) (A, error), h func(ctx, ...HO) (B, error)) (e any) {
	if *err == nil && p != "" {
		if p == "grpc" {
			e, *err = g(c)
		} else {
			e, *err = h(c)
		}
		if *err != nil {
			e, *err = nil, errors.New("could not initialize OTLP "+name+" exporter")
		}
	}
	return
}
func New(c ctx, version, cluster, namespace, pod string) (*Signals, error) {
	p0, e0 := signalProtocol("TRACES")
	p1, e1 := signalProtocol("METRICS")
	p2, e2 := signalProtocol("LOGS")
	if err := cmp.Or(e0, e1, e2); err != nil || p0+p1+p2 == "" {
		return nil, err
	}
	res, err := resource.New(c, resource.WithTelemetrySDK(), resource.WithAttributes(ks("service.name", "agentcd"), ks("service.instance.id", uuid.NewString())), resource.WithFromEnv(),
		resource.WithAttributes(ks("service.version", version), ks("k8s.cluster.name", cluster), ks("k8s.namespace.name", namespace), ks("k8s.pod.name", pod)))
	if err != nil {
		return nil, errors.New("invalid OpenTelemetry resource attributes")
	}
	t := new(Signals)
	if e := dial(c, p0, "traces", &err, otlptracegrpc.New, otlptracehttp.New); e != nil {
		tp := sdktrace.NewTracerProvider(sdktrace.WithResource(res), sdktrace.WithBatcher(e.(sdktrace.SpanExporter)))
		t.tracer, t.stops = tp.Tracer(scope), append(t.stops, tp.Shutdown)
	}
	if e := dial(c, p1, "metrics", &err, otlpmetricgrpc.New, otlpmetrichttp.New); e != nil {
		mp := sdkmetric.NewMeterProvider(sdkmetric.WithResource(res), sdkmetric.WithReader(sdkmetric.NewPeriodicReader(e.(sdkmetric.Exporter))))
		t.stops = append(t.stops, mp.Shutdown)
		if t.metrics, err = newInstruments(mp.Meter(scope)); err != nil {
			err = errors.New("could not initialize OTLP metrics exporter")
		}
	}
	if e := dial(c, p2, "logs", &err, otlploggrpc.New, otlploghttp.New); e != nil {
		lp := sdklog.NewLoggerProvider(sdklog.WithResource(res), sdklog.WithProcessor(sdklog.NewBatchProcessor(e.(sdklog.Exporter))))
		t.logger, t.stops = lp.Logger(scope), append(t.stops, lp.Shutdown)
	}
	if err != nil {
		t.Close()
		return nil, err
	}
	return t, nil
}
func (t *Signals) Close() {
	if t != nil {
		c, cancel := context.WithTimeout(context.Background(), 4*time.Second)
		defer cancel()
		var wg sync.WaitGroup
		for _, stop := range t.stops {
			wg.Go(func() {
				if stop(c) != nil {
					slog.Warn("OpenTelemetry shutdown incomplete")
				}
			})
		}
		wg.Wait()
	}
}
func newInstruments(m metric.Meter) (*instruments, error) {
	i, err, gs, obs := &instruments{c: map[string]metric.Int64Counter{}, h: map[string]metric.Float64Histogram{}}, error(nil), []metric.Int64ObservableGauge(nil), []metric.Observable(nil)
	for spec := range strings.FieldsSeq("events.published:{event} retention.removed:{object} patrol.checks:{check} api.requests:{request} commands:{command} runs:{run} incidents:{incident} operations:{operation} notification.attempts:{attempt} reconcile.errors:{error} leadership.acquisitions:{election} registry.syncs:{sync} registry.versions:{version} client.requests:{request} run.transitions:{transition}") {
		n, u, _ := strings.Cut(spec, ":")
		c, e := m.Int64Counter("agentcd."+n, metric.WithUnit(u))
		i.c[n], err = c, cmp.Or(err, e)
	}
	for n := range strings.FieldsSeq("events.delivery_lag retention.sweep api.request command run rollback operation reconcile controller.recovery notification.attempt client.request registry.sync") {
		h, e := m.Float64Histogram("agentcd."+n+".duration", metric.WithUnit("s"), metric.WithExplicitBucketBoundaries(.001, .005, .01, .025, .05, .1, .25, .5, 1, 2, 5, 10, 20, 30, 60, 120, 300, 600, 1800, 3600))
		i.h[n], err = h, cmp.Or(err, e)
	}
	for spec := range strings.FieldsSeq("go.goroutines:{goroutine} go.heap.alloc:By controller.leader:1 controller.ready:1 notification.pending:{notification} events.webhook.pending:{event} events.webhook.dead:{event} events.webhook.oldest:s controller.queue.depth:{item}") {
		n, u, _ := strings.Cut(spec, ":")
		g, e := m.Int64ObservableGauge("agentcd."+n, metric.WithUnit(u))
		gs, obs, err = append(gs, g), append(obs, g), cmp.Or(err, e)
	}
	if err != nil {
		return nil, err
	}
	var qOpts [5]metric.ObserveOption
	for n, name := range [...]string{"active_targets", "pending_commands", "waiting_decisions", "running_operations", "dirty_targets"} {
		qOpts[n] = metric.WithAttributeSet(attribute.NewSet(ks("queue", name)))
	}
	_, err = m.RegisterCallback(func(_ ctx, o metric.Observer) error {
		p, f, age, now := int64(0), int64(0), int64(0), time.Now().Unix()
		i.backlogs.Range(func(_, val any) bool {
			x := val.([3]int64)
			p, f, age = p+x[0], f+x[1], max(age, map[bool]int64{true: now - x[2]}[x[0] > 0 && x[2] > 0])
			return true
		})
		smp := [2]metrics.Sample{{Name: "/sched/goroutines:goroutines"}, {Name: "/memory/classes/heap/objects:bytes"}}
		metrics.Read(smp[:])
		for n, v := range [8]int64{int64(smp[0].Value.Uint64()), int64(smp[1].Value.Uint64()), i.vals[5].Load(), i.vals[6].Load(), i.vals[7].Load(), p, f, age} {
			o.ObserveInt64(gs[n], v)
		}
		for n := range qOpts {
			o.ObserveInt64(gs[8], i.vals[n].Load(), qOpts[n])
		}
		return nil
	}, obs...)
	return i, err
}
func (t *Signals) HasMetrics() bool { return t != nil && t.metrics != nil }
func (t *Signals) set(i int, v int64) {
	if t.HasMetrics() {
		t.metrics.vals[i].Store(v)
	}
}
func (t *Signals) inc(c ctx, k string, n int64, a ...kv) {
	if t.HasMetrics() && k != "" && n > 0 {
		t.metrics.c[k].Add(c, n, metric.WithAttributes(a...))
	}
}
func (t *Signals) dur(c ctx, k string, d float64, a ...kv) {
	if t.HasMetrics() {
		t.metrics.h[k].Record(c, max(0, d), metric.WithAttributes(a...))
	}
}
func (t *Signals) one(c ctx, k string, a ...kv)                { t.inc(c, k, 1, a...) }
func (t *Signals) since(c ctx, k string, s time.Time, a ...kv) { t.dur(c, k, sec(s), a...) }
func (t *Signals) Published(c ctx, n int64)                    { t.inc(c, "events.published", n) }
func (t *Signals) EventLag(c ctx, a time.Duration)             { t.dur(c, "events.delivery_lag", a.Seconds()) }
func (t *Signals) Reconcile(c ctx, s time.Time, f bool)        { t.since(c, "reconcile", s, kb("full", f)) }
func (t *Signals) ReconcileError(c ctx, s string)              { t.one(c, "reconcile.errors", ks("stage", s)) }
func (t *Signals) Patrol(c ctx, m, s string) {
	t.one(c, "patrol.checks", ks("mode", m), ks("status", s))
}
func (t *Signals) Removed(c ctx, k string) { t.one(c, "retention.removed", ks("kind", k)) }
func (t *Signals) Sweep(c ctx, s time.Time, ok bool) {
	t.since(c, "retention.sweep", s, kb("success", ok))
}
func (t *Signals) PendingNotices(_ ctx, n int) { t.set(7, int64(n)) }
func (t *Signals) EventBacklog(id string, p, d int64, old time.Time) {
	if t.HasMetrics() {
		if p|d == 0 {
			t.metrics.backlogs.Delete(id)
		} else {
			t.metrics.backlogs.Store(id, [3]int64{p, d, map[bool]int64{false: old.Unix()}[old.IsZero()]})
		}
	}
}
func (t *Signals) Leadership(_ ctx, active, ready bool) {
	if t.HasMetrics() && !active {
		t.metrics.backlogs.Clear()
	}
	t.set(5, b2i[active])
	t.set(6, b2i[ready])
}
func (t *Signals) Queues(_ ctx, a, p, w, wr, d int) {
	for n, c := range [5]int{a, p, w, wr, d} {
		t.set(n, int64(c))
	}
}
func (t *Signals) reqRec(ck, hk string, m, d kv) func(ctx, int, time.Time) {
	if !t.HasMetrics() {
		return nil
	}
	c, h, pre := t.metrics.c[ck], t.metrics.h[hk], make(map[int]reqOpt, 12)
	mk := func(s int) reqOpt {
		o := metric.WithAttributeSet(attribute.NewSet(m, d, ki("http.response.status_code", s)))
		return reqOpt{[]metric.AddOption{o}, []metric.RecordOption{o}}
	}
	for _, s := range [...]int{200, 201, 202, 400, 401, 403, 404, 409, 422, 500, 503} {
		pre[s] = mk(s)
	}
	return func(c0 ctx, s int, st time.Time) {
		r := pre[s]
		if len(r.add) == 0 {
			r = mk(s)
		}
		c.Add(c0, 1, r.add...)
		h.Record(c0, sec(st), r.rec...)
	}
}
func (t *Signals) Transport(component string, next http.RoundTripper) http.RoundTripper {
	if !t.HasMetrics() {
		return next
	}
	var opts [7]func(ctx, int, time.Time)
	for i, m := range [7]string{"_OTHER", "GET", "HEAD", "PATCH", "POST", "PUT", "DELETE"} {
		opts[i] = t.reqRec("client.requests", "client.request", ks("http.request.method", m), ks("component", component))
	}
	return rtFunc(func(r *http.Request) (*http.Response, error) {
		start, status := time.Now(), 0
		resp, err := next.RoundTrip(r)
		if resp != nil {
			status = resp.StatusCode
		}
		opts[methodIdx[r.Method]](r.Context(), status, start)
		return resp, err
	})
}
func (w *capture) Unwrap() http.ResponseWriter { return w.ResponseWriter }
func (w *capture) WriteHeader(s int) {
	if w.status == 0 && (s >= 200 || s == 101) {
		w.status = s
	}
	w.ResponseWriter.WriteHeader(s)
}
func (w *capture) Write(b []byte) (int, error) {
	w.status = cmp.Or(w.status, 200)
	return w.ResponseWriter.Write(b)
}
func (t *Signals) finishHTTP(c ctx, started time.Time, rec func(ctx, int, time.Time), attrs [2]kv, out *capture) {
	status := cmp.Or(out.status, 200)
	out.ResponseWriter = nil
	capturePool.Put(out)
	if rec != nil {
		rec(c, status, started)
	}
	if t.logger != nil && status >= 400 {
		t.event(c, "agentcd.api.rejected", true, attrs[0], attrs[1], ki("http.response.status_code", status))
	}
	if t.tracer != nil {
		t.finish(c, status >= 500, ki("http.response.status_code", status))
	}
}
func (t *Signals) Handler(pattern string, next http.HandlerFunc) http.HandlerFunc {
	if t == nil {
		return next
	}
	method, route, _ := strings.Cut(pattern, " ")
	attrs := [2]kv{ks("http.request.method", method), ks("http.route", route)}
	rec := t.reqRec("api.requests", "api.request", attrs[0], attrs[1])
	return func(w http.ResponseWriter, r *http.Request) {
		started, c := time.Now(), r.Context()
		if t.tracer != nil || len(r.Header["Traceparent"]) > 0 && r.Header["Traceparent"][0] != "" {
			c = t.start(propagation.TraceContext{}.Extract(c, propagation.HeaderCarrier(r.Header)), pattern, trace.SpanKindServer, attrs[0], attrs[1])
			r = r.WithContext(c)
		}
		out := capturePool.Get().(*capture)
		out.ResponseWriter, out.status = w, 0
		defer t.finishHTTP(c, started, rec, attrs, out)
		next(out, r)
	}
}
func (t *Signals) event(c ctx, name string, warn bool, a ...kv) {
	if t != nil && t.logger != nil && name != "" {
		var r log.Record
		r.SetTimestamp(time.Now())
		r.SetEventName(name)
		r.SetBody(attribute.StringValue(name))
		r.SetSeverity(map[bool]log.Severity{false: log.SeverityInfo, true: log.SeverityWarn}[warn])
		r.SetSeverityText(map[bool]string{false: "INFO", true: "WARN"}[warn])
		r.AddAttributes(a...)
		t.logger.Emit(c, r)
	}
}
func (t *Signals) start(c ctx, name string, kind trace.SpanKind, a ...kv) ctx {
	if t != nil && t.tracer != nil {
		c, _ = t.tracer.Start(c, name, trace.WithSpanKind(kind), trace.WithAttributes(a...))
	}
	return c
}
func (t *Signals) finish(c ctx, failed bool, a ...kv) {
	if t != nil && t.tracer != nil {
		span := trace.SpanFromContext(c)
		span.SetAttributes(a...)
		if failed {
			span.SetStatus(codes.Error, "")
		}
		span.End()
	}
}
func (t *Signals) Parent(c ctx) string {
	h := propagation.MapCarrier{}
	if t != nil && t.tracer != nil {
		propagation.TraceContext{}.Inject(c, h)
	}
	return h["traceparent"]
}
func (t *Signals) Resume(c ctx, p string) ctx {
	if t != nil && t.tracer != nil && p != "" {
		return propagation.TraceContext{}.Extract(c, propagation.MapCarrier{"traceparent": p})
	}
	return c
}
func (t *Signals) traceOp(c ctx, span, ev, cKey, hKey string, kind trace.SpanKind, a ...kv) (ctx, func(bool, bool, kvs, ...kv)) {
	start, c := time.Now(), t.start(c, span, kind, a...)
	return c, func(failed, emit bool, mA kvs, extra ...kv) {
		t.one(c, cKey, mA...)
		t.since(c, hKey, start, mA...)
		all := append(mA, extra...)
		if emit {
			t.event(c, ev, failed, all...)
		}
		t.finish(c, failed, all...)
	}
}
func (t *Signals) Controller(c ctx, leader bool) {
	t.Leadership(c, leader, false)
	t.inc(c, "leadership.acquisitions", b2i[leader])
	t.event(c, "agentcd.leadership.changed", false, kb("leader", leader))
}
func (t *Signals) Recovery(c ctx) (ctx, func(error)) {
	c, end := t.traceOp(c, "agentcd.controller.recovery", "agentcd.controller.recovery", "", "controller.recovery", trace.SpanKindInternal)
	return c, func(err error) { end(err != nil, true, kvs{kb("success", err == nil)}) }
}
func (t *Signals) Command(c ctx, kind string) (ctx, func(v.Response, error)) {
	cmd := ks("command", kind)
	c, end := t.traceOp(c, "agentcd.command", "agentcd.command", "commands", "command", trace.SpanKindInternal, cmd)
	return c, func(reply v.Response, err error) {
		ex := kvs{ks("agentcd.run.id", reply.RunID)}
		if p := (*v.Error)(nil); errors.As(err, &p) {
			ex = append(ex, ks("error.type", p.Code))
		}
		end(err != nil, true, kvs{cmd, ks("outcome", map[bool]string{false: map[bool]string{false: "accepted", true: "replayed"}[reply.Replayed], true: "rejected"}[err != nil])}, ex...)
	}
}
func (t *Signals) Operation(c ctx, run, kind string, rec bool) (ctx, func(string)) {
	op, rA, id := ks("operation", kind), kb("recovering", rec), ks("agentcd.run.id", run)
	c, end := t.traceOp(c, "agentcd.operation "+kind, "agentcd.operation", "operations", "operation", trace.SpanKindInternal, op, rA, id)
	return c, func(state string) {
		state = map[bool]string{false: state, true: "Interrupted"}[c.Err() != nil]
		end(state == v.Failed || state == v.Unknown || state == "Interrupted", true, kvs{op, ks("state", state), rA}, id)
	}
}
func (t *Signals) Delivery(c ctx, sink, run string) (ctx, func(bool)) {
	dest, id := ks("sink", sink), ks("agentcd.run.id", run)
	c, end := t.traceOp(c, "agentcd.notification", "agentcd.notification", "notification.attempts", "notification.attempt", trace.SpanKindClient, id, dest)
	return c, func(ok bool) { end(!ok, true, kvs{dest, kb("success", ok)}, id) }
}
func (t *Signals) Registry(c ctx) (ctx, func(string, int, int)) {
	c, end := t.traceOp(c, "agentcd.registry.sync", "agentcd.registry.sync", "registry.syncs", "registry.sync", trace.SpanKindClient)
	return c, func(code string, added, rejected int) {
		t.inc(c, "registry.versions", int64(added), ks("outcome", "added"))
		t.inc(c, "registry.versions", int64(rejected), ks("outcome", "rejected"))
		ex := kvs{ki("added", added), ki("rejected", rejected)}
		if code != "" {
			ex = append(ex, ks("error.type", code))
		}
		end(code != "", code != "" || added > 0, kvs{kb("success", code == "")}, ex...)
	}
}
func (t *Signals) Committed(c ctx, prev, r *v.Run) {
	if t != nil && r != nil && (prev == nil || prev.ID != r.ID || !prev.Finished()) {
		first, run, kind, res := prev == nil || prev.ID != r.ID, ks("agentcd.run.id", r.ID), cmp.Or(map[bool]string{true: "repair"}[r.Repair != nil], map[bool]string{true: "management"}[r.AppMode != ""], "workflow"), r.State
		hasInc := r.Release != nil && r.Release.Incident != nil && r.Release.Candidate.RunID == r.ID
		if r.Release != nil {
			kind, res = r.Release.Strategy, r.Release.Result
			if hasInc && (first || prev.Release == nil || prev.Release.Incident == nil) {
				code, act := ks("reason", r.Release.Incident.Code), ks("action", r.Release.Incident.Action)
				t.one(c, "incidents", code, act)
				t.event(c, "agentcd.release.incident", true, run, code, act)
			}
		} else if kind == "workflow" && len(r.History) > 0 {
			kind = cmp.Or(map[string]string{"artifactRegistered": "registration", "alreadyRegistered": "registration", "subscribe": "subscription", "ack": "subscription", "unsubscribe": "subscription"}[r.History[0].Event], kind)
		}
		if first {
			t.event(c, "agentcd.run.started", false, run, ks("strategy", kind))
		}
		if r.Restore != nil && (first || prev.Restore == nil || prev.Restore.State != r.Restore.State) {
			st, auto := ks("state", r.Restore.State), kb("automatic", hasInc && r.Release.Incident.Action == "rollback")
			t.event(c, "agentcd.rollback", r.Restore.State == v.Failed, run, st, auto)
			if r.EndedAt != nil && !r.Restore.StartedAt.IsZero() {
				t.dur(c, "rollback", r.EndedAt.Sub(r.Restore.StartedAt).Seconds(), st, auto)
			}
		}
		if first || prev.State != r.State || prev.Control.Mode != r.Control.Mode {
			st, mode := ks("state", r.State), ks("control", r.Control.Mode)
			t.one(c, "run.transitions", st, mode)
			if !r.Finished() && !first {
				t.event(c, "agentcd.run.changed", r.State == v.Paused, run, st, mode)
			}
		}
		if r.Finished() {
			elapsed, attrs := max(0, r.EndedAt.Sub(r.Created).Seconds()), kvs{ks("strategy", kind), ks("result", map[bool]string{false: res, true: "Restored"}[r.Restore != nil && r.Restore.State == v.Completed])}
			t.one(c, "runs", attrs...)
			t.dur(c, "run", elapsed, attrs...)
			t.event(c, "agentcd.run.finished", r.State != v.Completed, append(attrs, run, kf("duration", elapsed))...)
		}
	}
}
