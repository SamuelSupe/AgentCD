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
	c "agentcd/internal/contract"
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
		backlogs       sync.Map
		policyBacklogs sync.Map
		c              map[string]metric.Int64Counter
		h              map[string]metric.Float64Histogram
		vals           [8]atomic.Int64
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
	methodIdx, capturePool = map[string]int{"GET": 1, "HEAD": 2, "PATCH": 3, "POST": 4, "PUT": 5, "DELETE": 6}, sync.Pool{New: func() any { return new(capture) }}
	histKinds              = map[string]string{"artifactRegistered": "registration", "alreadyRegistered": "registration", "subscribe": "subscription", "ack": "subscription", "unsubscribe": "subscription"}
	ks, kb, ki, kf         = attribute.String, attribute.Bool, attribute.Int, attribute.Float64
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
func dial[A, B, GO, HO any](x ctx, p, name string, err *error, g func(ctx, ...GO) (A, error), h func(ctx, ...HO) (B, error)) (e any) {
	if *err == nil && p != "" {
		e, *err = c.Pick(p == "grpc", func() (any, error) { return g(x) }, func() (any, error) { return h(x) })()
		c.DoIf(*err != nil, func() { e, *err = nil, errors.New("could not initialize OTLP "+name+" exporter") })
	}
	return
}
func New(x ctx, version, cluster, namespace, pod string) (*Signals, error) {
	p0, e0 := signalProtocol("TRACES")
	p1, e1 := signalProtocol("METRICS")
	p2, e2 := signalProtocol("LOGS")
	if err := cmp.Or(e0, e1, e2); err != nil || p0+p1+p2 == "" {
		return nil, err
	}
	res, err := resource.New(x, resource.WithTelemetrySDK(), resource.WithAttributes(ks("service.name", "agentcd"), ks("service.instance.id", uuid.NewString())), resource.WithFromEnv(),
		resource.WithAttributes(ks("service.version", version), ks("k8s.cluster.name", cluster), ks("k8s.namespace.name", namespace), ks("k8s.pod.name", pod)))
	if err != nil {
		return nil, errors.New("invalid OpenTelemetry resource attributes")
	}
	t := new(Signals)
	if e := dial(x, p0, "traces", &err, otlptracegrpc.New, otlptracehttp.New); e != nil {
		tp := sdktrace.NewTracerProvider(sdktrace.WithResource(res), sdktrace.WithBatcher(e.(sdktrace.SpanExporter)))
		t.tracer, t.stops = tp.Tracer(scope), append(t.stops, tp.Shutdown)
	}
	if e := dial(x, p1, "metrics", &err, otlpmetricgrpc.New, otlpmetrichttp.New); e != nil {
		mp := sdkmetric.NewMeterProvider(sdkmetric.WithResource(res), sdkmetric.WithReader(sdkmetric.NewPeriodicReader(e.(sdkmetric.Exporter))))
		t.stops = append(t.stops, mp.Shutdown)
		t.metrics, err = newInstruments(mp.Meter(scope))
		c.SetIf(&err, err != nil, errors.New("could not initialize OTLP metrics exporter"))
	}
	if e := dial(x, p2, "logs", &err, otlploggrpc.New, otlploghttp.New); e != nil {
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
	c.DoIf(t != nil, func() {
		x, cancel := context.WithTimeout(context.Background(), 4*time.Second)
		defer cancel()
		var wg sync.WaitGroup
		c.Each(t.stops, func(stop func(ctx) error) {
			wg.Go(func() { c.DoIf(stop(x) != nil, func() { slog.Warn("OpenTelemetry shutdown incomplete") }) })
		})
		wg.Wait()
	})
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
	for spec := range strings.FieldsSeq("go.goroutines:{goroutine} go.heap.alloc:By controller.leader:1 controller.ready:1 notification.pending:{notification} events.webhook.pending:{event} events.webhook.dead:{event} events.webhook.oldest:s events.policy.pending:{event} events.policy.dead:{event} events.policy.oldest:s controller.queue.depth:{item}") {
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
		sumBacklog := func(m *sync.Map) (p, f, age int64) {
			now := time.Now().Unix()
			m.Range(func(_, val any) bool {
				x := val.([3]int64)
				p, f, age = p+x[0], f+x[1], max(age, c.Pick(x[0] > 0 && x[2] > 0, now-x[2], int64(0)))
				return true
			})
			return
		}
		p, f, age := sumBacklog(&i.backlogs)
		pp, pf, page := sumBacklog(&i.policyBacklogs)
		smp := [2]metrics.Sample{{Name: "/sched/goroutines:goroutines"}, {Name: "/memory/classes/heap/objects:bytes"}}
		metrics.Read(smp[:])
		for n, v := range [11]int64{int64(smp[0].Value.Uint64()), int64(smp[1].Value.Uint64()), i.vals[5].Load(), i.vals[6].Load(), i.vals[7].Load(), p, f, age, pp, pf, page} {
			o.ObserveInt64(gs[n], v)
		}
		for n := range qOpts {
			o.ObserveInt64(gs[11], i.vals[n].Load(), qOpts[n])
		}
		return nil
	}, obs...)
	return i, err
}
func (t *Signals) HasMetrics() bool   { return t != nil && t.metrics != nil }
func (t *Signals) set(i int, v int64) { c.DoIf(t.HasMetrics(), func() { t.metrics.vals[i].Store(v) }) }
func (t *Signals) inc(x ctx, k string, n int64, a ...kv) {
	c.DoIf(t.HasMetrics() && k != "" && n > 0, func() { t.metrics.c[k].Add(x, n, metric.WithAttributes(a...)) })
}
func (t *Signals) dur(x ctx, k string, d float64, a ...kv) {
	c.DoIf(t.HasMetrics(), func() { t.metrics.h[k].Record(x, max(0, d), metric.WithAttributes(a...)) })
}
func (t *Signals) one(x ctx, k string, a ...kv)                { t.inc(x, k, 1, a...) }
func (t *Signals) since(x ctx, k string, s time.Time, a ...kv) { t.dur(x, k, sec(s), a...) }
func (t *Signals) Published(x ctx, n int64)                    { t.inc(x, "events.published", n) }
func (t *Signals) EventLag(x ctx, a time.Duration)             { t.dur(x, "events.delivery_lag", a.Seconds()) }
func (t *Signals) Reconcile(x ctx, s time.Time, f bool)        { t.since(x, "reconcile", s, kb("full", f)) }
func (t *Signals) ReconcileError(x ctx, s string)              { t.one(x, "reconcile.errors", ks("stage", s)) }
func (t *Signals) Patrol(x ctx, m, s string) {
	t.one(x, "patrol.checks", ks("mode", m), ks("status", s))
}
func (t *Signals) Removed(x ctx, k string) { t.one(x, "retention.removed", ks("kind", k)) }
func (t *Signals) Sweep(x ctx, s time.Time, ok bool) {
	t.since(x, "retention.sweep", s, kb("success", ok))
}
func (t *Signals) PendingNotices(_ ctx, n int) { t.set(7, int64(n)) }
func (t *Signals) EventBacklog(id string, p, d int64, old time.Time) {
	if t.HasMetrics() && p|d == 0 {
		t.metrics.backlogs.Delete(id)
	} else if t.HasMetrics() {
		t.metrics.backlogs.Store(id, [3]int64{p, d, c.Pick(old.IsZero(), int64(0), old.Unix())})
	}
}
func (t *Signals) PolicyEventBacklog(id string, p, d int64, old time.Time) {
	if t.HasMetrics() && p|d == 0 {
		t.metrics.policyBacklogs.Delete(id)
	} else if t.HasMetrics() {
		t.metrics.policyBacklogs.Store(id, [3]int64{p, d, c.Pick(old.IsZero(), int64(0), old.Unix())})
	}
}
func (t *Signals) Leadership(_ ctx, active, ready bool) {
	c.DoIf(t.HasMetrics() && !active, func() { t.metrics.backlogs.Clear() }, func() { t.metrics.policyBacklogs.Clear() })
	t.set(5, c.Pick[int64](active, 1, 0))
	t.set(6, c.Pick[int64](ready, 1, 0))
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
func (t *Signals) event(x ctx, name string, warn bool, a ...kv) {
	c.DoIf(t != nil && t.logger != nil && name != "", func() {
		var r log.Record
		r.SetTimestamp(time.Now())
		r.SetEventName(name)
		r.SetBody(attribute.StringValue(name))
		r.SetSeverity(c.Pick(warn, log.SeverityWarn, log.SeverityInfo))
		r.SetSeverityText(c.Pick(warn, "WARN", "INFO"))
		r.AddAttributes(a...)
		t.logger.Emit(x, r)
	})
}
func (t *Signals) start(x ctx, name string, kind trace.SpanKind, a ...kv) ctx {
	c.DoIf(t != nil && t.tracer != nil, func() { x, _ = t.tracer.Start(x, name, trace.WithSpanKind(kind), trace.WithAttributes(a...)) })
	return x
}
func (t *Signals) finish(x ctx, failed bool, a ...kv) {
	c.DoIf(t != nil && t.tracer != nil, func() {
		span := trace.SpanFromContext(x)
		span.SetAttributes(a...)
		c.DoIf(failed, func() { span.SetStatus(codes.Error, "") })
		span.End()
	})
}
func (t *Signals) Parent(x ctx) string {
	h := propagation.MapCarrier{}
	c.DoIf(t != nil && t.tracer != nil, func() { propagation.TraceContext{}.Inject(x, h) })
	return h["traceparent"]
}
func (t *Signals) Resume(x ctx, p string) ctx {
	c.DoIf(t != nil && t.tracer != nil && p != "", func() { x = propagation.TraceContext{}.Extract(x, propagation.MapCarrier{"traceparent": p}) })
	return x
}
func (t *Signals) traceOp(x ctx, span, ev, cKey, hKey string, kind trace.SpanKind, a ...kv) (ctx, func(bool, bool, kvs, ...kv)) {
	start, x := time.Now(), t.start(x, span, kind, a...)
	return x, func(failed, emit bool, mA kvs, extra ...kv) {
		t.one(x, cKey, mA...)
		t.since(x, hKey, start, mA...)
		all := append(mA, extra...)
		c.DoIf(emit, func() { t.event(x, ev, failed, all...) })
		t.finish(x, failed, all...)
	}
}
func (t *Signals) Controller(x ctx, leader bool) {
	t.Leadership(x, leader, false)
	t.inc(x, "leadership.acquisitions", c.Pick[int64](leader, 1, 0))
	t.event(x, "agentcd.leadership.changed", false, kb("leader", leader))
}
func (t *Signals) Recovery(x ctx) (ctx, func(error)) {
	x, end := t.traceOp(x, "agentcd.controller.recovery", "agentcd.controller.recovery", "", "controller.recovery", trace.SpanKindInternal)
	return x, func(err error) { end(err != nil, true, kvs{kb("success", err == nil)}) }
}
func (t *Signals) Command(x ctx, kind string) (ctx, func(v.Response, error)) {
	cmd := ks("command", kind)
	x, end := t.traceOp(x, "agentcd.command", "agentcd.command", "commands", "command", trace.SpanKindInternal, cmd)
	return x, func(reply v.Response, err error) {
		ex := kvs{ks("agentcd.run.id", reply.RunID)}
		p, ok := errors.AsType[*v.Error](err)
		c.AddIf(&ex, ok, ks("error.type", c.Deref(p).Code))
		end(err != nil, true, kvs{cmd, ks("outcome", c.Pick(err != nil, "rejected", c.Pick(reply.Replayed, "replayed", "accepted")))}, ex...)
	}
}
func (t *Signals) Operation(x ctx, run, kind string, rec bool) (ctx, func(string)) {
	op, rA, id := ks("operation", kind), kb("recovering", rec), ks("agentcd.run.id", run)
	x, end := t.traceOp(x, "agentcd.operation "+kind, "agentcd.operation", "operations", "operation", trace.SpanKindInternal, op, rA, id)
	return x, func(state string) {
		state = c.Pick(x.Err() != nil, "Interrupted", state)
		end(c.OneOf(state, v.Failed, v.Unknown, "Interrupted"), true, kvs{op, ks("state", state), rA}, id)
	}
}
func (t *Signals) Delivery(x ctx, sink, run string) (ctx, func(bool)) {
	dest, id := ks("sink", sink), ks("agentcd.run.id", run)
	x, end := t.traceOp(x, "agentcd.notification", "agentcd.notification", "notification.attempts", "notification.attempt", trace.SpanKindClient, id, dest)
	return x, func(ok bool) { end(!ok, true, kvs{dest, kb("success", ok)}, id) }
}
func (t *Signals) Registry(x ctx) (ctx, func(string, int, int)) {
	x, end := t.traceOp(x, "agentcd.registry.sync", "agentcd.registry.sync", "registry.syncs", "registry.sync", trace.SpanKindClient)
	return x, func(code string, added, rejected int) {
		t.inc(x, "registry.versions", int64(added), ks("outcome", "added"))
		t.inc(x, "registry.versions", int64(rejected), ks("outcome", "rejected"))
		ex := kvs{ki("added", added), ki("rejected", rejected)}
		c.AddIf(&ex, code != "", ks("error.type", code))
		end(code != "", code != "" || added > 0, kvs{kb("success", code == "")}, ex...)
	}
}
func (t *Signals) Committed(x ctx, prev, r *v.Run) {
	if t == nil || r == nil || prev != nil && prev.ID == r.ID && prev.Finished() {
		return
	}
	first, run, kind, res := prev == nil || prev.ID != r.ID, ks("agentcd.run.id", r.ID), c.Pick(r.Repair != nil, "repair", c.Pick(r.AppMode != "", "management", "workflow")), r.State
	hasInc := r.Release != nil && r.Release.Incident != nil && r.Release.Candidate.RunID == r.ID
	if r.Release != nil {
		kind, res = r.Release.Strategy, r.Release.Result
		c.DoIf(hasInc && (first || prev.Release == nil || prev.Release.Incident == nil), func() {
			code, act := ks("reason", r.Release.Incident.Code), ks("action", r.Release.Incident.Action)
			t.one(x, "incidents", code, act)
			t.event(x, "agentcd.release.incident", true, run, code, act)
		})
	} else if kind == "workflow" && len(r.History) > 0 {
		kind = cmp.Or(histKinds[r.History[0].Event], kind)
	}
	c.DoIf(first, func() { t.event(x, "agentcd.run.started", false, run, ks("strategy", kind)) })
	c.DoIf(r.Restore != nil && (first || prev.Restore == nil || prev.Restore.State != r.Restore.State), func() {
		st, auto := ks("state", r.Restore.State), kb("automatic", hasInc && r.Release.Incident.Action == "rollback")
		t.event(x, "agentcd.rollback", r.Restore.State == v.Failed, run, st, auto)
		c.DoIf(r.EndedAt != nil && !r.Restore.StartedAt.IsZero(), func() { t.dur(x, "rollback", r.EndedAt.Sub(r.Restore.StartedAt).Seconds(), st, auto) })
	})
	c.DoIf(first || prev.State != r.State || prev.Control.Mode != r.Control.Mode, func() {
		st, mode := ks("state", r.State), ks("control", r.Control.Mode)
		t.one(x, "run.transitions", st, mode)
		c.DoIf(!r.Finished() && !first, func() { t.event(x, "agentcd.run.changed", r.State == v.Paused, run, st, mode) })
	})
	c.DoIf(r.Finished(), func() {
		elapsed, attrs := max(0, r.EndedAt.Sub(r.Created).Seconds()), kvs{ks("strategy", kind), ks("result", c.Pick(r.Restore != nil && r.Restore.State == v.Completed, "Restored", res))}
		t.one(x, "runs", attrs...)
		t.dur(x, "run", elapsed, attrs...)
		t.event(x, "agentcd.run.finished", r.State != v.Completed, append(attrs, run, kf("duration", elapsed))...)
	})
}
