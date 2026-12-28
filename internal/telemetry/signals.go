package telemetry

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"time"

	v "agentcd/api/v1alpha1"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/log"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

// Emit only named controller events. In particular, never forward arbitrary
// slog text, URLs, user-provided reasons, scripts, evidence or error bodies.
func (t *Signals) event(ctx context.Context, name string, warning bool, fields ...attribute.KeyValue) {
	if t == nil || t.logger == nil {
		return
	}
	var r log.Record
	r.SetTimestamp(time.Now())
	r.SetEventName(name)
	r.SetBody(attribute.StringValue(name))
	r.SetSeverity(log.SeverityInfo)
	r.SetSeverityText("INFO")
	if warning {
		r.SetSeverity(log.SeverityWarn)
		r.SetSeverityText("WARN")
	}
	r.AddAttributes(fields...)
	t.logger.Emit(ctx, r)
}

func (t *Signals) start(ctx context.Context, name string, kind trace.SpanKind, fields ...attribute.KeyValue) context.Context {
	if t == nil || t.tracer == nil {
		return ctx
	}
	ctx, _ = t.tracer.Start(ctx, name, trace.WithSpanKind(kind), trace.WithAttributes(fields...))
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

// Only a W3C traceparent is persisted across asynchronous reconciliation.
// Never copy baggage or vendor-specific tracestate into the management store.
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

func (w *capture) WriteHeader(status int) {
	if w.status == 0 && (status >= 200 || status == http.StatusSwitchingProtocols) {
		w.status = status
	}
	w.ResponseWriter.WriteHeader(status)
}

func (w *capture) Write(b []byte) (int, error) {
	if w.status == 0 {
		w.status = http.StatusOK
	}
	return w.ResponseWriter.Write(b)
}

func (w *capture) Unwrap() http.ResponseWriter { return w.ResponseWriter }

// Handler is installed on matched leader routes, not on the standby relay.
// The metric label comes from the registered pattern, never the request URI.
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
		started := time.Now()
		ctx := r.Context()
		// Metrics-only exports can still correlate exemplars to a sampled
		// upstream trace without creating a local span.
		if t.tracer != nil || r.Header.Get("traceparent") != "" {
			ctx = propagation.TraceContext{}.Extract(ctx, propagation.HeaderCarrier(r.Header))
			ctx = t.start(ctx, pattern, trace.SpanKindServer, attrs...)
			r = r.WithContext(ctx)
		}
		out := &capture{ResponseWriter: w}
		defer func() {
			status := out.status
			if status == 0 {
				status = http.StatusOK
			}
			if options != nil {
				opt := options(status)
				t.metrics.requests.Add(ctx, 1, opt)
				t.metrics.apiTime.Record(ctx, time.Since(started).Seconds(), opt)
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

func (t *Signals) Controller(ctx context.Context, leader bool) {
	if t == nil {
		return
	}
	t.Leadership(ctx, leader, false)
	if leader && t.metrics != nil {
		t.metrics.leadership.Add(ctx, 1)
	}
	t.event(ctx, "agentcd.leadership.changed", false, attribute.Bool("leader", leader))
}
func (t *Signals) Recovery(ctx context.Context) (context.Context, func(error)) {
	start := time.Now()
	ctx = t.start(ctx, "agentcd.controller.recovery", trace.SpanKindInternal)
	return ctx, func(err error) {
		if t == nil {
			return
		}
		ok := attribute.Bool("success", err == nil)
		if t.metrics != nil {
			t.metrics.recoveryTime.Record(ctx, time.Since(start).Seconds(), metric.WithAttributes(ok))
		}
		t.event(ctx, "agentcd.controller.recovery", err != nil, ok)
		t.finish(ctx, err != nil, ok)
	}
}
func (t *Signals) Command(ctx context.Context, kind string) (context.Context, func(v.Response, error)) {
	if t == nil {
		return ctx, func(v.Response, error) {}
	}
	start := time.Now()
	command := attribute.String("command", kind)
	ctx = t.start(ctx, "agentcd.command", trace.SpanKindInternal, command)
	return ctx, func(reply v.Response, err error) {
		result := "accepted"
		if err != nil {
			result = "rejected"
		} else if reply.Replayed {
			result = "replayed"
		}
		fields := []attribute.KeyValue{command, attribute.String("outcome", result)}
		if t.metrics != nil {
			opt := metric.WithAttributes(fields...)
			t.metrics.commands.Add(ctx, 1, opt)
			t.metrics.commandTime.Record(ctx, time.Since(start).Seconds(), opt)
		}
		var problem *v.Error
		if errors.As(err, &problem) {
			fields = append(fields, attribute.String("error.type", problem.Code))
		}
		fields = append(fields, attribute.String("agentcd.run.id", reply.RunID))
		t.event(ctx, "agentcd.command", err != nil, fields...)
		t.finish(ctx, err != nil, fields...)
	}
}

func (t *Signals) Operation(ctx context.Context, run, kind string, recovering bool) (context.Context, func(string)) {
	if t == nil {
		return ctx, func(string) {}
	}
	start := time.Now()
	op := attribute.String("operation", kind)
	recovered := attribute.Bool("recovering", recovering)
	id := attribute.String("agentcd.run.id", run)
	ctx = t.start(ctx, "agentcd.operation "+kind, trace.SpanKindInternal, op, recovered, id)
	return ctx, func(state string) {
		if ctx.Err() != nil {
			state = "Interrupted"
		}
		failed := state == v.Failed || state == v.Unknown || state == "Interrupted"
		s := attribute.String("state", state)
		if t.metrics != nil {
			opt := metric.WithAttributes(op, s, recovered)
			t.metrics.operations.Add(ctx, 1, opt)
			t.metrics.operationTime.Record(ctx, time.Since(start).Seconds(), opt)
		}
		t.event(ctx, "agentcd.operation", failed, id, op, s, recovered)
		t.finish(ctx, failed, s)
	}
}

// Observe committed transitions, not optimistic updates or journal replays.
func (t *Signals) Committed(ctx context.Context, prev, r *v.Run) {
	if t == nil || r == nil {
		return
	}
	first := prev == nil || prev.ID != r.ID
	if !first && prev.Finished() {
		return
	}
	run := attribute.String("agentcd.run.id", r.ID)
	kind := "workflow"
	if r.Repair != nil {
		kind = "repair"
	} else if r.AppMode != "" {
		kind = "management"
	} else if len(r.History) > 0 && (r.History[0].Event == "artifactRegistered" || r.History[0].Event == "alreadyRegistered") {
		kind = "registration"
	} else if len(r.History) > 0 {
		switch r.History[0].Event {
		case "subscribe", "ack", "unsubscribe":
			kind = "subscription"
		}
	}
	if rel := r.Release; rel != nil {
		kind = rel.Strategy
		if inc := rel.Incident; inc != nil && rel.Candidate.RunID == r.ID && (first || prev.Release == nil || prev.Release.Incident == nil) {
			code, action := attribute.String("reason", inc.Code), attribute.String("action", inc.Action)
			if t.metrics != nil {
				t.metrics.incidents.Add(ctx, 1, metric.WithAttributes(code, action))
			}
			t.event(ctx, "agentcd.release.incident", true, run, code, action)
		}
	}
	if first {
		t.event(ctx, "agentcd.run.started", false, run, attribute.String("strategy", kind))
	}
	if r.Restore != nil && (first || prev.Restore == nil || prev.Restore.State != r.Restore.State) {
		state := attribute.String("state", r.Restore.State)
		automatic := attribute.Bool("automatic", r.Release != nil && r.Release.Incident != nil && r.Release.Candidate.RunID == r.ID && r.Release.Incident.Action == "rollback")
		t.event(ctx, "agentcd.rollback", r.Restore.State == v.Failed, run, state, automatic)
		if t.metrics != nil && r.EndedAt != nil && !r.Restore.StartedAt.IsZero() {
			elapsed := max(0, r.EndedAt.Sub(r.Restore.StartedAt).Seconds())
			t.metrics.rollbackTime.Record(ctx, elapsed, metric.WithAttributes(state, automatic))
		}
	}
	if first || prev.State != r.State || prev.Control.Mode != r.Control.Mode {
		state := attribute.String("state", r.State)
		mode := attribute.String("control", r.Control.Mode)
		if t.metrics != nil {
			t.metrics.transitions.Add(ctx, 1, metric.WithAttributes(state, mode))
		}
		if !r.Finished() && !first {
			t.event(ctx, "agentcd.run.changed", r.State == v.Paused, run, state, mode)
		}
	}
	if !r.Finished() {
		return
	}
	result := r.State
	if r.Release != nil {
		result = r.Release.Result
	}
	if r.Restore != nil && r.Restore.State == v.Completed {
		result = "Restored"
	}
	elapsed := max(0, r.EndedAt.Sub(r.Created).Seconds())
	attrs := []attribute.KeyValue{attribute.String("strategy", kind), attribute.String("result", result)}
	if t.metrics != nil {
		opt := metric.WithAttributes(attrs...)
		t.metrics.runs.Add(ctx, 1, opt)
		t.metrics.runTime.Record(ctx, elapsed, opt)
	}
	t.event(ctx, "agentcd.run.finished", r.State != v.Completed, append(attrs, run, attribute.Float64("duration", elapsed))...)
}
func (t *Signals) Delivery(ctx context.Context, sink, run string) (context.Context, func(bool)) {
	if t == nil {
		return ctx, func(bool) {}
	}
	start := time.Now()
	dest := attribute.String("sink", sink)
	id := attribute.String("agentcd.run.id", run)
	ctx = t.start(ctx, "agentcd.notification", trace.SpanKindClient, id, dest)
	return ctx, func(ok bool) {
		success := attribute.Bool("success", ok)
		if t.metrics != nil {
			opt := metric.WithAttributes(dest, success)
			t.metrics.deliveries.Add(ctx, 1, opt)
			t.metrics.deliveryTime.Record(ctx, time.Since(start).Seconds(), opt)
		}
		t.event(ctx, "agentcd.notification", !ok, id, dest, success)
		t.finish(ctx, !ok, success)
	}
}

func (t *Signals) Registry(ctx context.Context) (context.Context, func(string, int, int)) {
	if t == nil {
		return ctx, func(string, int, int) {}
	}
	started := time.Now()
	ctx = t.start(ctx, "agentcd.registry.sync", trace.SpanKindClient)
	return ctx, func(code string, added, rejected int) {
		ok := code == ""
		success := attribute.Bool("success", ok)
		if t.metrics != nil {
			opt := metric.WithAttributes(success)
			t.metrics.catalog.Add(ctx, 1, opt)
			t.metrics.registryTime.Record(ctx, time.Since(started).Seconds(), opt)
			if added > 0 {
				t.metrics.artifacts.Add(ctx, int64(added), metric.WithAttributes(attribute.String("outcome", "added")))
			}
			if rejected > 0 {
				t.metrics.artifacts.Add(ctx, int64(rejected), metric.WithAttributes(attribute.String("outcome", "rejected")))
			}
		}
		fields := []attribute.KeyValue{success, attribute.Int("added", added), attribute.Int("rejected", rejected)}
		if !ok {
			fields = append(fields, attribute.String("error.type", code))
		}
		if added > 0 || !ok {
			t.event(ctx, "agentcd.registry.sync", !ok, fields...)
		}
		t.finish(ctx, !ok, fields...)
	}
}
