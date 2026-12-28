package telemetry

import (
	"context"
	"errors"
	"net/http"
	"runtime/metrics"
	"sync"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

type instruments struct {
	backlogs                                                                                              sync.Map
	eventLag                                                                                              metric.Float64Histogram
	published, removed, patrol                                                                            metric.Int64Counter
	sweepTime                                                                                             metric.Float64Histogram
	requests, commands, runs, incidents, operations, deliveries, reconcileErrors, leadership, catalog     metric.Int64Counter
	apiTime, commandTime, runTime, rollbackTime, operationTime, reconcileTime, recoveryTime, deliveryTime metric.Float64Histogram
	outbound, transitions, artifacts                                                                      metric.Int64Counter
	outboundTime, registryTime                                                                            metric.Float64Histogram
	role, ready, notices                                                                                  atomic.Int64
	queues                                                                                                [len(queueNames)]atomic.Int64
}

var queueNames = [...]string{"active_targets", "pending_commands", "waiting_decisions", "running_operations", "dirty_targets"}

func newInstruments(m metric.Meter) (*instruments, error) {
	var failures []error
	check := func(err error) {
		if err != nil {
			failures = append(failures, err)
		}
	}
	counter := func(name, unit string) metric.Int64Counter {
		c, err := m.Int64Counter("agentcd."+name, metric.WithUnit(unit))
		check(err)
		return c
	}
	gauge := func(name, unit string) metric.Int64ObservableGauge {
		g, err := m.Int64ObservableGauge("agentcd."+name, metric.WithUnit(unit))
		check(err)
		return g
	}
	duration := func(name string) metric.Float64Histogram {
		h, err := m.Float64Histogram("agentcd."+name+".duration", metric.WithUnit("s"), metric.WithExplicitBucketBoundaries(.001, .005, .01, .025, .05, .1, .25, .5, 1, 2, 5, 10, 20, 30, 60, 120, 300, 600, 1800, 3600))
		check(err)
		return h
	}
	i := &instruments{
		eventLag: duration("events.delivery_lag"), published: counter("events.published", "{event}"), removed: counter("retention.removed", "{object}"),
		patrol: counter("patrol.checks", "{check}"), sweepTime: duration("retention.sweep"),
		requests: counter("api.requests", "{request}"), commands: counter("commands", "{command}"),
		runs: counter("runs", "{run}"), incidents: counter("incidents", "{incident}"), operations: counter("operations", "{operation}"),
		deliveries: counter("notification.attempts", "{attempt}"), reconcileErrors: counter("reconcile.errors", "{error}"),
		leadership: counter("leadership.acquisitions", "{election}"), catalog: counter("registry.syncs", "{sync}"), artifacts: counter("registry.versions", "{version}"),
		apiTime: duration("api.request"), commandTime: duration("command"), runTime: duration("run"), rollbackTime: duration("rollback"), operationTime: duration("operation"),
		reconcileTime: duration("reconcile"), recoveryTime: duration("controller.recovery"), deliveryTime: duration("notification.attempt"),
		outbound: counter("client.requests", "{request}"), outboundTime: duration("client.request"),
		transitions: counter("run.transitions", "{transition}"), registryTime: duration("registry.sync"),
	}
	goroutines := gauge("go.goroutines", "{goroutine}")
	heap := gauge("go.heap.alloc", "By")
	role := gauge("controller.leader", "1")
	ready := gauge("controller.ready", "1")
	notices := gauge("notification.pending", "{notification}")
	queues := gauge("controller.queue.depth", "{item}")
	webhooks := gauge("events.webhook.pending", "{event}")
	dead := gauge("events.webhook.dead", "{event}")
	oldest := gauge("events.webhook.oldest", "s")
	if len(failures) > 0 {
		return nil, errors.Join(failures...)
	}
	// Observe last-known values on every collection, including delta exports
	// and the first successful collection after a Collector outage.
	_, err := m.RegisterCallback(func(ctx context.Context, o metric.Observer) error {
		o.ObserveInt64(role, i.role.Load())
		o.ObserveInt64(ready, i.ready.Load())
		o.ObserveInt64(notices, i.notices.Load())
		var pending, failed, age int64
		i.backlogs.Range(func(_, value any) bool {
			x := value.(eventBacklog)
			pending += x.pending
			failed += x.dead
			if x.pending > 0 && !x.oldest.IsZero() {
				age = max(age, int64(time.Since(x.oldest).Seconds()))
			}
			return true
		})
		o.ObserveInt64(webhooks, pending)
		o.ObserveInt64(dead, failed)
		o.ObserveInt64(oldest, age)
		for n, name := range queueNames {
			o.ObserveInt64(queues, i.queues[n].Load(), metric.WithAttributes(attribute.String("queue", name)))
		}
		sample := []metrics.Sample{{Name: "/sched/goroutines:goroutines"}, {Name: "/memory/classes/heap/objects:bytes"}}
		metrics.Read(sample)
		for n, g := range []metric.Int64ObservableGauge{goroutines, heap} {
			if sample[n].Value.Kind() == metrics.KindUint64 {
				o.ObserveInt64(g, int64(sample[n].Value.Uint64()))
			}
		}
		return nil
	}, goroutines, heap, role, ready, notices, queues, webhooks, dead, oldest)
	return i, err
}

type eventBacklog struct {
	pending, dead int64
	oldest        time.Time
}

// Aggregate by process. Keep target names out of exported attributes.
func (t *Signals) EventBacklog(id string, pending, dead int64, oldest time.Time) {
	if !t.HasMetrics() {
		return
	}
	if pending == 0 && dead == 0 {
		t.metrics.backlogs.Delete(id)
		return
	}
	t.metrics.backlogs.Store(id, eventBacklog{pending, dead, oldest})
}

func (t *Signals) EventLag(ctx context.Context, age time.Duration) {
	if t.HasMetrics() {
		t.metrics.eventLag.Record(ctx, max(0, age.Seconds()))
	}
}

func (t *Signals) HasMetrics() bool { return t != nil && t.metrics != nil }

func (t *Signals) Leadership(ctx context.Context, active, ready bool) {
	if !t.HasMetrics() {
		return
	}
	var role, ok int64
	if active {
		role = 1
	}
	if ready {
		ok = 1
	}
	if !active {
		t.metrics.backlogs.Clear()
	}
	t.metrics.role.Store(role)
	t.metrics.ready.Store(ok)
}

func (t *Signals) Queues(ctx context.Context, active, pending, waiting, workers, dirty int) {
	if !t.HasMetrics() {
		return
	}
	for n, count := range [...]int{active, pending, waiting, workers, dirty} {
		t.metrics.queues[n].Store(int64(count))
	}
}

func (t *Signals) PendingNotices(ctx context.Context, n int) {
	if t.HasMetrics() {
		t.metrics.notices.Store(int64(n))
	}
}
func (t *Signals) Reconcile(ctx context.Context, start time.Time, full bool) {
	if t.HasMetrics() {
		t.metrics.reconcileTime.Record(ctx, time.Since(start).Seconds(), metric.WithAttributes(attribute.Bool("full", full)))
	}
}
func (t *Signals) ReconcileError(ctx context.Context, stage string) {
	if t.HasMetrics() {
		t.metrics.reconcileErrors.Add(ctx, 1, metric.WithAttributes(attribute.String("stage", stage)))
	}
}

// Build immutable options once per registered route or client method. Keep
// uncommon status codes out of the cache so its size never depends on input.
type requestOptions func(int) metric.MeasurementOption

func newRequestOptions(method, dimension attribute.KeyValue) requestOptions {
	build := func(status int) metric.MeasurementOption {
		return metric.WithAttributes(method, dimension, attribute.Int("http.response.status_code", status))
	}
	common := [...]metric.MeasurementOption{build(http.StatusOK), build(http.StatusCreated), build(http.StatusAccepted)}
	return func(status int) metric.MeasurementOption {
		if status >= http.StatusOK && status <= http.StatusAccepted {
			return common[status-http.StatusOK]
		}
		return build(status)
	}
}

// Transport aggregates transport calls by a fixed component name. Do not
// include the URL, Kubernetes resource names or credentials in any signal.
func (t *Signals) Transport(component string, next http.RoundTripper) http.RoundTripper {
	if !t.HasMetrics() {
		return next
	}
	options := make(map[string]requestOptions)
	dimension := attribute.String("component", component)
	for _, method := range []string{http.MethodGet, http.MethodHead, http.MethodPatch, http.MethodPost, http.MethodPut, http.MethodDelete, "_OTHER"} {
		options[method] = newRequestOptions(attribute.String("http.request.method", method), dimension)
	}
	return &clientMetrics{t.metrics, options, next}
}

type clientMetrics struct {
	metrics *instruments
	options map[string]requestOptions
	next    http.RoundTripper
}

func (c *clientMetrics) RoundTrip(r *http.Request) (*http.Response, error) {
	start := time.Now()
	resp, err := c.next.RoundTrip(r)
	status := 0
	if resp != nil {
		status = resp.StatusCode
	}
	options := c.options[r.Method]
	if options == nil {
		options = c.options["_OTHER"]
	}
	opt := options(status)
	c.metrics.outbound.Add(r.Context(), 1, opt)
	c.metrics.outboundTime.Record(r.Context(), time.Since(start).Seconds(), opt)
	return resp, err
}

func (t *Signals) Published(ctx context.Context, n int64) {
	if t.HasMetrics() && n > 0 {
		t.metrics.published.Add(ctx, n)
	}
}
func (t *Signals) Patrol(ctx context.Context, mode, status string) {
	if t.HasMetrics() {
		t.metrics.patrol.Add(ctx, 1, metric.WithAttributes(attribute.String("mode", mode), attribute.String("status", status)))
	}
}
func (t *Signals) Removed(ctx context.Context, kind string) {
	if t.HasMetrics() {
		t.metrics.removed.Add(ctx, 1, metric.WithAttributes(attribute.String("kind", kind)))
	}
}
func (t *Signals) Sweep(ctx context.Context, start time.Time, success bool) {
	if t.HasMetrics() {
		t.metrics.sweepTime.Record(ctx, time.Since(start).Seconds(), metric.WithAttributes(attribute.Bool("success", success)))
	}
}
