// Package notification records Kubernetes Warnings for committed incidents.
package notification

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/contract"
	"agentcd/internal/store"
	"agentcd/internal/telemetry"
	"agentcd/internal/workflow"
	core "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	coretyped "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/client-go/util/workqueue"
)

type (
	Notice struct {
		ID      string    `json:"id"`
		Cluster string    `json:"cluster"`
		RunID   string    `json:"runId"`
		Target  v.Target  `json:"target"`
		StepID  string    `json:"stepId"`
		Code    string    `json:"code"`
		Action  string    `json:"action"`
		At      time.Time `json:"at"`
	}
	Receipt struct {
		Attempts  int        `json:"attempts"`
		Delivered *time.Time `json:"deliveredAt,omitempty"`
		Next      *time.Time `json:"nextAttemptAt,omitempty"`
		Error     string     `json:"lastError,omitempty"`
	}
	Status struct {
		Phase string  `json:"phase"`
		Event Receipt `json:"event"`
	}
	Dispatcher struct {
		Telemetry *telemetry.Signals
		pendingMu sync.Mutex
		pending   map[string]bool
		db        store.Store
		cluster   string
		queue     workqueue.TypedRateLimitingInterface[string]
		now       func() time.Time
		event     func(context.Context, Notice, string) string
		check     func(context.Context) error
	}
	Webhook struct {
		attempts, maxPending int
		targets              []v.Target
		types                []string
		url, token, route    string
		client               *http.Client
	}
	failErr struct{ err error }
)

func catch(err *error) {
	if r := recover(); r != nil {
		if f, ok := r.(failErr); ok {
			*err = f.err
		} else {
			panic(r)
		}
	}
}
func must[T any](x T, err error) T {
	if err != nil {
		panic(failErr{err})
	}
	return x
}
func ensure(ok bool, msg string) {
	if !ok {
		panic(failErr{errors.New(msg)})
	}
}
func New(db store.Store, cluster, namespace string, events coretyped.EventInterface, check func(context.Context) error) *Dispatcher {
	return &Dispatcher{
		pending: map[string]bool{}, db: db, cluster: cluster, now: time.Now, check: check, event: warningEvents(events, namespace),
		queue: workqueue.NewTypedRateLimitingQueue(workqueue.NewTypedItemExponentialFailureRateLimiter[string](time.Second, time.Minute)),
	}
}
func (d *Dispatcher) track(id string, active bool) {
	if !d.Telemetry.HasMetrics() {
		return
	}
	d.pendingMu.Lock()
	defer d.pendingMu.Unlock()
	if active {
		d.pending[id] = true
	} else {
		delete(d.pending, id)
	}
	d.Telemetry.PendingNotices(context.Background(), len(d.pending))
}
func (d *Dispatcher) Enqueue(id string) { d.track(id, true); d.queue.Add(id) }
func (d *Dispatcher) backfill(ctx context.Context) error {
	return store.Walk(ctx, d.db, store.Runs, func(row store.Record) error {
		var r v.Run
		if row.Decode(nil, &r) != nil {
			slog.Warn("invalid notification source", "run", row.Name)
		} else if r.Release != nil && r.Release.Incident != nil && r.Release.Candidate.RunID == row.Name {
			d.Enqueue(row.Name)
		}
		return nil
	})
}
func (d *Dispatcher) Run(ctx context.Context) {
	d.track("", false)
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			for id, stop := d.queue.Get(); !stop; id, stop = d.queue.Get() {
				if ctx.Err() == nil {
					if after, err := d.sync(ctx, id); err != nil && ctx.Err() == nil {
						slog.Warn("notification state unavailable, retrying", "run", id, "error", fmt.Sprintf("%T", err))
						d.queue.AddRateLimited(id)
					} else if d.queue.Forget(id); after > 0 {
						d.queue.AddAfter(id, after)
					} else if err == nil {
						d.track(id, false)
					}
				}
				d.queue.Done(id)
			}
		})
	}
	for ctx.Err() == nil && d.backfill(ctx) != nil {
		slog.Warn("notification journal scan failed, retrying")
		select {
		case <-ctx.Done():
		case <-time.After(5 * time.Second):
		}
	}
	<-ctx.Done()
	d.queue.ShutDown()
	wg.Wait()
}
func (d *Dispatcher) sync(ctx context.Context, id string) (delay time.Duration, err error) {
	defer catch(&err)
	source, rerr := d.db.Get(ctx, store.Runs, id)
	if errors.Is(rerr, store.NotFound) {
		return 0, nil
	}
	must(0, rerr)
	var run v.Run
	must(0, source.Decode(nil, &run))
	ensure(run.ID == id && run.Release != nil && run.Release.Candidate.RunID == id && run.Release.Incident != nil, "missing committed incident")
	i := run.Release.Incident
	want := Notice{v.Hash(d.cluster + "/" + id + "/circuit"), d.cluster, id, run.Target, i.StepID, i.Code, i.Action, i.At}
	row, rerr := d.db.Get(ctx, store.Notices, id)
	if errors.Is(rerr, store.NotFound) {
		cur, gerr := d.db.Get(ctx, store.Runs, id)
		if errors.Is(gerr, store.NotFound) {
			return 0, nil
		}
		ensure(must(cur, gerr).UID == source.UID, "notification source changed")
		row = must(store.Ensure(ctx, d.db, store.Notices, id, want))
	} else {
		must(0, rerr)
	}
	var n Notice
	var s Status
	must(0, row.Decode(&n, &s))
	ensure(n == want && s.Event.Attempts >= 0, "invalid Warning receipt")
	r := &s.Event
	if r.Delivered != nil {
		return 0, nil
	}
	if now := d.now(); r.Next != nil && now.Before(*r.Next) {
		return max(time.Nanosecond, r.Next.Sub(now)), nil
	}
	send, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	must(0, d.check(send))
	send, end := d.Telemetry.Delivery(send, "event", n.RunID)
	r.Error = d.event(send, n, source.UID)
	end(r.Error == "")
	must(0, ctx.Err())
	r.Attempts++
	at := d.now().UTC()
	if r.Error == "" {
		r.Delivered, r.Next, s.Phase = &at, nil, "Delivered"
	} else {
		delay = min(time.Second<<min(r.Attempts, 9), 5*time.Minute)
		due := at.Add(delay)
		r.Next, s.Phase = &due, "Pending"
		slog.Warn("Kubernetes Warning pending", "run", id, "reason", r.Error, "retryIn", delay)
	}
	must(d.db.Update(ctx, store.Notices, row, s))
	return delay, nil
}
func warningEvents(events coretyped.EventInterface, namespace string) func(context.Context, Notice, string) string {
	return func(ctx context.Context, n Notice, uid string) string {
		at := metav1.NewTime(n.At)
		ev := &core.Event{
			ObjectMeta:     metav1.ObjectMeta{Name: n.RunID + ".circuit", Namespace: namespace},
			InvolvedObject: core.ObjectReference{APIVersion: v.Group + "/" + v.Version, Kind: "WorkflowRun", Namespace: namespace, Name: n.RunID, UID: types.UID(uid)},
			Source:         core.EventSource{Component: "agentcd"}, Type: core.EventTypeWarning, Reason: "ReleaseCircuitOpened",
			Message:        fmt.Sprintf("%s %s at %s. Policy action %s. Inspect run %s.", n.Target.String(), n.Code, n.StepID, n.Action, n.RunID),
			FirstTimestamp: at, LastTimestamp: at, Count: 1,
		}
		_, err := events.Create(ctx, ev, metav1.CreateOptions{})
		if apierrors.IsAlreadyExists(err) {
			if cur, gerr := events.Get(ctx, ev.Name, metav1.GetOptions{}); gerr != nil {
				err = gerr
			} else if cur.InvolvedObject != ev.InvolvedObject || cur.Reason != ev.Reason || cur.Message != ev.Message || cur.Type != ev.Type {
				return "EventConflict"
			} else {
				err = nil
			}
		}
		if err != nil {
			return string(apierrors.ReasonForError(err))
		}
		return ""
	}
}
func optBound(p *int, lo, hi int, msg string) int {
	if p == nil {
		return 0
	}
	ensure(*p >= lo && *p <= hi, msg)
	return *p
}
func LoadEventWebhook(path string) (w *Webhook, err error) {
	if path == "" {
		return nil, nil
	}
	defer catch(&err)
	var c struct {
		Attempts   *int       `json:"maxAttempts"`
		MaxPending *int       `json:"maxPendingSeconds"`
		Targets    []v.Target `json:"targets"`
		Types      []string   `json:"eventTypes"`
		URL        string     `json:"url"`
		Token      string     `json:"token"`
		CA         string     `json:"caPEM"`
	}
	ensure(contract.Strict(must(os.ReadFile(path)), &c) == nil, "invalid webhook JSON")
	u, uerr := url.Parse(c.URL)
	roots := x509.NewCertPool()
	attempts := optBound(c.Attempts, 1, 32, "event webhook maxAttempts must be between 1 and 32 or omitted")
	maxPending := optBound(c.MaxPending, 5, 86400, "event webhook maxPendingSeconds must be between 5 and 86400 or omitted")
	ensure(len(c.Targets) > 0 && len(c.Targets) <= 1024 && !slices.ContainsFunc(c.Targets, func(t v.Target) bool { return workflow.Target(t) != nil }) &&
		!slices.ContainsFunc(c.Types, func(k string) bool { return !slices.Contains(v.EventTypes, k) }) &&
		uerr == nil && u.Scheme == "https" && u.Hostname() != "" && u.User == nil && u.Fragment == "" && !strings.ContainsAny(c.Token, "\r\n") &&
		roots.AppendCertsFromPEM([]byte(c.CA)), "invalid HTTPS webhook configuration")
	client := &http.Client{
		Timeout: 3 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}, IdleConnTimeout: time.Minute},
	}
	return &Webhook{attempts, maxPending, c.Targets, c.Types, c.URL, c.Token, v.Hash(c.URL), client}, nil
}
func wVal[T any](w *Webhook, fn func(*Webhook) T) (z T) {
	if w != nil {
		return fn(w)
	}
	return z
}
func (w *Webhook) Route() string    { return wVal(w, func(w *Webhook) string { return w.route }) }
func (w *Webhook) MaxAttempts() int { return wVal(w, func(w *Webhook) int { return w.attempts }) }
func (w *Webhook) MaxPendingSeconds() int {
	return wVal(w, func(w *Webhook) int { return w.maxPending })
}
func (w *Webhook) Matches(t v.Target, kind string) bool {
	return w != nil && slices.Contains(w.targets, t) && (len(w.types) == 0 || slices.Contains(w.types, kind))
}
func (w *Webhook) DeliverEvent(ctx context.Context, cluster string, t v.Target, event v.DeliveryEvent) string {
	if !w.Matches(t, event.Type) || w.route != event.Hook {
		return "RouteUnavailable"
	}
	event.Hook = ""
	data, err := json.Marshal(map[string]any{"cluster": cluster, "target": t, "event": event})
	if err != nil {
		return "EncodeFailed"
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, w.url, bytes.NewReader(data))
	if err != nil {
		return "RequestFailed"
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", event.ID)
	req.GetBody = nil
	if w.token != "" {
		req.Header.Set("Authorization", "Bearer "+w.token)
	}
	resp, err := w.client.Do(req)
	if err != nil {
		return "TransportError"
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	if resp.StatusCode/100 != 2 {
		return fmt.Sprintf("HTTP_%d", resp.StatusCode)
	}
	return ""
}
