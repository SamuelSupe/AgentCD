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
)

func New(db store.Store, cluster, namespace string, events coretyped.EventInterface, check func(context.Context) error) *Dispatcher {
	return &Dispatcher{pending: map[string]bool{}, db: db, cluster: cluster, now: time.Now, check: check, event: warningEvents(events, namespace), queue: workqueue.NewTypedRateLimitingQueue(workqueue.NewTypedItemExponentialFailureRateLimiter[string](time.Second, time.Minute))}
}
func (d *Dispatcher) track(id string, active bool) {
	contract.DoIf(d.Telemetry.HasMetrics(), func() {
		d.pendingMu.Lock()
		contract.PutIf(d.pending, active, id, true)
		contract.DoIf(!active, func() { delete(d.pending, id) })
		n := len(d.pending)
		d.pendingMu.Unlock()
		d.Telemetry.PendingNotices(context.Background(), n)
	})
}
func (d *Dispatcher) Enqueue(id string) {
	d.track(id, true)
	d.queue.Add(id)
}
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
	defer contract.Catch(&err)
	source, rerr := d.db.Get(ctx, store.Runs, id)
	contract.Ensure(!errors.Is(rerr, store.NotFound), nil)
	run := v.Run{}
	contract.Check(rerr)
	contract.Check(source.Decode(nil, &run))
	contract.Ensuref(run.ID == id && run.Release != nil && run.Release.Candidate.RunID == id && run.Release.Incident != nil, "missing committed incident")
	i := run.Release.Incident
	want := Notice{v.Hash(d.cluster + "/" + id + "/circuit"), d.cluster, id, run.Target, i.StepID, i.Code, i.Action, i.At}
	row, rerr := d.db.Get(ctx, store.Notices, id)
	if errors.Is(rerr, store.NotFound) {
		cur, gerr := d.db.Get(ctx, store.Runs, id)
		contract.Ensure(!errors.Is(gerr, store.NotFound), nil)
		contract.Ensuref(contract.Must(cur, gerr).UID == source.UID, "notification source changed")
		row = contract.Must(store.Ensure(ctx, d.db, store.Notices, id, want))
	} else {
		contract.Check(rerr)
	}
	n, s := Notice{}, Status{}
	contract.Check(row.Decode(&n, &s))
	contract.Ensuref(n == want && s.Event.Attempts >= 0, "invalid Warning receipt")
	if r := &s.Event; r.Delivered != nil {
		return 0, nil
	} else if now := d.now(); r.Next != nil && now.Before(*r.Next) {
		return max(time.Nanosecond, r.Next.Sub(now)), nil
	} else {
		send, cancel := context.WithTimeout(ctx, 4*time.Second)
		defer cancel()
		contract.Check(d.check(send))
		send, end := d.Telemetry.Delivery(send, "event", n.RunID)
		r.Error = d.event(send, n, source.UID)
		end(r.Error == "")
		contract.Check(ctx.Err())
		r.Attempts++
		at := d.now().UTC()
		if r.Error == "" {
			r.Delivered, r.Next, s.Phase = &at, nil, "Delivered"
		} else {
			delay = min(time.Second<<min(r.Attempts, 9), 5*time.Minute)
			r.Next, s.Phase = new(at.Add(delay)), "Pending"
			slog.Warn("Kubernetes Warning pending", "run", id, "reason", r.Error, "retryIn", delay)
		}
	}
	contract.Must(d.db.Update(ctx, store.Notices, row, s))
	return delay, nil
}
func warningEvents(events coretyped.EventInterface, namespace string) func(context.Context, Notice, string) string {
	return func(ctx context.Context, n Notice, uid string) string {
		at := metav1.NewTime(n.At)
		ev := &core.Event{ObjectMeta: metav1.ObjectMeta{Name: n.RunID + ".circuit", Namespace: namespace}, Source: core.EventSource{Component: "agentcd"}, InvolvedObject: core.ObjectReference{APIVersion: v.Group + "/" + v.Version, Kind: "WorkflowRun", Namespace: namespace, Name: n.RunID, UID: types.UID(uid)}, Type: core.EventTypeWarning, Reason: "ReleaseCircuitOpened", FirstTimestamp: at, LastTimestamp: at, Count: 1, Message: fmt.Sprintf("%s %s at %s. Policy action %s. Inspect run %s.", n.Target.String(), n.Code, n.StepID, n.Action, n.RunID)}
		if _, err := events.Create(ctx, ev, metav1.CreateOptions{}); apierrors.IsAlreadyExists(err) {
			if cur, gerr := events.Get(ctx, ev.Name, metav1.GetOptions{}); gerr != nil {
				return string(apierrors.ReasonForError(gerr))
			} else if cur.InvolvedObject != ev.InvolvedObject || cur.Reason != ev.Reason || cur.Message != ev.Message || cur.Type != ev.Type {
				return "EventConflict"
			}
		} else if err != nil {
			return string(apierrors.ReasonForError(err))
		}
		return ""
	}
}
func LoadEventWebhook(path string) (w *Webhook, err error) {
	if path == "" {
		return nil, nil
	}
	defer contract.Catch(&err)
	var c struct {
		Attempts   *int       `json:"maxAttempts"`
		MaxPending *int       `json:"maxPendingSeconds"`
		Targets    []v.Target `json:"targets"`
		Types      []string   `json:"eventTypes"`
		URL        string     `json:"url"`
		Token      string     `json:"token"`
		CA         string     `json:"caPEM"`
	}
	contract.Ensuref(contract.Strict(contract.Must(os.ReadFile(path)), &c) == nil, "invalid webhook JSON")
	u, uerr := url.Parse(c.URL)
	roots, attempts, maxPending := x509.NewCertPool(), contract.Deref(c.Attempts), contract.Deref(c.MaxPending)
	contract.Ensuref((c.Attempts == nil || attempts >= 1 && attempts <= 32) && (c.MaxPending == nil || maxPending >= 5 && maxPending <= 86400) && len(c.Targets) > 0 && len(c.Targets) <= 1024 && !slices.ContainsFunc(c.Targets, func(t v.Target) bool { return workflow.Target(t) != nil }) && !slices.ContainsFunc(c.Types, func(k string) bool { return !slices.Contains(v.EventTypes, k) }) && uerr == nil && u.Scheme == "https" && u.Hostname() != "" && u.User == nil && u.Fragment == "" && !strings.ContainsAny(c.Token, "\r\n") && roots.AppendCertsFromPEM([]byte(c.CA)), "invalid HTTPS webhook configuration")
	return &Webhook{attempts, maxPending, c.Targets, c.Types, c.URL, c.Token, v.Hash(c.URL), &http.Client{Timeout: 3 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }, Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}, IdleConnTimeout: time.Minute}}}, nil
}
func (w *Webhook) Route() string          { return contract.Deref(w).route }
func (w *Webhook) MaxAttempts() int       { return contract.Deref(w).attempts }
func (w *Webhook) MaxPendingSeconds() int { return contract.Deref(w).maxPending }
func (w *Webhook) Matches(t v.Target, kind string) bool {
	return w != nil && slices.Contains(w.targets, t) && (len(w.types) == 0 || slices.Contains(w.types, kind))
}
func (w *Webhook) DeliverEvent(ctx context.Context, cluster string, t v.Target, event v.DeliveryEvent) (reason string) {
	if !w.Matches(t, event.Type) || w.route != event.Hook {
		return "RouteUnavailable"
	}
	event.Hook = ""
	if data, err := json.Marshal(map[string]any{"cluster": cluster, "target": t, "event": event}); err != nil {
		return "EncodeFailed"
	} else if req, err := http.NewRequestWithContext(ctx, http.MethodPost, w.url, bytes.NewReader(data)); err != nil {
		return "RequestFailed"
	} else {
		req.Header, req.GetBody = http.Header{"Content-Type": {"application/json"}, "Idempotency-Key": {event.ID}}, nil
		contract.PutIf(req.Header, w.token != "", "Authorization", []string{"Bearer " + w.token})
		resp, err := w.client.Do(req)
		if err != nil {
			return "TransportError"
		}
		defer resp.Body.Close()
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		return contract.Pick(resp.StatusCode/100 != 2, fmt.Sprintf("HTTP_%d", resp.StatusCode), "")
	}
}
