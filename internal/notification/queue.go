// Package notification records Kubernetes Warnings for committed incidents.
// HTTPS delivery uses the controller event log exclusively.
package notification

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/store"
	"agentcd/internal/telemetry"
	coretyped "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/client-go/util/workqueue"
)

type Notice struct {
	ID      string    `json:"id"`
	Cluster string    `json:"cluster"`
	RunID   string    `json:"runId"`
	Target  v.Target  `json:"target"`
	StepID  string    `json:"stepId"`
	Code    string    `json:"code"`
	Action  string    `json:"action"`
	At      time.Time `json:"at"`
}
type Receipt struct {
	Attempts  int        `json:"attempts"`
	Delivered *time.Time `json:"deliveredAt,omitempty"`
	Next      *time.Time `json:"nextAttemptAt,omitempty"`
	Error     string     `json:"lastError,omitempty"`
}
type Status struct {
	Phase string  `json:"phase"`
	Event Receipt `json:"event"`
}

type Dispatcher struct {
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

func New(db store.Store, cluster, namespace string, events coretyped.EventInterface, check func(context.Context) error) *Dispatcher {
	return &Dispatcher{
		pending: map[string]bool{}, db: db, cluster: cluster, now: time.Now, check: check, event: warningEvents(events, namespace),
		queue: workqueue.NewTypedRateLimitingQueue(workqueue.NewTypedItemExponentialFailureRateLimiter[string](time.Second, time.Minute)),
	}
}

// Count distinct incidents including in-flight sends and delayed retries.
// workqueue.Len alone omits both.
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

// Backfill from the journal once per term, including runs archived between
// committing an incident and creating its notification. Retrying a partial
// list is safe because delivery receipts live in Kubernetes.
func (d *Dispatcher) backfill(ctx context.Context) error {
	return store.Walk(ctx, d.db, store.Runs, func(row store.Record) error {
		var r struct {
			Release *struct {
				Candidate struct {
					RunID string `json:"runId"`
				} `json:"candidate"`
				Incident *struct{} `json:"incident"`
			} `json:"release"`
		}
		if err := row.Decode(nil, &r); err != nil {
			// An unreadable archive must not starve later pending incidents.
			slog.Warn("invalid notification source", "run", row.Name)
			return nil
		}
		if r.Release != nil && r.Release.Incident != nil && r.Release.Candidate.RunID == row.Name {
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
			for {
				id, stop := d.queue.Get()
				if stop {
					return
				}
				if ctx.Err() == nil {
					after, err := d.sync(ctx, id)
					if err != nil && ctx.Err() == nil {
						slog.Warn("notification state unavailable, retrying", "run", id, "error", fmt.Sprintf("%T", err))
						d.queue.AddRateLimited(id)
					} else {
						d.queue.Forget(id)
						if after > 0 {
							d.queue.AddAfter(id, after)
						} else if err == nil {
							d.track(id, false)
						}
					}
				}
				d.queue.Done(id)
			}
		})
	}
	for ctx.Err() == nil {
		if err := d.backfill(ctx); err == nil {
			break
		}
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

func (d *Dispatcher) load(ctx context.Context, id string) (store.Record, Notice, Status, string, error) {
	var n Notice
	var s Status
	source, err := d.db.Get(ctx, store.Runs, id)
	if err != nil {
		return store.Record{}, n, s, "", err
	}
	var r v.Run
	if err = source.Decode(nil, &r); err != nil {
		return store.Record{}, n, s, "", err
	}
	if r.ID != id || r.Release == nil || r.Release.Candidate.RunID != id || r.Release.Incident == nil {
		return store.Record{}, n, s, "", errors.New("missing committed incident")
	}
	i := r.Release.Incident
	want := Notice{ID: v.Hash(d.cluster + "/" + id + "/circuit"), Cluster: d.cluster, RunID: id, Target: r.Target,
		StepID: i.StepID, Code: i.Code, Action: i.Action, At: i.At}
	row, err := d.db.Get(ctx, store.Notices, id)
	if errors.Is(err, store.NotFound) {
		// Retention deletes the source first. A stale backfill must never
		// recreate a delivered receipt after both records were reclaimed.
		current, readErr := d.db.Get(ctx, store.Runs, id)
		if readErr != nil {
			return row, n, s, "", readErr
		}
		if current.UID != source.UID {
			return row, n, s, "", errors.New("notification source changed")
		}
		row, err = store.Ensure(ctx, d.db, store.Notices, id, want)
	}
	if err == nil {
		err = row.Decode(&n, &s)
	}
	if err != nil {
		return row, n, s, "", err
	}
	if n != want || s.Event.Attempts < 0 {
		return row, n, s, "", errors.New("invalid Warning receipt")
	}
	return row, n, s, source.UID, nil
}

func (d *Dispatcher) sync(ctx context.Context, id string) (time.Duration, error) {
	row, n, s, uid, err := d.load(ctx, id)
	if errors.Is(err, store.NotFound) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	r := &s.Event
	if r.Delivered != nil {
		return 0, nil
	}
	if r.Next != nil && d.now().Before(*r.Next) {
		return r.Next.Sub(d.now()), nil
	}
	send, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	if err = d.check(send); err != nil {
		return 0, err
	}
	send, end := d.Telemetry.Delivery(send, "event", n.RunID)
	r.Error = d.event(send, n, uid)
	end(r.Error == "")
	if ctx.Err() != nil {
		return 0, ctx.Err()
	}
	r.Attempts++
	at := d.now().UTC()
	var delay time.Duration
	if r.Error == "" {
		r.Delivered, r.Next, s.Phase = &at, nil, "Delivered"
	} else {
		delay = min(time.Second<<min(r.Attempts, 9), 5*time.Minute)
		due := at.Add(delay)
		r.Next, s.Phase = &due, "Pending"
		slog.Warn("Kubernetes Warning pending", "run", id, "reason", r.Error, "retryIn", delay)
	}
	_, err = d.db.Update(ctx, store.Notices, row, s)
	return delay, err
}
