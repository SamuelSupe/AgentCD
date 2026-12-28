package notification

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/store"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
)

// The event is accepted, but the first status checkpoint never reaches
// Kubernetes. Reconciliation must verify the existing Event on the next term.
type journal struct {
	store.Store
	run, notice store.Record
	interrupt   bool
}

func (j *journal) Get(_ context.Context, kind, id string) (store.Record, error) {
	if kind == store.Runs && id == j.run.Name {
		return j.run, nil
	}
	if kind == store.Notices && j.notice.Name == id {
		return j.notice, nil
	}
	return store.Record{}, store.NotFound
}
func (j *journal) List(_ context.Context, kind string) ([]store.Record, error) {
	if kind == store.Runs {
		return []store.Record{j.run}, nil
	}
	return nil, store.NotFound
}
func (j *journal) Create(_ context.Context, kind, id string, spec any) (store.Record, error) {
	raw, err := json.Marshal(spec)
	if kind != store.Notices || j.notice.Name != "" {
		return store.Record{}, store.Conflict
	}
	j.notice = store.Record{Name: id, Spec: raw}
	return j.notice, err
}
func (j *journal) Update(_ context.Context, kind string, row store.Record, state any) (store.Record, error) {
	if j.interrupt {
		j.interrupt = false
		return store.Record{}, errors.New("interrupted before checkpoint")
	}
	if kind != store.Notices || row.Name != j.notice.Name {
		return store.Record{}, store.Conflict
	}
	raw, err := json.Marshal(state)
	j.notice.Status = raw
	return j.notice, err
}

func TestCommittedIncidentSurvivesControllerAndSinkLoss(t *testing.T) {
	ctx := t.Context()
	now := time.Date(2026, 12, 27, 0, 0, 0, 0, time.UTC)
	target := v.Target{Namespace: "shop", App: "orders"}
	id := "run-recovery"
	fired := v.Run{ID: id, Target: target, Release: &v.ReleaseRecord{Candidate: v.VersionRef{RunID: id},
		Incident: &v.Incident{At: now, Code: "DECISION_TIMEOUT", StepID: "review25", Action: "rollback"}}}
	raw, err := json.Marshal(fired)
	if err != nil {
		t.Fatal(err)
	}
	db := &journal{run: store.Record{Name: id, Status: raw, UID: "uid"}, interrupt: true}
	events := fake.NewClientset().CoreV1().Events("agentcd")
	newSender := func() *Dispatcher {
		d := New(db, "test", "agentcd", events, func(context.Context) error { return nil })
		d.now = func() time.Time { return now }
		t.Cleanup(d.queue.ShutDown)
		return d
	}
	first := newSender()
	if err = first.backfill(ctx); err != nil || first.queue.Len() != 1 {
		t.Fatal("lost journal item", err)
	}
	if _, err = first.sync(ctx, id); err == nil {
		t.Fatal("checkpoint interruption ignored")
	}
	if list, err := events.List(ctx, metav1.ListOptions{}); err != nil || len(list.Items) != 1 {
		t.Fatal(list, err)
	}
	d := newSender()
	d.event = func(context.Context, Notice, string) string { return "Unavailable" }
	wait, err := d.sync(ctx, id)
	if err != nil || wait <= 0 {
		t.Fatal("missing retry", wait, err)
	}
	restarted := newSender()
	if again, err := restarted.sync(ctx, id); err != nil || again != wait {
		t.Fatal("lost backoff", again, err)
	}
	now = now.Add(wait)
	if after, err := restarted.sync(ctx, id); err != nil || after != 0 {
		t.Fatal("not delivered", after, err)
	}
	if after, err := restarted.sync(ctx, id); err != nil || after != 0 {
		t.Fatal("spurious redelivery", after, err)
	}
	var final Status
	if err = db.notice.Decode(nil, &final); err != nil || final.Phase != "Delivered" || final.Event.Attempts != 2 {
		t.Fatal(final, err)
	}
	if list, err := events.List(ctx, metav1.ListOptions{}); err != nil || len(list.Items) != 1 {
		t.Fatal("duplicate Warning", list, err)
	}
}

func TestWebhookLostReplyConsumesOneAttempt(t *testing.T) {
	var received atomic.Int32
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if _, err := io.Copy(io.Discard, r.Body); err != nil {
			t.Error(err)
			return
		}
		n := received.Add(1)
		if n > 1 && r.Header.Get("Idempotency-Key") != "event-2" {
			t.Error("delivery ID changed across attempts")
		}
		if n == 2 {
			// The receiver applied this delivery on a reused connection.
			conn, _, err := w.(http.Hijacker).Hijack()
			if err != nil {
				t.Error(err)
				return
			}
			conn.Close()
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	target := v.Target{Namespace: "shop", App: "orders"}
	hook := &Webhook{client: server.Client(), url: server.URL, route: "test", targets: []v.Target{target}}
	deliver := func(id string) string {
		return hook.DeliverEvent(t.Context(), "local", target, v.DeliveryEvent{ID: id, Hook: "test", Type: "release.completed"})
	}
	if code := deliver("event-1"); code != "" {
		t.Fatal(code)
	}
	if code := deliver("event-2"); code != "TransportError" || received.Load() != 2 {
		t.Fatalf("lost reply must reach the retry queue, requests=%d code=%q", received.Load(), code)
	}
	if code := deliver("event-2"); code != "" || received.Load() != 3 {
		t.Fatalf("explicit redelivery failed, requests=%d code=%q", received.Load(), code)
	}
}

func TestWarningMustMatchCommittedIncident(t *testing.T) {
	ctx := t.Context()
	events := fake.NewClientset().CoreV1().Events("agentcd")
	publish := warningEvents(events, "agentcd")
	notice := Notice{RunID: "run-1", Code: "SIGNAL_LOST", Action: "pause", At: time.Now().UTC()}
	if e := publish(ctx, notice, "previous"); e != "" {
		t.Fatal(e)
	}
	if e := publish(ctx, notice, "current"); e != "EventConflict" {
		t.Fatalf("mistook previous run for a receipt: %s", e)
	}
}

func TestSyncSingleClockSnapshotNeverDropsWarning(t *testing.T) {
	ctx := t.Context()
	base := time.Date(2026, 12, 27, 0, 0, 0, 0, time.UTC)
	target := v.Target{Namespace: "shop", App: "orders"}
	id := "run-clock-boundary"
	fired := v.Run{ID: id, Target: target, Release: &v.ReleaseRecord{Candidate: v.VersionRef{RunID: id},
		Incident: &v.Incident{At: base, Code: "DECISION_TIMEOUT", StepID: "review25", Action: "rollback"}}}
	rawRun, _ := json.Marshal(fired)
	want := Notice{ID: v.Hash("test/" + id + "/circuit"), Cluster: "test", RunID: id, Target: target, StepID: "review25", Code: "DECISION_TIMEOUT", Action: "rollback", At: base}
	rawSpec, _ := json.Marshal(want)
	nextAt := base.Add(time.Millisecond)
	rawStatus, _ := json.Marshal(Status{Phase: "Pending", Event: Receipt{Attempts: 1, Next: &nextAt, Error: "Unavailable"}})
	db := &journal{
		run:    store.Record{Name: id, Status: rawRun, UID: "uid"},
		notice: store.Record{Name: id, Spec: rawSpec, Status: rawStatus, UID: "nuid"},
	}
	d := New(db, "test", "agentcd", fake.NewClientset().CoreV1().Events("agentcd"), func(context.Context) error { return nil })
	t.Cleanup(d.queue.ShutDown)
	// First d.now() is just before r.Next; a second call would cross past r.Next.
	calls := 0
	d.now = func() time.Time {
		calls++
		if calls == 1 {
			return nextAt.Add(-time.Nanosecond)
		}
		return nextAt.Add(time.Second)
	}
	delay, err := d.sync(ctx, id)
	if err != nil || delay <= 0 {
		t.Fatalf("BUG-03 regression: undelivered warning returned delay=%v err=%v", delay, err)
	}
}
