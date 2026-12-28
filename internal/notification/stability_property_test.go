package notification

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/store"
	"k8s.io/client-go/kubernetes/fake"
)

type stabPropStore struct {
	store.Store
	mu     sync.Mutex
	run    store.Record
	notice store.Record
}

func (s *stabPropStore) Get(_ context.Context, kind, id string) (store.Record, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if kind == store.Runs && id == s.run.Name {
		return s.run, nil
	}
	if kind == store.Notices && s.notice.Name == id {
		return s.notice, nil
	}
	return store.Record{}, store.NotFound
}
func (s *stabPropStore) List(_ context.Context, kind string) ([]store.Record, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if kind == store.Runs {
		return []store.Record{s.run}, nil
	}
	return nil, nil
}
func (s *stabPropStore) Create(_ context.Context, kind, id string, spec any) (store.Record, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if kind != store.Notices || s.notice.Name != "" {
		return store.Record{}, store.Conflict
	}
	raw, err := json.Marshal(spec)
	if err != nil {
		return store.Record{}, err
	}
	s.notice = store.Record{Name: id, UID: "n-" + id, Version: "1", Spec: raw}
	return s.notice, nil
}
func (s *stabPropStore) Update(_ context.Context, kind string, row store.Record, state any) (store.Record, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if kind != store.Notices || row.Name != s.notice.Name {
		return store.Record{}, store.Conflict
	}
	raw, err := json.Marshal(state)
	if err != nil {
		return store.Record{}, err
	}
	s.notice.Status = raw
	s.notice.Version += "x"
	return s.notice, nil
}
func (s *stabPropStore) status() (Status, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var st Status
	return st, s.notice.Decode(nil, &st)
}

func TestPropertySTAB04SingleClockNoDroppedWarnings(t *testing.T) {
	rng := rand.New(rand.NewPCG(0x57ab04c1, 0xce010001))
	ctx := t.Context()
	base := time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC)
	target := v.Target{Namespace: "shop", App: "orders"}

	const iterations = 250
	for i := range iterations {
		id := fmt.Sprintf("run-prop-%d", i)
		fired := v.Run{
			ID:     id,
			Target: target,
			Release: &v.ReleaseRecord{
				Candidate: v.VersionRef{RunID: id},
				Incident:  &v.Incident{At: base, Code: "DECISION_TIMEOUT", StepID: "review25", Action: "rollback"},
			},
		}
		rawRun, err := json.Marshal(fired)
		if err != nil {
			t.Fatal(err)
		}
		want := Notice{
			ID:      v.Hash("test/" + id + "/circuit"),
			Cluster: "test",
			RunID:   id,
			Target:  target,
			StepID:  "review25",
			Code:    "DECISION_TIMEOUT",
			Action:  "rollback",
			At:      base,
		}
		rawSpec, _ := json.Marshal(want)

		// r.Next offset spans [-1ms, +5ms] including tight boundary offsets (0, 1ns, -1ns).
		var offset time.Duration
		switch rng.IntN(5) {
		case 0:
			offset = 0
		case 1:
			offset = time.Nanosecond
		case 2:
			offset = -time.Nanosecond
		case 3:
			offset = time.Duration(rng.Int64N(int64(time.Millisecond))) // [0, 1ms)
		case 4:
			offset = time.Duration(rng.Int64N(int64(6*time.Millisecond))) - time.Millisecond // [-1ms, +5ms)
		}
		nextAt := base.Add(offset)
		rawStatus, _ := json.Marshal(Status{
			Phase: "Pending",
			Event: Receipt{Attempts: 1, Next: &nextAt, Error: "Unavailable"},
		})

		db := &stabPropStore{
			run:    store.Record{Name: id, Status: rawRun, UID: "ruid"},
			notice: store.Record{Name: id, Spec: rawSpec, Status: rawStatus, UID: "nuid", Version: "1"},
		}
		d := New(db, "test", "agentcd", fake.NewClientset().CoreV1().Events("agentcd"), func(context.Context) error { return nil })
		t.Cleanup(d.queue.ShutDown)

		// Monotonic advancing fake clock: each call advances by random delta in [0, 5ms].
		// Pre-sample deltas deterministically so failures log exact clock progression.
		deltas := make([]time.Duration, 8)
		for k := range deltas {
			deltas[k] = time.Duration(rng.Int64N(int64(5*time.Millisecond) + 1))
		}
		cur := base
		calls := 0
		d.now = func() time.Time {
			if calls > 0 {
				delta := deltas[min(calls-1, len(deltas)-1)]
				cur = cur.Add(delta)
			}
			calls++
			return cur
		}

		deliverErr := ""
		if rng.IntN(2) == 0 {
			deliverErr = "Unavailable"
		}
		d.event = func(context.Context, Notice, string) string { return deliverErr }

		after, syncErr := d.sync(ctx, id)
		if syncErr != nil {
			t.Fatalf("case=%d offset=%v deltas=%v: unexpected sync error: %v", i, offset, deltas, syncErr)
		}
		st, decErr := db.status()
		if decErr != nil {
			t.Fatalf("case=%d: decode status: %v", i, decErr)
		}

		// Core STAB-04 / CE-1 invariant:
		// Whenever err == nil, EITHER delivery succeeded (r.Delivered != nil && Phase == "Delivered") OR after > 0!
		if st.Event.Delivered == nil && after <= 0 {
			t.Fatalf("STAB-04/CE-1 violation case=%d offset=%v deliverErr=%q clockCalls=%d deltas=%v: undelivered warning returned after=%v (would be dropped by Run!)",
				i, offset, deliverErr, calls, deltas, after)
		}
		if st.Event.Delivered != nil && (after != 0 || st.Phase != "Delivered") {
			t.Fatalf("case=%d offset=%v: delivered warning returned after=%v phase=%q", i, offset, after, st.Phase)
		}
	}

	// End-to-end Run() verification: a warning right on the clock boundary is never dropped and reaches Delivered.
	const runCases = 20
	for i := range runCases {
		id := fmt.Sprintf("run-e2e-%d", i)
		fired := v.Run{
			ID:     id,
			Target: target,
			Release: &v.ReleaseRecord{
				Candidate: v.VersionRef{RunID: id},
				Incident:  &v.Incident{At: base, Code: "DECISION_TIMEOUT", StepID: "review25", Action: "rollback"},
			},
		}
		rawRun, _ := json.Marshal(fired)
		want := Notice{
			ID: v.Hash("test/" + id + "/circuit"), Cluster: "test", RunID: id,
			Target: target, StepID: "review25", Code: "DECISION_TIMEOUT", Action: "rollback", At: base,
		}
		rawSpec, _ := json.Marshal(want)
		nextAt := base.Add(time.Duration(1+rng.IntN(3)) * time.Millisecond)
		rawStatus, _ := json.Marshal(Status{
			Phase: "Pending",
			Event: Receipt{Attempts: 1, Next: &nextAt, Error: "Unavailable"},
		})

		db := &stabPropStore{
			run:    store.Record{Name: id, Status: rawRun, UID: "ruid"},
			notice: store.Record{Name: id, Spec: rawSpec, Status: rawStatus, UID: "nuid", Version: "1"},
		}
		d := New(db, "test", "agentcd", fake.NewClientset().CoreV1().Events("agentcd"), func(context.Context) error { return nil })

		// Monotonic clock advances 2ms per call so 1st sync sees now < nextAt and requeues, 2nd sync delivers.
		var clockMu sync.Mutex
		cur := base
		callN := 0
		d.now = func() time.Time {
			clockMu.Lock()
			defer clockMu.Unlock()
			if callN > 0 {
				cur = cur.Add(2 * time.Millisecond)
			}
			callN++
			return cur
		}
		var delivered atomic.Bool
		done := make(chan struct{})
		d.event = func(context.Context, Notice, string) string {
			if delivered.CompareAndSwap(false, true) {
				close(done)
			}
			return ""
		}

		runCtx, cancel := context.WithCancel(ctx)
		exited := make(chan struct{})
		go func() {
			d.Run(runCtx)
			close(exited)
		}()

		select {
		case <-done:
		case <-time.After(2 * time.Second):
			cancel()
			<-exited
			t.Fatalf("run e2e case=%d: Warning was dropped and never delivered", i)
		}
		// Wait briefly for the post-delivery status checkpoint to persist before cancelling Run.
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			if st, err := db.status(); err == nil && st.Phase == "Delivered" && st.Event.Delivered != nil {
				break
			}
			time.Sleep(time.Millisecond)
		}
		cancel()
		<-exited
		st, err := db.status()
		if err != nil || st.Phase != "Delivered" || st.Event.Delivered == nil {
			t.Fatalf("run e2e case=%d: final status not Delivered: st=%+v err=%v", i, st, err)
		}
	}
}
