package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/executor"
	"agentcd/internal/policy"
	"agentcd/internal/store"
)

// memDB serializes through JSON so tests exercise the same snapshot boundary
// as the Kubernetes implementation, including stale resourceVersion rejection.
type memDB struct {
	mu   sync.Mutex
	seq  int
	rows map[string]map[string]store.Record
}

func memory() *memDB { return &memDB{rows: map[string]map[string]store.Record{}} }
func (db *memDB) Get(_ context.Context, kind, name string) (store.Record, error) {
	db.mu.Lock()
	defer db.mu.Unlock()
	if r, ok := db.rows[kind][name]; ok {
		return r, nil
	}
	return store.Record{}, store.NotFound
}
func (db *memDB) List(_ context.Context, kind string) ([]store.Record, error) {
	db.mu.Lock()
	defer db.mu.Unlock()
	var rows []store.Record
	for _, r := range db.rows[kind] {
		rows = append(rows, r)
	}
	return rows, nil
}
func (db *memDB) Create(_ context.Context, kind, name string, spec any) (store.Record, error) {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.rows[kind] == nil {
		db.rows[kind] = map[string]store.Record{}
	}
	if _, ok := db.rows[kind][name]; ok {
		return store.Record{}, store.Conflict
	}
	db.seq++
	body, err := json.Marshal(spec)
	if err != nil {
		return store.Record{}, err
	}
	r := store.Record{Name: name, UID: fmt.Sprint(db.seq), Version: fmt.Sprint(db.seq), Spec: body}
	db.rows[kind][name] = r
	return r, nil
}
func (db *memDB) Update(_ context.Context, kind string, row store.Record, status any) (store.Record, error) {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.rows[kind][row.Name].Version != row.Version {
		return store.Record{}, store.Conflict
	}
	db.seq++
	body, err := json.Marshal(status)
	if err != nil {
		return store.Record{}, err
	}
	row.Status = body
	row.Version = fmt.Sprint(db.seq)
	db.rows[kind][row.Name] = row
	return row, nil
}
func (db *memDB) Delete(_ context.Context, kind string, row store.Record) error {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.rows[kind][row.Name].Version != row.Version {
		return store.Conflict
	}
	delete(db.rows[kind], row.Name)
	return nil
}

type testJobs string

func (script testJobs) Check(ctx context.Context, who string, t v.Target, a v.Action) (policy.Grant, error) {
	g, err := (allow{}).Check(ctx, who, t, a)
	if err == nil && a.Type == "job" && a.Template == "verify" {
		g.Job = &v.JobTemplate{Name: a.Template, Purpose: "check", Image: "docker.io/library/busybox@sha256:73aaf090f3d85aa34ee199857f03fa3a95c8ede2ffd4cc2cdb5b94e566b11662", Interpreter: "/bin/sh", ServiceAccount: "default", Script: string(script)}
	}
	return g, err
}

type allow struct{}

func (allow) Check(_ context.Context, who string, _ v.Target, _ v.Action) (policy.Grant, error) {
	if who != "agent" && who != "backup" {
		return policy.Grant{}, v.Err(403, "FORBIDDEN", "denied")
	}
	return policy.Grant{Version: "test"}, nil
}

type driver struct {
	executor.Driver
	dispatches int
	unknown    bool
}

func (d *driver) Prepare(context.Context, *executor.Task) error { return nil }
func (d *driver) Execute(_ context.Context, t *executor.Task, recovering bool) {
	if !recovering {
		d.dispatches++
	}
	if d.unknown {
		executor.Unknown(&t.Op, "ambiguous response")
		return
	}
	executor.Succeed(&t.Op, map[string]any{"replicas": 2})
}
func (*driver) Verify(context.Context, *v.Run) error { return nil }

var origin = time.Date(2026, 1, 1, 10, 0, 0, 0, time.UTC)
var target = v.Target{Namespace: "shop", App: "orders"}

func key(ts time.Time, s string) string { return ts.Format(v.TimeLayout) + "-" + s }
func once(a v.Action) v.Command {
	return v.Command{Kind: "operation", Input: v.Input{Target: &target, Action: &a}}
}
func testEngine(t *testing.T, db store.Store, d executor.Driver, now *time.Time) *Engine {
	t.Helper()
	e := New(db, allow{}, d)
	e.Clock = func() time.Time { return *now }
	if err := e.Recover(t.Context()); err != nil {
		t.Fatal(err)
	}
	e.Ready.Store(true)
	return e
}

// seedPlan starts an internal executor scenario at its durable plan boundary.
// Public release admission is exercised by the managed application fixtures.
func seedPlan(t *testing.T, e *Engine, id string, app v.Target, plan v.Plan) v.Response {
	t.Helper()
	ctx := t.Context()
	row, state, err := e.target(ctx, app, true)
	if err != nil {
		t.Fatal(err)
	}
	epoch := int64(1)
	if prev := state.Run; prev != nil {
		if !prev.Finished() {
			t.Fatal("previous run not finished")
		}
		epoch = prev.Control.Epoch + 1
	}
	r := &v.Run{Target: app, ID: "run-" + v.RequestName("agent", id)[4:], Subject: "agent", Created: e.now(), State: "Queued", Control: v.Control{Mode: v.Managed, Holder: "agent", Epoch: epoch}}
	if err = e.setPlan(ctx, r, plan, "agent"); err != nil {
		t.Fatal(err)
	}
	state.Run = r
	row, err = e.save(ctx, row, &state)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = e.project(ctx, row, &state); err != nil {
		t.Fatal(err)
	}
	res, err := e.Run(ctx, "agent", r.ID)
	if err != nil {
		t.Fatal(err)
	}
	return res
}

func applyCommand(t *testing.T, e *Engine, id string, cmd v.Command) v.Response {
	t.Helper()
	result, err := e.Submit(t.Context(), "agent", id, cmd)
	if err != nil {
		t.Fatalf("submit %s: %v", id, err)
	}
	return result
}
func checkError(t *testing.T, err error, code string) {
	t.Helper()
	var problem *v.Error
	if !errors.As(err, &problem) || problem.Code != code {
		t.Fatalf("wanted %s, got %v", code, err)
	}
}
func ticks(t *testing.T, e *Engine, n int) {
	t.Helper()
	for range n {
		e.Tick(t.Context())
		e.workers.Wait()
	}
}
