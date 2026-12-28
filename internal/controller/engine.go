// Package controller coordinates durable commands and asynchronous operations.
// The elected process serializes short state transitions. Kubernetes
// resourceVersion guards writes already in flight during a leadership change.
package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/executor"
	"agentcd/internal/policy"
	"agentcd/internal/registry"
	"agentcd/internal/store"
	"agentcd/internal/telemetry"
	"agentcd/internal/workflow"
	"k8s.io/client-go/util/workqueue"
	"k8s.io/utils/lru"
)

const (
	watermark = "retention-cutoff"
	maxState  = 780 << 10
)

type Engine struct {
	Cluster             string
	EventHook           EventHook
	CheckLeader         func(context.Context) error
	eventQueues         [laneCount]workqueue.TypedDelayingInterface[v.Target]
	Registry            *registry.Poller
	Telemetry           *telemetry.Signals
	waiting             map[string]bool
	DB                  store.Store
	Policy              policy.Access
	Driver              executor.Driver
	Notice              func(string)
	MaintenanceInterval time.Duration
	Retention           time.Duration
	RestoreFloor        time.Time
	Clock               func() time.Time
	Poll                time.Duration
	Ready               atomic.Bool

	mu             sync.Mutex
	active         map[string]targetSchedule
	dirty          map[string]bool
	running        map[string]bool
	nextProbe      map[string]time.Time
	cancels        map[string]context.CancelFunc
	pinBlocks      *lru.Cache
	artifactPages  *lru.Cache
	registryChecks *lru.Cache
	revisions      *lru.Cache
	runTargets     *lru.Cache
	announced      *lru.Cache
	pending        map[string]bool
	wake           chan struct{}
	workers        sync.WaitGroup
	watchMu        sync.Mutex
	watchers       map[string]*runWatch
}

func New(db store.Store, p policy.Access, d executor.Driver) *Engine {
	return &Engine{
		DB: db, Policy: p, Driver: d, Retention: 30 * 24 * time.Hour, Clock: time.Now, Poll: 400 * time.Millisecond,
		pinBlocks: lru.New(256), artifactPages: lru.New(64), registryChecks: lru.New(128),
		waiting: map[string]bool{}, active: map[string]targetSchedule{}, dirty: map[string]bool{}, running: map[string]bool{},
		nextProbe: map[string]time.Time{}, cancels: map[string]context.CancelFunc{}, revisions: lru.New(128), runTargets: lru.New(128),
		pending: map[string]bool{}, wake: make(chan struct{}, 1), watchers: map[string]*runWatch{}, announced: lru.New(128),
	}
}

func (e *Engine) now() time.Time { return e.Clock().UTC().Truncate(time.Millisecond) }
func (e *Engine) notify() {
	select {
	case e.wake <- struct{}{}:
	default:
	}
}

// Called with mu held. Coalesce repeated notifications for one target without
// losing other targets when the wake channel is already full.
func (e *Engine) queueTarget(id string) {
	if _, ok := e.active[id]; ok {
		e.dirty[id] = true
		e.notify()
	}
}

func (e *Engine) authorize(ctx context.Context, who string, t v.Target, action string) (policy.Grant, error) {
	return e.Policy.Check(ctx, who, t, v.Action{Type: action})
}
func (e *Engine) readable(ctx context.Context, who string, t v.Target) error {
	_, err := e.authorize(ctx, who, t, "read")
	return err
}

// All hints and decisions in one read or one admission pass see the same
// grants. Never reuse the snapshot for a later command or dispatch.
func (e *Engine) readAccess(ctx context.Context, who string, t v.Target) (policy.Access, error) {
	auth, err := policy.Snapshot(ctx, e.Policy)
	if err != nil {
		return nil, err
	}
	_, err = auth.Check(ctx, who, t, v.Action{Type: "read"})
	return auth, err
}

func (e *Engine) revision(ctx context.Context, name string) (v.Revision, error) {
	if r, ok := e.revisions.Get(name); ok {
		return r.(v.Revision), nil
	}
	rec, err := e.DB.Get(ctx, store.Revisions, name)
	if err != nil {
		return v.Revision{}, err
	}
	var r v.Revision
	if err = rec.Decode(&r, nil); err != nil {
		return r, err
	}
	if v.RevisionName(r.RunID, r.Number, v.Digest(r)) != name {
		return r, errors.New("revision integrity mismatch")
	}
	e.revisions.Add(name, r)
	return r, nil
}
func (e *Engine) setPlan(ctx context.Context, r *v.Run, plan v.Plan, who string) error {
	rev := v.Revision{RunID: r.ID, Number: r.Revision + 1, Plan: plan, Author: who}
	name := v.RevisionName(r.ID, rev.Number, v.Digest(rev))
	if _, err := store.Ensure(ctx, e.DB, store.Revisions, name, rev); err != nil {
		return err
	}
	r.Plan = plan
	r.Revision = rev.Number
	r.Revisions = append(r.Revisions, name)
	return nil
}
func (e *Engine) step(ctx context.Context, r *v.Run, a *v.Attempt) (v.Step, error) {
	if a.UndoOf != "" {
		return v.Step{ID: a.StepID, Action: v.Action{Type: "rollback"}, Timeout: 300}, nil
	}
	if a.RequestName != "" {
		req, err := e.DB.Get(ctx, store.Requests, a.RequestName)
		if err != nil {
			return v.Step{}, err
		}
		var info v.Request
		if err = req.Decode(&info, nil); err != nil {
			return v.Step{}, err
		}
		if info.RunID != r.ID || info.Command.Input.Action == nil {
			return v.Step{}, errors.New("manual action reference mismatch")
		}
		return v.Step{ID: a.StepID, Action: *info.Command.Input.Action, Timeout: info.Command.Input.Timeout, TemplateDigest: info.TemplateDigest}, nil
	}
	if a.Revision < 1 || a.Revision > len(r.Revisions) {
		return v.Step{}, errors.New("missing revision reference")
	}
	rev, err := e.revision(ctx, r.Revisions[a.Revision-1])
	if err != nil {
		return v.Step{}, err
	}
	index := workflow.Index(rev.Plan, a.StepID)
	if index < 0 {
		return v.Step{}, fmt.Errorf("step %s missing in revision %d", a.StepID, a.Revision)
	}
	step := rev.Plan.Steps[index]
	return step, nil
}

func (e *Engine) Start(ctx context.Context) error {
	// An old backlog also needs isolation after an endpoint is removed.
	for i := range e.eventQueues {
		e.eventQueues[i] = workqueue.NewTypedDelayingQueue[v.Target]()
	}
	recovery, done := e.Telemetry.Recovery(ctx)
	err := e.Recover(recovery)
	if err == nil {
		err = e.Collect(recovery)
	}
	done(err)
	if err != nil {
		for _, q := range e.eventQueues {
			q.ShutDown()
		}
		return err
	}
	e.Ready.Store(true)
	e.Telemetry.Leadership(ctx, true, true)
	defer e.Telemetry.Leadership(context.Background(), true, false)
	defer func() {
		e.Ready.Store(false)
		e.workers.Wait()
	}()
	for i, q := range e.eventQueues {
		defer q.ShutDown()
		for range 2 {
			e.workers.Go(func() { e.deliverEvents(ctx, deliveryLane(i)) })
		}
	}
	e.workers.Go(func() { e.maintenanceLoop(ctx) })
	e.workers.Go(func() { e.patrolLoop(ctx) })
	if e.Registry != nil {
		e.workers.Go(func() { e.Registry.Run(ctx, e, e.Telemetry) })
	}
	ticker := time.NewTicker(e.Poll)
	defer ticker.Stop()
	e.workers.Add(1)
	go func() {
		defer e.workers.Done()
		cleanup := time.NewTicker(time.Hour)
		defer cleanup.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-cleanup.C:
				if err := e.Collect(ctx); err != nil && ctx.Err() == nil {
					slog.Warn("retention sweep failed", "error", safe(err))
				}
			}
		}
	}()
	for {
		full := false
		select {
		case <-ctx.Done():
			return nil
		case <-e.wake:
		case <-ticker.C:
			full = true
		}
		if ctx.Err() != nil {
			return nil
		}
		e.reconcile(ctx, full)
	}
}

func safe(err error) string {
	var p *v.Error
	if errors.As(err, &p) {
		return p.Code
	}
	if errors.Is(err, store.Conflict) {
		return "VERSION_CONFLICT"
	}
	if errors.Is(err, store.NotFound) {
		return "NOT_FOUND"
	}
	return fmt.Sprintf("%T", err)
}
func clone[T any](item T) T {
	b, err := json.Marshal(item)
	if err != nil {
		panic(err)
	}
	var copy T
	if err = json.Unmarshal(b, &copy); err != nil {
		panic(err)
	}
	return copy
}
