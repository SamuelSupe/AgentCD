// Package controller coordinates durable commands and asynchronous operations.
package controller

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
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

type (
	cBail struct{ err error }
	cRule struct {
		ok   bool
		code string
	}
	cKV struct {
		k string
		v any
	}
	cCachedRev struct {
		rev v.Revision
		idx map[string]int
	}
	cProjEntry struct {
		uid, version string
		spec, status []byte
		owner        v.RunRef
		run          *v.Run
		res          [][]cKV
	}
	targetSchedule struct {
		needsProjection bool
		uid, version    string
		deadline        time.Time
	}
)

func cCatch(err *error) {
	if r := recover(); r != nil {
		if b, ok := r.(cBail); ok {
			*err = b.err
		} else {
			panic(r)
		}
	}
}
func cReq(bad bool, err error) {
	if bad {
		panic(cBail{err})
	}
}
func cThrow(err error) { cReq(err != nil, err) }
func cTry[T any](val T, err error) T {
	cReq(err != nil, err)
	return val
}
func cTry2[A, B any](a A, b B, err error) (A, B) {
	cReq(err != nil, err)
	return a, b
}
func cErr(bad bool, st int, code, msg string) {
	if bad {
		panic(cBail{v.Err(st, code, "%s", msg)})
	}
}
func cConf(bad bool, r *v.Run, code, msg string) {
	if bad {
		panic(cBail{conflict(r, code, msg)})
	}
}
func cInv(bad bool, msg string) {
	if bad {
		panic(cBail{workflow.Invalid("%s", msg)})
	}
}
func cTern[T any](cond bool, a, b T) T {
	if cond {
		return a
	}
	return b
}
func cPtr[T any](p *T) *T {
	if p == nil {
		return nil
	}
	cp := *p
	return &cp
}
func cPtrEq[T comparable](a, b *T) bool { return a == b || a != nil && b != nil && *a == *b }
func cFirst(rules ...cRule) string {
	for _, r := range rules {
		if r.ok {
			return r.code
		}
	}
	return ""
}
func cAny(xs ...bool) bool            { return slices.Contains(xs, true) }
func cIn(s string, xs ...string) bool { return slices.Contains(xs, s) }
func cBlank(s string) bool            { return strings.TrimSpace(s) == "" }
func cHex(s string) bool              { return previewPattern.MatchString(s) }
func cLogErr(ctx context.Context, err error, msg string, kv ...any) {
	if err != nil && ctx.Err() == nil {
		slog.Warn(msg, append(kv, "error", safe(err))...)
	}
}
func cErrClient(err error) *v.Error {
	var f *v.Error
	if errors.As(err, &f) && f.Status < 500 && f.Status != 429 {
		return f
	}
	return nil
}
func cCheckPerms(ctx context.Context, auth policy.Access, who string, t v.Target, actions ...string) (g policy.Grant, err error) {
	for _, a := range actions {
		if a != "" {
			if g, err = auth.Check(ctx, who, t, v.Action{Type: a}); err != nil {
				return g, err
			}
		}
	}
	return g, nil
}
func cDriver[T any](d executor.Driver, status int, code, msg string) T {
	if typed, ok := d.(T); ok {
		return typed
	}
	panic(cBail{v.Err(status, code, "%s", msg)})
}
func cLastStep(steps []v.Attempt, match func(*v.Attempt) bool) *v.Attempt {
	for i := len(steps) - 1; i >= 0; i-- {
		if match(&steps[i]) {
			return &steps[i]
		}
	}
	return nil
}
func safe(err error) string {
	var p *v.Error
	if errors.As(err, &p) {
		return p.Code
	}
	if code := cFirst(cRule{errors.Is(err, store.Conflict), "VERSION_CONFLICT"}, cRule{errors.Is(err, store.NotFound), "NOT_FOUND"}); code != "" {
		return code
	}
	return fmt.Sprintf("%T", err)
}

type Engine struct {
	Cluster                                                                               string
	EventHook                                                                             EventHook
	CheckLeader                                                                           func(context.Context) error
	eventQueues                                                                           [laneCount]workqueue.TypedDelayingInterface[v.Target]
	Registry                                                                              *registry.Poller
	Telemetry                                                                             *telemetry.Signals
	DB                                                                                    store.Store
	Policy                                                                                policy.Access
	Driver                                                                                executor.Driver
	Notice                                                                                func(string)
	MaintenanceInterval, Retention, Poll                                                  time.Duration
	RestoreFloor                                                                          time.Time
	Clock                                                                                 func() time.Time
	Ready                                                                                 atomic.Bool
	globalMu                                                                              sync.RWMutex
	tmu                                                                                   sync.Map
	mu, watchMu                                                                           sync.Mutex
	active                                                                                map[string]targetSchedule
	waiting, dirty, running, pending                                                      map[string]bool
	nextProbe                                                                             map[string]time.Time
	cancels                                                                               map[string]context.CancelFunc
	pinBlocks, artifactPages, registryChecks, revisions, runTargets, announced, projCache *lru.Cache
	wake                                                                                  chan struct{}
	workers                                                                               sync.WaitGroup
	watchers                                                                              map[string]*runWatch
}

func New(db store.Store, p policy.Access, d executor.Driver) *Engine {
	return &Engine{
		DB: db, Policy: p, Driver: d, Retention: 30 * 24 * time.Hour, Clock: time.Now, Poll: 400 * time.Millisecond,
		pinBlocks: lru.New(256), artifactPages: lru.New(64), registryChecks: lru.New(128),
		revisions: lru.New(128), runTargets: lru.New(128), announced: lru.New(128), projCache: lru.New(256),
		waiting: map[string]bool{}, active: map[string]targetSchedule{}, dirty: map[string]bool{},
		running: map[string]bool{}, pending: map[string]bool{}, nextProbe: map[string]time.Time{},
		cancels: map[string]context.CancelFunc{}, wake: make(chan struct{}, 1), watchers: map[string]*runWatch{},
	}
}
func (e *Engine) now() time.Time { return e.Clock().UTC().Truncate(time.Millisecond) }
func (e *Engine) notify() {
	select {
	case e.wake <- struct{}{}:
	default:
	}
}
func (e *Engine) cMu(fn func()) {
	e.mu.Lock()
	defer e.mu.Unlock()
	fn()
}
func (e *Engine) cTargetMu(id string) *sync.Mutex {
	if m, ok := e.tmu.Load(id); ok {
		return m.(*sync.Mutex)
	}
	m, _ := e.tmu.LoadOrStore(id, &sync.Mutex{})
	return m.(*sync.Mutex)
}
func (e *Engine) lockTargetID(id string) func() {
	e.globalMu.RLock()
	mu := e.cTargetMu(id)
	mu.Lock()
	return func() {
		mu.Unlock()
		e.globalMu.RUnlock()
	}
}
func (e *Engine) lockTarget(t v.Target) func() { return e.lockTargetID(t.ID()) }
func (e *Engine) queueTarget(id string) {
	e.cMu(func() {
		if _, ok := e.active[id]; ok {
			e.dirty[id] = true
			e.notify()
		}
	})
}
func (e *Engine) authorize(ctx context.Context, who string, t v.Target, action string) (policy.Grant, error) {
	return e.Policy.Check(ctx, who, t, v.Action{Type: action})
}
func (e *Engine) readable(ctx context.Context, who string, t v.Target) error {
	_, err := e.authorize(ctx, who, t, "read")
	return err
}
func (e *Engine) readAccess(ctx context.Context, who string, t v.Target) (policy.Access, error) {
	auth, err := policy.Snapshot(ctx, e.Policy)
	if err == nil {
		_, err = auth.Check(ctx, who, t, v.Action{Type: "read"})
	}
	return auth, err
}
func (e *Engine) cGetOpt(ctx context.Context, kind, name string) (store.Record, bool, error) {
	row, err := e.DB.Get(ctx, kind, name)
	if errors.Is(err, store.NotFound) {
		return store.Record{}, false, nil
	}
	return row, err == nil, err
}
func (e *Engine) cDelOpt(ctx context.Context, kind string, row store.Record) {
	if err := e.DB.Delete(ctx, kind, row); err != nil && !errors.Is(err, store.NotFound) {
		cThrow(err)
	}
}
func (e *Engine) cSpawn(id, targetID string, nextProbe time.Time, run func() (bool, time.Time)) {
	spawn := false
	e.cMu(func() {
		if !e.running[id] {
			e.running[id], spawn = true, true
			if !nextProbe.IsZero() {
				e.nextProbe[id] = nextProbe
			}
		}
	})
	if !spawn {
		return
	}
	e.workers.Go(func() {
		requeue, next := run()
		e.cMu(func() {
			delete(e.running, id)
			delete(e.cancels, id)
			if !next.IsZero() {
				e.nextProbe[id] = next
			}
			if _, ok := e.active[targetID]; requeue && ok {
				e.dirty[targetID] = true
				e.notify()
			}
		})
	})
}
func (e *Engine) cLockedRun(ctx context.Context, t v.Target, runID string, fn func(store.Record, *v.TargetState, *v.Run)) (err error) {
	defer cCatch(&err)
	defer e.lockTarget(t)()
	rec, state := cTry2(e.target(ctx, t, false))
	fn(rec, &state, cTern(state.Run != nil && state.Run.ID == runID, state.Run, nil))
	return nil
}
func (e *Engine) cRevEntry(ctx context.Context, name string) cCachedRev {
	if r, ok := e.revisions.Get(name); ok {
		return r.(cCachedRev)
	}
	var r v.Revision
	cThrow(cTry(e.DB.Get(ctx, store.Revisions, name)).Decode(&r, nil))
	cReq(v.RevisionName(r.RunID, r.Number, v.Digest(r)) != name, errors.New("revision integrity mismatch"))
	idx := make(map[string]int, len(r.Plan.Steps))
	for i, s := range r.Plan.Steps {
		idx[s.ID] = i
	}
	entry := cCachedRev{rev: r, idx: idx}
	e.revisions.Add(name, entry)
	return entry
}
func (e *Engine) revision(ctx context.Context, name string) (r v.Revision, err error) {
	defer cCatch(&err)
	return e.cRevEntry(ctx, name).rev, nil
}
func (e *Engine) setPlan(ctx context.Context, r *v.Run, plan v.Plan, who string) (err error) {
	defer cCatch(&err)
	rev := v.Revision{RunID: r.ID, Number: r.Revision + 1, Plan: plan, Author: who}
	name := v.RevisionName(r.ID, rev.Number, v.Digest(rev))
	cTry(store.Ensure(ctx, e.DB, store.Revisions, name, rev))
	r.Plan, r.Revision, r.Revisions = plan, rev.Number, append(r.Revisions, name)
	return nil
}
func (e *Engine) step(ctx context.Context, r *v.Run, a *v.Attempt) (s v.Step, err error) {
	defer cCatch(&err)
	if a.UndoOf != "" {
		return v.Step{ID: a.StepID, Action: v.Action{Type: "rollback"}, Timeout: 300}, nil
	}
	if a.RequestName != "" {
		var info v.Request
		cThrow(cTry(e.DB.Get(ctx, store.Requests, a.RequestName)).Decode(&info, nil))
		cReq(info.RunID != r.ID || info.Command.Input.Action == nil, errors.New("manual action reference mismatch"))
		return v.Step{ID: a.StepID, Action: *info.Command.Input.Action, Timeout: info.Command.Input.Timeout, TemplateDigest: info.TemplateDigest}, nil
	}
	cReq(a.Revision < 1 || a.Revision > len(r.Revisions), errors.New("missing revision reference"))
	entry := e.cRevEntry(ctx, r.Revisions[a.Revision-1])
	i, ok := entry.idx[a.StepID]
	cReq(!ok, fmt.Errorf("step %s missing in revision %d", a.StepID, a.Revision))
	return entry.rev.Plan.Steps[i], nil
}

func (e *Engine) Start(ctx context.Context) error {
	for i := range e.eventQueues {
		e.eventQueues[i] = workqueue.NewTypedDelayingQueue[v.Target]()
		defer e.eventQueues[i].ShutDown()
	}
	recovery, done := e.Telemetry.Recovery(ctx)
	err := e.Recover(recovery)
	if err == nil {
		err = e.Collect(recovery)
	}
	done(err)
	defer func() {
		if e.Ready.Swap(false) {
			e.Telemetry.Leadership(context.Background(), true, false)
		}
		e.workers.Wait()
	}()
	if err != nil {
		return err
	}
	e.Ready.Store(true)
	e.Telemetry.Leadership(ctx, true, true)
	for i := range e.eventQueues {
		for range 2 {
			e.workers.Go(func() { e.deliverEvents(ctx, deliveryLane(i)) })
		}
	}
	e.workers.Go(func() { e.maintenanceLoop(ctx) })
	e.workers.Go(func() { e.patrolLoop(ctx) })
	if e.Registry != nil {
		e.workers.Go(func() { e.Registry.Run(ctx, e, e.Telemetry) })
	}
	collect, ticker := time.NewTicker(time.Hour), time.NewTicker(e.Poll)
	defer collect.Stop()
	defer ticker.Stop()
	for {
		full := false
		select {
		case <-ctx.Done():
			return nil
		case <-collect.C:
			e.workers.Go(func() { cLogErr(ctx, e.Collect(ctx), "retention sweep failed") })
			continue
		case <-e.wake:
		case <-ticker.C:
			full = true
		}
		if ctx.Err() == nil {
			e.reconcile(ctx, full)
		}
	}
}

func cCloneAny(x any) any {
	switch m := x.(type) {
	case map[string]any:
		if m == nil {
			return m
		}
		out := make(map[string]any, len(m))
		for k, val := range m {
			out[k] = cCloneAny(val)
		}
		return out
	case []any:
		out := make([]any, len(m))
		for i, val := range m {
			out[i] = cCloneAny(val)
		}
		return out
	case []string:
		return slices.Clone(m)
	}
	return x
}
func clone[T any](item T) T {
	switch x := any(item).(type) {
	case *v.Change:
		if x == nil {
			return item
		}
		cp := *x
		cp.Drain, cp.Before, cp.After = cPtr(x.Drain), v.Patch(cCloneAny(map[string]any(x.Before)).(map[string]any)), v.Patch(cCloneAny(map[string]any(x.After)).(map[string]any))
		return any(&cp).(T)
	case v.Operation:
		x.EndedAt, x.Deadline, x.Change, x.Result = cPtr(x.EndedAt), cPtr(x.Deadline), clone(x.Change), cCloneAny(x.Result).(map[string]any)
		if x.Job != nil {
			j := *x.Job
			j.ExitCode, j.LastObserved, x.Job = cPtr(j.ExitCode), cPtr(j.LastObserved), &j
		}
		return any(x).(T)
	case v.Attempt:
		x.Operation, x.EvidenceRefs, x.RetryAt = clone(x.Operation), slices.Clone(x.EvidenceRefs), cPtr(x.RetryAt)
		if x.Review != nil {
			g := *x.Review
			g.Deadline, g.Votes, x.Review = cPtr(g.Deadline), slices.Clone(g.Votes), &g
			for i := range g.Votes {
				g.Votes[i].EvidenceRefs = slices.Clone(g.Votes[i].EvidenceRefs)
			}
		}
		return any(x).(T)
	}
	var cp T
	cThrow(json.Unmarshal(cTry(json.Marshal(item)), &cp))
	return cp
}

// Reconcile and scheduling.

func (slot targetSchedule) parked(row store.Record, now time.Time) bool {
	return slot.version != "" && slot.uid == row.UID && slot.version == row.Version && (slot.deadline.IsZero() || now.Before(slot.deadline))
}
func decisionGate(row store.Record, r *v.Run) (next targetSchedule) {
	if r.State != v.WaitingDecision || r.Control.Mode != v.Managed || r.Control.Handoff != nil || r.Restore != nil {
		return
	}
	if a := r.Control.Assignment; a != nil && cIn(a.Status, "Claimed", "Offered") {
		next.deadline = a.Until
	}
	for i := range r.Steps {
		if a := &r.Steps[i]; cIn(a.State, v.Started, v.Unknown, v.Ready) || a.State == v.Waiting && a.Type != "decision" {
			return targetSchedule{}
		} else if a.State == v.Waiting {
			next.uid, next.version = row.UID, row.Version
			if a.Deadline != nil && (next.deadline.IsZero() || a.Deadline.Before(next.deadline)) {
				next.deadline = *a.Deadline
			}
		}
	}
	return next
}
func (e *Engine) Tick(ctx context.Context) { e.reconcile(ctx, true) }
func (e *Engine) reconcile(ctx context.Context, full bool) {
	if e.Telemetry.HasMetrics() {
		defer e.Telemetry.Reconcile(ctx, time.Now(), full)
	}
	var pending, targets, idle []string
	e.cMu(func() {
		e.Telemetry.Queues(ctx, len(e.active), len(e.pending), len(e.waiting), len(e.running), len(e.dirty))
		pending = slices.Sorted(maps.Keys(e.pending))
		if !full {
			targets = slices.Sorted(maps.Keys(e.dirty))
		} else {
			now := e.now()
			for _, id := range slices.Sorted(maps.Keys(e.active)) {
				if slot := e.active[id]; slot.version != "" && !e.dirty[id] && (slot.deadline.IsZero() || now.Before(slot.deadline)) {
					idle = append(idle, id)
				} else {
					targets = append(targets, id)
				}
			}
		}
		clear(e.dirty)
	})
	for _, key := range pending {
		if ctx.Err() != nil {
			return
		}
		row, ok, err := e.cGetOpt(ctx, store.Requests, key)
		if !ok && err == nil {
			e.cMu(func() { delete(e.pending, key) })
		} else if err == nil {
			_, err = e.cProcess(ctx, row, true)
		}
		if err != nil {
			e.Telemetry.ReconcileError(ctx, "command")
			slog.Warn("request reconciliation", "key", key, "error", safe(err))
		}
	}
	if len(idle) > 0 && ctx.Err() == nil {
		if versions := store.IndexTargets(ctx, e.DB, idle).Versions; len(versions) > 0 {
			e.cMu(func() {
				now := e.now()
				idle = slices.DeleteFunc(idle, func(id string) bool { row, ok := versions[id]; return ok && e.active[id].parked(row, now) })
			})
		}
		targets = append(targets, idle...)
	}
	for _, id := range targets {
		if ctx.Err() != nil {
			return
		}
		if err := e.tick(ctx, id); err != nil && ctx.Err() == nil {
			e.Telemetry.ReconcileError(ctx, "target")
			slog.Warn("target reconciliation", "target", id, "error", safe(err))
		}
	}
}
func (e *Engine) tick(ctx context.Context, id string) error {
	e.globalMu.RLock()
	mu := e.cTargetMu(id)
	mu.Lock()
	defer e.globalMu.RUnlock()
	defer mu.Unlock()
	row, err := e.DB.Get(ctx, store.Targets, id)
	if err != nil {
		return err
	}
	now := e.now()
	e.mu.Lock()
	slot := e.active[id]
	e.mu.Unlock()
	if slot.parked(row, now) {
		return nil
	}
	return e.cTickUnparked(ctx, id, row, slot, now)
}
func (e *Engine) cTickUnparked(ctx context.Context, id string, row store.Record, slot targetSchedule, now time.Time) (err error) {
	defer cCatch(&err)
	var state v.TargetState
	cThrow(row.Decode(nil, &state))
	ctx, r := e.Telemetry.Resume(ctx, state.TraceParent), state.Run
	if r == nil {
		e.cMu(func() { delete(e.waiting, id); delete(e.active, id) })
		return nil
	}
	if state.Pending != nil || slot.needsProjection || r.Finished() {
		row = cTry(e.project(ctx, row, &state))
	}
	if r.Finished() {
		e.retire(r, id)
		return nil
	}
	if r.Repair != nil {
		e.scheduleRepair(ctx, r, now)
		return nil
	}
	if e.cAdvanceRun(ctx, r, now) {
		if row = e.cCommit(ctx, row, &state); r.Finished() {
			e.retire(r, id)
			return nil
		}
		slog.Info("target advanced", "run", r.ID, "revision", r.Revision, "epoch", r.Control.Epoch, "mode", r.Control.Mode, "state", r.State)
	}
	e.cMu(func() { e.active[id] = decisionGate(row, r) })
	for i := range r.Steps {
		if a := &r.Steps[i]; recheckable(a) {
			e.scheduleProbe(ctx, r, a, now)
		} else {
			var running bool
			var cancel context.CancelFunc
			e.cMu(func() { delete(e.nextProbe, a.ID); running, cancel = e.running[a.ID], e.cancels[a.ID] })
			if a.State == v.Started && running && cancel != nil && r.Control.Handoff != nil && r.Control.Handoff.CancelActive {
				cancel()
			} else if a.State == v.Started && !running {
				work := cTry(e.item(ctx, r, a))
				e.cSpawn(a.ID, work.Target.ID(), time.Time{}, func() (bool, time.Time) { return e.worker(ctx, work), time.Time{} })
			}
		}
	}
	return nil
}
func (e *Engine) cAdvanceRun(ctx context.Context, r *v.Run, now time.Time) bool {
	changed := expireDelegation(r, now)
	if a := r.Control.Assignment; a != nil && cIn(a.Status, "Offered", "Claimed") && !now.Before(a.Until) && canCoordinate(r) {
		a.Status, a.OfferedTo, changed = "Expired", "", true
		r.Control.Epoch++
		r.Event(now, "agentcd", "assignmentExpired", "", a.Owner)
	}
	for i := range r.Steps {
		a, running := &r.Steps[i], false
		e.cMu(func() { running = e.running[a.ID] })
		if a.State == v.Started && !a.Sent && !running && !canDispatch(r, a, now) {
			freezeAttempt(r, a, now)
			changed = true
		}
	}
	changed = cAny(changed, e.checkProtection(r, now), e.guardRelease(r, now))
	if r.Control.Mode == v.Draining && len(r.Blockers()) == 0 {
		if done, err := e.cCompleteHandoff(ctx, r, now); err == nil {
			changed = changed || done
		} else if fault := cErrClient(err); fault == nil {
			cThrow(err)
		} else {
			suspend(r, now, fault.Error())
			changed = true
		}
	}
	if r.Control.Mode == v.Managed && !r.Finished() {
		if r.Restore != nil {
			changed = advanceRestore(r, now) || changed
		} else {
			for range workflow.MaxParallel {
				if !workflow.Advance(r, now, func(a *v.Attempt) v.Step { return cTry(e.step(ctx, r, a)) }) {
					break
				}
				if changed = true; r.Control.Mode != v.Managed || r.Finished() {
					break
				}
			}
		}
	}
	return cTry(e.verifyRelease(ctx, r, now)) || changed
}
func (e *Engine) retire(r *v.Run, id string) {
	e.cMu(func() {
		delete(e.waiting, id)
		delete(e.active, id)
		delete(e.dirty, id)
		delete(e.nextProbe, r.ID)
		for _, a := range r.Steps {
			delete(e.nextProbe, a.ID)
		}
	})
	for _, name := range r.Revisions {
		e.revisions.Remove(name)
	}
}
func advanceRestore(r *v.Run, now time.Time) bool {
	x := r.Restore
	if x.State != v.Running {
		return false
	}
	if a := cLastStep(r.Steps, func(a *v.Attempt) bool { return a.UndoOf != "" }); a != nil && x.Cursor < len(x.Operations) && a.UndoOf == x.Operations[x.Cursor] {
		switch a.State {
		case v.Started:
			return false
		case v.Ready:
			d := now.Add(300 * time.Second)
			a.Actor, a.Epoch, a.State, a.StartedAt, a.Deadline = x.Actor, r.Control.Epoch, v.Started, now, &d
			return true
		case v.Unknown:
			suspend(r, now, "rollback result unknown: "+a.ID)
			return true
		case v.Succeeded:
			x.Cursor++
		default:
			if a.ID != x.RetryOf {
				x.State = v.Failed
				workflow.End(r, v.Failed, now)
				return true
			}
		}
	}
	if x.Cursor >= len(x.Operations) {
		x.State = v.Completed
		workflow.End(r, v.Completed, now)
		return true
	}
	x.RetryOf = ""
	next := workflow.Start(r, v.Step{ID: fmt.Sprintf("__restore_%d_%d", x.Cursor, len(r.Steps)), Action: v.Action{Type: "rollback"}, Timeout: 300}, 1, 1, r.Revision, x.Actor, now)
	next.UndoOf = x.Operations[x.Cursor]
	if prefix, _, ok := strings.Cut(next.UndoOf, ":"); ok && cIn(prefix, "endpoints", "ready", "drain") {
		next.Type = prefix
	}
	r.Steps = append(r.Steps, next)
	return true
}

// Target persistence, run projection, and recovery.

func (e *Engine) target(ctx context.Context, t v.Target, create bool) (rec store.Record, state v.TargetState, err error) {
	defer cCatch(&err)
	if rec, err = e.DB.Get(ctx, store.Targets, t.ID()); create && errors.Is(err, store.NotFound) {
		rec, err = store.Ensure(ctx, e.DB, store.Targets, t.ID(), t)
	}
	cThrow(err)
	cThrow(decodeTarget(rec, t, &state))
	cReq(state.Run != nil && state.Run.Target != t, errors.New("current run target mismatch"))
	return rec, state, nil
}
func decodeTarget(rec store.Record, t v.Target, status any) error {
	var actual v.Target
	if err := rec.Decode(&actual, status); err != nil {
		return err
	}
	return cTern(actual != t, errors.New("target identity mismatch"), nil)
}
func (e *Engine) cCommit(ctx context.Context, rec store.Record, state *v.TargetState) store.Record {
	return cTry(e.project(ctx, cTry(e.save(ctx, rec, state)), state))
}
func (e *Engine) save(ctx context.Context, rec store.Record, state *v.TargetState) (updated store.Record, err error) {
	defer cCatch(&err)
	var before v.TargetState
	cThrow(rec.Decode(nil, &before))
	if state.Run != nil {
		armProtection(state.Run, e.now())
	}
	cThrow(commitRelease(before.Run, state))
	if r := state.Run; r != nil {
		for i := range r.Steps {
			if a := &r.Steps[i]; trackedEffect(a) && !(before.Run != nil && before.Run.ID == r.ID && func() bool {
				p := before.Run.Find(a.ID)
				return p != nil && p.State == a.State && p.Sent && p.Evidence == a.Evidence
			}()) {
				state.RollbackLimits = updateLimit(state.RollbackLimits, r.ID, a)
				if r.Release != nil {
					r.Release.RollbackLimits = slices.Clone(state.RollbackLimits)
				}
			}
		}
	}
	recordConclusion(state, e.now())
	changed := stampChanges(before.Run, state.Run)
	if changed {
		cThrow(e.recordTransitions(ctx, before.Run, state))
	}
	if state.Run != nil {
		e.cMu(func() { e.active[rec.Name] = targetSchedule{needsProjection: true} })
	}
	updated = cTry(e.updateTarget(ctx, rec, *state, before.Feed.Sequence))
	if e.Telemetry.HasMetrics() {
		e.cMu(func() {
			if r := state.Run; r != nil && !r.Finished() && r.State == v.WaitingDecision {
				e.waiting[rec.Name] = true
			} else {
				delete(e.waiting, rec.Name)
			}
		})
	}
	e.Telemetry.Committed(ctx, before.Run, state.Run)
	if changed {
		e.broadcast(state.Run.ID)
		if before.Run != nil && before.Run.ID != state.Run.ID {
			e.broadcast(before.Run.ID)
		}
	}
	return updated, nil
}
func (e *Engine) project(ctx context.Context, rec store.Record, state *v.TargetState) (store.Record, error) {
	auxiliary, run := state.Pending != nil && state.Pending.CatalogRun != nil, state.Run
	if auxiliary {
		run = state.Pending.CatalogRun
	}
	if run == nil {
		return rec, nil
	}
	if state.Pending != nil && run.Release != nil && run.Release.Result == "Adopted" {
		if err := e.confirmAdoption(ctx, run); err != nil {
			return rec, err
		}
	}
	ref := v.RunRef{ID: run.ID, Target: run.Target, Subject: run.Subject}
	row, err := e.DB.Get(ctx, store.Runs, run.ID)
	if errors.Is(err, store.NotFound) {
		row, err = store.Ensure(ctx, e.DB, store.Runs, run.ID, ref)
	}
	if err == nil {
		err = e.cProjectRun(ctx, row, ref, run)
	}
	if err != nil {
		return rec, err
	}
	if run.Release != nil && run.Release.Incident != nil && run.Release.Candidate.RunID == run.ID {
		if _, ok := e.announced.Get(run.ID); !ok {
			i := run.Release.Incident
			slog.Warn("release incident recorded", "run", run.ID, "target", run.Target.String(), "step", i.StepID, "code", i.Code, "action", i.Action, "openedAt", i.At)
			if e.Notice != nil {
				e.Notice(run.ID)
			}
			e.announced.Add(run.ID, true)
		}
	}
	if state.Pending != nil {
		if rec, err = e.cFlushReceipt(ctx, rec, state); err != nil {
			return rec, err
		}
	}
	if !auxiliary {
		e.mu.Lock()
		if _, active := e.active[rec.Name]; active {
			e.active[rec.Name] = targetSchedule{}
		}
		e.mu.Unlock()
	}
	return rec, nil
}
func (e *Engine) cFlushReceipt(ctx context.Context, rec store.Record, state *v.TargetState) (out store.Record, err error) {
	defer cCatch(&err)
	receipt := state.Pending
	req := cTry(e.DB.Get(ctx, store.Requests, receipt.Name))
	var prior v.RequestState
	cThrow(req.Decode(nil, &prior))
	if cIn(prior.State, "", "Pending") {
		cTry(e.DB.Update(ctx, store.Requests, req, receipt.Result))
	} else {
		cReq(prior.State != "Applied" || prior != receipt.Result, errors.New("inconsistent command receipt"))
	}
	cleared := *state
	cleared.Pending = nil
	out = cTry(e.DB.Update(ctx, store.Targets, rec, cleared))
	e.cMu(func() { delete(e.pending, req.Name) })
	state.Pending = nil
	return out, nil
}
func (e *Engine) cProjectRun(ctx context.Context, row store.Record, ref v.RunRef, run *v.Run) error {
	if hit, ok := e.projCache.Get(run.ID); ok {
		if c := hit.(*cProjEntry); row.UID == c.uid && row.Version == c.version && bytes.Equal(row.Spec, c.spec) {
			if c.owner != ref {
				return errors.New("run identity mismatch")
			}
			if c.run != nil && bytes.Equal(row.Status, c.status) && cRunsJSONEqual(run, c.run, c.res) {
				return nil
			}
		}
	}
	return e.cProjectRunSlow(ctx, row, ref, run)
}
func (e *Engine) cProjectRunSlow(ctx context.Context, row store.Record, ref v.RunRef, run *v.Run) (err error) {
	defer cCatch(&err)
	var owner v.RunRef
	cThrow(row.Decode(&owner, nil))
	cReq(owner != ref, errors.New("run identity mismatch"))
	e.runTargets.Add(run.ID, run.Target)
	want := cTry(json.Marshal(run))
	var recorded v.Run
	same := bytes.Equal(row.Status, want)
	if !same && row.Decode(nil, &recorded) == nil && recorded.Sequence == run.Sequence {
		got, gerr := json.Marshal(&recorded)
		same = gerr == nil && bytes.Equal(got, want)
	}
	if !same {
		row = cTry(e.DB.Update(ctx, store.Runs, row, json.RawMessage(want)))
	}
	var snap v.Run
	if json.Unmarshal(want, &snap) == nil {
		res, scalar := make([][]cKV, len(snap.Steps)), true
		for i := range snap.Steps {
			kvs := make([]cKV, 0, len(snap.Steps[i].Result))
			for k, val := range run.Steps[i].Result {
				switch val.(type) {
				case nil, bool, string, float64, int, int64:
					kvs = append(kvs, cKV{k, val})
				default:
					scalar = false
				}
			}
			res[i] = kvs
		}
		if scalar {
			e.projCache.Add(run.ID, &cProjEntry{uid: row.UID, version: row.Version, spec: row.Spec, status: row.Status, owner: owner, run: &snap, res: res})
		}
	}
	return nil
}
func cRunsJSONEqual(a, b *v.Run, res [][]cKV) bool {
	if a == nil || b == nil || a.ID != b.ID || a.Target != b.Target || a.Subject != b.Subject || a.State != b.State || a.Sequence != b.Sequence || a.Revision != b.Revision || a.HistoryFloor != b.HistoryFloor || a.Archived != b.Archived || a.ExternalTaskID != b.ExternalTaskID || a.AppMode != b.AppMode || a.Created != b.Created || !cPtrEq(a.EndedAt, b.EndedAt) || a.Approval != nil || b.Approval != nil || a.Repair != nil || b.Repair != nil || a.Restore != nil || b.Restore != nil || len(a.Baselines) != 0 || len(b.Baselines) != 0 || a.Plan.Protect != nil || b.Plan.Protect != nil || (a.Revisions == nil) != (b.Revisions == nil) || !slices.Equal(a.Revisions, b.Revisions) || (a.Steps == nil) != (b.Steps == nil) || len(a.Steps) != len(b.Steps) || (a.Plan.Steps == nil) != (b.Plan.Steps == nil) || len(a.Plan.Steps) != len(b.Plan.Steps) || len(a.History) != len(b.History) {
		return false
	}
	ca, cb := a.Control, b.Control
	if ca.Handoff != nil || cb.Handoff != nil || ca.Assignment != nil || cb.Assignment != nil || !cPtrEq(ca.LeaseUntil, cb.LeaseUntil) {
		return false
	}
	ca.LeaseUntil, cb.LeaseUntil = nil, nil
	if ca != cb || (a.Release == nil) != (b.Release == nil) {
		return false
	}
	if ra, rb := a.Release, b.Release; ra != nil && (ra.Parent != rb.Parent || ra.Result != rb.Result || ra.Strategy != rb.Strategy || ra.ApplicationDigest != rb.ApplicationDigest || ra.TopologyDigest != rb.TopologyDigest || ra.Generation != rb.Generation || ra.Risk != rb.Risk || ra.ApprovalPolicy != rb.ApprovalPolicy || ra.ArtifactPolicy != rb.ArtifactPolicy || !cPtrEq(ra.PromotedAt, rb.PromotedAt) || !cPtrEq(ra.RestoredAt, rb.RestoredAt) || ra.Candidate.Adopted != nil || rb.Candidate.Adopted != nil || ra.Candidate != rb.Candidate || ra.Stable != nil || rb.Stable != nil || ra.Approval != nil || rb.Approval != nil || ra.Incident != nil || rb.Incident != nil || ra.Protection != nil || rb.Protection != nil || ra.FinalOutcome != nil || rb.FinalOutcome != nil || len(ra.RollbackLimits) != 0 || len(rb.RollbackLimits) != 0) {
		return false
	}
	for i := range a.Plan.Steps {
		sa, sb := a.Plan.Steps[i], b.Plan.Steps[i]
		if sa.ID != sb.ID || sa.TemplateDigest != sb.TemplateDigest || sa.Timeout != sb.Timeout || sa.Retries != sb.Retries || sa.Backoff != sb.Backoff || sa.OnFailure != sb.OnFailure || (sa.Needs == nil) != (sb.Needs == nil) || !slices.Equal(sa.Needs, sb.Needs) || !slices.Equal(sa.RetryOn, sb.RetryOn) || sa.Action.Type != sb.Action.Type || sa.Action.Name != sb.Action.Name || sa.Action.Image != sb.Action.Image || sa.Action.Traffic != nil || sb.Action.Traffic != nil || sa.Action.Replicas != nil || sb.Action.Replicas != nil || len(sa.Action.Data) != 0 || len(sb.Action.Data) != 0 || sa.Action.Container != sb.Action.Container || sa.Action.Port != sb.Action.Port || sa.Action.TargetPort != sb.Action.TargetPort || sa.Action.Track != sb.Action.Track || sa.Action.ConfigMap != sb.Action.ConfigMap || sa.Action.Secret != sb.Action.Secret || sa.Action.Host != sb.Action.Host || sa.Action.Path != sb.Action.Path || sa.Action.Service != sb.Action.Service || sa.Action.Class != sb.Action.Class || sa.Action.Seconds != sb.Action.Seconds || sa.Action.Template != sb.Action.Template || sa.Action.MinReady != sb.Action.MinReady || sa.Action.DrainSeconds != sb.Action.DrainSeconds || sa.Action.SourceRunID != sb.Action.SourceRunID {
			return false
		}
	}
	for i := range a.Steps {
		sa, sb, kvs := &a.Steps[i], &b.Steps[i], res[i]
		if sa.ID != sb.ID || sa.Type != sb.Type || sa.State != sb.State || sa.Sent != sb.Sent || sa.StepID != sb.StepID || sa.Iteration != sb.Iteration || sa.Number != sb.Number || sa.Revision != sb.Revision || sa.Epoch != sb.Epoch || sa.Actor != sb.Actor || sa.Manual != sb.Manual || sa.RequestName != sb.RequestName || sa.UndoOf != sb.UndoOf || sa.OnFailure != sb.OnFailure || sa.Decision != sb.Decision || sa.BusinessVerdict != sb.BusinessVerdict || sa.DecidedBy != sb.DecidedBy || sa.DecisionReason != sb.DecisionReason || sa.ChangedAt != sb.ChangedAt || sa.Code != sb.Code || sa.Message != sb.Message || sa.Retryable != sb.Retryable || sa.Evidence != sb.Evidence || sa.PolicyVersion != sb.PolicyVersion || sa.TemplateDigest != sb.TemplateDigest || sa.ObservedUID != sb.ObservedUID || sa.StartedAt != sb.StartedAt || !cPtrEq(sa.EndedAt, sb.EndedAt) || !cPtrEq(sa.Deadline, sb.Deadline) || !cPtrEq(sa.RetryAt, sb.RetryAt) || sa.Review != nil || sb.Review != nil || sa.Change != nil || sb.Change != nil || sa.Job != nil || sb.Job != nil || !slices.Equal(sa.EvidenceRefs, sb.EvidenceRefs) || len(sa.Result) != len(kvs) {
			return false
		}
		for _, kv := range kvs {
			if va, ok := sa.Result[kv.k]; !ok || va != kv.v {
				return false
			}
		}
	}
	for i := range a.History {
		ha, hb := a.History[i], b.History[i]
		if ha.Sequence != hb.Sequence || ha.Subject != hb.Subject || ha.Event != hb.Event || ha.Epoch != hb.Epoch || ha.Revision != hb.Revision || ha.RequestID != hb.RequestID || ha.Detail != hb.Detail || ha.PolicyVersion != hb.PolicyVersion || ha.Reason != hb.Reason || ha.At != hb.At || !slices.Equal(ha.EvidenceRefs, hb.EvidenceRefs) {
			return false
		}
	}
	return true
}
func (e *Engine) runTarget(ctx context.Context, id string) (t v.Target, err error) {
	defer cCatch(&err)
	cErr(!workflow.Name(id), 400, "INVALID_RUN", "invalid run ID")
	if target, ok := e.runTargets.Get(id); ok {
		return target.(v.Target), nil
	}
	var ref v.RunRef
	cThrow(cTry(e.DB.Get(ctx, store.Runs, id)).Decode(&ref, nil))
	cReq(ref.ID != id || workflow.Target(ref.Target) != nil, errors.New("run reference mismatch"))
	e.runTargets.Add(id, ref.Target)
	return ref.Target, nil
}
func (e *Engine) readRun(ctx context.Context, id string) (r *v.Run, err error) {
	defer cCatch(&err)
	return e.runAt(ctx, cTry(e.runTarget(ctx, id)), id)
}
func (e *Engine) runAt(ctx context.Context, t v.Target, id string) (r *v.Run, err error) {
	defer cCatch(&err)
	if _, state := cTry2(e.target(ctx, t, false)); state.Run != nil && state.Run.ID == id {
		return state.Run, nil
	}
	return e.archivedRun(ctx, t, id)
}
func (e *Engine) archivedRun(ctx context.Context, t v.Target, id string) (out *v.Run, err error) {
	defer cCatch(&err)
	var ref v.RunRef
	var r v.Run
	cThrow(cTry(e.DB.Get(ctx, store.Runs, id)).Decode(&ref, &r))
	cReq(r.ID != id || !r.Finished(), store.NotFound)
	cReq(ref.ID != id || ref.Target != t || r.Target != t || ref.Subject != r.Subject, errors.New("archived run identity mismatch"))
	r.Archived = true
	return &r, nil
}
func (e *Engine) Recover(ctx context.Context) (err error) {
	defer cCatch(&err)
	e.globalMu.Lock()
	defer e.globalMu.Unlock()
	cThrow(store.Walk(ctx, e.DB, store.Targets, func(row store.Record) error {
		var state v.TargetState
		cThrow(row.Decode(nil, &state))
		if row.Name == watermark {
			if state.RestoredAt != nil && state.RestoredAt.After(e.RestoreFloor) {
				e.RestoreFloor = *state.RestoredAt
			}
			return nil
		}
		e.trackDelivery(row.Name, &state.Feed)
		if standardLane.due(&state.Feed) || incidentLane.due(&state.Feed) {
			var t v.Target
			cReq(row.Decode(&t, nil) != nil || t.ID() != row.Name, errors.New("invalid event target"))
			e.queueDeliveries(t, &state.Feed)
		}
		if len(state.AdoptionClaims) > 0 {
			row = cTry(e.clearAdoption(ctx, row, &state))
		}
		if state.Run != nil || state.Pending != nil {
			cTry(e.project(ctx, row, &state))
		}
		if state.Run != nil && !state.Run.Finished() {
			e.cMu(func() {
				e.active[row.Name] = targetSchedule{}
				if e.Telemetry.HasMetrics() && state.Run.State == v.WaitingDecision {
					e.waiting[row.Name] = true
				}
			})
			for i := range state.Run.Steps {
				if a := &state.Run.Steps[i]; cIn(a.State, v.Started, v.Waiting, v.Ready) {
					cTry(e.step(ctx, state.Run, a))
				}
			}
		}
		return nil
	}))
	cThrow(store.Walk(ctx, e.DB, store.Requests, func(row store.Record) error {
		var s v.RequestState
		cThrow(row.Decode(nil, &s))
		if cIn(s.State, "", "Pending") {
			e.cMu(func() { e.pending[row.Name] = true })
			if _, perr := e.cProcess(ctx, row, false); perr != nil && cErrClient(perr) == nil {
				cThrow(perr)
			}
		}
		return nil
	}))
	var active []string
	e.cMu(func() { active = slices.Collect(maps.Keys(e.active)) })
	for _, name := range active {
		row := cTry(e.DB.Get(ctx, store.Targets, name))
		var state v.TargetState
		cThrow(row.Decode(nil, &state))
		if r := state.Run; r != nil && !r.Finished() && r.Repair == nil {
			now := e.now()
			changed := expireDelegation(r, now)
			for i := range r.Steps {
				if a := &r.Steps[i]; a.State == v.Started && a.Sent || recheckable(a) {
					if w := cTry(e.item(ctx, r, a)); !w.Step.Action.ReadOnly() {
						op := e.probe(ctx, w)
						cThrow(ctx.Err())
						changed = recordProbe(r, a, w.Step, op, now) || changed
						if recheckable(a) {
							e.cMu(func() { e.nextProbe[a.ID] = now.Add(recheckInterval) })
						}
					}
				}
			}
			if changed {
				e.cCommit(ctx, row, &state)
			}
		}
		e.cMu(func() { e.dirty[name] = true })
	}
	for _, row := range cTry(e.DB.List(ctx, store.Bindings)) {
		b, grant := cDecodeBinding(row)
		if grant.UID != "" || grant.RetiredUID != "" || row.Name != b.Resource.BindingName(b.Target.Namespace) {
			continue
		}
		if _, state, terr := e.target(ctx, b.Target, false); !errors.Is(terr, store.NotFound) {
			cThrow(terr)
			if state.Run != nil && !slices.ContainsFunc(state.Run.Steps, func(a v.Attempt) bool {
				return a.Sent && a.Change != nil && a.Change.Resource == b.Resource && cIn(a.State, v.Started, v.Unknown, v.Succeeded)
			}) {
				e.cDelOpt(ctx, store.Bindings, row)
			}
		}
	}
	e.notify()
	return nil
}
