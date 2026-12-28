package controller

import (
	"context"
	"errors"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/store"
	"agentcd/internal/workflow"
)

var errRescan = errors.New("target changed during retention scan")

type sweep struct {
	engine      *Engine
	app         v.Application
	digest      string
	policy      v.Retention
	inventory   *targetInventory
	protected   references
	used        map[v.Resource]bool
	configUsers configConsumers
	revisions   map[string][]store.Record
	snapshot    store.Record
}

func (e *Engine) maintenanceLoop(ctx context.Context) {
	interval := e.MaintenanceInterval
	if interval <= 0 {
		interval = time.Hour
	}
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
			if err := e.Compact(ctx); err != nil && ctx.Err() == nil {
				slog.Warn("history maintenance deferred", "error", safe(err))
			}
			timer.Reset(interval)
		}
	}
}

func (e *Engine) Compact(ctx context.Context) (result error) {
	started := time.Now()
	defer func() { e.Telemetry.Sweep(ctx, started, result == nil) }()
	idx, err := e.inventory(ctx)
	if err != nil {
		return err
	}
	var first error
	for t, inv := range idx.targets {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if inv.snapshot.Name == "" || inv.pending {
			continue
		}
		sw := &sweep{engine: e, inventory: inv, snapshot: inv.snapshot, revisions: idx.revisions, configUsers: idx.configUsers, used: map[v.Resource]bool{}}
		if err = sw.compact(ctx, t); err != nil && !errors.Is(err, errRescan) {
			slog.Warn("target maintenance deferred", "target", t, "error", safe(err))
			if first == nil {
				first = err
			}
		}
	}
	// Plan validation can leave an immutable revision with no committed
	// run. Recheck after the complete producer and consumer inventories.
	for id, rows := range idx.revisions {
		if idx.owners[id] {
			continue
		}
		if err = e.removeOrphanRevisions(ctx, id, rows); err != nil && first == nil {
			first = err
		}
	}
	return first
}
func (e *Engine) stillLeader(ctx context.Context) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if e.CheckLeader != nil {
		return e.CheckLeader(ctx)
	}
	return nil
}
func (e *Engine) removeOrphanRevisions(ctx context.Context, id string, rows []store.Record) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if len(e.pending) != 0 {
		return nil
	}
	if err := e.stillLeader(ctx); err != nil {
		return err
	}
	_, err := e.DB.Get(ctx, store.Runs, id)
	if !errors.Is(err, store.NotFound) {
		return err
	}
	for _, row := range rows {
		if err = e.removeRecord(ctx, store.Revisions, row); err != nil {
			return err
		}
	}
	return nil
}
func (e *Engine) removeRecord(ctx context.Context, kind string, row store.Record) error {
	err := e.DB.Delete(ctx, kind, row)
	if err == nil {
		e.Telemetry.Removed(ctx, kind)
	}
	if errors.Is(err, store.NotFound) {
		return nil
	}
	return err
}
func sameRecord(a, b store.Record) bool {
	return a.UID == b.UID && a.Version == b.Version && a.Name == b.Name
}

func (e *Engine) maintenanceApp(ctx context.Context, t v.Target) (v.Application, string, error) {
	a, digest, err := e.appSpec(ctx, t)
	if errors.Is(err, store.NotFound) {
		return v.Application{Target: t}, "", nil
	}
	return a, digest, err
}

// Every irreversible operation checks the same target and policy snapshot.
// Never hold the controller lock over a collection walk or a whole sweep.
func (s *sweep) mutate(ctx context.Context, fn func() error) error {
	e := s.engine
	e.mu.Lock()
	defer e.mu.Unlock()
	if err := e.stillLeader(ctx); err != nil {
		return err
	}
	rec, err := e.DB.Get(ctx, store.Targets, s.snapshot.Name)
	if err != nil {
		return err
	}
	if !sameRecord(rec, s.snapshot) {
		return errRescan
	}
	_, digest, err := e.maintenanceApp(ctx, s.app.Target)
	if err != nil {
		return err
	}
	if digest != s.digest {
		return errRescan
	}
	for name := range e.pending {
		row, err := e.DB.Get(ctx, store.Requests, name)
		if err != nil {
			return errRescan
		}
		var req v.Request
		if row.Decode(&req, nil) != nil || req.Target == s.app.Target {
			return errRescan
		}
	}
	return fn()
}

func (s *sweep) compact(ctx context.Context, t v.Target) error {
	e, x := s.engine, s.inventory
	rec, state, err := e.target(ctx, t, false)
	if err != nil {
		return err
	}
	if !sameRecord(rec, s.snapshot) || state.Pending != nil || len(state.AdoptionClaims) > 0 {
		return errRescan
	}
	if s.app, s.digest, err = e.maintenanceApp(ctx, t); err != nil {
		return err
	}
	if s.digest == "" && (state.Application != nil || len(state.Catalog) > 0) {
		return errRescan
	}
	s.policy = workflow.EffectiveRetention(s.app.Retention)
	if s.protected, err = e.references(ctx, t, &state); err != nil {
		return err
	}
	maps.Copy(s.protected.runs, x.requests)
	ix, err := e.pinIndex(ctx, t, state.PinHistory)
	if err != nil {
		return err
	}
	if err = ix.validate(s.app); err != nil {
		return err
	}
	now := e.now()
	expire := map[string]bool{}
	for id, h := range x.summaries {
		if _, live := x.runs[id]; !live && !s.protected.runs[id] && !h.ended.AddDate(0, 0, s.policy.ArchiveDays).After(now) {
			expire[id] = true
		}
	}
	floor, err := x.historyBoundary(&state, expire)
	if err != nil {
		return err
	}
	staticWarning := len(s.app.Versions)*100 >= workflow.MaxVersions*s.policy.WarnPercent
	if s.digest != "" && (len(state.Catalog) > 0 || state.CapacityWarning != staticWarning) || floor != state.HistoryFloor {
		err = s.mutate(ctx, func() error {
			prior := state.Feed.Sequence
			changed := false
			var err error
			if s.digest != "" {
				changed, err = e.trimReferenced(ctx, s.app, &state, ix, s.protected)
				if err != nil {
					return err
				}
			}
			if changed || floor != state.HistoryFloor {
				state.HistoryFloor = floor
				s.snapshot, err = e.updateTarget(ctx, rec, state, prior)
			}
			return err
		})
		if err != nil {
			return err
		}
	}
	for _, key := range state.Feed.Pages {
		ix.pages[key.Name] = true
	}
	for _, key := range state.Feed.Incidents.Pages {
		ix.pages[key.Name] = true
	}
	for _, key := range state.Feed.Webhook.Pages {
		ix.pages[key.Name] = true
	}
	for _, page := range x.pages {
		if !ix.pages[page.Name] {
			if err = s.mutate(ctx, func() error { return e.removeRecord(ctx, store.Archives, page) }); err != nil {
				return err
			}
		}
	}
	ids := slices.SortedFunc(maps.Keys(x.runs), func(a, b string) int {
		if cmp := x.runs[b].ended.Compare(x.runs[a].ended); cmp != 0 {
			return cmp
		}
		return strings.Compare(b, a)
	})
	for i, id := range ids {
		item := x.runs[id]
		keep := i < s.policy.KeepRuns || s.protected.runs[id] || item.held || item.ended.IsZero() ||
			item.ended.AddDate(0, 0, s.policy.HistoryDays).After(now) || item.incident && x.notices[id].Name == ""
		if keep {
			for _, res := range item.resources {
				s.used[res] = true
			}
			continue
		}
		if err = s.retireRun(ctx, id, item); err != nil {
			return err
		}
		delete(x.runs, id)
	}
	// A crash after the primary deletion is harmless. Revisions and
	// delivered notices remain independently discoverable by run ID.
	for id, row := range x.notices {
		if _, ok := x.runs[id]; ok || s.protected.runs[id] {
			continue
		}
		if err = s.mutate(ctx, func() error { return e.removeRecord(ctx, store.Notices, row) }); err != nil {
			return err
		}
	}
	for id := range expire {
		if err = s.mutate(ctx, func() error { return e.removeRecord(ctx, store.Archives, x.summaries[id].row) }); err != nil {
			return err
		}
	}
	if state.Run != nil && (!state.Run.Finished() || len(state.Run.Blockers()) > 0 || state.Run.Control.Mode == v.Draining) || state.Application != nil && state.Application.RecoveryRun != "" {
		return nil
	}
	return s.retireBindings(ctx, &state)
}

func (x *targetInventory) historyBoundary(state *v.TargetState, expire map[string]bool) (string, error) {
	floor := state.HistoryFloor
	if state.Application == nil || len(expire) == 0 {
		return floor, nil
	}
	seen := map[string]bool{}
	for id := state.Application.LastRelease; id != "" && id != floor; {
		if expire[id] {
			return id, nil
		}
		parent, ok := x.parents[id]
		if !ok || seen[id] {
			return floor, errors.New("incomplete or cyclic release history")
		}
		seen[id] = true
		id = parent
	}
	return floor, nil
}

func summarize(r *v.Run) v.RunSummary {
	a := v.RunSummary{ID: r.ID, ExternalTaskID: r.ExternalTaskID, Subject: r.Subject, Kind: "workflow", State: r.State, Created: r.Created, Ended: *r.EndedAt, Digest: v.Digest(r), Revision: r.Revision, Revisions: r.Revisions}
	if r.Revision == 0 && len(r.History) > 0 {
		a.Kind = r.History[len(r.History)-1].Event
	}
	if r.Release != nil {
		a.Kind = "release"
		rel := *r.Release
		rel.Protection = nil
		a.Release = &rel
	}
	if r.Restore != nil {
		a.Kind = "rollback"
		restore := *r.Restore
		restore.Operations = nil
		a.Restore = &restore
	}
	if r.Repair != nil {
		a.Kind = "repair"
	}
	for _, res := range runResources(r) {
		if res.Kind == "ConfigMap" {
			a.Configs = append(a.Configs, res.Name)
		}
	}
	slices.Sort(a.Configs)
	return a
}

func (s *sweep) retireRun(ctx context.Context, id string, item historyItem) error {
	e := s.engine
	row, err := e.DB.Get(ctx, store.Runs, id)
	if err != nil {
		return err
	}
	if !sameRecord(row, item.row) {
		return errRescan
	}
	var r v.Run
	if err = row.Decode(nil, &r); err != nil {
		return err
	}
	if !r.Finished() || r.ID != id || r.Target != s.app.Target || len(r.Blockers()) > 0 || r.Control.Mode == v.Draining {
		return errRescan
	}
	summary := summarize(&r)
	archive := v.Archive{Kind: "run", Target: r.Target, Run: &summary}
	archived, err := store.Ensure(ctx, e.DB, store.Archives, summaryName(id), archive)
	if err != nil {
		return err
	}
	var verified v.Archive
	if archived.Decode(&verified, nil) != nil || v.Digest(verified) != v.Digest(archive) {
		return errors.New("run archive verification failed")
	}
	if err = s.mutate(ctx, func() error {
		proof, err := e.DB.Get(ctx, store.Archives, archived.Name)
		if err != nil {
			return err
		}
		if !sameRecord(proof, archived) {
			return errRescan
		}
		return e.removeRecord(ctx, store.Runs, row)
	}); err != nil {
		return err
	}
	e.runTargets.Remove(id)
	for _, rev := range s.revisions[id] {
		if err = s.mutate(ctx, func() error { return e.removeRecord(ctx, store.Revisions, rev) }); err != nil {
			return err
		}
	}
	return nil
}
