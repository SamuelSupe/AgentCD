package controller

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/store"
	"agentcd/internal/workflow"
)

const repairActor = "system:agentcd:repair"

// A change in readiness does not restart the grace period for an identical
// image drift. Repeated observations emit neither drift nor health events.
func (e *Engine) recordInspection(ctx context.Context, s *v.TargetState, view v.Inspection) (bool, error) {
	old := s.Inspection
	same := old != nil && sameObservation(*old, view)
	if same && old.PreviewDigest == view.PreviewDigest {
		view.Since = old.Since
	}
	healthChanged := old == nil && view.Health != "Healthy" || old != nil && old.Health != view.Health
	if same && !healthChanged && view.Blocked == old.Blocked && view.PreviewDigest == old.PreviewDigest && view.CheckedAt.Sub(old.CheckedAt) < 5*time.Minute {
		return false, nil
	}
	emit := func(kind, status, digest string) error {
		return e.emit(ctx, view.Target, &s.Feed, v.DeliveryEvent{Type: kind, RunID: view.StableRunID, Version: view.StableVersion, Status: status, Code: view.Blocked, Digest: digest})
	}
	// Unknown interrupts the automatic repair grace period, but cannot
	// establish whether a previously observed difference has gone away.
	open := s.OpenDrift
	switch view.Status {
	case "Drifted":
		open = v.Digest([]any{view.Generation, view.StableRunID, driftFields(view)})
	case "Healthy", "Unhealthy":
		open = ""
	}
	if open != s.OpenDrift {
		status, digest := "Drifted", open
		if open == "" {
			status, digest = "Resolved", s.OpenDrift
		}
		if err := emit("application.drift", status, digest); err != nil {
			return false, err
		}
		s.OpenDrift = open
	}
	if healthChanged {
		if err := emit("application.health_changed", view.Health, v.Digest(driftFields(view))); err != nil {
			return false, err
		}
	}
	s.Inspection = &view
	return true, nil
}

// Patrol observes the workload outside the admission lock. If the target
// changed during the read, discard all evidence and try the next interval.
func (e *Engine) Patrol(ctx context.Context, t v.Target) error {
	app, digest, err := e.appSpec(ctx, t)
	if err != nil {
		return err
	}
	p := workflow.EffectivePatrol(app.Patrol)
	if p.Mode == "ignore" {
		return nil
	}
	row, s, err := e.target(ctx, t, false)
	if errors.Is(err, store.NotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	if inspectable(&s) != "" {
		return nil
	}
	// Leave time to persist Unknown when a workload read times out.
	readCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	view, _, readErr := e.inspect(readCtx, repairActor, app, digest, &s)
	cancel()
	e.Telemetry.Patrol(ctx, p.Mode, view.Status)
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if readErr != nil && view.Status != "Unknown" {
		return readErr
	}
	same := s.Inspection != nil && sameObservation(*s.Inspection, view) && s.Inspection.PreviewDigest == view.PreviewDigest
	auto := p.Mode == "auto" && same && view.Allowed && view.PreviewDigest != "" && s.FailedRepair != view.PreviewDigest &&
		!view.CheckedAt.Before(view.Since.Add(time.Duration(p.GraceSeconds)*time.Second))
	err = func() error {
		e.mu.Lock()
		defer e.mu.Unlock()
		if err := e.stillLeader(ctx); err != nil {
			return err
		}
		latest, err := e.DB.Get(ctx, store.Targets, t.ID())
		if err != nil {
			return err
		}
		if !sameRecord(row, latest) {
			return errRescan
		}
		_, current, err := e.appSpec(ctx, t)
		if err != nil {
			return err
		}
		if current != digest {
			return errRescan
		}
		prior := s.Feed.Sequence
		changed, err := e.recordInspection(ctx, &s, view)
		if err != nil {
			return err
		}
		if changed {
			if view.Status == "Healthy" {
				s.FailedRepair = ""
			}
			if _, err = e.updateTarget(ctx, row, s, prior); err != nil {
				return err
			}
		}
		return nil
	}()
	if errors.Is(err, errRescan) {
		return nil
	}
	if err != nil {
		return err
	}
	if auto {
		id := fmt.Sprintf("%s-%srepair-%s", view.CheckedAt.Format(v.TimeLayout), e.RequestIDTag(), v.Hash(view.PreviewDigest + view.Since.String())[:32])
		_, err = e.Submit(ctx, repairActor, id, v.Command{Kind: "repair", Input: v.Input{Target: &t, PreviewDigest: view.PreviewDigest, Reason: "Persistent drift from the confirmed stable release"}})
		return err
	}
	return readErr
}

func (e *Engine) patrolLoop(ctx context.Context) {
	if _, ok := e.Driver.(patrolDriver); !ok {
		return
	}
	ctx = store.Polling(ctx)
	type job struct {
		target   v.Target
		version  string
		artifact bool
	}
	due := map[job]time.Time{}
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		}
		now := e.now()
		next := map[job]time.Time{}
		var wg sync.WaitGroup
		slots := make(chan struct{}, 4)
		err := store.Walk(ctx, e.DB, store.Applications, func(row store.Record) error {
			var head struct {
				Target    v.Target         `json:"target"`
				Patrol    v.PatrolPolicy   `json:"patrol"`
				Artifacts v.ArtifactPolicy `json:"artifactPolicy"`
			}
			if row.Decode(&head, nil) != nil || workflow.Target(head.Target) != nil || applicationName(head.Target) != row.Name {
				return nil
			}
			t := head.Target
			// The two checks share a target CAS. Run them sequentially per
			// application so a fast registry cannot starve drift updates.
			var tasks []func()
			schedule := func(artifact bool, interval int, run func(context.Context, v.Target) error) {
				j := job{t, row.Version, artifact}
				if now.Before(due[j]) {
					next[j] = due[j]
					return
				}
				next[j] = now.Add(time.Duration(min(86400, max(5, interval))) * time.Second)
				tasks = append(tasks, func() {
					check, cancel := context.WithTimeout(ctx, 20*time.Second)
					defer cancel()
					if err := run(check, t); err != nil && ctx.Err() == nil {
						slog.Warn("application check deferred", "target", t, "artifacts", artifact, "error", safe(err))
					}
				})
			}
			p := workflow.EffectivePatrol(head.Patrol)
			if p.Mode != "ignore" {
				schedule(false, p.IntervalSeconds, e.Patrol)
			}
			if head.Artifacts.Mode != "" {
				seconds := head.Artifacts.IntervalSeconds
				if seconds == 0 {
					seconds = 300
				}
				schedule(true, seconds, e.monitorReadiness)
			}
			if len(tasks) == 0 {
				return nil
			}
			select {
			case slots <- struct{}{}:
			case <-ctx.Done():
				return ctx.Err()
			}
			wg.Go(func() {
				defer func() { <-slots }()
				for _, run := range tasks {
					if ctx.Err() != nil {
						return
					}
					run()
				}
			})
			return nil
		})
		wg.Wait()
		if err == nil {
			due = next
		} else if ctx.Err() == nil {
			slog.Warn("application patrol inventory failed", "error", safe(err))
		}
		timer.Reset(5 * time.Second)
	}
}
