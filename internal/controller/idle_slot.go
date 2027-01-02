package controller

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"strconv"
	"time"

	v "agentcd/api/v1alpha1"
	ct "agentcd/internal/contract"
	"agentcd/internal/store"
	"agentcd/internal/workflow"
)

type idleSlotDriver interface {
	IdleSlotCapacity(context.Context, v.Target, v.Slot) (int, bool, error)
	InspectIdleSlot(context.Context, v.Application, v.VersionRef, v.Slot) (int, bool, error)
	InspectRollbackSlot(context.Context, v.Target, v.Slot, []string) (int, bool, error)
	ScaleIdleSlot(context.Context, v.Application, v.VersionRef, v.Slot, int, string) (bool, error)
}

func idleSlotAnchor(head *v.Run) (time.Time, bool) {
	if head == nil || head.Release == nil {
		return time.Time{}, false
	}
	if head.Release.PromotedAt != nil && head.Restore == nil {
		return *head.Release.PromotedAt, true
	}
	if head.Release.RestoredAt != nil {
		return *head.Release.RestoredAt, true
	}
	return time.Time{}, false
}

func (e *Engine) idleSlotHeadAnchor(ctx context.Context, t v.Target, state v.ApplicationState, fallback *v.Run) (time.Time, bool) {
	runIDs := []string{state.LastRelease}
	if state.Stable != nil && state.Stable.RunID != "" && state.Stable.RunID != state.LastRelease {
		runIDs = append(runIDs, state.Stable.RunID)
	}
	for _, runID := range runIDs {
		if runID == "" {
			continue
		}
		if fallback != nil && fallback.ID == runID {
			if at, ok := idleSlotAnchor(fallback); ok {
				return at, true
			}
		}
		if head, err := e.archivedRun(ctx, t, runID); err == nil {
			if at, ok := idleSlotAnchor(head); ok {
				return at, true
			}
		}
	}
	return time.Time{}, false
}

// idleSlotView computes the current idle-slot status and warm/cold rollback
// semantics for an application without mutating any state.
func (e *Engine) idleSlotView(ctx context.Context, a application, source *v.Run) (idle *v.IdleSlotState, mode string, warmUntil *time.Time) {
	if a.state.Stable == nil || a.state.Previous == nil || a.state.Stable.Slot == a.state.Previous.Slot {
		return nil, "", nil
	}
	prev := *a.state.Previous
	var persisted *v.IdleSlotState
	if a.snap != nil && a.snap.state.IdleSlot != nil && a.snap.state.IdleSlot.Slot == prev.Slot &&
		(a.snap.state.IdleSlot.Generation == a.state.Generation || a.snap.state.IdleSlot.Version == prev.Version) {
		cp := *a.snap.state.IdleSlot
		persisted = &cp
	}
	if persisted != nil && persisted.Status == "Blocked" {
		return persisted, "", nil
	}
	if persisted != nil && ct.OneOf(persisted.Status, "ScaledDown", "ScalingDown") && persisted.TargetReplicas < prev.Replicas {
		return persisted, "cold", nil
	}
	if policy := a.spec.IdleSlot; policy != nil {
		targetReplicas := policy.TargetReplicas()
		if targetReplicas < prev.Replicas {
			anchor, ok := e.idleSlotHeadAnchor(ctx, a.spec.Target, a.state, source)
			if !ok && source != nil {
				anchor, ok = idleSlotAnchor(source)
			}
			if ok {
				wu := anchor.Add(seconds(policy.ScaleDownDelaySeconds))
				if persisted != nil {
					persisted.WarmUntil = wu
					persisted.TargetReplicas = targetReplicas
					return persisted, "warm", &wu
				}
				return &v.IdleSlotState{
					Slot:             prev.Slot,
					Version:          prev.Version,
					Generation:       a.state.Generation,
					SourceRunID:      a.state.LastRelease,
					PreviousReplicas: prev.Replicas,
					TargetReplicas:   targetReplicas,
					Status:           "Scheduled",
					WarmUntil:        wu,
				}, "warm", &wu
			}
		}
	}
	return persisted, "warm", nil
}

func (e *Engine) appIdleSlotView(ctx context.Context, a application) (*v.IdleSlotState, string) {
	idle, mode, _ := e.idleSlotView(ctx, a, nil)
	return idle, mode
}

func (e *Engine) prependColdRollbackScale(ctx context.Context, state *v.TargetState, source *v.Run, ops []string) []string {
	if source == nil || source.Release == nil || source.Release.Stable == nil {
		return ops
	}
	stable := *source.Release.Stable
	if stable.Slot.Deployment == "" || state == nil || state.IdleSlot == nil {
		return ops
	}
	idle := state.IdleSlot
	if idle.Slot != stable.Slot || idle.Version != stable.Version || idle.TargetReplicas >= stable.Replicas {
		return ops
	}
	// A recorded intent (or a failed scale-down) is not evidence that the
	// slot is still offline, or that it needs any additional replicas.
	drv := driverAs[idleSlotDriver](e.Driver, 422, "UNSUPPORTED_EXECUTOR", "executor cannot inspect the rollback slot")
	live, exists := ct.Must2(drv.InspectRollbackSlot(ctx, source.Target, stable.Slot, source.Plan.Protect.AllServices()))
	fail(!exists, 409, "IDLE_SLOT_MISSING", "rollback Deployment/%s is missing", stable.Slot.Deployment)
	fail(live > stable.Replicas, 409, "RESOURCE_DRIFT", "rollback would reduce capacity of Deployment/%s", stable.Slot.Deployment)
	if live == stable.Replicas {
		return ops
	}
	scaleRef, readyRef := "scaleStable:"+stable.Slot.Deployment, "readyStable:"+stable.Slot.Deployment
	if slices.Contains(ops, scaleRef) {
		return ops
	}
	return append([]string{scaleRef, readyRef}, ops...)
}

// ReconcileIdleSlot scales down the superseded Deployment slot after its warm
// rollback window expires, while the active stable slot remains verified and
// the target is idle.
func (e *Engine) ReconcileIdleSlot(ctx context.Context, t v.Target) error {
	return ct.Try(func() {
		drv := ct.As[idleSlotDriver](e.Driver)
		req(drv == nil, nil)
		ent := ct.Must(e.appSpecEnt(ctx, t))
		req(ent.spec.IdleSlot == nil, nil)
		a := application{spec: ent.spec, digest: ent.digest, ent: ent}
		e.loadAppState(ctx, &a, store.TargetIndex{})
		req(a.snap == nil || a.state.Mode != "active" || a.state.Stable == nil || a.state.Previous == nil || a.state.RecoveryRun != "" || a.busy() || a.snap.state.Pending != nil || a.state.Stable.Slot == a.state.Previous.Slot || workflow.Topology(a.spec) != a.state.TopologyDigest, nil)

		prev := *a.state.Previous
		targetReplicas := a.spec.IdleSlot.TargetReplicas()
		req(prev.Replicas <= targetReplicas, nil)

		anchor, ok := e.idleSlotHeadAnchor(ctx, t, a.state, nil)
		req(!ok, nil)
		warmUntil := anchor.Add(seconds(a.spec.IdleSlot.ScaleDownDelaySeconds))
		now := e.now()

		cur := a.snap.state.IdleSlot
		cooled := cur != nil && cur.Slot == prev.Slot && (cur.Generation == a.state.Generation || cur.Version == prev.Version) && cur.Status == "ScaledDown" && cur.TargetReplicas <= targetReplicas
		warm := now.Before(warmUntil)
		if cooled || warm && cur != nil && cur.Generation == a.state.Generation && cur.Slot == prev.Slot && cur.Status == "Scheduled" && cur.TargetReplicas == targetReplicas && cur.WarmUntil.Equal(warmUntil) {
			// Check cached slots with one Deployment read. A completed scale-down
			// must never trigger another write after an out-of-band scale-up.
			live, exists := ct.Must2(drv.IdleSlotCapacity(ctx, t, prev.Slot))
			if exists && (cooled || live >= prev.Replicas) {
				return
			}
		}
		if warm {
			// If the idle slot is already scaled down (e.g. after an in-place
			// rollback of a newer release), preserve cold-rollback awareness
			// instead of recording "Scheduled" for the warm window.
			nextStatus, nextError := "Scheduled", ""
			recordTarget := targetReplicas
			var scaledAt *time.Time
			liveReplicas, exists := ct.Must2(drv.InspectIdleSlot(ctx, a.spec, *a.state.Stable, prev.Slot))
			if !exists {
				nextStatus, nextError = "Blocked", "IDLE_SLOT_MISSING"
			} else if liveReplicas < prev.Replicas {
				// A partial scale-down still needs to reach the policy target
				// after the warm window expires.
				nextStatus, recordTarget, scaledAt = "ScaledDown", max(liveReplicas, targetReplicas), &now
			}
			e.lockedCAS(ctx, t, a.digest, func(_ store.Record, s *v.TargetState) bool {
				if !idleSlotEligible(s, a) || s.IdleSlot != nil && s.IdleSlot.Generation == a.state.Generation &&
					s.IdleSlot.Status == nextStatus && s.IdleSlot.Slot == prev.Slot && s.IdleSlot.Error == nextError &&
					s.IdleSlot.TargetReplicas == recordTarget && s.IdleSlot.WarmUntil.Equal(warmUntil) {
					return false
				}
				s.IdleSlot = &v.IdleSlotState{
					Slot:             prev.Slot,
					Version:          prev.Version,
					Generation:       a.state.Generation,
					SourceRunID:      a.state.LastRelease,
					PreviousReplicas: prev.Replicas,
					TargetReplicas:   recordTarget,
					Status:           nextStatus,
					Error:            nextError,
					WarmUntil:        warmUntil,
					ScaledAt:         scaledAt,
				}
				return true
			})
			return
		}

		// Rate-limit retries when previously blocked.
		if cur != nil && cur.Generation == a.state.Generation && cur.Slot == prev.Slot && cur.Status == "Blocked" && cur.LastAttemptAt != nil {
			retryAfter := seconds(min(300, max(5, workflow.EffectivePatrol(a.spec.Patrol).IntervalSeconds)))
			req(now.Before(cur.LastAttemptAt.Add(retryAfter)), nil)
		}

		// Hold the per-target lock across arming "ScalingDown" and the
		// Kubernetes scale write so a concurrent release or historical rollback
		// cannot race with idle-slot scale-down on the same Deployment slot.
		defer e.unlockTarget(e.lockTarget(t))
		ct.Check(e.stillLeader(ctx))

		row, s := ct.Must2(e.target(ctx, t, false))
		_, curDigest := ct.Must2(e.appSpec(ctx, t))
		req(curDigest != a.digest || !idleSlotEligible(&s, a), nil)

		priorStatus, priorErr, priorTarget, priorNotified := "", "", 0, false
		if s.IdleSlot != nil && s.IdleSlot.Generation == a.state.Generation && s.IdleSlot.Slot == prev.Slot {
			priorStatus, priorErr, priorTarget, priorNotified = s.IdleSlot.Status, s.IdleSlot.Error, s.IdleSlot.TargetReplicas, s.IdleSlot.LastAttemptAt != nil
		}
		updateOutcome := func(status, errCode string) {
			ts := e.now()
			priorSeq := s.Feed.Sequence
			next := &v.IdleSlotState{
				Slot:             prev.Slot,
				Version:          prev.Version,
				Generation:       a.state.Generation,
				SourceRunID:      a.state.LastRelease,
				PreviousReplicas: prev.Replicas,
				TargetReplicas:   targetReplicas,
				Status:           status,
				WarmUntil:        warmUntil,
				LastAttemptAt:    &ts,
				Error:            errCode,
			}
			if status == "ScaledDown" {
				next.ScaledAt = &ts
			}
			s.IdleSlot = next
			shouldEmit := status == "ScaledDown" && (!priorNotified || priorStatus != "ScaledDown" || priorTarget > targetReplicas) ||
				status == "Blocked" && (!priorNotified || priorStatus != "Blocked" || priorErr != errCode)
			priorStatus, priorErr, priorTarget, priorNotified = status, errCode, targetReplicas, true
			e.emitIf(shouldEmit, ctx, t, &s.Feed, v.DeliveryEvent{
				Type:    "application.idle_slot_scaled",
				RunID:   a.state.LastRelease,
				Version: prev.Version,
				Status:  status,
				Code:    errCode,
				Summary: &v.EventSummary{
					Action:    "scale_down",
					Resource:  "Deployment/" + prev.Slot.Deployment,
					Automatic: true,
				},
			})
			row = ct.Must(e.updateTarget(ctx, row, s, priorSeq))
		}

		opCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		liveReplicas, exists, ierr := drv.InspectIdleSlot(opCtx, a.spec, *a.state.Stable, prev.Slot)
		if ierr != nil {
			ct.Check(ctx.Err())
			code := cmp.Or(ct.Deref(clientFault(ierr)).Code, "IDLE_SLOT_BLOCKED")
			updateOutcome("Blocked", code)
			return
		}
		if !exists {
			updateOutcome("Blocked", "IDLE_SLOT_MISSING")
			return
		}
		if liveReplicas <= targetReplicas {
			updateOutcome("ScaledDown", "")
			return
		}

		// Persist ScalingDown intent BEFORE writing to Kubernetes so a crash
		// mid-write still causes historical rollback to scale the slot back up.
		ts := e.now()
		priorSeq := s.Feed.Sequence
		s.IdleSlot = &v.IdleSlotState{
			Slot:             prev.Slot,
			Version:          prev.Version,
			Generation:       a.state.Generation,
			SourceRunID:      a.state.LastRelease,
			PreviousReplicas: prev.Replicas,
			TargetReplicas:   targetReplicas,
			Status:           "ScalingDown",
			WarmUntil:        warmUntil,
			LastAttemptAt:    &ts,
		}
		row = ct.Must(e.updateTarget(ctx, row, s, priorSeq))

		ct.Check(e.stillLeader(ctx))
		marker := fmt.Sprintf("idle-scale-g%s", strconv.FormatInt(a.state.Generation, 10))
		if _, serr := drv.ScaleIdleSlot(opCtx, a.spec, *a.state.Stable, prev.Slot, targetReplicas, marker); serr != nil {
			ct.Check(ctx.Err())
			code := cmp.Or(ct.Deref(clientFault(serr)).Code, "IDLE_SLOT_BLOCKED")
			updateOutcome("Blocked", code)
			return
		}
		updateOutcome("ScaledDown", "")
	})
}

func idleSlotEligible(s *v.TargetState, a application) bool {
	return s != nil && s.Application != nil && s.Application.Mode == "active" && s.Application.RecoveryRun == "" &&
		s.Application.Generation == a.state.Generation && s.Application.Stable != nil && s.Application.Previous != nil &&
		v.Digest(*s.Application) == v.Digest(a.state) && s.Pending == nil && (s.Run == nil || s.Run.Finished())
}
