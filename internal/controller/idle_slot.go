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
	InspectIdleSlot(context.Context, v.Application, v.VersionRef, v.Slot) (int, bool, error)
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

func (e *Engine) idleSlotHeadAnchor(ctx context.Context, t v.Target, runID string, fallback *v.Run) (time.Time, bool) {
	if fallback != nil && fallback.ID == runID {
		return idleSlotAnchor(fallback)
	}
	if runID == "" {
		return time.Time{}, false
	}
	if head, err := e.archivedRun(ctx, t, runID); err == nil {
		return idleSlotAnchor(head)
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
	if a.snap != nil && a.snap.state.IdleSlot != nil && a.snap.state.IdleSlot.Generation == a.state.Generation && a.snap.state.IdleSlot.Slot == prev.Slot {
		cp := *a.snap.state.IdleSlot
		persisted = &cp
	}
	if persisted != nil && ct.OneOf(persisted.Status, "ScaledDown", "ScalingDown") && persisted.TargetReplicas < prev.Replicas {
		return persisted, "cold", nil
	}
	if policy := a.spec.IdleSlot; policy != nil {
		targetReplicas := policy.TargetReplicas()
		if targetReplicas < prev.Replicas {
			anchor, ok := e.idleSlotHeadAnchor(ctx, a.spec.Target, a.state.LastRelease, source)
			if !ok && source != nil {
				anchor, ok = idleSlotAnchor(source)
			}
			if ok {
				wu := anchor.Add(seconds(policy.ScaleDownDelaySeconds))
				if persisted != nil {
					persisted.WarmUntil = wu
					persisted.TargetReplicas = targetReplicas
					if persisted.Status == "Blocked" {
						return persisted, "warm", &wu
					}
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

func prependColdRollbackScale(state *v.TargetState, source *v.Run, ops []string) []string {
	if source == nil || source.Release == nil || source.Release.Stable == nil {
		return ops
	}
	stable := *source.Release.Stable
	if stable.Slot.Deployment == "" || state == nil || state.IdleSlot == nil {
		return ops
	}
	idle := state.IdleSlot
	if idle.Slot != stable.Slot || !ct.OneOf(idle.Status, "ScaledDown", "ScalingDown", "Blocked") || idle.TargetReplicas >= stable.Replicas {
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

		anchor, ok := e.idleSlotHeadAnchor(ctx, t, a.state.LastRelease, nil)
		req(!ok, nil)
		warmUntil := anchor.Add(seconds(a.spec.IdleSlot.ScaleDownDelaySeconds))
		now := e.now()

		cur := a.snap.state.IdleSlot
		if cur != nil && cur.Generation == a.state.Generation && cur.Slot == prev.Slot && cur.Status == "ScaledDown" && cur.TargetReplicas <= targetReplicas {
			return
		}
		if now.Before(warmUntil) {
			if cur != nil && cur.Generation == a.state.Generation && cur.Slot == prev.Slot && cur.Status == "Scheduled" && cur.TargetReplicas == targetReplicas && cur.WarmUntil.Equal(warmUntil) {
				return
			}
			e.lockedCAS(ctx, t, a.digest, func(_ store.Record, s *v.TargetState) bool {
				if !idleSlotEligible(s, a) {
					return false
				}
				s.IdleSlot = &v.IdleSlotState{
					Slot:             prev.Slot,
					Version:          prev.Version,
					Generation:       a.state.Generation,
					SourceRunID:      a.state.LastRelease,
					PreviousReplicas: prev.Replicas,
					TargetReplicas:   targetReplicas,
					Status:           "Scheduled",
					WarmUntil:        warmUntil,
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

		ct.Check(e.stillLeader(ctx))

		recordOutcome := func(status, errCode string) {
			ts := e.now()
			e.lockedCAS(ctx, t, a.digest, func(_ store.Record, s *v.TargetState) bool {
				if !idleSlotEligible(s, a) {
					return false
				}
				prevStatus, prevErr := "", ""
				if s.IdleSlot != nil && s.IdleSlot.Generation == a.state.Generation && s.IdleSlot.Slot == prev.Slot {
					prevStatus, prevErr = s.IdleSlot.Status, s.IdleSlot.Error
				}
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
				shouldEmit := status == "ScaledDown" && prevStatus != "ScaledDown" || status == "Blocked" && (prevStatus != "Blocked" || prevErr != errCode)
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
				return true
			})
		}

		liveReplicas, exists, ierr := drv.InspectIdleSlot(ctx, a.spec, *a.state.Stable, prev.Slot)
		if ierr != nil {
			ct.Check(ctx.Err())
			code := cmp.Or(ct.Deref(clientFault(ierr)).Code, "IDLE_SLOT_BLOCKED")
			recordOutcome("Blocked", code)
			return
		}
		if !exists || liveReplicas <= targetReplicas {
			recordOutcome("ScaledDown", "")
			return
		}

		// Persist ScalingDown intent BEFORE writing to Kubernetes so a crash
		// mid-write still causes historical rollback to scale the slot back up.
		armed := false
		e.lockedCAS(ctx, t, a.digest, func(_ store.Record, s *v.TargetState) bool {
			if !idleSlotEligible(s, a) {
				return false
			}
			ts := e.now()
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
			armed = true
			return true
		})
		req(!armed, nil)

		ct.Check(e.stillLeader(ctx))
		marker := fmt.Sprintf("idle-scale-g%s", strconv.FormatInt(a.state.Generation, 10))
		if _, serr := drv.ScaleIdleSlot(ctx, a.spec, *a.state.Stable, prev.Slot, targetReplicas, marker); serr != nil {
			ct.Check(ctx.Err())
			code := cmp.Or(ct.Deref(clientFault(serr)).Code, "IDLE_SLOT_BLOCKED")
			recordOutcome("Blocked", code)
			return
		}
		recordOutcome("ScaledDown", "")
	})
}

func idleSlotEligible(s *v.TargetState, a application) bool {
	return s != nil && s.Application != nil && s.Application.Mode == "active" && s.Application.RecoveryRun == "" &&
		s.Application.Generation == a.state.Generation && s.Application.Stable != nil && s.Application.Previous != nil &&
		v.Digest(*s.Application) == v.Digest(a.state) && s.Pending == nil && (s.Run == nil || s.Run.Finished())
}
