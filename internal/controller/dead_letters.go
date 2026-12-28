package controller

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"strings"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/contract"
	"agentcd/internal/workflow"
)

// Immutable pages are published or replaced with the target CAS. A crash
// before publication only leaves an orphan for the existing retention sweep.
func (e *Engine) quarantine(ctx context.Context, t v.Target, q *v.WebhookState, dead v.DeadLetter) error {
	q.Tail = append(q.Tail, dead)
	q.DeadCount++
	if len(q.Tail) == pageEntries {
		name, err := e.seal(ctx, v.Archive{Kind: "dead", Target: t, Dead: q.Tail})
		if err != nil {
			return err
		}
		q.Pages = append(q.Pages, v.DeadPage{Name: name, End: dead.Event.Sequence})
		q.Tail = nil
	}
	return nil
}

func (e *Engine) deadPage(ctx context.Context, t v.Target, q *v.WebhookState, index int) ([]v.DeadLetter, error) {
	if index == len(q.Pages) {
		return q.Tail, nil
	}
	ref := q.Pages[index]
	a, err := e.page(ctx, t, "dead", ref.Name)
	if err != nil || len(a.Dead) == 0 || a.Dead[len(a.Dead)-1].Event.Sequence != ref.End {
		return nil, v.Err(503, "DEAD_LOG_INCOMPLETE", "restore the missing or invalid dead letter page")
	}
	return a.Dead, nil
}

func (e *Engine) visitDead(ctx context.Context, t v.Target, q *v.WebhookState, after int64, visit func(v.DeadLetter) bool) error {
	i, _ := slices.BinarySearchFunc(q.Pages, after+1, func(p v.DeadPage, n int64) int { return int(p.End - n) })
	for ; i <= len(q.Pages); i++ {
		items, err := e.deadPage(ctx, t, q, i)
		if err != nil {
			return err
		}
		for _, x := range items {
			if x.Event.Sequence > after && !visit(x) {
				return nil
			}
		}
	}
	return nil
}

func (e *Engine) settleDead(ctx context.Context, t v.Target, q *v.WebhookState, x v.DeadLetter, failure string) error {
	n := x.Event.Sequence
	i, _ := slices.BinarySearchFunc(q.Pages, n, func(p v.DeadPage, n int64) int { return int(p.End - n) })
	items, err := e.deadPage(ctx, t, q, i)
	if err != nil {
		return err
	}
	j := slices.IndexFunc(items, func(d v.DeadLetter) bool { return d.Event.ID == x.Event.ID })
	if j < 0 {
		return errors.New("redrive lost its original event")
	}
	if failure == "" {
		q.DeadCount--
		items = slices.Delete(items, j, j+1)
	} else {
		items[j].Attempts++
		items[j].Error = failure
		items[j].FailedAt = e.now()
	}
	switch {
	case i == len(q.Pages):
		q.Tail = items
	case len(items) == 0:
		q.Pages = slices.Delete(q.Pages, i, i+1)
	default:
		name, err := e.seal(ctx, v.Archive{Kind: "dead", Target: t, Dead: items})
		if err != nil {
			return err
		}
		q.Pages[i] = v.DeadPage{Name: name, End: items[len(items)-1].Event.Sequence}
	}
	return nil
}

func (e *Engine) route() string {
	if e.EventHook == nil {
		return ""
	}
	return e.EventHook.Route()
}

func (e *Engine) deliveryLimit() int {
	if h, ok := e.EventHook.(interface{ MaxAttempts() int }); ok && h.MaxAttempts() > 0 {
		return h.MaxAttempts()
	}
	return 6
}

func (e *Engine) deliveryAgeLimit() int {
	if h, ok := e.EventHook.(interface{ MaxPendingSeconds() int }); ok && h.MaxPendingSeconds() > 0 {
		return h.MaxPendingSeconds()
	}
	return 600
}

func (e *Engine) nextHook(ctx context.Context, t v.Target, log *v.EventLog, after int64, lane deliveryLane) (v.DeliveryEvent, error) {
	var item v.DeliveryEvent
	err := e.visitEvents(ctx, t, log, after, func(x v.DeliveryEvent) bool {
		if x.Hook == "" || eventLane(x) != lane {
			return true
		}
		item = x
		return false
	})
	return item, err
}

func (e *Engine) advanceDelivery(ctx context.Context, t v.Target, log *v.EventLog, x v.DeliveryEvent) error {
	lane := eventLane(x)
	q := lane.state(log)
	q.Pending--
	if q.Pending < 0 {
		return errors.New("invalid event backlog")
	}
	ack := log.Sequence
	q.Oldest = time.Time{}
	if q.Pending != 0 {
		next, err := e.nextHook(ctx, t, log, x.Sequence, lane)
		if err != nil {
			return err
		}
		if next.ID == "" {
			return errors.New("missing pending webhook event")
		}
		ack, q.Oldest = next.Sequence-1, next.At
	}
	q.Delivery = v.EventDelivery{Ack: ack}
	if q.Transfer != nil && q.Transfer.Through <= ack {
		q.Transfer = nil
	}
	trimEvents(log)
	return nil
}

func (e *Engine) WebhookStatus(ctx context.Context, who string, t v.Target, after string, limit int, laneName string) (map[string]any, error) {
	s, err := e.retainedState(ctx, who, t)
	if err != nil {
		return nil, err
	}
	if _, err = e.authorize(ctx, who, t, "delivery"); err != nil {
		return nil, err
	}
	if limit == 0 {
		limit = 30
	}
	pos := int64(0)
	if after != "" {
		pos, err = strconv.ParseInt(after, 10, 64)
	}
	if err != nil || pos < 0 || pos > s.Feed.Sequence || limit < 1 || limit > contract.MaxPageSize {
		return nil, v.Err(400, "INVALID_PAGE", "supply a webhook_status cursor and valid page size")
	}
	if laneName != "" && laneName != "standard" && laneName != "incident" {
		return nil, v.Err(400, "INVALID_ARGUMENT", "lane must be standard or incident")
	}
	lane := selectedLane(laneName)
	q := lane.state(&s.Feed)
	out := map[string]any{"target": t, "route": e.route(), "maxAttempts": e.deliveryLimit(), "maxPendingSeconds": e.deliveryAgeLimit(), "pending": q.Pending, "deadCount": q.DeadCount, "delivery": q.Delivery}
	out["lane"] = "standard"
	if lane == incidentLane {
		out["lane"] = "incident"
	}
	out["incidentPending"], out["incidentDeadCount"] = s.Feed.Incidents.Pending, s.Feed.Incidents.DeadCount
	if q.Transfer != nil {
		out["migration"] = q.Transfer
	}
	if q.Replay != nil {
		out["replay"] = q.Replay
	}
	if q.Pending > 0 {
		head, err := e.nextHook(ctx, t, &s.Feed, q.Delivery.Ack, lane)
		if err != nil {
			return nil, err
		}
		out["head"] = head
		out["oldestSeconds"] = max(0, int64(e.now().Sub(q.Oldest).Seconds()))
	}
	items := make([]v.DeadLetter, 0, limit)
	err = e.visitDead(ctx, t, q, pos, func(x v.DeadLetter) bool {
		if len(items) == limit {
			out["next"] = strconv.FormatInt(items[len(items)-1].Event.Sequence, 10)
			return false
		}
		items = append(items, x)
		return true
	})
	out["items"] = items
	return out, err
}

func validateDelivery(in v.Input) error {
	if in.Lane != "" && in.Lane != "standard" && in.Lane != "incident" {
		return workflow.Invalid("lane must be standard or incident")
	}
	if strings.TrimSpace(in.Reason) == "" || len(in.EventID) > 80 {
		return workflow.Invalid("a delivery change requires a reason and a valid event ID if supplied")
	}
	switch in.Mode {
	case "isolate":
		if in.EventID != "" && in.FromRoute == "" && in.ToRoute == "" {
			return nil
		}
	case "replay", "migrate":
		if previewPattern.MatchString(in.FromRoute) && previewPattern.MatchString(in.ToRoute) && (in.Mode == "replay" && in.FromRoute == in.ToRoute || in.Mode == "migrate" && in.FromRoute != in.ToRoute && in.EventID == "") {
			return nil
		}
	}
	return workflow.Invalid("use isolate with the current eventId, replay with matching route fingerprints, or migrate with distinct old and new fingerprints")
}

func (e *Engine) controlDelivery(ctx context.Context, req v.Request, s *v.TargetState) (*v.Run, error) {
	log, in, t := &s.Feed, req.Command.Input, req.Target
	lane := selectedLane(in.Lane)
	q := lane.state(log)
	audit := e.auditRun(req)
	if in.Mode == "isolate" {
		x, err := e.nextHook(ctx, t, log, q.Delivery.Ack, lane)
		if err != nil {
			return nil, err
		}
		if x.ID != in.EventID {
			return nil, v.Err(409, "DELIVERY_CHANGED", "refresh webhook_status before isolating the head")
		}
		if err = e.quarantine(ctx, t, q, v.DeadLetter{Event: x, Error: "OperatorIsolated", Attempts: q.Delivery.Attempts, FailedAt: e.now()}); err != nil {
			return nil, err
		}
		if err = e.advanceDelivery(ctx, t, log, x); err != nil {
			return nil, err
		}
		return audit, nil
	}
	if e.route() != in.ToRoute {
		return nil, v.Err(409, "ROUTE_CHANGED", "toRoute must match the currently configured receiver")
	}
	if q.Replay != nil && !q.Replay.Done {
		return nil, v.Err(409, "REDRIVE_BUSY", "wait for the current replay to finish")
	}
	move := v.RouteTransfer{From: in.FromRoute, To: in.ToRoute, Through: log.Sequence, AuditRunID: req.RunID}
	var first v.DeadLetter
	err := e.visitDead(ctx, t, q, 0, func(x v.DeadLetter) bool {
		if x.Event.Hook == in.FromRoute && (in.EventID == "" || in.EventID == x.Event.ID) {
			first = x
			return false
		}
		return true
	})
	if err != nil {
		return nil, err
	}
	live := false
	if in.Mode == "migrate" && q.Pending != 0 {
		if q.Transfer != nil {
			return nil, v.Err(409, "MIGRATION_BUSY", "a migration still covers pending deliveries")
		}
		var headRoute string
		err = e.visitEvents(ctx, t, log, q.Delivery.Ack, func(x v.DeliveryEvent) bool {
			if x.Hook == "" || eventLane(x) != lane {
				return true
			}
			if headRoute == "" {
				headRoute = x.Hook
			}
			live = x.Hook == move.From
			return !live
		})
		if err != nil {
			return nil, err
		}
		if live {
			q.Transfer = &move
			// Backoff and attempts belong to the head, not to later entries.
			if headRoute == move.From {
				q.Delivery = v.EventDelivery{Ack: q.Delivery.Ack}
			}
		}
	}
	if first.Event.ID == "" && !live {
		return nil, v.Err(409, "DELIVERY_CHANGED", "no matching dead or pending deliveries")
	}
	if first.Event.ID != "" {
		// A pending event that fails *during* a migration must not be
		// silently replayed by the same order that just failed to move it.
		replay := move
		replay.Through = q.Delivery.Ack
		q.Replay = &v.Redrive{RouteTransfer: replay, EventID: in.EventID, After: first.Event.Sequence - 1}
		q.PreferLive = false
	}
	return audit, nil
}
