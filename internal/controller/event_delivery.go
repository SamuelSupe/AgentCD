package controller

import (
	"context"
	"errors"
	"log/slog"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/store"
)

// Both lanes consume one immutable event sequence. Separate cursors and
// workers keep a slow subscriber or a replay from delaying a circuit alert.
type deliveryLane uint8

const (
	standardLane deliveryLane = iota
	incidentLane
	laneCount
)

func eventLane(x v.DeliveryEvent) deliveryLane {
	if x.Type == "release.circuit_opened" || x.Type == "recovery.failed" || x.Type == "release.recovery_required" {
		return incidentLane
	}
	return standardLane
}
func selectedLane(name string) deliveryLane {
	if name == "incident" {
		return incidentLane
	}
	return standardLane
}
func (l deliveryLane) state(log *v.EventLog) *v.WebhookState {
	if l == incidentLane {
		return &log.Incidents
	}
	return &log.Webhook
}
func (l deliveryLane) due(log *v.EventLog) bool {
	q := l.state(log)
	return q.Delivery.Ack < log.Sequence || q.Replay != nil && !q.Replay.Done
}
func (e *Engine) queueDeliveries(t v.Target, log *v.EventLog) {
	for lane, queue := range e.eventQueues {
		if queue != nil && deliveryLane(lane).due(log) {
			queue.Add(t)
		}
	}
}

type EventHook interface {
	Matches(v.Target, string) bool
	Route() string
	DeliverEvent(context.Context, string, v.Target, v.DeliveryEvent) string
}

// Projecting a receipt, delivering an event and maintenance never re-emit the
// run's transitions. Queue an ambiguous result too: delivery reads committed
// state, never the proposed value.
func (e *Engine) updateTarget(ctx context.Context, rec store.Record, s v.TargetState, prior int64) (store.Record, error) {
	var t v.Target
	if err := rec.Decode(&t, nil); err != nil || t.ID() != rec.Name {
		return rec, errors.New("target identity mismatch")
	}
	if v.Size(s) > maxState {
		return rec, v.Err(422, "STATE_LIMIT", "target state exceeds capacity")
	}
	updated, err := e.DB.Update(ctx, store.Targets, rec, s)
	if err == nil {
		e.trackDelivery(rec.Name, &s.Feed)
	}
	// An operator command can enqueue a replay without adding a new event.
	if s.Feed.Sequence > prior || s.Pending != nil {
		e.queueDeliveries(t, &s.Feed)
	}
	if s.Feed.Sequence > prior {
		if err == nil {
			e.Telemetry.Published(ctx, s.Feed.Sequence-prior)
		}
		e.broadcast(t.ID())
		e.broadcast(inboxWatch)
	}
	return updated, err
}

func (e *Engine) deliverEvents(ctx context.Context, lane deliveryLane) {
	queue := e.eventQueues[lane]
	for {
		t, closed := queue.Get()
		if closed {
			return
		}
		delay, err := e.deliverEvent(ctx, t, lane)
		if ctx.Err() == nil {
			if err != nil {
				slog.Warn("event delivery will retry", "target", t, "error", safe(err))
				delay = time.Second
			}
			if delay >= 0 {
				queue.AddAfter(t, delay)
			}
		}
		queue.Done(t)
	}
}

func (e *Engine) trackDelivery(name string, log *v.EventLog) {
	q := &log.Webhook
	e.Telemetry.EventBacklog(name, q.Pending, q.DeadCount, q.Oldest)
	q = &log.Incidents
	e.Telemetry.EventBacklog(name+"/incident", q.Pending, q.DeadCount, q.Oldest)
}

func (e *Engine) sendEvent(ctx context.Context, t v.Target, item v.DeliveryEvent, to string) (string, error) {
	if e.CheckLeader != nil {
		if err := e.CheckLeader(ctx); err != nil {
			return "", err
		}
	}
	tracing, finished := e.Telemetry.Delivery(ctx, "event_webhook", item.RunID)
	failure := "RouteUnavailable"
	// Only the configured Secret can authorize the target and event type.
	if e.EventHook != nil && e.EventHook.Route() == to && e.EventHook.Matches(t, item.Type) {
		item.Hook = to
		failure = e.EventHook.DeliverEvent(tracing, e.Cluster, t, item)
	}
	finished(failure == "")
	if failure == "" {
		e.Telemetry.EventLag(ctx, e.now().Sub(item.At))
	}
	return failure, ctx.Err()
}

// A slow redrive never blocks newer events behind its retry backoff. Alternate
// individual attempts with live traffic. Compare the durable cursor and route
// authorization after each call, independent of unrelated run updates.
func (e *Engine) deliverEvent(ctx context.Context, t v.Target, lane deliveryLane) (time.Duration, error) {
	_, s, err := e.target(ctx, t, false)
	if errors.Is(err, store.NotFound) {
		return -1, nil
	}
	if err != nil {
		return 0, err
	}
	log := &s.Feed
	if !lane.due(log) {
		e.trackDelivery(t.ID(), log)
		return -1, nil
	}
	q := lane.state(log)
	current := q.Delivery
	wait := current.RetryAt.Sub(e.now())
	replay := q.Replay != nil && !q.Replay.Done && (!q.PreferLive || current.Ack >= log.Sequence || wait > 0)
	var item v.DeliveryEvent
	var dead v.DeadLetter
	var route string
	if replay {
		r := q.Replay
		err = e.visitDead(ctx, t, q, r.After, func(x v.DeadLetter) bool {
			if x.Event.Sequence > r.Through {
				return false
			}
			if x.Event.Hook != r.From || r.EventID != "" && r.EventID != x.Event.ID {
				return true
			}
			dead, item, route = x, x.Event, r.To
			return false
		})
	} else {
		if wait > 0 {
			return wait, nil
		}
		item, err = e.nextHook(ctx, t, log, current.Ack, lane)
		route = item.Hook
		if m := q.Transfer; m != nil && m.From == route && item.Sequence <= m.Through {
			route = m.To
		}
	}
	if err != nil {
		return 0, err
	}
	failure := ""
	if item.ID != "" {
		failure, err = e.sendEvent(ctx, t, item, route)
		if err != nil {
			return 0, err
		}
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if err = e.stillLeader(ctx); err != nil {
		return 0, err
	}
	row, state, err := e.target(ctx, t, false)
	if err != nil {
		return 0, err
	}
	f := &state.Feed
	w := lane.state(f)
	// Appending an event routed to the other lane may advance this
	// lane's idle live cursor. It must not invalidate a dead-letter receipt.
	if (!replay && w.Delivery != current) || f.Sequence < log.Sequence || !sameDelivery(q.Transfer, w.Transfer) || !sameDelivery(q.Replay, w.Replay) {
		return 0, nil
	}
	now := e.now()
	switch {
	case replay:
		err = e.settleReplay(ctx, t, w, dead, failure)
	case item.ID == "":
		if q.Pending != 0 {
			return 0, errors.New("webhook queue is incomplete")
		}
		w.Delivery = v.EventDelivery{Ack: log.Sequence}
		trimEvents(f)
	default:
		err = e.settleLive(ctx, t, f, item, failure, now)
	}
	if err != nil {
		return 0, err
	}
	if _, err = e.updateTarget(ctx, row, state, f.Sequence); err != nil {
		return 0, err
	}
	if !lane.due(f) {
		return -1, nil
	}
	if w.Replay != nil && !w.Replay.Done {
		return 0, nil
	}
	return max(0, w.Delivery.RetryAt.Sub(now)), nil
}

func (e *Engine) settleReplay(ctx context.Context, t v.Target, q *v.WebhookState, dead v.DeadLetter, failure string) error {
	r := q.Replay
	q.PreferLive = true
	if dead.Event.ID == "" {
		r.Done = true
		return nil
	}
	if err := e.settleDead(ctx, t, q, dead, failure); err != nil {
		return err
	}
	r.After = dead.Event.Sequence
	if failure == "" {
		r.Delivered++
	} else {
		r.Failed++
		r.LastError = failure
	}
	r.Done = r.EventID != "" || r.After >= r.Through || q.DeadCount == 0
	return nil
}

func (e *Engine) settleLive(ctx context.Context, t v.Target, log *v.EventLog, item v.DeliveryEvent, failure string, now time.Time) error {
	q := eventLane(item).state(log)
	q.PreferLive = false
	if failure == "" {
		return e.advanceDelivery(ctx, t, log, item)
	}

	// Bound cumulative head-of-line blocking after a long outage. Even
	// an old event gets an attempt. Only a failure is quarantined.
	attempts := q.Delivery.Attempts + 1
	remaining := item.At.Add(seconds(e.deliveryAgeLimit())).Sub(now)
	if failure != "RouteUnavailable" && attempts < e.deliveryLimit() && remaining > 0 {
		delay := min(remaining, 5*time.Minute, time.Second<<min(attempts, 9))
		q.Delivery = v.EventDelivery{Ack: item.Sequence - 1, Attempts: attempts, LastError: failure, RetryAt: now.Add(delay)}
		return nil
	}
	dead := v.DeadLetter{Event: item, Attempts: attempts, Error: failure, FailedAt: now}
	if err := e.quarantine(ctx, t, q, dead); err != nil {
		return err
	}
	return e.advanceDelivery(ctx, t, log, item)
}

func sameDelivery[T comparable](a, b *T) bool {
	return a == b || a != nil && b != nil && *a == *b
}
