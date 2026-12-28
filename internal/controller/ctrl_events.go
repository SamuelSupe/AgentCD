package controller

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strconv"
	"strings"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/policy"
	"agentcd/internal/store"
	"agentcd/internal/workflow"
)

const (
	pageEntries     = 64
	retainedEvents  = 2048
	inboxName       = "_inbox"
	inboxBatch      = 8
	inboxWatch      = "_all_events"
	vMaxSubjectSubs = 8  // BUG-21 (SEC-06): per-subject named cap
	vMaxNamedSubs   = 48 // BUG-21 (SEC-06): reserves >=16 slots for _inbox
	vMaxTargetSubs  = 64
	vMaxDeadPages   = 32 // BUG-22 (STAB-06): bounded dead-letter pages/lane
)

func pageName(p v.Archive) string { return p.Kind + "-" + v.Digest(p)[:48] }
func (e *Engine) vSeal(ctx context.Context, name string, p v.Archive) store.Record {
	bad, name := errors.New("archive write verification failed"), vIf(name != "", name, pageName(p))
	rec := vOK(store.Ensure(ctx, e.DB, store.Archives, name, p))
	vNeed(v.Digest(vDecSpecOK[v.Archive](rec, bad)) == v.Digest(p), bad)
	return rec
}
func (e *Engine) page(ctx context.Context, t v.Target, kind, name string) (p v.Archive, err error) {
	defer vCatch(&err)
	bad := errors.New("archive page integrity mismatch")
	p = vDecSpecOK[v.Archive](vOK(e.DB.Get(ctx, store.Archives, name)), bad)
	vNeed(pageName(p) == name && p.Kind == kind && p.Target == t, bad)
	return p, nil
}

// Event log emission, trimming, transition recording, traversal, and subscriptions.
func (e *Engine) emit(ctx context.Context, t v.Target, log *v.EventLog, ev v.DeliveryEvent) (err error) {
	defer vCatch(&err)
	ev.Sequence, ev.At = log.Sequence+1, vIf(ev.At.IsZero(), e.now(), ev.At)
	ev.ID = fmt.Sprintf("%d.%s", ev.Sequence, v.Digest([]any{e.Cluster, t, ev})[:32])
	if e.EventHook != nil && e.EventHook.Matches(t, ev.Type) {
		ev.Hook = e.EventHook.Route()
	}
	for lane := range laneCount {
		if q := lane.state(log); ev.Hook != "" && eventLane(ev) == lane {
			q.Oldest, q.Pending = vIf(q.Pending == 0, ev.At, q.Oldest), q.Pending+1
		} else if q.Delivery.Ack == log.Sequence {
			q.Delivery.Ack = ev.Sequence
		}
	}
	log.Sequence, log.Tail = ev.Sequence, append(log.Tail, ev)
	if len(log.Tail) == pageEntries {
		log.Pages, log.Tail = append(log.Pages, v.EventPage{Name: e.vSeal(ctx, "", v.Archive{Kind: "events", Target: t, Events: log.Tail}).Name, End: ev.ID}), nil
	}
	trimEvents(log)
	return nil
}
func trimEvents(log *v.EventLog) {
	for log.Sequence-log.Floor >= retainedEvents+pageEntries && min(log.Webhook.Delivery.Ack, log.Incidents.Delivery.Ack) >= log.Floor+pageEntries && len(log.Pages) > 0 {
		log.FloorID, log.Pages, log.Floor = log.Pages[0].End, log.Pages[1:], log.Floor+pageEntries
	}
}
func operationTerminal(s string) bool { return s == v.Succeeded || s == v.Failed || s == v.Cancelled }
func (e *Engine) recordTransitions(ctx context.Context, before *v.Run, state *v.TargetState) (err error) {
	defer vCatch(&err)
	r := state.Run
	if r == nil {
		return nil
	}
	if before != nil && before.ID != r.ID {
		before = nil
	}
	push := func(ok bool, x v.DeliveryEvent) {
		if ok {
			x.RunID, x.ExternalTaskID = r.ID, r.ExternalTaskID
			if r.Release != nil && x.Version == "" {
				x.Version = r.Release.Candidate.Version
			}
			vDo(e.emit(ctx, r.Target, &state.Feed, x))
		}
	}
	if a := r.Control.Assignment; a != nil {
		push(before == nil || !vPtrEq(before.Control.Assignment, a), v.DeliveryEvent{Type: "run.assignment_changed", Status: a.Status, Deadline: &a.Until})
	}
	push(slices.ContainsFunc(r.History, func(rec v.Record) bool { return rec.Sequence == r.Sequence && rec.Event == "leaseExpired" }), v.DeliveryEvent{Type: "run.lease_expired", Status: r.Control.Mode, Code: "LEASE_EXPIRED"})
	push(!r.Finished() && r.Control.Mode == v.Suspended && (before == nil || before.Control.Mode != v.Suspended || before.Control.Epoch != r.Control.Epoch), v.DeliveryEvent{Type: "run.intervention_required", Status: r.State, Code: "SUSPENDED"})
	for i := range r.Steps {
		a := &r.Steps[i]
		outcome, waiting := a.State == v.Unknown || a.Manual && operationTerminal(a.State), a.Type == "decision" && a.State == v.Waiting
		if !outcome && !waiting && a.Review == nil {
			continue
		}
		var prev *v.Attempt
		if before != nil {
			prev = before.Find(a.ID)
		}
		if a.Review != nil {
			push(prev == nil || prev.Review == nil || v.Digest(prev.Review) != v.Digest(a.Review), v.DeliveryEvent{Type: "run.reviewed", StepID: a.StepID, Iteration: a.Iteration, Deadline: a.Deadline, Status: a.Review.Status, Digest: a.Review.Digest})
		}
		if outcome && (prev == nil || prev.State != a.State) {
			ev := v.DeliveryEvent{Type: "operation.completed", Status: a.State, OperationID: a.ID, Code: a.Code, StepID: a.StepID, Iteration: a.Iteration}
			if a.State == v.Unknown {
				ev.Type = "recovery.failed"
				push(a.UndoOf != "", ev)
				ev.Type = "operation.resolution_required"
			}
			push(true, ev)
		}
		push(waiting && (prev == nil || prev.State != v.Waiting), v.DeliveryEvent{Type: vIf(r.Release == nil, "operation.waiting_decision", "release.waiting_decision"), StepID: a.StepID, Iteration: a.Iteration, Deadline: a.Deadline, Status: r.State})
	}
	if rel := r.Release; rel != nil && rel.Incident != nil && rel.Candidate.RunID == r.ID {
		push(before == nil || before.Release == nil || before.Release.Incident == nil, v.DeliveryEvent{Type: "release.circuit_opened", At: rel.Incident.At, StepID: rel.Incident.StepID, Status: rel.Incident.Action, Code: rel.Incident.Code})
	}
	if r.Finished() && (before == nil || !before.Finished()) {
		rbFail := r.Restore != nil && r.Restore.State == v.Failed
		if r.Repair != nil {
			push(true, v.DeliveryEvent{Type: vIf(r.State == v.Completed, "application.repaired", "recovery.failed"), Status: r.State, Code: r.Repair.Error, Version: r.Repair.Preview.StableVersion})
		} else if r.Release != nil {
			res := r.Release.Result
			push(true, v.DeliveryEvent{Type: "release.completed", Status: res, Code: r.State})
			push(res == "RecoveryRequired", v.DeliveryEvent{Type: "release.recovery_required", Status: res, Code: r.State})
			push(res == "RecoveryRequired" || rbFail, v.DeliveryEvent{Type: "recovery.failed", Status: res, Code: r.State})
		} else if r.Revision > 0 || r.Restore != nil {
			ev := v.DeliveryEvent{Type: "operation.completed", Status: r.State}
			if a := workflow.Latest(r, "operation"); a != nil {
				ev.OperationID, ev.StepID, ev.Code = a.ID, a.StepID, a.Code
			}
			push(true, ev)
			push(rbFail, v.DeliveryEvent{Type: "recovery.failed", Status: r.State})
		}
	}
	return nil
}
func (e *Engine) visitEvents(ctx context.Context, t v.Target, log *v.EventLog, after int64, fn func(v.DeliveryEvent) bool) (err error) {
	defer vCatch(&err)
	vNeed(after >= log.Floor, v.Err(410, "EVENT_CURSOR_EXPIRED", "events before this retention boundary are gone. Use agent_inbox with the same subscription to reconcile the gap"))
	vNeed(after <= log.Sequence && log.Floor+int64(len(log.Pages)*pageEntries+len(log.Tail)) == log.Sequence, v.Err(409, "EVENT_LOG_INCOMPLETE", "event log sequence mismatch"))
	for after < log.Sequence {
		n, items := int(after-log.Floor), log.Tail
		if p := n / pageEntries; p < len(log.Pages) {
			pg, perr := e.page(ctx, t, "events", log.Pages[p].Name)
			vNeed(perr == nil && len(pg.Events) == pageEntries && pg.Events[pageEntries-1].ID == log.Pages[p].End, v.Err(503, "EVENT_LOG_INCOMPLETE", "cannot read a committed event page"))
			items = pg.Events
		}
		for _, x := range items[n%pageEntries:] {
			vNeed(x.Sequence == after+1, v.Err(409, "EVENT_LOG_INCOMPLETE", "event sequence gap"))
			if after = x.Sequence; !fn(x) {
				return nil
			}
		}
	}
	return nil
}
func (e *Engine) eventCursor(ctx context.Context, t v.Target, log *v.EventLog, cur string) (pos int64, err error) {
	defer vCatch(&err)
	bad := v.Err(400, "INVALID_CURSOR", "expected an event ID from the same target")
	part, _, ok := strings.Cut(cur, ".")
	n, perr := strconv.ParseInt(part, 10, 64)
	vNeed(ok && perr == nil && n >= 1 && n <= log.Sequence, bad)
	if n == log.Floor && log.FloorID == cur {
		return n, nil
	}
	vNeed(n > log.Floor, v.Err(410, "EVENT_CURSOR_EXPIRED", "refresh the application state and replay from start"))
	var valid bool
	vDo(e.visitEvents(ctx, t, log, n-1, func(x v.DeliveryEvent) bool { valid = x.ID == cur; return false }))
	vNeed(valid, bad)
	return n, nil
}
func vSubIdx(log *v.EventLog, who, name string) int {
	return slices.IndexFunc(log.Subscriptions, func(s v.Subscription) bool { return s.Subject == who && s.Name == name })
}
func vSub(log *v.EventLog, who, name string) (v.Subscription, bool) {
	name = vIf(name == "", inboxName, name)
	if i := vSubIdx(log, who, name); i >= 0 {
		return log.Subscriptions[i], true
	}
	return v.Subscription{Subject: who, Name: name}, name == inboxName
}
func (e *Engine) changeSubscription(ctx context.Context, req v.Request, state *v.TargetState) (r *v.Run, err error) {
	defer vCatch(&err)
	in, log := req.Command.Input, &state.Feed
	i := vSubIdx(log, req.Subject, in.Subscription)
	if req.Command.Kind != "subscribe" {
		vNeed(i >= 0, v.Err(404, "SUBSCRIPTION_NOT_FOUND", "subscription not found for this caller"))
		log.Subscriptions = slices.Delete(log.Subscriptions, i, i+1)
		return e.auditRun(req), nil
	}
	vNeed(i < 0, v.Err(409, "SUBSCRIPTION_EXISTS", "choose another subscription or unsubscribe first"))
	subNamed, totalNamed := 0, 0
	for _, s := range log.Subscriptions {
		if s.Name != inboxName {
			totalNamed, subNamed = totalNamed+1, subNamed+vIf(s.Subject == req.Subject, 1, 0)
		}
	}
	vNeed(subNamed < vMaxSubjectSubs, v.Err(409, "SUBSCRIPTION_LIMIT", "at most %d named subscriptions per subject", vMaxSubjectSubs))
	vNeed(totalNamed < vMaxNamedSubs && len(log.Subscriptions) < vMaxTargetSubs, v.Err(409, "SUBSCRIPTION_LIMIT", "at most %d subscriptions per target", vMaxTargetSubs))
	pos := vIf(in.Cursor == "latest", log.Sequence, log.Floor)
	if in.Cursor != "" && in.Cursor != "start" && in.Cursor != "latest" {
		pos = vOK(e.eventCursor(ctx, req.Target, log, in.Cursor))
	}
	log.Subscriptions = append(log.Subscriptions, v.Subscription{Subject: req.Subject, Name: in.Subscription, Types: in.EventTypes, Ack: pos})
	return e.auditRun(req), nil
}

// Webhook delivery lanes, target update, and dead-letter queue.
type deliveryLane uint8

const (
	standardLane deliveryLane = iota
	incidentLane
	laneCount
)

func eventLane(x v.DeliveryEvent) deliveryLane {
	return vIf(x.Type == "release.circuit_opened" || x.Type == "recovery.failed" || x.Type == "release.recovery_required", incidentLane, standardLane)
}
func (l deliveryLane) state(log *v.EventLog) *v.WebhookState {
	return vIf(l == incidentLane, &log.Incidents, &log.Webhook)
}
func (l deliveryLane) due(log *v.EventLog) bool {
	q := l.state(log)
	return q.Delivery.Ack < log.Sequence || q.Replay != nil && !q.Replay.Done
}
func (e *Engine) queueDeliveries(t v.Target, log *v.EventLog) {
	for lane, q := range e.eventQueues {
		if q != nil && deliveryLane(lane).due(log) {
			q.Add(t)
		}
	}
}

type EventHook interface {
	Matches(v.Target, string) bool
	Route() string
	DeliverEvent(context.Context, string, v.Target, v.DeliveryEvent) string
}

func (e *Engine) updateTarget(ctx context.Context, rec store.Record, s v.TargetState, prior int64) (updated store.Record, err error) {
	defer vCatch(&err)
	t := vDecSpecOK[v.Target](rec, errors.New("target identity mismatch"))
	vNeed(t.ID() == rec.Name, errors.New("target identity mismatch"))
	vNeed(v.Size(s) <= maxState, v.Err(422, "STATE_LIMIT", "target state exceeds capacity"))
	updated, err = e.DB.Update(ctx, store.Targets, rec, s)
	if err == nil {
		e.trackDelivery(rec.Name, &s.Feed)
	}
	if s.Feed.Sequence > prior || s.Pending != nil {
		e.queueDeliveries(t, &s.Feed)
	}
	if s.Feed.Sequence > prior {
		if err == nil {
			e.Telemetry.Published(ctx, s.Feed.Sequence-prior)
		}
		e.broadcast(rec.Name)
		e.broadcast(inboxWatch)
	}
	return updated, err
}
func (e *Engine) deliverEvents(ctx context.Context, lane deliveryLane) {
	for q := e.eventQueues[lane]; ; {
		t, closed := q.Get()
		if closed {
			return
		}
		delay, err := e.deliverEvent(ctx, t, lane)
		if ctx.Err() == nil && err != nil {
			slog.Warn("event delivery will retry", "target", t, "error", safe(err))
			delay = time.Second
		}
		if ctx.Err() == nil && delay >= 0 {
			q.AddAfter(t, delay)
		}
		q.Done(t)
	}
}
func (e *Engine) trackDelivery(name string, log *v.EventLog) {
	e.Telemetry.EventBacklog(name, log.Webhook.Pending, log.Webhook.DeadCount, log.Webhook.Oldest)
	e.Telemetry.EventBacklog(name+"/incident", log.Incidents.Pending, log.Incidents.DeadCount, log.Incidents.Oldest)
}
func (e *Engine) deliverEvent(ctx context.Context, t v.Target, lane deliveryLane) (delay time.Duration, err error) {
	defer vCatch(&err)
	_, s, terr := e.target(ctx, t, false)
	if !vNoNF(terr) {
		return -1, nil
	}
	log := &s.Feed
	if !lane.due(log) {
		e.trackDelivery(t.ID(), log)
		return -1, nil
	}
	q := lane.state(log)
	current, wait := q.Delivery, q.Delivery.RetryAt.Sub(e.now())
	replay := q.Replay != nil && !q.Replay.Done && (!q.PreferLive || current.Ack >= log.Sequence || wait > 0)
	var item v.DeliveryEvent
	var dead v.DeadLetter
	to, failure := "", ""
	if replay {
		r := q.Replay
		vDo(e.visitDead(ctx, t, q, r.After, func(x v.DeadLetter) bool {
			if x.Event.Sequence <= r.Through && x.Event.Hook == r.From && (r.EventID == "" || r.EventID == x.Event.ID) {
				dead, item, to = x, x.Event, r.To
			}
			return dead.Event.ID == "" && x.Event.Sequence <= r.Through
		}))
	} else if wait > 0 {
		return wait, nil
	} else {
		item = e.vNextHook(ctx, t, log, current.Ack, lane)
		to = item.Hook
		if m := q.Transfer; m != nil && m.From == to && item.Sequence <= m.Through {
			to = m.To
		}
	}
	if item.ID != "" {
		vDo(e.stillLeader(ctx))
		tracing, finished := e.Telemetry.Delivery(ctx, "event_webhook", item.RunID)
		failure = "RouteUnavailable"
		if e.EventHook != nil && e.EventHook.Route() == to && e.EventHook.Matches(t, item.Type) {
			send := item
			send.Hook = to
			failure = e.EventHook.DeliverEvent(tracing, e.Cluster, t, send)
		}
		finished(failure == "")
		if failure == "" {
			e.Telemetry.EventLag(ctx, e.now().Sub(item.At))
		}
		vDo(ctx.Err())
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	vDo(e.stillLeader(ctx))
	row, state := vOK2(e.target(ctx, t, false))
	f, w := &state.Feed, lane.state(&state.Feed)
	if !replay && w.Delivery != current || f.Sequence < log.Sequence || !vPtrEq(q.Transfer, w.Transfer) || !vPtrEq(q.Replay, w.Replay) {
		return 0, nil
	}
	now := e.now()
	if replay {
		r := w.Replay
		w.PreferLive = true
		if dead.Event.ID == "" {
			r.Done = true
		} else {
			e.vSettleDead(ctx, t, w, dead, failure)
			r.After, r.Delivered, r.Failed, r.LastError = dead.Event.Sequence, r.Delivered+vIf(failure == "", 1, 0), r.Failed+vIf(failure != "", 1, 0), vIf(failure != "", failure, r.LastError)
			r.Done = r.EventID != "" || r.After >= r.Through || w.DeadCount == 0
		}
	} else if item.ID == "" {
		vNeed(q.Pending == 0, errors.New("webhook queue is incomplete"))
		w.Delivery = v.EventDelivery{Ack: log.Sequence}
		trimEvents(f)
	} else {
		lw := eventLane(item).state(f)
		lw.PreferLive = false
		if failure == "" {
			e.vAdvanceDelivery(ctx, t, f, item)
		} else if attempts, rem := lw.Delivery.Attempts+1, item.At.Add(seconds(e.deliveryAgeLimit())).Sub(now); failure != "RouteUnavailable" && attempts < e.vDeliveryLimit() && rem > 0 {
			lw.Delivery = v.EventDelivery{Ack: item.Sequence - 1, Attempts: attempts, LastError: failure, RetryAt: now.Add(min(rem, 5*time.Minute, time.Second<<min(attempts, 9)))}
		} else {
			vDo(e.quarantine(ctx, t, lw, v.DeadLetter{Event: item, Attempts: attempts, Error: failure, FailedAt: now}))
			e.vAdvanceDelivery(ctx, t, f, item)
		}
	}
	vOK(e.updateTarget(ctx, row, state, f.Sequence))
	if !lane.due(f) {
		return -1, nil
	}
	return vIf(w.Replay != nil && !w.Replay.Done, 0, max(0, w.Delivery.RetryAt.Sub(now))), nil
}
func vDeadIdx(q *v.WebhookState, seq int64) int {
	i, _ := slices.BinarySearchFunc(q.Pages, seq, func(p v.DeadPage, n int64) int { return cmp.Compare(p.End, n) })
	return i
}
func (e *Engine) quarantine(ctx context.Context, t v.Target, q *v.WebhookState, dead v.DeadLetter) (err error) {
	defer vCatch(&err)
	q.Tail, q.DeadCount = append(q.Tail, dead), q.DeadCount+1
	if len(q.Tail) == pageEntries {
		q.Pages, q.Tail = append(q.Pages, v.DeadPage{Name: e.vSeal(ctx, "", v.Archive{Kind: "dead", Target: t, Dead: q.Tail}).Name, End: dead.Event.Sequence}), nil
		for len(q.Pages) > vMaxDeadPages {
			q.Pages, q.DeadCount = q.Pages[1:], q.DeadCount-int64(len(e.vDeadPage(ctx, t, q, 0)))
		}
	}
	return nil
}
func (e *Engine) vDeadPage(ctx context.Context, t v.Target, q *v.WebhookState, i int) []v.DeadLetter {
	if i == len(q.Pages) {
		return q.Tail
	}
	ref := q.Pages[i]
	a, perr := e.page(ctx, t, "dead", ref.Name)
	vNeed(perr == nil && len(a.Dead) > 0 && a.Dead[len(a.Dead)-1].Event.Sequence == ref.End, v.Err(503, "DEAD_LOG_INCOMPLETE", "restore the missing or invalid dead letter page"))
	return a.Dead
}
func (e *Engine) visitDead(ctx context.Context, t v.Target, q *v.WebhookState, after int64, fn func(v.DeadLetter) bool) (err error) {
	defer vCatch(&err)
	for i := vDeadIdx(q, after+1); i <= len(q.Pages); i++ {
		for _, x := range e.vDeadPage(ctx, t, q, i) {
			if x.Event.Sequence > after && !fn(x) {
				return nil
			}
		}
	}
	return nil
}
func (e *Engine) vSettleDead(ctx context.Context, t v.Target, q *v.WebhookState, x v.DeadLetter, failure string) {
	i := vDeadIdx(q, x.Event.Sequence)
	items := e.vDeadPage(ctx, t, q, i)
	j := slices.IndexFunc(items, func(d v.DeadLetter) bool { return d.Event.ID == x.Event.ID })
	vNeed(j >= 0, errors.New("redrive lost its original event"))
	if failure == "" {
		q.DeadCount, items = q.DeadCount-1, slices.Delete(items, j, j+1)
	} else {
		items[j].Attempts, items[j].Error, items[j].FailedAt = items[j].Attempts+1, failure, e.now()
	}
	if i == len(q.Pages) {
		q.Tail = items
	} else if len(items) == 0 {
		q.Pages = slices.Delete(q.Pages, i, i+1)
	} else {
		q.Pages[i] = v.DeadPage{Name: e.vSeal(ctx, "", v.Archive{Kind: "dead", Target: t, Dead: items}).Name, End: items[len(items)-1].Event.Sequence}
	}
}
func (e *Engine) route() string {
	if e.EventHook == nil {
		return ""
	}
	return e.EventHook.Route()
}
func (e *Engine) vDeliveryLimit() int {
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
func (e *Engine) vNextHook(ctx context.Context, t v.Target, log *v.EventLog, after int64, lane deliveryLane) (item v.DeliveryEvent) {
	vDo(e.visitEvents(ctx, t, log, after, func(x v.DeliveryEvent) bool {
		if x.Hook != "" && eventLane(x) == lane {
			item = x
		}
		return item.ID == ""
	}))
	return item
}
func (e *Engine) vAdvanceDelivery(ctx context.Context, t v.Target, log *v.EventLog, x v.DeliveryEvent) {
	lane := eventLane(x)
	q := lane.state(log)
	q.Pending--
	vNeed(q.Pending >= 0, errors.New("invalid event backlog"))
	ack, oldest := log.Sequence, time.Time{}
	if q.Pending != 0 {
		next := e.vNextHook(ctx, t, log, x.Sequence, lane)
		vNeed(next.ID != "", errors.New("missing pending webhook event"))
		ack, oldest = next.Sequence-1, next.At
	}
	q.Oldest, q.Delivery = oldest, v.EventDelivery{Ack: ack}
	if q.Transfer != nil && q.Transfer.Through <= ack {
		q.Transfer = nil
	}
	trimEvents(log)
}
func (e *Engine) WebhookStatus(ctx context.Context, who string, t v.Target, after string, limit int, laneName string) (out vM, err error) {
	defer vCatch(&err)
	_, s := e.vTargetRead(ctx, who, t, "delivery")
	pos, perr := int64(0), error(nil)
	if after != "" {
		pos, perr = strconv.ParseInt(after, 10, 64)
	}
	limit = vPageArgs(limit, 30, 0, perr == nil && pos >= 0 && pos <= s.Feed.Sequence, "supply a webhook_status cursor and valid page size")
	vNeed(laneName == "" || laneName == "standard" || laneName == "incident", v.Err(400, "INVALID_ARGUMENT", "lane must be standard or incident"))
	lane := vIf(laneName == "incident", incidentLane, standardLane)
	q := lane.state(&s.Feed)
	out = vM{"target": t, "route": e.route(), "maxAttempts": e.vDeliveryLimit(), "maxPendingSeconds": e.deliveryAgeLimit(), "pending": q.Pending, "deadCount": q.DeadCount, "delivery": q.Delivery, "lane": vIf(lane == incidentLane, "incident", "standard"), "incidentPending": s.Feed.Incidents.Pending, "incidentDeadCount": s.Feed.Incidents.DeadCount}
	vOpt(out, "migration", q.Transfer, "replay", q.Replay)
	if q.Pending > 0 {
		out["head"], out["oldestSeconds"] = e.vNextHook(ctx, t, &s.Feed, q.Delivery.Ack, lane), max(0, int64(e.now().Sub(q.Oldest).Seconds()))
	}
	items, next := make([]v.DeadLetter, 0, limit), ""
	vDo(e.visitDead(ctx, t, q, pos, func(x v.DeadLetter) bool {
		if len(items) == limit {
			next = strconv.FormatInt(items[len(items)-1].Event.Sequence, 10)
			return false
		}
		items = append(items, x)
		return true
	}))
	return vPageOut(out, items, next), nil
}
func validateDelivery(in v.Input) error {
	if in.Lane != "" && in.Lane != "standard" && in.Lane != "incident" {
		return workflow.Invalid("lane must be standard or incident")
	}
	if strings.TrimSpace(in.Reason) == "" || len(in.EventID) > 80 {
		return workflow.Invalid("a delivery change requires a reason and a valid event ID if supplied")
	}
	if in.Mode == "isolate" && in.EventID != "" && in.FromRoute == "" && in.ToRoute == "" || (in.Mode == "replay" || in.Mode == "migrate") && previewPattern.MatchString(in.FromRoute) && previewPattern.MatchString(in.ToRoute) && (in.Mode == "replay" && in.FromRoute == in.ToRoute || in.Mode == "migrate" && in.FromRoute != in.ToRoute && in.EventID == "") {
		return nil
	}
	return workflow.Invalid("use isolate with the current eventId, replay with matching route fingerprints, or migrate with distinct old and new fingerprints")
}
func (e *Engine) controlDelivery(ctx context.Context, req v.Request, s *v.TargetState) (audit *v.Run, err error) {
	defer vCatch(&err)
	log, in, t := &s.Feed, req.Command.Input, req.Target
	lane := vIf(in.Lane == "incident", incidentLane, standardLane)
	q, audit := lane.state(log), e.auditRun(req)
	if in.Mode == "isolate" {
		x := e.vNextHook(ctx, t, log, q.Delivery.Ack, lane)
		vNeed(x.ID == in.EventID, v.Err(409, "DELIVERY_CHANGED", "refresh webhook_status before isolating the head"))
		vDo(e.quarantine(ctx, t, q, v.DeadLetter{Event: x, Error: "OperatorIsolated", Attempts: q.Delivery.Attempts, FailedAt: e.now()}))
		e.vAdvanceDelivery(ctx, t, log, x)
		return audit, nil
	}
	vNeed(e.route() == in.ToRoute, v.Err(409, "ROUTE_CHANGED", "toRoute must match the currently configured receiver"))
	vNeed(q.Replay == nil || q.Replay.Done, v.Err(409, "REDRIVE_BUSY", "wait for the current replay to finish"))
	move, live := v.RouteTransfer{From: in.FromRoute, To: in.ToRoute, Through: log.Sequence, AuditRunID: req.RunID}, false
	var first v.DeadLetter
	vDo(e.visitDead(ctx, t, q, 0, func(x v.DeadLetter) bool {
		if x.Event.Hook == in.FromRoute && (in.EventID == "" || in.EventID == x.Event.ID) {
			first = x
		}
		return first.Event.ID == ""
	}))
	if in.Mode == "migrate" && q.Pending != 0 {
		vNeed(q.Transfer == nil, v.Err(409, "MIGRATION_BUSY", "a migration still covers pending deliveries"))
		headRoute := ""
		vDo(e.visitEvents(ctx, t, log, q.Delivery.Ack, func(x v.DeliveryEvent) bool {
			if x.Hook != "" && eventLane(x) == lane {
				headRoute, live = vIf(headRoute == "", x.Hook, headRoute), x.Hook == move.From
			}
			return !live
		}))
		if live {
			q.Transfer = &move
			if headRoute == move.From {
				q.Delivery = v.EventDelivery{Ack: q.Delivery.Ack}
			}
		}
	}
	vNeed(first.Event.ID != "" || live, v.Err(409, "DELIVERY_CHANGED", "no matching dead or pending deliveries"))
	if first.Event.ID != "" {
		replay := move
		replay.Through = q.Delivery.Ack
		q.Replay, q.PreferLive = &v.Redrive{RouteTransfer: replay, EventID: in.EventID, After: first.Event.Sequence - 1}, false
	}
	return audit, nil
}

// Consumer inbox, gap reconciliation, and fleet polling.
func (e *Engine) vEventBatch(ctx context.Context, t v.Target, log *v.EventLog, sub v.Subscription, pos int64, limit int, scan int64) ([]v.DeliveryEvent, string) {
	page, next := make([]v.DeliveryEvent, 0, limit), ""
	vDo(e.visitEvents(ctx, t, log, pos, func(x v.DeliveryEvent) bool {
		next = x.ID
		if len(sub.Types) == 0 || slices.Contains(sub.Types, x.Type) {
			x.Hook = ""
			page = append(page, x)
		}
		return len(page) < limit && x.Sequence-pos < scan
	}))
	return page, next
}
func (e *Engine) vInboxItem(ctx context.Context, t v.Target, s *v.TargetState, sub v.Subscription, after string, limit int) vM {
	log := &s.Feed
	item := vM{"target": t, "acknowledged": sub.Ack, "latestSequence": log.Sequence, "floor": log.Floor}
	vPut(item, sub.Name != inboxName, "subscription", sub.Name)
	vOpt(item, "eventTypes", sub.Types)
	pos, scan := max(sub.Ack, log.Floor), log.Sequence
	if after == "start" {
		pos = log.Floor
	} else if after != "" {
		pos = vOK(e.eventCursor(ctx, t, log, after))
	} else {
		limit, scan = min(limit, inboxBatch), pageEntries
		if sub.Ack < log.Floor {
			item["reconciliation"], item["reconcileDigest"] = e.vReconcileGap(ctx, t, s, sub)
		}
	}
	item["events"], item["cursor"] = e.vEventBatch(ctx, t, log, sub, pos, limit, scan)
	return item
}
func (e *Engine) vReconcileGap(ctx context.Context, t v.Target, s *v.TargetState, sub v.Subscription) (vM, string) {
	app, dig := vOK2(e.maintenanceApp(ctx, t))
	head := vM{"target": t, "missed": s.Feed.Floor - sub.Ack, "through": s.Feed.FloorID, "availableVersions": len(app.Versions) + len(s.Catalog), "catalogDigest": v.Digest([]any{dig, s.Catalog}), "recentRegistrations": s.Catalog[max(0, len(s.Catalog)-5):], "archivedIdentities": s.PinHistory.Count, "nextActions": []string{"artifact_list", "release_history", "app_inspect"}}
	if a := s.Approval; a != nil {
		head["approval"] = vM{"status": approvalStatus(a, e.now()), "digest": a.Digest, "deadline": a.Deadline, "votes": a.Votes}
	}
	if appState := s.Application; appState != nil {
		head["application"] = appState
		if id := appState.LastRelease; id != "" {
			a := application{spec: app}
			if r := s.Run; r != nil {
				a.current = &releaseView{RunRef: v.RunRef{ID: r.ID, Target: r.Target}, State: r.State, Release: r.Release}
			}
			h, herr := e.historyEntry(ctx, &a, id)
			vNeed(herr == nil, v.Err(409, "HISTORY_INCOMPLETE", "cannot reconcile the last release"))
			head["lastRelease"] = vM{"runId": id, "runState": h.State, "result": h.Release.Result, "version": h.Release.Candidate.Version}
		}
		if x := s.Inspection; x != nil && appState.Generation == x.Generation {
			head["inspection"] = vM{"health": x.Health, "status": x.Status, "generation": x.Generation, "differences": x.Differences}
		}
		if r := s.Readiness; r != nil && appState.Generation == r.Generation {
			head["rollback"] = vM{"ready": r.RollbackReady, "reason": r.RollbackReason}
		}
	}
	if r := s.Run; r != nil && !r.Finished() {
		head["activeRun"] = vM{"runId": r.ID, "runState": r.State, "epoch": r.Control.Epoch, "holder": r.Control.Holder, "revision": r.Revision, "blockingOperations": r.Blockers(), "waiting": waitingSteps(r)}
	}
	return head, v.Digest([]any{sub, head})
}
func (e *Engine) ackInbox(ctx context.Context, req v.Request, s *v.TargetState) (r *v.Run, err error) {
	defer vCatch(&err)
	in, log := req.Command.Input, &s.Feed
	sub, ok := vSub(log, req.Subject, in.Subscription)
	vNeed(ok, v.Err(404, "SUBSCRIPTION_NOT_FOUND", "no matching subscription"))
	pos := vOK(e.eventCursor(ctx, req.Target, log, in.Cursor))
	if pos <= sub.Ack {
		return e.auditRun(req), nil
	}
	if sub.Ack < log.Floor {
		_, dig := e.vReconcileGap(ctx, req.Target, s, sub)
		vNeed(in.ReconcileDigest == dig, v.Err(409, "RECONCILIATION_REQUIRED", "read the current agent_inbox snapshot before confirming this gap"))
	}
	vNeed(pos > max(log.Floor, sub.Ack), v.Err(409, "INBOX_CHANGED", "read the next retained inbox page"))
	_, next := e.vEventBatch(ctx, req.Target, log, sub, max(sub.Ack, log.Floor), inboxBatch, pageEntries)
	vNeed(pos <= vOK(e.eventCursor(ctx, req.Target, log, next)) || in.Subscription != "" && sub.Ack >= log.Floor, v.Err(409, "INBOX_CHANGED", "acknowledge at most the returned target page"))
	sub.Ack = pos
	if i := vSubIdx(log, req.Subject, sub.Name); i < 0 {
		vNeed(len(log.Subscriptions) < vMaxTargetSubs, v.Err(409, "SUBSCRIPTION_LIMIT", "remove an unused subscription first"))
		log.Subscriptions = append(log.Subscriptions, sub)
	} else {
		log.Subscriptions[i] = sub
	}
	return e.auditRun(req), nil
}
func (e *Engine) targetBatch(ctx context.Context, who string, t v.Target, name, after string, limit int, wait time.Duration) (out vM, err error) {
	defer vCatch(&err)
	vDo(workflow.Target(t))
	limit = vPageArgs(limit, 30, wait, name == "" || workflow.Name(name), "invalid subscription, page size or wait")
	vDo(e.vPollWait(ctx, t.ID(), wait, 2*time.Second, func(ctx context.Context, final bool) (bool, error) {
		var perr error
		out, perr = e.eventPage(ctx, who, t, name, after, limit)
		return perr == nil && (final || out["cursor"] != ""), perr
	}))
	return out, nil
}
func (e *Engine) eventPage(ctx context.Context, who string, t v.Target, name, after string, limit int) (out vM, err error) {
	defer vCatch(&err)
	_, s := e.vTargetRead(ctx, who, t, vIf(name != "" || after == "", []string{"subscribe"}, nil)...)
	sub, ok := vSub(&s.Feed, who, name)
	vNeed(ok, v.Err(404, "SUBSCRIPTION_NOT_FOUND", "subscription not found for this caller"))
	return e.vInboxItem(ctx, t, &s, sub, after, limit), nil
}
func (e *Engine) TargetInbox(ctx context.Context, who string, t v.Target, name, after string, limit int, wait time.Duration) (vM, error) {
	item, err := e.targetBatch(ctx, who, t, name, after, limit, wait)
	return vIf[vM](err == nil, vM{"items": []vM{item}}, nil), err
}
func (e *Engine) Inbox(ctx context.Context, who, name, after string, limit int, wait time.Duration) (out vM, err error) {
	defer vCatch(&err)
	limit = vPageArgs(limit, 20, wait, (name == "" || workflow.Name(name)) && (after == "" || vValidTargetCursor(after)), "invalid inbox page size, wait, subscription or target cursor")
	return e.waitInbox(ctx, after, wait, func(ctx context.Context) (vM, error) { return e.inboxPage(ctx, who, name, after, limit, "events") })
}
func (e *Engine) waitInbox(ctx context.Context, after string, wait time.Duration, read func(context.Context) (vM, error)) (page vM, err error) {
	return page, e.vPollWait(ctx, inboxWatch, wait, 5*time.Second, func(ctx context.Context, final bool) (bool, error) {
		var rerr error
		page, rerr = read(ctx)
		return rerr == nil && (final || after != "" || len(page["items"].([]vM)) > 0), rerr
	})
}
func (e *Engine) inboxPage(ctx context.Context, who, name, after string, limit int, view string) (out vM, err error) {
	defer vCatch(&err)
	pendingOnly, auth := view != "events", vOK(policy.Snapshot(ctx, e.Policy))
	type entry struct {
		key     string
		target  v.Target
		snap    *vTargetSnap
		pending []v.PendingWork
	}
	selected, next := vWalkPage(e, ctx, store.Targets, after, limit, func(x entry) string { return x.key }, func(row store.Record, p *orderedPage[entry]) {
		if row.Name == watermark {
			return
		}
		t := vDecSpecOK[v.Target](row, errors.New("invalid inbox target"))
		vNeed(t.ID() == row.Name && workflow.Target(t) == nil, errors.New("invalid inbox target"))
		key := applicationName(t)
		if view != "actionable" && key <= after || !vCanTarget(ctx, auth, who, t, "read", "subscribe") {
			return
		}
		snap := e.vTargetSnap(row, t)
		var pending []v.PendingWork
		if pendingOnly {
			pending = e.vWorkFor(ctx, auth, who, t, &snap.state, view)
			if view == "actionable" && len(pending) > 0 {
				key = workKey(pending[0], t)
			}
			if len(pending) == 0 || view == "actionable" && key <= after {
				return
			}
		} else if sub, ok := vSub(&snap.state.Feed, who, name); !ok || sub.Ack >= snap.state.Feed.Sequence {
			return
		}
		p.add(entry{key, t, snap, pending})
	})
	items := make([]vM, 0, len(selected))
	for _, x := range selected {
		if pendingOnly {
			items = append(items, vM{"target": x.target, "pending": x.pending})
			continue
		}
		sub, _ := vSub(&x.snap.state.Feed, who, name)
		var item vM
		if vTry(func() { item = e.vInboxItem(ctx, x.target, &x.snap.state, sub, "", inboxBatch) }) != nil {
			item = vM{"target": x.target, "error": v.Err(409, "INBOX_INCOMPLETE", "inspect the target and its retained history before acknowledging")}
		}
		items = append(items, item)
	}
	return vPageOut(vM{}, items, next), nil
}
