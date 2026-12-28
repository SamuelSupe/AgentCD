package controller

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/contract"
	"agentcd/internal/store"
	"agentcd/internal/workflow"
)

// A complete page is sealed before a target update. The cursor changes only
// with the authoritative target, so re-projecting a receipt cannot emit twice.
const retainedEvents = 2048

func (e *Engine) emit(ctx context.Context, t v.Target, log *v.EventLog, event v.DeliveryEvent) error {
	event.Sequence = log.Sequence + 1
	if event.At.IsZero() {
		event.At = e.now()
	}
	event.ID = fmt.Sprintf("%d.%s", event.Sequence, v.Digest([]any{e.Cluster, t, event})[:32])
	if e.EventHook != nil && e.EventHook.Matches(t, event.Type) {
		event.Hook = e.EventHook.Route()
	}
	for lane := range laneCount {
		q := lane.state(log)
		if event.Hook != "" && eventLane(event) == lane {
			if q.Pending == 0 {
				q.Oldest = event.At
			}
			q.Pending++
		} else if q.Delivery.Ack == log.Sequence {
			q.Delivery.Ack = event.Sequence
		}
	}
	log.Sequence = event.Sequence
	log.Tail = append(log.Tail, event)
	if len(log.Tail) == pageEntries {
		name, err := e.seal(ctx, v.Archive{Kind: "events", Target: t, Events: log.Tail})
		if err != nil {
			return err
		}
		log.Pages = append(log.Pages, v.EventPage{Name: name, End: event.ID})
		log.Tail = nil
	}
	trimEvents(log)
	return nil
}

func trimEvents(log *v.EventLog) {
	for log.Sequence-log.Floor >= retainedEvents+pageEntries && min(log.Webhook.Delivery.Ack, log.Incidents.Delivery.Ack) >= log.Floor+pageEntries && len(log.Pages) > 0 {
		log.FloorID = log.Pages[0].End
		log.Pages = log.Pages[1:]
		log.Floor += pageEntries
	}
}

func operationTerminal(state string) bool {
	return state == v.Succeeded || state == v.Failed || state == v.Cancelled
}

func (e *Engine) recordTransitions(ctx context.Context, before *v.Run, state *v.TargetState) error {
	r := state.Run
	if r == nil {
		return nil
	}
	if before != nil && before.ID != r.ID {
		before = nil
	}
	var emit runEmitter = func(x v.DeliveryEvent) error {
		x.RunID, x.ExternalTaskID = r.ID, r.ExternalTaskID
		if r.Release != nil {
			x.Version = r.Release.Candidate.Version
		}
		return e.emit(ctx, r.Target, &state.Feed, x)
	}
	if a := r.Control.Assignment; a != nil && (before == nil || !sameDelivery(before.Control.Assignment, a)) {
		if err := emit(v.DeliveryEvent{Type: "run.assignment_changed", Status: a.Status, Deadline: &a.Until}); err != nil {
			return err
		}
	}
	// History records are stamped with the target commit sequence. A second
	// projection (or a later tick while draining) cannot re-emit expiry.
	for _, record := range r.History {
		if record.Sequence == r.Sequence && record.Event == "leaseExpired" {
			if err := emit(v.DeliveryEvent{Type: "run.lease_expired", Status: r.Control.Mode, Code: "LEASE_EXPIRED"}); err != nil {
				return err
			}
		}
	}
	if !r.Finished() && r.Control.Mode == v.Suspended && (before == nil || before.Control.Mode != v.Suspended || before.Control.Epoch != r.Control.Epoch) {
		if err := emit(v.DeliveryEvent{Type: "run.intervention_required", Status: r.State, Code: "SUSPENDED"}); err != nil {
			return err
		}
	}
	for i := range r.Steps {
		a := &r.Steps[i]
		outcome := a.State == v.Unknown || a.Manual && operationTerminal(a.State)
		waiting := a.Type == "decision" && a.State == v.Waiting
		if !outcome && !waiting && a.Review == nil {
			continue
		}
		var prev *v.Attempt
		if before != nil {
			prev = before.Find(a.ID)
		}
		if a.Review != nil && (prev == nil || prev.Review == nil || v.Digest(prev.Review) != v.Digest(a.Review)) {
			if err := emit(v.DeliveryEvent{Type: "run.reviewed", StepID: a.StepID, Iteration: a.Iteration, Deadline: a.Deadline, Status: a.Review.Status, Digest: a.Review.Digest}); err != nil {
				return err
			}
		}
		if outcome && (prev == nil || prev.State != a.State) {
			if err := emit.operation(a); err != nil {
				return err
			}
		}
		if waiting && (prev == nil || prev.State != v.Waiting) {
			kind := "release.waiting_decision"
			if r.Release == nil {
				kind = "operation.waiting_decision"
			}
			if err := emit(v.DeliveryEvent{Type: kind, StepID: a.StepID, Iteration: a.Iteration, Deadline: a.Deadline, Status: r.State}); err != nil {
				return err
			}
		}
	}
	if rel := r.Release; rel != nil && rel.Incident != nil && rel.Candidate.RunID == r.ID &&
		(before == nil || before.Release == nil || before.Release.Incident == nil) {
		inc := rel.Incident
		if err := emit(v.DeliveryEvent{Type: "release.circuit_opened", At: inc.At, StepID: inc.StepID, Status: inc.Action, Code: inc.Code}); err != nil {
			return err
		}
	}
	if r.Finished() && (before == nil || !before.Finished()) {
		return emit.completion(r)
	}
	return nil
}

type runEmitter func(v.DeliveryEvent) error

func (emit runEmitter) operation(a *v.Attempt) error {
	event := v.DeliveryEvent{Type: "operation.completed", Status: a.State, OperationID: a.ID, Code: a.Code, StepID: a.StepID, Iteration: a.Iteration}
	if a.State == v.Unknown {
		if a.UndoOf != "" {
			// Unknown undo results need an incident followed by the operation receipt.
			event.Type = "recovery.failed"
			if err := emit(event); err != nil {
				return err
			}
		}
		event.Type = "operation.resolution_required"
	}
	return emit(event)
}

func (emit runEmitter) completion(r *v.Run) error {
	if r.Repair != nil {
		kind := "application.repaired"
		if r.State != v.Completed {
			kind = "recovery.failed"
		}
		return emit(v.DeliveryEvent{Type: kind, Status: r.State, Code: r.Repair.Error, Version: r.Repair.Preview.StableVersion})
	}
	if r.Release == nil && (r.Revision > 0 || r.Restore != nil) {
		event := v.DeliveryEvent{Type: "operation.completed", Status: r.State}
		if a := workflow.Latest(r, "operation"); a != nil {
			event.OperationID, event.StepID, event.Code = a.ID, a.StepID, a.Code
		}
		if err := emit(event); err != nil {
			return err
		}
		if r.Restore != nil && r.Restore.State == v.Failed {
			return emit(v.DeliveryEvent{Type: "recovery.failed", Status: r.State})
		}
		return nil
	}
	if r.Release != nil {
		result := r.Release.Result
		if err := emit(v.DeliveryEvent{Type: "release.completed", Status: result, Code: r.State}); err != nil {
			return err
		}
		if result == "RecoveryRequired" {
			if err := emit(v.DeliveryEvent{Type: "release.recovery_required", Status: result, Code: r.State}); err != nil {
				return err
			}
		}
		if result == "RecoveryRequired" || r.Restore != nil && r.Restore.State == v.Failed {
			return emit(v.DeliveryEvent{Type: "recovery.failed", Status: result, Code: r.State})
		}
	}
	return nil
}

// visitEvents reads only the blocks crossed by a page or webhook delivery.
func (e *Engine) visitEvents(ctx context.Context, t v.Target, log *v.EventLog, after int64, fn func(v.DeliveryEvent) bool) error {
	if after < log.Floor {
		return v.Err(410, "EVENT_CURSOR_EXPIRED", "events before this retention boundary are gone. Use agent_inbox with the same subscription to reconcile the gap")
	}
	if after > log.Sequence || log.Floor+int64(len(log.Pages)*pageEntries+len(log.Tail)) != log.Sequence {
		return v.Err(409, "EVENT_LOG_INCOMPLETE", "event log sequence mismatch")
	}
	for after < log.Sequence {
		n := int(after - log.Floor)
		p := n / pageEntries
		items := log.Tail
		if p < len(log.Pages) {
			page, err := e.page(ctx, t, "events", log.Pages[p].Name)
			if err != nil || len(page.Events) != pageEntries || page.Events[pageEntries-1].ID != log.Pages[p].End {
				return v.Err(503, "EVENT_LOG_INCOMPLETE", "cannot read a committed event page")
			}
			items = page.Events
		}
		for _, x := range items[n%pageEntries:] {
			if x.Sequence != after+1 {
				return v.Err(409, "EVENT_LOG_INCOMPLETE", "event sequence gap")
			}
			after = x.Sequence
			if !fn(x) {
				return nil
			}
		}
	}
	return nil
}

func (e *Engine) eventCursor(ctx context.Context, t v.Target, log *v.EventLog, cursor string) (int64, error) {
	bad := v.Err(400, "INVALID_CURSOR", "expected an event ID from the same target")
	part, _, ok := strings.Cut(cursor, ".")
	n, err := strconv.ParseInt(part, 10, 64)
	if !ok || err != nil || n < 1 || n > log.Sequence {
		return 0, bad
	}
	if n == log.Floor && log.FloorID == cursor {
		return n, nil
	}
	if n <= log.Floor {
		return 0, v.Err(410, "EVENT_CURSOR_EXPIRED", "refresh the application state and replay from start")
	}
	var valid bool
	err = e.visitEvents(ctx, t, log, n-1, func(x v.DeliveryEvent) bool { valid = x.ID == cursor; return false })
	if err != nil {
		return 0, err
	}
	if !valid {
		return 0, bad
	}
	return n, nil
}

func subscriptionIndex(log *v.EventLog, who, name string) int {
	return slices.IndexFunc(log.Subscriptions, func(s v.Subscription) bool { return s.Subject == who && s.Name == name })
}

func (e *Engine) changeSubscription(ctx context.Context, req v.Request, state *v.TargetState) (*v.Run, error) {
	in := req.Command.Input
	log := &state.Feed
	i := subscriptionIndex(log, req.Subject, in.Subscription)
	if req.Command.Kind == "subscribe" {
		if i >= 0 {
			return nil, v.Err(409, "SUBSCRIPTION_EXISTS", "choose another subscription or unsubscribe first")
		}
		if len(log.Subscriptions) >= 64 {
			return nil, v.Err(409, "SUBSCRIPTION_LIMIT", "at most 64 subscriptions per target")
		}
		pos := log.Floor
		switch in.Cursor {
		case "latest":
			pos = log.Sequence
		case "", "start":
		default:
			var err error
			pos, err = e.eventCursor(ctx, req.Target, log, in.Cursor)
			if err != nil {
				return nil, err
			}
		}
		log.Subscriptions = append(log.Subscriptions, v.Subscription{Subject: req.Subject, Name: in.Subscription, Types: in.EventTypes, Ack: pos})
	} else {
		if i < 0 {
			return nil, v.Err(404, "SUBSCRIPTION_NOT_FOUND", "subscription not found for this caller")
		}
		log.Subscriptions = slices.Delete(log.Subscriptions, i, i+1)
	}
	return e.auditRun(req), nil
}

// Events can be read before a first release exists. Every wake-up rechecks
// access. Explicit replay never moves a durable subscription checkpoint.
func (e *Engine) targetBatch(ctx context.Context, who string, t v.Target, name, after string, limit int, wait time.Duration) (map[string]any, error) {
	if err := workflow.Target(t); err != nil {
		return nil, err
	}
	if limit == 0 {
		limit = 30
	}
	if limit < 1 || limit > contract.MaxPageSize || wait < 0 || wait > 30*time.Second || name != "" && !workflow.Name(name) {
		return nil, v.Err(400, "INVALID_PAGE", "invalid subscription, page size or wait")
	}
	ctx = store.Polling(ctx)
	deadline := time.Now().Add(wait)
	for {
		ch, done := e.watch(t.ID())
		out, err := e.eventPage(ctx, who, t, name, after, limit)
		if err != nil || wait == 0 || time.Now().After(deadline) || out["cursor"] != "" {
			done()
			return out, err
		}
		timer := time.NewTimer(min(time.Until(deadline), 2*time.Second))
		select {
		case <-ctx.Done():
			timer.Stop()
			done()
			return nil, ctx.Err()
		case <-timer.C:
		case <-ch:
			timer.Stop()
		}
		done()
	}
}
func (e *Engine) eventPage(ctx context.Context, who string, t v.Target, name, after string, limit int) (map[string]any, error) {
	if err := e.readable(ctx, who, t); err != nil {
		return nil, err
	}
	_, s, err := e.target(ctx, t, false)
	if err != nil && !errors.Is(err, store.NotFound) {
		return nil, err
	}
	if name != "" || after == "" {
		if _, err := e.authorize(ctx, who, t, "subscribe"); err != nil {
			return nil, err
		}
	}
	sub, ok := subscription(&s.Feed, who, name)
	if !ok {
		return nil, v.Err(404, "SUBSCRIPTION_NOT_FOUND", "subscription not found for this caller")
	}
	return e.inboxItem(ctx, t, &s, sub, after, limit)
}

func (e *Engine) TargetInbox(ctx context.Context, who string, t v.Target, name, after string, limit int, wait time.Duration) (map[string]any, error) {
	item, err := e.targetBatch(ctx, who, t, name, after, limit, wait)
	if err != nil {
		return nil, err
	}
	return map[string]any{"items": []map[string]any{item}}, nil
}
