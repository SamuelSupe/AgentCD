package controller

import (
	"context"
	"errors"
	"slices"
	"strings"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/contract"
	"agentcd/internal/policy"
	"agentcd/internal/store"
	"agentcd/internal/workflow"
)

// Non-DNS name so a named event subscription cannot alias this checkpoint.
const inboxName = "_inbox"
const inboxBatch = 8
const inboxWatch = "_all_events"

func subscription(log *v.EventLog, who, name string) (v.Subscription, bool) {
	if name == "" {
		name = inboxName
	}
	i := subscriptionIndex(log, who, name)
	if i < 0 {
		return v.Subscription{Subject: who, Name: name}, name == inboxName
	}
	return log.Subscriptions[i], true
}

// A target page starts at the last durable ack. Bound the amount of work per
// target even for selective filters. An empty filtered page can still advance.
func (e *Engine) inboxBatch(ctx context.Context, t v.Target, log *v.EventLog, sub v.Subscription) ([]v.DeliveryEvent, string, error) {
	return e.eventBatch(ctx, t, log, sub, max(sub.Ack, log.Floor), inboxBatch, pageEntries)
}

func (e *Engine) eventBatch(ctx context.Context, t v.Target, log *v.EventLog, sub v.Subscription, pos int64, limit int, scan int64) ([]v.DeliveryEvent, string, error) {
	page := make([]v.DeliveryEvent, 0, limit)
	next := ""
	err := e.visitEvents(ctx, t, log, pos, func(x v.DeliveryEvent) bool {
		next = x.ID
		if len(sub.Types) == 0 || slices.Contains(sub.Types, x.Type) {
			x.Hook = ""
			page = append(page, x)
		}
		return len(page) < limit && x.Sequence-pos < scan
	})
	return page, next, err
}

// Fleet and application-scoped reads use the same checkpoint. Explicit
// history cursors can replay any retained page without moving that checkpoint.
func (e *Engine) inboxItem(ctx context.Context, t v.Target, s *v.TargetState, sub v.Subscription, after string, limit int) (map[string]any, error) {
	log := &s.Feed
	item := map[string]any{"target": t, "acknowledged": sub.Ack, "latestSequence": log.Sequence, "floor": log.Floor}
	if sub.Name != inboxName {
		item["subscription"] = sub.Name
	}
	if len(sub.Types) > 0 {
		item["eventTypes"] = sub.Types
	}
	pos := max(sub.Ack, log.Floor)
	scan := log.Sequence
	if after != "" {
		if after == "start" {
			pos = log.Floor
		} else {
			var err error
			pos, err = e.eventCursor(ctx, t, log, after)
			if err != nil {
				return nil, err
			}
		}
	} else {
		limit = min(limit, inboxBatch)
		scan = pageEntries
		if sub.Ack < log.Floor {
			snapshot, digest, err := e.reconcileGap(ctx, t, s, sub)
			if err != nil {
				return nil, err
			}
			item["reconciliation"], item["reconcileDigest"] = snapshot, digest
		}
	}
	events, next, err := e.eventBatch(ctx, t, log, sub, pos, limit, scan)
	if err != nil {
		return nil, err
	}
	item["events"], item["cursor"] = events, next
	return item, nil
}

// Snapshot the state that can no longer be inferred from the retained stream.
// Digest the missing boundary and durable facts, never timestamps of repeated
// inspections. A changed gap must be reconciled again before any new ack.
func (e *Engine) reconcileGap(ctx context.Context, t v.Target, s *v.TargetState, sub v.Subscription) (map[string]any, string, error) {
	app, digest, err := e.maintenanceApp(ctx, t)
	if err != nil {
		return nil, "", err
	}
	head := map[string]any{
		"target": t, "missed": s.Feed.Floor - sub.Ack, "through": s.Feed.FloorID,
		"availableVersions": len(app.Versions) + len(s.Catalog), "catalogDigest": v.Digest([]any{digest, s.Catalog}),
		"recentRegistrations": s.Catalog[max(0, len(s.Catalog)-5):], "archivedIdentities": s.PinHistory.Count,
		"nextActions": []string{"artifact_list", "release_history", "app_inspect"},
	}
	if a := s.Approval; a != nil {
		head["approval"] = map[string]any{"status": approvalStatus(a, e.now()), "digest": a.Digest, "deadline": a.Deadline, "votes": a.Votes}
	}
	if s.Application != nil {
		head["application"] = s.Application
		if id := s.Application.LastRelease; id != "" {
			a := application{spec: app}
			if s.Run != nil && s.Run.ID == id && s.Run.Release != nil {
				// A release may be active during reconciliation. Bind the gap
				// to its identity and outcome so retries tolerate routine progress.
				head["lastRelease"] = map[string]any{"runId": id, "runState": s.Run.State, "result": s.Run.Release.Result, "version": s.Run.Release.Candidate.Version}
			} else {
				rel, err := e.historyEntry(ctx, &a, id)
				if err != nil {
					return nil, "", v.Err(409, "HISTORY_INCOMPLETE", "cannot reconcile the last release")
				}
				head["lastRelease"] = map[string]any{"runId": id, "runState": rel.State, "result": rel.Release.Result, "version": rel.Release.Candidate.Version}
			}
		}
	}
	if r := s.Run; r != nil && !r.Finished() {
		head["activeRun"] = map[string]any{"runId": r.ID, "runState": r.State, "epoch": r.Control.Epoch, "holder": r.Control.Holder, "revision": r.Revision, "blockingOperations": r.Blockers(), "waiting": waitingSteps(r)}
	}
	if v := s.Inspection; v != nil && s.Application != nil && s.Application.Generation == v.Generation {
		head["inspection"] = map[string]any{"health": v.Health, "status": v.Status, "generation": v.Generation, "differences": v.Differences}
	}
	if r := s.Readiness; r != nil && s.Application != nil && s.Application.Generation == r.Generation {
		head["rollback"] = map[string]any{"ready": r.RollbackReady, "reason": r.RollbackReason}
	}
	return head, v.Digest([]any{sub, head}), nil
}

func (e *Engine) ackInbox(ctx context.Context, req v.Request, s *v.TargetState) (*v.Run, error) {
	in, log := req.Command.Input, &s.Feed
	sub, ok := subscription(log, req.Subject, in.Subscription)
	if !ok {
		return nil, v.Err(404, "SUBSCRIPTION_NOT_FOUND", "no matching subscription")
	}
	pos, err := e.eventCursor(ctx, req.Target, log, in.Cursor)
	if err != nil {
		return nil, err
	}
	if pos <= sub.Ack {
		return e.auditRun(req), nil
	}
	if sub.Ack < log.Floor {
		_, digest, err := e.reconcileGap(ctx, req.Target, s, sub)
		if err != nil {
			return nil, err
		}
		if in.ReconcileDigest != digest {
			return nil, v.Err(409, "RECONCILIATION_REQUIRED", "read the current agent_inbox snapshot before confirming this gap")
		}
	}
	if pos <= max(log.Floor, sub.Ack) {
		return nil, v.Err(409, "INBOX_CHANGED", "read the next retained inbox page")
	}
	_, next, err := e.inboxBatch(ctx, req.Target, log, sub)
	if err != nil {
		return nil, err
	}
	// A new event may have extended a previously short final page.
	maxPos, err := e.eventCursor(ctx, req.Target, log, next)
	if err != nil {
		return nil, err
	}
	if pos > maxPos && (in.Subscription == "" || sub.Ack < log.Floor) {
		return nil, v.Err(409, "INBOX_CHANGED", "acknowledge at most the returned target page")
	}
	sub.Ack = pos
	i := subscriptionIndex(log, req.Subject, sub.Name)
	if i < 0 {
		if len(log.Subscriptions) >= 64 {
			return nil, v.Err(409, "SUBSCRIPTION_LIMIT", "remove an unused subscription first")
		}
		log.Subscriptions = append(log.Subscriptions, sub)
	} else {
		log.Subscriptions[i] = sub
	}
	return e.auditRun(req), nil
}

func (e *Engine) Inbox(ctx context.Context, who, name, after string, limit int, wait time.Duration) (map[string]any, error) {
	if limit == 0 {
		limit = 20
	}
	ns, app, _ := strings.Cut(after, ".")
	if limit < 1 || limit > contract.MaxPageSize || name != "" && !workflow.Name(name) || wait < 0 || wait > 30*time.Second || after != "" && workflow.Target(v.Target{Namespace: ns, App: app}) != nil {
		return nil, v.Err(400, "INVALID_PAGE", "invalid inbox page size, wait, subscription or target cursor")
	}
	return e.waitInbox(ctx, after, wait, func(ctx context.Context) (map[string]any, error) {
		return e.inboxPage(ctx, who, name, after, limit, "events")
	})
}

func (e *Engine) waitInbox(ctx context.Context, after string, wait time.Duration, read func(context.Context) (map[string]any, error)) (map[string]any, error) {
	ctx = store.Polling(ctx)
	deadline := time.Now().Add(wait)
	for {
		ch, done := e.watch(inboxWatch)
		page, err := read(ctx)
		if err != nil || after != "" || wait == 0 || time.Now().After(deadline) || len(page["items"].([]map[string]any)) > 0 {
			done()
			return page, err
		}
		timer := time.NewTimer(min(time.Until(deadline), 5*time.Second))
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

func (e *Engine) inboxPage(ctx context.Context, who, name, after string, limit int, view string) (map[string]any, error) {
	pendingOnly := view != "events"
	auth, err := policy.Snapshot(ctx, e.Policy)
	if err != nil {
		return nil, err
	}
	type entry struct {
		key     string
		target  v.Target
		row     store.Record
		pending []v.PendingWork
	}
	page := newOrderedPage(after, limit, func(x entry) string { return x.key })
	err = store.Walk(ctx, e.DB, store.Targets, func(row store.Record) error {
		if row.Name == watermark {
			return nil
		}
		var t v.Target
		if err := row.Decode(&t, nil); err != nil || t.ID() != row.Name || workflow.Target(t) != nil {
			return errors.New("invalid inbox target")
		}
		key := applicationName(t)
		if view != "actionable" && key <= after {
			return nil
		}
		for _, action := range []string{"read", "subscribe"} {
			if _, err := auth.Check(ctx, who, t, v.Action{Type: action}); err != nil {
				var denied *v.Error
				if errors.As(err, &denied) && denied.Status == 403 {
					return nil
				}
				return err
			}
		}
		var pending []v.PendingWork
		if pendingOnly {
			var s v.TargetState
			if err := decodeTarget(row, t, &s); err != nil {
				return err
			}
			if view == "actionable" {
				pending = e.actionable(ctx, auth, who, t, &s)
				if len(pending) > 0 {
					key = workKey(pending[0], t)
				}
				if key <= after {
					return nil
				}
			} else {
				pending = e.pendingWork(&s)
			}
			if len(pending) == 0 {
				return nil
			}
		} else {
			var h struct {
				Feed struct {
					Sequence      int64            `json:"sequence"`
					Subscriptions []v.Subscription `json:"subscriptions"`
				} `json:"feed"`
			}
			if err := row.Decode(nil, &h); err != nil {
				return err
			}
			sub, ok := subscription(&v.EventLog{Subscriptions: h.Feed.Subscriptions}, who, name)
			if !ok || sub.Ack >= h.Feed.Sequence {
				return nil
			}
		}
		page.add(entry{key, t, row, pending})
		return nil
	})
	if err != nil {
		return nil, err
	}
	out := map[string]any{}
	selected, next := page.result()
	if next != "" {
		out["next"] = next
	}
	items := make([]map[string]any, 0, len(selected))
	for _, x := range selected {
		if pendingOnly {
			items = append(items, map[string]any{"target": x.target, "pending": x.pending})
			continue
		}
		var s v.TargetState
		if err := decodeTarget(x.row, x.target, &s); err != nil {
			return nil, err
		}
		sub, _ := subscription(&s.Feed, who, name)
		item, err := e.inboxItem(ctx, x.target, &s, sub, "", inboxBatch)
		if err != nil {
			// One damaged archive must not conceal other applications.
			item = map[string]any{"target": x.target, "error": v.Err(409, "INBOX_INCOMPLETE", "inspect the target and its retained history before acknowledging")}
		}
		items = append(items, item)
	}
	out["items"] = items
	return out, nil
}
