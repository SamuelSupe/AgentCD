package controller

import (
	"fmt"
	"strings"
	"testing"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/store"
)

func subscribeCommand(kind, name, cursor string, types ...string) v.Command {
	return v.Command{Kind: kind, Input: v.Input{Target: &target, Subscription: name, Cursor: cursor, EventTypes: types}}
}

func TestEventCheckpointReplayAndIsolation(t *testing.T) {
	ctx, now, db := t.Context(), origin, memory()
	app := autoApp()
	fixtureRecord(t, db, store.Applications, applicationName(target), app, nil)
	e := managedEngine(t, db, &now)
	applyCommand(t, e, key(now, "sub"), subscribeCommand("subscribe", "builds", "latest", "artifact.registered"))
	applyCommand(t, e, key(now, "sub2"), subscribeCommand("subscribe", "ops", "start", "recovery.failed"))
	_, err := e.targetBatch(ctx, "other", target, "builds", "", 2, 0)
	checkError(t, err, "FORBIDDEN")
	_, err = e.targetBatch(ctx, "backup", target, "builds", "", 2, 0)
	checkError(t, err, "SUBSCRIPTION_NOT_FOUND")
	_, err = e.Submit(ctx, "agent", key(now, "bad-type"), subscribeCommand("subscribe", "unknown", "start", "unknown"))
	if err == nil {
		t.Fatal("accepted unknown event type")
	}
	cmd := ci("v1", repository+"@sha256:"+strings.Repeat("1", 64))
	applyCommand(t, e, key(now, "first"), cmd)
	applyCommand(t, e, key(now, "first"), cmd)
	applyCommand(t, e, key(now, "again"), cmd)
	applyCommand(t, e, key(now, "second"), ci("v2", repository+"@sha256:"+strings.Repeat("2", 64)))
	read := func(sub, after string) map[string]any {
		t.Helper()
		out, err := e.targetBatch(ctx, "agent", target, sub, after, 2, 0)
		if err != nil {
			t.Fatal(err)
		}
		return out
	}
	entries := read("builds", "")["events"].([]v.DeliveryEvent)
	if len(entries) != 2 || entries[0].Version != "v1" || entries[1].Version != "v2" || entries[1].Sequence != 2 {
		t.Fatal(entries)
	}
	if filtered := read("ops", ""); len(filtered["events"].([]v.DeliveryEvent)) != 0 || filtered["cursor"] != entries[1].ID {
		t.Fatalf("filtered page cannot advance: %+v", filtered)
	}
	_, err = e.Submit(ctx, "backup", key(now, "steal"), subscribeCommand("inboxAck", "builds", entries[0].ID))
	checkError(t, err, "SUBSCRIPTION_NOT_FOUND")
	_, err = e.Submit(ctx, "agent", key(now, "forged"), subscribeCommand("inboxAck", "builds", entries[0].ID+"z"))
	checkError(t, err, "INVALID_CURSOR")
	for i, n := range []int{0, 1, 1, 0} {
		applyCommand(t, e, key(now, fmt.Sprintf("ack-%d", i)), subscribeCommand("inboxAck", "builds", entries[n].ID))
	}
	e = managedEngine(t, db, &now)
	if out := read("builds", "start"); len(out["events"].([]v.DeliveryEvent)) != 2 || out["acknowledged"] != int64(2) {
		t.Fatal(out)
	}
	if out := read("builds", ""); out["cursor"] != "" || len(out["events"].([]v.DeliveryEvent)) != 0 {
		t.Fatal(out)
	}
	applyCommand(t, e, key(now, "remove"), subscribeCommand("unsubscribe", "builds", ""))
	_, err = e.targetBatch(ctx, "agent", target, "builds", "", 2, 0)
	checkError(t, err, "SUBSCRIPTION_NOT_FOUND")
}

func TestOneNoticePerWaitingGate(t *testing.T) {
	for _, managed := range []bool{true, false} {
		ctx, now, db := t.Context(), origin, memory()
		e := managedEngine(t, db, &now)
		r := guardedRun(t, e, now)
		want := "release.waiting_decision"
		if !managed {
			r.Release = nil
			want = "operation.waiting_decision"
		}
		s := v.TargetState{Run: r}
		before := clone(*r)
		before.State = v.Running
		before.Steps = before.Steps[:len(before.Steps)-1]
		if err := e.recordTransitions(ctx, &before, &s); err != nil || s.Feed.Sequence != 1 || s.Feed.Tail[0].Type != want {
			t.Fatal(want, err, s.Feed)
		}
		before = clone(*r)
		if err := e.recordTransitions(ctx, &before, &s); err != nil || s.Feed.Sequence != 1 {
			t.Fatal("duplicate notice", err, s.Feed)
		}
	}
}

func TestEventPageExpiryAndWebhookPin(t *testing.T) {
	ctx, now, db := t.Context(), origin, memory()
	e := managedEngine(t, db, &now)
	e.EventHook = &eventSink{}
	var log v.EventLog
	var first string
	for i := range retainedEvents + pageEntries + 1 {
		if err := e.emit(ctx, target, &log, v.DeliveryEvent{Type: "application.drift"}); err != nil {
			t.Fatal(err)
		}
		if i == 0 {
			first = log.Tail[0].ID
		}
	}
	if log.Floor != 0 {
		t.Fatal("discarded an undelivered event")
	}
	boundary := log.Pages[0].End
	log.Webhook.Delivery.Ack = pageEntries
	trimEvents(&log)
	if log.Floor != pageEntries {
		t.Fatal("did not compact delivered pages")
	}
	_, err := e.eventCursor(ctx, target, &log, first)
	checkError(t, err, "EVENT_CURSOR_EXPIRED")
	pos, err := e.eventCursor(ctx, target, &log, boundary)
	if err != nil || pos != log.Floor {
		t.Fatal("lost the exact acknowledgement at the page boundary", pos, err)
	}
	count := 0
	if err = e.visitEvents(ctx, target, &log, log.Floor, func(x v.DeliveryEvent) bool { count++; return true }); err != nil || count != retainedEvents+1 {
		t.Fatal(count, err)
	}
	row, err := db.Get(ctx, store.Archives, log.Pages[0].Name)
	if err != nil {
		t.Fatal(err)
	}
	if err = db.Delete(ctx, store.Archives, row); err != nil {
		t.Fatal(err)
	}
	err = e.visitEvents(ctx, target, &log, log.Floor, func(v.DeliveryEvent) bool {
		t.Fatal("advanced over a missing committed page")
		return false
	})
	checkError(t, err, "EVENT_LOG_INCOMPLETE")
}

func TestUnknownRollbackEmitsIncidentAndResolutionOnce(t *testing.T) {
	now := origin
	e := testEngine(t, memory(), &driver{}, &now)
	e.EventHook = &eventSink{}
	before := &v.Run{ID: "run-retry", Target: target, ExternalTaskID: "task/42", Steps: []v.Attempt{{
		Operation: v.Operation{ID: "undo-1", State: v.Started}, StepID: "restore-route", UndoOf: "write-1",
	}}}
	state := v.TargetState{Run: clone(before)}
	state.Run.Steps[0].State = v.Unknown
	state.Run.Steps[0].Code = "LOST_REPLY"
	for _, prior := range []*v.Run{before, clone(state.Run)} {
		if err := e.recordTransitions(t.Context(), prior, &state); err != nil {
			t.Fatal(err)
		}
	}
	log := state.Feed
	if len(log.Tail) != 2 || log.Incidents.Pending != 1 || log.Webhook.Pending != 1 {
		t.Fatalf("incorrect delivery queues: %+v", log)
	}
	for i, kind := range []string{"recovery.failed", "operation.resolution_required"} {
		event := log.Tail[i]
		if event.Type != kind || event.OperationID != "undo-1" || event.ExternalTaskID != before.ExternalTaskID || event.Code != "LOST_REPLY" {
			t.Fatalf("event %d lost its identity or outcome: %+v", i, event)
		}
	}
}
