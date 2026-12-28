package controller

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/store"
)

type eventSink struct {
	ids  []string
	fail bool
}

func (s *eventSink) Matches(v.Target, string) bool { return true }
func (s *eventSink) Route() string                 { return "sink" }
func (s *eventSink) DeliverEvent(_ context.Context, _ string, _ v.Target, x v.DeliveryEvent) string {
	s.ids = append(s.ids, x.ID)
	if s.fail {
		return "Unavailable"
	}
	return ""
}

func TestEventDeliveryRestartsAcrossLostReplies(t *testing.T) {
	ctx, now, db := t.Context(), origin, memory()
	fixtureRecord(t, db, store.Applications, applicationName(target), autoApp(), nil)
	hook := &eventSink{fail: true}
	dropped := &lostPin{Store: db}
	e := managedEngine(t, dropped, &now)
	e.EventHook = hook
	id := key(now, "event-crash")
	cmd := ci("v1", repository+"@sha256:"+strings.Repeat("a", 64))
	dropped.fail = true
	if _, err := e.Submit(ctx, "agent", id, cmd); err == nil {
		t.Fatal("expected lost commit reply")
	}
	e = managedEngine(t, dropped, &now)
	e.EventHook = hook
	if !applyCommand(t, e, id, cmd).Replayed {
		t.Fatal("lost command receipt")
	}
	delay, err := e.deliverEvent(ctx, target, standardLane)
	if err != nil || delay < time.Second || len(hook.ids) != 1 {
		t.Fatal(delay, err, hook.ids)
	}
	hook.fail = false
	e = managedEngine(t, dropped, &now)
	e.EventHook = hook
	if wait, err := e.deliverEvent(ctx, target, standardLane); err != nil || wait != delay || len(hook.ids) != 1 {
		t.Fatal("lost backoff", wait, err)
	}
	now = now.Add(delay)
	dropped.fail = true
	if _, err = e.deliverEvent(ctx, target, standardLane); err == nil {
		t.Fatal("expected lost checkpoint reply")
	}
	e = managedEngine(t, db, &now)
	e.EventHook = hook
	if delay, err = e.deliverEvent(ctx, target, standardLane); err != nil || delay != -1 || len(hook.ids) != 2 || hook.ids[0] != hook.ids[1] {
		t.Fatal("duplicate or unordered delivery", delay, err, hook.ids)
	}
	out, err := e.targetBatch(ctx, "agent", target, "", "", 2, 0)
	if err != nil || out["latestSequence"] != int64(1) || out["events"].([]v.DeliveryEvent)[0].Hook != "" {
		t.Fatal(out, err)
	}
}

type routedSink struct {
	eventSink
	route string
}

func (s *routedSink) Route() string    { return s.route }
func (s *routedSink) MaxAttempts() int { return 2 }

func TestOldWebhookBacklogNeverSkipsFirstAttempt(t *testing.T) {
	ctx, now, db := t.Context(), origin, memory()
	h := &routedSink{route: v.Hash("slow")}
	e := managedEngine(t, db, &now)
	e.EventHook = h
	var s v.TargetState
	for range 3 {
		if err := e.emit(ctx, target, &s.Feed, v.DeliveryEvent{Type: "application.drift"}); err != nil {
			t.Fatal(err)
		}
	}
	fixtureRecord(t, db, store.Targets, target.ID(), target, s)
	now = now.Add(seconds(e.deliveryAgeLimit()) - time.Second)
	h.fail = true
	if d, err := e.deliverEvent(ctx, target, standardLane); err != nil || d != time.Second {
		t.Fatal(d, err)
	}
	now = now.Add(time.Second)
	for i := range 3 {
		if i == 2 {
			h.fail = false
		}
		if d, err := e.deliverEvent(ctx, target, standardLane); err != nil || d > 0 {
			t.Fatal(d, err)
		}
	}
	status, err := e.WebhookStatus(ctx, "agent", target, "", 0, "")
	if err != nil || status["pending"] != int64(0) || status["deadCount"] != int64(2) || len(h.ids) != 4 || h.ids[0] != h.ids[1] || h.ids[2] != s.Feed.Tail[1].ID || h.ids[3] != s.Feed.Tail[2].ID {
		t.Fatal(err, status, h.ids)
	}
}

func TestWebhookMigrationPreservesOtherRouteBackoff(t *testing.T) {
	ctx, now, db := t.Context(), origin, memory()
	old, current := v.Hash("old"), v.Hash("current")
	h := &routedSink{}
	e := managedEngine(t, db, &now)
	e.EventHook = h
	var s v.TargetState
	for _, route := range []string{current, old} {
		h.route = route
		if err := e.emit(ctx, target, &s.Feed, v.DeliveryEvent{Type: "application.drift"}); err != nil {
			t.Fatal(err)
		}
	}
	fixtureRecord(t, db, store.Targets, target.ID(), target, s)
	h.route, h.fail = current, true
	delay, err := e.deliverEvent(ctx, target, standardLane)
	if err != nil || delay <= 0 {
		t.Fatal(delay, err)
	}
	move := v.Command{Kind: "delivery", Input: v.Input{Target: &target, Mode: "migrate", Reason: "merge queues", FromRoute: old, ToRoute: current}}
	applyCommand(t, e, key(now, "move"), move)
	e = managedEngine(t, db, &now)
	e.EventHook = h
	if wait, err := e.deliverEvent(ctx, target, standardLane); err != nil || wait != delay || len(h.ids) != 1 {
		t.Fatal("unrelated migration bypassed head backoff", wait, err, h.ids)
	}
	now = now.Add(delay)
	if wait, err := e.deliverEvent(ctx, target, standardLane); err != nil || wait != 0 {
		t.Fatal("head did not reach its retry limit", wait, err)
	}
	h.fail = false
	if wait, err := e.deliverEvent(ctx, target, standardLane); err != nil || wait >= 0 || len(h.ids) != 3 || h.ids[2] != s.Feed.Tail[1].ID {
		t.Fatal("migrated event not delivered", wait, err, h.ids)
	}
}

func TestWebhookQuarantineMigrationAndReplay(t *testing.T) {
	ctx, now, db := t.Context(), origin, memory()
	old, newRoute := v.Hash("original"), v.Hash("replacement")
	h := &routedSink{route: old}
	e := managedEngine(t, db, &now)
	e.EventHook = h
	var s v.TargetState
	for range pageEntries + 3 {
		if err := e.emit(ctx, target, &s.Feed, v.DeliveryEvent{Type: "application.drift"}); err != nil {
			t.Fatal(err)
		}
	}
	fixtureRecord(t, db, store.Targets, target.ID(), target, s)
	once := func() time.Duration {
		t.Helper()
		d, err := e.deliverEvent(ctx, target, standardLane)
		if err != nil {
			t.Fatal(err)
		}
		return d
	}
	status := func(after string) map[string]any {
		t.Helper()
		x, err := e.WebhookStatus(ctx, "agent", target, after, 20, "")
		if err != nil {
			t.Fatal(err)
		}
		return x
	}
	h.fail = true
	now = now.Add(once())
	once()
	if x := status(""); x["deadCount"] != int64(1) || x["pending"] != int64(pageEntries+2) {
		t.Fatal(x)
	}
	first := h.ids[0]
	h.fail = false
	once()
	if len(h.ids) != 3 || h.ids[2] == first {
		t.Fatal("poison event blocked the next event", h.ids)
	}
	h.route = newRoute
	for range pageEntries - 1 {
		once()
	}
	if err := e.Compact(ctx); err != nil {
		t.Fatal(err)
	}
	page := status("")
	if page["pending"] != int64(2) || page["deadCount"] != int64(pageEntries) || len(h.ids) != 3 || len(status(page["next"].(string))["items"].([]v.DeadLetter)) != 20 {
		t.Fatal(page)
	}
	move := v.Command{Kind: "delivery", Input: v.Input{Target: &target, Mode: "migrate", Reason: "receiver moved", FromRoute: old, ToRoute: old}}
	move.Input.ToRoute = v.Hash("unconfigured")
	_, err := e.Submit(ctx, "agent", key(now, "wrong"), move)
	checkError(t, err, "ROUTE_CHANGED")
	move.Input.ToRoute = newRoute
	result := applyCommand(t, e, key(now, "approved"), move)
	if !strings.Contains(result.Run.History[0].Detail, old) {
		t.Fatal("missing migration audit")
	}
	h.fail = true
	once()
	h.fail = false
	once()
	e = managedEngine(t, db, &now)
	e.EventHook = h
	if !applyCommand(t, e, key(now, "approved"), move).Replayed {
		t.Fatal("migration repeated")
	}
	for range pageEntries + 4 {
		if once() < 0 {
			break
		}
	}
	x := status("")
	r := x["replay"].(*v.Redrive)
	if x["pending"] != int64(0) || x["deadCount"] != int64(1) || r.Delivered != pageEntries-1 || r.Failed != 1 || !r.Done {
		t.Fatal(x, r)
	}
	if err = e.Compact(ctx); err != nil {
		t.Fatal(err)
	}
	move.Input.Mode, move.Input.EventID = "migrate", ""
	applyCommand(t, e, key(now, "finish"), move)
	once()
	if h.ids[len(h.ids)-1] != first || status("")["deadCount"] != int64(0) {
		t.Fatal("replay did not preserve original id")
	}
}

func TestIncidentDeliverySurvivesBacklogRestartAndRedrive(t *testing.T) {
	ctx, now, db := t.Context(), origin, memory()
	h := &routedSink{route: v.Hash("receiver")}
	h.fail = true
	e := managedEngine(t, db, &now)
	e.EventHook = h
	var s v.TargetState
	for _, kind := range []string{"application.drift", "release.circuit_opened", "release.completed", "recovery.failed"} {
		if err := e.emit(ctx, target, &s.Feed, v.DeliveryEvent{Type: kind}); err != nil {
			t.Fatal(err)
		}
	}
	fixtureRecord(t, db, store.Targets, target.ID(), target, s)
	ev := s.Feed.Tail
	deliver := func(l deliveryLane) time.Duration {
		t.Helper()
		delay, err := e.deliverEvent(ctx, target, l)
		if err != nil {
			t.Fatal(err)
		}
		return delay
	}
	if deliver(standardLane) <= 0 || deliver(incidentLane) <= 0 {
		t.Fatal("expected independent backoffs")
	}
	e = managedEngine(t, db, &now)
	e.EventHook = h
	if deliver(incidentLane) <= 0 || len(h.ids) != 2 {
		t.Fatal("restart bypassed backoff", h.ids)
	}
	now = now.Add(3 * time.Second)
	deliver(incidentLane)
	h.fail = false
	if deliver(incidentLane) >= 0 {
		t.Fatal("second incident was blocked")
	}
	page, err := e.WebhookStatus(ctx, "agent", target, "", 0, "incident")
	if err != nil || page["deadCount"] != int64(1) || page["pending"] != int64(0) {
		t.Fatal(err, page)
	}
	cmd := v.Command{Kind: "delivery", Input: v.Input{Target: &target, Lane: "incident", Mode: "replay", EventID: ev[1].ID, FromRoute: h.route, ToRoute: h.route, Reason: "receiver recovered"}}
	applyCommand(t, e, key(now, "replay"), cmd)
	if deliver(incidentLane) >= 0 {
		t.Fatal("replay did not complete")
	}
	normal, err := e.WebhookStatus(ctx, "agent", target, "", 0, "standard")
	if err != nil || normal["pending"] != int64(2) || normal["incidentDeadCount"] != int64(0) || normal["delivery"].(v.EventDelivery).Attempts != 1 {
		t.Fatal(err, normal)
	}
	deliver(standardLane)
	if deliver(standardLane) >= 0 || !slices.Equal(h.ids, []string{ev[0].ID, ev[1].ID, ev[1].ID, ev[3].ID, ev[1].ID, ev[0].ID, ev[2].ID}) {
		t.Fatal("delivery lost identity or crossed lanes", h.ids)
	}
	batch, err := e.targetBatch(ctx, "agent", target, "", "", 8, 0)
	if err != nil || batch["acknowledged"] != int64(0) || len(batch["events"].([]v.DeliveryEvent)) != 4 {
		t.Fatal("push moved pull cursor", err, batch)
	}
}
