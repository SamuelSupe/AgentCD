package controller

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/notification"
	"agentcd/internal/store"
)

type countingStore struct {
	store.Store
	archiveGets atomic.Int64
}

func (c *countingStore) Get(ctx context.Context, kind, name string) (store.Record, error) {
	if kind == store.Archives {
		c.archiveGets.Add(1)
	}
	return c.Store.Get(ctx, kind, name)
}

func TestKeyLocksReleaseOnUnlockAndRejectedNotifyControl(t *testing.T) {
	ctx, now, db := t.Context(), origin, memory()
	e := managedEngine(t, db, &now)

	// 1. Concurrent lock/unlock across many keys releases every entry cleanly under -race.
	var wg sync.WaitGroup
	for g := range 16 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := range 32 {
				k := fmt.Sprintf("key-%d", (id+i)%12)
				tkl := e.lockTargetID(k)
				e.unlockTarget(tkl)
				dkl := e.lockDelivery(k)
				e.unlockDelivery(dkl)
			}
		}(g)
	}
	wg.Wait()
	if n := len(e.tmu.items); n != 0 {
		t.Fatalf("target lock map leaked %d entries after unlock", n)
	}
	if n := len(e.ndmu.items); n != 0 {
		t.Fatalf("delivery lock map leaked %d entries after unlock", n)
	}

	// 2. Flood of rejected applyNotifyControl calls for non-existent destinations MUST NOT leak ndmu entries.
	tgt := v.Target{Namespace: "shop", App: "orders"}
	var log v.EventLog
	for i := range 100 {
		err := e.applyNotifyControl(ctx, tgt, &log, v.Request{
			RunID: fmt.Sprintf("req-%d", i),
			Command: v.Command{
				Kind: "notifyControl",
				Input: v.Input{
					Target: &tgt, Policy: fmt.Sprintf("ghost-%d", i), Destination: "missing",
					Mode: "isolate", EventID: "1.deadbeef", Reason: "probe",
				},
			},
		})
		checkError(t, err, "DELIVERY_CHANGED")
	}
	if n := len(e.ndmu.items); n != 0 {
		t.Fatalf("rejected notifyControl calls leaked %d delivery lock entries", n)
	}
}

func TestBoundCachePutDelConcurrencyNoResurrection(t *testing.T) {
	var c boundCache[string, int]
	c.cap = 16
	c.put("k", 1)
	c.del("k")
	if _, ok := c.get("k"); ok {
		t.Fatal("deleted key still present in hot slot")
	}

	var wg sync.WaitGroup
	for g := range 8 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := range 500 {
				k := fmt.Sprintf("k-%d", i%8)
				switch (id + i) % 3 {
				case 0:
					c.put(k, i)
				case 1:
					c.del(k)
				default:
					_, _ = c.get(k)
				}
			}
		}(g)
	}
	wg.Wait()
	for i := range 8 {
		c.del(fmt.Sprintf("k-%d", i))
	}
	for i := range 8 {
		if _, ok := c.get(fmt.Sprintf("k-%d", i)); ok {
			t.Fatalf("key k-%d resurrected after final delete", i)
		}
	}
}

func TestScheduleRepairDoesNotLeakNextProbe(t *testing.T) {
	ctx := t.Context()
	e, d, now := patrolFixture(t, "approval")
	view, err := e.Inspect(ctx, "agent", target)
	if err != nil || !view.Allowed {
		t.Fatal(view, err)
	}
	run := applyCommand(t, e, key(*now, "approve-leak-check"), repairInput(view))
	d.before = func() { e.Policy.(*repairGrant).deny = "deploy" }
	e.Tick(ctx)
	e.workers.Wait()

	e.mu.Lock()
	_, leaked := e.nextProbe[run.RunID]
	e.mu.Unlock()
	if leaked {
		t.Fatalf("completed repair run %s leaked entry in e.nextProbe", run.RunID)
	}
}

func TestApplyNotifyControlIsolateCrashIdempotency(t *testing.T) {
	ctx, now, db := t.Context(), origin, memory()
	e := managedEngine(t, db, &now)
	tgt := v.Target{Namespace: "production", App: "api"}
	route := v.Hash("webhook\x00https://hooks.example.test/v1")

	fixtureRecord(t, db, store.NotificationPolicies, "prod", v.NotificationPolicy{
		Targets:      v.NotificationTargets{Namespaces: []string{"production"}, Apps: []string{"*"}},
		Destinations: []v.NotificationDestination{{Name: "alerts", Type: "webhook", SecretRef: "sec-alerts"}},
	}, nil)
	e.NotificationSecrets = notification.StaticSecrets{
		"sec-alerts": {URL: "https://hooks.example.test/v1"},
	}

	var s v.TargetState
	if err := e.emit(ctx, tgt, &s.Feed, v.DeliveryEvent{Type: "operation.completed", RunID: "r1", Status: v.Completed}); err != nil {
		t.Fatal(err)
	}
	if err := e.emit(ctx, tgt, &s.Feed, v.DeliveryEvent{Type: "operation.completed", RunID: "r2", Status: v.Completed}); err != nil {
		t.Fatal(err)
	}
	ev1 := s.Feed.Tail[0]
	ndName := v.NotificationDeliveryName(tgt, "prod", "alerts")
	fixtureRecord(t, db, store.NotificationDeliveries, ndName,
		v.NotificationDeliverySpec{Target: tgt, Policy: "prod", Destination: "alerts"},
		v.NotificationDeliveryStatus{
			Provider:  "webhook",
			Route:     route,
			Standard:  v.WebhookState{Delivery: v.EventDelivery{Ack: 0, Attempts: 2, LastError: "HTTP_503"}, Pending: 2},
			Incidents: v.WebhookState{Delivery: v.EventDelivery{Ack: s.Feed.Sequence}},
		},
	)

	// Simulate crash AFTER applyNotifyControl updated NotificationDelivery, BEFORE persisting Targets.
	staleLog := clone(s.Feed)
	reqRow := v.Request{
		RunID: "ctrl-isolate-run-1",
		Command: v.Command{
			Kind: "notifyControl",
			Input: v.Input{
				Target: &tgt, Policy: "prod", Destination: "alerts",
				Mode: "isolate", EventID: ev1.ID, Reason: "unblock queue",
			},
		},
	}
	firstLog := clone(staleLog)
	if err := e.applyNotifyControl(ctx, tgt, &firstLog, reqRow); err != nil {
		t.Fatalf("first isolate failed: %v", err)
	}

	// Retry on recovery with the stale target log (as if Targets.Update had not been persisted before crash).
	retryLog := clone(staleLog)
	if err := e.applyNotifyControl(ctx, tgt, &retryLog, reqRow); err != nil {
		t.Fatalf("crash-recovery retry of isolate failed: %v", err)
	}

	ndRow, err := db.Get(ctx, store.NotificationDeliveries, ndName)
	if err != nil {
		t.Fatal(err)
	}
	nd := decStat[v.NotificationDeliveryStatus](ndRow)
	if nd.Standard.DeadCount != 1 || nd.Standard.Delivery.Ack != ev1.Sequence {
		t.Fatalf("duplicate or drifted dead letter on crash retry: deadCount=%d ack=%d", nd.Standard.DeadCount, nd.Standard.Delivery.Ack)
	}
	if pi := policyPinIdx(retryLog.PolicyPins, "prod/alerts"); pi < 0 || retryLog.PolicyPins[pi].Ack != ev1.Sequence || retryLog.PolicyPins[pi].Pending != 1 {
		t.Fatalf("policy pin not resynced on crash retry: %+v", retryLog.PolicyPins)
	}
}

func TestNotificationStatusExplainBoundedArchiveReadsAndNameCheck(t *testing.T) {
	ctx, now := t.Context(), origin
	rawDB := memory()
	db := &countingStore{Store: rawDB}
	e := managedEngine(t, db, &now)
	tgt := v.Target{Namespace: "production", App: "api"}
	route := v.Hash("webhook\x00https://hooks.example.test/v1")

	fixtureRecord(t, rawDB, store.NotificationPolicies, "prod", v.NotificationPolicy{
		Targets:      v.NotificationTargets{Namespaces: []string{"production"}, Apps: []string{"*"}},
		Destinations: []v.NotificationDestination{{Name: "alerts", Type: "webhook", SecretRef: "sec-alerts"}},
	}, nil)
	e.NotificationSecrets = notification.StaticSecrets{
		"sec-alerts": {URL: "https://hooks.example.test/v1"},
	}

	// Build 10 archived dead-letter pages (10 * pageEntries = 320 dead events) + 8 delivered events in the target feed.
	var s v.TargetState
	var q v.WebhookState
	var deadIDs, deliveredIDs []string
	for i := range 10*pageEntries + 8 {
		runID := "other-run"
		if i >= 7*pageEntries && i < 7*pageEntries+10 || i >= 10*pageEntries {
			runID = "target-run"
		}
		if err := e.emit(ctx, tgt, &s.Feed, v.DeliveryEvent{
			Type: "operation.completed", RunID: runID, Status: v.Completed,
		}); err != nil {
			t.Fatal(err)
		}
	}
	idx := 0
	if err := e.visitEvents(ctx, tgt, &s.Feed, 0, func(ev v.DeliveryEvent) bool {
		if idx < 10*pageEntries {
			if err := e.quarantine(ctx, tgt, &q, v.DeadLetter{
				Event: ev, Attempts: 3, Error: "HTTP_503", FailedAt: now,
			}); err != nil {
				t.Fatal(err)
			}
			if ev.RunID == "target-run" {
				deadIDs = append(deadIDs, ev.ID)
			}
		} else if ev.RunID == "target-run" {
			deliveredIDs = append(deliveredIDs, ev.ID)
		}
		idx++
		return true
	}); err != nil {
		t.Fatal(err)
	}
	q.Delivery.Ack = s.Feed.Sequence
	fixtureRecord(t, rawDB, store.Targets, tgt.ID(), tgt, s)

	ndName := v.NotificationDeliveryName(tgt, "prod", "alerts")
	fixtureRecord(t, rawDB, store.NotificationDeliveries, ndName,
		v.NotificationDeliverySpec{Target: tgt, Policy: "prod", Destination: "alerts"},
		v.NotificationDeliveryStatus{Provider: "webhook", Route: route, Standard: q},
	)
	// Insert a spoofed NotificationDelivery with a wrong CRD name; NotificationStatus MUST ignore it.
	fixtureRecord(t, rawDB, store.NotificationDeliveries, "spoofed-nd-name",
		v.NotificationDeliverySpec{Target: tgt, Policy: "spoof", Destination: "evil"},
		v.NotificationDeliveryStatus{Provider: "webhook", Route: route},
	)

	// Measure archive reads ONLY during NotificationStatus explain for target-run.
	db.archiveGets.Store(0)
	out, err := e.NotificationStatus(ctx, "agent", tgt, "", "", "standard", "target-run", "", "", 10)
	if err != nil {
		t.Fatal(err)
	}
	dests := out["destinations"].([]M)
	if len(dests) != 1 || dests[0]["policy"] != "prod" {
		t.Fatalf("spoofed NotificationDelivery was not ignored: %+v", dests)
	}
	events := out["events"].([]M)
	gotDead, gotDelivered := 0, 0
	for _, evM := range events {
		id := evM["eventId"].(string)
		deliv := evM["deliveries"].([]M)[0]
		switch {
		case slices.Contains(deadIDs, id):
			if deliv["state"] != "dead_lettered" {
				t.Fatalf("event %s state=%v want dead_lettered", id, deliv["state"])
			}
			gotDead++
		case slices.Contains(deliveredIDs, id):
			if deliv["state"] != "delivered" {
				t.Fatalf("event %s state=%v want delivered", id, deliv["state"])
			}
			gotDelivered++
		}
	}
	if gotDead != len(deadIDs) || gotDelivered != len(deliveredIDs) {
		t.Fatalf("explain missed events: gotDead=%d/%d gotDelivered=%d/%d", gotDead, len(deadIDs), gotDelivered, len(deliveredIDs))
	}
	// Total archive GETs should be bounded: event feed pages (<=11) + dead page 0 for status listing (1) + dead page 7 cached once (1) = <= 16.
	// Before the fix, 18 events × 10 dead pages = ~180 redundant dead-page GETs!
	if gets := db.archiveGets.Load(); gets > 20 {
		t.Fatalf("NotificationStatus explain amplified archive reads: %d gets (expected <= 20)", gets)
	}
}

func TestCompactNotificationDeliveryChecksLeadershipAndTargetSnapshot(t *testing.T) {
	ctx, now, db := t.Context(), origin, memory()
	e := managedEngine(t, db, &now)
	tgt := v.Target{Namespace: "production", App: "api"}
	ndName := v.NotificationDeliveryName(tgt, "retired-pol", "alerts")

	fixtureRecord(t, db, store.Targets, tgt.ID(), tgt, v.TargetState{
		Feed: v.EventLog{Sequence: 5},
	})
	fixtureRecord(t, db, store.NotificationDeliveries, ndName,
		v.NotificationDeliverySpec{Target: tgt, Policy: "retired-pol", Destination: "alerts"},
		v.NotificationDeliveryStatus{
			Provider:  "webhook",
			Standard:  v.WebhookState{Delivery: v.EventDelivery{Ack: 5}},
			Incidents: v.WebhookState{Delivery: v.EventDelivery{Ack: 5}},
		},
	)

	// 1. When leadership is lost, Compact MUST refuse to delete the retired NotificationDelivery.
	e.CheckLeader = func(context.Context) error { return errors.New("lease lost") }
	if err := e.Compact(ctx); err == nil {
		t.Fatal("expected Compact to fail when leadership is lost")
	}
	if _, err := db.Get(ctx, store.NotificationDeliveries, ndName); err != nil {
		t.Fatalf("Compact deleted NotificationDelivery after losing leadership: %v", err)
	}

	// 2. When leadership is intact, Compact prunes the retired empty NotificationDelivery cleanly.
	e.CheckLeader = func(context.Context) error { return nil }
	if err := e.Compact(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Get(ctx, store.NotificationDeliveries, ndName); !errors.Is(err, store.NotFound) {
		t.Fatalf("expected retired empty NotificationDelivery to be pruned under valid leadership, got err=%v", err)
	}
}
