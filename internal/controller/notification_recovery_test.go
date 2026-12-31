package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/contract"
	"agentcd/internal/notification"
	"agentcd/internal/store"
)

func notificationPolicyFixture(t *testing.T, db store.Store, name string, count int, kinds ...string) {
	t.Helper()
	p := v.NotificationPolicy{Targets: v.NotificationTargets{
		Namespaces: []string{target.Namespace}, Apps: []string{target.App}, Kinds: kinds,
	}}
	for i := range count {
		p.Destinations = append(p.Destinations, v.NotificationDestination{
			Name: fmt.Sprintf("dest-%d", i), Type: "webhook", SecretRef: fmt.Sprintf("hook-%d", i),
		})
	}
	fixtureRecord(t, db, store.NotificationPolicies, name, p, nil)
}

func TestPolicyRotationWithFullBacklog(t *testing.T) {
	ctx, db, now := t.Context(), memory(), origin
	e := managedEngine(t, db, &now)
	notificationPolicyFixture(t, db, "old", notification.MaxDestinationsPerTarget)
	var s v.TargetState
	emit := func() string {
		t.Helper()
		if err := e.emit(ctx, target, &s.Feed, v.DeliveryEvent{Type: "release.completed"}); err != nil {
			t.Fatal(err)
		}
		return s.Feed.Tail[len(s.Feed.Tail)-1].ID
	}
	emit()
	old := s.Feed.Tail[0].Routes
	if len(old) != notification.MaxDestinationsPerTarget {
		t.Fatal(old)
	}
	row, err := db.Get(ctx, store.NotificationPolicies, "old")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Delete(ctx, store.NotificationPolicies, row); err != nil {
		t.Fatal(err)
	}
	notificationPolicyFixture(t, db, "new", 1)
	first := emit()
	fixtureRecord(t, db, store.Targets, target.ID(), target, s)

	// Start a fresh worker after the rotation. Retired destinations must still
	// isolate their queued events, and the new one must start at its first match.
	e = managedEngine(t, db, &now)
	status, err := e.NotificationStatus(ctx, "agent", target, "", "", "", "", "", "", 0)
	if err != nil {
		t.Fatal(err)
	}
	dests := status["destinations"].([]M)
	if len(dests) != len(old)+1 || slices.ContainsFunc(dests, func(d M) bool { return d["pending"] != int64(1) }) {
		t.Fatalf("backlog after rotation: %+v", dests)
	}
	var got []string
	e.NotificationSecrets = notification.StaticSecrets{"hook-0": {URL: "https://example.org/new"}}
	e.NotificationSinks = map[string]notification.Sink{"webhook": round2SinkFunc(func(_ context.Context, _ notification.ResolvedCreds, rc notification.RenderContext) notification.DeliveryResult {
		got = append(got, rc.Event.ID)
		return notification.DeliveryResult{}
	})}
	const key = "new/dest-0"
	drainPolicy(t, e, target, key, &now)
	for _, k := range old {
		drainPolicy(t, e, target, k, &now)
	}
	row, err = db.Get(ctx, store.Targets, target.ID())
	if err != nil {
		t.Fatal(err)
	}
	s = decStat[v.TargetState](row)
	second := emit()
	if _, err := db.Update(ctx, store.Targets, row, s); err != nil {
		t.Fatal(err)
	}
	drainPolicy(t, e, target, key, &now)
	if !slices.Equal(got, []string{first, second}) {
		t.Fatalf("received %v, want %s then %s", got, first, second)
	}
	for i := range old {
		r, err := db.Get(ctx, store.NotificationDeliveries, v.NotificationDeliveryName(target, "old", fmt.Sprintf("dest-%d", i)))
		if err != nil || decStat[v.NotificationDeliveryStatus](r).Standard.DeadCount != 1 {
			t.Fatalf("retired destination %d lost its backlog: %v", i, err)
		}
	}
}

type notificationReadFailure struct {
	store.Store
	kind, name string
}

func (s *notificationReadFailure) Get(ctx context.Context, kind, name string) (store.Record, error) {
	if s.kind == kind && (s.name == "" || s.name == name) {
		return store.Record{}, errors.New("transient read failure")
	}
	return s.Store.Get(ctx, kind, name)
}

func TestNotificationLookupFailureCannotChangeTargetKind(t *testing.T) {
	ctx, now := t.Context(), origin
	db := &notificationReadFailure{Store: memory()}
	e := managedEngine(t, db, &now)
	notificationPolicyFixture(t, db, "managed", 1, "managed")
	notificationPolicyFixture(t, db, "solo", 1, "standalone")
	var log v.EventLog
	for _, kind := range []string{store.Bundles, store.Applications} {
		if kind == store.Applications {
			fixtureRecord(t, db, store.Applications, applicationName(target), managedApp(), nil)
		}
		db.kind = kind
		if err := e.emit(ctx, target, &log, v.DeliveryEvent{Type: "release.completed"}); err == nil || !v.JSONEqual(log, v.EventLog{}) {
			t.Fatalf("lookup failure for %s changed event stream: %+v, %v", kind, log, err)
		}
		if _, err := e.NotificationPreview(ctx, "agent", target, ""); err == nil {
			t.Fatalf("preview ignored %s failure", kind)
		}
	}
	db.kind = ""
	if err := e.emit(ctx, target, &log, v.DeliveryEvent{Type: "release.completed"}); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(log.Tail[0].Routes, []string{"managed/dest-0"}) {
		t.Fatal(log.Tail)
	}
}

func TestNotificationDeadLetterHistory(t *testing.T) {
	ctx, now := t.Context(), origin
	db := &notificationReadFailure{Store: memory()}
	e := managedEngine(t, db, &now)
	app := managedApp()
	app.Retention = v.Retention{HistoryDays: 1, ArchiveDays: 1}
	fixtureRecord(t, db, store.Applications, applicationName(target), app, nil)
	notificationPolicyFixture(t, db, "ops", 1)
	var s v.TargetState
	var id string
	for i := range pageEntries {
		if err := e.emit(ctx, target, &s.Feed, v.DeliveryEvent{Type: "recovery.failed"}); err != nil {
			t.Fatal(err)
		}
		if i == 0 {
			id = s.Feed.Tail[0].ID
		}
	}
	fixtureRecord(t, db, store.Targets, target.ID(), target, s)
	drainPolicy(t, e, target, "ops/dest-0", &now)
	row, err := db.Get(ctx, store.NotificationDeliveries, v.NotificationDeliveryName(target, "ops", "dest-0"))
	if err != nil {
		t.Fatal(err)
	}
	nd := decStat[v.NotificationDeliveryStatus](row)
	if len(nd.Incidents.Pages) != 1 {
		t.Fatal(nd.Incidents)
	}
	// Explain an incident by ID while listing the standard lane.
	explain := func() (M, error) {
		out, err := e.NotificationStatus(ctx, "agent", target, "ops", "dest-0", "", "", id, "", 5)
		if err != nil {
			return nil, err
		}
		op, _ := contract.Lookup("notification_status")
		raw, err := json.Marshal(out)
		if err != nil {
			t.Fatal(err)
		}
		if err := op.ValidateReply(raw, contract.Args{Namespace: target.Namespace, App: target.App}, ""); err != nil {
			t.Fatalf("notification_status response: %v", err)
		}
		return out["events"].([]M)[0]["deliveries"].([]M)[0], nil
	}
	if d, err := explain(); err != nil || d["state"] != "dead_lettered" {
		t.Fatal(d, err)
	}
	db.kind, db.name = store.Archives, nd.Incidents.Pages[0].Name
	if d, err := explain(); err == nil {
		t.Fatalf("archive unavailable: %v", d)
	}
	db.kind = ""
	now = now.Add(48 * time.Hour)
	if err := e.Compact(ctx); err != nil {
		t.Fatal(err)
	}
	if d, err := explain(); err != nil || d["state"] != "unknown" {
		t.Fatalf("expired failure: %v %v", d, err)
	}
}

func TestNotificationMigrationPinsReceiverThroughRetry(t *testing.T) {
	ctx, db, now := t.Context(), memory(), origin
	e := managedEngine(t, db, &now)
	notificationPolicyFixture(t, db, "ops", 1)
	var s v.TargetState
	if err := e.emit(ctx, target, &s.Feed, v.DeliveryEvent{Type: "release.completed"}); err != nil {
		t.Fatal(err)
	}
	fixtureRecord(t, db, store.Targets, target.ID(), target, s)
	a, b, c := notification.ResolvedCreds{URL: "https://example.org/a"}, notification.ResolvedCreds{URL: "https://example.org/b"}, notification.ResolvedCreds{URL: "https://example.org/c"}
	var got []string
	e.NotificationSinks = map[string]notification.Sink{"webhook": round2SinkFunc(func(_ context.Context, c notification.ResolvedCreds, _ notification.RenderContext) notification.DeliveryResult {
		got = append(got, c.URL)
		if len(got) == 1 {
			return notification.DeliveryResult{FailureCode: "TEMPORARY"}
		}
		return notification.DeliveryResult{}
	})}
	const key = "ops/dest-0"
	e.NotificationSecrets = notification.StaticSecrets{"hook-0": a}
	if d, err := e.deliverPolicyEvent(ctx, target, key, standardLane); err != nil || d <= 0 {
		t.Fatal(d, err)
	}
	e.NotificationSecrets = notification.StaticSecrets{"hook-0": b}
	req := v.Request{RunID: "migrate", Command: v.Command{Kind: "notifyControl", Input: v.Input{Target: &target, Policy: "ops", Destination: "dest-0", Lane: "standard", Mode: "migrate", FromRoute: a.RouteFor("webhook"), ToRoute: b.RouteFor("webhook"), Reason: "rotate"}}}
	if err := e.applyNotifyControl(ctx, target, &s.Feed, req); err != nil {
		t.Fatal(err)
	}
	e.NotificationSecrets = notification.StaticSecrets{"hook-0": c}
	// A later incident may legitimately use C, without changing the receiver
	// confirmed for the pending standard event.
	row, err := db.Get(ctx, store.Targets, target.ID())
	if err != nil {
		t.Fatal(err)
	}
	s = decStat[v.TargetState](row)
	if err := e.emit(ctx, target, &s.Feed, v.DeliveryEvent{Type: "recovery.failed"}); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Update(ctx, store.Targets, row, s); err != nil {
		t.Fatal(err)
	}
	if _, err := e.deliverPolicyEvent(ctx, target, key, incidentLane); err != nil {
		t.Fatal(err)
	}
	report, err := e.NotificationStatus(ctx, "agent", target, "ops", "dest-0", "", "", s.Feed.Tail[0].ID, "", 1)
	if err != nil {
		t.Fatal(err)
	}
	if d := report["events"].([]M)[0]["deliveries"].([]M)[0]; d["state"] != "pending" || d["route"] != b.RouteFor("webhook") {
		t.Fatalf("migrating delivery: %v", d)
	}
	drainPolicy(t, e, target, key, &now)
	if !slices.Equal(got, []string{a.URL, c.URL}) {
		t.Fatalf("sent to unconfirmed receiver %v", got)
	}
	req.RunID = "replay"
	in := &req.Command.Input
	in.Mode, in.EventID, in.FromRoute, in.ToRoute = "replay", s.Feed.Tail[0].ID, b.RouteFor("webhook"), c.RouteFor("webhook")
	if err := e.applyNotifyControl(ctx, target, &s.Feed, req); err != nil {
		t.Fatal(err)
	}
	drainPolicy(t, e, target, key, &now)
	if !slices.Equal(got, []string{a.URL, c.URL, c.URL}) {
		t.Fatalf("explicit replay: %v", got)
	}
}
