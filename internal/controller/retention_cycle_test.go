//go:build integration

package controller

import (
	"fmt"
	"testing"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/store"
	"agentcd/internal/workflow"
)

// Compress the calendar only. Use the actual registry merge, page storage,
// change requests, leader recovery, retention scan and cursor APIs.
func TestLifecycleYear(t *testing.T) {
	const days, daily = 365, 10
	ctx, now, db := t.Context(), origin, memory()
	app := autoApp()
	fixtureRecord(t, db, store.Applications, applicationName(target), app, nil)
	e := managedEngine(t, db, &now)
	applyCommand(t, e, key(now, "new-reader"), subscribeCommand("subscribe", "slow", "latest"))
	limit := workflow.EffectiveRetention(app.Retention).KeepVersions
	eventIDs := map[string]bool{}
	versions := map[string]string{}
	cursor, warnings, restarts := "start", 0, 0
	for day := range days {
		now = now.AddDate(0, 0, 1)
		pins := map[string]string{}
		for i := range daily {
			n := day*daily + i
			pins[fmt.Sprintf("v%04d", n)] = fmt.Sprintf("sha256:%064x", n+1)
		}
		added, rejected, err := e.SyncArtifacts(ctx, target, *app.ArtifactSource, pins)
		if err != nil || rejected != 0 || added != daily {
			t.Fatalf("day %d: registered %d, rejected %d: %v", day+1, added, rejected, err)
		}
		page, err := e.targetBatch(ctx, "agent", target, "", cursor, 30, 0)
		if err != nil {
			t.Fatal(day, err)
		}
		for _, x := range page["events"].([]v.DeliveryEvent) {
			if x.Sequence != int64(len(eventIDs)+1) || eventIDs[x.ID] {
				t.Fatalf("day %d: duplicate or missing event %s", day+1, x.ID)
			}
			eventIDs[x.ID] = true
			switch x.Type {
			case "application.capacity_warning":
				warnings++
			case "artifact.registered":
				if x.Digest != pins[x.Version] || versions[x.Version] != "" {
					t.Fatal(day, x)
				}
				versions[x.Version] = x.Digest
			default:
				t.Fatal(x)
			}
		}
		cursor = page["cursor"].(string)
		_, state, err := e.target(ctx, target, false)
		total := (day + 1) * daily
		if err != nil || len(state.Catalog) != min(total, limit) || state.PinHistory.Count != max(0, total-limit) || len(versions) != total || cursor == "" {
			t.Fatalf("day %d: active=%d archived=%d events=%d: %v", day+1, len(state.Catalog), state.PinHistory.Count, len(versions), err)
		}
		if (day+1)%30 == 0 {
			if err = e.Collect(ctx); err != nil {
				t.Fatal(day, err)
			}
			if err = e.Compact(ctx); err != nil {
				t.Fatal(day, err)
			}
			e = managedEngine(t, db, &now)
			restarts++
		}
	}
	if warnings != 1 {
		t.Fatalf("received %d threshold crossing events", warnings)
	}
	if err := e.Compact(ctx); err != nil {
		t.Fatal(err)
	}
	e = managedEngine(t, db, &now)
	// A dormant subscription cannot block retention or quietly skip a gap.
	scoped, err := e.targetBatch(ctx, "agent", target, "slow", "", 100, 0)
	if err != nil || scoped["reconcileDigest"] == nil {
		t.Fatal("missing scoped reconciliation", err)
	}
	_, s, err := e.target(ctx, target, false)
	if err != nil || s.Feed.Floor == 0 || s.Feed.Sequence != int64(len(eventIDs)) {
		t.Fatal(err, s.Feed.Floor, s.Feed.Sequence)
	}
	replay, read := "start", int64(0)
	for {
		page, err := e.targetBatch(ctx, "agent", target, "slow", replay, 100, 0)
		if err != nil {
			t.Fatal(err)
		}
		for _, x := range page["events"].([]v.DeliveryEvent) {
			read++
			if x.Sequence != s.Feed.Floor+read || !eventIDs[x.ID] {
				t.Fatal("replay mismatch", x)
			}
		}
		if page["cursor"] == "" {
			break
		}
		replay = page["cursor"].(string)
	}
	if read < retainedEvents || read >= retainedEvents+pageEntries || replay != cursor {
		t.Fatal("bad replay window", read, replay, cursor)
	}
	inbox, err := e.Inbox(ctx, "agent", "slow", "", 10, 0)
	if err != nil {
		t.Fatal(err)
	}
	row := inbox["items"].([]map[string]any)[0]
	head := row["reconciliation"].(map[string]any)
	if head["missed"] != s.Feed.Floor || head["archivedIdentities"] != s.PinHistory.Count || head["availableVersions"] != len(s.Catalog) {
		t.Fatal("reconciliation catalog was inconsistent", head)
	}
	ack := v.Command{Kind: "inboxAck", Input: v.Input{Target: &target, Subscription: "slow", Cursor: row["cursor"].(string)}}
	_, err = e.Submit(ctx, "agent", key(now, "without-snapshot"), ack)
	checkError(t, err, "RECONCILIATION_REQUIRED")
	ack.Input.ReconcileDigest = row["reconcileDigest"].(string)
	applyCommand(t, e, key(now, "reconcile-snapshot"), ack)
	e = managedEngine(t, db, &now)
	restarts++
	continued, err := e.targetBatch(ctx, "agent", target, "slow", "", 1, 0)
	if err != nil || continued["acknowledged"] != s.Feed.Floor+inboxBatch {
		t.Fatal("lost checkpoint", err, continued)
	}
	t.Logf("reconciledGap=%d pageSize=%d durableAck=%d", s.Feed.Floor, inboxBatch, continued["acknowledged"])
	applyCommand(t, e, key(now, "resync"), subscribeCommand("inboxAck", "slow", replay))
	empty, err := e.targetBatch(ctx, "agent", target, "slow", "", 100, 0)
	if err != nil || empty["cursor"] != "" || empty["acknowledged"] != s.Feed.Sequence {
		t.Fatal(empty, err)
	}
	// Rechecking the oldest archived tags must never resurrect or remap them.
	added, rejected, err := e.SyncArtifacts(ctx, target, *app.ArtifactSource, map[string]string{"v0000": versions["v0000"], "v0001": versions["v0002"]})
	if err != nil || added != 0 || rejected != 1 {
		t.Fatal("rotated pin", added, rejected, err)
	}
	e = managedEngine(t, db, &now)
	_, after, err := e.target(ctx, target, false)
	if err != nil || after.Feed.Sequence != s.Feed.Sequence || after.PinHistory.Count != s.PinHistory.Count {
		t.Fatal("replay emitted a duplicate", err)
	}
	blocks, err := db.List(ctx, store.Archives)
	if err != nil || len(blocks) != len(after.Feed.Pages)+after.PinHistory.Count/pageEntries {
		t.Fatal("unreferenced pages after GC", err, len(blocks))
	}
	t.Logf("simulatedDays=%d versionsPerDay=%d accepted=%d active=%d archived=%d controllerRestarts=%d warnings=%d events=%d replayed=%d expired=%d stateBytes=%d immutablePages=%d",
		days, daily, len(versions), len(after.Catalog), after.PinHistory.Count, restarts+2, warnings, after.Feed.Sequence, read, after.Feed.Floor, v.Size(after), len(blocks))
}
