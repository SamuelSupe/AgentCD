package controller

import (
	"context"
	"sync"
	"testing"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/store"
)

func TestEngineStopsWithIdleDeliveryWorkers(t *testing.T) {
	e := New(memory(), allow{}, &driver{})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- e.Start(ctx) }()
	deadline := time.After(3 * time.Second)
	for !e.Ready.Load() {
		select {
		case err := <-done:
			t.Fatalf("engine stopped before readiness: %v", err)
		case <-deadline:
			t.Fatal("engine never became ready")
		case <-time.After(time.Millisecond):
		}
	}
	cancel()
	select {
	case err := <-done:
		if err != nil || e.Ready.Load() {
			t.Fatalf("shutdown returned %v, ready=%v", err, e.Ready.Load())
		}
	case <-time.After(3 * time.Second):
		t.Fatal("engine failed to stop after cancellation")
	}
}

func TestConcurrentSubmitAndReplayAfterRestart(t *testing.T) {
	now := origin
	db, d := memory(), &driver{}
	e := testEngine(t, db, d, &now)
	id := key(now, "same")
	cmd := once(v.Action{Type: "image", Name: "orders", Image: "example/orders:2"})
	results := make(chan v.Response, 10)
	var wg sync.WaitGroup
	for range 10 {
		wg.Go(func() {
			result, err := e.Submit(t.Context(), "agent", id, cmd)
			if err != nil {
				t.Error(err)
				return
			}
			results <- result
		})
	}
	wg.Wait()
	close(results)
	originals := 0
	run := ""
	for r := range results {
		if !r.Replayed {
			originals++
		}
		if run != "" && r.RunID != run {
			t.Fatal("duplicate run")
		}
		run = r.RunID
	}
	if originals != 1 {
		t.Fatalf("originals = %d", originals)
	}
	ticks(t, e, 3)
	restarted := testEngine(t, db, d, &now)
	after := applyCommand(t, restarted, id, cmd)
	if !after.Replayed || after.RunID != run || after.RunState != v.Completed || d.dispatches != 1 {
		t.Fatal("replay repeated dispatch or lost the original run")
	}
	_, err := restarted.Submit(t.Context(), "agent", id, once(v.Action{Type: "image", Name: "orders", Image: "example/orders:3"}))
	checkError(t, err, "REQUEST_ID_CONFLICT")
	_, err = restarted.Run(t.Context(), "unrelated", run)
	checkError(t, err, "FORBIDDEN")
	second := applyCommand(t, restarted, key(now, "next"), cmd)
	if second.RunID == run {
		t.Fatal("explicit new intent reused an old record")
	}
	ticks(t, restarted, 3)
	if d.dispatches != 2 {
		t.Fatal("new intent not dispatched")
	}
	archived := applyCommand(t, restarted, id, cmd)
	if archived.RunID != run || archived.RunState != v.Completed {
		t.Fatal("replay lost archived run")
	}
}

func TestRestoreRejectsMissingReceiptsFromFastClients(t *testing.T) {
	now := origin
	db, d := memory(), &driver{}
	e := testEngine(t, db, d, &now)
	// A saved command might itself carry a future timestamp.
	cmd := once(v.Action{Type: "decision"})
	saved := applyCommand(t, e, key(now.Add(4*time.Minute), "saved"), cmd)
	e.RestoreFloor = now
	if err := e.Collect(t.Context()); err != nil {
		t.Fatal(err)
	}
	now = now.Add(time.Second)
	tag := e.RequestIDTag()
	if tag == "" {
		t.Fatal("no fresh ID tag after restore")
	}
	e = testEngine(t, db, d, &now)
	if tag != e.RequestIDTag() || !applyCommand(t, e, saved.RequestID, cmd).Replayed {
		t.Fatal("restore boundary or saved receipt lost after restart")
	}
	if _, err := e.validNewID(t.Context(), key(now, tag+"fresh"), now); err != nil {
		t.Fatal("blocked a fresh decision", err)
	}
	lost := key(origin.Add(maxIDSkew), "lost")
	for _, now = range []time.Time{now, origin.Add(15 * time.Minute)} {
		_, err := e.Submit(t.Context(), "agent", lost, cmd)
		checkError(t, err, "REQUEST_ID_EXPIRED")
		_, err = e.Request(t.Context(), "agent", lost)
		checkError(t, err, "REQUEST_ID_EXPIRED")
	}
	if e.RequestIDTag() != "" {
		t.Fatal("unnecessary tag after clock overlap")
	}
	if _, err := e.validNewID(t.Context(), key(now, "fresh"), now); err != nil {
		t.Fatal(err)
	}
}

func TestRequestRetention(t *testing.T) {
	now := origin
	db, d := memory(), &driver{}
	e := testEngine(t, db, d, &now)
	action := once(v.Action{Type: "observe", Name: "orders"})
	id := key(now, "finished")
	r := applyCommand(t, e, id, action)
	ticks(t, e, 3)
	active := applyCommand(t, e, key(now, "active"), once(v.Action{Type: "decision"}))
	ticks(t, e, 1)
	now = origin.Add(30*24*time.Hour - time.Millisecond)
	if _, err := e.validNewID(t.Context(), id, now); err != nil {
		t.Fatal(err)
	}
	if err := e.Collect(t.Context()); err != nil {
		t.Fatal(err)
	}
	if !applyCommand(t, e, id, action).Replayed {
		t.Fatal("early cleanup")
	}
	now = now.Add(time.Millisecond)
	if !applyCommand(t, e, id, action).Replayed {
		t.Fatal("existing record must be consulted before expiry")
	}
	_, err := e.validNewID(t.Context(), id, now)
	checkError(t, err, "REQUEST_ID_EXPIRED")
	now = now.Add(24 * time.Hour)
	if err = e.Collect(t.Context()); err != nil {
		t.Fatal(err)
	}
	e = testEngine(t, db, d, &now)
	e.Retention = 90 * 24 * time.Hour
	_, err = e.Submit(t.Context(), "agent", id, action)
	checkError(t, err, "REQUEST_ID_EXPIRED")
	if d.dispatches != 1 {
		t.Fatal("expired replay reached executor")
	}
	if _, err = e.Request(t.Context(), "agent", active.RequestID); err != nil {
		t.Fatal("active record removed:", err)
	}
	if _, err = e.Revision(t.Context(), "agent", r.RunID, 1); err != nil {
		t.Fatal("rollback version removed:", err)
	}
	now = origin.Add(2 * time.Hour)
	_, err = e.Submit(t.Context(), "agent", id, action)
	checkError(t, err, "REQUEST_ID_EXPIRED")
}

func TestShorterRetentionHonorsPromise(t *testing.T) {
	now := origin
	db := memory()
	e := testEngine(t, db, &driver{}, &now)
	r := applyCommand(t, e, key(now, "promise"), once(v.Action{Type: "observe", Name: "orders"}))
	ticks(t, e, 3)
	now = origin.Add(2 * 24 * time.Hour)
	e.Retention = 24 * time.Hour
	if err := e.Collect(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := e.Request(t.Context(), "agent", r.RequestID); err != nil {
		t.Fatal("shortening retention broke an existing commitment:", err)
	}
}

func TestUnknownAndDrainingCommandsSurviveSweep(t *testing.T) {
	now := origin
	db, d := memory(), &driver{unknown: true}
	e := testEngine(t, db, d, &now)
	initial := applyCommand(t, e, key(now, "write"), once(v.Action{Type: "restart", Name: "orders"}))
	ticks(t, e, 2)
	events, err := e.eventPage(t.Context(), "agent", target, "", "", 10)
	if err != nil {
		t.Fatal(err)
	}
	emitted := events["events"].([]v.DeliveryEvent)
	var operation string
	for _, event := range emitted {
		if event.Type == "operation.resolution_required" {
			if operation != "" || event.OperationID == "" || event.RunID != initial.RunID {
				t.Fatalf("bad resolution event: %+v", emitted)
			}
			operation = event.OperationID
		}
	}
	if operation == "" {
		t.Fatalf("missing resolution event: %+v", emitted)
	}
	applyCommand(t, e, key(now, "ack"), v.Command{Kind: "inboxAck", Input: v.Input{Target: &target, Cursor: events["cursor"].(string)}})
	handoff := v.Command{Kind: "control", Input: v.Input{RunID: initial.RunID, BaseRevision: 1, Epoch: initial.Epoch, Control: "takeover"}}
	request := applyCommand(t, e, key(now, "handoff"), handoff)
	now = now.Add(31 * 24 * time.Hour)
	if err := e.Collect(t.Context()); err != nil {
		t.Fatal(err)
	}
	e = testEngine(t, db, d, &now)
	ticks(t, e, 2)
	for _, scope := range []*v.Target{nil, &target} {
		page, err := e.Pending(t.Context(), "agent", scope, "", 1)
		if err != nil {
			t.Fatal(err)
		}
		items := page["items"].([]map[string]any)
		if len(items) != 1 {
			t.Fatal("lost acknowledged outstanding task", page)
		}
		pending := items[0]["pending"].([]v.PendingWork)
		if len(pending) != 1 || pending[0].Type != "resolution" || pending[0].OperationID != operation || pending[0].RunID != initial.RunID {
			t.Fatal(pending)
		}
	}
	for _, view := range []string{"unresolved", "recent"} {
		seen := map[string]bool{}
		for cursor := ""; ; {
			page, err := e.ListView(t.Context(), "agent", store.Requests, cursor, 1, &target, view)
			if err != nil || len(page.Items) != 1 || seen[page.Items[0].RequestID] || page.Items[0].Kind == "" || page.Items[0].Digest == "" {
				t.Fatalf("view=%s page=%+v err=%v", view, page, err)
			}
			seen[page.Items[0].RequestID] = true
			cursor = page.Next
			if cursor == "" {
				break
			}
		}
		if len(seen) != 2 || !seen[initial.RequestID] || !seen[request.RequestID] {
			t.Fatalf("incomplete request recovery %v", seen)
		}
		other, err := e.ListView(t.Context(), "backup", store.Requests, "", 10, nil, view)
		if err != nil || len(other.Items) != 0 {
			t.Fatal("cross-identity request visibility", other, err)
		}
	}
	for _, id := range []string{initial.RequestID, request.RequestID} {
		out, err := e.Request(t.Context(), "agent", id)
		if err != nil || out.Run.Control.Mode != v.Draining || len(out.Blockers) != 1 {
			t.Fatalf("lost blocker or receipt: %v %#v", err, out)
		}
	}
	if d.dispatches != 1 {
		t.Fatal("unknown operation was repeated")
	}
}

func TestInvalidRequestsNeverReachStorage(t *testing.T) {
	now := origin
	db := memory()
	e := testEngine(t, db, &driver{}, &now)
	c := once(v.Action{Type: "observe", Name: "orders"})
	for id, code := range map[string]string{"": "REQUEST_ID_REQUIRED", "wrong": "REQUEST_ID_INVALID",
		key(now.Add(301*time.Second), "future"): "REQUEST_ID_INVALID", key(now.Add(-30*24*time.Hour), "old"): "REQUEST_ID_EXPIRED"} {
		_, err := e.Submit(t.Context(), "agent", id, c)
		checkError(t, err, code)
	}
	_, err := e.Submit(t.Context(), "other", key(now, "denied"), c)
	checkError(t, err, "FORBIDDEN")
	rows, _ := db.List(t.Context(), store.Requests)
	if len(rows) != 0 {
		t.Fatal("unadmitted input was persisted")
	}
}
