package controller

import (
	"context"
	"testing"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/policy"
	"agentcd/internal/store"
)

type scopedInbox struct{}

func (scopedInbox) Check(_ context.Context, who string, t v.Target, a v.Action) (policy.Grant, error) {
	if who == "viewer" || t.App == "private" && who != "backup" || a.Type == "replace" || who == "reviewer" && a.Type == "coordinate" {
		return policy.Grant{}, v.Err(403, "FORBIDDEN", "denied")
	}
	return policy.Grant{Version: "1"}, nil
}

func TestGlobalInboxReconcilesExpiredSubscriberAndIsolatesConsumers(t *testing.T) {
	now, db, ctx := origin, memory(), t.Context()
	e := managedEngine(t, db, &now)
	e.Policy = scopedInbox{}
	for i, app := range []string{"alpha", "beta", "private"} {
		x := v.Target{Namespace: "shop", App: app}
		var s v.TargetState
		if i == 0 {
			s.Feed.Floor, s.Feed.Sequence, s.Feed.Webhook.Delivery.Ack, s.Feed.Incidents.Delivery.Ack = 128, 128, 128, 128
			s.Feed.FloorID = "128.expired"
			s.Feed.Subscriptions = []v.Subscription{{Subject: "agent", Name: "only", Types: []string{"release.completed"}, Ack: 67}}
		}
		for range 10 {
			if err := e.emit(ctx, x, &s.Feed, v.DeliveryEvent{Type: "application.drift"}); err != nil {
				t.Fatal(err)
			}
		}
		fixtureRecord(t, db, store.Targets, x.ID(), x, s)
	}
	read := func(who, name, after string, n int) ([]map[string]any, string) {
		t.Helper()
		data, err := e.Inbox(ctx, who, name, after, n, 0)
		if err != nil {
			t.Fatal(err)
		}
		next, _ := data["next"].(string)
		return data["items"].([]map[string]any), next
	}
	if rows, _ := read("viewer", "", "", 10); len(rows) > 0 {
		t.Fatal("unauthorized consumer", rows)
	}
	rows, next := read("agent", "", "", 1)
	if len(rows) != 1 || next != "shop.alpha" || len(rows[0]["events"].([]v.DeliveryEvent)) != inboxBatch {
		t.Fatal(rows, next)
	}
	if page, next := read("agent", "", next, 10); len(page) != 1 || next != "" || page[0]["target"].(v.Target).App != "beta" {
		t.Fatal(page, next)
	}
	x := rows[0]["target"].(v.Target)
	cmd := v.Command{Kind: "inboxAck", Input: v.Input{Target: &x, Cursor: rows[0]["cursor"].(string)}}
	_, err := e.Submit(ctx, "agent", key(now, "missing-gap"), cmd)
	checkError(t, err, "RECONCILIATION_REQUIRED")
	cmd.Input.ReconcileDigest = rows[0]["reconcileDigest"].(string)
	applyCommand(t, e, key(now, "ok"), cmd)
	e = managedEngine(t, db, &now)
	e.Policy = scopedInbox{}
	page, _ := read("agent", "", "", 10)
	if len(page) != 2 || len(page[0]["events"].([]v.DeliveryEvent)) != 2 || page[0]["acknowledged"] != int64(136) {
		t.Fatal(page)
	}
	if other, _ := read("backup", "", "", 10); len(other) != 3 || other[0]["acknowledged"] != int64(0) {
		t.Fatal(other)
	}
	filtered, _ := read("agent", "only", "", 10)
	if len(filtered) != 1 || len(filtered[0]["events"].([]v.DeliveryEvent)) != 0 || filtered[0]["reconciliation"].(map[string]any)["missed"] != int64(61) {
		t.Fatal(filtered)
	}
	cmd.Input.Subscription, cmd.Input.Cursor, cmd.Input.ReconcileDigest = "only", filtered[0]["cursor"].(string), filtered[0]["reconcileDigest"].(string)
	_, err = e.Submit(ctx, "agent", key(now, "skip-gap"), v.Command{Kind: "inboxAck", Input: v.Input{Target: &x, Subscription: "only", Cursor: cmd.Input.Cursor}})
	checkError(t, err, "RECONCILIATION_REQUIRED")
	applyCommand(t, e, key(now, "recover-filtered"), cmd)
	if p, _ := read("agent", "only", "", 10); len(p) != 0 {
		t.Fatal(p)
	}
	applyCommand(t, e, key(now, "retire-inbox"), v.Command{Kind: "unsubscribe", Input: v.Input{Target: &x, Subscription: inboxName}})
	if p, _ := read("agent", "", "", 1); len(p) != 1 || p[0]["acknowledged"] != int64(0) || p[0]["reconciliation"] == nil {
		t.Fatal("default checkpoint was not released", p)
	}
}

func coordinateCommand(r v.Response, mode string) v.Command {
	return v.Command{Kind: "coordinate", Input: v.Input{RunID: r.RunID, Epoch: r.Epoch, BaseRevision: r.Revision, Mode: mode, Reason: "rotate operator"}}
}

func TestAssignmentExpiresWhileCheckingRecipient(t *testing.T) {
	for _, mode := range []string{"accept", "renew", "offer"} {
		t.Run(mode, func(t *testing.T) {
			now, ctx := origin, t.Context()
			e := testEngine(t, memory(), &driver{}, &now)
			r := applyCommand(t, e, key(now, "run"), once(v.Action{Type: "decision"}))
			ticks(t, e, 1)
			claim := coordinateCommand(r, "claim")
			claim.Input.LeaseSeconds = 5
			r = applyCommand(t, e, key(now, "claim"), claim)
			offer := coordinateCommand(r, "offer")
			offer.Input.Assignee = "backup"
			actor, checked := "agent", "backup"
			if mode == "accept" {
				r = applyCommand(t, e, key(now, "invite"), offer)
				actor = "backup"
			} else if mode == "renew" {
				checked = "agent"
			}
			cmd := coordinateCommand(r, mode)
			if mode == "offer" {
				cmd = offer
			}
			now = now.Add(4 * time.Second)
			e.Policy = &delayedGrant{Access: e.Policy, actor: checked, action: "takeover",
				advance: func() { now = now.Add(time.Second) }}
			_, err := e.Submit(ctx, actor, key(now, "too-late"), cmd)
			checkError(t, err, "ASSIGNMENT_CHANGED")
			ticks(t, e, 1)
			latest, err := e.Run(ctx, "agent", r.RunID)
			if err != nil || latest.Run.Control.Holder != "agent" || latest.Run.Control.Assignment.Status != "Expired" {
				t.Fatal("late command changed the assignee", err, latest)
			}
		})
	}
}

func TestCooperativeHandoffExpiryAndGateFencing(t *testing.T) {
	ctx, now, db := t.Context(), origin, memory()
	e := managedEngine(t, db, &now)
	e.Policy = scopedInbox{}
	cmd := once(v.Action{Type: "decision"})
	cmd.Input.Timeout = 3600
	r := applyCommand(t, e, key(now, "gate"), cmd)
	ticks(t, e, 1)
	diagnose, err := e.Diagnose(ctx, "backup", target)
	if err != nil || len(diagnose["run"].(map[string]any)["waiting"].([]attemptFact)) != 1 {
		t.Fatal(err, diagnose)
	}
	claim := coordinateCommand(r, "claim")
	a := applyCommand(t, e, key(now, "mine"), claim)
	deadline := *a.Run.Steps[0].Deadline
	_, err = e.Submit(ctx, "backup", key(now, "collision"), claim)
	checkError(t, err, "CONTROL_CHANGED")
	_, err = e.Submit(ctx, "backup", key(now, "locked"), ctrl(a, "takeover"))
	checkError(t, err, "FORBIDDEN")
	offer := coordinateCommand(a, "offer")
	offer.Input.Assignee = "reviewer"
	_, err = e.Submit(ctx, "agent", key(now, "bad"), offer)
	checkError(t, err, "ASSIGNEE_INELIGIBLE")
	offer.Input.Assignee = "backup"
	b := applyCommand(t, e, key(now, "offer"), offer)
	e = managedEngine(t, db, &now)
	e.Policy = scopedInbox{}
	accept := coordinateCommand(b, "accept")
	accept.Input.LeaseSeconds = 9
	c, err := e.Submit(ctx, "backup", key(now, "accept"), accept)
	if err != nil || c.Run.Control.Holder != "backup" || c.Run.Subject != "agent" || !deadline.Equal(*c.Run.Steps[0].Deadline) {
		t.Fatal("handoff changed gate identity", c, err)
	}
	_, err = e.Submit(ctx, "agent", key(now, "owner"), ctrl(c, "pause"))
	checkError(t, err, "ASSIGNMENT_CHANGED")
	now = now.Add(10 * time.Second)
	ticks(t, e, 1)
	d, err := e.Run(ctx, "agent", r.RunID)
	if err != nil || d.Run.Control.Assignment.Status != "Expired" || d.Epoch == c.Epoch {
		t.Fatal(err, d)
	}
	held := applyCommand(t, e, key(now, "reclaim"), coordinateCommand(d, "claim"))
	applyCommand(t, e, key(now, "decide"), v.Command{Kind: "decide", Input: v.Input{RunID: r.RunID, Epoch: held.Epoch, BaseRevision: r.Revision, StepID: "operation", Iteration: 1, Decision: "continue"}})
	ticks(t, e, 1)
	done, err := e.Run(ctx, "backup", r.RunID)
	if err != nil || done.RunState != v.Completed || len(done.Run.Steps) != 1 {
		t.Fatal(err, done)
	}
}

func TestPendingWorkPagesSurviveAcknowledgementAndRespectGrants(t *testing.T) {
	now, db, ctx := origin, memory(), t.Context()
	e := managedEngine(t, db, &now)
	e.Policy = scopedInbox{}
	for _, app := range []string{"beta", "private", "alpha", "done"} {
		x := v.Target{Namespace: "shop", App: app}
		r := &v.Run{ID: "run-" + app, Target: x, State: v.Paused, Control: v.Control{Mode: v.Suspended}}
		if app == "done" {
			r.EndedAt = &now
			r.State = v.Completed
		}
		s := v.TargetState{Run: r}
		if err := e.emit(ctx, x, &s.Feed, v.DeliveryEvent{RunID: r.ID, Type: "run.intervention_required"}); err != nil {
			t.Fatal(err)
		}
		s.Feed.Subscriptions = []v.Subscription{{Subject: "agent", Name: inboxName, Ack: 1}}
		fixtureRecord(t, db, store.Targets, x.ID(), x, s)
		req := v.Request{ID: key(now, app), RunID: r.ID, Subject: "agent", Target: x, Received: now, Command: v.Command{Kind: "operation"}}
		fixtureRecord(t, db, store.Requests, v.RequestName(req.Subject, req.ID), req, v.RequestState{State: "Applied"})
	}
	var cursor string
	found := map[string]string{}
	for {
		p, err := e.ListView(ctx, "agent", store.Requests, cursor, 1, nil, "unresolved")
		if err != nil || len(p.Items) != 1 || found[p.Items[0].RunID] != "" {
			t.Fatalf("lost or duplicated an active request: %+v, %v", p, err)
		}
		found[p.Items[0].RunID] = p.Items[0].RunState
		if cursor = p.Next; cursor == "" {
			break
		}
	}
	if len(found) != 2 || found["run-alpha"] != v.Paused || found["run-beta"] != v.Paused {
		t.Fatal("fleet requests differed from the visible pending runs", found)
	}
	events, err := e.Inbox(ctx, "agent", "", "", 0, 0)
	if err != nil || len(events["items"].([]map[string]any)) != 0 {
		t.Fatal(events, err)
	}
	var after string
	for _, name := range []string{"alpha", "beta"} {
		page, err := e.Pending(ctx, "agent", nil, after, 1)
		if err != nil {
			t.Fatal(err)
		}
		items := page["items"].([]map[string]any)
		if len(items) != 1 || items[0]["target"].(v.Target).App != name || items[0]["cursor"] != nil || items[0]["pending"].([]v.PendingWork)[0].RunID != "run-"+name {
			t.Fatal(page)
		}
		after, _ = page["next"].(string)
	}
	if after != "" {
		t.Fatal("hidden or finished work leaked into next", after)
	}
	private := v.Target{Namespace: "shop", App: "private"}
	_, err = e.Pending(ctx, "agent", &private, "", 0)
	checkError(t, err, "FORBIDDEN")
	e.Policy = denyActions{"subscribe": true}
	_, err = e.Pending(ctx, "agent", &target, "", 0)
	checkError(t, err, "FORBIDDEN")
	page, err := e.Pending(ctx, "agent", nil, "", 0)
	if err != nil || len(page["items"].([]map[string]any)) != 0 {
		t.Fatal(page, err)
	}
}

func TestRepairRecoveryClearsAfterHealthyPatrol(t *testing.T) {
	now, db, ctx := origin, memory(), t.Context()
	e := managedEngine(t, db, &now)
	r := &v.Run{ID: "run-repair", Target: target, State: v.Failed, EndedAt: &now, Repair: &v.Repair{Preview: v.Inspection{PreviewDigest: "repair-digest"}}}
	s := v.TargetState{Run: r, FailedRepair: r.Repair.Preview.PreviewDigest}
	req := v.Request{ID: key(now, "repair"), RunID: r.ID, Subject: "agent", Target: target, Received: now, Command: v.Command{Kind: "repair"}}
	fixtureRecord(t, db, store.Requests, v.RequestName(req.Subject, req.ID), req, v.RequestState{State: "Applied"})
	fixtureRecord(t, db, store.Targets, target.ID(), target, s)
	for _, want := range []int{1, 0} {
		if work := e.pendingWork(&s); len(work) != want {
			t.Fatalf("repair work=%+v want=%d", work, want)
		}
		for _, scope := range []*v.Target{nil, &target} {
			page, err := e.ListView(ctx, "agent", store.Requests, "", 5, scope, "unresolved")
			if err != nil || len(page.Items) != want || want == 1 && page.Items[0].RunID != r.ID {
				t.Fatalf("repair requests=%+v want=%d err=%v", page, want, err)
			}
		}
		if want == 1 {
			head, err := db.Get(ctx, store.Targets, target.ID())
			if err != nil {
				t.Fatal(err)
			}
			s.FailedRepair = ""
			s.Inspection = &v.Inspection{Status: "Healthy"}
			if _, err = db.Update(ctx, store.Targets, head, s); err != nil {
				t.Fatal(err)
			}
		}
	}
}
