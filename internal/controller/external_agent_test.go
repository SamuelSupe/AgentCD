package controller

import (
	"context"
	"strings"
	"testing"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/store"
)

func TestManagedTaskSurvivesNewSessionAndRequiresExternalDecision(t *testing.T) {
	now, ctx, db := origin, t.Context(), memory()
	app := managedApp()
	app.Strategy, app.Route, app.Percentages, app.Risk.MaxStepPercent = "blueGreen", nil, nil, 100
	fixtureRecord(t, db, store.Applications, applicationName(target), app, nil)
	e := managedEngine(t, db, &now)
	preview, err := e.ReleasePlan(ctx, "agent", target, "v1")
	if err != nil || !preview.Allowed {
		t.Fatal(err, preview.Findings)
	}
	task := "ci/orders:2026-12-28.1"
	submit := v.Command{Kind: "release", Input: v.Input{Target: &target, ExternalTaskID: task, PreviewDigest: preview.PreviewDigest, ReleaseVersion: "v1"}}
	id := key(now, "task")
	start := applyCommand(t, e, id, submit)
	ticks(t, e, 16)
	e = managedEngine(t, db, &now)
	page, err := e.ListByTask(ctx, "agent", store.Requests, "", 1, nil, "unresolved", task)
	if err != nil || len(page.Items) != 1 || page.Items[0].RunID != start.RunID || page.Items[0].ExternalTaskID != task {
		t.Fatal(err, page)
	}
	hidden, err := e.ListByTask(ctx, "backup", store.Requests, "", 1, nil, "recent", task)
	if err != nil || len(hidden.Items) != 0 {
		t.Fatal("cross-identity command visible", err, hidden)
	}
	old := cursor(start.Run)
	current, err := e.WaitContext(ctx, "agent", start.RunID, "", old, time.Second, "action")
	if err != nil || current["reason"] != "decision" || current["changed"] != true || current["externalTaskId"] != task || current["stage"] != "bootstrap" || current["configuredTrafficPercent"] != 100 || current["stageReadyAt"] == nil || current["routeAcceptedAt"] != nil {
		t.Fatal(err, current)
	}
	idle, err := e.WaitContext(ctx, "agent", start.RunID, "full", current["cursor"].(string), time.Millisecond, "change")
	if err != nil || idle["timedOut"] != true || idle["changed"] != false || idle["cursor"] != current["cursor"] || idle["run"].(*v.Run).State != v.WaitingDecision {
		t.Fatal(err, idle)
	}
	if *current["decisionDeadline"].(*time.Time) != *idle["decisionDeadline"].(*time.Time) {
		t.Fatal("waiting moved a deadline")
	}
	reply := v.Command{Kind: "decide", Input: v.Input{RunID: start.RunID, StepID: "review100", Iteration: 1, BaseRevision: start.Revision, Epoch: start.Epoch, Decision: "continue"}}
	_, err = e.Submit(ctx, "agent", key(now, "no-verdict"), reply)
	checkError(t, err, "EVIDENCE_REQUIRED")
	reply.Input.BusinessVerdict = "Passed"
	if _, err = e.Submit(ctx, "agent", key(now, "no-ref"), reply); err == nil {
		t.Fatal("accepted verdict without external references")
	}
	reply.Input.Reason = "Independent review complete"
	reply.Input.EvidenceRefs = []string{"ticket/abc-123", "report/summary"}
	now = now.Add(4 * time.Second)
	finished := applyCommand(t, e, key(now, "accepted"), reply)
	if finished.ExternalTaskID != task {
		t.Fatal("decision lost its task")
	}
	ticks(t, e, 3)
	final, err := e.WaitContext(ctx, "agent", start.RunID, "full", idle["cursor"].(string), time.Second, "finished")
	if err != nil || final["reason"] != "finished" {
		t.Fatal(err, final)
	}
	o := final["outcome"].(v.DeliveryOutcome)
	if o.BusinessVerdict != "Passed" || o.VerdictSource != "ExternalAgent" || o.ResourceVerification != "Passed" || o.DeliveryOutcome != "Promoted" || o.DurationSeconds != 4 || o.ExternalTaskID != task {
		t.Fatal(o)
	}
	if rows := final["assessmentHistory"].([]map[string]any); len(rows) != 1 || rows[0]["evidenceRefs"].([]string)[1] != "report/summary" {
		t.Fatal(rows)
	}
	page, err = e.ListByTask(ctx, "agent", store.Requests, "", 10, nil, "recent", task)
	if err != nil || len(page.Items) < 2 || page.Items[0].RequestID != key(now, "accepted") {
		t.Fatal(err, page)
	}
	page, err = e.ListByTask(ctx, "agent", store.Requests, "", 10, nil, "unresolved", task)
	if err != nil || len(page.Items) != 0 {
		t.Fatal(err, page)
	}
	_, state, err := e.target(ctx, target, false)
	if err != nil || len(state.Feed.Tail) < 2 {
		t.Fatal(err, state.Feed)
	}
	for _, ev := range state.Feed.Tail {
		if ev.RunID == start.RunID && ev.ExternalTaskID != task {
			t.Fatal("event dropped correlation", ev)
		}
	}
	if replay := applyCommand(t, e, id, submit); !replay.Replayed || replay.ExternalTaskID != task || replay.RunID != start.RunID {
		t.Fatal(replay)
	}
	submit.Input.ExternalTaskID = "another"
	if _, err = e.Submit(ctx, "agent", id, submit); err == nil {
		t.Fatal("changed task reused admission key")
	}
}

func TestAuthorizationDoesNotImplyBusinessVerdict(t *testing.T) {
	now, ctx, db := origin, t.Context(), memory()
	app := managedApp()
	app.Strategy, app.Route, app.Percentages, app.Risk.MaxStepPercent = "blueGreen", nil, nil, 100
	fixtureRecord(t, db, store.Applications, applicationName(target), app, nil)
	e := managedEngine(t, db, &now)
	p, err := e.ReleasePlan(ctx, "agent", target, "v1")
	if err != nil || !p.Allowed {
		t.Fatal(err, p.Findings)
	}
	start := applyCommand(t, e, key(now, "bootstrap"), v.Command{Kind: "release", Input: v.Input{Target: &target, ReleaseVersion: "v1", PreviewDigest: p.PreviewDigest}})
	ticks(t, e, 24)
	decision := v.Input{RunID: start.RunID, StepID: "review100", Iteration: 1, BaseRevision: start.Revision, Epoch: start.Epoch, Decision: "continue", Reason: "External reviewer authorizes the switch", EvidenceRefs: []string{"change:approval:123"}}
	applyCommand(t, e, key(now, "decision-only"), v.Command{Kind: "decide", Input: decision})
	ticks(t, e, 5)
	final, err := e.Context(ctx, "agent", start.RunID, "full")
	if err != nil {
		t.Fatal(err)
	}
	o := final["outcome"].(v.DeliveryOutcome)
	if o.DeliveryOutcome != "Promoted" || o.ResourceVerification != "Passed" || o.BusinessVerdict != "NotEvaluated" || o.VerdictSource != "" {
		t.Fatal(o)
	}
	r := final["run"].(*v.Run)
	gate := r.Steps[len(r.Steps)-1]
	if gate.StepID != "review100" || gate.DecidedBy != "agent" || gate.DecisionReason != decision.Reason || len(gate.EvidenceRefs) != 1 || gate.EvidenceRefs[0] != decision.EvidenceRefs[0] {
		t.Fatal("lost authorization", gate)
	}
}

func TestActionablePrioritiesPermissionsAndPageBoundary(t *testing.T) {
	now, ctx, db := origin, t.Context(), memory()
	e := managedEngine(t, db, &now)
	e.Policy = scopedInbox{}
	for _, name := range []string{"late", "private", "early", "ambiguous", "offered", "assigned"} {
		x := v.Target{Namespace: "shop", App: name}
		r := guardedRun(t, e, now)
		r.Target, r.ID, r.ExternalTaskID = x, "run-"+name, "orders/"+name
		if name == "late" {
			due := now.Add(time.Minute)
			r.Steps[2].Deadline = &due
		}
		if name == "ambiguous" {
			r.Steps[2].State = v.Unknown
			r.Control.Mode = v.Suspended
		}
		if name == "assigned" || name == "offered" {
			r.Control.Holder = "backup"
			r.Control.Assignment = &v.Assignment{Owner: "backup", Status: "Claimed", Until: now.Add(30 * time.Second)}
			if name == "offered" {
				r.Control.Assignment.Status, r.Control.Assignment.OfferedTo = "Offered", "agent"
			}
		}
		fixtureRecord(t, db, store.Targets, x.ID(), x, v.TargetState{Run: r})
	}
	var after string
	for _, exp := range []struct{ name, action string }{{"ambiguous", "resolve"}, {"offered", "accept"}, {"early", "decide"}, {"late", "decide"}} {
		p, err := e.Actionable(ctx, "agent", nil, after, 1, 0)
		if err != nil {
			t.Fatal(err)
		}
		items := p["items"].([]map[string]any)
		if len(items) != 1 || items[0]["target"].(v.Target).App != exp.name || items[0]["cursor"] != nil {
			t.Fatal(exp, p)
		}
		work := items[0]["pending"].([]v.PendingWork)
		if len(work) != 1 || work[0].Action != exp.action || work[0].ExternalTaskID != "orders/"+exp.name {
			t.Fatal(work)
		}
		if exp.action == "accept" && work[0].RequiresRole != "collaboration" {
			t.Fatal(work)
		}
		after, _ = p["next"].(string)
	}
	if after != "" {
		t.Fatal("unexpected extra page", after)
	}
	_, err := e.Actionable(ctx, "agent", nil, "shop.early", 1, 0)
	checkError(t, err, "INVALID_PAGE")
	_, err = e.Actionable(ctx, "viewer", &target, "", 1, 0)
	checkError(t, err, "FORBIDDEN")
}

func TestWaitContextRechecksAccessOnWake(t *testing.T) {
	now, ctx := origin, t.Context()
	e := testEngine(t, memory(), &driver{}, &now)
	start := applyCommand(t, e, key(now, "wake"), once(v.Action{Type: "decision"}))
	auth := &revocableRead{checked: make(chan struct{}, 1)}
	e.Policy = auth
	done := make(chan error, 1)
	go func() {
		_, err := e.WaitContext(ctx, "backup", start.RunID, "", cursor(start.Run), 5*time.Second, "action")
		done <- err
	}()
	select {
	case <-auth.checked:
	case <-time.After(time.Second):
		t.Fatal("wait never started")
	}
	auth.denied.Store(true)
	ticks(t, e, 2)
	select {
	case err := <-done:
		checkError(t, err, "FORBIDDEN")
	case <-time.After(time.Second):
		t.Fatal("missed wakeup")
	}
}

type unavailableGate struct{ *appDriver }

func (d unavailableGate) VerifyGate(context.Context, *v.Run) error {
	return v.Err(409, "NOT_READY", "readiness changed")
}

func TestExternalPassCannotOverrideSiteOrDeadline(t *testing.T) {
	now, ctx, db := origin, t.Context(), memory()
	app := managedApp()
	fixtureRecord(t, db, store.Applications, applicationName(target), app, nil)
	e := managedEngine(t, db, &now)
	r := guardedRun(t, e, now)
	_, r.Release.ApplicationDigest, _ = e.appSpec(ctx, target)
	state := v.TargetState{Run: r}
	req := v.Request{Subject: "agent", Command: v.Command{Kind: "decide", Input: v.Input{RunID: r.ID, StepID: "review25", Iteration: 1, BaseRevision: r.Revision, Epoch: r.Control.Epoch, Decision: "continue", BusinessVerdict: "Passed", Reason: "healthy", EvidenceRefs: []string{"external/25"}}}}
	e.Driver = unavailableGate{&appDriver{}}
	checkError(t, e.transition(ctx, &state, req, &v.RequestState{}), "NOT_READY")
	e.Driver = delayedVerification{&appDriver{}, func() { now = r.Release.Protection.Deadline }}
	checkError(t, e.transition(ctx, &state, req, &v.RequestState{}), "DECISION_STALE")
	if r.Steps[2].Decision != "" {
		t.Fatal("stale pass recorded")
	}
	e.checkProtection(r, now)
	if r.Release.Incident == nil || r.Release.Incident.Code != "DECISION_TIMEOUT" || deliveryOutcome(r, now).BusinessVerdict != "NotEvaluated" {
		t.Fatal("deadline did not win", r.Release)
	}
}

func TestExternalCorrelationInput(t *testing.T) {
	for _, id := range []string{strings.Repeat("a", 129), "malformed id", "line\nfeed"} {
		c := once(v.Action{Type: "decision"})
		c.Input.ExternalTaskID = id
		if validateCommand(c) == nil {
			t.Fatalf("accepted invalid task identifier %q", id)
		}
	}
}
