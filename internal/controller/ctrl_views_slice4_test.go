package controller

import (
	"fmt"
	"slices"
	"testing"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/store"
)

func TestBUG20CollectIgnoresDeletedTarget(t *testing.T) {
	ctx, now, db := t.Context(), origin, memory()
	e := managedEngine(t, db, &now)
	ghost := v.Target{Namespace: "shop", App: "deleted-app"}
	reqID := key(now, "expired-ghost")
	req := v.Request{
		ID:       reqID,
		RunID:    "run-ghost-1",
		Subject:  "agent",
		Target:   ghost,
		Received: now,
		Expires:  now.Add(e.Retention),
		Command:  v.Command{Kind: "submit"},
	}
	fixtureRecord(t, db, store.Requests, "req-ghost", req, v.RequestState{State: "Applied"})
	now = now.Add(e.Retention + time.Hour)
	if err := e.Collect(ctx); err != nil {
		t.Fatalf("Collect failed on deleted target: %v", err)
	}
	if _, err := db.Get(ctx, store.Requests, "req-ghost"); err == nil {
		t.Fatal("expired request for absent target was not deleted")
	}
}

func TestBUG21SubscriptionQuotaIsolatesSubjectsAndInbox(t *testing.T) {
	ctx, now, db := t.Context(), origin, memory()
	e := managedEngine(t, db, &now)
	e.Policy = scopedInbox{}
	x := v.Target{Namespace: "shop", App: "quota"}
	var s v.TargetState
	if err := e.emit(ctx, x, &s.Feed, v.DeliveryEvent{Type: "application.drift"}); err != nil {
		t.Fatal(err)
	}
	cursor1 := s.Feed.Tail[0].ID
	fixtureRecord(t, db, store.Targets, x.ID(), x, s)

	// Subject A can create up to vMaxSubjectSubs (8) named subscriptions; 9th fails.
	for i := range vMaxSubjectSubs {
		cmd := v.Command{Kind: "subscribe", Input: v.Input{Target: &x, Subscription: fmt.Sprintf("sub-%d", i), Cursor: "start"}}
		if _, err := e.Submit(ctx, "subj-a", key(now, fmt.Sprintf("a-%d", i)), cmd); err != nil {
			t.Fatalf("subj-a sub %d failed: %v", i, err)
		}
	}
	_, err := e.Submit(ctx, "subj-a", key(now, "a-over"), v.Command{Kind: "subscribe", Input: v.Input{Target: &x, Subscription: "sub-over", Cursor: "start"}})
	checkError(t, err, "SUBSCRIPTION_LIMIT")

	// Fill remaining named slots (up to vMaxNamedSubs = 48) across 5 other subjects.
	for u := range 5 {
		who := fmt.Sprintf("subj-%d", u)
		for i := range vMaxSubjectSubs {
			cmd := v.Command{Kind: "subscribe", Input: v.Input{Target: &x, Subscription: fmt.Sprintf("sub-%d", i), Cursor: "start"}}
			if _, err := e.Submit(ctx, who, key(now, fmt.Sprintf("u%d-%d", u, i)), cmd); err != nil {
				t.Fatalf("%s sub %d failed: %v", who, i, err)
			}
		}
	}
	// 49th named subscription from a brand-new subject is rejected so >=16 slots remain for _inbox.
	_, err = e.Submit(ctx, "subj-fresh", key(now, "fresh-named"), v.Command{Kind: "subscribe", Input: v.Input{Target: &x, Subscription: "sub-0", Cursor: "start"}})
	checkError(t, err, "SUBSCRIPTION_LIMIT")

	// New subject's default _inbox ack MUST STILL SUCCEED!
	if _, err := e.Submit(ctx, "subj-fresh", key(now, "fresh-inbox"), v.Command{Kind: "inboxAck", Input: v.Input{Target: &x, Cursor: cursor1}}); err != nil {
		t.Fatalf("default _inbox ack blocked by named subscriptions: %v", err)
	}
}

func TestBUG22DeadLetterBoundingAndCompaction(t *testing.T) {
	ctx, now, db := t.Context(), origin, memory()
	e := managedEngine(t, db, &now)
	x := v.Target{Namespace: "shop", App: "dlq"}
	var s v.TargetState
	total := (vMaxDeadPages+2)*pageEntries + 5
	for seq := int64(1); seq <= int64(total); seq++ {
		ev := v.DeliveryEvent{Sequence: seq, ID: fmt.Sprintf("%d.dead", seq), Type: "application.drift", At: now, Hook: "route-a"}
		if err := e.quarantine(ctx, x, &s.Feed.Webhook, v.DeadLetter{Event: ev, Attempts: 6, Error: "Timeout", FailedAt: now}); err != nil {
			t.Fatalf("quarantine %d: %v", seq, err)
		}
	}
	q := &s.Feed.Webhook
	if len(q.Pages) != vMaxDeadPages {
		t.Fatalf("expected %d dead pages, got %d", vMaxDeadPages, len(q.Pages))
	}
	wantCount := int64(vMaxDeadPages*pageEntries + 5)
	if q.DeadCount != wantCount {
		t.Fatalf("expected DeadCount=%d, got %d", wantCount, q.DeadCount)
	}
	if sz := v.Size(s); sz >= maxState {
		t.Fatalf("state size %d exceeds maxState %d", sz, maxState)
	}
	// Verify INV-EVT-DEAD-ORDERED-AND-BOUNDED across all retained pages + tail.
	var prevSeq, visited int64
	if err := e.visitDead(ctx, x, q, 0, func(d v.DeadLetter) bool {
		if d.Event.Sequence <= prevSeq {
			t.Fatalf("non-ascending dead letter sequence %d <= %d", d.Event.Sequence, prevSeq)
		}
		prevSeq = d.Event.Sequence
		visited++
		return true
	}); err != nil {
		t.Fatalf("visitDead: %v", err)
	}
	if visited != q.DeadCount {
		t.Fatalf("visited %d dead letters != DeadCount %d", visited, q.DeadCount)
	}

	// Part B: Compact evicts dead-letter pages older than ArchiveDays when no replay is active,
	// and preserves them while a replay is active.
	app := managedApp()
	app.Target = x
	app.Retention = v.Retention{HistoryDays: 7, ArchiveDays: 30, KeepRuns: 5, KeepVersions: 5, WarnPercent: 80}
	fixtureRecord(t, db, store.Applications, applicationName(x), app, nil)
	s.Feed.Sequence = int64(total)
	s.Feed.Webhook.Delivery.Ack = s.Feed.Sequence
	s.Feed.Incidents.Delivery.Ack = s.Feed.Sequence
	oldPages := slices.Clone(s.Feed.Webhook.Pages)
	// Active replay must prevent eviction during Compact.
	s.Feed.Webhook.Replay = &v.Redrive{RouteTransfer: v.RouteTransfer{From: "route-a", To: "route-a", Through: s.Feed.Sequence}}
	fixtureRecord(t, db, store.Targets, x.ID(), x, s)
	now = now.AddDate(0, 0, 31)
	if err := e.Compact(ctx); err != nil {
		t.Fatalf("Compact with active replay: %v", err)
	}
	_, stReplay, err := e.target(ctx, x, false)
	if err != nil {
		t.Fatal(err)
	}
	if len(stReplay.Feed.Webhook.Pages) != vMaxDeadPages {
		t.Fatalf("Compact evicted dead pages during active replay: got %d", len(stReplay.Feed.Webhook.Pages))
	}

	// Mark replay done -> Compact must evict all 32 expired pages, preserve tail count (5), and delete orphan archive rows.
	stReplay.Feed.Webhook.Replay.Done = true
	rec, _, err := e.target(ctx, x, false)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.updateTarget(ctx, rec, stReplay, stReplay.Feed.Sequence); err != nil {
		t.Fatal(err)
	}
	if err := e.Compact(ctx); err != nil {
		t.Fatalf("Compact after replay done: %v", err)
	}
	_, stAfter, err := e.target(ctx, x, false)
	if err != nil {
		t.Fatal(err)
	}
	if len(stAfter.Feed.Webhook.Pages) != 0 || stAfter.Feed.Webhook.DeadCount != 5 {
		t.Fatalf("expected 0 dead pages and DeadCount=5, got pages=%d deadCount=%d", len(stAfter.Feed.Webhook.Pages), stAfter.Feed.Webhook.DeadCount)
	}
	if _, err := db.Get(ctx, store.Archives, oldPages[0].Name); err == nil {
		t.Fatalf("expected evicted dead-letter archive %s to be deleted", oldPages[0].Name)
	}
}

func TestCE8ExpiredGateReviewAdvertisesRunReview(t *testing.T) {
	ctx, now, db := t.Context(), origin, memory()
	e := managedEngine(t, db, &now)
	e.Policy = reviewAccess{}
	gateDeadline := now.Add(30 * time.Minute)
	run := &v.Run{
		ID:      "run-ce8",
		Target:  target,
		Subject: "agent",
		State:   v.Running,
		Control: v.Control{Mode: v.Managed, Holder: "agent", Epoch: 1},
		Release: &v.ReleaseRecord{
			Strategy:       "canary",
			Candidate:      v.VersionRef{Version: "v2"},
			ApprovalPolicy: v.ApprovalPolicy{Mode: "dual", TTLSeconds: 60},
		},
		Steps: []v.Attempt{{
			ID:        "op-dec-1",
			StepID:    "review25",
			Type:      "decision",
			State:     v.Waiting,
			Iteration: 1,
			Deadline:  &gateDeadline,
		}},
	}
	baseReview := e.gateReview(run, &run.Steps[0])
	baseReview.Votes = []v.Vote{{Reviewer: "alice", Mode: "approve", At: now.Add(-2 * time.Minute)}}
	run.Steps[0].Review = baseReview
	if g := e.gateReview(run, &run.Steps[0]); g == nil || g.Status != "Expired" {
		t.Fatalf("expected Expired gate review, got %+v", g)
	}
	var desc v.Response
	e.describe(ctx, reviewAccess{}, "alice", run, &desc)
	if !slices.Contains(desc.Next, "run_review") {
		t.Fatalf("CE-8: expected run_review in Next for expired-vote gate before deadline, got %v", desc.Next)
	}
	acts := e.actions(ctx, reviewAccess{}, "alice", run, desc.Next)
	if !slices.ContainsFunc(acts, func(a invocation) bool { return a.Tool == "run_review" }) {
		t.Fatalf("CE-8: expected run_review invocation, got %+v", acts)
	}

	// Negative 1: Incident present -> no run_review.
	withInc := *run
	relInc := *run.Release
	relInc.Incident = &v.Incident{Code: "HEALTH_FAILED", Action: "rollback"}
	withInc.Release = &relInc
	var descInc v.Response
	e.describe(ctx, reviewAccess{}, "alice", &withInc, &descInc)
	if slices.Contains(descInc.Next, "run_review") {
		t.Fatalf("CE-8: run_review must not be advertised when incident is open: %v", descInc.Next)
	}

	// Negative 2: Gate deadline passed -> no run_review.
	now = gateDeadline.Add(time.Second)
	var descLate v.Response
	e.describe(ctx, reviewAccess{}, "alice", run, &descLate)
	if slices.Contains(descLate.Next, "run_review") {
		t.Fatalf("CE-8: run_review must not be advertised past gate deadline: %v", descLate.Next)
	}
}

func TestVArtifactDigestMatchesVDigest(t *testing.T) {
	cases := []v.Artifact{
		{Version: "v1.0.0", Image: "repo/app@sha256:abc", Replicas: 2},
		{Version: "v1.0.1", Image: "repo/app@sha256:def", Replicas: 3, ConfigMap: "app-cfg-v1", Config: map[string]string{"A": "1"}},
		{Version: "v1.0.2", Image: "repo/app@sha256:ghi", Replicas: 1, ConfigMap: "app-cfg-v2", Config: map[string]string{"Z": "last", "A": "first", "M": "mid"}},
		{Version: "v1.0.3", Image: "repo/app@sha256:jkl", Replicas: 4, ConfigMap: "cfg<>&", Config: map[string]string{"quote": `"hi\n\t"`, "html": "<a>&b</a>", "utf8": "café 🚀"}},
	}
	for _, a := range cases {
		if got, want := vArtifactDigest(a), v.Digest(a); got != want {
			t.Fatalf("vArtifactDigest(%+v) = %s, want %s", a, got, want)
		}
	}
}
