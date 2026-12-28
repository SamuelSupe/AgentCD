package controller

import (
	"context"
	"testing"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/policy"
	"agentcd/internal/store"
)

type reviewAccess struct{ revoked string }

func (p reviewAccess) Check(ctx context.Context, who string, t v.Target, action v.Action) (policy.Grant, error) {
	if action.Type == "approve" && who == p.revoked {
		return policy.Grant{}, v.Err(403, "FORBIDDEN", "review grant revoked")
	}
	return scopedInbox{}.Check(ctx, who, t, action)
}

// Move the clock while a grant is being refreshed, without sleeps or races.
type delayedGrant struct {
	policy.Access
	actor, action string
	advance       func()
}

func (d *delayedGrant) Check(ctx context.Context, who string, target v.Target, a v.Action) (policy.Grant, error) {
	if who == d.actor && a.Type == d.action && d.advance != nil {
		d.advance()
		d.advance = nil
	}
	return d.Access.Check(ctx, who, target, a)
}

func TestIndependentAdmissionAndApprovalReplay(t *testing.T) {
	ctx, now, db := t.Context(), origin, memory()
	app := managedApp()
	app.Strategy, app.Route, app.Percentages, app.Risk.MaxStepPercent = "blueGreen", nil, nil, 100
	app.Approval = v.ApprovalPolicy{Mode: "dual", TTLSeconds: 120, StartUTC: "09:00", EndUTC: "11:00"}
	fixtureRecord(t, db, store.Applications, applicationName(target), app, nil)
	e := managedEngine(t, db, &now)
	e.Policy = reviewAccess{}
	plan, err := e.ReleasePlan(ctx, "agent", target, "v1")
	if err != nil || !plan.Allowed {
		t.Fatal(err, plan.Findings)
	}
	release := v.Command{Kind: "release", Input: v.Input{Target: &target, ReleaseVersion: "v1", PreviewDigest: plan.PreviewDigest}}
	_, err = e.Submit(ctx, "agent", key(now, "missing"), release)
	checkError(t, err, "APPROVAL_REQUIRED")
	proposal := release
	proposal.Kind = "propose"
	proposal.Input.Mode, proposal.Input.Reason, proposal.Input.EvidenceRefs = "release", "ready to publish", []string{"checks/build-1"}
	proposed := applyCommand(t, e, key(now, "ticket"), proposal)
	a := proposed.Run.Approval
	if a == nil || a.Status != "Pending" || a.PreviewDigest != plan.PreviewDigest || a.Image != "shop:v1" || len(a.Changes) == 0 {
		t.Fatal(a)
	}
	review := v.Command{Kind: "review", Input: v.Input{Target: &target, Mode: "approve", ApprovalDigest: a.Digest, Reason: "verified impact"}}
	release.Input.ApprovalDigest = a.Digest
	_, err = e.Submit(ctx, "agent", key(now, "self"), review)
	checkError(t, err, "SELF_APPROVAL")
	_, err = e.Submit(ctx, "alice", key(now, "v1"), review)
	if err != nil {
		t.Fatal(err)
	}
	_, err = e.Submit(ctx, "alice", key(now, "again"), review)
	checkError(t, err, "ALREADY_REVIEWED")
	_, err = e.Submit(ctx, "agent", key(now, "single"), release)
	checkError(t, err, "APPROVAL_REQUIRED")
	e = managedEngine(t, db, &now)
	e.Policy = reviewAccess{}
	reply, err := e.Submit(ctx, "bob", key(now, "v2"), review)
	if err != nil || reply.Run.Approval.Status != "Approved" || len(reply.Run.Approval.Votes) != 2 {
		t.Fatal(err, reply)
	}
	_, err = e.Submit(ctx, "backup", key(now, "transplant"), release)
	checkError(t, err, "APPROVAL_STALE")
	e.Policy = reviewAccess{revoked: "alice"}
	_, err = e.Submit(ctx, "agent", key(now, "revoked"), release)
	checkError(t, err, "APPROVAL_STALE")
	e.Policy = reviewAccess{}
	started := applyCommand(t, e, key(now, "launch"), release)
	if a := started.Run.Release.Approval; a == nil || a.Status != "Consumed" || a.ConsumedBy != started.RunID || len(a.Votes) != 2 {
		t.Fatal(a)
	}
	again := applyCommand(t, e, key(now, "launch"), release)
	if again.RunID != started.RunID || !again.Replayed {
		t.Fatal(again)
	}
	status, err := e.Approval(ctx, "alice", target)
	if err != nil || status["status"] != "Consumed" {
		t.Fatal(err, status)
	}
	before, err := e.Run(ctx, "bob", proposed.RunID)
	if err != nil || before.Run.Approval.Status != "Pending" || len(before.Run.Approval.Votes) != 0 {
		t.Fatal(err, before)
	}
}

func TestProposalExpiryRejectionAndWithdrawal(t *testing.T) {
	ctx, now, db := t.Context(), origin, memory()
	app := managedApp()
	app.Strategy, app.Route, app.Percentages, app.Risk.MaxStepPercent = "blueGreen", nil, nil, 100
	app.Approval = v.ApprovalPolicy{Mode: "independent", TTLSeconds: 30, StartUTC: "09:00", EndUTC: "10:10"}
	fixtureRecord(t, db, store.Applications, applicationName(target), app, nil)
	e := managedEngine(t, db, &now)
	e.Policy = reviewAccess{}
	plan, err := e.ReleasePlan(ctx, "agent", target, "v1")
	if err != nil || !plan.Allowed {
		t.Fatal(err, plan.Findings)
	}
	p := v.Command{Kind: "propose", Input: v.Input{Target: &target, ReleaseVersion: "v1", PreviewDigest: plan.PreviewDigest, Mode: "release", Reason: "test release", EvidenceRefs: []string{"checks/1"}}}
	newProposal := func(t *testing.T, name string) v.Command {
		t.Helper()
		a := applyCommand(t, e, key(now, name), p).Run.Approval
		return v.Command{Kind: "review", Input: v.Input{Target: &target, Mode: "reject", ApprovalDigest: a.Digest, Reason: "need new evidence"}}
	}
	original := e.Driver
	e.Driver = delayedPreview{&appDriver{}, func() { now = now.Add(31 * time.Second) }}
	vote := newProposal(t, "first")
	e.Driver = original
	_, err = e.Submit(ctx, "agent", key(now, "repeat"), p)
	checkError(t, err, "APPROVAL_PENDING")
	now = now.Add(30 * time.Second)
	_, err = e.Submit(ctx, "reviewer", key(now, "expired"), vote)
	checkError(t, err, "APPROVAL_STALE")
	next := newProposal(t, "second")
	_, err = e.Submit(ctx, "reviewer", key(now, "obsolete"), vote)
	checkError(t, err, "APPROVAL_STALE")
	result, err := e.Submit(ctx, "reviewer", key(now, "reject"), next)
	if err != nil || result.Run.Approval.Status != "Rejected" {
		t.Fatal(err, result)
	}
	last := newProposal(t, "third")
	last.Input.Mode = "withdraw"
	_, err = e.Submit(ctx, "backup", key(now, "other"), last)
	checkError(t, err, "FORBIDDEN")
	if applyCommand(t, e, key(now, "withdraw"), last).Run.Approval.Status != "Withdrawn" {
		t.Fatal("withdrawal lost")
	}
	vote = newProposal(t, "fourth")
	vote.Input.Mode = "approve"
	if _, err = e.Submit(ctx, "reviewer", key(now, "approve"), vote); err != nil {
		t.Fatal(err)
	}
	now = now.Add(29 * time.Second)
	e.Policy = &delayedGrant{Access: e.Policy, actor: "reviewer", action: "approve",
		advance: func() { now = now.Add(time.Second) }}
	start := v.Command{Kind: "release", Input: v.Input{Target: &target, ReleaseVersion: "v1",
		PreviewDigest: plan.PreviewDigest, ApprovalDigest: vote.Input.ApprovalDigest}}
	_, err = e.Submit(ctx, "agent", key(now, "deadline"), start)
	checkError(t, err, "APPROVAL_STALE")
	status, err := e.Approval(ctx, "agent", target)
	if err != nil || status["status"] != "Expired" {
		t.Fatalf("expired approval consumed: %v %v", status, err)
	}
	for _, mode := range []string{"approve", "reject"} {
		t.Run("late-"+mode, func(t *testing.T) {
			review := newProposal(t, "late-"+mode)
			review.Input.Mode = mode
			_, state, err := e.target(ctx, target, false)
			if err != nil {
				t.Fatal(err)
			}
			// Delay the final grant, after admission and any site verification.
			e.Policy = &delayedGrant{Access: reviewAccess{}, actor: "reviewer", action: "approve",
				advance: func() { now = state.Approval.Deadline }}
			_, err = e.reviewProposal(ctx, v.Request{Target: target, Subject: "reviewer", Command: review}, &state)
			checkError(t, err, "APPROVAL_STALE")
			if len(state.Approval.Votes) != 0 {
				t.Fatal("expired vote counted")
			}
		})
	}
	t.Run("window", func(t *testing.T) {
		now = origin.Add(10*time.Minute - time.Second)
		review := newProposal(t, "window")
		review.Input.Mode = "approve"
		if _, err := e.Submit(ctx, "reviewer", key(now, "current-vote"), review); err != nil {
			t.Fatal(err)
		}
		e.Policy = &delayedGrant{Access: reviewAccess{}, actor: "reviewer", action: "approve",
			advance: func() { now = now.Add(time.Second) }}
		start.Input.ApprovalDigest = review.Input.ApprovalDigest
		_, err := e.Submit(ctx, "agent", key(now, "window-closing"), start)
		checkError(t, err, "WINDOW_CLOSED")
		_, state, err := e.target(ctx, target, false)
		if err != nil || state.Run != nil || state.Approval == nil || state.Approval.Status != "Approved" || state.Approval.ConsumedBy != "" {
			t.Fatal("change window closed but release was admitted or approval spent", err)
		}
	})
}

func TestGateReviewBindsReleaseIdentityAndDeadline(t *testing.T) {
	ctx, now, db := t.Context(), origin, memory()
	app := managedApp()
	app.Approval = v.ApprovalPolicy{Mode: "independent"}
	fixtureRecord(t, db, store.Applications, applicationName(target), app, nil)
	e := managedEngine(t, db, &now)
	e.Policy = reviewAccess{}
	r := guardedRun(t, e, now)
	_, digest, err := e.appSpec(ctx, target)
	if err != nil {
		t.Fatal(err)
	}
	r.Release.ApprovalPolicy, r.Release.ApplicationDigest = app.Approval, digest
	a := &r.Steps[len(r.Steps)-1]
	g := e.gateReview(r, a)
	if g == nil || g.Status != "Pending" {
		t.Fatal(g)
	}
	vote := v.Request{Subject: "alice", Command: v.Command{Kind: "vote", Input: v.Input{StepID: a.StepID, Iteration: 1, ApprovalDigest: "old", Mode: "approve", EvidenceRefs: []string{"external/25"}}}}
	checkError(t, e.reviewGate(ctx, r, vote), "APPROVAL_STALE")
	vote.Command.Input.ApprovalDigest = g.Digest
	if err = e.reviewGate(ctx, r, vote); err != nil {
		t.Fatal(err)
	}
	if applied := e.gateReview(r, a); applied.Status != "Approved" || len(applied.Votes) != 1 {
		t.Fatal(applied)
	}
	r.Release.Approval = &v.Approval{Votes: []v.Vote{{Reviewer: "alice", Mode: "approve"}}}
	checkError(t, e.coordinatorAccess(ctx, e.Policy, "alice", r), "SELF_APPROVAL")
	r.Control.Epoch++
	r.Control.Holder = "backup"
	after := e.gateReview(r, a)
	if after.Digest == g.Digest || len(after.Votes) > 0 || after.Status != "Pending" || !after.Deadline.Equal(*g.Deadline) {
		t.Fatal(after)
	}
	checkError(t, e.reviewGate(ctx, r, vote), "APPROVAL_STALE")
	vote.Subject = "backup"
	checkError(t, e.reviewGate(ctx, r, vote), "SELF_APPROVAL")
	r.Release.Candidate.ArtifactDigest = "changed"
	if after.Digest == e.gateReview(r, a).Digest {
		t.Fatal("candidate identity was not fenced")
	}
	now = *a.Deadline
	if e.gateReview(r, a).Status != "Expired" {
		t.Fatal("extended deadline")
	}
}

func TestGateRechecksDuringAuthorization(t *testing.T) {
	for _, want := range []string{"ASSIGNMENT_CHANGED", "CIRCUIT_OPEN", "APPROVAL_STALE", "WINDOW_CLOSED"} {
		t.Run(want, func(t *testing.T) {
			ctx, now, db := t.Context(), origin, memory()
			app := managedApp()
			app.Approval = v.ApprovalPolicy{Mode: "independent"}
			if want == "WINDOW_CLOSED" {
				now = now.Add(55 * time.Second)
				app.Approval.StartUTC, app.Approval.EndUTC = "10:00", "10:01"
			}
			fixtureRecord(t, db, store.Applications, applicationName(target), app, nil)
			e := managedEngine(t, db, &now)
			e.Policy = reviewAccess{}
			r := guardedRun(t, e, now)
			_, digest, err := e.appSpec(ctx, target)
			if err != nil {
				t.Fatal(err)
			}
			r.Release.ApprovalPolicy, r.Release.ApplicationDigest = app.Approval, digest
			p := v.Proposal{Subject: "agent", Policy: app.Approval, Target: target}
			r.Release.Approval = &v.Approval{Proposal: p, Digest: v.Digest(p), Status: "Consumed", ConsumedBy: r.ID,
				Votes: []v.Vote{{Reviewer: "alice", Mode: "approve", PolicyVersion: "1"}}}
			if want == "ASSIGNMENT_CHANGED" {
				r.Control.Assignment = &v.Assignment{Owner: "agent", Status: "Claimed", Until: now.Add(5 * time.Second)}
			}
			g := e.gateReview(r, &r.Steps[len(r.Steps)-1])
			if g == nil || g.Status != "Pending" {
				t.Fatal(g)
			}
			input := v.Input{RunID: r.ID, BaseRevision: r.Revision, Epoch: r.Control.Epoch, StepID: g.StepID, Iteration: g.Iteration,
				EvidenceRefs: []string{"external/approval"}, Reason: "independently checked"}
			vote := input
			vote.Mode, vote.ApprovalDigest = "approve", g.Digest
			if want != "APPROVAL_STALE" {
				if err = e.reviewGate(ctx, r, v.Request{Subject: "bob", Command: v.Command{Kind: "vote", Input: vote}}); err != nil {
					t.Fatal(err)
				}
			}
			row, _, err := e.target(ctx, target, true)
			if err != nil {
				t.Fatal(err)
			}
			state := v.TargetState{Run: r, Application: &v.ApplicationState{Mode: "active", LastRelease: r.ID, Stable: r.Release.Stable}}
			if row, err = e.save(ctx, row, &state); err != nil {
				t.Fatal(err)
			}
			if _, err = e.project(ctx, row, &state); err != nil {
				t.Fatal(err)
			}
			now = now.Add(4 * time.Second)
			delay := &delayedGrant{Access: e.Policy, actor: "alice", action: "approve", advance: func() { now = *g.Deadline }}
			e.Policy = delay
			if want == "ASSIGNMENT_CHANGED" || want == "WINDOW_CLOSED" {
				delay.advance = func() { now = now.Add(time.Second) }
			}
			if want == "APPROVAL_STALE" {
				e.Driver = delayedVerification{&appDriver{}, func() { now = *g.Deadline }}
				_, err = e.Submit(ctx, "bob", key(now, "vote"), v.Command{Kind: "vote", Input: vote})
			} else {
				input.Decision, input.BusinessVerdict = "continue", "Passed"
				_, err = e.Submit(ctx, "agent", key(now, "continue"), v.Command{Kind: "decide", Input: input})
			}
			checkError(t, err, want)
			current, err := e.Run(ctx, "agent", r.ID)
			if err != nil || current.RunState != v.WaitingDecision || current.Run.Steps[len(r.Steps)-1].Decision != "" {
				t.Fatal("gate advanced after authority or protection changed", err, current)
			}
			if want == "CIRCUIT_OPEN" || want == "APPROVAL_STALE" {
				ticks(t, e, 1)
				latest, err := e.readRun(ctx, r.ID)
				if err != nil || latest.Release.Incident == nil || latest.Release.Incident.Code != "DECISION_TIMEOUT" {
					t.Fatal("breach was not retained after rejection", err, latest)
				}
			}
		})
	}
}

func TestOvernightChangeWindowAndEvidence(t *testing.T) {
	p := v.ApprovalPolicy{Mode: "evidence", StartUTC: "23:30", EndUTC: "01:10"}
	for stamp, want := range map[string]bool{"23:29": false, "23:30": true, "00:00": true, "01:09": true, "01:10": false} {
		now, err := time.Parse("15:04", stamp)
		if err != nil {
			t.Fatal(err)
		}
		e := managedEngine(t, memory(), &now)
		req := v.Request{Command: v.Command{Kind: "release"}}
		_, err = e.consumeApproval(t.Context(), p, req, &v.TargetState{})
		if !want {
			checkError(t, err, "WINDOW_CLOSED")
			continue
		}
		checkError(t, err, "EVIDENCE_REQUIRED")
		req.Command.Input.Reason = "verified"
		req.Command.Input.EvidenceRefs = []string{"build/12"}
		if _, err = e.consumeApproval(t.Context(), p, req, &v.TargetState{}); err != nil {
			t.Fatal(stamp, err)
		}
	}
}
