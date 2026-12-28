package controller

import (
	"context"
	"testing"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/workflow"
)

func guardedRun(t *testing.T, e *Engine, now time.Time) *v.Run {
	t.Helper()
	app := managedApp()
	risk := workflow.EffectiveRisk(app)
	risk.DecisionTimeoutSeconds = 12
	r := &v.Run{Target: target, ID: "run-guard", Subject: "agent", State: v.WaitingDecision,
		Control: v.Control{Mode: v.Managed, Epoch: 1, Holder: "agent"},
		Release: &v.ReleaseRecord{Strategy: "canary", Risk: risk, Stable: &v.VersionRef{Version: "v1", RunID: "first"},
			Candidate: v.VersionRef{Version: "v2", RunID: "run-guard"}},
		Steps: []v.Attempt{{StepID: "traffic25", Operation: v.Operation{ID: "cutover", Sent: true, EndedAt: &now, Type: "traffic", State: v.Succeeded,
			Change: &v.Change{Resource: v.Resource{Kind: "HTTPRoute", Name: "public"}}}}}}
	weight := 25
	route := v.Step{ID: "traffic25", Action: v.Action{Type: "traffic", Name: "public", Traffic: &v.Traffic{Percent: &weight}}}
	accepted := v.Step{ID: "accepted25", Action: v.Action{Type: "routeReady", Name: "public"}}
	review := v.Step{ID: "review25", Action: v.Action{Type: "decision"}, Timeout: risk.DecisionTimeoutSeconds}
	if err := e.setPlan(t.Context(), r, v.Plan{Steps: []v.Step{route, accepted, review}}, "agent"); err != nil {
		t.Fatal(err)
	}
	r.Steps[0].Revision = r.Revision
	ready := workflow.Start(r, accepted, 1, 1, r.Revision, "agent", now)
	ready.State, ready.EndedAt = v.Succeeded, &now
	r.Steps = append(r.Steps, ready, workflow.Start(r, review, 1, 1, r.Revision, "agent", now))
	armProtection(r, now)
	return r
}

func TestReviewDeadlineAcrossControlAndRestart(t *testing.T) {
	for _, mode := range []string{v.Managed, v.Delegated, v.Suspended} {
		t.Run(mode, func(t *testing.T) {
			now, db := origin, memory()
			e := managedEngine(t, db, &now)
			r := guardedRun(t, e, now)
			r.Release.Risk.OnDecisionTimeout = "pause"
			r.Control.Mode = mode
			if mode == v.Delegated {
				until := now.Add(time.Hour)
				r.Control.Holder, r.Control.LeaseUntil = "backup", &until
			}
			app := &v.ApplicationState{Mode: "active", LastRelease: r.ID, Stable: r.Release.Stable}
			row, _, err := e.target(t.Context(), target, true)
			if err != nil {
				t.Fatal(err)
			}
			if _, err = e.save(t.Context(), row, &v.TargetState{Run: r, Application: app}); err != nil {
				t.Fatal(err)
			}
			now = r.Release.Protection.Deadline
			e = managedEngine(t, db, &now)
			var notices []string
			e.Notice = func(id string) { notices = append(notices, id) }
			if mode == v.Managed {
				_, err = e.Submit(t.Context(), "agent", key(now, "late"), v.Command{Kind: "decide", Input: v.Input{
					RunID: r.ID, BaseRevision: 1, Epoch: 1, StepID: "review25", Iteration: 1, Decision: "continue", BusinessVerdict: "Passed", Reason: "late", EvidenceRefs: []string{"report/25"}}})
				checkError(t, err, "DECISION_STALE")
			}
			ticks(t, e, 2)
			out, err := e.Run(t.Context(), "agent", r.ID)
			if err != nil {
				t.Fatal(err)
			}
			inc := out.Run.Release.Incident
			if inc == nil || inc.Code != "DECISION_TIMEOUT" || inc.Action != "pause" || out.Run.Control.Mode != v.Suspended ||
				out.Run.State != v.Paused || out.Run.Restore != nil || !inc.At.Equal(now) {
				t.Fatalf("deadline was reset or delegated past expiry: %+v", out.Run)
			}
			count := 0
			for _, event := range out.Run.History {
				if event.Event == "circuitOpened" {
					count++
				}
			}
			if count != 1 {
				t.Fatalf("expected one notification, got %d", count)
			}
			if len(notices) != 1 {
				t.Fatalf("expected one committed warning, got %d", len(notices))
			}
			if notices[0] != r.ID || inc.StepID != "review25" {
				t.Fatal("wrong warning", notices)
			}
		})
	}
}

func TestProtectionHoldSurvivesTrafficChangeAndRenewal(t *testing.T) {
	now := origin
	e := managedEngine(t, memory(), &now)
	r := guardedRun(t, e, now)
	r.Steps = r.Steps[:1]
	r.Release.Protection = nil
	r.Control.Mode = v.Delegated
	armProtection(r, now)
	expiry := now.Add(12 * time.Second)
	now = now.Add(10 * time.Second)
	r.Steps[0].StepID = "traffic50"
	until := now.Add(time.Hour)
	r.Control.LeaseUntil = &until
	armProtection(r, now)
	r.Control.Mode = v.Suspended
	armProtection(r, now)
	if p := r.Release.Protection; p == nil || p.Phase != "hold" || !p.Deadline.Equal(expiry) {
		t.Fatal("lease or stage change extended a hold", p)
	}
	e.checkProtection(r, expiry)
	if inc := r.Release.Incident; inc == nil || inc.Code != "DECISION_TIMEOUT" || inc.Action != "rollback" {
		t.Fatal("unattended hold did not trip", inc)
	}
}

type delayedVerification struct {
	*appDriver
	finish func()
}

func (d delayedVerification) Verify(context.Context, *v.Run) error {
	d.finish()
	return nil
}
