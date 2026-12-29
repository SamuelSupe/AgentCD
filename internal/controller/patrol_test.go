package controller

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/policy"
	"agentcd/internal/store"
	"agentcd/internal/workflow"
)

type patrolStub struct {
	appDriver
	view          v.Inspection
	readErr       error
	writes, reads int
	dropped       bool
	before        func()
}

func (d *patrolStub) ObserveStable(context.Context, v.Application, v.VersionRef) (v.Inspection, error) {
	d.reads++
	return clone(d.view), d.readErr
}
func (d *patrolStub) RepairStable(_ context.Context, _ v.Application, _ v.VersionRef, plan v.Inspection, _ string, fence func() error) (*v.Inspection, error) {
	if d.view.Status == "Healthy" {
		return &d.view, nil
	}
	if !slices.Equal(d.view.Differences, plan.Differences) {
		return nil, v.Err(409, "PREVIEW_STALE", "different drift")
	}
	if d.before != nil {
		d.before()
	}
	if err := fence(); err != nil {
		return nil, err
	}
	d.writes++
	d.view = v.Inspection{Status: "Healthy", Health: "Healthy", ObservedImage: "shop:v1"}
	if d.dropped {
		return nil, errors.New("lost workload update response")
	}
	return nil, nil
}

type repairGrant struct{ deny string }

func (g *repairGrant) Check(_ context.Context, who string, t v.Target, a v.Action) (policy.Grant, error) {
	if a.Type == g.deny || who != "agent" && who != repairActor || t != target {
		return policy.Grant{}, v.Err(403, "FORBIDDEN", "insufficient authority")
	}
	return policy.Grant{Version: "grant-v1"}, nil
}
func patrolFixture(t *testing.T, mode string) (*Engine, *patrolStub, *time.Time) {
	t.Helper()
	return patrolWithPolicy(t, mode, v.ApprovalPolicy{})
}

func patrolWithPolicy(t *testing.T, mode string, approval v.ApprovalPolicy) (*Engine, *patrolStub, *time.Time) {
	t.Helper()
	now, db := origin, memory()
	app := managedApp()
	app.Approval = approval
	app.Patrol = v.PatrolPolicy{Mode: mode, GraceSeconds: 10, IntervalSeconds: 5}
	fixtureRecord(t, db, store.Applications, applicationName(target), app, nil)
	ref := &v.VersionRef{RunID: "run-v1", Version: "v1", Image: "shop:v1", Replicas: 2, Slot: app.Slots[0]}
	s := v.TargetState{Application: &v.ApplicationState{Mode: "active", Generation: 3, Stable: ref, TopologyDigest: workflow.Topology(app)}}
	fixtureRecord(t, db, store.Targets, target.ID(), target, s)
	d := &patrolStub{view: v.Inspection{Status: "Drifted", Health: "Unhealthy", ObservedImage: "shop:v2", Differences: []v.Difference{{
		Resource: v.Resource{Kind: "Deployment", Name: "first"}, UID: "uid", Field: "image", Expected: "shop:v1", Actual: "shop:v2", Repairable: true,
	}}}}
	e := testEngine(t, db, d, &now)
	e.Policy = &repairGrant{}
	return e, d, &now
}
func repairInput(p v.Inspection) v.Command {
	return v.Command{Kind: "repair", Input: v.Input{Target: &target, PreviewDigest: p.PreviewDigest, Reason: "reconcile stable image"}}
}

func TestApprovalBoundToLiveDifferencesAndDispatchGrant(t *testing.T) {
	ctx := t.Context()
	e, d, now := patrolFixture(t, "approval")
	view, err := e.Inspect(ctx, "agent", target)
	if err != nil || !view.Allowed || view.ObservedVersion != "v2" {
		t.Fatal(view, err)
	}
	d.view.Differences[0].UID = "replaced"
	_, err = e.Submit(ctx, "agent", key(*now, "stale"), repairInput(view))
	checkError(t, err, "PREVIEW_STALE")
	view, err = e.Inspect(ctx, "agent", target)
	if err != nil || !view.Allowed {
		t.Fatal(view, err)
	}
	run := applyCommand(t, e, key(*now, "approve"), repairInput(view))
	if run.RunState != v.Running || d.writes != 0 {
		t.Fatal("repair before confirmation of intent")
	}
	d.before = func() { e.Policy.(*repairGrant).deny = "deploy" }
	e.Tick(ctx)
	e.workers.Wait()
	_, s, err := e.target(ctx, target, false)
	if err != nil || s.Run.State != v.Failed || s.Run.Repair.Error != "FORBIDDEN" || d.writes != 0 || s.Application.Generation != 3 {
		t.Fatal(s.Run, err)
	}
	detail, err := e.Context(ctx, "agent", s.Run.ID, "summary")
	if err != nil {
		t.Fatal(err)
	}
	actions := detail["actions"].([]invocation)
	issues := detail["issues"].([]diagnosis)
	if len(actions) != 1 || actions[0].Tool != "app_repair" || actions[0].Arguments["target"] != target || actions[0].Arguments["mode"] != "preview" || len(issues) == 0 || issues[0].Code != "FORBIDDEN" {
		t.Fatal(actions, issues)
	}
	if s.Feed.Sequence != 1 || s.Feed.Tail[0].Type != "recovery.failed" {
		t.Fatal(s.Feed)
	}
}

func TestRepairRechecksTimeAfterFinalGrant(t *testing.T) {
	for _, code := range []string{"WINDOW_CLOSED", "REPAIR_TIMEOUT"} {
		t.Run(code, func(t *testing.T) {
			var p v.ApprovalPolicy
			if code == "WINDOW_CLOSED" {
				p = v.ApprovalPolicy{Mode: "autonomous", StartUTC: "09:00", EndUTC: "10:01"}
			}
			e, d, now := patrolWithPolicy(t, "approval", p)
			view, err := e.Inspect(t.Context(), "agent", target)
			if err != nil || !view.Allowed {
				t.Fatal(err, view)
			}
			r := applyCommand(t, e, key(*now, "repair"), repairInput(view))
			end := r.Run.Repair.Deadline
			if code == "WINDOW_CLOSED" {
				end = origin.Add(time.Minute)
			}
			*now = end.Add(-time.Second)
			grant := &delayedGrant{Access: e.Policy, actor: "agent", action: "deploy"}
			e.Policy = grant
			d.before = func() { grant.advance = func() { *now = end } }
			ticks(t, e, 1)
			seen, err := e.Run(t.Context(), "agent", r.RunID)
			if err != nil || seen.Run == nil || seen.Run.Repair == nil {
				t.Fatal(err, seen)
			}
			if d.writes != 0 || seen.RunState != v.Failed || seen.Run.Repair.Error != code {
				t.Fatalf("late repair: writes=%d state=%s code=%s", d.writes, seen.RunState, seen.Run.Repair.Error)
			}
		})
	}
}

func TestAutoPatrolRequiresPersistentDriftAndRecoversLostWrite(t *testing.T) {
	ctx := t.Context()
	e, d, now := patrolFixture(t, "auto")
	d.dropped = true
	check := func(seconds time.Duration) v.TargetState {
		t.Helper()
		*now = now.Add(seconds * time.Second)
		if err := e.Patrol(ctx, target); err != nil {
			t.Fatal(err)
		}
		_, s, err := e.target(ctx, target, false)
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	if s := check(0); s.Run != nil || s.Feed.Sequence != 2 {
		t.Fatal(s)
	}
	if s := check(5); s.Run != nil || s.Feed.Sequence != 2 {
		t.Fatal("premature or duplicate drift", s)
	}
	d.view.Differences[0].Actual = "shop:v3"
	if s := check(6); s.Run != nil || s.Feed.Sequence != 3 {
		t.Fatal("grace period did not restart", s)
	}
	s := check(10)
	if s.Run == nil || s.Run.Subject != repairActor || s.Run.Repair == nil {
		t.Fatal(s.Run)
	}
	if reads := d.reads; check(1).Run.ID != s.Run.ID || d.reads != reads {
		t.Fatal("competing patrol during repair")
	}
	e.Tick(ctx)
	e.workers.Wait()
	if d.writes != 1 {
		t.Fatal("missing repair", d.writes)
	}
	recovered := testEngine(t, e.DB, d, now)
	recovered.Policy = e.Policy
	recovered.Tick(ctx)
	recovered.workers.Wait()
	_, after, err := recovered.target(ctx, target, false)
	if err != nil || after.Run.State != v.Completed || after.Run.ID != s.Run.ID || d.writes != 1 || after.Application.Generation != 3 || after.Application.Stable.Version != "v1" {
		t.Fatal(after.Run, err, d.writes)
	}
	if after.Feed.Tail[len(after.Feed.Tail)-1].Type != "application.repaired" || after.Inspection.Status != "Healthy" {
		t.Fatal(after.Feed)
	}
}

func TestPatrolModesAndAutomaticFailureSuppression(t *testing.T) {
	for _, mode := range []string{"ignore", "notify", "approval", "auto"} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			e, d, now := patrolFixture(t, mode)
			if mode == "approval" {
				e.Policy.(*repairGrant).deny = "repair"
			}
			for range 3 {
				if err := e.Patrol(ctx, target); err != nil {
					t.Fatal(err)
				}
				*now = now.Add(12 * time.Second)
			}
			_, s, err := e.target(ctx, target, false)
			if err != nil {
				t.Fatal(err)
			}
			if mode == "ignore" && (d.reads != 0 || s.Feed.Sequence != 0) {
				t.Fatal("ignore produced observations")
			}
			if mode == "approval" {
				// A reviewer can act without granting automatic repair to the controller.
				e.Policy.(*repairGrant).deny = ""
				view, err := e.Inspect(ctx, "agent", target)
				if err != nil || !view.Allowed || !slices.ContainsFunc(s.Feed.Tail, func(event v.DeliveryEvent) bool {
					return event.Type == "application.drift" && event.Code == "CONFIRMATION_REQUIRED"
				}) {
					t.Fatalf("expected actionable drift without an automatic grant: %v, %+v", err, s.Feed.Tail)
				}
			}
			if mode != "auto" {
				if s.Run != nil || d.writes != 0 {
					t.Fatal("unexpected repair", s.Run)
				}
				return
			}
			// A terminal error must not create a new run every interval.
			*now = s.Run.Repair.Deadline
			e.Tick(ctx)
			e.workers.Wait()
			if err = e.Patrol(ctx, target); err != nil {
				t.Fatal(err)
			}
			_, end, err := e.target(ctx, target, false)
			if err != nil || end.Run.State != v.Failed || end.Run.ID != s.Run.ID || end.Run.Repair.Error != "REPAIR_TIMEOUT" {
				t.Fatal(end.Run, err)
			}
		})
	}
}

func TestAutoGraceStartsWithAuthorizedObservation(t *testing.T) {
	ctx := t.Context()
	e, d, now := patrolFixture(t, "auto")
	check := func(delta time.Duration, denied string) v.TargetState {
		*now = now.Add(delta)
		e.Policy.(*repairGrant).deny = denied
		if err := e.Patrol(ctx, target); err != nil {
			t.Fatal(err)
		}
		_, s, err := e.target(ctx, target, false)
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	first := check(0, "repair")
	if first.Inspection.Blocked != "FORBIDDEN" {
		t.Fatal(first.Inspection)
	}
	check(time.Minute, "")
	if s := check(5*time.Second, ""); s.Run != nil || s.Feed.Sequence != first.Feed.Sequence {
		t.Fatal("used unauthorized time or duplicated a drift event", s)
	}
	if s := check(5*time.Second, ""); s.Run == nil || s.Run.Repair == nil || d.writes != 0 {
		t.Fatal("expected a durable repair only after the authorized grace interval", s.Run)
	}
}

func TestPatrolTracksDriftAcrossUnavailableObservations(t *testing.T) {
	ctx := t.Context()
	e, d, now := patrolFixture(t, "notify")
	outage := errors.New("workload unavailable")
	check := func(failure error) {
		t.Helper()
		*now = now.Add(time.Minute)
		d.readErr = failure
		if err := e.Patrol(ctx, target); !errors.Is(err, failure) {
			t.Fatal(err)
		}
	}
	check(nil)
	check(outage)
	// Losing observation must not close the incident. The same drift
	// after failover is still the original incident.
	e = testEngine(t, e.DB, d, now)
	e.Policy = &repairGrant{}
	check(nil)
	check(outage)
	d.view = v.Inspection{Status: "Healthy", Health: "Healthy", ObservedImage: "shop:v1"}
	check(nil)
	page, err := e.targetBatch(ctx, "agent", target, "", "start", 30, 0)
	if err != nil {
		t.Fatal(err)
	}
	var drift, health, digests []string
	for _, event := range page["events"].([]v.DeliveryEvent) {
		switch event.Type {
		case "application.drift":
			drift = append(drift, event.Status)
			digests = append(digests, event.Digest)
		case "application.health_changed":
			health = append(health, event.Status)
		}
	}
	if !slices.Equal(drift, []string{"Drifted", "Resolved"}) || !slices.Equal(health, []string{"Unhealthy", "Unknown", "Unhealthy", "Unknown", "Healthy"}) {
		t.Fatalf("drift events %v, health events %v", drift, health)
	}
	if digests[0] == "" || digests[0] != digests[1] {
		t.Fatalf("resolution did not identify the open drift: %v", digests)
	}
}

func TestPatrolDoesNotInferVersionOnExecProbeDrift(t *testing.T) {
	for _, source := range []string{"adopted", "managed"} {
		t.Run(source, func(t *testing.T) {
			ctx := t.Context()
			e, d, _ := patrolFixture(t, "notify")
			record, state, err := e.target(ctx, target, false)
			if err != nil {
				t.Fatal(err)
			}
			ref := state.Application.Stable
			if source == "adopted" {
				ref.Adopted = &v.Adoption{}
			}
			digest := v.Hash("reviewed")
			ref.Template = &v.TemplateBinding{Policy: v.TemplatePolicy{ExecStartupProbe: &v.ExecStartupProbe{Digest: "sha256:" + digest}}, ProbeDigest: digest}
			if _, err = e.DB.Update(ctx, store.Targets, record, state); err != nil {
				t.Fatal(err)
			}
			// Only the admitted Pods changed. The Deployment fingerprint, image
			// and config still look like the approved release.
			d.view.ObservedImage = ref.Image
			d.view.Running = []v.PodVersion{{Image: ref.Image, Replicas: 2, Ready: 2}}
			d.view.Differences = []v.Difference{{Resource: v.Resource{Kind: "Deployment", Name: ref.Slot.Deployment}, Field: "runningTemplate", Expected: "confirmed", Actual: "unverified"}}
			view, err := e.Inspect(ctx, "agent", target)
			if err != nil || view.Status != "Drifted" || view.Allowed || view.StableVersion != ref.Version ||
				view.ObservedVersion != "" || len(view.Running) != 1 || view.Running[0].Version != "" {
				t.Fatal("unverified probe must prevent version inference from the image", view, err)
			}
		})
	}
}
