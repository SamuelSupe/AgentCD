package controller

import (
	"context"
	"errors"
	"slices"
	"testing"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/store"
)

type rebaselineFixture struct {
	adoptionFixture
	live       string
	unhealthy  bool
	afterProbe func()
}

func (d *rebaselineFixture) InspectRebaseline(_ context.Context, app v.Application, old v.VersionRef, version string) (v.RebaselineObservation, error) {
	current := clone(old)
	current.RunID, current.Version = "", version
	current.VersionEnv, current.VersionPin = "VERSION", version
	for _, art := range app.Versions {
		if art.Version == version {
			current.ArtifactDigest = v.Digest(art)
		}
	}
	dep := &current.Adopted.Resources[0]
	dep.Digest = v.Hash(version)
	return v.RebaselineObservation{
		Proposed: current, LiveDigest: v.Hash(d.live),
		Differences: []v.Difference{{Resource: dep.Resource, UID: dep.UID, Field: "spec.template.spec.containers[app].env[VERSION].value", Expected: old.Version, Actual: version}},
		Backends:    []v.BackendReadiness{{Service: app.Service, UID: "service", Ready: 2, Required: 2, PodUIDs: []string{"a", "b"}}},
	}, nil
}

func (d *rebaselineFixture) ObserveStable(_ context.Context, _ v.Application, ref v.VersionRef) (v.Inspection, error) {
	if d.afterProbe != nil {
		d.afterProbe()
	}
	if d.unhealthy || ref.Version == "v1" {
		return v.Inspection{Status: "Drifted", Health: "Unhealthy", Differences: []v.Difference{{Field: "adoptedFingerprint"}}}, nil
	}
	return v.Inspection{Status: "Healthy", Health: "Healthy", ObservedImage: ref.Image}, nil
}

func (*rebaselineFixture) RepairStable(context.Context, v.Application, v.VersionRef, v.Inspection, string, func() error) (*v.Inspection, error) {
	panic("rebaseline may not dispatch repairs")
}

func adoptedTarget(t *testing.T, approval string) (*Engine, *rebaselineFixture, v.Command) {
	t.Helper()
	ctx, now, db := t.Context(), origin, memory()
	app := managedApp()
	app.Strategy, app.Percentages, app.Route, app.Risk.MaxStepPercent = "blueGreen", nil, nil, 100
	app.Versions[1].Image, app.Versions[1].Replicas = app.Versions[0].Image, app.Versions[0].Replicas
	app.Patrol.Mode = "notify"
	fixtureRecord(t, db, store.Applications, applicationName(target), app, nil)
	d := &rebaselineFixture{adoptionFixture: adoptionFixture{uid: "deployment"}, live: "first"}
	e := testEngine(t, db, d, &now)
	p, err := e.AdoptionPlan(ctx, "agent", target, "v1")
	if err != nil {
		t.Fatal(err)
	}
	applyCommand(t, e, key(now, "adopt"), v.Command{Kind: "adopt", Input: v.Input{Target: &target, ReleaseVersion: "v1", Reason: "inventory", PreviewDigest: p.PreviewDigest}})
	if approval != "" {
		old, err := db.Get(ctx, store.Applications, applicationName(target))
		if err != nil {
			t.Fatal(err)
		}
		if err = db.Delete(ctx, store.Applications, old); err != nil {
			t.Fatal(err)
		}
		app.Approval = v.ApprovalPolicy{Mode: approval, StartUTC: "09:00", EndUTC: "11:00"}
		fixtureRecord(t, db, store.Applications, applicationName(target), app, nil)
		e.Policy = reviewAccess{}
	}
	refs := []string{"checks/verified-v2"}
	plan, err := e.RebaselinePlan(ctx, "agent", target, "v2", refs)
	if err != nil {
		t.Fatal(err)
	}
	return e, d, v.Command{Kind: "rebaseline", Input: v.Input{Target: &target, ReleaseVersion: "v2", PreviewDigest: plan.PreviewDigest, Reason: "verified both running binaries", EvidenceRefs: refs}}
}

func TestRebaselineRejectsStaleOrIneligibleHead(t *testing.T) {
	for _, tc := range []struct {
		name, code string
		change     func(*v.TargetState)
	}{
		{"generation", "PREVIEW_STALE", func(s *v.TargetState) { s.Application.Generation++ }},
		{"managed baseline", "REBASELINE_CONFLICT", func(s *v.TargetState) { s.Application.Stable.Adopted = nil }},
		{"lock", "RECOVERY_REQUIRED", func(s *v.TargetState) { s.Application.RecoveryRun = s.Run.ID }},
		{"inactive", "APP_INACTIVE", func(s *v.TargetState) { s.Application.Mode = "suspended" }},
		{"active release", "TARGET_BUSY", func(s *v.TargetState) { s.Run.EndedAt = nil; s.Run.State = v.Running }},
		{"unresolved effect", "TARGET_BUSY", func(s *v.TargetState) {
			s.Run.Steps = []v.Attempt{{Operation: v.Operation{ID: "pending", State: v.Unknown}}}
		}},
		{"draining", "TARGET_BUSY", func(s *v.TargetState) { s.Run.Control.Mode = v.Draining }},
		{"topology", "TOPOLOGY_CHANGED", func(s *v.TargetState) { s.Application.TopologyDigest = "different" }},
		{"missing source", "HISTORY_INCOMPLETE", func(s *v.TargetState) { s.Application.Stable.RunID = "missing" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e, _, cmd := adoptedTarget(t, "")
			ctx := t.Context()
			row, st, err := e.target(ctx, target, false)
			if err != nil {
				t.Fatal(err)
			}
			tc.change(&st)
			if _, err = e.DB.Update(ctx, store.Targets, row, st); err != nil {
				t.Fatal(err)
			}
			_, err = e.Submit(ctx, "agent", key(origin, "changed"), cmd)
			checkError(t, err, tc.code)
			_, after, err := e.target(ctx, target, false)
			if err != nil || v.Digest(after.Application) != v.Digest(st.Application) || after.Run.ID != st.Run.ID {
				t.Fatal("rejected request altered prior head", err)
			}
		})
	}
}

func TestRebaselineBindsProofAndApprovalAcrossHealthRecheck(t *testing.T) {
	e, d, cmd := adoptedTarget(t, "dual")
	ctx := t.Context()
	_, prior, err := e.target(ctx, target, false)
	if err != nil {
		t.Fatal(err)
	}
	proposal := cmd
	proposal.Kind, proposal.Input.Mode = "propose", "rebaseline"
	a := applyCommand(t, e, key(origin, "proposal"), proposal).Run.Approval
	if a.Rebaseline == nil || a.Rebaseline.Previous.RunID != prior.Run.ID || a.Rebaseline.RollbackAvailable || a.Rebaseline.Proposed.Version != "v2" || len(a.Changes) != 1 {
		t.Fatal("review omitted rebaseline evidence", a)
	}
	cmd.Input.ApprovalDigest = a.Digest
	vote := v.Command{Kind: "review", Input: v.Input{Target: &target, Mode: "approve", ApprovalDigest: a.Digest, Reason: "checked"}}
	for _, actor := range []string{"alice", "bob"} {
		if _, err := e.Submit(ctx, actor, key(origin, actor), vote); err != nil {
			t.Fatal(err)
		}
	}
	reject := func(id, who, code string, in v.Command) {
		t.Helper()
		_, err := e.Submit(ctx, who, key(origin, id), in)
		checkError(t, err, code)
		_, s, err := e.target(ctx, target, false)
		if err != nil || v.Digest(s.Application) != v.Digest(prior.Application) || s.Approval.Status != "Approved" || s.Pending != nil {
			t.Fatal("rejection consumed approval or changed head", err)
		}
	}
	other := cmd
	other.Input.Reason = "different change"
	reject("reason", "agent", "APPROVAL_STALE", other)
	other = cmd
	other.Input.EvidenceRefs = []string{"changed"}
	reject("refs", "agent", "PREVIEW_STALE", other)
	reject("caller", "backup", "PREVIEW_STALE", cmd)
	e.Policy = reviewAccess{revoked: "alice"}
	reject("revoked", "agent", "APPROVAL_STALE", cmd)
	e.Policy = reviewAccess{}
	d.unhealthy = true
	reject("health", "agent", "PREVIEW_STALE", cmd)
	d.unhealthy = false
	d.afterProbe = func() { d.live = "replaced" }
	reject("replaced", "agent", "PREVIEW_STALE", cmd)
	d.afterProbe, d.live = nil, "first"
	got := applyCommand(t, e, key(origin, "apply"), cmd)
	rel := got.Run.Release
	_, s, err := e.target(ctx, target, false)
	if err != nil || s.Approval.Status != "Consumed" || rel.Parent != prior.Run.ID || rel.Stable != nil || rel.PromotedAt != nil || s.Application.Previous != nil || s.Application.Stable.RunID != got.RunID || s.Inspection.Status != "Healthy" || d.dispatches != 0 {
		t.Fatal("invalid rebaseline", rel, err)
	}
	if out := got.Run.Release.FinalOutcome; out.DeliveryOutcome != "Rebaselined" || out.BusinessVerdict != "NotEvaluated" || out.ResourceVerification != "Passed" || out.DriftStatus != "Healthy" || out.PreviousVersion != "v1" || out.StableVersion != "v2" {
		t.Fatal(out)
	}
	if !slices.ContainsFunc(got.Run.History, func(x v.Record) bool {
		return x.Event == "rebaseline" && x.Reason == cmd.Input.Reason && slices.Equal(x.EvidenceRefs, cmd.Input.EvidenceRefs)
	}) {
		t.Fatal(got.Run.History)
	}
}

func TestRebaselineRecoveryPreservesCommitBoundary(t *testing.T) {
	for _, at := range []string{"before commit", "lost commit"} {
		t.Run(at, func(t *testing.T) {
			e, d, cmd := adoptedTarget(t, "")
			ctx, now, db := t.Context(), origin, e.DB
			id := key(now, "accept")
			e.DB = &adoptionFault{Store: db, at: at}
			if _, err := e.Submit(ctx, "agent", id, cmd); !errors.Is(err, errLostAdoption) {
				t.Fatal("commit interruption missing", err)
			}
			d.live = "another generation of Pods"
			e = testEngine(t, db, d, &now)
			out, err := e.Submit(ctx, "agent", id, cmd)
			_, s, readErr := e.target(ctx, target, false)
			if readErr != nil || s.Pending != nil || len(s.AdoptionClaims) != 0 {
				t.Fatal("unprojected state", readErr)
			}
			if at == "before commit" {
				checkError(t, err, "PREVIEW_STALE")
				if s.Application.Stable.Version != "v1" || s.Application.Generation != 1 {
					t.Fatal(s.Application)
				}
				return
			}
			if err != nil || !out.Replayed || out.RunState != v.Completed || s.Application.Generation != 2 || s.Application.Stable.RunID != out.RunID || s.Application.Stable.Version != "v2" {
				t.Fatal(out, err)
			}
			h, err := e.ReleaseHistory(ctx, "agent", target, "", 10)
			if err != nil || len(h["items"].([]M)) != 2 {
				t.Fatal(h, err)
			}
			_, err = e.ReleasePlan(ctx, "agent", target, "v1")
			checkError(t, err, "EXTERNAL_PIN_REQUIRED")
		})
	}
}
