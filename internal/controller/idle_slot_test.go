package controller

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	v "agentcd/api/v1alpha1"
	ct "agentcd/internal/contract"
	"agentcd/internal/executor"
	"agentcd/internal/policy"
	"agentcd/internal/registry"
	"agentcd/internal/store"
)

type idleSlotTestDriver struct {
	appDriver
	replicas      map[string]int
	scaleCalls    int
	inspectErr    error
	scaleErr      error
	executedOps   []string
	observedScale []int
}

func newIdleSlotTestDriver() *idleSlotTestDriver {
	return &idleSlotTestDriver{replicas: map[string]int{}}
}

func (d *idleSlotTestDriver) Prepare(_ context.Context, t *executor.Task) error {
	if t.Undo != nil {
		t.Op.Change = &v.Change{Resource: t.Undo.Resource, UID: t.Undo.UID, Marker: t.Op.ID, Before: t.Undo.After, After: t.Undo.Before}
		return nil
	}
	if !t.Action.ReadOnly() && t.Action.Resource().Kind != "" {
		r := t.Action.Resource()
		ch := &v.Change{Resource: r, UID: "uid-" + r.Kind + "-" + r.Name, Marker: t.Op.ID}
		if t.Action.Type == "deploy" && t.Action.Replicas != nil {
			ch.After = v.Patch{"replicas": *t.Action.Replicas, "image": t.Action.Image, "track": t.Action.Track}
			if cur, ok := d.replicas[r.Name]; ok {
				ch.Before = v.Patch{"replicas": cur}
			} else {
				ch.Created = true
			}
		} else if t.Action.Type == "scale" && t.Action.Replicas != nil {
			ch.Before = v.Patch{"replicas": d.replicas[r.Name]}
			ch.After = v.Patch{"replicas": *t.Action.Replicas}
		} else {
			ch.After = v.Patch{"track": t.Action.Track}
			ch.Before = v.Patch{"track": "prev"}
		}
		t.Op.Change = ch
	}
	return nil
}

func (d *idleSlotTestDriver) Execute(_ context.Context, t *executor.Task, recovering bool) {
	if !recovering {
		d.dispatches++
		d.executedOps = append(d.executedOps, t.Action.Type+":"+t.Action.Name)
	}
	if t.Action.Type == "deploy" && t.Action.Replicas != nil {
		d.replicas[t.Action.Name] = *t.Action.Replicas
	}
	if t.Action.Type == "scale" && t.Action.Replicas != nil {
		d.replicas[t.Action.Name] = *t.Action.Replicas
		d.observedScale = append(d.observedScale, *t.Action.Replicas)
	}
	if t.Undo != nil && t.Undo.Resource.Kind == "Deployment" && t.Undo.Created {
		delete(d.replicas, t.Undo.Resource.Name)
	}
	executor.Succeed(&t.Op, map[string]any{"name": t.Action.Name, "uid": "uid-Deployment-" + t.Action.Name, "ready": true})
}

func (d *idleSlotTestDriver) InspectIdleSlot(_ context.Context, _ v.Application, _ v.VersionRef, idle v.Slot) (int, bool, error) {
	if d.inspectErr != nil {
		return 0, false, d.inspectErr
	}
	rep, ok := d.replicas[idle.Deployment]
	return rep, ok, nil
}

func (d *idleSlotTestDriver) IdleSlotCapacity(ctx context.Context, _ v.Target, idle v.Slot) (int, bool, error) {
	return d.InspectIdleSlot(ctx, v.Application{}, v.VersionRef{}, idle)
}

func (d *idleSlotTestDriver) InspectRollbackSlot(ctx context.Context, _ v.Target, idle v.Slot, _ []string) (int, bool, error) {
	return d.InspectIdleSlot(ctx, v.Application{}, v.VersionRef{}, idle)
}

func (d *idleSlotTestDriver) ScaleIdleSlot(_ context.Context, _ v.Application, _ v.VersionRef, idle v.Slot, replicas int, _ string) (bool, error) {
	if d.scaleErr != nil {
		return false, d.scaleErr
	}
	d.scaleCalls++
	if cur, ok := d.replicas[idle.Deployment]; !ok || cur <= replicas {
		return false, nil
	}
	d.replicas[idle.Deployment] = replicas
	return true, nil
}

type idleInspection struct{}

func (idleInspection) Live() any                                                      { return map[string]any{} }
func (idleInspection) Verify(context.Context, *v.Run) error                           { return nil }
func (idleInspection) CheckStable(context.Context, v.Application, v.VersionRef) error { return nil }

func (d *idleSlotTestDriver) Observe(context.Context, v.Target, []executor.BoundResource) (executor.Inspection, error) {
	return idleInspection{}, nil
}

func (d *idleSlotTestDriver) ObserveStable(_ context.Context, app v.Application, ref v.VersionRef) (v.Inspection, error) {
	return v.Inspection{
		Target: app.Target, Status: "Healthy", Health: "Healthy",
		StableVersion: ref.Version, StableImage: ref.Image, ObservedVersion: ref.Version,
		ObservedImage: ref.Image, Differences: []v.Difference{},
	}, nil
}

func (d *idleSlotTestDriver) RepairStable(context.Context, v.Application, v.VersionRef, v.Inspection, string, func() error) (*v.Inspection, error) {
	return nil, nil
}

func idleBlueGreenApp(delay int, idleReplicas *int) v.Application {
	return v.Application{
		Target: target, Strategy: "blueGreen",
		Slots:          []v.Slot{{Deployment: "first", Track: "blue"}, {Deployment: "second", Track: "green"}},
		Service:        "public",
		PreviewService: "preview",
		Container:      "app",
		Port:           8080,
		MinReady:       2,
		DrainSeconds:   3,
		IdleSlot:       &v.IdleSlotPolicy{ScaleDownDelaySeconds: delay, Replicas: idleReplicas},
		Versions: []v.Artifact{
			{Version: "v1", Image: "shop:v1", Replicas: 2},
			{Version: "v2", Image: "shop:v2", Replicas: 2},
			{Version: "v3", Image: "shop:v3", Replicas: 2},
		},
		Risk: v.RiskPolicy{OnBreach: "rollback", MaxStepPercent: 100, MaxReplicas: 4, MaxScaleDelta: 2, MaxChangedResources: 5},
	}
}

func promoteVersion(t *testing.T, e *Engine, now *time.Time, version string) string {
	t.Helper()
	plan, err := e.ReleasePlan(t.Context(), "agent", target, version)
	if err != nil || !plan.Allowed {
		t.Fatalf("plan %s failed: allowed=%v findings=%+v err=%v", version, plan.Allowed, plan.Findings, err)
	}
	*now = now.Add(time.Second)
	sub := applyCommand(t, e, key(*now, "rel-"+version), v.Command{Kind: "release", Input: v.Input{
		Target: &target, ReleaseVersion: version, PreviewDigest: plan.PreviewDigest,
	}})
	ticks(t, e, 16)
	run, err := e.Run(t.Context(), "agent", sub.RunID)
	if err != nil || run.RunState != v.WaitingDecision {
		t.Fatalf("expected WaitingDecision for %s, got state=%s err=%v", version, run.RunState, err)
	}
	*now = now.Add(time.Second)
	applyCommand(t, e, key(*now, "dec-"+version), v.Command{Kind: "decide", Input: v.Input{
		RunID: sub.RunID, BaseRevision: run.Revision, Epoch: run.Epoch,
		StepID: "review100", Iteration: 1, Decision: "continue", BusinessVerdict: "Passed",
		Reason: "verified " + version, EvidenceRefs: []string{"obs:" + version},
	}})
	ticks(t, e, 12)
	done, err := e.Run(t.Context(), "agent", sub.RunID)
	if err != nil || done.RunState != v.Completed || done.Run.Release.Result != "Promoted" {
		t.Fatalf("expected Promoted for %s, got state=%s result=%v err=%v", version, done.RunState, done.Run.Release.Result, err)
	}
	return sub.RunID
}

func TestIdleSlotDelayedScaleDownAndColdRollback(t *testing.T) {
	now, db, drv := origin, memory(), newIdleSlotTestDriver()
	app := idleBlueGreenApp(60, new(0))
	fixtureRecord(t, db, store.Applications, applicationName(target), app, nil)
	e := testEngine(t, db, drv, &now)
	e.Registry = &registry.Poller{}

	// Bootstrap v1 on "first" (blue), then promote v2 on "second" (green).
	_ = promoteVersion(t, e, &now, "v1")
	planV2, err := e.ReleasePlan(t.Context(), "agent", target, "v2")
	if err != nil || !planV2.Allowed {
		t.Fatalf("plan v2 failed: %v", err)
	}
	if !slices.ContainsFunc(planV2.Findings, func(f v.Finding) bool { return f.Code == "IDLE_SLOT_POLICY" }) {
		t.Fatalf("expected IDLE_SLOT_POLICY finding in release_plan, got %+v", planV2.Findings)
	}
	v2RunID := promoteVersion(t, e, &now, "v2")

	// Capture appDigest before background idle-slot transitions — it must stay invariant!
	viewBefore, err := e.ApplicationView(t.Context(), "agent", target, "summary")
	if err != nil {
		t.Fatal(err)
	}
	digestBefore := viewBefore["appDigest"].(string)
	if viewBefore["rollbackMode"] != "warm" {
		t.Fatalf("expected rollbackMode=warm right after promotion, got %v", viewBefore["rollbackMode"])
	}

	// T + 30s (inside warm window): ReconcileIdleSlot records Scheduled, does NOT scale down.
	now = now.Add(30 * time.Second)
	if err := e.ReconcileIdleSlot(t.Context(), target); err != nil {
		t.Fatal(err)
	}
	if drv.replicas["first"] != 2 || drv.scaleCalls != 0 {
		t.Fatalf("scaled down too early: replicas=%d calls=%d", drv.replicas["first"], drv.scaleCalls)
	}
	rdWarm, err := e.RollbackReadiness(t.Context(), "agent", target, "")
	if err != nil || rdWarm.RollbackMode != "warm" || rdWarm.WarmUntil == nil || rdWarm.IdleSlot == nil || rdWarm.IdleSlot.Status != "Scheduled" {
		t.Fatalf("unexpected warm readiness: %+v err=%v", rdWarm, err)
	}

	// T + 65s (past warmUntil): ReconcileIdleSlot scales "first" down to 0 and emits application.idle_slot_scaled.
	now = now.Add(35 * time.Second)
	if err := e.ReconcileIdleSlot(t.Context(), target); err != nil {
		t.Fatal(err)
	}
	if drv.replicas["first"] != 0 || drv.scaleCalls != 1 {
		t.Fatalf("expected idle slot scaled to 0 in 1 call, got replicas=%d calls=%d", drv.replicas["first"], drv.scaleCalls)
	}
	// Repeating ReconcileIdleSlot is an idempotent no-op.
	if err := e.ReconcileIdleSlot(t.Context(), target); err != nil || drv.scaleCalls != 1 {
		t.Fatalf("expected no second scale call, got calls=%d err=%v", drv.scaleCalls, err)
	}

	// Verify appDigest stayed invariant and read-only views report rollbackMode="cold" and schema-valid JSON.
	viewCold, err := e.ApplicationView(t.Context(), "agent", target, "all")
	if err != nil {
		t.Fatal(err)
	}
	if viewCold["appDigest"] != digestBefore {
		t.Fatalf("background idle-slot scale-down changed appDigest: %s -> %s", digestBefore, viewCold["appDigest"])
	}
	if viewCold["rollbackMode"] != "cold" {
		t.Fatalf("expected rollbackMode=cold after scale-down, got %v", viewCold["rollbackMode"])
	}
	rdCold, err := e.RollbackReadiness(t.Context(), "agent", target, "")
	if err != nil || rdCold.RollbackMode != "cold" || rdCold.WarmUntil != nil || rdCold.IdleSlot == nil || rdCold.IdleSlot.Status != "ScaledDown" {
		t.Fatalf("unexpected cold readiness: %+v err=%v", rdCold, err)
	}
	// Validate output against strict contract JSON schemas!
	for _, check := range []struct {
		tool string
		body any
	}{
		{"app_inspect", viewCold},
		{"rollback_readiness", rdCold},
	} {
		raw, _ := json.Marshal(check.body)
		op, ok := ct.Lookup(check.tool)
		if !ok {
			t.Fatalf("unknown tool %s", check.tool)
		}
		if err := op.ValidateReply(raw, ct.Args{Namespace: target.Namespace, App: target.App}, ""); err != nil {
			t.Fatalf("%s reply violated contract schema: %v\n%s", check.tool, err, raw)
		}
	}

	// Verify application.idle_slot_scaled event was emitted once.
	page, err := e.eventPage(t.Context(), "agent", target, "", "start", 50)
	if err != nil {
		t.Fatal(err)
	}
	events := page["events"].([]v.DeliveryEvent)
	scaledEvents := 0
	for _, ev := range events {
		if ev.Type == "application.idle_slot_scaled" && ev.Status == "ScaledDown" {
			scaledEvents++
		}
	}
	if scaledEvents != 1 {
		t.Fatalf("expected exactly 1 ScaledDown event, got %d", scaledEvents)
	}

	// Patrol remains Healthy on stable slot "second" even though idle slot "first" is at 0.
	if err := e.Patrol(t.Context(), target); err != nil {
		t.Fatal(err)
	}

	// Trigger cold historical rollback from v2 -> v1!
	drv.executedOps = nil
	drv.observedScale = nil
	now = now.Add(time.Second)
	rb := applyCommand(t, e, key(now, "rb-cold"), v.Command{Kind: "operation", Input: v.Input{
		Target: &target, Action: &v.Action{Type: "rollback", SourceRunID: v2RunID},
	}})
	ticks(t, e, 24)
	rbDone, err := e.Run(t.Context(), "agent", rb.RunID)
	if err != nil || rbDone.RunState != v.Completed || rbDone.Run.Release.Result != "Restored" {
		t.Fatalf("cold rollback failed: state=%s result=%v err=%v", rbDone.RunState, rbDone.Run.Release.Result, err)
	}
	// Verify scaleStable + readyStable ran BEFORE switching Service back!
	ops := rbDone.Run.Restore.Operations
	if len(ops) < 3 || ops[0] != "scaleStable:first" || ops[1] != "readyStable:first" {
		t.Fatalf("expected scaleStable/readyStable prepended, got ops=%v", ops)
	}
	if drv.replicas["first"] != 2 {
		t.Fatalf("expected restored slot first back at 2 replicas, got %d", drv.replicas["first"])
	}
	if len(drv.executedOps) < 2 || drv.executedOps[0] != "scale:first" || drv.executedOps[1] != "ready:first" {
		t.Fatalf("expected scale:first then ready:first first in execution order, got %v", drv.executedOps)
	}
	// Generation advanced, stale IdleSlot state was cleared.
	_, st, err := e.target(t.Context(), target, false)
	if err != nil || st.Application.Stable.Version != "v1" || st.IdleSlot != nil {
		t.Fatalf("unexpected post-rollback state: stable=%+v idleSlot=%+v err=%v", st.Application.Stable, st.IdleSlot, err)
	}
}

func TestIdleSlotWarmRollbackCrashSafetyBlockedAndSuspended(t *testing.T) {
	t.Run("warm-rollback-skips-scaleStable", func(t *testing.T) {
		now, db, drv := origin, memory(), newIdleSlotTestDriver()
		fixtureRecord(t, db, store.Applications, applicationName(target), idleBlueGreenApp(300, new(0)), nil)
		e := testEngine(t, db, drv, &now)
		_ = promoteVersion(t, e, &now, "v1")
		v2RunID := promoteVersion(t, e, &now, "v2")

		// Inside warm window, rollback should NOT prepend scaleStable.
		now = now.Add(10 * time.Second)
		_ = e.ReconcileIdleSlot(t.Context(), target)
		now = now.Add(time.Second)
		rb := applyCommand(t, e, key(now, "rb-warm"), v.Command{Kind: "operation", Input: v.Input{
			Target: &target, Action: &v.Action{Type: "rollback", SourceRunID: v2RunID},
		}})
		ticks(t, e, 20)
		rbDone, err := e.Run(t.Context(), "agent", rb.RunID)
		if err != nil || rbDone.RunState != v.Completed || slices.Contains(rbDone.Run.Restore.Operations, "scaleStable:first") {
			t.Fatalf("unexpected warm rollback: state=%s ops=%v err=%v", rbDone.RunState, rbDone.Run.Restore.Operations, err)
		}
	})

	t.Run("crash-during-ScalingDown-still-triggers-cold-rollback", func(t *testing.T) {
		now, db, drv := origin, memory(), newIdleSlotTestDriver()
		fixtureRecord(t, db, store.Applications, applicationName(target), idleBlueGreenApp(60, new(0)), nil)
		e := testEngine(t, db, drv, &now)
		_ = promoteVersion(t, e, &now, "v1")
		v2RunID := promoteVersion(t, e, &now, "v2")

		// Simulate controller crash right after arming ScalingDown and writing K8s replicas=0.
		rec, st, err := e.target(t.Context(), target, false)
		if err != nil {
			t.Fatal(err)
		}
		drv.replicas["first"] = 0
		st.IdleSlot = &v.IdleSlotState{
			Slot: v.Slot{Deployment: "first", Track: "blue"}, Version: "v1",
			Generation: st.Application.Generation, SourceRunID: v2RunID,
			PreviousReplicas: 2, TargetReplicas: 0, Status: "ScalingDown", WarmUntil: now,
		}
		if _, err := db.Update(t.Context(), store.Targets, rec, st); err != nil {
			t.Fatal(err)
		}

		now = now.Add(time.Second)
		rb := applyCommand(t, e, key(now, "rb-crash"), v.Command{Kind: "operation", Input: v.Input{
			Target: &target, Action: &v.Action{Type: "rollback", SourceRunID: v2RunID},
		}})
		ticks(t, e, 24)
		rbDone, err := e.Run(t.Context(), "agent", rb.RunID)
		if err != nil || rbDone.RunState != v.Completed || rbDone.Run.Restore.Operations[0] != "scaleStable:first" || drv.replicas["first"] != 2 {
			t.Fatalf("crash-safe cold rollback failed: state=%s ops=%v rep=%d err=%v", rbDone.RunState, rbDone.Run.Restore.Operations, drv.replicas["first"], err)
		}
	})

	t.Run("blocked-and-suspended-behavior", func(t *testing.T) {
		now, db, drv := origin, memory(), newIdleSlotTestDriver()
		fixtureRecord(t, db, store.Applications, applicationName(target), idleBlueGreenApp(10, new(0)), nil)
		e := testEngine(t, db, drv, &now)
		_ = promoteVersion(t, e, &now, "v1")
		_ = promoteVersion(t, e, &now, "v2")

		// Suspended app must not scale down.
		view, err := e.ApplicationView(t.Context(), "agent", target, "summary")
		if err != nil {
			t.Fatal(err)
		}
		now = now.Add(time.Second)
		applyCommand(t, e, key(now, "suspend"), v.Command{Kind: "manage", Input: v.Input{
			Target: &target, Mode: "suspended", AppDigest: view["appDigest"].(string), Reason: "maintenance",
		}})
		now = now.Add(30 * time.Second)
		if err := e.ReconcileIdleSlot(t.Context(), target); err != nil || drv.replicas["first"] != 2 {
			t.Fatalf("suspended app must not scale down idle slot: rep=%d err=%v", drv.replicas["first"], err)
		}

		// Reactivate and simulate Blocked error -> emits Blocked event once and surfaces diagnosis issue.
		view, _ = e.ApplicationView(t.Context(), "agent", target, "summary")
		now = now.Add(time.Second)
		applyCommand(t, e, key(now, "resume"), v.Command{Kind: "manage", Input: v.Input{
			Target: &target, Mode: "active", AppDigest: view["appDigest"].(string), Reason: "resume",
		}})
		drv.inspectErr = v.Err(409, "RESOURCE_DRIFT", "stable drifted")
		if err := e.ReconcileIdleSlot(t.Context(), target); err != nil {
			t.Fatal(err)
		}
		diag, err := e.Diagnose(t.Context(), "agent", target)
		if err != nil {
			t.Fatal(err)
		}
		rawDiag, _ := json.Marshal(diag)
		if !strings.Contains(string(rawDiag), "IDLE_SLOT_SCALE_DOWN_BLOCKED") {
			t.Fatalf("expected IDLE_SLOT_SCALE_DOWN_BLOCKED in diagnosis, got %s", rawDiag)
		}
	})

	t.Run("release-plan-warns-when-cold-rollback-scale-grant-missing", func(t *testing.T) {
		now, db, drv := origin, memory(), newIdleSlotTestDriver()
		fixtureRecord(t, db, store.Applications, applicationName(target), idleBlueGreenApp(60, new(0)), nil)
		e := testEngine(t, db, drv, &now)
		_ = promoteVersion(t, e, &now, "v1")
		// Wrap policy to deny "scale" on slot "first" while allowing everything else.
		e.Policy = policyFunc(func(ctx context.Context, who string, t v.Target, a v.Action) (policy.Grant, error) {
			if a.Type == "scale" && a.Name == "first" {
				return policy.Grant{}, v.Err(403, "FORBIDDEN", "no scale on first")
			}
			return (allow{}).Check(ctx, who, t, a)
		})
		plan, err := e.ReleasePlan(t.Context(), "agent", target, "v2")
		if err != nil {
			t.Fatal(err)
		}
		if !slices.ContainsFunc(plan.Findings, func(f v.Finding) bool {
			return f.Code == "ROLLBACK_PERMISSION_REQUIRED" && strings.Contains(f.Message, "cold rollback")
		}) {
			t.Fatalf("expected cold rollback ROLLBACK_PERMISSION_REQUIRED warning, got %+v", plan.Findings)
		}
	})

	t.Run("checkCapacity-budgets-scaleStable-and-readyStable-in-delegated-restore", func(t *testing.T) {
		now, db, drv := origin, memory(), newIdleSlotTestDriver()
		e := testEngine(t, db, drv, &now)
		state := v.TargetState{Run: &v.Run{
			ID: "run-rb", Target: target, Control: v.Control{Mode: v.Delegated},
			Restore: &v.Restore{Operations: []string{"scaleStable:first", "readyStable:first"}, Cursor: 0, State: v.Running},
		}}
		if err := ct.Try(func() { e.checkCapacity(t.Context(), state) }); err != nil {
			t.Fatalf("checkCapacity rejected scaleStable/readyStable: %v", err)
		}
	})
}

func TestIdleSlotRollbackRequiresOfflineCapacity(t *testing.T) {
	for _, tc := range []struct {
		issue, want string
	}{
		{"returned-traffic", "AVAILABILITY_RISK"},
		{"external-hpa", "AUTOSCALER_ACTIVE"},
		{"external-hpa-after-cooling", "AUTOSCALER_ACTIVE"},
		{"unreadable-scalers", "FORBIDDEN"},
		{"enlarged-after-cooling", "RESOURCE_DRIFT"},
		{"missing-warm", "IDLE_SLOT_MISSING"},
		{"missing-cold", "IDLE_SLOT_MISSING"},
		{"missing-scheduled", "IDLE_SLOT_MISSING"},
		{"missing-cooled", "IDLE_SLOT_MISSING"},
	} {
		t.Run(tc.issue, func(t *testing.T) {
			ctx := t.Context()
			e, cluster, app, now := plainBlueGreen(t, false)
			app.IdleSlot = &v.IdleSlotPolicy{ScaleDownDelaySeconds: 60, Replicas: new(0)}
			updateAppRecord(t, e.DB, app)
			source := promoteVersion(t, e, now, "v2")
			if tc.issue != "missing-warm" && tc.issue != "missing-scheduled" {
				*now = now.Add(time.Hour)
			}
			if strings.HasSuffix(tc.issue, "-after-cooling") || tc.issue == "missing-cooled" || tc.issue == "missing-scheduled" {
				if err := e.ReconcileIdleSlot(ctx, target); err != nil {
					t.Fatal(err)
				}
			}
			missing := strings.HasPrefix(tc.issue, "missing-")
			if missing {
				cluster.mu.Lock()
				delete(cluster.objects["deployments"], "first")
				cluster.reconcileLocked()
				cluster.mu.Unlock()
			} else {
				if tc.issue == "returned-traffic" {
					cluster.mu.Lock()
					cluster.objects["services"]["public"]["spec"].(M)["selector"] = M{"legacy": "blue"}
					cluster.mu.Unlock()
				}
				if strings.HasPrefix(tc.issue, "external-hpa") {
					cluster.seedHPA("first")
				}
				if tc.issue == "unreadable-scalers" {
					cluster.mu.Lock()
					cluster.denyList = "scaledobjects"
					cluster.mu.Unlock()
				}
				cluster.scaleSlot("first", 3)
			}
			if !strings.HasSuffix(tc.issue, "-after-cooling") {
				if err := e.ReconcileIdleSlot(ctx, target); err != nil {
					t.Fatal(err)
				}
				e.Registry = &registry.Poller{}
				report, err := e.RollbackReadiness(ctx, "agent", target, "")
				if err != nil || report.RollbackReady || report.RollbackMode != "" || report.IdleSlot == nil || report.IdleSlot.Status != "Blocked" {
					t.Fatalf("a blocked slot was advertised as restorable: %+v %v", report, err)
				}
				if missing && (report.IdleSlot.ScaledAt != nil || report.IdleSlot.Error != tc.want) {
					t.Fatalf("missing slot reported as a completed scale-down: %+v", report)
				}
			}
			e = recoverTemplateEngine(t, e)
			*now = now.Add(time.Second)
			_, err := e.Submit(ctx, "agent", key(*now, "rollback"), v.Command{Kind: "operation", Input: v.Input{
				Target: &target, Action: &v.Action{Type: "rollback", SourceRunID: source},
			}})
			checkError(t, err, tc.want)
			cluster.mu.Lock()
			defer cluster.mu.Unlock()
			first := cluster.objects["deployments"]["first"]
			if missing && first != nil || !missing && (first == nil || first["spec"].(M)["replicas"] != int64(3)) {
				t.Fatalf("rollback mutated the unavailable or live slot: %v", first)
			}
			sel := cluster.objects["services"]["public"]["spec"].(M)["selector"].(M)
			if tc.issue == "returned-traffic" && sel["legacy"] != "blue" || tc.issue != "returned-traffic" && sel["agentcd.io/track"] != "green" {
				t.Fatalf("rollback switched production traffic: %v", sel)
			}
		})
	}
}

type policyFunc func(context.Context, string, v.Target, v.Action) (policy.Grant, error)

func (f policyFunc) Check(ctx context.Context, who string, t v.Target, a v.Action) (policy.Grant, error) {
	return f(ctx, who, t, a)
}

var _ = fmt.Sprint
