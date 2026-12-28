package controller

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"sync"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/policy"
	"agentcd/internal/store"
	"agentcd/internal/workflow"
)

const repairActor = "system:agentcd:repair"

type (
	patrolDriver interface {
		ObserveStable(context.Context, v.Application, v.VersionRef) (v.Inspection, error)
		RepairStable(context.Context, v.Application, v.VersionRef, v.Inspection, string, func() error) (*v.Inspection, error)
	}
	configVerifier interface {
		VerifyConfig(context.Context, v.Target, v.VersionRef) string
	}
)

func cRepairDigest(t v.Target, digest string, app *v.ApplicationState, fields []v.Difference, who, policyVersion string) string {
	return v.Digest([]any{t, digest, app, fields, who, policyVersion})
}
func (e *Engine) cRecordInspection(ctx context.Context, s *v.TargetState, view v.Inspection) bool {
	old := s.Inspection
	same := old != nil && sameObservation(*old, view)
	if same && old.PreviewDigest == view.PreviewDigest {
		view.Since = old.Since
	}
	healthChanged := old == nil && view.Health != "Healthy" || old != nil && old.Health != view.Health
	if same && !healthChanged && view.Blocked == old.Blocked && view.PreviewDigest == old.PreviewDigest && view.CheckedAt.Sub(old.CheckedAt) < 5*time.Minute {
		return false
	}
	if open := cTern(view.Status == "Drifted", v.Digest([]any{view.Generation, view.StableRunID, driftFields(view)}), cTern(cIn(view.Status, "Healthy", "Unhealthy"), "", s.OpenDrift)); open != s.OpenDrift {
		cThrow(e.emit(ctx, view.Target, &s.Feed, v.DeliveryEvent{Type: "application.drift", RunID: view.StableRunID, Version: view.StableVersion, Status: cTern(open == "", "Resolved", "Drifted"), Code: view.Blocked, Digest: cTern(open == "", s.OpenDrift, open)}))
		s.OpenDrift = open
	}
	if healthChanged {
		cThrow(e.emit(ctx, view.Target, &s.Feed, v.DeliveryEvent{Type: "application.health_changed", RunID: view.StableRunID, Version: view.StableVersion, Status: view.Health, Code: view.Blocked, Digest: v.Digest(driftFields(view))}))
	}
	s.Inspection = &view
	return true
}
func (e *Engine) cLockedCAS(ctx context.Context, t v.Target, digest string, fn func(store.Record, *v.TargetState) bool) {
	defer e.lockTarget(t)()
	cThrow(e.stillLeader(ctx))
	row, s := cTry2(e.target(ctx, t, false))
	prior := s.Feed.Sequence
	if _, current := cTry2(e.appSpec(ctx, t)); current == digest && fn(row, &s) {
		cTry(e.updateTarget(ctx, row, s, prior))
	}
}
func (e *Engine) Patrol(ctx context.Context, t v.Target) (err error) {
	defer cCatch(&err)
	app, digest := cTry2(e.appSpec(ctx, t))
	p := workflow.EffectivePatrol(app.Patrol)
	row, s, terr := e.target(ctx, t, false)
	if p.Mode == "ignore" || errors.Is(terr, store.NotFound) {
		return nil
	}
	cThrow(terr)
	if inspectable(&s) != "" {
		return nil
	}
	readCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	view, _, readErr := e.inspect(readCtx, repairActor, app, digest, &s)
	cancel()
	e.Telemetry.Patrol(ctx, p.Mode, view.Status)
	cThrow(ctx.Err())
	cReq(readErr != nil && view.Status != "Unknown", readErr)
	auto := p.Mode == "auto" && s.Inspection != nil && sameObservation(*s.Inspection, view) && s.Inspection.PreviewDigest == view.PreviewDigest && view.Allowed && view.PreviewDigest != "" && s.FailedRepair != view.PreviewDigest && !view.CheckedAt.Before(view.Since.Add(seconds(p.GraceSeconds)))
	e.cLockedCAS(ctx, t, digest, func(latest store.Record, st *v.TargetState) bool {
		if !sameRecord(row, latest) || !e.cRecordInspection(ctx, st, view) {
			return false
		}
		st.FailedRepair = cTern(view.Status == "Healthy", "", st.FailedRepair)
		return true
	})
	if auto {
		ts := view.CheckedAt.Truncate(time.Second)
		tag := cTern(e.RestoreFloor.IsZero() || ts.After(e.RestoreFloor.Add(maxIDSkew)), "", "dr"+v.Hash(e.RestoreFloor.UTC().Format(time.RFC3339Nano))[:24]+"-")
		id := fmt.Sprintf("%s-%srepair-%s", view.CheckedAt.Format(v.TimeLayout), tag, v.Hash(view.PreviewDigest + view.Since.String())[:32])
		_, err = e.Submit(ctx, repairActor, id, v.Command{Kind: "repair", Input: v.Input{Target: &t, PreviewDigest: view.PreviewDigest, Reason: "Persistent drift from the confirmed stable release"}})
		return err
	}
	return readErr
}
func (e *Engine) patrolLoop(ctx context.Context) {
	if _, ok := e.Driver.(patrolDriver); !ok {
		return
	}
	ctx, due, timer := store.Polling(ctx), map[[3]string]time.Time{}, time.NewTimer(0)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		}
		now, next, slots := e.now(), map[[3]string]time.Time{}, make(chan struct{}, 4)
		var wg sync.WaitGroup
		err := store.Walk(ctx, e.DB, store.Applications, func(row store.Record) error {
			var app v.Application
			if row.Decode(&app, nil) != nil || workflow.Target(app.Target) != nil || applicationName(app.Target) != row.Name {
				return nil
			}
			p, fns := workflow.EffectivePatrol(app.Patrol), []func(context.Context, v.Target) error(nil)
			for _, s := range [2]struct {
				ok bool
				k  string
				iv int
				fn func(context.Context, v.Target) error
			}{
				{p.Mode != "ignore", "p", p.IntervalSeconds, e.Patrol},
				{app.ArtifactPolicy.Mode != "", "a", cTern(app.ArtifactPolicy.IntervalSeconds == 0, 300, app.ArtifactPolicy.IntervalSeconds), e.monitorReadiness},
			} {
				if s.ok {
					if key := [3]string{row.Name, row.Version, s.k}; now.Before(due[key]) {
						next[key] = due[key]
					} else {
						next[key], fns = now.Add(seconds(min(86400, max(5, s.iv)))), append(fns, s.fn)
					}
				}
			}
			if len(fns) == 0 {
				return nil
			}
			select {
			case slots <- struct{}{}:
			case <-ctx.Done():
				return ctx.Err()
			}
			wg.Go(func() {
				defer func() { <-slots }()
				for _, fn := range fns {
					if ctx.Err() == nil {
						check, cancel := context.WithTimeout(ctx, 20*time.Second)
						cLogErr(ctx, fn(check, app.Target), "application check deferred", "target", app.Target)
						cancel()
					}
				}
			})
			return nil
		})
		wg.Wait()
		if err == nil {
			due = next
		} else {
			cLogErr(ctx, err, "application patrol inventory failed")
		}
		timer.Reset(5 * time.Second)
	}
}

// Live inspection and drift classification.

func inspectable(s *v.TargetState) string {
	return cFirst(
		cRule{s.Pending != nil || len(s.AdoptionClaims) > 0, "COMMAND_PENDING"},
		cRule{s.Run != nil && (!s.Run.Finished() || s.Run.Control.Mode == v.Draining || len(s.Run.Blockers()) > 0), "TARGET_BUSY"},
		cRule{s.Application == nil || s.Application.Stable == nil, "NO_STABLE_VERSION"},
		cRule{s.Application != nil && s.Application.Mode != "active", "APP_INACTIVE"},
		cRule{s.Application != nil && s.Application.RecoveryRun != "", "RECOVERY_REQUIRED"},
	)
}
func driftFields(view v.Inspection) (out []v.Difference) {
	for _, d := range view.Differences {
		if !d.HealthOnly {
			out = append(out, d)
		}
	}
	return out
}
func sameObservation(a, b v.Inspection) bool {
	return a.Generation == b.Generation && a.StableRunID == b.StableRunID && a.Mode == b.Mode && a.Status == b.Status && slices.Equal(driftFields(a), driftFields(b))
}
func (e *Engine) repairAuthority(ctx context.Context, who string, app v.Application, stable v.VersionRef, diffs []v.Difference) (out string, err error) {
	defer cCatch(&err)
	auth := cTry(e.readAccess(ctx, who, app.Target))
	versions, changed := []string{cTry(auth.Check(ctx, who, app.Target, v.Action{Type: "repair"})).Version}, map[v.Resource]bool{}
	for _, d := range diffs {
		if !d.HealthOnly {
			cErr(!d.Repairable, 409, "MANUAL_INTERVENTION", "unsafe or unsupported drift")
			if d.Field == "replicas" {
				n, aerr := strconv.Atoi(d.Actual)
				cErr(aerr != nil || n < 0 || n > stable.Replicas+app.Risk.MaxScaleDelta || n < stable.Replicas-app.Risk.MaxScaleDelta, 409, "RISK_LIMIT", "restoring replicas exceeds the current scale limit")
			}
			changed[d.Resource] = true
		}
	}
	cErr(len(changed) == 0 || len(changed) > app.Risk.MaxChangedResources || stable.Replicas > app.Risk.MaxReplicas, 409, "RISK_LIMIT", "repair exceeds current application limits")
	for _, action := range workflow.StableActions(app, stable) {
		if changed[action.Resource()] {
			versions = append(versions, cTry(auth.Check(ctx, who, app.Target, action)).Version)
			delete(changed, action.Resource())
		}
	}
	cErr(len(changed) != 0, 409, "MANUAL_INTERVENTION", "drift outside stable resources")
	return v.Digest(versions), nil
}
func (e *Engine) Inspect(ctx context.Context, who string, t v.Target) (view v.Inspection, err error) {
	defer cCatch(&err)
	s := cTry(e.retainedState(ctx, who, t))
	app, digest := cTry2(e.appSpec(ctx, t))
	view, _ = cTry2(e.inspect(ctx, who, app, digest, &s))
	return view, nil
}
func (e *Engine) inspect(ctx context.Context, who string, app v.Application, digest string, s *v.TargetState) (view v.Inspection, policyVersion string, err error) {
	defer cCatch(&err)
	now, mode := e.now(), workflow.EffectivePatrol(app.Patrol).Mode
	view = v.Inspection{Target: app.Target, Health: "Unknown", Status: "Skipped", Mode: mode, CheckedAt: now, Since: now, Differences: []v.Difference{}}
	if view.Blocked = inspectable(s); view.Blocked != "" {
		return view, "", nil
	}
	ref := *s.Application.Stable
	view.Generation, view.StableImage, view.StableVersion, view.StableRunID = s.Application.Generation, ref.Image, ref.Version, ref.RunID
	if s.Application.TopologyDigest != workflow.Topology(app) {
		view.Blocked, view.Status, view.Differences = "TOPOLOGY_CHANGED", "Drifted", append(view.Differences, v.Difference{Resource: v.Resource{Kind: "DeliveryApplication", Name: applicationName(app.Target)}, Field: "topology", Expected: s.Application.TopologyDigest, Actual: workflow.Topology(app)})
		return view, "", nil
	}
	obs, oerr := cDriver[patrolDriver](e.Driver, 422, "UNSUPPORTED_EXECUTOR", "executor cannot inspect stable resources").ObserveStable(ctx, app, ref)
	if oerr != nil {
		view.Blocked, view.Status = "OBSERVATION_UNAVAILABLE", "Unknown"
		return view, "", oerr
	}
	obs.Target, obs.CheckedAt, obs.Since, obs.Mode, obs.Generation, obs.StableImage, obs.StableVersion, obs.StableRunID, obs.Differences = app.Target, now, now, mode, view.Generation, ref.Image, ref.Version, ref.RunID, cTern(obs.Differences == nil, []v.Difference{}, obs.Differences)
	view = obs
	observedVersions(&view, ref, app, s.Catalog)
	fields := driftFields(view)
	for _, action := range workflow.StableActions(app, ref) {
		step := v.RepairStep{Operation: action.Type, Resource: action.Resource()}
		for _, d := range fields {
			if d.Resource == step.Resource && d.Repairable {
				step.Fields = append(step.Fields, d.Field)
			}
		}
		if len(step.Fields) > 0 && ref.Adopted == nil {
			view.RepairSteps = append(view.RepairSteps, step)
		}
	}
	if old := s.Inspection; old != nil && sameObservation(*old, view) {
		view.Since = old.Since
	}
	view.Blocked = cFirst(
		cRule{view.Status == "Healthy", "NO_DRIFT"},
		cRule{view.Status != "Drifted" || len(fields) == 0, "HEALTH_ONLY"},
		cRule{who == repairActor && (app.Approval.Required() > 0 || app.Approval.Mode == "evidence"), "APPROVAL_REQUIRED"},
		cRule{who == repairActor && !app.Approval.Open(now), "WINDOW_CLOSED"},
		cRule{cIn(mode, "ignore", "notify"), "POLICY_READ_ONLY"},
		cRule{ref.Adopted != nil || slices.ContainsFunc(fields, func(d v.Difference) bool { return !d.Repairable }), "MANUAL_INTERVENTION"},
		cRule{who == repairActor && mode == "approval", "CONFIRMATION_REQUIRED"},
	)
	if view.Blocked == "" {
		if policyVersion, err = e.repairAuthority(ctx, who, app, ref, fields); err != nil {
			fault := cErrClient(err)
			cReq(fault == nil, err)
			view.Blocked, err = fault.Code, nil
		} else {
			view.Allowed, view.PreviewDigest = true, cRepairDigest(app.Target, digest, s.Application, fields, who, policyVersion)
		}
	}
	if old := s.Inspection; who == repairActor && old != nil && mode == "auto" && old.PreviewDigest != view.PreviewDigest {
		view.Since = now
	}
	return view, policyVersion, nil
}
func observedVersions(view *v.Inspection, ref v.VersionRef, app v.Application, records []v.Registration) {
	var catalog map[[2]string]string
	match := func(img, cfg string) string {
		if img == "" || img == ref.Image && cfg == ref.ConfigMap {
			return cTern(img == "", "", ref.Version)
		}
		if catalog == nil {
			catalog = map[[2]string]string{}
			if a := (application{spec: app}); a.attachCatalog(records) == nil {
				for _, item := range a.spec.Versions {
					k := [2]string{item.Image, item.ConfigMap}
					_, seen := catalog[k]
					catalog[k] = cTern(seen, "", item.Version)
				}
			}
		}
		return catalog[[2]string{img, cfg}]
	}
	view.ObservedVersion = match(view.ObservedImage, view.ObservedConfig)
	for i := range view.Running {
		view.Running[i].Version = match(view.Running[i].Image, view.Running[i].ConfigMap)
	}
}

// Stable drift repair.

func (e *Engine) cStartRepair(ctx context.Context, req v.Request, s *v.TargetState, r *v.Run) {
	cErr(inspectable(s) != "", 409, inspectable(s), "repair requires an idle application and a confirmed stable release")
	app, digest := cTry2(e.appSpec(ctx, req.Target))
	cThrow(e.checkProof(application{spec: app, digest: digest, state: *s.Application}, req))
	cErr(req.Subject == repairActor && app.Patrol.Mode != "auto", 409, "POLICY_READ_ONLY", "automatic restoration is disabled")
	ctx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	view, authority := cTry2(e.inspect(ctx, req.Subject, app, digest, s))
	cErr(!view.Allowed, 409, view.Blocked, "repair not allowed for this observation")
	cErr(view.PreviewDigest != req.Command.Input.PreviewDigest, 409, "PREVIEW_STALE", "inspect the current stable differences again")
	if req.Subject == repairActor {
		old, p := s.Inspection, workflow.EffectivePatrol(app.Patrol)
		cErr(old == nil || old.PreviewDigest != view.PreviewDigest || s.FailedRepair == view.PreviewDigest || e.now().Before(old.Since.Add(seconds(p.GraceSeconds))), 409, "GRACE_PERIOD", "automatic repair needs a persistent, unchanged observation")
	}
	r.Approval, r.Repair, r.State, r.Plan, s.Run = cTry(e.consumeApproval(ctx, app.Approval, req, s)), &v.Repair{Preview: view, Actor: req.Subject, ApplicationDigest: digest, PolicyVersion: authority, Deadline: e.now().Add(5 * time.Minute)}, v.Running, v.Plan{Steps: []v.Step{}}, r
}
func (e *Engine) scheduleRepair(ctx context.Context, r *v.Run, now time.Time) {
	skip := false
	e.cMu(func() { skip = e.running[r.ID] || now.Before(e.nextProbe[r.ID]) })
	if skip {
		return
	}
	e.cSpawn(r.ID, r.Target.ID(), time.Time{}, func() (bool, time.Time) {
		op, cancel := context.WithTimeout(ctx, 15*time.Second)
		observed, err := e.repairAttempt(op, r)
		cancel()
		code := cTern(observed == nil && !e.now().Before(r.Repair.Deadline), "REPAIR_TIMEOUT", "")
		if fault := cErrClient(err); fault != nil {
			code = fault.Code
		}
		if ctx.Err() == nil && (observed != nil || code != "") {
			cLogErr(ctx, e.finishRepair(ctx, r, observed, code), "repair checkpoint deferred", "run", r.ID)
		}
		return ctx.Err() == nil && (observed != nil || code != ""), cTern(ctx.Err() == nil, e.now().Add(time.Second), time.Time{})
	})
}
func (e *Engine) repairAttempt(ctx context.Context, r *v.Run) (out *v.Inspection, err error) {
	defer cCatch(&err)
	var app v.Application
	var stable v.VersionRef
	job := r.Repair
	check := func() (cerr error) {
		defer cCatch(&cerr)
		cErr(!e.now().Before(job.Deadline), 409, "REPAIR_TIMEOUT", "stable verification deadline elapsed")
		cThrow(e.stillLeader(ctx))
		_, s := cTry2(e.target(ctx, r.Target, false))
		cErr(s.Run == nil || s.Run.ID != r.ID || s.Run.Finished() || s.Run.Subject != job.Actor || s.Run.Repair == nil || v.Digest(s.Run.Repair) != v.Digest(job) || s.Application == nil || s.Application.Mode != "active" || s.Application.Stable == nil || s.Application.Generation != job.Preview.Generation || s.Application.Stable.RunID != job.Preview.StableRunID || s.Application.RecoveryRun != "", 409, "PREVIEW_STALE", "the approved stable release changed")
		spec, digest, aerr := e.appSpec(ctx, r.Target)
		cErr(errors.Is(aerr, store.NotFound), 409, "APP_NOT_FOUND", "application declaration removed")
		cThrow(aerr)
		cErr(digest != job.ApplicationDigest || workflow.Topology(spec) != s.Application.TopologyDigest || !cIn(spec.Patrol.Mode, "approval", "auto") || job.Actor == repairActor && spec.Patrol.Mode != "auto", 409, "POLICY_CHANGED", "application policy or topology changed")
		authority := cTry(e.repairAuthority(ctx, job.Actor, spec, *s.Application.Stable, job.Preview.Differences))
		cErr(authority != job.PolicyVersion || cRepairDigest(r.Target, digest, s.Application, driftFields(job.Preview), job.Actor, authority) != job.Preview.PreviewDigest, 409, "PREVIEW_STALE", "approved repair scope or authority changed")
		if spec.Approval.Required() > 0 {
			e.cForwardApproval(ctx, cTry(policy.Snapshot(ctx, e.Policy)), r.Target, job.Actor, spec.Approval, r.Approval)
		}
		now := e.now()
		cErr(!now.Before(job.Deadline), 409, "REPAIR_TIMEOUT", "stable verification deadline elapsed")
		cErr(!spec.Approval.Open(now), 409, "WINDOW_CLOSED", "change window closed before repair")
		app, stable = spec, *s.Application.Stable
		return nil
	}
	cThrow(check())
	return cDriver[patrolDriver](e.Driver, 422, "UNSUPPORTED_EXECUTOR", "executor cannot repair applications").RepairStable(ctx, app, stable, job.Preview, r.ID, check)
}
func (e *Engine) finishRepair(ctx context.Context, before *v.Run, observed *v.Inspection, code string) error {
	return e.cLockedRun(ctx, before.Target, before.ID, func(row store.Record, state *v.TargetState, r *v.Run) {
		if r == nil || r.Finished() || r.Repair == nil {
			return
		}
		if state.Pending != nil {
			row = cTry(e.project(ctx, row, state))
		}
		now, result := e.now(), v.Completed
		if code != "" {
			result, r.Repair.Error, state.FailedRepair = v.Failed, code, r.Repair.Preview.PreviewDigest
		} else {
			state.FailedRepair = ""
			cReq(observed == nil || observed.Status != "Healthy" || observed.Health != "Healthy" || len(observed.Differences) > 0, errors.New("stable repair not verified"))
			rec, p := *observed, r.Repair.Preview
			rec.Mode, rec.Target, rec.Generation, rec.StableRunID, rec.StableVersion, rec.StableImage, rec.ObservedVersion, rec.CheckedAt, rec.Since, rec.Blocked, rec.Differences = p.Mode, r.Target, p.Generation, p.StableRunID, p.StableVersion, p.StableImage, p.StableVersion, now, now, "NO_DRIFT", []v.Difference{}
			for i := range rec.Running {
				rec.Running[i].Version = p.StableVersion
			}
			e.cRecordInspection(ctx, state, rec)
		}
		r.Event(now, r.Subject, "repair"+result, "", code)
		workflow.End(r, result, now)
		e.cCommit(ctx, row, state)
		e.retire(r, row.Name)
	})
}

// Artifact & rollback readiness.

func (e *Engine) RollbackReadiness(ctx context.Context, who string, t v.Target, version string) (out v.Readiness, err error) {
	defer cCatch(&err)
	a := cTry(e.application(ctx, who, t))
	cInv(version != "" && !workflow.Version(version), "invalid releaseVersion")
	return e.checkArtifacts(ctx, a, version)
}
func (a application) artifact(version string) *v.Artifact {
	if i := slices.IndexFunc(a.spec.Versions, func(x v.Artifact) bool { return x.Version == version }); i >= 0 {
		return &a.spec.Versions[i]
	}
	return nil
}
func (e *Engine) checkArtifacts(ctx context.Context, a application, version string) (report v.Readiness, err error) {
	defer cCatch(&err)
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	t, inspected := a.spec.Target, map[string]string{}
	report = v.Readiness{RollbackScope: v.RollbackScope, RollbackLimits: a.limits, Target: t, Mode: cTern(a.spec.ArtifactPolicy.Mode == "", "manual", a.spec.ArtifactPolicy.Mode), CheckedAt: e.now(), Generation: a.state.Generation, Ready: true, Checks: []v.ArtifactCheck{}}
	check := func(role string, ref v.VersionRef, art *v.Artifact) bool {
		x := v.ArtifactCheck{Role: role, Version: ref.Version, Image: ref.Image, SourceRunID: ref.RunID, ConfigMap: ref.ConfigMap, ConfigStatus: "NotRequired"}
		code, ok := inspected[ref.Image]
		if !ok {
			code = e.Registry.CheckImage(ctx, t, ref.Image)
			inspected[ref.Image] = code
		}
		x.ImageStatus = cTern(code == "", "Available", code)
		if ref.ConfigMap != "" {
			x.ConfigStatus = "CONFIG_UNVERIFIED"
			if d, ok := e.Driver.(applicationDriver); ok {
				if art != nil {
					ok, rerr := d.ReuseConfig(ctx, t, *art)
					x.ConfigStatus = cTern(rerr != nil, "CONFIG_CONFLICT", cTern(ok, "Available", "CreateFromPlan"))
				} else if verifier, ok := e.Driver.(configVerifier); ok {
					x.ConfigStatus = verifier.VerifyConfig(ctx, t, ref)
				}
			}
		}
		x.Ready = code == "" && cIn(x.ConfigStatus, "NotRequired", "Available", "CreateFromPlan")
		report.Ready, report.Checks = report.Ready && x.Ready, append(report.Checks, x)
		return x.Ready
	}
	if version != "" {
		art := a.artifact(version)
		cErr(art == nil, 404, "VERSION_NOT_FOUND", "unknown releaseVersion")
		check("candidate", v.VersionRef{Version: art.Version, Image: art.Image, ConfigMap: art.ConfigMap}, art)
	}
	if stable := a.state.Stable; stable == nil {
		report.RollbackReason, report.Ready = "NO_STABLE_VERSION", version != "" && report.Ready
	} else {
		check("stable", *stable, nil)
		if source, serr := e.runAt(ctx, t, stable.RunID); serr != nil || source.Release == nil || v.Digest(source.Release.Candidate) != v.Digest(*stable) {
			report.RollbackReason, report.Ready = "SOURCE_UNAVAILABLE", false
		} else if source.Release.Stable == nil {
			report.RollbackReason = "NO_PREVIOUS_VERSION"
		} else {
			ref := *source.Release.Stable
			past, perr := e.archivedRun(ctx, t, ref.RunID)
			artifacts := check("rollback", ref, nil)
			badPast := perr != nil || past.Release == nil || v.Digest(past.Release.Candidate) != v.Digest(ref)
			badSnap := !source.Finished() || source.Restore != nil || source.Release.PromotedAt == nil || len(workflow.RestoreOrder(source)) == 0 || len(source.Blockers()) > 0
			report.RollbackReason = cFirst(cRule{badPast, "ROLLBACK_EXPIRED"}, cRule{badSnap, "NO_EXECUTABLE_SNAPSHOT"}, cRule{!artifacts, "ROLLBACK_ARTIFACT_UNAVAILABLE"})
			report.Ready, report.RollbackReady = report.Ready && !badPast && !badSnap, report.RollbackReason == ""
		}
	}
	if a.state.RecoveryRun != "" || a.busy() {
		report.RollbackReady, report.RollbackReason = false, cTern(a.state.RecoveryRun != "", "RECOVERY_REQUIRED", "TARGET_BUSY")
	}
	return report, nil
}
func readinessError(report v.Readiness) error {
	for _, x := range report.Checks {
		if x.ImageStatus != "Available" {
			return v.Err(409, x.ImageStatus, "%s image for %s is not verified", x.Role, x.Version)
		}
		if !x.Ready {
			return v.Err(409, x.ConfigStatus, "%s config for %s is not verified", x.Role, x.Version)
		}
	}
	if !report.Ready {
		return v.Err(409, "ROLLBACK_NOT_READY", "verify the rollback chain: %s", report.RollbackReason)
	}
	return nil
}
func (a application) proofKey(version string) string {
	return v.Digest([]any{a.appDigest(), a.artifact(version)})
}
func (e *Engine) artifactProof(ctx context.Context, who, name string, c v.Command) (out *v.ArtifactProof, err error) {
	defer cCatch(&err)
	in := c.Input
	if !cIn(c.Kind, "release", "repair", "adopt") || in.Target == nil || validateCommand(c) != nil || workflow.Target(*in.Target) != nil {
		return nil, nil
	}
	if _, found, gerr := e.cGetOpt(ctx, store.Requests, name); found || gerr != nil {
		return nil, nil
	}
	t := *in.Target
	if spec, _, aerr := e.appSpec(ctx, t); aerr != nil || spec.ArtifactPolicy.Mode != "enforce" {
		return nil, nil
	}
	cTry(e.authorize(ctx, who, t, c.Kind))
	a := cTry(e.application(ctx, who, t))
	cErr(a.busy(), 409, "TARGET_BUSY", "application is busy")
	if c.Kind == "release" {
		cThrow(readinessError(cTry(e.checkArtifacts(ctx, a, in.ReleaseVersion))))
	} else {
		image := ""
		if c.Kind == "repair" && a.state.Stable != nil {
			image = a.state.Stable.Image
		} else if c.Kind == "adopt" && a.artifact(in.ReleaseVersion) != nil {
			image = a.artifact(in.ReleaseVersion).Image
		}
		cErr(image == "", 409, "VERSION_UNAVAILABLE", "no matching version to verify")
		probe, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		if code := e.Registry.CheckImage(probe, t, image); code != "" {
			cErr(true, 409, code, "unable to verify the intended image")
		}
	}
	return &v.ArtifactProof{Key: a.proofKey(in.ReleaseVersion), CheckedAt: e.now()}, nil
}
func (e *Engine) checkProof(a application, req v.Request) error {
	if a.spec.ArtifactPolicy.Mode != "enforce" {
		return nil
	}
	if p := req.ArtifactProof; p == nil || p.Key != a.proofKey(req.Command.Input.ReleaseVersion) {
		return v.Err(409, "ARTIFACT_CHECK_STALE", "request a fresh preview and verify availability again")
	}
	return checkProofTime(req.ArtifactProof, e.now())
}
func checkProofTime(p *v.ArtifactProof, now time.Time) error {
	if p != nil && (p.CheckedAt.After(now) || now.Sub(p.CheckedAt) > 30*time.Second) {
		return v.Err(409, "ARTIFACT_CHECK_STALE", "request a fresh preview and verify availability again")
	}
	return nil
}
func (e *Engine) monitorReadiness(ctx context.Context, t v.Target) (err error) {
	defer cCatch(&err)
	spec, digest := cTry2(e.appSpec(ctx, t))
	if spec.ArtifactPolicy.Mode == "" {
		return nil
	}
	a := application{spec: spec, digest: digest}
	cThrow(e.loadApplicationState(ctx, &a, store.TargetIndex{}))
	if a.state.Stable == nil || a.state.Mode != "active" || a.busy() {
		return nil
	}
	report := cTry(e.checkArtifacts(ctx, a, ""))
	e.cLockedCAS(ctx, t, a.digest, func(_ store.Record, s *v.TargetState) bool {
		if s.Application == nil || v.Digest(*s.Application) != v.Digest(a.state) || !slices.Equal(s.RollbackLimits, a.limits) || s.Run != nil && !s.Run.Finished() {
			return false
		}
		old := s.Readiness
		s.Readiness = &report
		if old == nil || old.Generation != report.Generation || old.RollbackReason != report.RollbackReason || old.Ready != report.Ready || v.Digest(old.Checks) != v.Digest(report.Checks) {
			status := cTern(report.RollbackReady && report.Ready, "Ready", cTern(report.Ready, "NoPreviousVersion", "Unavailable"))
			cThrow(e.emit(ctx, t, &s.Feed, v.DeliveryEvent{Type: "application.rollback_changed", RunID: a.state.Stable.RunID, Version: a.state.Stable.Version, Status: status, Code: report.RollbackReason}))
		}
		return true
	})
	return nil
}
