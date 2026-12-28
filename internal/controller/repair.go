package controller

import (
	"context"
	"errors"
	"log/slog"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/policy"
	"agentcd/internal/store"
	"agentcd/internal/workflow"
)

func (e *Engine) startRepair(ctx context.Context, req v.Request, s *v.TargetState, r *v.Run) error {
	if reason := inspectable(s); reason != "" {
		return v.Err(409, reason, "repair requires an idle application and a confirmed stable release")
	}
	app, digest, err := e.appSpec(ctx, req.Target)
	if err != nil {
		return err
	}
	if err = e.checkProof(application{spec: app, digest: digest, state: *s.Application}, req); err != nil {
		return err
	}
	if req.Subject == repairActor && app.Patrol.Mode != "auto" {
		return v.Err(409, "POLICY_READ_ONLY", "automatic restoration is disabled")
	}
	ctx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	view, authority, err := e.inspect(ctx, req.Subject, app, digest, s)
	if err != nil {
		return err
	}
	if !view.Allowed {
		return v.Err(409, view.Blocked, "repair not allowed for this observation")
	}
	if view.PreviewDigest != req.Command.Input.PreviewDigest {
		return v.Err(409, "PREVIEW_STALE", "inspect the current stable differences again")
	}
	if req.Subject == repairActor {
		old := s.Inspection
		p := workflow.EffectivePatrol(app.Patrol)
		if old == nil || old.PreviewDigest != view.PreviewDigest || s.FailedRepair == view.PreviewDigest || e.now().Before(old.Since.Add(time.Duration(p.GraceSeconds)*time.Second)) {
			return v.Err(409, "GRACE_PERIOD", "automatic repair needs a persistent, unchanged observation")
		}
	}
	r.Approval, err = e.consumeApproval(ctx, app.Approval, req, s)
	if err != nil {
		return err
	}
	r.Repair = &v.Repair{Preview: view, Actor: req.Subject, ApplicationDigest: digest, PolicyVersion: authority, Deadline: e.now().Add(5 * time.Minute)}
	r.State = v.Running
	r.Plan = v.Plan{Steps: []v.Step{}}
	s.Run = r
	return nil
}

func (e *Engine) scheduleRepair(ctx context.Context, r *v.Run, now time.Time) {
	if e.running[r.ID] || now.Before(e.nextProbe[r.ID]) {
		return
	}
	e.running[r.ID] = true
	e.workers.Go(func() {
		op, cancel := context.WithTimeout(ctx, 15*time.Second)
		observed, err := e.repairAttempt(op, r)
		cancel()
		e.mu.Lock()
		defer e.mu.Unlock()
		delete(e.running, r.ID)
		if ctx.Err() != nil {
			return
		}
		e.nextProbe[r.ID] = e.now().Add(time.Second)
		code := ""
		if err != nil {
			var fault *v.Error
			if errors.As(err, &fault) && fault.Status < 500 {
				code = fault.Code
			}
		}
		if observed == nil && code == "" && !e.now().Before(r.Repair.Deadline) {
			code = "REPAIR_TIMEOUT"
		}
		if observed == nil && code == "" {
			return
		}
		if err = e.finishRepair(ctx, r, observed, code); err != nil {
			slog.Warn("repair checkpoint deferred", "run", r.ID, "error", safe(err))
		}
		e.queueTarget(r.Target.ID())
	})
}

// Admission stores only the approved differences. Leadership, authorization,
// stable identity and runtime policy are fenced again immediately before
// each conditional workload write, including the first attempt after restart.
func (e *Engine) repairAttempt(ctx context.Context, r *v.Run) (*v.Inspection, error) {
	job := r.Repair
	check := func() (v.Application, *v.VersionRef, error) {
		if !e.now().Before(job.Deadline) {
			return v.Application{}, nil, v.Err(409, "REPAIR_TIMEOUT", "stable verification deadline elapsed")
		}
		if err := e.stillLeader(ctx); err != nil {
			return v.Application{}, nil, err
		}
		_, s, err := e.target(ctx, r.Target, false)
		if err != nil {
			return v.Application{}, nil, err
		}
		if s.Run == nil || s.Run.ID != r.ID || s.Run.Finished() || s.Run.Subject != job.Actor || s.Run.Repair == nil ||
			v.Digest(s.Run.Repair) != v.Digest(job) || s.Application == nil || s.Application.Mode != "active" || s.Application.Stable == nil ||
			s.Application.Generation != job.Preview.Generation || s.Application.Stable.RunID != job.Preview.StableRunID || s.Application.RecoveryRun != "" {
			return v.Application{}, nil, v.Err(409, "PREVIEW_STALE", "the approved stable release changed")
		}
		app, digest, err := e.appSpec(ctx, r.Target)
		if errors.Is(err, store.NotFound) {
			return app, nil, v.Err(409, "APP_NOT_FOUND", "application declaration removed")
		}
		if err != nil {
			return app, nil, err
		}
		if digest != job.ApplicationDigest || workflow.Topology(app) != s.Application.TopologyDigest || app.Patrol.Mode != "approval" && app.Patrol.Mode != "auto" || job.Actor == repairActor && app.Patrol.Mode != "auto" {
			return app, nil, v.Err(409, "POLICY_CHANGED", "application policy or topology changed")
		}
		authority, err := e.repairAuthority(ctx, job.Actor, app, *s.Application.Stable, job.Preview.Differences)
		if err != nil {
			return app, nil, err
		}
		fingerprint := v.Digest([]any{r.Target, digest, s.Application, driftFields(job.Preview), job.Actor, authority})
		if authority != job.PolicyVersion || fingerprint != job.Preview.PreviewDigest {
			return app, nil, v.Err(409, "PREVIEW_STALE", "approved repair scope or authority changed")
		}
		if app.Approval.Required() > 0 {
			auth, err := policy.Snapshot(ctx, e.Policy)
			if err != nil {
				return app, nil, err
			}
			if err = e.forwardApproval(ctx, auth, r.Target, job.Actor, app.Approval, r.Approval); err != nil {
				return app, nil, err
			}
		}
		// This is also the executor's final callback before each write.
		now := e.now()
		if !now.Before(job.Deadline) {
			return app, nil, v.Err(409, "REPAIR_TIMEOUT", "stable verification deadline elapsed")
		}
		if !app.Approval.Open(now) {
			return app, nil, v.Err(409, "WINDOW_CLOSED", "change window closed before repair")
		}
		return app, s.Application.Stable, nil
	}
	app, stable, err := check()
	if err != nil {
		return nil, err
	}
	d, ok := e.Driver.(patrolDriver)
	if !ok {
		return nil, v.Err(422, "UNSUPPORTED_EXECUTOR", "executor cannot repair applications")
	}
	return d.RepairStable(ctx, app, *stable, job.Preview, r.ID, func() error { _, _, err := check(); return err })
}

func (e *Engine) finishRepair(ctx context.Context, before *v.Run, observed *v.Inspection, code string) error {
	row, state, err := e.target(ctx, before.Target, false)
	if err != nil {
		return err
	}
	r := state.Run
	if r == nil || r.ID != before.ID || r.Finished() || r.Repair == nil {
		return nil
	}
	if state.Pending != nil {
		row, err = e.project(ctx, row, &state)
		if err != nil {
			return err
		}
	}
	now := e.now()
	result := v.Completed
	if code != "" {
		result = v.Failed
		r.Repair.Error = code
		state.FailedRepair = r.Repair.Preview.PreviewDigest
	} else {
		state.FailedRepair = ""
		if observed == nil || observed.Status != "Healthy" || observed.Health != "Healthy" || len(observed.Differences) > 0 {
			return errors.New("stable repair not verified")
		}
		recovered := *observed
		recovered.Mode, recovered.Target, recovered.Generation = r.Repair.Preview.Mode, r.Target, r.Repair.Preview.Generation
		recovered.StableRunID, recovered.StableVersion, recovered.StableImage = r.Repair.Preview.StableRunID, r.Repair.Preview.StableVersion, r.Repair.Preview.StableImage
		recovered.ObservedVersion = recovered.StableVersion
		for i := range recovered.Running {
			recovered.Running[i].Version = recovered.StableVersion
		}
		recovered.CheckedAt, recovered.Since = now, now
		recovered.Blocked = "NO_DRIFT"
		recovered.Differences = []v.Difference{}
		if _, err = e.recordInspection(ctx, &state, recovered); err != nil {
			return err
		}
	}
	r.Event(now, r.Subject, "repair"+result, "", code)
	workflow.End(r, result, now)
	row, err = e.save(ctx, row, &state)
	if err != nil {
		return err
	}
	if _, err = e.project(ctx, row, &state); err != nil {
		return err
	}
	e.retire(r, row.Name)
	return nil
}
