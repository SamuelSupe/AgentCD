package controller

import (
	"context"
	"errors"
	"slices"
	"strconv"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/workflow"
)

type patrolDriver interface {
	ObserveStable(context.Context, v.Application, v.VersionRef) (v.Inspection, error)
	RepairStable(context.Context, v.Application, v.VersionRef, v.Inspection, string, func() error) (*v.Inspection, error)
}

func inspectable(s *v.TargetState) string {
	switch {
	case s.Pending != nil || len(s.AdoptionClaims) > 0:
		return "COMMAND_PENDING"
	case s.Run != nil && (!s.Run.Finished() || s.Run.Control.Mode == v.Draining || len(s.Run.Blockers()) > 0):
		return "TARGET_BUSY"
	case s.Application == nil:
		return "NO_STABLE_VERSION"
	case s.Application.Mode != "active":
		return "APP_INACTIVE"
	case s.Application.RecoveryRun != "":
		return "RECOVERY_REQUIRED"
	case s.Application.Stable == nil:
		return "NO_STABLE_VERSION"
	}
	return ""
}

func driftFields(view v.Inspection) []v.Difference {
	out := make([]v.Difference, 0, len(view.Differences))
	for _, d := range view.Differences {
		if !d.HealthOnly {
			out = append(out, d)
		}
	}
	return out
}

func (e *Engine) repairAuthority(ctx context.Context, who string, app v.Application, stable v.VersionRef, diffs []v.Difference) (string, error) {
	auth, err := e.readAccess(ctx, who, app.Target)
	if err != nil {
		return "", err
	}
	grant, err := auth.Check(ctx, who, app.Target, v.Action{Type: "repair"})
	if err != nil {
		return "", err
	}
	versions := []string{grant.Version}
	changed := map[v.Resource]bool{}
	for _, d := range diffs {
		if d.HealthOnly {
			continue
		}
		if !d.Repairable {
			return "", v.Err(409, "MANUAL_INTERVENTION", "unsafe or unsupported drift")
		}
		if d.Field == "replicas" {
			n, err := strconv.Atoi(d.Actual)
			if err != nil || n < 0 || n > stable.Replicas+app.Risk.MaxScaleDelta || n < stable.Replicas-app.Risk.MaxScaleDelta {
				return "", v.Err(409, "RISK_LIMIT", "restoring replicas exceeds the current scale limit")
			}
		}
		changed[d.Resource] = true
	}
	if len(changed) == 0 || len(changed) > app.Risk.MaxChangedResources || stable.Replicas > app.Risk.MaxReplicas {
		return "", v.Err(409, "RISK_LIMIT", "repair exceeds current application limits")
	}
	for _, action := range workflow.StableActions(app, stable) {
		if !changed[action.Resource()] {
			continue
		}
		grant, err = auth.Check(ctx, who, app.Target, action)
		if err != nil {
			return "", err
		}
		versions = append(versions, grant.Version)
		delete(changed, action.Resource())
	}
	if len(changed) != 0 {
		return "", v.Err(409, "MANUAL_INTERVENTION", "drift outside stable resources")
	}
	return v.Digest(versions), nil
}

func (e *Engine) Inspect(ctx context.Context, who string, t v.Target) (v.Inspection, error) {
	s, err := e.retainedState(ctx, who, t)
	if err != nil {
		return v.Inspection{}, err
	}
	app, digest, err := e.appSpec(ctx, t)
	if err != nil {
		return v.Inspection{}, err
	}
	view, _, err := e.inspect(ctx, who, app, digest, &s)
	return view, err
}

func (e *Engine) inspect(ctx context.Context, who string, app v.Application, digest string, s *v.TargetState) (v.Inspection, string, error) {
	now := e.now()
	mode := workflow.EffectivePatrol(app.Patrol).Mode
	v0 := v.Inspection{Target: app.Target, Health: "Unknown", Status: "Skipped", Mode: mode, CheckedAt: now, Since: now, Differences: []v.Difference{}}
	if why := inspectable(s); why != "" {
		v0.Blocked = why
		return v0, "", nil
	}
	ref := *s.Application.Stable
	v0.Generation, v0.StableImage, v0.StableVersion, v0.StableRunID = s.Application.Generation, ref.Image, ref.Version, ref.RunID
	if s.Application.TopologyDigest != workflow.Topology(app) {
		v0.Blocked, v0.Status = "TOPOLOGY_CHANGED", "Drifted"
		v0.Differences = append(v0.Differences, v.Difference{Resource: v.Resource{Kind: "DeliveryApplication", Name: applicationName(app.Target)}, Field: "topology", Expected: s.Application.TopologyDigest, Actual: workflow.Topology(app)})
		return v0, "", nil
	}
	d, ok := e.Driver.(patrolDriver)
	if !ok {
		return v0, "", v.Err(422, "UNSUPPORTED_EXECUTOR", "executor cannot inspect stable resources")
	}
	view, err := d.ObserveStable(ctx, app, ref)
	if err != nil {
		v0.Blocked, v0.Status = "OBSERVATION_UNAVAILABLE", "Unknown"
		return v0, "", err
	}
	view.Target, view.CheckedAt, view.Since, view.Mode = app.Target, now, now, mode
	view.Generation, view.StableImage, view.StableVersion, view.StableRunID = v0.Generation, ref.Image, ref.Version, ref.RunID
	if view.Differences == nil {
		view.Differences = []v.Difference{}
	}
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
	var policyVersion string
	switch {
	case view.Status == "Healthy":
		view.Blocked = "NO_DRIFT"
	case view.Status != "Drifted" || len(fields) == 0:
		view.Blocked = "HEALTH_ONLY"
	case who == repairActor && (app.Approval.Required() > 0 || app.Approval.Mode == "evidence"):
		view.Blocked = "APPROVAL_REQUIRED"
	case who == repairActor && !app.Approval.Open(now):
		view.Blocked = "WINDOW_CLOSED"
	case mode == "ignore" || mode == "notify":
		view.Blocked = "POLICY_READ_ONLY"
	case ref.Adopted != nil || slices.ContainsFunc(fields, func(d v.Difference) bool { return !d.Repairable }):
		view.Blocked = "MANUAL_INTERVENTION"
	case who == repairActor && mode == "approval":
		// A shared event cannot predict the reviewing agent's resource grants.
		view.Blocked = "CONFIRMATION_REQUIRED"
	default:
		policyVersion, err = e.repairAuthority(ctx, who, app, ref, fields)
		if err != nil {
			var fault *v.Error
			if !errors.As(err, &fault) || fault.Status >= 500 {
				return view, "", err
			}
			view.Blocked = fault.Code
		} else {
			view.Allowed = true
			view.PreviewDigest = v.Digest([]any{app.Target, digest, s.Application, fields, who, policyVersion})
		}
	}
	// A denied or materially different grant cannot count towards the
	// automatic repair grace period. It is still the same drift incident.
	if old := s.Inspection; who == repairActor && old != nil && mode == "auto" && old.PreviewDigest != view.PreviewDigest {
		view.Since = now
	}
	return view, policyVersion, nil
}

func sameObservation(a, b v.Inspection) bool {
	return a.Generation == b.Generation && a.StableRunID == b.StableRunID && a.Mode == b.Mode && a.Status == b.Status && slices.Equal(driftFields(a), driftFields(b))
}

// A pin may share an image with a different configuration. Do not guess
// when the live combination does not uniquely identify a version.
func observedVersions(view *v.Inspection, ref v.VersionRef, app v.Application, records []v.Registration) {
	var catalog map[[2]string]string
	match := func(image, cfg string) string {
		if image == "" {
			return ""
		}
		if image == ref.Image && cfg == ref.ConfigMap {
			return ref.Version
		}
		if catalog == nil {
			catalog = map[[2]string]string{}
			a := application{spec: app}
			if err := a.attachCatalog(records); err != nil {
				return ""
			}
			for _, item := range a.spec.Versions {
				key := [2]string{item.Image, item.ConfigMap}
				if _, seen := catalog[key]; seen {
					catalog[key] = ""
				} else {
					catalog[key] = item.Version
				}
			}
		}
		return catalog[[2]string{image, cfg}]
	}
	view.ObservedVersion = match(view.ObservedImage, view.ObservedConfig)
	for i := range view.Running {
		p := &view.Running[i]
		p.Version = match(p.Image, p.ConfigMap)
	}
}
