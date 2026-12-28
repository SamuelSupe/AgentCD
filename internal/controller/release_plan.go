package controller

import (
	"context"
	"errors"
	"math"
	"slices"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/policy"
	"agentcd/internal/store"
	"agentcd/internal/workflow"
)

func (e *Engine) ReleasePlan(ctx context.Context, who string, t v.Target, version string) (v.Preview, error) {
	p, err := e.releasePlan(ctx, who, t, version, nil)
	if err != nil || !p.Allowed {
		return p, err
	}
	if p.Release != nil && p.Release.ArtifactPolicy.Mode == "enforce" {
		report, err := e.RollbackReadiness(ctx, who, t, version)
		if err != nil {
			return p, err
		}
		if issue := readinessError(report); issue != nil {
			p.Add("", "block", "ARTIFACT_UNAVAILABLE", issue.Error())
			p.PreviewDigest = ""
		}
	}
	return p, nil
}
func (e *Engine) releasePlan(ctx context.Context, who string, t v.Target, version string, req *v.Request) (v.Preview, error) {
	var p v.Preview
	a, err := e.application(ctx, who, t)
	if err != nil {
		return p, err
	}
	if !workflow.Version(version) {
		return p, workflow.Invalid("a valid releaseVersion is required")
	}
	if a.state.Mode != "active" {
		return p, v.Err(409, "APP_INACTIVE", "application is %s", a.state.Mode)
	}
	if a.state.RecoveryRun != "" {
		return p, v.Err(409, "RECOVERY_REQUIRED", "finish recovery of %s before another release", a.state.RecoveryRun)
	}
	app := a.spec
	topology := workflow.Topology(app)
	if a.state.TopologyDigest != "" && a.state.TopologyDigest != topology {
		return p, v.Err(409, "TOPOLOGY_CHANGED", "service, route or deployment identity changed")
	}
	index := slices.IndexFunc(app.Versions, func(x v.Artifact) bool { return x.Version == version })
	if index < 0 {
		return p, v.Err(404, "VERSION_NOT_FOUND", "version is not in the application catalog")
	}
	art := app.Versions[index]
	if req != nil {
		if err = e.checkProof(a, *req); err != nil {
			return p, err
		}
	}
	d, ok := e.Driver.(applicationDriver)
	if !ok {
		return p, v.Err(422, "UNSUPPORTED_EXECUTOR", "executor does not support application releases")
	}
	if stable := a.state.Stable; stable != nil {
		if stable.Version == version {
			return p, v.Err(409, "ALREADY_STABLE", "this version is already stable")
		}
		if !a.busy() {
			if err = d.CheckStable(ctx, app, *stable); err != nil {
				return p, err
			}
		}
	}
	if a.state.Previous != nil && a.state.Previous.Version == version && a.state.Previous.ArtifactDigest != v.Digest(art) {
		return p, v.Err(409, "ARTIFACT_CHANGED", "previous version points to a different artifact")
	}
	reuse, err := d.ReuseConfig(ctx, t, art)
	if err != nil {
		return p, err
	}
	slot := a.idleSlot()
	plan, err := workflow.ApplicationPlan(app, art, slot, a.state.Stable == nil, reuse)
	if err != nil {
		return p, err
	}
	candidate := v.VersionRef{Version: version, Image: art.Image, Replicas: art.Replicas, ConfigMap: art.ConfigMap, ArtifactDigest: v.Digest(art), Slot: slot}
	if art.ConfigMap != "" {
		candidate.ConfigDigest = v.Digest(art.Config)
	}
	rel := &v.ReleaseRecord{RollbackLimits: a.limits,
		ApprovalPolicy: app.Approval, ArtifactPolicy: app.ArtifactPolicy, Parent: a.state.LastRelease, Strategy: app.Strategy, ApplicationDigest: a.digest, TopologyDigest: topology,
		Generation: a.state.Generation, Stable: a.state.Stable, Candidate: candidate, Risk: app.Risk,
	}
	p, err = e.preview(ctx, who, t, plan, rel, &a)
	if err != nil {
		return p, err
	}
	if _, err = a.auth.Check(ctx, who, t, v.Action{Type: "release"}); err != nil {
		return p, err
	}
	p.RollbackScope = v.RollbackScope
	p.TemplateRisks, err = policy.TemplateRisks(ctx, a.auth, who, t)
	if err != nil {
		return p, err
	}
	if len(a.limits) > 0 {
		p.Add("", "warning", "EXTERNAL_EFFECTS", "Rollback restores managed Kubernetes resources only. Check prior external receipts and compatibility with the target version.")
	}
	if slices.ContainsFunc(p.TemplateRisks, func(risk v.TemplateRisk) bool { return risk.Effect.Reversibility == "irreversible" }) {
		p.Add("", "warning", "IRREVERSIBLE_TEMPLATE", "Optional irreversible templates are not scheduled by this plan. Executing one separately or during takeover requires an external receipt. Rollback cannot undo it.")
	}
	checkImpact(&p, app)
	p.PreviewDigest = ""
	if p.Allowed {
		p.PreviewDigest = v.Digest(p)
	}
	return p, nil
}

func checkImpact(p *v.Preview, app v.Application) {
	rel := p.Release
	risk := rel.Risk
	if rel.Candidate.Replicas > risk.MaxReplicas {
		p.Add("candidate", "block", "REPLICA_LIMIT", "candidate exceeds the application replica limit")
	}
	if rel.Stable != nil {
		if math.Abs(float64(rel.Candidate.Replicas-rel.Stable.Replicas)) > float64(risk.MaxScaleDelta) {
			p.Add("candidate", "block", "SCALE_DELTA", "replica change from stable exceeds maxScaleDelta")
		}
		weights := app.Percentages
		if app.Strategy == "blueGreen" {
			weights = []int{100}
		}
		prev := 0
		for _, w := range weights {
			if w-prev > risk.MaxStepPercent {
				p.Add("", "block", "TRAFFIC_STEP", "a promotion step exceeds maxStepPercent")
				break
			}
			prev = w
		}
	}
	changed := map[string]bool{}
	for _, im := range p.Impacts {
		if im.Effect == "update" || im.Effect == "create" {
			changed[im.Resource] = true
			if rel.Stable == nil && im.Effect != "create" {
				p.Add(im.StepID, "block", "BOOTSTRAP_CONFLICT", "first release cannot overwrite existing resources")
			}
			if im.Recovery == "additionalPermission" && (risk.OnBreach == "rollback" || risk.OnDecisionTimeout == "rollback") {
				p.Add(im.StepID, "block", "AUTO_ROLLBACK_DENIED", "automatic rollback requires all restore permissions")
			}
		}
	}
	if len(changed) > risk.MaxChangedResources {
		p.Add("", "block", "BLAST_RADIUS", "too many distinct resources would be changed")
	}
}

func (e *Engine) managedTarget(ctx context.Context, t v.Target, state *v.TargetState) (bool, error) {
	if state.Application != nil {
		return true, nil
	}
	_, err := e.DB.Get(ctx, store.Applications, applicationName(t))
	if errors.Is(err, store.NotFound) {
		return false, nil
	}
	return err == nil, err
}

func (e *Engine) startRelease(ctx context.Context, req v.Request, state *v.TargetState, r *v.Run) error {
	in := req.Command.Input
	p, err := e.releasePlan(ctx, req.Subject, req.Target, in.ReleaseVersion, &req)
	if err != nil {
		return err
	}
	for _, f := range p.Findings {
		if f.Severity == "block" {
			return v.Err(409, f.Code, "%s: %s", f.StepID, f.Message)
		}
	}
	if !p.Allowed || in.PreviewDigest != p.PreviewDigest {
		return v.Err(409, "PREVIEW_STALE", "the catalog, stable version, policy or target changed. Request a new release_plan")
	}
	if state.Application == nil {
		state.Application = &v.ApplicationState{Mode: "active"}
	}
	if p.Release.Generation != state.Application.Generation {
		return v.Err(409, "PREVIEW_STALE", "release generation changed")
	}
	p.Release.Approval, err = e.consumeApproval(ctx, p.Release.ApprovalPolicy, req, state)
	if err != nil {
		return err
	}
	r.Baselines, r.Release = p.Baselines, p.Release
	r.Release.Candidate.RunID = r.ID
	r.Release.Result = "InProgress"
	state.Application.LastRelease = r.ID
	state.Run = r
	return e.setPlan(ctx, r, p.Plan, req.Subject)
}

func (e *Engine) manageApplication(ctx context.Context, req v.Request, state *v.TargetState, r *v.Run) error {
	a, err := e.application(ctx, req.Subject, req.Target)
	if err != nil {
		return err
	}
	in := req.Command.Input
	if in.AppDigest != a.appDigest() {
		return v.Err(409, "APP_STALE", "read the current appDigest before changing lifecycle")
	}
	if a.state.RecoveryRun != "" {
		return v.Err(409, "RECOVERY_REQUIRED", "finish recovery before changing lifecycle")
	}
	if a.state.Mode == in.Mode {
		return v.Err(409, "MODE_UNCHANGED", "application is already %s", in.Mode)
	}
	a.state.Generation++
	a.state.Mode = in.Mode
	state.Application = &a.state
	r.AppMode = in.Mode
	r.Plan.Steps = []v.Step{}
	workflow.End(r, v.Completed, e.now())
	state.Run = r
	return nil
}
