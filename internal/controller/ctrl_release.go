package controller

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/executor"
	"agentcd/internal/policy"
	"agentcd/internal/store"
	"agentcd/internal/workflow"
)

type (
	previewDriver interface {
		Preview(context.Context, *v.Preview) error
	}
	adoptionDriver interface {
		InspectAdoption(context.Context, v.Application, string) (v.VersionRef, error)
	}
	adoptionDiscovery interface {
		AdoptionCandidate(context.Context, v.Application, v.Slot) (*v.AdoptionCandidate, error)
	}
)

func cAddIf(p *v.Preview, cond bool, step, sev, code, msg string) {
	if cond {
		p.Add(step, sev, code, msg)
	}
}
func cDecodeBinding(row store.Record) (b v.Binding, s v.BindingState) {
	cThrow(row.Decode(&b, &s))
	return b, s
}
func (e *Engine) ReleasePlan(ctx context.Context, who string, t v.Target, version string) (p v.Preview, err error) {
	defer cCatch(&err)
	p = e.cReleasePlan(ctx, who, t, version, nil)
	if p.Allowed && p.Release != nil && p.Release.ArtifactPolicy.Mode == "enforce" {
		if issue := readinessError(cTry(e.RollbackReadiness(ctx, who, t, version))); issue != nil {
			p.Add("", "block", "ARTIFACT_UNAVAILABLE", issue.Error())
			p.PreviewDigest = ""
		}
	}
	return p, nil
}
func (e *Engine) cReleasePlan(ctx context.Context, who string, t v.Target, version string, req *v.Request) v.Preview {
	a := cTry(e.application(ctx, who, t))
	cInv(!workflow.Version(version), "a valid releaseVersion is required")
	app, topology := a.spec, workflow.Topology(a.spec)
	cErr(a.state.Mode != "active", 409, "APP_INACTIVE", "application is "+a.state.Mode)
	cErr(a.state.RecoveryRun != "", 409, "RECOVERY_REQUIRED", "finish recovery of "+a.state.RecoveryRun+" before another release")
	cErr(a.state.TopologyDigest != "" && a.state.TopologyDigest != topology, 409, "TOPOLOGY_CHANGED", "service, route or deployment identity changed")
	art := a.artifact(version)
	cErr(art == nil, 404, "VERSION_NOT_FOUND", "version is not in the application catalog")
	if req != nil {
		cThrow(e.checkProof(a, *req))
	}
	d := cDriver[applicationDriver](e.Driver, 422, "UNSUPPORTED_EXECUTOR", "executor does not support application releases")
	if stable := a.state.Stable; stable != nil {
		cErr(stable.Version == version, 409, "ALREADY_STABLE", "this version is already stable")
		if !a.busy() {
			cThrow(d.CheckStable(ctx, app, *stable))
		}
	}
	artDigest := v.Digest(*art)
	cErr(a.state.Previous != nil && a.state.Previous.Version == version && a.state.Previous.ArtifactDigest != artDigest, 409, "ARTIFACT_CHANGED", "previous version points to a different artifact")
	reuse, slot := cTry(d.ReuseConfig(ctx, t, *art)), a.idleSlot()
	plan := cTry(workflow.ApplicationPlan(app, *art, slot, a.state.Stable == nil, reuse))
	candidate := v.VersionRef{Version: version, Image: art.Image, Replicas: art.Replicas, ConfigMap: art.ConfigMap, ArtifactDigest: artDigest, Slot: slot, ConfigDigest: cTern(art.ConfigMap != "", v.Digest(art.Config), "")}
	rel := &v.ReleaseRecord{RollbackLimits: a.limits, ApprovalPolicy: app.Approval, ArtifactPolicy: app.ArtifactPolicy, Parent: a.state.LastRelease, Strategy: app.Strategy, ApplicationDigest: a.digest, TopologyDigest: topology, Generation: a.state.Generation, Stable: a.state.Stable, Candidate: candidate, Risk: app.Risk}
	p := cTry(e.preview(ctx, who, t, plan, rel, &a))
	cTry(a.auth.Check(ctx, who, t, v.Action{Type: "release"}))
	p.RollbackScope, p.TemplateRisks = v.RollbackScope, cTry(policy.TemplateRisks(ctx, a.auth, who, t))
	cAddIf(&p, len(a.limits) > 0, "", "warning", "EXTERNAL_EFFECTS", "Rollback restores managed Kubernetes resources only. Check prior external receipts and compatibility with the target version.")
	cAddIf(&p, slices.ContainsFunc(p.TemplateRisks, func(risk v.TemplateRisk) bool { return risk.Effect.Reversibility == "irreversible" }), "", "warning", "IRREVERSIBLE_TEMPLATE", "Optional irreversible templates are not scheduled by this plan. Executing one separately or during takeover requires an external receipt. Rollback cannot undo it.")
	checkImpact(&p, app)
	p.PreviewDigest = cTern(p.Allowed, v.Digest(p), "")
	return p
}
func checkImpact(p *v.Preview, app v.Application) {
	rel, risk := p.Release, p.Release.Risk
	cAddIf(p, rel.Candidate.Replicas > risk.MaxReplicas, "candidate", "block", "REPLICA_LIMIT", "candidate exceeds the application replica limit")
	if rel.Stable != nil {
		cAddIf(p, math.Abs(float64(rel.Candidate.Replicas-rel.Stable.Replicas)) > float64(risk.MaxScaleDelta), "candidate", "block", "SCALE_DELTA", "replica change from stable exceeds maxScaleDelta")
		prev := 0
		for _, w := range cTern(app.Strategy == "blueGreen", []int{100}, app.Percentages) {
			if w-prev > risk.MaxStepPercent {
				p.Add("", "block", "TRAFFIC_STEP", "a promotion step exceeds maxStepPercent")
				break
			}
			prev = w
		}
	}
	changed := map[string]bool{}
	for _, im := range p.Impacts {
		if cIn(im.Effect, "update", "create") {
			changed[im.Resource] = true
			cAddIf(p, rel.Stable == nil && im.Effect != "create", im.StepID, "block", "BOOTSTRAP_CONFLICT", "first release cannot overwrite existing resources")
			cAddIf(p, im.Recovery == "additionalPermission" && (risk.OnBreach == "rollback" || risk.OnDecisionTimeout == "rollback"), im.StepID, "block", "AUTO_ROLLBACK_DENIED", "automatic rollback requires all restore permissions")
		}
	}
	cAddIf(p, len(changed) > risk.MaxChangedResources, "", "block", "BLAST_RADIUS", "too many distinct resources would be changed")
}
func (e *Engine) cStartRelease(ctx context.Context, req v.Request, state *v.TargetState, r *v.Run) {
	p := e.cReleasePlan(ctx, req.Subject, req.Target, req.Command.Input.ReleaseVersion, &req)
	for _, f := range p.Findings {
		cReq(f.Severity == "block", v.Err(409, f.Code, "%s: %s", f.StepID, f.Message))
	}
	cErr(!p.Allowed || req.Command.Input.PreviewDigest != p.PreviewDigest, 409, "PREVIEW_STALE", "the catalog, stable version, policy or target changed. Request a new release_plan")
	if state.Application == nil {
		state.Application = &v.ApplicationState{Mode: "active"}
	}
	cErr(p.Release.Generation != state.Application.Generation, 409, "PREVIEW_STALE", "release generation changed")
	p.Release.Approval, p.Release.Candidate.RunID, p.Release.Result = cTry(e.consumeApproval(ctx, p.Release.ApprovalPolicy, req, state)), r.ID, "InProgress"
	r.Baselines, r.Release, state.Application.LastRelease, state.Run = p.Baselines, p.Release, r.ID, r
	cThrow(e.setPlan(ctx, r, p.Plan, req.Subject))
}
func (e *Engine) cManageApp(ctx context.Context, req v.Request, state *v.TargetState, r *v.Run) {
	a, in := cTry(e.application(ctx, req.Subject, req.Target)), req.Command.Input
	cErr(in.AppDigest != a.appDigest(), 409, "APP_STALE", "read the current appDigest before changing lifecycle")
	cErr(a.state.RecoveryRun != "", 409, "RECOVERY_REQUIRED", "finish recovery before changing lifecycle")
	cErr(a.state.Mode == in.Mode, 409, "MODE_UNCHANGED", "application is already "+in.Mode)
	a.state.Generation++
	a.state.Mode, state.Application, r.AppMode, r.Plan.Steps, state.Run = in.Mode, &a.state, in.Mode, []v.Step{}, r
	workflow.End(r, v.Completed, e.now())
}

// Release state transitions, promotion verification, and preview projection.

func requiresManagedPlan(a v.Action) bool { return !a.ReadOnly() && !cIn(a.Type, "job", "rollback") }
func releaseCommand(r *v.Run, in v.Input) (err error) {
	defer cCatch(&err)
	cConf(in.Action != nil && requiresManagedPlan(*in.Action), r, "MANAGED_APPLICATION", "managed releases preserve the approved plan and every verification gate")
	cConf(in.Decision == "continue" && (cBlank(in.Reason) || len(in.EvidenceRefs) == 0), r, "EVIDENCE_REQUIRED", "managed continuation requires an external reason and evidence references")
	cConf(in.Decision == "takeover", r, "GATE_REQUIRED", "take over with run_control to keep this gate open for handback")
	cConf(r.Restore != nil && r.Restore.State == v.Running && in.Control == "cancel", r, "ROLLBACK_ACTIVE", "pause or take over recovery instead of abandoning the restore cursor")
	cConf(r.Release.Incident != nil && r.Restore == nil && (in.Decision == "continue" || cIn(in.Control, "resume", "handback")), r, "CIRCUIT_OPEN", "the release was stopped by a risk policy. Restore the previous version")
	return nil
}
func checkHistoricalRestore(app *v.ApplicationState, source *v.Run) (err error) {
	defer cCatch(&err)
	cConf(app == nil || source.Release == nil, source, "MANAGED_APPLICATION", "restore a release of this registered application")
	cConf(app.RecoveryRun != "" && app.RecoveryRun != source.ID, source, "RECOVERY_REQUIRED", "another recovery is pending")
	if app.RecoveryRun == "" {
		cConf(app.Stable == nil || app.Stable.RunID != source.ID || source.Release.PromotedAt == nil, source, "STALE_RELEASE", "only the current stable release can be reversed")
		cConf(source.Release.Stable == nil, source, "NO_PREVIOUS_VERSION", "bootstrap has no previous stable version")
	}
	return nil
}
func prepareHistoricalRestore(state *v.TargetState, r, source *v.Run) (err error) {
	defer cCatch(&err)
	app := state.Application
	cThrow(checkHistoricalRestore(app, source))
	rel := clone(*source.Release)
	rel.Parent, rel.PromotedAt, rel.RestoredAt, rel.Protection, rel.FinalOutcome, rel.RollbackLimits, rel.Generation, rel.Result = app.LastRelease, nil, nil, nil, nil, state.RollbackLimits, app.Generation, "Restoring"
	app.LastRelease, r.Release = r.ID, &rel
	return nil
}
func commitRelease(before *v.Run, state *v.TargetState) (err error) {
	defer cCatch(&err)
	r := state.Run
	if r == nil || r.Release == nil || !r.Finished() || before != nil && before.ID == r.ID && before.Finished() {
		return nil
	}
	rel, app := r.Release, state.Application
	cReq(app == nil || app.LastRelease != r.ID, errors.New("inconsistent release head"))
	if rel.Result == "Adopted" {
		cReq(r.State != v.Completed || app.Stable == nil || app.Stable.Adopted == nil || app.Stable.RunID != r.ID || rel.PromotedAt != nil || rel.Stable != nil || r.Restore != nil, errors.New("inconsistent adoption"))
		return nil
	}
	app.RecoveryRun = ""
	switch {
	case r.State == v.Completed && r.Restore == nil:
		cReq(rel.Incident != nil || !approvedRelease(r) || app.Generation != rel.Generation || r.EndedAt == nil, errors.New("incomplete release reached promotion"))
		app.Previous, app.Stable, app.TopologyDigest, rel.PromotedAt, rel.Result = app.Stable, &rel.Candidate, rel.TopologyDigest, r.EndedAt, "Promoted"
		r.Event(*r.EndedAt, r.Subject, "promoted", "", rel.Candidate.Version)
	case r.State == v.Completed && r.Restore != nil && r.Restore.State == v.Completed:
		rel.Result, rel.RestoredAt = "Restored", r.EndedAt
		if app.Stable != nil && app.Stable.RunID == rel.Candidate.RunID {
			app.Previous, app.Stable = app.Stable, rel.Stable
			if app.Stable == nil {
				app.TopologyDigest = ""
			}
		}
		restored := "unreleased"
		if app.Stable != nil {
			restored = app.Stable.Version
		}
		r.Event(*r.EndedAt, r.Restore.Actor, "restored", "", restored)
	default:
		rel.Result = "NotPromoted"
		if r.Restore != nil || len(workflow.RestoreOrder(r)) > 0 {
			app.RecoveryRun, rel.Result = r.ID, "RecoveryRequired"
		}
	}
	app.Generation++
	rel.Protection = nil
	return nil
}
func continued(a *v.Attempt) bool {
	return a != nil && !a.Manual && a.UndoOf == "" && a.Type == "decision" && a.State == v.Succeeded && a.Decision == "continue" && a.DecidedBy != "" && !cBlank(a.DecisionReason) && len(a.EvidenceRefs) > 0 && (a.BusinessVerdict == "" || a.BusinessVerdict == "Passed")
}
func approvedRelease(r *v.Run) bool {
	return len(r.Plan.Steps) > 0 && continued(workflow.Latest(r, "review100")) && !slices.ContainsFunc(r.Plan.Steps, func(s v.Step) bool {
		a := workflow.Latest(r, s.ID)
		return a == nil || a.State != v.Succeeded || s.Action.Type == "decision" && !continued(a)
	})
}
func (e *Engine) cCheckReleaseTask(ctx context.Context, auth policy.Access, t *executor.Task) {
	if t.Undo != nil {
		return
	}
	if t.Release == nil {
		if requiresManagedPlan(t.Action) {
			_, ok := cTry2(e.cGetOpt(ctx, store.Applications, applicationName(t.Target)))
			cErr(ok, 409, "MANAGED_APPLICATION", "target now requires a managed release")
		}
		return
	}
	if !t.Action.ReadOnly() {
		_, digest, aerr := e.appSpec(ctx, t.Target)
		cErr(aerr != nil || digest != t.Release.ApplicationDigest, 409, "APP_STALE", "application definition changed during release")
		e.cForwardApproval(ctx, auth, t.Target, t.Actor, t.Release.ApprovalPolicy, t.Release.Approval)
		cTry(auth.Check(ctx, t.Actor, t.Target, v.Action{Type: "release"}))
	}
}
func (e *Engine) verifyRelease(ctx context.Context, r *v.Run, now time.Time) (bool, error) {
	if r.Release == nil || r.State != v.Completed || !r.Finished() {
		return false, nil
	}
	rel := r.Release
	err := func() (err error) {
		defer cCatch(&err)
		app, digest, aerr := e.appSpec(ctx, r.Target)
		cErr(errors.Is(aerr, store.NotFound), 409, "APP_STALE", "application definition changed during release")
		cThrow(aerr)
		cErr(workflow.Topology(app) != rel.TopologyDigest || r.Restore == nil && digest != rel.ApplicationDigest, 409, "APP_STALE", "application definition changed during release")
		cThrow(e.Driver.Verify(ctx, r))
		if expected := cTern(r.Restore != nil, rel.Stable, &rel.Candidate); expected != nil {
			cThrow(cDriver[applicationDriver](e.Driver, 503, "EXECUTOR_UNAVAILABLE", "missing lifecycle executor").CheckStable(ctx, app, *expected))
		}
		cErr(r.Restore == nil && !approvedRelease(r), 409, "GATE_REQUIRED", "promotion gates are incomplete")
		return nil
	}()
	if err == nil || ctx.Err() != nil || cErrClient(err) == nil {
		return false, cTern(ctx.Err() != nil, ctx.Err(), err)
	}
	if r.Restore != nil {
		r.Restore.State = v.Failed
		workflow.End(r, v.Failed, now)
		r.Event(now, r.Restore.Actor, "restoreVerificationFailed", "", safe(err))
	} else {
		r.EndedAt = nil
		e.trip(r, now, "verifyStable", "PROMOTION_BLOCKED", safe(err))
	}
	return true, nil
}
func (e *Engine) preview(ctx context.Context, who string, t v.Target, plan v.Plan, rel *v.ReleaseRecord, app *application) (p v.Preview, err error) {
	defer cCatch(&err)
	p, auth := v.Preview{Release: rel, Target: t, Plan: plan, Allowed: true, Impacts: []v.Impact{}, Findings: []v.Finding{}}, app.auth
	issue := func(id string, ierr error) {
		if ierr != nil {
			fault := cErrClient(ierr)
			cReq(fault == nil, ierr)
			p.Add(id, "block", fault.Code, fault.Message)
		}
	}
	_, serr := auth.Check(ctx, who, p.Target, v.Action{Type: "submit"})
	issue("", serr)
	for i, s := range p.Plan.Steps {
		g, gerr := auth.Check(ctx, who, p.Target, s.Action)
		issue(s.ID, gerr)
		if tr, limits := s.Action.Traffic, g.TrafficGate; tr != nil && limits != nil && *tr.Percent > limits.AfterPercent {
			prior, approved := false, false
			for _, prev := range p.Plan.Steps[:i] {
				if prev.Action.Type == "traffic" && prev.Action.Name == s.Action.Name {
					prior, approved = true, false
				}
				approved = approved || prior && prev.Action.Type == "decision"
			}
			cAddIf(&p, !approved, s.ID, "block", "GATE_REQUIRED", "this traffic weight needs a prior stage and an external decision")
		}
		im := v.Impact{StepID: s.ID, Type: s.Action.Type, Effect: cTern(cIn(s.Action.Type, "decision", "wait"), "gate", cTern(s.Action.Type == "rollback", "rollback", "read")), Recovery: cTern(s.Action.Type == "rollback", "recordedFields", "none"), PolicyVersion: g.Version}
		if obj := s.Action.Resource(); obj.Kind != "" {
			im.Resource = obj.String()
		}
		if img := s.Action.Image; img != "" {
			if _, digest, pinned := strings.Cut(img, "@"); pinned && policy.PinnedImage(img) {
				im.ImageDigest = digest
			} else {
				p.Add(s.ID, "warning", "MUTABLE_IMAGE", "the registry digest is unknown. Pin the image to reproduce the exact artifact")
			}
		}
		needs := workflow.Needs(p.Plan, i)
		cAddIf(&p, s.Retries > 0 || i > 0 && (len(needs) != 1 || needs[0] != p.Plan.Steps[i-1].ID), s.ID, "warning", "CONDITIONAL_PROJECTION", "projected in declaration order for one attempt. Decisions, parallel execution and retries can change the outcome")
		p.Impacts = append(p.Impacts, im)
	}
	cAddIf(&p, p.Plan.Protect != nil, "", "info", "GRACE_PERIOD_ONLY", "A fixed grace period does not establish that connections are idle.")
	if p.Allowed {
		issue("", policy.CheckPlan(ctx, auth, who, p.Target, p.Plan))
	}
	if !p.Allowed {
		return p, nil
	}
	cAddIf(&p, app.busy(), "", "block", "TARGET_BUSY", "an unfinished run owns the target")
	cThrow(cDriver[previewDriver](e.Driver, 422, "PREVIEW_UNSUPPORTED", "executor cannot project managed resources").Preview(ctx, &p))
	for i := range p.Impacts {
		if im := &p.Impacts[i]; cIn(im.Effect, "update", "create") {
			c := v.Change{Resource: p.Plan.Steps[i].Action.Resource(), Before: im.Before, After: im.After, Created: im.Effect == "create"}
			_, denied := auth.Check(ctx, who, p.Target, v.Action{Type: "rollback"})
			if denied == nil {
				denied = policy.CheckRestore(ctx, auth, who, p.Target, &c)
			}
			if denied != nil {
				fault := cErrClient(denied)
				cReq(fault == nil || fault.Status != 403, denied)
				im.Recovery = "additionalPermission"
				p.Add(im.StepID, "warning", "ROLLBACK_PERMISSION_REQUIRED", fmt.Sprintf("current actor cannot restore %s with the current grants", im.Resource))
			}
		}
	}
	return p, nil
}

// Adoption.

func (a *application) canAdopt() bool {
	return !a.busy() && a.state.Mode == "active" && a.state.Stable == nil && a.state.LastRelease == "" && a.state.RecoveryRun == ""
}
func checkClaim(row store.Record, t v.Target, b v.Baseline) error {
	var binding v.Binding
	var status v.BindingState
	if row.Decode(&binding, &status) != nil || binding.Target != t || binding.Resource != b.Resource || status.RetiredUID != "" || status.UID != "" && status.UID != b.UID {
		return v.Err(409, "OWNERSHIP_CONFLICT", "%s has a different owner or identity", b.Resource)
	}
	return nil
}
func (e *Engine) cEnsureClaim(ctx context.Context, t v.Target, b v.Baseline) (store.Record, error) {
	row, err := store.Ensure(ctx, e.DB, store.Bindings, b.Resource.BindingName(t.Namespace), v.Binding{Target: t, Resource: b.Resource})
	if err == nil {
		err = checkClaim(row, t, b)
	}
	return row, err
}
func (e *Engine) adoptionCandidates(ctx context.Context, who string, a application) (out []v.AdoptionCandidate, err error) {
	defer cCatch(&err)
	d, ok := e.Driver.(adoptionDiscovery)
	t := a.spec.Target
	if _, aerr := a.auth.Check(ctx, who, t, v.Action{Type: "adopt"}); !ok || !a.canAdopt() || aerr != nil {
		return nil, nil
	}
	out = []v.AdoptionCandidate{}
	for _, slot := range a.spec.Slots {
		if _, aerr := a.auth.Check(ctx, who, t, v.Action{Type: "deploy", Name: slot.Deployment}); aerr != nil {
			continue
		}
		item, r := cTry(d.AdoptionCandidate(ctx, a.spec, slot)), v.Resource{Kind: "Deployment", Name: slot.Deployment}
		if item == nil {
			continue
		}
		if row, found := cTry2(e.cGetOpt(ctx, store.Bindings, r.BindingName(t.Namespace))); found && checkClaim(row, t, v.Baseline{Resource: r, UID: item.UID}) != nil {
			continue
		}
		item.MatchingVersions = []string{}
		for _, art := range a.spec.Versions {
			if art.Image == item.Image && art.Replicas == item.Replicas {
				item.MatchingVersions = append(item.MatchingVersions, art.Version)
			}
		}
		out = append(out, *item)
	}
	return out, nil
}
func (e *Engine) AdoptionPlan(ctx context.Context, who string, t v.Target, version string) (p v.AdoptPlan, err error) {
	defer cCatch(&err)
	p, _ = e.cAdoptionPlan(ctx, who, t, version)
	return p, nil
}
func (e *Engine) cAdoptionPlan(ctx context.Context, who string, t v.Target, version string) (v.AdoptPlan, application) {
	a := cTry(e.application(ctx, who, t))
	cTry(a.auth.Check(ctx, who, t, v.Action{Type: "adopt"}))
	cErr(!a.canAdopt(), 409, "ADOPTION_CONFLICT", "adoption requires an idle active application with no release history or recovery lock")
	cInv(version != "" && !workflow.Version(version), "invalid releaseVersion")
	ref := cTry(cDriver[adoptionDriver](e.Driver, 422, "UNSUPPORTED_EXECUTOR", "executor cannot inspect existing applications").InspectAdoption(ctx, a.spec, version))
	cReq(ref.Adopted == nil || len(ref.Adopted.Resources) < 2, errors.New("missing adoption fingerprints"))
	for _, b := range ref.Adopted.Resources {
		var action v.Action
		switch b.Resource.Kind {
		case "Deployment":
			action = v.Action{Type: "deploy", Name: b.Resource.Name, Image: ref.Image, Replicas: &ref.Replicas, ConfigMap: ref.ConfigMap, Secret: a.spec.Secret}
		case "Service", "ConfigMap":
			action = v.Action{Type: cTern(b.Resource.Kind == "Service", "service", "config"), Name: b.Resource.Name}
		case "HTTPRoute":
			zero := 0
			action = v.Action{Type: "traffic", Name: b.Resource.Name, Host: a.spec.Route.Host, Traffic: &v.Traffic{StableService: a.spec.Service, CandidateService: a.spec.PreviewService, Gateway: a.spec.Route.Gateway, Percent: &zero}}
		default:
			cThrow(errors.New("unsupported adoption resource"))
		}
		cTry(a.auth.Check(ctx, who, t, action))
		if row, found := cTry2(e.cGetOpt(ctx, store.Bindings, b.Resource.BindingName(t.Namespace))); found {
			cThrow(checkClaim(row, t, b))
			_, status := cDecodeBinding(row)
			cReq(status.UID == "", v.Err(409, "OWNERSHIP_CONFLICT", "%s has an unconfirmed owner", b.Resource))
		}
	}
	p := v.AdoptPlan{Target: t, Stable: ref, AppDigest: a.appDigest(), Allowed: true}
	p.PreviewDigest = v.Digest(p)
	return p, a
}
func (e *Engine) adopt(ctx context.Context, req v.Request, state *v.TargetState, r *v.Run) (err error) {
	defer cCatch(&err)
	p, a := e.cAdoptionPlan(ctx, req.Subject, req.Target, req.Command.Input.ReleaseVersion)
	cThrow(e.checkProof(a, req))
	cErr(req.Command.Input.PreviewDigest != p.PreviewDigest, 409, "PREVIEW_STALE", "application or live resources changed, request another adoption preview")
	approval := cTry(e.consumeApproval(ctx, a.spec.Approval, req, state))
	p.Stable.RunID = r.ID
	r.Release = &v.ReleaseRecord{ApprovalPolicy: a.spec.Approval, Approval: approval, ArtifactPolicy: a.spec.ArtifactPolicy, Strategy: a.spec.Strategy, ApplicationDigest: a.digest, TopologyDigest: workflow.Topology(a.spec), Generation: a.state.Generation, Risk: a.spec.Risk, Candidate: p.Stable, Result: "Adopted"}
	a.state.Generation++
	a.state.Stable, a.state.TopologyDigest, a.state.LastRelease, state.Application, r.Plan.Steps, state.Run = &p.Stable, r.Release.TopologyDigest, r.ID, &a.state, []v.Step{}, r
	now := e.now()
	r.Event(now, req.Subject, "adopted", req.ID, p.Stable.Version)
	workflow.End(r, v.Completed, now)
	return nil
}
func (e *Engine) reserveAdoption(ctx context.Context, rec store.Record, r *v.Run) (out store.Record, err error) {
	defer cCatch(&err)
	out = rec
	var prior v.TargetState
	cThrow(rec.Decode(nil, &prior))
	for _, b := range r.Release.Candidate.Adopted.Resources {
		prior.AdoptionClaims = append(prior.AdoptionClaims, b.Resource)
	}
	out = cTry(e.DB.Update(ctx, store.Targets, rec, prior))
	for _, b := range r.Release.Candidate.Adopted.Resources {
		if _, cerr := e.cEnsureClaim(ctx, r.Target, b); cerr != nil {
			if _, cleanup := e.clearAdoption(ctx, out, &prior); cleanup != nil {
				return out, cleanup
			}
			return out, cerr
		}
	}
	return out, nil
}
func (e *Engine) clearAdoption(ctx context.Context, rec store.Record, state *v.TargetState) (out store.Record, err error) {
	defer cCatch(&err)
	var target v.Target
	cThrow(rec.Decode(&target, nil))
	cReq(state.Pending != nil || state.Run != nil && !state.Run.Finished() || target.ID() != rec.Name, errors.New("inconsistent adoption intent"))
	for _, resource := range state.AdoptionClaims {
		if claim, found := cTry2(e.cGetOpt(ctx, store.Bindings, resource.BindingName(target.Namespace))); found {
			if b, grant := cDecodeBinding(claim); b.Target == target && b.Resource == resource && grant.UID == "" && grant.RetiredUID == "" {
				e.cDelOpt(ctx, store.Bindings, claim)
			}
		}
	}
	state.AdoptionClaims = nil
	return e.DB.Update(ctx, store.Targets, rec, *state)
}
func (e *Engine) confirmAdoption(ctx context.Context, r *v.Run) (err error) {
	defer cCatch(&err)
	original := r.Release.Candidate.Adopted
	cReq(original == nil, errors.New("missing adoption snapshot"))
	i := slices.IndexFunc(original.Resources, func(b v.Baseline) bool { return b.Resource.Kind == "Deployment" })
	cReq(i < 0 || original.Resources[i].UID == "", errors.New("missing deployment identity"))
	for _, b := range original.Resources {
		row := cTry(e.cEnsureClaim(ctx, r.Target, b))
		want := v.BindingState{UID: b.UID}
		if b.Resource.Kind == "Service" {
			want.Original = &v.OriginalBackend{DeploymentUID: original.Resources[i].UID, SelectorDigest: original.ServiceSelectorDigest}
		}
		if _, current := cDecodeBinding(row); v.Digest(want) != v.Digest(current) {
			cTry(e.DB.Update(ctx, store.Bindings, row, want))
		}
	}
	return nil
}

// Protection, circuit breaker, and traffic promotion gate.

func seconds(n int) time.Duration { return time.Duration(n) * time.Second }
func protecting(r *v.Run) bool {
	return r.Release != nil && r.Release.Incident == nil && r.Restore == nil && !r.Finished() && (r.Control.Handoff == nil || r.Control.Handoff.To != "rollback")
}
func armProtection(r *v.Run, now time.Time) {
	if !protecting(r) {
		return
	}
	rel, routed := r.Release, ""
	for i := len(r.Steps) - 1; i >= 0; i-- {
		a := &r.Steps[i]
		if a.Manual || a.UndoOf != "" {
			continue
		}
		if a.Type == "decision" && a.State == v.Waiting && a.Deadline != nil {
			if p := rel.Protection; p == nil || p.Phase != "review" || p.StepID != a.StepID {
				rel.Protection = &v.Protection{Phase: "review", StepID: a.StepID, StartedAt: a.StartedAt, Deadline: *a.Deadline}
				r.Event(now, "agentcd", "reviewRequired", "", a.StepID+" until "+a.Deadline.Format(time.RFC3339Nano))
			}
			return
		}
		if routed == "" && a.State == v.Succeeded && (a.Type == "traffic" || a.StepID == "switch") {
			routed = a.StepID
		}
	}
	if r.Control.Mode == v.Managed || routed == "" {
		rel.Protection = nil
	} else if p := rel.Protection; p == nil || p.Phase != "hold" {
		until := now.Add(seconds(rel.Risk.DecisionTimeoutSeconds))
		rel.Protection = &v.Protection{Phase: "hold", StepID: routed, StartedAt: now, Deadline: until}
		r.Event(now, "agentcd", "trafficHeld", "", routed+" until "+until.Format(time.RFC3339Nano))
	}
}
func protectionDue(r *v.Run, now time.Time) bool {
	return protecting(r) && r.Release.Protection != nil && !now.Before(r.Release.Protection.Deadline)
}
func (e *Engine) checkProtection(r *v.Run, now time.Time) bool {
	if !protectionDue(r, now) {
		return false
	}
	p := r.Release.Protection
	if p.Phase == "review" {
		a := workflow.Latest(r, p.StepID)
		if a == nil || a.State != v.Waiting {
			return false
		}
		a.State, a.Code, a.EndedAt = v.Failed, "DECISION_TIMEOUT", &now
	}
	return e.trip(r, now, p.StepID, "DECISION_TIMEOUT", "release decision or controlled hold exceeded its deadline")
}
func (e *Engine) trip(r *v.Run, now time.Time, step, code, reason string) bool {
	if !protecting(r) {
		return false
	}
	action := cTern(len(workflow.RestoreOrder(r)) == 0, "pause", cTern(code == "DECISION_TIMEOUT", r.Release.Risk.OnDecisionTimeout, r.Release.Risk.OnBreach))
	r.Release.Incident, r.Release.Result = &v.Incident{Action: action, StepID: step, At: now, Code: code, Reason: reason}, "Blocked"
	r.Event(now, "agentcd", "circuitOpened", "", code+" on "+step)
	r.History[len(r.History)-1].Reason = reason
	workflow.Drain(r, cTern(action == "rollback", "rollback", v.Suspended), r.Subject, "circuit opened: "+code)
	r.State = v.Paused
	return true
}
func (e *Engine) guardRelease(r *v.Run, now time.Time) bool {
	if !protecting(r) {
		return false
	}
	a := cLastStep(r.Steps, func(a *v.Attempt) bool { return !a.Manual && a.UndoOf == "" })
	return a != nil && a.State == v.Failed && a.RetryAt == nil && e.trip(r, now, a.StepID, "STEP_FAILED", a.Code+" "+a.Message)
}
func (e *Engine) trafficGate(ctx context.Context, t *executor.Task, g *v.TrafficGate) (err error) {
	defer cCatch(&err)
	if tr := t.Action.Traffic; g == nil || tr == nil || tr.Percent == nil || *tr.Percent <= g.AfterPercent || t.Undo != nil {
		return nil
	}
	_, state := cTry2(e.target(ctx, t.Target, false))
	r := state.Run
	cReq(r == nil || r.Operation(t.Op.ID) == nil, staleWorker)
	approved := false
	for i := len(r.Steps) - 1; i >= 0; i-- {
		a := &r.Steps[i]
		if a.ID == t.Op.ID || a.Manual || a.UndoOf != "" || a.State != v.Succeeded {
			continue
		}
		if a.Type == "decision" {
			approved = continued(a)
		}
		if a.Type != "traffic" || a.Change == nil || a.Change.Resource != t.Action.Resource() {
			continue
		}
		if !approved || r.Release == nil {
			break
		}
		cConf(t.Op.Change != nil && (a.Change.UID != t.Op.Change.UID || v.Digest(a.Change.After) != v.Digest(t.Op.Change.Before)), r, "RESOURCE_DRIFT", "route no longer matches the approved stage")
		return nil
	}
	return conflict(r, "GATE_REQUIRED", "the preceding HTTPRoute stage needs an external decision")
}
