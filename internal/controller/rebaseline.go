package controller

import (
	"context"
	"maps"
	"slices"

	v "agentcd/api/v1alpha1"
	ct "agentcd/internal/contract"
	"agentcd/internal/workflow"
)

type rebaselineDriver interface {
	InspectRebaseline(context.Context, v.Application, v.VersionRef, string) (v.RebaselineObservation, error)
}

func (a *application) managedPin() bool {
	return a.spec.Rebaseline != nil && a.spec.Rebaseline.Managed
}

func (a *application) managedBindingLost() bool {
	stable := a.state.Stable
	if !a.managedPin() || stable == nil {
		return false
	}
	cfg := a.spec.Rebaseline
	return !cfg.PreservesBinding(*stable) || stable.VersionEnv != "" && (stable.VersionPin == "" || stable.InitContainer != cfg.InitContainer)
}

// Cloning an adopted slot carries its init container into the candidate
// even if a completely different main image was requested.
func (a *application) usesSharedPin() bool {
	stable := a.state.Stable
	if stable == nil {
		return false
	}
	if a.managedPin() {
		return false
	}
	return stable.InitContainer != "" || stable.Adopted != nil && a.spec.Rebaseline != nil && a.spec.Rebaseline.InitContainer != ""
}

func (a *application) requiresExternalPin(art v.Artifact) bool {
	if a.managedPin() {
		return false
	}
	if a.usesSharedPin() {
		return true
	}
	if stable := a.state.Stable; stable != nil && stable.VersionEnv != "" {
		if art.Version == stable.Version || v.Hash(art.Image) == v.Hash(stable.Image) || a.spec.Rebaseline != nil && a.spec.Rebaseline.Pins[art.Version] != "" {
			return true
		}
	}
	if a.snap == nil || len(a.snap.state.ExternalPins) == 0 {
		return false
	}
	if _, known := a.snap.state.ExternalPins[art.Version]; known || a.spec.Rebaseline != nil && a.spec.Rebaseline.Pins[art.Version] != "" {
		return true
	}
	image := v.Hash(art.Image)
	for _, pin := range a.snap.state.ExternalPins {
		if pin.ImageHash == image {
			return true
		}
	}
	return false
}

func versionExternalPin(ref v.VersionRef) v.ExternalPin {
	return v.ExternalPin{
		ImageHash: v.Hash(ref.Image),
		Identity:  v.Digest([]string{ref.ArtifactDigest, ref.VersionEnv, ref.VersionPin}),
	}
}

func promotedExternalPins(rel *v.ReleaseRecord) map[string]v.ExternalPin {
	if rel == nil || rel.Candidate.VersionEnv == "" || rel.Candidate.VersionPin == "" {
		return nil
	}
	pins := map[string]v.ExternalPin{
		rel.Candidate.Version: versionExternalPin(rel.Candidate),
	}
	if rel.Stable != nil && rel.Stable.VersionEnv != "" && rel.Stable.VersionPin != "" {
		pins[rel.Stable.Version] = versionExternalPin(*rel.Stable)
	}
	return pins
}

// resolveManagedPin validates and resolves the managed artifact pin for a
// candidate release when spec.rebaseline.managed is true.
func (a *application) resolveManagedPin(art v.Artifact, artDigest string) string {
	cfg := a.spec.Rebaseline
	fail(a.state.Stable == nil, 409, "ADOPTION_CONFLICT", "managed artifact pins require adopting an existing baseline first")
	stable := *a.state.Stable
	fail(a.managedBindingLost(), 409, "REBASELINE_CONFLICT", "keep the confirmed version variable and init container binding")
	stablePin := stable.VersionPin
	if stable.VersionEnv != "" {
		fail(cfg.Pin(stable.Version) != stable.VersionPin, 409, "ARTIFACT_MISMATCH", "the previously accepted pin was redefined")
	} else {
		stablePin = cfg.Pin(stable.Version)
		fail(!workflow.ValidPin(stablePin), 409, "ARTIFACT_MISMATCH", "managed artifact pins require a valid pin for the current stable version")
	}
	candidatePin := cfg.Pin(art.Version)
	fail(!workflow.ValidPin(candidatePin), 409, "ARTIFACT_MISMATCH", "managed artifact pin requires a non-empty literal pin for this version")
	fail(art.Image == stable.Image && art.ConfigMap == stable.ConfigMap && candidatePin == stablePin, 409, "ARTIFACT_MISMATCH", "distinct pins must be declared for different versions sharing the same image and configuration")
	for _, other := range a.spec.Versions {
		if other.Version != art.Version && other.Image == art.Image && other.ConfigMap == art.ConfigMap && other.Replicas == art.Replicas && cfg.Pin(other.Version) == candidatePin {
			fail(true, 409, "AMBIGUOUS_VERSION", "multiple catalog versions resolve to the same artifact and pin")
		}
	}
	if prior := a.state.Previous; prior != nil && prior.Version == art.Version && prior.VersionEnv != "" {
		fail(prior.VersionEnv != cfg.VersionEnv || prior.VersionPin != candidatePin || prior.InitContainer != cfg.InitContainer, 409, "ARTIFACT_CHANGED", "previous version points to a different artifact pin")
	}
	if a.snap != nil && len(a.snap.state.ExternalPins) > 0 {
		candRef := v.VersionRef{Version: art.Version, Image: art.Image, ArtifactDigest: artDigest, VersionEnv: cfg.VersionEnv, VersionPin: candidatePin}
		if known, ok := a.snap.state.ExternalPins[art.Version]; ok && known != versionExternalPin(candRef) {
			fail(true, 409, "ARTIFACT_CHANGED", "a previously confirmed artifact was redefined. Register a new version")
		}
		if stable.VersionEnv != "" {
			if known, ok := a.snap.state.ExternalPins[stable.Version]; ok && known != versionExternalPin(stable) {
				fail(true, 409, "ARTIFACT_CHANGED", "the current stable artifact was redefined. Register a new version")
			}
		}
	}
	return candidatePin
}

func externalPins(app v.Application, p v.RebaselinePlan) map[string]v.ExternalPin {
	if p.Proposed.VersionEnv == "" {
		return nil
	}
	pins := make(map[string]v.ExternalPin, 2)
	for _, ref := range []v.VersionRef{p.Previous, p.Proposed} {
		value := ref.VersionPin
		if value == "" {
			value = app.Rebaseline.Pin(ref.Version)
		}
		pins[ref.Version] = v.ExternalPin{ImageHash: v.Hash(ref.Image),
			Identity: v.Digest([]string{ref.ArtifactDigest, p.Proposed.VersionEnv, value})}
	}
	return pins
}

func (a *application) rebaselineBlock() string {
	if a.snap == nil {
		return "NO_STABLE_VERSION"
	}
	if code := inspectable(&a.snap.state); code != "" {
		return code
	}
	if a.state.Stable.Adopted == nil || a.state.LastRelease == "" || a.state.Stable.RunID == "" {
		return "REBASELINE_CONFLICT"
	}
	if workflow.Topology(a.spec) != a.state.TopologyDigest {
		return "TOPOLOGY_CHANGED"
	}
	if slices.ContainsFunc(a.limits, func(l v.RollbackLimit) bool { return l.Status == v.Unknown || l.Status == v.Started }) {
		return "TARGET_BUSY"
	}
	return ""
}

// RebaselinePlan verifies a previously adopted workload without reserving
// resources or writing to the target. Evidence references are supplied by the
// independent verifier, not inferred from a matching container image.
func (e *Engine) RebaselinePlan(ctx context.Context, who string, t v.Target, version string, evidenceRefs []string) (p v.RebaselinePlan, err error) {
	defer ct.Catch(&err)
	p, _ = e.buildBaselinePlan(ctx, who, t, version, evidenceRefs, "rebaseline")
	return p, nil
}

func (e *Engine) buildBaselinePlan(ctx context.Context, who string, t v.Target, version string, evidenceRefs []string, scope string) (v.RebaselinePlan, application) {
	a := ct.Must(e.application(ctx, who, t))
	actions := []v.Action{{Type: "rebaseline"}}
	if scope == reconcileTemplate {
		actions = a.templateActions()
		inv(!ct.ValidTemplateEvidence(evidenceRefs), "supply immutable SHA-256 evidence references")
	}
	zeroWrite := e.isZeroWriteProposer(ctx, a.auth, who, t, a.spec.Approval)
	var grantVersion string
	if zeroWrite {
		grantVersion = ct.Must(a.auth.Check(ctx, who, t, v.Action{Type: "propose"})).Version
	} else {
		var gv []string
		for _, act := range actions {
			gv = append(gv, ct.Must(a.auth.Check(ctx, who, t, act)).Version)
		}
		if len(gv) == 1 {
			grantVersion = gv[0]
		} else {
			grantVersion = v.Digest(gv)
		}
	}
	inv(!workflow.Version(version) || len(evidenceRefs) == 0 || !ct.ValidEvidenceRefs(evidenceRefs), "supply an explicit version and independent evidence references")
	code := a.rebaselineBlock()
	fail(code != "", 409, code, "rebaseline requires an idle active adopted baseline without pending effects or recovery")
	prev := *a.state.Stable
	var artifactGrant string
	if scope == reconcileTemplate {
		fail(a.spec.Approval.Required() == 0, 409, "APPROVAL_REQUIRED", "template reconciliation requires independent or dual approval")
		fail(a.spec.TemplateReconciliation == nil, 409, "TEMPLATE_CONFLICT", "declare the permitted template additions first")
		if version != prev.Version && !zeroWrite {
			artifactGrant = ct.Must(a.auth.Check(ctx, who, t, v.Action{Type: "rebaseline"})).Version
		}
	} else {
		fail(prev.Version == version, 409, "ALREADY_STABLE", "a different verified version is required")
	}
	art := a.artifact(version)
	fail(art == nil, 404, "VERSION_NOT_FOUND", "the proposed version must be in the application catalog")
	if old := a.artifact(prev.Version); old != nil {
		fail(vArtifactDigest(*old) != prev.ArtifactDigest, 409, "ARTIFACT_CHANGED", "the adopted version was redefined")
	}
	if prior := a.state.Previous; prior != nil && prior.Version == version {
		fail(prior.ArtifactDigest != vArtifactDigest(*art), 409, "ARTIFACT_CHANGED", "the previous version was redefined")
	}
	source, err := e.historyEntry(ctx, &a, prev.RunID)
	checkNF(err, 409, "HISTORY_INCOMPLETE", "cannot verify the adopted release")
	fail(source.EndedAt == nil || source.State != v.Completed || source.Release == nil || !ct.OneOf(source.Release.Result, "Adopted", "Rebaselined", "TemplateReconciled") ||
		!sameVersionRef(source.Release.Candidate, prev), 409, "HISTORY_INCOMPLETE", "the adopted baseline does not match its release record")
	if prev.RunID != a.state.LastRelease {
		head, err := e.historyEntry(ctx, &a, a.state.LastRelease)
		checkNF(err, 409, "HISTORY_INCOMPLETE", "cannot verify the current release head")
		fail(head.EndedAt == nil, 409, "TARGET_BUSY", "release head is not finished")
	}

	var obs v.RebaselineObservation
	if scope == reconcileTemplate {
		d := driverAs[templateDriver](e.Driver, 422, "UNSUPPORTED_EXECUTOR", "executor cannot verify template additions")
		obs = ct.Must(d.InspectTemplateReconciliation(ctx, a.spec, prev, version))
		verifyTemplateChange(prev, a.spec.TemplateReconciliation, obs)
	} else {
		d := driverAs[rebaselineDriver](e.Driver, 422, "UNSUPPORTED_EXECUTOR", "executor cannot verify an adopted baseline")
		obs = ct.Must(d.InspectRebaseline(ctx, a.spec, prev, version))
		fail(obs.TemplateChange != nil || v.Digest(prev.Template) != v.Digest(obs.Proposed.Template), 409, "TEMPLATE_CONFLICT", "artifact confirmation cannot change a template binding")
	}
	next := obs.Proposed
	fail(next.Version != version || next.RunID != "" || next.ArtifactDigest != vArtifactDigest(*art) || next.Image != art.Image ||
		next.ConfigMap != art.ConfigMap || next.Replicas != art.Replicas || next.Slot != prev.Slot || next.Adopted == nil ||
		len(obs.Differences) == 0 || len(obs.Backends) != len(a.spec.EffectiveServices()) || obs.LiveDigest == "",
		409, "REBASELINE_CONFLICT", "incomplete or mismatched live verification")
	versions := e.checkBaselineResourcesMode(ctx, who, a, next, true, zeroWrite)
	if artifactGrant != "" {
		versions = append(versions, artifactGrant)
	}
	// LiveDigest covers every Pod. Keep the preview and its copies in the
	// proposal and release audit bounded even with many large Services.
	for i := range obs.Backends {
		b := &obs.Backends[i]
		capOK := b.Required == next.Replicas
		if a.spec.Autoscaling != nil {
			capOK = b.Required >= a.spec.MinReady && b.Required <= a.spec.Risk.MaxReplicas
		}
		fail(b.UID == "" || !capOK || b.Ready != b.Required || len(b.PodUIDs) != b.Ready,
			409, "BACKENDS_CONVERGING", "all backends must be ready")
		if len(b.PodUIDs) > 32 {
			b.PodUIDs = slices.Clone(b.PodUIDs[:32])
		}
	}
	p := v.RebaselinePlan{RebaselineObservation: obs, Target: t, Previous: prev, Generation: a.state.Generation,
		AppDigest: a.appDigest(), EvidenceRefs: evidenceRefs, Allowed: true}
	for name, pin := range externalPins(a.spec, p) {
		known, ok := a.snap.state.ExternalPins[name]
		fail(ok && known != pin, 409, "ARTIFACT_CHANGED", "a previously confirmed artifact was redefined. Register a new version")
	}
	p.PreviewDigest = v.Digest([]any{scope, who, grantVersion, versions, a.targetRecord.UID, a.limits, a.catalog, a.snap.state.ExternalPins, p})
	return p, a
}

func (e *Engine) applyBaseline(ctx context.Context, state *v.TargetState, r *v.Run, request v.Request) {
	in := request.Command.Input
	p, a := e.buildBaselinePlan(ctx, request.Subject, request.Target, in.ReleaseVersion, in.EvidenceRefs, request.Command.Kind)
	previewOK := p.PreviewDigest == in.PreviewDigest
	if !previewOK && state.Approval != nil && isAIDraftedProposal(state.Approval) && in.ApprovalDigest == state.Approval.Digest && in.PreviewDigest == state.Approval.PreviewDigest {
		draftCtx := v.WithPrincipal(ctx, v.Principal{Subject: state.Approval.Subject, IsHuman: false, PrincipalClass: v.PrincipalClassAgent})
		draft, _ := e.buildBaselinePlan(draftCtx, state.Approval.Subject, request.Target, in.ReleaseVersion, in.EvidenceRefs, request.Command.Kind)
		previewOK = draft.Allowed && draft.PreviewDigest == in.PreviewDigest &&
			v.Digest([]any{p.RebaselineObservation, p.Target, p.Previous, p.Generation, p.AppDigest, p.EvidenceRefs}) ==
				v.Digest([]any{draft.RebaselineObservation, draft.Target, draft.Previous, draft.Generation, draft.AppDigest, draft.EvidenceRefs})
	}
	fail(!previewOK || v.Digest(state.Application) != v.Digest(a.state), 409, "PREVIEW_STALE", "refresh the baseline preview")
	e.checkProof(a, request)

	// Verify the proposed head under normal patrol rules before the single
	// target CAS. A failed check must not advance generation or consume a vote.
	next := p.Proposed
	next.RunID = r.ID
	app := a.state
	app.Generation, app.Stable, app.Previous, app.LastRelease = app.Generation+1, &next, nil, r.ID
	probe := *state
	probe.Application = &app
	view, _ := ct.Must2(e.inspect(ctx, request.Subject, a.spec, a.digest, &probe))
	fail(view.Status != "Healthy" || view.Health != "Healthy" || len(view.Differences) != 0,
		409, "PREVIEW_STALE", "the proposed baseline no longer verifies as healthy")
	// A healthy replacement Pod or a different binding can still invalidate
	// the preview. Recollect identity, readiness and grants after the probe.
	final, _ := e.buildBaselinePlan(ctx, request.Subject, request.Target, in.ReleaseVersion, in.EvidenceRefs, request.Command.Kind)
	fail(final.PreviewDigest != p.PreviewDigest, 409, "PREVIEW_STALE", "the live state or authorization changed during verification")
	ct.Check(e.stillLeader(ctx))
	approval := ct.Must(e.consumeApproval(ctx, a.spec.Approval, request, state))
	// Parent preserves history. Stable and PromotedAt on the release record
	// stay empty so the superseded state cannot become a rollback source.
	r.Release = &v.ReleaseRecord{Parent: a.state.LastRelease,
		Candidate: next, Generation: p.Generation, ApplicationDigest: a.digest, TopologyDigest: app.TopologyDigest,
		ApprovalPolicy: a.spec.Approval, Approval: approval, ArtifactPolicy: a.spec.ArtifactPolicy,
		Strategy: a.spec.Strategy, Risk: a.spec.Risk, RollbackLimits: a.limits}
	event := "rebaselined"
	if request.Command.Kind == reconcileTemplate {
		event = "templateReconciled"
		r.Release.Result, r.Release.TemplateReconciliation = "TemplateReconciled", &p
	} else {
		r.Release.Result, r.Release.Rebaseline = "Rebaselined", &p
	}
	r.Plan.Steps = []v.Step{}
	now := e.now()
	r.Event(now, request.Subject, event, request.ID, p.PreviewDigest)
	workflow.End(r, v.Completed, now)
	state.Application, state.Run, state.Readiness, state.FailedRepair = &app, r, nil, ""
	if pins := externalPins(a.spec, p); pins != nil {
		if state.ExternalPins == nil {
			state.ExternalPins = pins
		} else {
			maps.Copy(state.ExternalPins, pins)
		}
	}
	e.recordInspection(ctx, state, view)
}
