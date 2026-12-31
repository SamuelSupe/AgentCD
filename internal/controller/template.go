package controller

import (
	"cmp"
	"context"
	"slices"

	v "agentcd/api/v1alpha1"
	ct "agentcd/internal/contract"
	"agentcd/internal/executor"
	"agentcd/internal/policy"
	"agentcd/internal/workflow"
)

const (
	reconcileTemplate     = "reconcileTemplate"
	templateReleaseReview = "inherited artifact Pod settings or an exec startup probe require independent or dual approval of the candidate image and template"
)

type templateDriver interface {
	InspectTemplateReconciliation(context.Context, v.Application, v.VersionRef, string) (v.RebaselineObservation, error)
}

type adoptedCoreDriver interface {
	AdoptedCoreDigest(context.Context, v.Application, v.VersionRef) (coreDigest string, matchesBaseline, reconcilable bool, err error)
}

type adoptedDriftDriver interface {
	InspectAdoptedDrift(context.Context, v.Application, v.VersionRef) (executor.AdoptedDrift, error)
}

func hasRepairableDrift(view *v.Inspection) bool {
	if view == nil {
		return false
	}
	repairable := false
	for _, d := range view.Differences {
		if d.Field == "adoptedFingerprint" {
			return false
		}
		if !d.HealthOnly && d.Repairable {
			repairable = true
		}
	}
	return repairable
}

func baselineImpactWarning(stable *v.VersionRef) v.BaselineWarning {
	return v.BaselineWarning{
		Code:          "BASELINE_IMPACT_UNKNOWN",
		StableVersion: stable.Version,
		StableRunID:   stable.RunID,
		Message:       "This Job template has direct or cluster-scoped effects on an adopted baseline. AgentCD cannot statically predict script edits; Job Completed does not advance the stable baseline, and any Deployment template change will trigger drift requiring independent approval.",
	}
}

// sameVersionRef compares a recorded release VersionRef against the current
// active VersionRef, allowing:
//   - exact digest equality,
//   - a one-way PVC identity backfill from a reviewed StatefulSet release,
//   - one-way legacy v1.1.6 CoreDigest backfill (only after healthy zero-drift patrol),
//   - approved Layer-3 non-topological baseline convergence (identical CoreDigest,
//     artifact identity, pins, non-Deployment baselines, UIDs, Service selectors,
//     and read-only Secret mount bindings, with updated Deployment baseline digest & ReviewedDigest).
func sameVersionRef(recorded, current v.VersionRef) bool {
	if v.Digest(recorded) == v.Digest(current) {
		return true
	}
	if recorded.PVCIdentityDigest == "" && ct.IsHex64(current.PVCIdentityDigest) && ct.OneOf(current.Slot.Track, "stateful", "statefulset") {
		current.PVCIdentityDigest = ""
		return v.Digest(recorded) == v.Digest(current)
	}
	if recorded.PVCIdentityDigest != current.PVCIdentityDigest {
		return false
	}
	if recorded.Adopted == nil || current.Adopted == nil {
		return false
	}
	if recorded.Adopted.CoreDigest == "" && ct.IsHex64(current.Adopted.CoreDigest) {
		cp := current
		ad := *current.Adopted
		ad.CoreDigest = ""
		cp.Adopted = &ad
		if v.Digest(recorded) == v.Digest(cp) {
			return true
		}
	}
	if !ct.IsHex64(current.Adopted.CoreDigest) ||
		(recorded.Adopted.CoreDigest != "" && recorded.Adopted.CoreDigest != current.Adopted.CoreDigest) {
		return false
	}
	if current.Template == nil || !workflow.SHA256Digest(current.Template.ReviewedDigest) ||
		current.Template.Policy.ReviewedDigest != current.Template.ReviewedDigest {
		return false
	}
	recTmpl := ct.Deref(recorded.Template)
	curTmpl := *current.Template
	if !v.EqualSecretMounts(recTmpl.Policy.EffectiveSecretMounts(), curTmpl.Policy.EffectiveSecretMounts()) {
		return false
	}
	if !slices.Equal(recTmpl.EffectiveSecretMountBindings(), curTmpl.EffectiveSecretMountBindings()) {
		return false
	}
	if len(recorded.Adopted.Resources) != len(current.Adopted.Resources) ||
		recorded.Adopted.ServiceSelectorDigest != current.Adopted.ServiceSelectorDigest ||
		v.Digest(recorded.Adopted.ServiceSelectors) != v.Digest(current.Adopted.ServiceSelectors) {
		return false
	}
	for i, rb := range recorded.Adopted.Resources {
		cb := current.Adopted.Resources[i]
		if rb.Resource != cb.Resource || rb.UID != cb.UID || (rb.Resource.Kind != "Deployment" && rb.Digest != cb.Digest) {
			return false
		}
	}
	rNorm, cNorm := recorded, current
	rNorm.Adopted, cNorm.Adopted = nil, nil
	rNorm.Template, cNorm.Template = nil, nil
	return v.Digest(rNorm) == v.Digest(cNorm)
}

// The reviewed operation records a new fingerprint. It never dispatches a
// Deployment patch. Using the same plan shape keeps all live proofs together.
func (e *Engine) TemplateReconciliationPlan(ctx context.Context, who string, t v.Target, version string, evidence []string) (p v.RebaselinePlan, err error) {
	defer ct.Catch(&err)
	p, _ = e.buildBaselinePlan(ctx, who, t, version, evidence, reconcileTemplate)
	return p, nil
}

func (a application) templateActions() []v.Action {
	prev := ct.Deref(a.state.Stable)
	var secrets []string
	addMounts := func(mounts []v.ReadonlySecretMount) {
		for _, m := range mounts {
			if m.SecretName != "" && !slices.Contains(secrets, m.SecretName) {
				secrets = append(secrets, m.SecretName)
			}
		}
	}
	if a.spec.TemplateReconciliation != nil {
		addMounts(a.spec.TemplateReconciliation.EffectiveSecretMounts())
	}
	addMounts(ct.Deref(prev.Template).Policy.EffectiveSecretMounts())
	if len(secrets) == 0 {
		return []v.Action{{Type: reconcileTemplate, Name: prev.Slot.Deployment}}
	}
	slices.Sort(secrets)
	actions := make([]v.Action, len(secrets))
	for i, sec := range secrets {
		actions[i] = v.Action{Type: reconcileTemplate, Name: prev.Slot.Deployment, Secret: sec}
	}
	return actions
}

func (a application) canReconcileTemplate(ctx context.Context, who string) bool {
	if a.spec.TemplateReconciliation == nil || a.spec.Approval.Required() == 0 || a.rebaselineBlock() != "" ||
		!a.spec.Rebaseline.PreservesBinding(*a.state.Stable) {
		return false
	}
	for _, act := range a.templateActions() {
		if _, err := a.auth.Check(ctx, who, a.spec.Target, act); err != nil {
			return false
		}
	}
	return true
}

// A later release can copy accepted volumes into another slot. A grant
// for the original reconciliation cannot authorize that new workload.
func checkTemplateDeployment(ctx context.Context, auth policy.Access, actor string, target v.Target, ref v.VersionRef) error {
	for _, m := range ct.Deref(ref.Template).Policy.EffectiveSecretMounts() {
		if err := ct.ErrOnly(auth.Check(ctx, actor, target, v.Action{Type: "deploy", Name: ref.Slot.Deployment, Image: ref.Image,
			Replicas: &ref.Replicas, ConfigMap: ref.ConfigMap, Secret: m.SecretName})); err != nil {
			return err
		}
	}
	return nil
}

// Each release must bind the inherited settings and candidate image.
func (a application) needsTemplateReleaseReview() bool {
	stable := a.state.Stable
	return stable != nil && stable.Template != nil &&
		(stable.Template.Policy.ExecStartupProbe != nil || stable.Template.HasExecStartupProbe || stable.Template.PodTemplate != nil) &&
		a.spec.Approval.Required() == 0
}

func telemetryEq(a, b *v.TelemetryMount) bool {
	return a == b || a != nil && b != nil && a.Equal(*b)
}

func verifyTemplateChange(prev v.VersionRef, requested *v.TemplatePolicy, obs v.RebaselineObservation) {
	change, next := obs.TemplateChange, obs.Proposed
	fail(change == nil || !ct.IsHex64(change.PreviousDigest) || !ct.IsHex64(change.ProposedDigest) ||
		change.PreviousDigest == change.ProposedDigest || next.Template == nil || next.Image != prev.Image ||
		next.ConfigDigest != prev.ConfigDigest || len(next.Template.Policy.EffectiveSecretMounts()) == 0 &&
		next.Template.Policy.StartupProbe == nil && next.Template.Policy.ExecStartupProbe == nil && next.Template.Policy.ReviewedDigest == "",
		409, "TEMPLATE_CONFLICT", "missing or inconsistent template verification")
	old := ct.Deref(prev.Template).Policy
	if requested.ReviewedDigest != "" {
		fail(!workflow.SHA256Digest(requested.ReviewedDigest) || requested.StartupProbe != nil || requested.ExecStartupProbe != nil ||
			next.Template.Policy.ReviewedDigest != requested.ReviewedDigest ||
			next.Template.ReviewedDigest != requested.ReviewedDigest ||
			next.Template.Policy.StartupProbe != nil || next.Template.Policy.ExecStartupProbe != nil ||
			next.Template.ProbeDigest != "",
			409, "TEMPLATE_CONFLICT", "the verified template does not match the reviewed digest")
	} else {
		fail(next.Template.Policy.ReviewedDigest != old.ReviewedDigest ||
			next.Template.ReviewedDigest != ct.Deref(prev.Template).ReviewedDigest ||
			(old.ReviewedDigest != "" && next.Template.HasExecStartupProbe != ct.Deref(prev.Template).HasExecStartupProbe),
			409, "TEMPLATE_CONFLICT", "the verified template cannot alter reviewedDigest without declaring it")
		want := cmp.Or(old.ExecStartupProbe, requested.ExecStartupProbe)
		got := next.Template.Policy.ExecStartupProbe
		fail(!ptrEq(want, got) || got != nil && (old.StartupProbe != nil || next.Template.Policy.StartupProbe != nil ||
			requested.StartupProbe != nil || requested.ExecStartupProbe != nil && *requested.ExecStartupProbe != *got ||
			!ct.IsHex64(next.Template.ProbeDigest) || "sha256:"+next.Template.ProbeDigest != got.Digest),
			409, "TEMPLATE_CONFLICT", "the verified probe does not match the reviewed exec startup probe")
	}

	reqMounts := requested.EffectiveSecretMounts()
	oldMounts := old.EffectiveSecretMounts()
	gotMounts := next.Template.Policy.EffectiveSecretMounts()
	gotBindings := next.Template.EffectiveSecretMountBindings()
	if len(reqMounts) > 0 {
		fail(!v.EqualSecretMounts(reqMounts, gotMounts), 409, "TEMPLATE_CONFLICT", "verified Secret mounts do not match the reviewed declaration")
	} else {
		fail(!v.EqualSecretMounts(oldMounts, gotMounts), 409, "TEMPLATE_CONFLICT", "previously verified Secret mounts cannot change")
	}
	for _, oldMount := range oldMounts {
		found := slices.ContainsFunc(gotMounts, func(cur v.ReadonlySecretMount) bool { return cur.Equal(oldMount) })
		fail(!found, 409, "TEMPLATE_CONFLICT", "previously verified Secret mounts cannot be removed or modified")
	}
	fail(len(gotMounts) != len(gotBindings), 409, "TEMPLATE_CONFLICT", "missing Secret mount bindings")
	for i, m := range gotMounts {
		bind := gotBindings[i]
		fail(bind.VolumeName != m.VolumeName || bind.SecretName != m.SecretName ||
			bind.SecretUID == "" || !ct.IsHex64(bind.VolumeDigest) || !ct.IsHex64(bind.MountDigest) ||
			m.DefaultMode != nil && !workflow.ValidSecretMountMode(*m.DefaultMode) ||
			m.ItemsDigest != "" && !workflow.SHA256Digest(m.ItemsDigest),
			409, "TEMPLATE_CONFLICT", "the verified read-only Secret mount does not match the reviewed declaration")
	}
	if requested.Telemetry != nil {
		fail(!telemetryEq(next.Template.Policy.Telemetry, requested.Telemetry) || next.Template.SecretUID == "",
			409, "TEMPLATE_CONFLICT", "the verified telemetry mount does not match the reviewed declaration")
	}
}
