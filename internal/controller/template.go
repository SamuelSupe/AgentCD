package controller

import (
	"cmp"
	"context"

	v "agentcd/api/v1alpha1"
	ct "agentcd/internal/contract"
	"agentcd/internal/executor"
	"agentcd/internal/policy"
	"agentcd/internal/workflow"
)

const (
	reconcileTemplate = "reconcileTemplate"
	execReleaseReview = "a release inheriting an exec startup probe requires independent or dual approval of the candidate image and probe digest"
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
//   - one-way legacy v1.1.6 CoreDigest backfill (only after healthy zero-drift patrol),
//   - approved Layer-3 non-topological baseline convergence (identical CoreDigest,
//     artifact identity, pins, non-Deployment baselines, UIDs, Service selectors,
//     and Telemetry binding, with updated Deployment baseline digest & ReviewedDigest).
func sameVersionRef(recorded, current v.VersionRef) bool {
	if v.Digest(recorded) == v.Digest(current) {
		return true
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
	recTel := ct.Deref(recorded.Template).Policy.Telemetry
	curTel := current.Template.Policy.Telemetry
	if !telemetryEq(recTel, curTel) {
		return false
	}
	if recTel != nil && (ct.Deref(recorded.Template).SecretUID != current.Template.SecretUID ||
		ct.Deref(recorded.Template).VolumeDigest != current.Template.VolumeDigest ||
		ct.Deref(recorded.Template).MountDigest != current.Template.MountDigest) {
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

func (a application) templateAction() v.Action {
	prev := ct.Deref(a.state.Stable)
	act := v.Action{Type: reconcileTemplate, Name: prev.Slot.Deployment}
	if m := ct.Deref(a.spec.TemplateReconciliation).Telemetry; m != nil {
		act.Secret = m.SecretName
	} else if m := ct.Deref(prev.Template).Policy.Telemetry; m != nil {
		act.Secret = m.SecretName
	}
	return act
}

func (a application) canReconcileTemplate(ctx context.Context, who string) bool {
	if a.spec.TemplateReconciliation == nil || a.spec.Approval.Required() == 0 || a.rebaselineBlock() != "" ||
		!a.spec.Rebaseline.PreservesBinding(*a.state.Stable) {
		return false
	}
	_, err := a.auth.Check(ctx, who, a.spec.Target, a.templateAction())
	return err == nil
}

// A later release can copy the accepted volume into another slot. A grant
// for the original reconciliation cannot authorize that new workload.
func checkTemplateDeployment(ctx context.Context, auth policy.Access, actor string, target v.Target, ref v.VersionRef) error {
	if m := ct.Deref(ref.Template).Policy.Telemetry; m != nil {
		return ct.ErrOnly(auth.Check(ctx, actor, target, v.Action{Type: "deploy", Name: ref.Slot.Deployment, Image: ref.Image,
			Replicas: &ref.Replicas, ConfigMap: ref.ConfigMap, Secret: m.SecretName}))
	}
	return nil
}

// Approval of an existing probe does not authorize running the same argv
// in a new candidate. Each release must bind the digest and candidate image.
func (a application) needsExecReleaseReview() bool {
	stable := a.state.Stable
	return stable != nil && stable.Template != nil &&
		(stable.Template.Policy.ExecStartupProbe != nil || stable.Template.HasExecStartupProbe) &&
		a.spec.Approval.Required() == 0
}

func telemetryEq(a, b *v.TelemetryMount) bool {
	return a == b || a != nil && b != nil && a.Equal(*b)
}

func verifyTemplateChange(prev v.VersionRef, requested *v.TemplatePolicy, obs v.RebaselineObservation) {
	change, next := obs.TemplateChange, obs.Proposed
	fail(change == nil || !ct.IsHex64(change.PreviousDigest) || !ct.IsHex64(change.ProposedDigest) ||
		change.PreviousDigest == change.ProposedDigest || next.Template == nil || next.Image != prev.Image ||
		next.ConfigDigest != prev.ConfigDigest || next.Template.Policy == (v.TemplatePolicy{}) ||
		next.Template.Policy.Telemetry != nil && next.Template.SecretUID == "",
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
	wantTel := cmp.Or(old.Telemetry, requested.Telemetry)
	gotTel := next.Template.Policy.Telemetry
	fail(!telemetryEq(wantTel, gotTel) || gotTel != nil && (requested.Telemetry != nil && !gotTel.Equal(*requested.Telemetry) ||
		!ct.IsHex64(next.Template.VolumeDigest) || !ct.IsHex64(next.Template.MountDigest) ||
		gotTel.DefaultMode != nil && !workflow.ValidTelemetryMode(*gotTel.DefaultMode) ||
		gotTel.ItemsDigest != "" && !workflow.SHA256Digest(gotTel.ItemsDigest)),
		409, "TEMPLATE_CONFLICT", "the verified telemetry mount does not match the reviewed declaration")
}
