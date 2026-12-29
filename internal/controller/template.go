package controller

import (
	"context"

	v "agentcd/api/v1alpha1"
	ct "agentcd/internal/contract"
	"agentcd/internal/policy"
)

const reconcileTemplate = "reconcileTemplate"

type templateDriver interface {
	InspectTemplateReconciliation(context.Context, v.Application, v.VersionRef, string) (v.RebaselineObservation, error)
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

func verifyTemplateChange(prev v.VersionRef, cfg *v.TemplatePolicy, obs v.RebaselineObservation) {
	change, next := obs.TemplateChange, obs.Proposed
	old := ct.Deref(prev.Template).Policy
	pin := old.ExecStartupProbeDigest
	if cfg != nil && cfg.HasStartupProbe() {
		fail(old.HasStartupProbe() && pin != cfg.ExecStartupProbeDigest, 409, "TEMPLATE_CONFLICT", "the verified startup probe cannot be changed")
		pin = cfg.ExecStartupProbeDigest
	}
	fail(change == nil || !ct.IsHex64(change.PreviousDigest) || !ct.IsHex64(change.ProposedDigest) ||
		change.PreviousDigest == change.ProposedDigest || next.Template == nil || next.Image != prev.Image ||
		next.ConfigDigest != prev.ConfigDigest || !next.Template.Policy.HasStartupProbe() && next.Template.Policy.Telemetry == nil ||
		next.Template.Policy.ExecStartupProbeDigest != pin ||
		pin != "" && (!ct.IsHex64(pin) || next.Template.ProbeDigest != pin || next.Template.Policy.StartupProbe != nil) ||
		next.Template.Policy.Telemetry != nil && next.Template.SecretUID == "",
		409, "TEMPLATE_CONFLICT", "missing or inconsistent template verification")
}
