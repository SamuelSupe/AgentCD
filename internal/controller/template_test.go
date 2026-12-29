package controller

import (
	"context"
	"slices"
	"testing"

	v "agentcd/api/v1alpha1"
	ct "agentcd/internal/contract"
	"agentcd/internal/store"
)

type templateFixture struct {
	*rebaselineFixture
	inspections int
}

func (d *templateFixture) InspectTemplateReconciliation(ctx context.Context, app v.Application, old v.VersionRef, version string) (v.RebaselineObservation, error) {
	d.inspections++
	obs, err := d.InspectRebaseline(ctx, app, old, version)
	obs.TemplateChange = &v.TemplateChange{PreviousDigest: v.Hash("prior"), ProposedDigest: v.Hash("updated")}
	obs.Proposed.Template = &v.TemplateBinding{Policy: *app.TemplateReconciliation, ProbeDigest: v.Digest(app.TemplateReconciliation.StartupProbe)}
	dep := obs.Proposed.Adopted.Resources[0]
	obs.Differences = append(obs.Differences, v.Difference{Resource: dep.Resource, UID: dep.UID, Field: "spec.template.spec.containers[app].startupProbe", Actual: obs.Proposed.Template.ProbeDigest})
	return obs, err
}

func templateTarget(t *testing.T, mode string) (*Engine, *templateFixture, v.Command) {
	t.Helper()
	e, d, cmd := adoptedTarget(t, mode)
	ctx := t.Context()
	old, err := e.DB.Get(ctx, store.Applications, applicationName(target))
	if err != nil {
		t.Fatal(err)
	}
	app := decSpec[v.Application](old)
	app.TemplateReconciliation = &v.TemplatePolicy{StartupProbe: &v.HTTPStartupProbe{Path: "/health", Port: app.EffectivePorts()[0].ContainerPort}}
	if err = e.DB.Delete(ctx, store.Applications, old); err != nil {
		t.Fatal(err)
	}
	fixtureRecord(t, e.DB, store.Applications, applicationName(target), app, nil)
	driver := &templateFixture{rebaselineFixture: d}
	e.Driver = driver
	cmd.Kind = reconcileTemplate
	cmd.Input.PreviewDigest = ""
	cmd.Input.EvidenceRefs = []string{"sha256:" + v.Hash("verified runtime"), "sha256:" + v.Hash("reviewed manifest")}
	return e, driver, cmd
}

func TestTemplateReconciliationChecksGrantsBeforeInspection(t *testing.T) {
	ctx := t.Context()
	e, _, cmd := templateTarget(t, "")
	preview := func(refs []string) error {
		_, err := e.TemplateReconciliationPlan(ctx, "agent", target, "v2", refs)
		return err
	}
	checkError(t, preview(cmd.Input.EvidenceRefs), "APPROVAL_REQUIRED")
	e, d, cmd := templateTarget(t, "independent")
	checkError(t, preview([]string{"latest"}), "INVALID_PLAN")
	for _, act := range []string{reconcileTemplate, "rebaseline"} {
		e.Policy = denyActions{act: true}
		checkError(t, preview(cmd.Input.EvidenceRefs), "FORBIDDEN")
	}
	if d.inspections != 0 {
		t.Fatal("read the live template before checking authority and evidence")
	}
}

func TestTemplateReconciliationBindsVotesAndHistory(t *testing.T) {
	e, d, cmd := templateTarget(t, "dual")
	ctx := t.Context()
	_, prior, err := e.target(ctx, target, false)
	if err != nil {
		t.Fatal(err)
	}
	p, err := e.TemplateReconciliationPlan(ctx, "agent", target, "v2", cmd.Input.EvidenceRefs)
	if err != nil {
		t.Fatal(err)
	}
	cmd.Input.PreviewDigest = p.PreviewDigest
	proposal := cmd
	proposal.Kind, proposal.Input.Mode = "propose", reconcileTemplate
	a := applyCommand(t, e, key(origin, "proposal"), proposal).Run.Approval
	if a.Scope != reconcileTemplate || a.Rebaseline != nil || v.Digest(a.TemplateReconciliation) != v.Digest(p) || len(a.Changes) != 2 {
		t.Fatal("approval omitted the exact template and artifact changes", a)
	}
	cmd.Input.ApprovalDigest = a.Digest
	vote := v.Command{Kind: "review", Input: v.Input{Target: &target, Mode: "approve", ApprovalDigest: a.Digest, Reason: "checked"}}
	for _, actor := range []string{"alice", "bob"} {
		if _, err = e.Submit(ctx, actor, key(origin, actor), vote); err != nil {
			t.Fatal(err)
		}
	}
	reject := func(id, code string, c v.Command) {
		t.Helper()
		_, err := e.Submit(ctx, "agent", key(origin, id), c)
		checkError(t, err, code)
		_, s, err := e.target(ctx, target, false)
		if err != nil || v.Digest(s.Application) != v.Digest(prior.Application) || s.Approval.Status != "Approved" || s.Pending != nil {
			t.Fatal("rejection consumed votes or changed the baseline", err)
		}
	}
	other := cmd
	other.Input.EvidenceRefs = []string{cmd.Input.EvidenceRefs[1], cmd.Input.EvidenceRefs[0]}
	reject("refs", "PREVIEW_STALE", other)
	other = cmd
	other.Input.Reason = "different reason"
	reject("reason", "APPROVAL_STALE", other)
	e.Policy = reviewAccess{revoked: "alice"}
	reject("revoked", "APPROVAL_STALE", cmd)
	e.Policy = reviewAccess{}
	d.afterProbe = func() { d.live = "new-backend" }
	reject("replaced", "PREVIEW_STALE", cmd)
	d.afterProbe, d.live = nil, "first"
	id := key(origin, "confirmed")
	got := applyCommand(t, e, id, cmd)
	rel := got.Run.Release
	_, s, err := e.target(ctx, target, false)
	if err != nil || s.Approval.Status != "Consumed" || s.Application.Stable.RunID != got.RunID || s.Application.Previous != nil || rel.Parent != prior.Run.ID || rel.Stable != nil || rel.PromotedAt != nil || rel.FinalOutcome.DeliveryOutcome != "TemplateReconciled" || v.Digest(rel.TemplateReconciliation) != v.Digest(p) || d.dispatches != 0 {
		t.Fatal("incorrect template confirmation", rel, err)
	}
	if !slices.ContainsFunc(got.Run.History, func(x v.Record) bool {
		return x.Event == reconcileTemplate && x.Reason == cmd.Input.Reason && slices.Equal(x.EvidenceRefs, cmd.Input.EvidenceRefs)
	}) {
		t.Fatal(got.Run.History)
	}
	d.live = "another-backend"
	if replay := applyCommand(t, e, id, cmd); replay.RunID != got.RunID {
		t.Fatal("confirmation replay created a new release")
	}
}

func TestTemplateChangeRequiresReviewedExecDigest(t *testing.T) {
	pin := v.Hash("reviewed")
	policy := v.TemplatePolicy{ExecStartupProbeDigest: pin}
	binding := v.TemplateBinding{Policy: policy, ProbeDigest: pin}
	obs := v.RebaselineObservation{
		Proposed:       v.VersionRef{Template: &binding},
		TemplateChange: &v.TemplateChange{PreviousDigest: v.Hash("before"), ProposedDigest: v.Hash("after")},
	}
	var prev v.VersionRef
	verify := func(cfg v.TemplatePolicy) error {
		return ct.Try(func() { verifyTemplateChange(prev, &cfg, obs) })
	}
	if err := verify(policy); err != nil {
		t.Fatal(err)
	}
	other := v.TemplatePolicy{ExecStartupProbeDigest: v.Hash("other")}
	checkError(t, verify(other), "TEMPLATE_CONFLICT")
	binding.ProbeDigest = other.ExecStartupProbeDigest
	checkError(t, verify(policy), "TEMPLATE_CONFLICT")
	binding.ProbeDigest = pin
	prev.Template = new(binding)
	checkError(t, verify(other), "TEMPLATE_CONFLICT")
	binding.Policy.ExecStartupProbeDigest = ""
	binding.Policy.Telemetry = &v.TelemetryMount{SecretName: "telemetry"}
	binding.SecretUID = "uid"
	checkError(t, verify(v.TemplatePolicy{Telemetry: binding.Policy.Telemetry}), "TEMPLATE_CONFLICT")
}
