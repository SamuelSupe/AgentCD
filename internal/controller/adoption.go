package controller

import (
	"context"
	"errors"
	"slices"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/store"
	"agentcd/internal/workflow"
)

type adoptionDriver interface {
	InspectAdoption(context.Context, v.Application, string) (v.VersionRef, error)
}

func (a *application) canAdopt() bool {
	return !a.busy() && a.state.Mode == "active" && a.state.Stable == nil && a.state.LastRelease == "" && a.state.RecoveryRun == ""
}

type adoptionDiscovery interface {
	AdoptionCandidate(context.Context, v.Application, v.Slot) (*v.AdoptionCandidate, error)
}

func (e *Engine) adoptionCandidates(ctx context.Context, who string, a application) ([]v.AdoptionCandidate, error) {
	d, ok := e.Driver.(adoptionDiscovery)
	t := a.spec.Target
	if !ok || !a.canAdopt() {
		return nil, nil
	}
	if _, err := a.auth.Check(ctx, who, t, v.Action{Type: "adopt"}); err != nil {
		return nil, nil
	}
	out := []v.AdoptionCandidate{}
	for _, slot := range a.spec.Slots {
		if _, err := a.auth.Check(ctx, who, t, v.Action{Type: "deploy", Name: slot.Deployment}); err != nil {
			continue
		}
		item, err := d.AdoptionCandidate(ctx, a.spec, slot)
		if err != nil {
			return nil, err
		}
		if item == nil {
			continue
		}
		r := v.Resource{Kind: "Deployment", Name: slot.Deployment}
		row, err := e.DB.Get(ctx, store.Bindings, r.BindingName(t.Namespace))
		if err != nil && !errors.Is(err, store.NotFound) {
			return nil, err
		}
		if err == nil && checkClaim(row, t, v.Baseline{Resource: r, UID: item.UID}) != nil {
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

func (e *Engine) AdoptionPlan(ctx context.Context, who string, t v.Target, version string) (v.AdoptPlan, error) {
	p, _, err := e.adoptionPlan(ctx, who, t, version)
	return p, err
}
func (e *Engine) adoptionPlan(ctx context.Context, who string, t v.Target, version string) (v.AdoptPlan, application, error) {
	var p v.AdoptPlan
	a, err := e.application(ctx, who, t)
	if err != nil {
		return p, a, err
	}
	if _, err = a.auth.Check(ctx, who, t, v.Action{Type: "adopt"}); err != nil {
		return p, a, err
	}
	if !a.canAdopt() {
		return p, a, v.Err(409, "ADOPTION_CONFLICT", "adoption requires an idle active application with no release history or recovery lock")
	}
	if version != "" && !workflow.Version(version) {
		return p, a, workflow.Invalid("invalid releaseVersion")
	}
	driver, ok := e.Driver.(adoptionDriver)
	if !ok {
		return p, a, v.Err(422, "UNSUPPORTED_EXECUTOR", "executor cannot inspect existing applications")
	}
	ref, err := driver.InspectAdoption(ctx, a.spec, version)
	if err != nil {
		return p, a, err
	}
	if ref.Adopted == nil || len(ref.Adopted.Resources) < 2 {
		return p, a, errors.New("missing adoption fingerprints")
	}
	// Require the application-specific resource grants as well as explicit
	// adoption. A generic read or deploy grant cannot acquire ownership.
	for _, b := range ref.Adopted.Resources {
		var action v.Action
		switch b.Resource.Kind {
		case "Deployment":
			action = v.Action{Type: "deploy", Name: b.Resource.Name, Image: ref.Image, Replicas: &ref.Replicas, ConfigMap: ref.ConfigMap, Secret: a.spec.Secret}
		case "Service":
			action = v.Action{Type: "service", Name: b.Resource.Name}
		case "ConfigMap":
			action = v.Action{Type: "config", Name: b.Resource.Name}
		case "HTTPRoute":
			zero := 0
			action = v.Action{Type: "traffic", Name: b.Resource.Name, Host: a.spec.Route.Host, Traffic: &v.Traffic{StableService: a.spec.Service, CandidateService: a.spec.PreviewService, Gateway: a.spec.Route.Gateway, Percent: &zero}}
		default:
			return p, a, errors.New("unsupported adoption resource")
		}
		if _, err = a.auth.Check(ctx, who, t, action); err != nil {
			return p, a, err
		}
		row, err := e.DB.Get(ctx, store.Bindings, b.Resource.BindingName(t.Namespace))
		if errors.Is(err, store.NotFound) {
			continue
		}
		if err != nil {
			return p, a, err
		}
		if err = checkClaim(row, t, b); err != nil {
			return p, a, err
		}
		var binding v.BindingState
		if err = row.Decode(nil, &binding); err != nil {
			return p, a, err
		}
		if binding.UID == "" {
			return p, a, v.Err(409, "OWNERSHIP_CONFLICT", "%s has an unconfirmed owner", b.Resource)
		}
	}
	p = v.AdoptPlan{Target: t, Stable: ref, AppDigest: a.appDigest(), Allowed: true}
	p.PreviewDigest = v.Digest(p)
	return p, a, nil
}

func checkClaim(row store.Record, t v.Target, b v.Baseline) error {
	var binding v.Binding
	var status v.BindingState
	if row.Decode(&binding, &status) != nil || binding.Target != t || binding.Resource != b.Resource || status.RetiredUID != "" || status.UID != "" && status.UID != b.UID {
		return v.Err(409, "OWNERSHIP_CONFLICT", "%s has a different owner or identity", b.Resource)
	}
	return nil
}

func (e *Engine) adopt(ctx context.Context, req v.Request, state *v.TargetState, r *v.Run) error {
	input := req.Command.Input
	p, a, err := e.adoptionPlan(ctx, req.Subject, req.Target, input.ReleaseVersion)
	if err != nil {
		return err
	}
	if err = e.checkProof(a, req); err != nil {
		return err
	}
	if input.PreviewDigest != p.PreviewDigest {
		return v.Err(409, "PREVIEW_STALE", "application or live resources changed, request another adoption preview")
	}
	approval, err := e.consumeApproval(ctx, a.spec.Approval, req, state)
	if err != nil {
		return err
	}
	p.Stable.RunID = r.ID
	r.Release = &v.ReleaseRecord{ApprovalPolicy: a.spec.Approval, Approval: approval, ArtifactPolicy: a.spec.ArtifactPolicy, Strategy: a.spec.Strategy, ApplicationDigest: a.digest, TopologyDigest: workflow.Topology(a.spec), Generation: a.state.Generation,
		Risk: a.spec.Risk, Candidate: p.Stable, Result: "Adopted"}
	a.state.Generation++
	a.state.Stable = &p.Stable
	a.state.TopologyDigest = r.Release.TopologyDigest
	a.state.LastRelease = r.ID
	state.Application = &a.state
	r.Plan.Steps = []v.Step{}
	r.Event(e.now(), req.Subject, "adopted", req.ID, p.Stable.Version)
	workflow.End(r, v.Completed, e.now())
	state.Run = r
	return nil
}

// Persist the intended names before the first claim. Committing the head
// replaces this intent with a receipt in the same CAS. An ambiguous write
// therefore has exactly one recovery path, even if admission later changes.
func (e *Engine) reserveAdoption(ctx context.Context, rec store.Record, r *v.Run) (store.Record, error) {
	var prior v.TargetState
	if err := rec.Decode(nil, &prior); err != nil {
		return rec, err
	}
	for _, b := range r.Release.Candidate.Adopted.Resources {
		prior.AdoptionClaims = append(prior.AdoptionClaims, b.Resource)
	}
	rec, err := e.DB.Update(ctx, store.Targets, rec, prior)
	if err != nil {
		return rec, err
	}
	for _, b := range r.Release.Candidate.Adopted.Resources {
		name := b.Resource.BindingName(r.Target.Namespace)
		claim, err := store.Ensure(ctx, e.DB, store.Bindings, name, v.Binding{Target: r.Target, Resource: b.Resource})
		if err == nil {
			err = checkClaim(claim, r.Target, b)
		}
		if err != nil {
			if _, cleanup := e.clearAdoption(ctx, rec, &prior); cleanup != nil {
				return rec, cleanup
			}
			return rec, err
		}
	}
	return rec, nil
}

// Only an uncommitted adoption has this intent. A previously confirmed
// owner, a retired UID and a conflicting target must survive cleanup.
func (e *Engine) clearAdoption(ctx context.Context, rec store.Record, state *v.TargetState) (store.Record, error) {
	var target v.Target
	if err := rec.Decode(&target, nil); err != nil {
		return rec, err
	}
	if state.Pending != nil || state.Run != nil && !state.Run.Finished() || target.ID() != rec.Name {
		return rec, errors.New("inconsistent adoption intent")
	}
	for _, resource := range state.AdoptionClaims {
		claim, err := e.DB.Get(ctx, store.Bindings, resource.BindingName(target.Namespace))
		if errors.Is(err, store.NotFound) {
			continue
		}
		if err != nil {
			return rec, err
		}
		var b v.Binding
		var grant v.BindingState
		if err = claim.Decode(&b, &grant); err != nil {
			return rec, err
		}
		if b.Target == target && b.Resource == resource && grant.UID == "" && grant.RetiredUID == "" {
			if err = e.DB.Delete(ctx, store.Bindings, claim); err != nil && !errors.Is(err, store.NotFound) {
				return rec, err
			}
		}
	}
	state.AdoptionClaims = nil
	return e.DB.Update(ctx, store.Targets, rec, *state)
}

func (e *Engine) confirmAdoption(ctx context.Context, r *v.Run) error {
	original := r.Release.Candidate.Adopted
	if original == nil {
		return errors.New("missing adoption snapshot")
	}
	i := slices.IndexFunc(original.Resources, func(b v.Baseline) bool { return b.Resource.Kind == "Deployment" })
	if i < 0 || original.Resources[i].UID == "" {
		return errors.New("missing deployment identity")
	}
	for _, b := range original.Resources {
		row, err := store.Ensure(ctx, e.DB, store.Bindings, b.Resource.BindingName(r.Target.Namespace), v.Binding{Target: r.Target, Resource: b.Resource})
		if err != nil {
			return err
		}
		if err = checkClaim(row, r.Target, b); err != nil {
			return err
		}
		want := v.BindingState{UID: b.UID}
		if b.Resource.Kind == "Service" {
			want.Original = &v.OriginalBackend{DeploymentUID: original.Resources[i].UID, SelectorDigest: original.ServiceSelectorDigest}
		}
		var current v.BindingState
		if err = row.Decode(nil, &current); err != nil {
			return err
		}
		if v.Digest(want) == v.Digest(current) {
			continue
		}
		if _, err = e.DB.Update(ctx, store.Bindings, row, want); err != nil {
			return err
		}
	}
	return nil
}
