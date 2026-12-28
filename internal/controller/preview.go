package controller

import (
	"context"
	"errors"
	"fmt"
	"strings"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/policy"
	"agentcd/internal/workflow"
)

type previewDriver interface {
	Preview(context.Context, *v.Preview) error
}

// Only server-generated release plans reach the side-effect-free projection.
func (e *Engine) preview(ctx context.Context, who string, t v.Target, plan v.Plan, rel *v.ReleaseRecord, app *application) (v.Preview, error) {
	p := v.Preview{Release: rel, Target: t, Plan: plan, Allowed: true, Impacts: []v.Impact{}, Findings: []v.Finding{}}
	auth := app.auth
	var err error
	issue := func(id string, err error) error {
		if err == nil {
			return nil
		}
		var f *v.Error
		if !errors.As(err, &f) || f.Status >= 500 {
			return err
		}
		p.Add(id, "block", f.Code, f.Message)
		return nil
	}
	_, err = auth.Check(ctx, who, p.Target, v.Action{Type: "submit"})
	if err = issue("", err); err != nil {
		return p, err
	}
	for _, s := range p.Plan.Steps {
		g, err := auth.Check(ctx, who, p.Target, s.Action)
		if err = issue(s.ID, err); err != nil {
			return p, err
		}
		if tr, limits := s.Action.Traffic, g.TrafficGate; tr != nil && limits != nil && *tr.Percent > limits.AfterPercent {
			prior, approved := false, false
			for _, previous := range p.Plan.Steps[:len(p.Impacts)] {
				a := previous.Action
				if a.Type == "traffic" && a.Name == s.Action.Name {
					prior, approved = true, false
				}
				if prior && a.Type == "decision" {
					approved = true
				}
			}
			if !approved {
				p.Add(s.ID, "block", "GATE_REQUIRED", "this traffic weight needs a prior stage and an external decision")
			}
		}
		im := v.Impact{StepID: s.ID, Type: s.Action.Type, Effect: "read", Recovery: "none", PolicyVersion: g.Version}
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
		switch s.Action.Type {
		case "decision", "wait":
			im.Effect = "gate"
		case "rollback":
			im.Effect = "rollback"
			im.Recovery = "recordedFields"
		}
		if s.Retries > 0 || hasParallelDependency(p.Plan, len(p.Impacts)) {
			p.Add(s.ID, "warning", "CONDITIONAL_PROJECTION", "projected in declaration order for one attempt. Decisions, parallel execution and retries can change the outcome")
		}
		p.Impacts = append(p.Impacts, im)
	}
	if p.Plan.Protect != nil {
		p.Add("", "info", "GRACE_PERIOD_ONLY", "A fixed grace period does not establish that connections are idle.")
	}
	if p.Allowed {
		if err = issue("", policy.CheckPlan(ctx, auth, who, p.Target, p.Plan)); err != nil {
			return p, err
		}
	}
	if !p.Allowed {
		return p, nil
	}
	if app.busy() {
		p.Add("", "block", "TARGET_BUSY", "an unfinished run owns the target")
	}
	d, ok := e.Driver.(previewDriver)
	if !ok {
		return p, v.Err(422, "PREVIEW_UNSUPPORTED", "executor cannot project managed resources")
	}
	if err = d.Preview(ctx, &p); err != nil {
		return p, err
	}
	for i := range p.Impacts {
		im := &p.Impacts[i]
		if im.Effect != "update" && im.Effect != "create" {
			continue
		}
		c := v.Change{Resource: p.Plan.Steps[i].Action.Resource(), Before: im.Before, After: im.After, Created: im.Effect == "create"}
		_, denied := auth.Check(ctx, who, p.Target, v.Action{Type: "rollback"})
		if denied == nil {
			denied = policy.CheckRestore(ctx, auth, who, p.Target, &c)
		}
		if denied != nil {
			var fault *v.Error
			if !errors.As(denied, &fault) || fault.Status != 403 {
				return p, denied
			}
			im.Recovery = "additionalPermission"
			p.Add(im.StepID, "warning", "ROLLBACK_PERMISSION_REQUIRED", fmt.Sprintf("current actor cannot restore %s with the current grants", im.Resource))
		}
	}
	return p, nil
}
func hasParallelDependency(plan v.Plan, index int) bool {
	if index == 0 {
		return false
	}
	needs := workflow.Needs(plan, index)
	return len(needs) != 1 || needs[0] != plan.Steps[index-1].ID
}
