package policy

import (
	"context"
	"maps"
	"slices"
	"strings"

	v "agentcd/api/v1alpha1"
)

// Missing declarations fail conservative for migrations and direct access.
// Explicit flags cannot downgrade receipt requirements.
func JobEffect(j v.JobTemplate) v.JobEffect {
	var x v.JobEffect
	if j.Effect != nil {
		x = *j.Effect
	}
	if x.Type == "" {
		switch {
		case j.Purpose == "migration":
			x.Type = "database"
		case j.Direct:
			x.Type = "cluster"
		default:
			x.Type = "none"
		}
	}
	if x.Reversibility == "" {
		x.Reversibility = "irreversible"
		if x.Type == "none" {
			x.Reversibility = "notApplicable"
		}
	}
	if x.Verification == "" {
		x.Verification = "jobExit"
		if j.RequireEvidence || j.Direct || j.Purpose == "migration" || x.Type != "none" {
			x.Verification = "externalReceipt"
		}
	}
	return x
}

func validEffect(j v.JobTemplate) bool {
	x := JobEffect(j)
	if len(x.Instructions) > 256 || strings.ContainsAny(x.Instructions, "\x00\r\n") {
		return false
	}
	if x.Verification != "externalReceipt" && (x.Verification != "jobExit" || j.RequireEvidence || j.Direct || j.Purpose == "migration" || x.Type != "none") {
		return false
	}
	switch x.Type {
	case "none":
		return !j.Direct && j.Purpose != "migration" && x.Reversibility == "notApplicable"
	case "cluster", "database", "external":
		return x.Reversibility == "compensatable" || x.Reversibility == "irreversible"
	}
	return false
}

// Only surface the effective grant for a given name, never a union of rules
// or a script, service account, image or other execution credential.
func TemplateRisks(ctx context.Context, p Access, who string, t v.Target) ([]v.TemplateRisk, error) {
	s, ok := p.(snapshot)
	if !ok {
		return nil, nil
	}
	if s.err != nil {
		return nil, s.err
	}
	names := map[string]bool{}
	for _, d := range s.documents {
		for i := range d.rules {
			r := &d.rules[i]
			if applies(r, who, t) && matches(r.Actions, "job") {
				for _, j := range r.Jobs {
					if template(*r, t, j.Name) != nil {
						names[j.Name] = true
					}
				}
			}
		}
	}
	var risks []v.TemplateRisk
	for _, name := range slices.Sorted(maps.Keys(names)) {
		grant, err := p.Check(ctx, who, t, v.Action{Type: "job", Template: name})
		if err != nil {
			return nil, err
		}
		if grant.Job == nil {
			continue
		}
		x := JobEffect(*grant.Job)
		if x.Type != "none" {
			risks = append(risks, v.TemplateRisk{Template: name, Effect: x})
		}
	}
	return risks, nil
}
