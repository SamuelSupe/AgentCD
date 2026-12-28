package policy

import (
	"context"
	"fmt"

	v "agentcd/api/v1alpha1"
)

// CheckRestore requires the current actor to have access to the affected
// resources, including image and Secret references from the old version.
func CheckRestore(ctx context.Context, p Access, actor string, t v.Target, c *v.Change) error {
	var err error
	p, err = Snapshot(ctx, p)
	if err != nil {
		return err
	}
	resource := c.Resource
	if c.Created && resource.Kind != "ConfigMap" {
		if _, err := p.Check(ctx, actor, t, v.Action{Type: "rollbackCreated"}); err != nil {
			return err
		}
	}
	action := v.Action{Name: resource.Name}
	switch resource.Kind {
	case "Deployment":
		action.Type = "observe"
		// Restoring an absent annotation or an empty reference list is still
		// a mutation. Check field presence, including explicit null preimages.
		for _, group := range []struct {
			action string
			fields []string
		}{
			{"deploy", []string{"track", "application", "containerPort"}},
			{"configure", []string{"envFrom"}},
			{"restart", []string{"restart"}},
		} {
			for _, name := range group.fields {
				if _, exists := c.Before[name]; exists {
					if _, err := p.Check(ctx, actor, t, v.Action{Type: group.action, Name: resource.Name}); err != nil {
						return err
					}
					break
				}
			}
		}
		if img, ok := c.Before["image"].(string); ok {
			if _, err := p.Check(ctx, actor, t, v.Action{Type: "image", Name: resource.Name, Image: img}); err != nil {
				return err
			}
		}
		if replicas, ok := c.Before["replicas"]; ok {
			if replicas == nil {
				replicas = 1
			}
			var count int
			if _, err := fmt.Sscan(fmt.Sprint(replicas), &count); err != nil {
				return err
			}
			if _, err := p.Check(ctx, actor, t, v.Action{Type: "scale", Name: resource.Name, Replicas: &count}); err != nil {
				return err
			}
		}
		refs, _ := c.Before["envFrom"].([]any)
		for _, entry := range refs {
			m, _ := entry.(map[string]any)
			a := v.Action{Type: "configure", Name: resource.Name}
			source, _ := m["secretRef"].(map[string]any)
			a.Secret, _ = source["name"].(string)
			source, _ = m["configMapRef"].(map[string]any)
			a.ConfigMap, _ = source["name"].(string)
			if _, err := p.Check(ctx, actor, t, a); err != nil {
				return err
			}
		}
	case "Service":
		action.Type = "service"
	case "HTTPRoute":
		action.Type = "traffic"
		fields := c.Before
		if c.Created {
			fields = c.After
		}
		host, _ := fields["hostnames"].([]any)
		parents, _ := fields["parentRefs"].([]any)
		if len(host) != 1 || len(parents) != 1 {
			return v.Err(403, "FORBIDDEN", "missing route parent or host")
		}
		action.Host, _ = host[0].(string)
		parent, _ := parents[0].(map[string]any)
		gateway, _ := parent["name"].(string)
		rules, _ := fields["rules"].([]any)
		if action.Host == "" || gateway == "" || len(rules) == 0 {
			return v.Err(403, "FORBIDDEN", "invalid route restore references")
		}
		for _, raw := range rules {
			rule, _ := raw.(map[string]any)
			refs, _ := rule["backendRefs"].([]any)
			if len(refs) == 0 {
				return v.Err(403, "FORBIDDEN", "missing route backend")
			}
			for _, entry := range refs {
				ref, _ := entry.(map[string]any)
				svc, _ := ref["name"].(string)
				if svc == "" {
					return v.Err(403, "FORBIDDEN", "invalid route backend")
				}
				action.Traffic = &v.Traffic{Gateway: gateway, StableService: svc, CandidateService: svc}
				if _, err := p.Check(ctx, actor, t, action); err != nil {
					return err
				}
			}
		}
		return nil
	case "ConfigMap":
		action.Type = "config"
	case "Ingress":
		action.Type = "ingress"
		action.Host, _ = c.Before["host"].(string)
		action.Service, _ = c.Before["service"].(string)
	default:
		return v.Err(403, "FORBIDDEN", "unknown restore resource")
	}
	_, err = p.Check(ctx, actor, t, action)
	return err
}
