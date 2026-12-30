package policy

import (
	"encoding/json"
	"slices"
	"strings"

	v "agentcd/api/v1alpha1"
	c "agentcd/internal/contract"
	"agentcd/internal/workflow"
)

// EnvironmentApplication resolves one template from the very rule granting
// provision. A matching read or release rule must never lend its templates.
func EnvironmentApplication(p Access, actor string, t v.Target, name string) (json.RawMessage, string, error) {
	if err := workflow.Target(t); err != nil {
		return nil, "", err
	}
	s, _ := p.(*snapshot)
	if s != nil && s.err != nil {
		return nil, "", s.err
	}
	var matches []json.RawMessage
	var version string
	s.eachRule(actor, &t, func(d *compiledDoc, r *compiledRule) bool {
		if slices.Contains(r.Actions, "provision") && slices.Contains(r.Namespaces, t.Namespace) {
			for _, tmpl := range r.Environments {
				if tmpl.Name == name {
					matches = append(matches, tmpl.Application)
					version = d.version
				}
			}
		}
		return true
	})
	if len(matches) != 1 {
		return nil, "", v.Err(403, "FORBIDDEN", "expected one authorized environment template")
	}
	// Both substitutions are validated DNS names. No caller-supplied spec is merged.
	spec := strings.NewReplacer("${app}", t.App, "${namespace}", t.Namespace).Replace(string(matches[0]))
	var app v.Application
	if c.Strict([]byte(spec), &app) != nil || app.Target != t || len(app.Versions) > workflow.MaxVersions {
		return nil, "", v.Err(422, "INVALID_APPLICATION", "template must resolve to the requested target")
	}
	return json.RawMessage(spec), version, workflow.Application(app)
}
