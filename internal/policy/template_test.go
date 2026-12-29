package policy

import (
	"testing"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/store"
)

func TestReconciliationRequiresOneExplicitGrant(t *testing.T) {
	target := v.Target{Namespace: "shop", App: "orders"}
	rule := func(action, deployment, secret string) v.Rule {
		return v.Rule{Subjects: []string{"agent"}, Namespaces: []string{"shop"}, Apps: []string{"orders"}, Actions: []string{action},
			Resources: map[string][]string{"Deployment": {deployment}, "Secret": {secret}}}
	}
	const op = "reconcileTemplate"
	for _, tc := range []struct {
		name    string
		rules   []v.Rule
		secret  string
		allowed bool
	}{
		{"probe only", []v.Rule{rule(op, "blue", "other")}, "", true},
		{"named pair", []v.Rule{rule(op, "blue", "telemetry")}, "telemetry", true},
		{"ordinary artifact", []v.Rule{rule("rebaseline", "blue", "telemetry")}, "telemetry", false},
		{"wildcard action", []v.Rule{rule("*", "blue", "telemetry")}, "telemetry", false},
		{"wildcard deployment", []v.Rule{rule(op, "*", "telemetry")}, "", false},
		{"wildcard secret", []v.Rule{rule(op, "blue", "*")}, "telemetry", false},
		{"split grants", []v.Rule{rule(op, "blue", "other"), rule(op, "green", "telemetry")}, "telemetry", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Evaluate([]store.Record{acl("shop", tc.rules...)}, "agent", target, v.Action{Type: op, Name: "blue", Secret: tc.secret})
			if (err == nil) != tc.allowed {
				t.Fatalf("wanted allowed=%v, got %v", tc.allowed, err)
			}
		})
	}
}
