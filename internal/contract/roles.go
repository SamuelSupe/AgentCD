package contract

import (
	"slices"
	"strings"

	v "agentcd/api/v1alpha1"
)

// Discovery is deliberately opt-in. A new management operation is never
// advertised to a publishing agent until it is classified here.
var core = strings.Fields("identity_get app_list app_inspect artifact_list release_plan release_submit release_rollback release_history run_context run_decide run_control operation_submit agent_inbox inbox_ack request_get")

type extension struct{ role, anyGrant string }

var extensions = map[string]extension{
	"app_adopt":          {"onboarding", "adopt"},
	"app_control":        {"management", "manage"},
	"artifact_register":  {"artifacts", "register"},
	"app_repair":         {"governance", "repair"},
	"run_watch":          {"diagnostics", "read"},
	"approval_get":       {"approval", "approve propose"},
	"approval_request":   {"approval", "propose"},
	"approval_review":    {"approval", "approve propose"},
	"run_review":         {"approval", "approve"},
	"run_coordinate":     {"collaboration", "coordinate"},
	"event_subscribe":    {"operations", "subscribe"},
	"event_unsubscribe":  {"operations", "subscribe"},
	"webhook_status":     {"operations", "delivery"},
	"webhook_control":    {"operations", "delivery"},
	"archive_list":       {"operations", "read"},
	"retention_status":   {"operations", "read"},
	"rollback_readiness": {"operations", "read"},
	"run_list":           {"diagnostics", "read"},
	"request_list":       {"diagnostics", "read"},
	"request_local":      {"diagnostics", "read"},
	"target_get":         {"diagnostics", "read"},
	"run_revision":       {"diagnostics", "read"},
}

func Core(name string) bool { return slices.Contains(core, name) }
func ToolRole(name string) string {
	if Core(name) {
		return "core"
	}
	return extensions[name].role
}

// EligibleTools is a discovery hint. The server still checks ownership,
// target, specific grants and current policy on each call.
func EligibleTools(grants map[string]bool) []string {
	var names []string
	for name, ext := range extensions {
		if slices.ContainsFunc(strings.Fields(ext.anyGrant), func(a string) bool { return grants[a] || grants["*"] }) {
			names = append(names, name)
		}
	}
	slices.Sort(names)
	return names
}

// Catalog registers only the roles requested for this MCP server. Visibility
// within these roles is checked against the current identity on every listing.
func Catalog(roles string) ([]Operation, error) {
	selected := map[string]bool{}
	if roles != "" {
		for _, role := range strings.Split(roles, ",") {
			switch role {
			case "approval", "collaboration", "operations", "diagnostics", "onboarding", "management", "artifacts", "governance", "all":
				selected[role] = true
			default:
				return nil, v.Err(400, "INVALID_ROLE", "expected approval, collaboration, operations, diagnostics, onboarding, management, artifacts, governance or all")
			}
		}
	}
	var out []Operation
	for _, op := range Operations {
		role := ToolRole(op.Name)
		if Core(op.Name) || role != "" && (selected["all"] || selected[role]) {
			out = append(out, op)
		}
	}
	return out, nil
}
