package v1alpha1

// ActionFields describes the closed input shape for each action. Both
// server validation and agent discovery use the same field sets.
type ActionFields struct {
	Required string
	Optional string
}

var Actions = map[string]ActionFields{
	"deploy":     {"name image replicas track port", "container configMap secret"},
	"scale":      {"name replicas", ""},
	"image":      {"name image", "container"},
	"restart":    {"name", ""},
	"configure":  {"name", "container configMap secret"},
	"config":     {"name data", ""},
	"service":    {"name track port", "targetPort minReady drainSeconds"},
	"ingress":    {"name host service port path", "class"},
	"observe":    {"name", ""},
	"ready":      {"name", ""},
	"endpoints":  {"name", "minReady"},
	"traffic":    {"name host path port traffic", "minReady drainSeconds"},
	"routeReady": {"name", ""},
	"drain":      {"seconds track", ""},
	"wait":       {"seconds", ""},
	"decision":   {"", ""},
	"job":        {"template", ""},
	"rollback":   {"", "sourceRunId"},
}
