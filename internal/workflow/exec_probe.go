package workflow

import (
	"strings"
	"unicode/utf8"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/contract"
)

// ExecProbeDigest is shared by offline review and live verification. Hash the
// entire validated Kubernetes probe as compact, sorted-key JSON. Keep argv as
// an array: joining, trimming or shell parsing would change its meaning.
func ExecProbeDigest(raw map[string]any) (string, error) {
	handler, _ := raw["exec"].(map[string]any)
	argv, _ := handler["command"].([]any)
	if len(handler) != 1 || len(argv) == 0 {
		return "", Invalid("expected an exec startup probe with a nonempty command array")
	}
	for i, arg := range argv {
		s, ok := arg.(string)
		if !ok || !utf8.ValidString(s) || strings.ContainsRune(s, 0) || i == 0 && strings.TrimSpace(s) == "" {
			return "", Invalid("invalid exec startup probe argument vector")
		}
	}
	normalized := map[string]any{
		"exec": handler, "initialDelaySeconds": 0, "timeoutSeconds": 1,
		"periodSeconds": 10, "successThreshold": 1, "failureThreshold": 3,
	}
	for key, value := range raw {
		switch key {
		case "exec":
			continue
		case "terminationGracePeriodSeconds":
			// This optional field is int64. Omission inherits the Pod's grace
			// period and is distinct from an explicit per-probe override.
			if grace, ok := value.(int64); ok && grace > 0 {
				normalized[key] = grace
				continue
			}
		default:
			if _, known := normalized[key]; !known {
				return "", Invalid("unsupported exec startup probe field or handler")
			}
		}
		n, ok := contract.ExactInt(value)
		if !ok || key != "initialDelaySeconds" && n == 0 || key == "successThreshold" && n != 1 {
			return "", Invalid("invalid exec startup probe setting")
		}
		normalized[key] = n
	}
	return "sha256:" + v.Digest(normalized), nil
}
