package contract

import (
	"strings"

	v "agentcd/api/v1alpha1"
)

// ExecStartupProbeDigest returns an empty string for an unsupported probe.
// Hash the admitted object exactly as supplied, including defaulted fields and
// argument order. Neither the offline CLI nor the executor reports raw values.
func ExecStartupProbeDigest(probe map[string]any) string {
	exec := As[map[string]any](probe["exec"])
	args := As[[]any](exec["command"])
	if len(exec) != 1 || len(args) == 0 {
		return ""
	}
	for i, arg := range args {
		s, ok := arg.(string)
		if !ok || i == 0 && s == "" || strings.ContainsRune(s, 0) {
			return ""
		}
	}
	for key, value := range probe {
		if key == "exec" {
			continue
		}
		n, ok := ExactInt(value)
		if !ok || n == 0 && key != "initialDelaySeconds" {
			return ""
		}
		switch key {
		case "initialDelaySeconds", "timeoutSeconds", "periodSeconds", "failureThreshold", "terminationGracePeriodSeconds":
		case "successThreshold":
			if n != 1 {
				return ""
			}
		default:
			return ""
		}
	}
	return v.Digest(probe)
}
