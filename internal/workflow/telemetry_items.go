package workflow

import (
	"path"
	"strings"
	"unicode"
	"unicode/utf8"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/contract"
)

// ValidSecretMountMode allows only owner-readable, non-executable file modes
// without group or other write bits (octal 0400..0644).
func ValidSecretMountMode(mode int) bool {
	return mode >= 0400 && mode <= 0644 && mode&0111 == 0 && mode&0022 == 0
}

// ValidTelemetryMode is a backward-compatible alias for ValidSecretMountMode.
func ValidTelemetryMode(mode int) bool {
	return ValidSecretMountMode(mode)
}

func validItemKey(s string) bool {
	return s != "" && utf8.ValidString(s) && strings.TrimSpace(s) != "" && !strings.ContainsFunc(s, unicode.IsControl)
}

func validItemPath(p string) bool {
	if p == "" || !utf8.ValidString(p) || strings.TrimSpace(p) == "" ||
		strings.HasPrefix(p, "/") || strings.HasPrefix(p, "..") ||
		strings.ContainsRune(p, '\\') || strings.ContainsFunc(p, unicode.IsControl) ||
		path.Clean(p) != p {
		return false
	}
	for seg := range strings.SplitSeq(p, "/") {
		if seg == "" || seg == "." || seg == ".." {
			return false
		}
	}
	return true
}

// SecretMountItemsDigest is the generalized alias for TelemetryItemsDigest.
func SecretMountItemsDigest(raw any) (string, error) {
	return TelemetryItemsDigest(raw)
}

// TelemetryItemsDigest is shared by offline review and live verification.
// Hash the validated Kubernetes Secret volume items array in declared order
// as compact, sorted-key JSON without leaking key names or paths in errors.
func TelemetryItemsDigest(raw any) (string, error) {
	items, ok := raw.([]any)
	if !ok || len(items) == 0 {
		return "", Invalid("expected a nonempty telemetry Secret items array")
	}
	normalized := make([]map[string]any, 0, len(items))
	paths := make([]string, 0, len(items))
	for _, rawItem := range items {
		entry, ok := rawItem.(map[string]any)
		if !ok {
			return "", Invalid("invalid telemetry Secret volume item")
		}
		key, okKey := entry["key"].(string)
		p, okPath := entry["path"].(string)
		if !okKey || !validItemKey(key) || !okPath || !validItemPath(p) {
			return "", Invalid("invalid telemetry Secret item key or path")
		}
		for _, prev := range paths {
			if p == prev || strings.HasPrefix(p+"/", prev+"/") || strings.HasPrefix(prev+"/", p+"/") {
				return "", Invalid("duplicate or overlapping telemetry Secret item path")
			}
		}
		paths = append(paths, p)
		norm := map[string]any{"key": key, "path": p}
		for field, value := range entry {
			switch field {
			case "key", "path":
			case "mode":
				n, ok := contract.ExactInt(value)
				if !ok || !ValidTelemetryMode(n) {
					return "", Invalid("invalid telemetry Secret item mode")
				}
				norm["mode"] = n
			default:
				return "", Invalid("unsupported telemetry Secret item field")
			}
		}
		normalized = append(normalized, norm)
	}
	return "sha256:" + v.Digest(normalized), nil
}
