package main

import (
	"encoding/json/jsontext"
	"io"
	"os"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/workflow"
	kjson "sigs.k8s.io/json"
)

// This path does not construct a client, journal a request or include parser
// diagnostics in errors. Even a malformed review file may contain secret keys.
func telemetryItemsDigest(args []string, stdin io.Reader) (string, error) {
	if len(args) != 2 || args[0] != "-f" || args[1] == "" {
		return "", v.Err(400, "INVALID_ARGUMENT", "use agentctl telemetry-items-digest -f FILE or -f -")
	}
	if args[1] != "-" {
		f, err := os.Open(args[1])
		if err != nil {
			return "", v.Err(400, "INVALID_ARGUMENT", "cannot open the reviewed telemetry items file")
		}
		defer f.Close()
		stdin = f
	}
	const limit = 2 << 20
	data, err := io.ReadAll(io.LimitReader(stdin, limit+1))
	var raw any
	// Reject duplicate keys and invalid Unicode before decoding Kubernetes
	// integers without a float64 round trip.
	if err != nil || len(data) > limit || !jsontext.Value(data).IsValid() || kjson.UnmarshalCaseSensitivePreserveInts(data, &raw) != nil {
		return "", v.Err(400, "INVALID_ARGUMENT", "expected a reviewed telemetry items JSON array or object up to 2 MiB")
	}
	var items []any
	switch typed := raw.(type) {
	case []any:
		items = typed
	case map[string]any:
		if opt, exists := typed["optional"]; exists && opt == true {
			return "", v.Err(400, "INVALID_ARGUMENT", "optional telemetry Secret volumes are not supported")
		}
		if len(typed) != 1 {
			return "", v.Err(400, "INVALID_ARGUMENT", "expected a telemetry items array or an object containing only items")
		}
		list, ok := typed["items"].([]any)
		if !ok {
			return "", v.Err(400, "INVALID_ARGUMENT", "expected a telemetry items array or an object containing only items")
		}
		items = list
	default:
		return "", v.Err(400, "INVALID_ARGUMENT", "expected a reviewed telemetry items JSON array or object up to 2 MiB")
	}
	// PreserveInts leaves fractions and overflow as float64. Even a value
	// that now looks integral may have been rounded during decoding.
	for _, rawItem := range items {
		entry, ok := rawItem.(map[string]any)
		if !ok {
			return "", v.Err(400, "INVALID_ARGUMENT", "expected telemetry Secret item objects")
		}
		for _, field := range entry {
			if _, rounded := field.(float64); rounded {
				return "", v.Err(400, "INVALID_ARGUMENT", "telemetry Secret item mode must be a JSON integer")
			}
		}
	}
	return workflow.TelemetryItemsDigest(items)
}
