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
// diagnostics in errors. Even a malformed review file may contain secrets.
func execProbeDigest(args []string, stdin io.Reader) (string, error) {
	if len(args) != 2 || args[0] != "-f" || args[1] == "" {
		return "", v.Err(400, "INVALID_ARGUMENT", "use agentctl exec-probe-digest -f FILE or -f -")
	}
	if args[1] != "-" {
		f, err := os.Open(args[1])
		if err != nil {
			return "", v.Err(400, "INVALID_ARGUMENT", "cannot open the reviewed startup probe file")
		}
		defer f.Close()
		stdin = f
	}
	const limit = 2 << 20
	data, err := io.ReadAll(io.LimitReader(stdin, limit+1))
	var raw map[string]any
	// Reject duplicate keys and invalid Unicode before decoding Kubernetes
	// integers without a float64 round trip.
	if err != nil || len(data) > limit || !jsontext.Value(data).IsValid() || kjson.UnmarshalCaseSensitivePreserveInts(data, &raw) != nil {
		return "", v.Err(400, "INVALID_ARGUMENT", "expected a single startup probe JSON object up to 2 MiB")
	}
	// PreserveInts leaves fractions and overflow as float64. Even a value
	// that now looks integral may have been rounded during decoding.
	for _, field := range raw {
		if _, rounded := field.(float64); rounded {
			return "", v.Err(400, "INVALID_ARGUMENT", "probe settings must be JSON integers")
		}
	}
	return workflow.ExecProbeDigest(raw)
}
