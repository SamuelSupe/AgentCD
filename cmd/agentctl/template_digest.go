package main

import (
	"encoding/json/jsontext"
	"io"
	"os"
	"strings"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/workflow"
	kjson "sigs.k8s.io/json"
)

// This path does not construct a client, journal a request or include parser
// diagnostics in errors. Even a malformed review file may contain sensitive
// environment values or exec probe commands.
func templateDigest(args []string, stdin io.Reader) (string, error) {
	const usage = "use agentctl template-digest -f FILE|- --container APP [--version-env VAR]"
	var filePath, containerName, versionEnv string
	var seenFile, seenContainer, seenVersionEnv bool
	for i := 0; i < len(args); i++ {
		arg := args[i]
		name, val, hasEq := strings.Cut(arg, "=")
		nextVal := func() (string, bool) {
			if hasEq {
				return val, true
			}
			if i+1 >= len(args) {
				return "", false
			}
			i++
			return args[i], true
		}
		switch name {
		case "-f":
			if seenFile {
				return "", v.Err(400, "INVALID_ARGUMENT", usage)
			}
			s, ok := nextVal()
			if !ok || s == "" {
				return "", v.Err(400, "INVALID_ARGUMENT", usage)
			}
			filePath, seenFile = s, true
		case "--container", "-container":
			if seenContainer {
				return "", v.Err(400, "INVALID_ARGUMENT", usage)
			}
			s, ok := nextVal()
			if !ok || s == "" {
				return "", v.Err(400, "INVALID_ARGUMENT", usage)
			}
			containerName, seenContainer = s, true
		case "--version-env", "-version-env":
			if seenVersionEnv {
				return "", v.Err(400, "INVALID_ARGUMENT", usage)
			}
			s, ok := nextVal()
			if !ok || s == "" {
				return "", v.Err(400, "INVALID_ARGUMENT", usage)
			}
			versionEnv, seenVersionEnv = s, true
		default:
			return "", v.Err(400, "INVALID_ARGUMENT", usage)
		}
	}
	if !seenFile || !seenContainer {
		return "", v.Err(400, "INVALID_ARGUMENT", usage)
	}
	if filePath != "-" {
		f, err := os.Open(filePath)
		if err != nil {
			return "", v.Err(400, "INVALID_ARGUMENT", "cannot open the reviewed Deployment file")
		}
		defer f.Close()
		stdin = f
	}
	const limit = 2 << 20
	data, err := io.ReadAll(io.LimitReader(stdin, limit+1))
	var raw map[string]any
	// Reject duplicate keys and invalid Unicode before decoding Kubernetes
	// integers without a float64 round trip.
	if err != nil || len(data) > limit || !jsontext.Value(data).IsValid() || kjson.UnmarshalCaseSensitivePreserveInts(data, &raw) != nil || raw == nil {
		return "", v.Err(400, "INVALID_ARGUMENT", "expected a Deployment or DeploymentSpec JSON object up to 2 MiB")
	}
	var depSpec map[string]any
	_, hasSpec := raw["spec"]
	_, hasTemplate := raw["template"]
	switch {
	case hasSpec && !hasTemplate:
		if kind, ok := raw["kind"]; ok && kind != nil {
			if ks, ok := kind.(string); !ok || (ks != "" && ks != "Deployment") {
				return "", v.Err(400, "INVALID_ARGUMENT", "expected a Deployment or DeploymentSpec JSON object")
			}
		}
		spec, ok := raw["spec"].(map[string]any)
		if !ok || spec == nil {
			return "", v.Err(400, "INVALID_ARGUMENT", "expected a Deployment or DeploymentSpec JSON object")
		}
		depSpec = spec
	case hasTemplate && !hasSpec:
		depSpec = raw
	default:
		return "", v.Err(400, "INVALID_ARGUMENT", "expected a Deployment or DeploymentSpec JSON object")
	}
	// PreserveInts leaves fractions and int64 overflow as float64. Even a value
	// that now looks integral may have been rounded during decoding.
	if containsFloat(depSpec) {
		return "", v.Err(400, "INVALID_ARGUMENT", "Deployment spec numeric fields must be JSON integers")
	}
	_, reviewedDigest, _, err := workflow.SplitDeploymentTemplate(depSpec, containerName, versionEnv)
	if err != nil {
		return "", err
	}
	return reviewedDigest, nil
}

func containsFloat(val any) bool {
	switch x := val.(type) {
	case float64:
		return true
	case map[string]any:
		for _, v := range x {
			if containsFloat(v) {
				return true
			}
		}
	case []any:
		for _, elem := range x {
			if containsFloat(elem) {
				return true
			}
		}
	}
	return false
}
