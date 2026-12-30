package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"agentcd/internal/client"
	"agentcd/internal/workflow"
)

func TestOfflineTemplateDigest(t *testing.T) {
	const specJSON = `{
		"minReadySeconds": 15,
		"replicas": 2,
		"selector": {"matchLabels": {"app": "orders"}},
		"template": {
			"metadata": {"labels": {"app": "orders"}},
			"spec": {
				"terminationGracePeriodSeconds": 45,
				"volumes": [{"name": "scratch", "emptyDir": {"sizeLimit": "256Mi"}}],
				"containers": [{
					"name": "app",
					"image": "registry.example/orders:v1",
					"env": [
						{"name": "APP_VERSION", "value": "v1"},
						{"name": "EXAMPLE_FORMAT", "value": "v2"}
					],
					"resources": {
						"requests": {"memory": "256Mi"},
						"limits": {"memory": "512Mi"}
					},
					"startupProbe": {
						"exec": {"command": ["/app/check", "ready"]},
						"periodSeconds": 5
					},
					"volumeMounts": [
						{"name": "scratch", "mountPath": "/work/scratch"}
					]
				}]
			}
		}
	}`
	fullDeployJSON := `{"apiVersion":"apps/v1","kind":"Deployment","metadata":{"name":"orders"},"spec":` + specJSON + `}`

	file := filepath.Join(t.TempDir(), "deploy.json")
	if err := os.WriteFile(file, []byte(fullDeployJSON), 0600); err != nil {
		t.Fatal(err)
	}

	gotSpec, err := templateDigest([]string{"-f", "-", "--container", "app", "--version-env", "APP_VERSION"}, strings.NewReader(specJSON))
	if err != nil || !workflow.SHA256Digest(gotSpec) {
		t.Fatalf("spec stdin failed: got=%q err=%v", gotSpec, err)
	}
	gotFullStdin, err := templateDigest([]string{"--container=app", "-f=-", "--version-env=APP_VERSION"}, strings.NewReader(fullDeployJSON))
	if err != nil || gotFullStdin != gotSpec {
		t.Fatalf("full Deployment stdin mismatch: got=%q want=%q err=%v", gotFullStdin, gotSpec, err)
	}
	gotFile, err := templateDigest([]string{"-f", file, "--container", "app", "--version-env", "APP_VERSION"}, nil)
	if err != nil || gotFile != gotSpec {
		t.Fatalf("file input mismatch: got=%q want=%q err=%v", gotFile, gotSpec, err)
	}

	// Omitting --version-env includes APP_VERSION in reviewedDigest -> distinct digest.
	gotNoVerEnv, err := templateDigest([]string{"-f", "-", "--container", "app"}, strings.NewReader(specJSON))
	if err != nil || !workflow.SHA256Digest(gotNoVerEnv) || gotNoVerEnv == gotSpec {
		t.Fatalf("expected different digest without --version-env: got=%q vs %q err=%v", gotNoVerEnv, gotSpec, err)
	}
}

func TestOfflineTemplateDigestRejectsMalformedAndSensitiveWithoutLeaks(t *testing.T) {
	const secret = "PRIVATE_DO_NOT_LEAK_TOKEN"

	badArgs := [][]string{
		{},
		{"-f", "-"},
		{"--container", "app"},
		{"-f", "-", "--container", "app", "extra"},
		{"-f", "-", "-f", "-", "--container", "app"},
		{"-f", "-", "--container", "app", "--container", "other"},
		{"-f", "-", "--container", "app", "--unknown", "x"},
		{"-f", "/nonexistent/" + secret + ".json", "--container", "app"},
	}
	for _, argv := range badArgs {
		got, err := templateDigest(argv, strings.NewReader(`{}`))
		if err == nil || got != "" || strings.Contains(string(client.ErrorBody(err)), secret) {
			t.Fatalf("bad args %v accepted or leaked: got=%q err=%v", argv, got, err)
		}
	}

	badInputs := []string{
		// Duplicate JSON keys
		`{"minReadySeconds":15,"minReadySeconds":15,"template":{"spec":{"containers":[{"name":"app","env":[{"name":"FOO","value":"` + secret + `"}]}]}}}`,
		// Float integer field
		`{"minReadySeconds":15.0,"template":{"spec":{"containers":[{"name":"app","env":[{"name":"FOO","value":"` + secret + `"}]}]}}}`,
		`{"minReadySeconds":1.5,"template":{"spec":{"containers":[{"name":"app"}]}}}`,
		// Int64 overflow (decoded as float64 by PreserveInts)
		`{"minReadySeconds":9223372036854775808,"template":{"spec":{"containers":[{"name":"app"}]}}}`,
		// Trailing JSON object
		`{"template":{"spec":{"containers":[{"name":"app"}]}}} {}`,
		// Truncated JSON with secret
		`{"template":{"spec":{"containers":[{"name":"app","env":[{"name":"X","value":"` + secret + `"`,
		// Wrong kind
		`{"kind":"DaemonSet","spec":{"template":{"spec":{"containers":[{"name":"app"}]}}}}`,
		// Both spec and template
		`{"spec":{"template":{"spec":{"containers":[{"name":"app"}]}}},"template":{"spec":{"containers":[{"name":"app"}]}}}`,
		// Unbounded emptyDir
		`{"template":{"spec":{"volumes":[{"name":"s","emptyDir":{}}],"containers":[{"name":"app","volumeMounts":[{"name":"s","mountPath":"/work/scratch"}]}]}}}`,
		// Secret-looking env literal (must not leak value)
		`{"template":{"spec":{"containers":[{"name":"app","env":[{"name":"API_KEY","value":"` + secret + `"}]}]}}}`,
		// Invalid exec startupProbe (must not leak command)
		`{"template":{"spec":{"containers":[{"name":"app","startupProbe":{"exec":{"command":["/bin/check","` + secret + `"]},"successThreshold":2}}]}}}`,
	}
	for _, raw := range badInputs {
		got, err := templateDigest([]string{"-f", "-", "--container", "app"}, strings.NewReader(raw))
		if err == nil || got != "" || strings.Contains(string(client.ErrorBody(err)), secret) {
			t.Fatalf("malformed input accepted or leaked: %s -> got=%q err=%v", raw, got, err)
		}
	}

	// Oversize > 2 MiB
	oversize := `{"template":{"spec":{"containers":[{"name":"app","env":[{"name":"BIG","value":"` + strings.Repeat("a", 2<<20) + `"}]}]}}}`
	if got, err := templateDigest([]string{"-f", "-", "--container", "app"}, strings.NewReader(oversize)); err == nil || got != "" {
		t.Fatal("oversize input accepted")
	}
}
