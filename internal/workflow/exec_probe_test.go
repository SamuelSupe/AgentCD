package workflow

import (
	"maps"
	"strings"
	"testing"

	v "agentcd/api/v1alpha1"
)

func TestExecProbeReviewDigest(t *testing.T) {
	probe := map[string]any{"exec": map[string]any{"command": []any{"/app/check", "ready"}}}
	before := v.Digest(probe)
	// Cross-implementation test vector for the offline review contract.
	const expected = "sha256:61a54d923f5afc45c1ae34a60f97ae54b669cff17b2b2d4339db6164da7024e0"
	if digest, err := ExecProbeDigest(probe); err != nil || digest != expected || v.Digest(probe) != before {
		t.Fatal("unexpected digest or mutated probe", digest, err)
	}
	for key, def := range map[string]int64{
		"initialDelaySeconds": 0, "timeoutSeconds": 1, "periodSeconds": 10, "successThreshold": 1, "failureThreshold": 3,
	} {
		input := maps.Clone(probe)
		input[key] = def
		if digest, err := ExecProbeDigest(input); err != nil || digest != expected {
			t.Fatalf("explicit default for %s changed digest: %s, %v", key, digest, err)
		}
		if key != "successThreshold" {
			input[key] = def + 1
			if digest, err := ExecProbeDigest(input); err != nil || digest == expected {
				t.Errorf("review did not bind %s", key)
			}
		}
	}
	seen := map[string]bool{expected: true}
	for _, arg := range []string{"", "ready ", "READY", "ready\n", "条件<&>"} {
		input := map[string]any{"exec": map[string]any{"command": []any{"/app/check", arg}}}
		digest, err := ExecProbeDigest(input)
		if err != nil || seen[digest] {
			t.Fatal("argument content changed during review", err)
		}
		seen[digest] = true
	}
	for _, grace := range []int64{30, 1 << 53, 1<<53 + 1} {
		probe["terminationGracePeriodSeconds"] = grace
		digest, err := ExecProbeDigest(probe)
		if err != nil || seen[digest] {
			t.Fatal("probe grace period missing or rounded", err)
		}
		seen[digest] = true
	}
}

func TestExecProbeRejectsAmbiguousInput(t *testing.T) {
	for name, change := range map[string]any{
		"timeoutSeconds": 0, "initialDelaySeconds": -1, "periodSeconds": 1.5,
		"failureThreshold": int64(1 << 31), "terminationGracePeriodSeconds": int64(0),
		"successThreshold": 2, "unknown": "private", "httpGet": nil, "tcpSocket": map[string]any{},
	} {
		raw := map[string]any{"exec": map[string]any{"command": []any{"private"}}, name: change}
		if d, err := ExecProbeDigest(raw); d != "" || err == nil || strings.Contains(err.Error(), "private") {
			t.Errorf("invalid %s was accepted or disclosed", name)
		}
	}
	for _, command := range []any{nil, "private", []any{}, []any{" "}, []any{12}, []any{"private", nil},
		[]any{"private", "bad\x00arg"}, []any{"private", "\xff"}} {
		raw := map[string]any{"exec": map[string]any{"command": command}}
		if d, err := ExecProbeDigest(raw); d != "" || err == nil || strings.Contains(err.Error(), "private") {
			t.Error("invalid command was accepted or disclosed")
		}
	}
	raw := map[string]any{"exec": map[string]any{"command": []any{"private"}, "other": true}}
	if _, err := ExecProbeDigest(raw); err == nil {
		t.Error("unknown exec field was ignored")
	}
}

func TestExecProbePolicy(t *testing.T) {
	app := hookTestBGApp(nil)
	p := &v.TemplatePolicy{ExecStartupProbe: &v.ExecStartupProbe{Digest: "sha256:" + v.Hash("reviewed")}}
	app.TemplateReconciliation = p
	if err := Application(app); err != nil {
		t.Fatal(err)
	}
	p.StartupProbe = &v.HTTPStartupProbe{Path: "/", Port: 8080}
	if Application(app) == nil {
		t.Error("approved two handlers")
	}
	p.StartupProbe = nil
	for _, invalid := range []string{"", v.Hash("unprefixed"), "sha256:" + strings.Repeat("A", 64), "sha256:abc"} {
		p.ExecStartupProbe.Digest = invalid
		if Application(app) == nil {
			t.Error("accepted a malformed probe digest")
		}
	}
}
