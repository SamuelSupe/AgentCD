package main

import (
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/client"
	"agentcd/internal/contract"
)

func TestRebaselineEvidenceAcrossPreviewAndApply(t *testing.T) {
	op, _ := contract.Lookup("app rebaseline")
	argv := []string{"shop/orders", "--release-version", "v2", "--evidence-refs", "incident/42,build/2"}
	preview, err := parseArgs(op, append(argv, "--mode", "preview"), &client.Config{})
	if err != nil || op.Validate(preview) != nil || !op.Preview(preview) || preview.Target == nil || preview.Target.String() != "shop/orders" ||
		!slices.Equal(preview.EvidenceRefs, []string{"incident/42", "build/2"}) {
		t.Fatal(preview, err)
	}
	file := filepath.Join(t.TempDir(), "apply.json")
	if err := os.WriteFile(file, []byte(`{"mode":"apply","reason":"verified artifact","evidenceRefs":["incident/42","build/2"]}`), 0600); err != nil {
		t.Fatal(err)
	}
	apply := append(argv, "-f", file, "--preview-digest", strings.Repeat("a", 64))
	args, err := parseArgs(op, apply, &client.Config{})
	if err != nil || op.Validate(args) != nil || op.Preview(args) || contract.ValidateCommand(op.Command(args)) != nil || !slices.Equal(args.EvidenceRefs, preview.EvidenceRefs) {
		t.Fatal(args, err)
	}
	if _, err := parseArgs(op, append(apply, "--evidence-refs", "different"), &client.Config{}); err == nil {
		t.Fatal("overwrote evidence supplied by file")
	}
}

func TestReconcileTemplateArguments(t *testing.T) {
	op, ok := contract.Lookup("app reconcile-template")
	if !ok || op.Name != "app_reconcile_template" {
		t.Fatal(op)
	}
	digest := strings.Repeat("a", 64)
	refs := []string{"sha256:" + digest, "sha256:" + strings.Repeat("b", 64)}
	argv := []string{"shop/orders", "--release-version", "v1", "--evidence-refs", strings.Join(refs, ",")}
	preview, err := parseArgs(op, append(argv, "--mode", "preview"), &client.Config{})
	if err != nil || !op.Preview(preview) || op.Validate(preview) != nil || preview.Target == nil || preview.Target.String() != "shop/orders" || !slices.Equal(preview.EvidenceRefs, refs) {
		t.Fatal(preview, err)
	}
	apply, err := parseArgs(op, append(argv, "--mode", "apply", "--reason", "reviewed telemetry mount", "--preview-digest", digest, "--approval-digest", strings.Repeat("f", 64)), &client.Config{})
	if err != nil || op.Preview(apply) || op.Validate(apply) != nil || contract.ValidateCommand(op.Command(apply)) != nil || !slices.Equal(apply.EvidenceRefs, refs) {
		t.Fatal(apply, err)
	}
}

func TestHistoricalRollbackArguments(t *testing.T) {
	op, _ := contract.Lookup("release rollback")
	file := filepath.Join(t.TempDir(), "rollback.json")
	if err := os.WriteFile(file, []byte(`{"target":{"namespace":"shop","app":"orders"},"sourceRunId":"run-original","requestId":"original-key"}`), 0600); err != nil {
		t.Fatal(err)
	}
	parse := func(target string, flags ...string) (contract.Args, error) {
		return parseArgs(op, append([]string{target, "-f", file}, flags...), &client.Config{})
	}
	args, err := parse("shop/orders", "--source-run-id", "run-original", "--external-task-id", "ticket/42")
	if err != nil {
		t.Fatal(err)
	}
	if err = op.Validate(args); err != nil {
		t.Fatal(err)
	}
	cmd := op.Command(args)
	if args.RequestID != "original-key" || cmd.Input.ExternalTaskID != "ticket/42" || cmd.Input.Target == nil || cmd.Input.Target.String() != "shop/orders" || cmd.Input.Action == nil || cmd.Input.Action.SourceRunID != "run-original" {
		t.Fatalf("rollback lost its target, request identity or source: %+v", args)
	}
	for _, tc := range []struct{ target, flag, code string }{
		{"shop/payments", "--source-run-id=run-original", "INVALID_ARGUMENT"},
		{"shop/orders", "--source-run-id=run-other", "INVALID_ARGUMENT"},
		{"shop/orders", "--request-id=", "REQUEST_ID_INVALID"},
	} {
		_, err := parse(tc.target, tc.flag)
		var fault *v.Error
		if !errors.As(err, &fault) || fault.Code != tc.code {
			t.Errorf("%s %s: expected %s, got %v", tc.target, tc.flag, tc.code, err)
		}
	}
}

func TestOfflineExecProbeDigest(t *testing.T) {
	const input = `{"exec":{"command":["/app/check","ready"]}}`
	file := filepath.Join(t.TempDir(), "probe.json")
	if err := os.WriteFile(file, []byte(input), 0600); err != nil {
		t.Fatal(err)
	}
	for _, source := range []string{"-", file} {
		got, err := execProbeDigest([]string{"-f", source}, strings.NewReader(input))
		if err != nil || got != "sha256:61a54d923f5afc45c1ae34a60f97ae54b669cff17b2b2d4339db6164da7024e0" {
			t.Fatal(got, err)
		}
	}
	for _, raw := range []string{
		`{"exec":{"command":["private"],"command":["other"]}}`,
		`{"exec":{"command":["private"]},"periodSeconds":3,"periodSeconds":9}`,
		`{"exec":{"command":["private"]},"timeoutSeconds":1.0000000000000001}`,
		`{"exec":{"command":["private"]},"terminationGracePeriodSeconds":9223372036854775808}`,
		`{"exec":{"command":["private"]}} {}`, `{"exec":{"command":["private",3]}}`,
		`{"startupProbe":{"exec":{"command":["private"]}}}`, `{"exec":{"command":["private"]`,
	} {
		got, err := execProbeDigest([]string{"-f", "-"}, strings.NewReader(raw))
		if err == nil || got != "" || strings.Contains(string(client.ErrorBody(err)), "private") {
			t.Fatal("malformed review input accepted or disclosed")
		}
	}
}

func TestOfflineTelemetryItemsDigest(t *testing.T) {
	const (
		arrInput = `[{"key":"agent.yaml","path":"agent.yaml"},{"key":"tls.crt","path":"certs/tls.crt","mode":256}]`
		objInput = `{"items":[{"key":"agent.yaml","path":"agent.yaml"},{"key":"tls.crt","path":"certs/tls.crt","mode":256}]}`
		expected = "sha256:3f27d6dec7355691df69a983c480d8a0e00ad651c8f9672f73dc3013a9b7614e"
	)
	file := filepath.Join(t.TempDir(), "items.json")
	if err := os.WriteFile(file, []byte(objInput), 0600); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ source, stdin string }{
		{"-", arrInput},
		{"-", objInput},
		{file, ""},
	} {
		got, err := telemetryItemsDigest([]string{"-f", tc.source}, strings.NewReader(tc.stdin))
		if err != nil || got != expected {
			t.Fatalf("source=%s got=%q err=%v", tc.source, got, err)
		}
	}
	for _, raw := range []string{
		`{"items":[{"key":"private-key","path":"a"}],"optional":true}`,
		`{"optional":true}`,
		`{"items":[{"key":"private-key","path":"a"}],"optional":false}`,
		`{"items":[{"key":"private-key","path":"a"}],"secretName":"private-secret"}`,
		`{"items":[{"key":"private-key","path":"a"}],"items":[{"key":"other","path":"b"}]}`,
		`[{"key":"private-key","key":"other","path":"a"}]`,
		`[{"key":"private-key","path":"../escape"}]`,
		`[{"key":"private-key","path":"/abs/path"}]`,
		`[{"key":"private-key","path":"a"},{"key":"private-key","path":"a"}]`,
		`[{"key":"private-key","path":"a","mode":511}]`,
		`[{"key":"private-key","path":"a","mode":420.0}]`,
		`[{"key":"private-key","path":"a","mode":288.5}]`,
		`[{"key":"private-key","path":"a","mode":288.0000000000000001}]`,
		`[{"key":"private-key","path":"a","mode":1e2}]`,
		`[{"key":"private-key","path":"a","mode":9223372036854775808}]`,
		`[{"key":"private-key","path":"a"}] []`,
		`[{"key":"private-key","path":"a"`,
		`[]`,
		`{}`,
	} {
		got, err := telemetryItemsDigest([]string{"-f", "-"}, strings.NewReader(raw))
		if err == nil || got != "" || strings.Contains(string(client.ErrorBody(err)), "private") {
			t.Fatalf("malformed telemetry items input accepted or disclosed: %s -> got=%q err=%v", raw, got, err)
		}
	}
	oversize := `[{"key":"` + strings.Repeat("a", 2<<20) + `","path":"a"}]`
	if got, err := telemetryItemsDigest([]string{"-f", "-"}, strings.NewReader(oversize)); err == nil || got != "" {
		t.Fatal("oversize telemetry items file accepted")
	}
}
