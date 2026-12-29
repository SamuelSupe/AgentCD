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

func TestExecProbeDigest(t *testing.T) {
	// The helper and unstructured Kubernetes objects must agree even for
	// shell operators, JSON whitespace and a different key order.
	want := v.Digest(map[string]any{"exec": map[string]any{"command": []any{"check", "a&&b", ""}}, "periodSeconds": int64(10)})
	got, err := execProbeDigest(strings.NewReader(`{ "periodSeconds":10, "exec": {"command":["check","a&&b",""]} }`))
	if err != nil || got != want {
		t.Fatal("offline digest disagrees with the admitted object")
	}
	for _, input := range []string{
		`{"exec":{"command":["private"]},"exec":{"command":["other"]}}`,
		`{"exec":{"command":["private"]}} {}`,
		`{"exec":{"command":["private"]},"timeoutSeconds":0}`,
		`{"exec":{"command":["private"]},"successThreshold":2}`,
		`{"exec":{"command":["private"]},"periodSeconds":1.5}`,
		`{"exec":{"command":["private"]},"initialDelaySeconds":-1}`,
		`{"exec":{"command":["private"]},"unknown":1}`,
		`{"exec":{"command":["private"]}`,
		`{"exec":{"command":["","private"]}}`,
	} {
		got, err := execProbeDigest(strings.NewReader(input))
		if err == nil || got != "" || strings.Contains(err.Error(), "private") {
			t.Fatal("invalid input must fail without disclosing probe contents")
		}
	}
}
