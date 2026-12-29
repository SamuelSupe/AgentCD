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
