package notification

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	v "agentcd/api/v1alpha1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

func TestWarningEventsNonAPIStatusReturnsErrorReason(t *testing.T) {
	cl := fake.NewClientset()
	cl.PrependReactor("create", "events", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, context.DeadlineExceeded
	})
	emit := warningEvents(cl.CoreV1().Events("agentcd"), "agentcd")
	reason := emit(t.Context(), Notice{
		ID:     "k1",
		RunID:  "run-1",
		Target: v.Target{Namespace: "shop", App: "orders"},
		StepID: "verify",
		Code:   "CIRCUIT_OPEN",
		Action: "rollback",
		At:     time.Now().UTC(),
	}, "uid-1")
	if reason == "" {
		t.Fatal("expected non-empty error reason on context.DeadlineExceeded, got empty (would mark Delivered)")
	}
}

func TestDirSecretResolverFailsClosedOnUnreadableOptionalFiles(t *testing.T) {
	root := t.TempDir()
	// Directory layout: valid url file, but caPEM is a directory (read error != os.ErrNotExist)
	// and signingSecret exceeds the 64KiB readRootFile limit.
	dir1 := filepath.Join(root, "unreadable-ca")
	if err := os.MkdirAll(filepath.Join(dir1, "caPEM"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir1, "url"), []byte("https://hooks.example.org/test"), 0600); err != nil {
		t.Fatal(err)
	}
	res, err := NewDirSecretResolver(root)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = res.(*dirSecretResolver).Close() })

	if _, err := res.Resolve(t.Context(), "unreadable-ca", true); !errors.Is(err, ErrSecretUnavailable) {
		t.Fatalf("expected ErrSecretUnavailable when caPEM is unreadable, got %v", err)
	}

	dir2 := filepath.Join(root, "oversized-signing")
	if err := os.MkdirAll(dir2, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir2, "url"), []byte("https://hooks.example.org/test"), 0600); err != nil {
		t.Fatal(err)
	}
	oversized := make([]byte, (64<<10)+10)
	if err := os.WriteFile(filepath.Join(dir2, "signingSecret"), oversized, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := res.Resolve(t.Context(), "oversized-signing", true); !errors.Is(err, ErrSecretUnavailable) {
		t.Fatalf("expected ErrSecretUnavailable when signingSecret exceeds limit, got %v", err)
	}

	// JSON file exists as a directory (read error != os.ErrNotExist) must also fail closed.
	if err := os.MkdirAll(filepath.Join(root, "badjson.json"), 0700); err != nil {
		t.Fatal(err)
	}
	if _, err := res.Resolve(t.Context(), "badjson", true); !errors.Is(err, ErrSecretUnavailable) {
		t.Fatalf("expected ErrSecretUnavailable when <ref>.json fails to read, got %v", err)
	}
}
