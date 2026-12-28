package recovery

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"agentcd/internal/store"
)

type source struct {
	store.Store
	changed bool
	calls   int
}

// Simulate an interrupted create followed by an object replacement while
// the maintenance Lease is being acquired. Only a fresh inventory may resume.
type interrupted struct {
	source
	run store.Record
}

func (s *interrupted) List(ctx context.Context, kind string) ([]store.Record, error) {
	if kind != store.Runs {
		return s.source.List(ctx, kind)
	}
	if s.run.Name == "" {
		return nil, nil
	}
	return []store.Record{s.run}, nil
}

func (s *interrupted) Update(_ context.Context, kind string, old store.Record, status any) (store.Record, error) {
	if kind != store.Runs || old.UID != s.run.UID || old.Version != s.run.Version {
		return store.Record{}, store.Conflict
	}
	s.run.Status = status.(json.RawMessage)
	return s.run, nil
}

func TestRestoreChecksReplacementAndFinalInventory(t *testing.T) {
	ctx := t.Context()
	s, err := capture(ctx, &source{}, "test", "cluster-1", "agentcd")
	if err != nil {
		t.Fatal(err)
	}
	run := s.Records[store.Runs][0]
	live := &interrupted{run: store.Record{Name: run.Name, Spec: run.Spec, UID: "old", Version: "10"}}
	if _, err = s.compare(ctx, live, false); err == nil {
		t.Fatal("adopted a missing status outside a locked resume")
	}
	plan, err := s.compare(ctx, live, true)
	if err != nil {
		t.Fatal(err)
	}
	live.run.UID, live.run.Version = "new", "11"
	if err = s.restore(ctx, live, plan); !errors.Is(err, store.Conflict) || len(live.run.Status) != 0 {
		t.Fatal("stale resume modified a replacement", err)
	}
	plan, err = s.compare(ctx, live, true)
	if err != nil {
		t.Fatal(err)
	}
	if err = s.restore(ctx, live, plan); err != nil || !same(live.run.Status, run.Status) {
		t.Fatal("failed to resume missing status", err)
	}
	plan, err = s.compare(ctx, live, false)
	if err != nil {
		t.Fatal(err)
	}
	live.run = store.Record{}
	if err = s.restore(ctx, live, plan); err == nil {
		t.Fatal("released recovery lock after a record disappeared")
	}
}

func (s *source) List(_ context.Context, kind string) ([]store.Record, error) {
	switch kind {
	case store.Targets:
		return []store.Record{{Name: "retention-cutoff", UID: "cutoff", Version: "7", Spec: json.RawMessage(`{"app":"retention","namespace":"agentcd"}`),
			Status: json.RawMessage(`{"cutoff":"2026-12-25T00:00:00Z"}`)}}, nil
	case store.Runs:
		s.calls++
		version := "12"
		if s.changed && s.calls > 1 {
			version = "14"
		}
		return []store.Record{{Name: "run-test", UID: "a", Version: version, Spec: json.RawMessage(`{"runId":"run-test"}`),
			Status: json.RawMessage(`{"sequence":9007199254740993,"history":[{"detail":"a&b"}]}`)}}, nil
	}
	return nil, nil
}

func TestSnapshotRequiresStableInventoryAndLosslessRestore(t *testing.T) {
	ctx := t.Context()
	if _, err := capture(ctx, &source{changed: true}, "test", "cluster-1", "agentcd"); err == nil {
		t.Fatal("backup accepted a change between reads")
	}
	s, err := capture(ctx, &source{}, "test", "cluster-1", "agentcd")
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "backup")
	if err = s.save(path); err != nil {
		t.Fatal(err)
	}
	loaded, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if err = loaded.restore(ctx, &source{}, nil); err != nil {
		t.Fatal("round trip changed raw status", err)
	}
	row := &loaded.Records[store.Runs][0]
	row.Status = json.RawMessage(`{"history":[{"detail":"a&b"}],"sequence":9007199254740992}`)
	if _, err = loaded.compare(ctx, &source{}, true); err == nil {
		t.Fatal("overwrote a different status during resume")
	}
	if err = loaded.verify(); err == nil {
		t.Fatal("checksum mismatch was ignored")
	}
	if err = os.Truncate(path, 41); err != nil {
		t.Fatal(err)
	}
	if _, err = Load(path); err == nil {
		t.Fatal("truncated backup accepted")
	}
}
