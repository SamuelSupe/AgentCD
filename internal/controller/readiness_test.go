package controller

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/registry"
	"agentcd/internal/store"
)

type delayedPreview struct {
	*appDriver
	delay func()
}

func (d delayedPreview) Preview(ctx context.Context, p *v.Preview) error {
	d.delay()
	return d.appDriver.Preview(ctx, p)
}

func TestStrictAvailabilityAdmissionAndReplay(t *testing.T) {
	ctx, now, db := t.Context(), origin, memory()
	body := `{"schemaVersion":2,"mediaType":"application/vnd.oci.image.manifest.v1+json","config":{"mediaType":"application/vnd.oci.image.config.v1+json","digest":"sha256:` + strings.Repeat("1", 64) + `"},"layers":[]}`
	digest := fmt.Sprintf("sha256:%x", sha256.Sum256([]byte(body)))
	var missing atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if missing.Load() {
			http.Error(w, "removed", 404)
			return
		}
		if r.Method == http.MethodGet {
			fmt.Fprint(w, body)
		}
	}))
	defer srv.Close()
	app := autoApp()
	repo := strings.TrimPrefix(srv.URL, "http://") + "/team/orders"
	app.ArtifactSource.Repository = repo
	app.ArtifactPolicy.Mode = "enforce"
	fixtureRecord(t, db, store.Applications, applicationName(target), app, nil)
	source := registry.Source{Target: target, Repository: repo, PlainHTTP: true, VerifyOnly: true}
	data, _ := json.Marshal(map[string]any{"sources": []registry.Source{source}})
	path := filepath.Join(t.TempDir(), "sources")
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	e := managedEngine(t, db, &now)
	p, err := registry.Load(path)
	if err != nil {
		t.Fatal(err)
	}
	e.Registry = p
	applyCommand(t, e, key(now, "new"), ci("v1", repo+"@"+digest))
	plan, err := e.ReleasePlan(ctx, "agent", target, "v1")
	if err != nil || !plan.Allowed {
		t.Fatal(err, plan.Findings)
	}
	cmd := v.Command{Kind: "release", Input: v.Input{Target: &target, PreviewDigest: plan.PreviewDigest, ReleaseVersion: "v1"}}
	missing.Store(true)
	_, err = e.Submit(ctx, "agent", key(now, "first"), cmd)
	checkError(t, err, "MANIFEST_UNAVAILABLE")
	missing.Store(false)
	original := e.Driver
	e.Driver = delayedPreview{&appDriver{}, func() { now = now.Add(31 * time.Second) }}
	_, err = e.Submit(ctx, "agent", key(now, "slow"), cmd)
	checkError(t, err, "ARTIFACT_CHECK_STALE")
	e.Driver = original
	id := key(now, "second")
	r := applyCommand(t, e, id, cmd)
	missing.Store(true)
	if replay := applyCommand(t, e, id, cmd); !replay.Replayed || r.RunID != replay.RunID {
		t.Fatal(replay)
	}
}

func TestReadinessUsesExecutablePredecessorAfterReversal(t *testing.T) {
	ctx, now, db := t.Context(), origin, memory()
	e := managedEngine(t, db, &now)
	app := managedApp()
	app.ArtifactPolicy.Mode = "monitor"
	fixtureRecord(t, db, store.Applications, applicationName(target), app, nil)
	first := v.VersionRef{Version: "v1", RunID: "run-one", Image: repository + "@sha256:" + strings.Repeat("1", 64)}
	second := v.VersionRef{Version: "v2", RunID: "run-two", Image: "shop:v2"}
	third := v.VersionRef{Version: "v3", RunID: "run-three", Image: "shop:v3"}
	for i, ref := range []v.VersionRef{first, second} {
		r := v.Run{ID: ref.RunID, Target: target, Subject: "agent", EndedAt: &now, State: v.Completed, Release: &v.ReleaseRecord{Candidate: ref, PromotedAt: &now}}
		if i == 1 {
			r.Release.Stable = &first
			r.Steps = []v.Attempt{{Operation: v.Operation{ID: "deploy", State: v.Succeeded, Type: "deploy", Change: &v.Change{Resource: v.Resource{Kind: "Deployment", Name: "first"}}}}}
		}
		fixtureRecord(t, db, store.Runs, r.ID, v.RunRef{Target: target, ID: r.ID, Subject: r.Subject}, r)
	}
	fixtureRecord(t, db, store.Targets, target.ID(), target, v.TargetState{Application: &v.ApplicationState{Mode: "active", Generation: 4, Stable: &second, Previous: &third}})
	for range 2 {
		if err := e.monitorReadiness(ctx, target); err != nil {
			t.Fatal(err)
		}
	}
	_, s, err := e.target(ctx, target, false)
	if err != nil || s.Readiness == nil || s.Readiness.RollbackReady || len(s.Readiness.Checks) != 2 || s.Readiness.Checks[1].Version != "v1" || s.Readiness.Checks[1].ImageStatus != "REGISTRY_NOT_CONFIGURED" || s.Feed.Sequence != 1 {
		t.Fatal(err, s.Readiness, s.Feed)
	}
}
