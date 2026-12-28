package controller

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/store"
	"agentcd/internal/workflow"
)

const repository = "registry.example.org/shop/orders"

func autoApp() v.Application {
	app := managedApp()
	app.Strategy, app.Percentages, app.Route, app.Risk.MaxStepPercent = "blueGreen", nil, nil, 100
	app.Versions = nil
	app.ArtifactSource = &v.ArtifactSource{Repository: repository, TagPattern: `v[0-9]+`, Replicas: 2, ConfigMap: "orders-{version}", Config: map[string]string{"CONFIG": "config-{version}"}}
	return app
}
func ci(version, image string) v.Command {
	return v.Command{Kind: "register", Input: v.Input{Target: &target, ReleaseVersion: version, Image: image}}
}
func TestCatalogCannotRetargetRunningRelease(t *testing.T) {
	now, db := origin, memory()
	app := autoApp()
	fixtureRecord(t, db, store.Applications, applicationName(target), app, nil)
	e := managedEngine(t, db, &now)
	first := repository + "@sha256:" + strings.Repeat("1", 64)
	cmd := ci("v1", first)
	response := applyCommand(t, e, key(now, "ci-first"), cmd)
	if response.RunState != v.Completed {
		t.Fatal(response)
	}
	_, err := e.Submit(t.Context(), "agent", key(now, "ci-bad"), ci("v1", repository+"@sha256:"+strings.Repeat("2", 64)))
	checkError(t, err, "ARTIFACT_CONFLICT")
	p, err := e.ReleasePlan(t.Context(), "agent", target, "v1")
	if err != nil || !p.Allowed || p.Release.Candidate.Image != first || p.Release.Candidate.ConfigMap != "orders-v1" {
		t.Fatal(err, p.Findings)
	}
	upload := v.Command{Kind: "release", Input: v.Input{Target: &target, ReleaseVersion: "v1", PreviewDigest: p.PreviewDigest}}
	r := applyCommand(t, e, key(now, "deploy"), upload)
	_, original, err := e.target(t.Context(), target, false)
	if err != nil {
		t.Fatal(err)
	}
	applyCommand(t, e, key(now, "ci-next"), ci("v2", repository+"@sha256:"+strings.Repeat("2", 64)))
	pins := map[string]string{"v1": "sha256:" + strings.Repeat("3", 64), "v3": "sha256:" + strings.Repeat("4", 64)}
	added, denied, err := e.SyncArtifacts(t.Context(), target, *app.ArtifactSource, pins)
	if err != nil || added != 1 || denied != 1 {
		t.Fatalf("wrong registry result %d/%d %v", added, denied, err)
	}
	_, after, err := e.target(t.Context(), target, false)
	if err != nil || v.Digest(after.Run) != v.Digest(original.Run) || after.Run.ID != r.RunID || after.Run.Release.Candidate.Image != first {
		t.Fatal("registration changed active work", err)
	}
	again := managedEngine(t, db, &now)
	replay := applyCommand(t, again, key(now, "ci-first"), cmd)
	if !replay.Replayed || replay.RunID != response.RunID {
		t.Fatal("lost original registration receipt")
	}
	a, err := again.application(t.Context(), "agent", target)
	if err != nil || a.current.ID != r.RunID || len(a.spec.Versions) != 3 || a.digest != original.Run.Release.ApplicationDigest || workflow.Topology(a.spec) != workflow.Topology(app) {
		t.Fatal("lost, invalidated or remapped release", err)
	}
}

type lostPin struct {
	store.Store
	fail bool
}

func (db *lostPin) Update(ctx context.Context, k string, row store.Record, status any) (store.Record, error) {
	updated, err := db.Store.Update(ctx, k, row, status)
	if k == store.Targets && db.fail && err == nil {
		db.fail = false
		return store.Record{}, errors.New("lost target reply")
	}
	return updated, err
}
func TestPinRecoversWithNoPreviousRun(t *testing.T) {
	now, db := origin, memory()
	app := autoApp()
	fixtureRecord(t, db, store.Applications, applicationName(target), app, nil)
	dropped := &lostPin{Store: db}
	e := managedEngine(t, dropped, &now)
	dropped.fail = true
	id := key(now, "first")
	cmd := ci("v1", repository+"@sha256:"+strings.Repeat("a", 64))
	if _, err := e.Submit(t.Context(), "agent", id, cmd); err == nil {
		t.Fatal("fault not injected")
	}
	e = managedEngine(t, db, &now)
	got := applyCommand(t, e, id, cmd)
	if !got.Replayed || got.RunState != v.Completed {
		t.Fatal(got)
	}
	_, state, err := e.target(t.Context(), target, false)
	if err != nil || len(state.Catalog) != 1 || state.Pending != nil || state.Run != nil {
		t.Fatal("registration was not recovered", err)
	}
}

func TestRegistryBatchIsolatesInvalidVersions(t *testing.T) {
	now, db := origin, memory()
	app := autoApp()
	app.Versions = []v.Artifact{{Version: "initial", Image: "static:v1", Replicas: 2, ConfigMap: "orders-v1", Config: map[string]string{"CONFIG": "original"}}}
	fixtureRecord(t, db, store.Applications, applicationName(target), app, nil)
	e := managedEngine(t, db, &now)
	digest := "sha256:" + strings.Repeat("0", 64)
	pins := map[string]string{"v1": digest, "v2": digest, "v3": "invalid"}
	added, rejected, err := e.SyncArtifacts(t.Context(), target, *app.ArtifactSource, pins)
	if err != nil || added != 1 || rejected != 2 {
		t.Fatalf("batch %d/%d: %v", added, rejected, err)
	}
	a, err := e.application(t.Context(), "agent", target)
	if err != nil || len(a.spec.Versions) != 2 || a.spec.Versions[1].Version != "v2" || a.spec.Versions[1].Config["CONFIG"] != "config-v2" {
		t.Fatal(err, a.spec.Versions)
	}
	page, err := e.Artifacts(t.Context(), "agent", target, "", 1)
	if err != nil || page["total"] != 2 || page["next"] != "initial" {
		t.Fatal(err, page)
	}
	page, err = e.Artifacts(t.Context(), "agent", target, "initial", 1)
	if err != nil || page["next"] != nil || page["items"].([]map[string]any)[0]["version"] != "v2" {
		t.Fatal(err, page)
	}
	// A changed filter that still matches v2 preserves the pin. A new
	// configuration template cannot change v2 or be attached retroactively.
	records := a.catalog
	app.ArtifactSource.TagPattern = "v[2-8]"
	matching := application{spec: app}
	if err = matching.attachCatalog(records); err != nil || len(matching.spec.Versions) != 2 {
		t.Fatal("lost matching pin", err)
	}
	app.ArtifactSource.Config["CONFIG"] = "revised"
	changed := application{spec: app}
	if err = changed.attachCatalog(records); err != nil || len(changed.spec.Versions) != 1 {
		t.Fatal("reinterpreted a pin", err)
	}
	app.Versions = append(app.Versions, v.Artifact{Version: "v2", Image: "static:replacement"})
	clash := application{spec: app}
	checkError(t, clash.attachCatalog(records), "ARTIFACT_CONFLICT")
}

func TestRegistrationNeedsRepositoryAndActiveTarget(t *testing.T) {
	now, db := origin, memory()
	app := autoApp()
	fixtureRecord(t, db, store.Applications, applicationName(target), app, nil)
	e := managedEngine(t, db, &now)
	pin := "@sha256:" + strings.Repeat("b", 64)
	for _, sample := range []struct{ name, version, image string }{
		{"sibling", "v1", repository + "-dev" + pin},
		{"tag", "latest", repository + pin},
	} {
		_, err := e.Submit(t.Context(), "agent", key(now, sample.name), ci(sample.version, sample.image))
		checkError(t, err, "ARTIFACT_REJECTED")
	}
	a, err := e.application(t.Context(), "agent", target)
	if err != nil {
		t.Fatal(err)
	}
	applyCommand(t, e, key(now, "pause-app"), v.Command{Kind: "manage", Input: v.Input{Target: &target, AppDigest: a.appDigest(), Mode: "suspended", Reason: "maintenance"}})
	_, err = e.Submit(t.Context(), "agent", key(now, "paused"), ci("v1", repository+pin))
	checkError(t, err, "APP_INACTIVE")
	added, rejected, err := e.SyncArtifacts(t.Context(), target, *app.ArtifactSource, map[string]string{"v1": pin[1:]})
	if err != nil || added != 0 || rejected != 1 {
		t.Fatal("registry bypassed suspension", added, rejected, err)
	}
}

func TestCatalogRechecksGrantsUpdatesAndReplacement(t *testing.T) {
	ctx, now, db := t.Context(), origin, memory()
	app := autoApp()
	name := applicationName(target)
	fixtureRecord(t, db, store.Applications, name, app, nil)
	e := managedEngine(t, db, &now)
	auth := &revocableRead{}
	e.Policy = auth
	pin := "sha256:" + strings.Repeat("a", 64)
	pins := map[string]string{"v1": pin}
	for i := range 2 {
		added, denied, err := e.SyncArtifacts(ctx, target, *app.ArtifactSource, pins)
		if err != nil || added != 1-i || denied != 0 {
			t.Fatal(added, denied, err)
		}
	}
	page, err := e.Artifacts(ctx, "backup", target, "", 1)
	if err != nil || page["total"] != 1 {
		t.Fatal(page, err)
	}
	page["items"].([]map[string]any)[0]["image"] = "caller mutation"
	auth.denied.Store(true)
	_, err = e.Artifacts(ctx, "backup", target, "", 1)
	checkError(t, err, "FORBIDDEN")
	page, err = e.Artifacts(ctx, "agent", target, "", 1)
	if err != nil || page["items"].([]map[string]any)[0]["image"] != repository+"@"+pin {
		t.Fatal(page, err)
	}
	pins["v1"] = "sha256:" + strings.Repeat("b", 64)
	if added, denied, err := e.SyncArtifacts(ctx, target, *app.ArtifactSource, pins); err != nil || added != 0 || denied != 1 {
		t.Fatal("retag accepted", added, denied, err)
	}
	pins["v1"] = pin
	ciRun := applyCommand(t, e, key(now, "register-next"), ci("v2", repository+"@"+pin))
	page, err = e.Artifacts(ctx, "agent", target, "v1", 1)
	if err != nil || page["total"] != 2 || page["items"].([]map[string]any)[0]["runId"] != ciRun.RunID {
		t.Fatal("stale target", page, err)
	}
	old, err := db.Get(ctx, store.Applications, name)
	if err != nil {
		t.Fatal(err)
	}
	if err = db.Delete(ctx, store.Applications, old); err != nil {
		t.Fatal(err)
	}
	newApp := autoApp()
	newApp.ArtifactSource.Config["CONFIG"] = "replacement"
	fixtureRecord(t, db, store.Applications, name, newApp, nil)
	page, err = e.Artifacts(ctx, "agent", target, "", 30)
	if err != nil || page["total"] != 0 || page["inactivePins"] != 2 {
		t.Fatal("old template pins remained active", page, err)
	}
	_, _, err = e.SyncArtifacts(ctx, target, *app.ArtifactSource, pins)
	checkError(t, err, "SOURCE_CHANGED")
}

type blockingCatalogStore struct {
	store.Store
	block            atomic.Bool
	reading, proceed chan struct{}
}

func (db *blockingCatalogStore) Get(ctx context.Context, kind, name string) (store.Record, error) {
	if kind == store.Targets && db.block.CompareAndSwap(true, false) {
		close(db.reading)
		select {
		case <-db.proceed:
		case <-ctx.Done():
			return store.Record{}, ctx.Err()
		}
	}
	return db.Store.Get(ctx, kind, name)
}

func TestUnchangedSyncDoesNotBlockSuspension(t *testing.T) {
	now := origin
	db := &blockingCatalogStore{Store: memory(), reading: make(chan struct{}), proceed: make(chan struct{})}
	app := autoApp()
	fixtureRecord(t, db, store.Applications, applicationName(target), app, nil)
	e := managedEngine(t, db, &now)
	pins := map[string]string{"v1": "sha256:" + strings.Repeat("f", 64)}
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	for range 2 {
		if _, denied, err := e.SyncArtifacts(ctx, target, *app.ArtifactSource, pins); err != nil || denied != 0 {
			t.Fatal(denied, err)
		}
	}
	a, err := e.application(ctx, "agent", target)
	if err != nil {
		t.Fatal(err)
	}
	db.block.Store(true)
	done := make(chan error, 1)
	go func() {
		added, denied, err := e.SyncArtifacts(ctx, target, *app.ArtifactSource, pins)
		if err == nil && (added != 0 || denied != 1) {
			err = errors.New("ignored suspension during poll")
		}
		done <- err
	}()
	select {
	case <-db.reading:
	case <-ctx.Done():
		t.Fatal("did not re-read target")
	}
	applyCommand(t, e, key(now, "suspend-during-poll"), v.Command{Kind: "manage", Input: v.Input{Target: &target, AppDigest: a.appDigest(), Mode: "suspended", Reason: "maintenance"}})
	close(db.proceed)
	if err = <-done; err != nil {
		t.Fatal(err)
	}
}

func TestCatalogLifecycleLargeRegistryAndReactivation(t *testing.T) {
	ctx, now, db := t.Context(), origin, memory()
	app := autoApp()
	app.Retention = v.Retention{KeepVersions: 8, WarnPercent: 75}
	fixtureRecord(t, db, store.Applications, applicationName(target), app, nil)
	e := managedEngine(t, db, &now)
	pins := map[string]string{}
	for i := range 300 {
		pins[fmt.Sprintf("v%03d", i)] = fmt.Sprintf("sha256:%064x", i+1)
	}
	sync := func(added, rejected int) {
		t.Helper()
		a, r, err := e.SyncArtifacts(ctx, target, *app.ArtifactSource, pins)
		if err != nil || a != added || r != rejected {
			t.Fatal(a, r, err)
		}
	}
	sync(300, 0)
	e = managedEngine(t, db, &now)
	sync(0, 0)
	_, s, err := e.target(ctx, target, false)
	if err != nil || !s.CapacityWarning || len(s.Catalog) != 8 || s.PinHistory.Count != 292 || s.Feed.Sequence != 301 {
		t.Fatal(len(s.Catalog), s.PinHistory.Count, s.Feed.Sequence, err)
	}
	old := pins["v000"]
	pins["v000"] = pins["v099"]
	sync(0, 1)
	_, err = e.Submit(ctx, "agent", key(now, "retag"), ci("v000", repository+"@"+pins["v000"]))
	checkError(t, err, "ARTIFACT_CONFLICT")
	applyCommand(t, e, key(now, "revive"), ci("v000", repository+"@"+old))
	p, err := e.ReleasePlan(ctx, "agent", target, "v000")
	if err != nil || !p.Allowed {
		t.Fatal(err, p)
	}
	applyCommand(t, e, key(now, "release-old"), v.Command{Kind: "release", Input: v.Input{Target: &target, ReleaseVersion: "v000", PreviewDigest: p.PreviewDigest}})
	pins = map[string]string{}
	for i := 300; i < 330; i++ {
		pins[fmt.Sprintf("v%03d", i)] = old
	}
	sync(30, 0)
	_, s, err = e.target(ctx, target, false)
	if err != nil || s.Catalog[0].Version != "v000" || len(s.Catalog) != 8 || s.Run.Release.Candidate.Version != "v000" {
		t.Fatal("evicted a pending release", err, s.Catalog)
	}
}
