package controller

import (
	"fmt"
	"testing"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/executor"
	"agentcd/internal/store"
)

func TestBundleRetentionPinsSurviveCompactionAndRestart(t *testing.T) {
	ctx, db, target, now := t.Context(), memory(), v.Target{Namespace: "shop", App: "infra"}, origin
	b := v.ManifestBundle{
		Target:    target,
		Source:    v.BundleSource{Repository: "registry.example.org/shop/infra", TagPattern: "^v[0-9]+$"},
		Scope:     v.BundleScope{Namespaces: []string{"shop"}, AllowedGVKs: []v.GVK{{Version: "v1", Kind: "ConfigMap"}}},
		Retention: v.Retention{KeepVersions: 2, VersionDays: 1, WarnPercent: 50},
	}
	fixtureRecord(t, db, store.Bundles, bundleName(target), b, nil)
	auth := bundlePolicy(t, db, target, "bot", []string{"operator"})
	restart := func() *Engine {
		e := New(db, auth, &executor.Kubernetes{DB: db})
		e.Clock = func() time.Time { return now }
		if err := e.Recover(ctx); err != nil {
			t.Fatal(err)
		}
		e.Ready.Store(true)
		return e
	}
	e := restart()
	register := func(version, value int) error {
		_, err := e.Submit(ctx, "operator", key(now, fmt.Sprintf("req%d-%d", version, value)), v.Command{Kind: "bundleRegister", Input: v.Input{Target: &target, BundleVersion: fmt.Sprintf("v%d", version), BundleDigest: fmt.Sprintf("sha256:%064x", value)}})
		return err
	}
	for i := 1; i <= 75; i++ {
		if err := register(i, i); err != nil {
			t.Fatal(i, err)
		}
		if i == 2 {
			row, s, err := e.target(ctx, target, false)
			if err != nil {
				t.Fatal(err)
			}
			ref := func(i int) *v.BundleVersionRef {
				item := s.Catalog[i]
				return &v.BundleVersionRef{Version: item.Version, Digest: item.Digest}
			}
			s.Bundle = &v.BundleState{Mode: "active", Stable: ref(1), Previous: ref(0)}
			if _, err := db.Update(ctx, store.Targets, row, s); err != nil {
				t.Fatal(err)
			}
		}
	}
	check := func(archived int, active ...string) {
		t.Helper()
		_, s, err := e.target(ctx, target, false)
		if err != nil || len(s.Catalog) != len(active) || s.PinHistory.Count != archived {
			t.Fatalf("active=%d archived=%d err=%v", len(s.Catalog), s.PinHistory.Count, err)
		}
		for i, version := range active {
			if s.Catalog[i].Version != version {
				t.Fatalf("catalog[%d]=%s, want %s", i, s.Catalog[i].Version, version)
			}
		}
	}
	// Stable and previous consume the budget. A new candidate still needs a slot.
	check(72, "v1", "v2", "v75")
	status, err := e.RetentionStatus(ctx, "operator", target)
	if err != nil {
		t.Fatal(err)
	}
	p := status["policy"].(v.Retention)
	if p.KeepVersions != 2 || p.VersionDays != 1 || p.WarnPercent != 50 || status["warning"] != true {
		t.Fatal(status)
	}
	expire := func() {
		now = now.Add(48 * time.Hour)
		if err := e.Compact(ctx); err != nil {
			t.Fatal(err)
		}
		check(73, "v1", "v2")
	}
	expire()
	e = restart()
	checkError(t, register(3, 99), "ARTIFACT_CONFLICT")
	if err := register(3, 3); err != nil {
		t.Fatal(err)
	}
	check(73, "v1", "v2", "v3")
	expire()
}
