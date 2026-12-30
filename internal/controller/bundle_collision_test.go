package controller

import (
	v "agentcd/api/v1alpha1"
	"agentcd/internal/store"
	"strings"
	"testing"
)

func TestBundleAndApplicationStayExclusive(t *testing.T) {
	for _, action := range []string{"compact", "sync", "ci", "release"} {
		t.Run(action, func(t *testing.T) {
			ctx, db, now := t.Context(), memory(), origin
			e := managedEngine(t, db, &now)
			b := v.ManifestBundle{Target: target, Source: v.BundleSource{Repository: "registry.example.org/shop/infra", TagPattern: "^v[0-9]+$"}, Scope: v.BundleScope{Namespaces: []string{target.Namespace}, AllowedGVKs: []v.GVK{{Version: "v1", Kind: "ConfigMap"}}}}
			fixtureRecord(t, db, store.Bundles, bundleName(target), b, nil)
			if _, err := e.Submit(ctx, "agent", key(now, "bundle-reg"), v.Command{Kind: "bundleRegister", Input: v.Input{Target: &target, BundleVersion: "v0", BundleDigest: "sha256:" + strings.Repeat("a", 64)}}); err != nil {
				t.Fatal(err)
			}
			app := autoApp()
			app.Versions = []v.Artifact{{Version: "v7", Image: "shop:v7", Replicas: 2, ConfigMap: "cfg-v7", Config: map[string]string{"CONFIG": "v7"}}}
			fixtureRecord(t, db, store.Applications, applicationName(target), app, nil)
			var err error
			digest := "sha256:" + strings.Repeat("b", 64)
			switch action {
			case "compact":
				if err = e.Compact(ctx); err != nil {
					t.Fatal(err)
				}
			case "sync":
				_, _, err = e.SyncArtifacts(ctx, target, *app.ArtifactSource, map[string]string{"v5": digest})
			case "ci":
				_, err = e.Submit(ctx, "agent", key(now, "ci"), ci("v6", repository+"@"+digest))
			case "release":
				var p v.Preview
				p, err = e.ReleasePlan(ctx, "agent", target, "v7")
				if err == nil && p.Allowed {
					_, err = e.Submit(ctx, "agent", key(now, "submit"), v.Command{Kind: "release", Input: v.Input{Target: &target, ReleaseVersion: "v7", PreviewDigest: p.PreviewDigest}})
				}
			}
			_, s, rerr := e.target(ctx, target, false)
			if rerr != nil || len(s.Catalog) != 1 || s.Catalog[0].Version != "v0" || s.PinHistory.Count != 0 || s.Application != nil {
				t.Errorf("collision mutated catalog or application: catalog=%+v history=%d application=%t err=%v read=%v", s.Catalog, s.PinHistory.Count, s.Application != nil, err, rerr)
			}
			if action != "compact" {
				checkError(t, err, v.CodeOwnershipConflict)
			}
		})
	}
}

func TestBundleCannotTakeApplicationPinsAfterDeclarationDeletion(t *testing.T) {
	ctx, db, now := t.Context(), memory(), origin
	e := managedEngine(t, db, &now)
	a := autoApp()
	fixtureRecord(t, db, store.Applications, applicationName(target), a, nil)
	applyCommand(t, e, key(now, "ci-pin"), ci("v1", repository+"@sha256:"+strings.Repeat("1", 64)))
	row, err := db.Get(ctx, store.Applications, applicationName(target))
	if err != nil || db.Delete(ctx, store.Applications, row) != nil {
		t.Fatal("declaration removal failed", err)
	}
	b := v.ManifestBundle{Target: target, Source: v.BundleSource{Repository: "registry.example.org/shop/infra", TagPattern: "^v[0-9]+$"}, Scope: v.BundleScope{Namespaces: []string{target.Namespace}, AllowedGVKs: []v.GVK{{Version: "v1", Kind: "ConfigMap"}}}}
	fixtureRecord(t, db, store.Bundles, bundleName(target), b, nil)
	_, err = e.Submit(ctx, "agent", key(now, "reg"), v.Command{Kind: "bundleRegister", Input: v.Input{Target: &target, BundleVersion: "v2", BundleDigest: "sha256:" + strings.Repeat("a", 64)}})
	if err := e.Compact(ctx); err != nil {
		t.Fatal(err)
	}
	_, s, rerr := e.target(ctx, target, false)
	if rerr != nil || len(s.Catalog) != 1 || s.Catalog[0].Version != "v1" || s.PinHistory.Count != 0 {
		t.Fatalf("application catalog changed after declaration swap: %+v, archived=%d err=%v", s.Catalog, s.PinHistory.Count, rerr)
	}
	checkError(t, err, v.CodeOwnershipConflict)
}
