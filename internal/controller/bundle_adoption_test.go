package controller

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/executor"
	"agentcd/internal/registry"
	"agentcd/internal/store"
)

func TestBundleAdoptionRecoveryAcrossScopes(t *testing.T) {
	for _, stage := range []string{"before commit", "lost commit", "partial projection"} {
		t.Run(stage, func(t *testing.T) {
			ctx, db, kc := t.Context(), memory(), newStatefulKubeCluster(t)
			const who = "operator"
			b := v.ManifestBundle{Target: target, Source: v.BundleSource{Repository: "registry.example.org/shop/infra", TagPattern: "^v[0-9]+$"},
				Scope: v.BundleScope{Namespaces: []string{target.Namespace, "edge"}, AllowedGVKs: []v.GVK{{Version: "v1", Kind: "ConfigMap"}, {Group: "rbac.authorization.k8s.io", Version: "v1", Kind: "ClusterRole"}}}}
			fixtureRecord(t, db, store.Bundles, bundleName(target), b, nil)
			pol := bundlePolicy(t, db, target, "bot", []string{who})
			var objects []registry.BundleObject
			config := func(ns, uid string) {
				kc.putObj(ns, "configmaps", "shared", M{"apiVersion": "v1", "kind": "ConfigMap", "metadata": M{"namespace": ns, "name": "shared", "uid": uid}, "data": M{"mode": "ok"}})
			}
			for _, ns := range b.Scope.Namespaces {
				config(ns, ns+"-uid")
				objects = append(objects, bundleObj("v1", "ConfigMap", ns, "shared", M{"data": M{"mode": "ok"}}))
			}
			kc.putObj("_cluster", "clusterroles", "reader", M{"apiVersion": "rbac.authorization.k8s.io/v1", "kind": "ClusterRole", "metadata": M{"name": "reader", "uid": "role-uid"}, "rules": []any{}})
			objects = append(objects, bundleObj("rbac.authorization.k8s.io/v1", "ClusterRole", "", "reader", M{"rules": []any{}}))
			start := func(storage store.Store) *Engine {
				e := New(storage, pol, &executor.Kubernetes{Client: kc.client, DB: storage})
				e.Clock = func() time.Time { return origin }
				e.BundleFetcher = func(context.Context, v.Target, string) (*registry.Bundle, error) {
					return &registry.Bundle{Objects: objects}, nil
				}
				if err := e.Recover(ctx); err != nil {
					t.Fatal(err)
				}
				e.Ready.Store(true)
				return e
			}
			fault := &adoptionFault{Store: db}
			e := start(fault)
			if _, err := e.Submit(ctx, who, key(origin, "reg"), v.Command{Kind: "bundleRegister", Input: v.Input{Target: &target, BundleVersion: "v1", BundleDigest: "sha256:" + strings.Repeat("a", 64)}}); err != nil {
				t.Fatal(err)
			}
			p, err := e.BundleAdoptPlan(ctx, who, target, "v1")
			if err != nil || !p.Allowed {
				t.Fatal(err, p.Findings)
			}
			fault.at = stage
			id := key(origin, "adopt")
			cmd := v.Command{Kind: "bundleAdopt", Input: v.Input{Target: &target, BundleVersion: "v1", PreviewDigest: p.PreviewDigest, Reason: "adopt"}}
			if _, err = e.Submit(ctx, who, id, cmd); !errors.Is(err, errLostAdoption) {
				t.Fatal("fault not reached", err)
			}
			config("edge", "replacement")
			e = start(db)
			result, err := e.Submit(ctx, who, id, cmd)
			claims, lerr := db.List(ctx, store.Bindings)
			if lerr != nil {
				t.Fatal(lerr)
			}
			if stage == "before commit" {
				checkError(t, err, "PREVIEW_STALE")
				if len(claims) != 0 {
					t.Fatalf("rejected adoption kept %d reservations", len(claims))
				}
				return
			}
			if err != nil || !result.Replayed || result.RunState != v.Completed || len(claims) != 3 {
				t.Fatal("lost committed adoption", err, len(claims))
			}
			for _, row := range claims {
				st := decStat[v.BindingState](row)
				if st.UID == "" || st.BundleNamespace == "edge" && st.UID != "edge-uid" {
					t.Fatal("lost reviewed identity", st)
				}
			}
		})
	}
}
