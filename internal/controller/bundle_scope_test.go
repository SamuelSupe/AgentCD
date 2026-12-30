package controller

import (
	"encoding/json"
	"strings"
	"testing"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/contract"
	"agentcd/internal/executor"
	"agentcd/internal/store"
)

func checkBundleLiveScopes(t *testing.T, e *Engine, target v.Target, want map[string]v.BundleManifestDigest) {
	t.Helper()
	for _, opName := range []string{"bundle_inspect", "target_get"} {
		var out M
		var err error
		args := contract.Args{Namespace: target.Namespace, App: target.App}
		if opName == "bundle_inspect" {
			args.View = "live"
			out, err = e.BundleInspect(t.Context(), "agent", target, args.View)
		} else {
			out, err = e.Target(t.Context(), "agent", target)
		}
		if err != nil {
			t.Fatal(err)
		}
		body, err := json.Marshal(out)
		if err != nil {
			t.Fatal(err)
		}
		op, _ := contract.Lookup(opName)
		if err := op.ValidateReply(body, args, ""); err != nil {
			t.Fatalf("%s live reply: %v %s", opName, err, body)
		}
		resources := out["live"].(M)["resources"].([]M)
		seen := map[string]bool{}
		for _, row := range resources {
			ns, ok := row["namespace"].(string)
			d := want[ns]
			if !ok || seen[ns] || d.UID == "" || row["uid"] != d.UID || row["gvk"] != d.GVK ||
				row["manifestDigest"] == nil || d.Digest != "" && row["manifestDigest"] != d.Digest {
				t.Fatalf("%s returned wrong object: %+v, want %+v", opName, row, want)
			}
			seen[ns] = true
		}
		if len(seen) != len(want) {
			t.Fatalf("%s incomplete: %+v, want %+v", opName, resources, want)
		}
	}
}

func TestBundleLiveResolvesLegacyAndRetainedBindings(t *testing.T) {
	db, kc, now := memory(), newStatefulKubeCluster(t), origin
	cm := v.GVK{Version: "v1", Kind: "ConfigMap"}
	b := v.ManifestBundle{Target: target, Source: v.BundleSource{Repository: "registry.example.org/demo/infra", TagPattern: "^v.*$"},
		Scope: v.BundleScope{Namespaces: []string{target.Namespace, "edge"}, AllowedGVKs: []v.GVK{cm}}}
	fixtureRecord(t, db, store.Bundles, bundleName(target), b, nil)
	stable := &v.BundleVersionRef{Version: "v1", Digest: "sha256:" + strings.Repeat("a", 64)}
	want := map[string]v.BundleManifestDigest{}
	for _, ns := range b.Scope.Namespaces {
		r := v.Resource{Kind: cm.Kind, Name: "shared"}
		d := v.BundleManifestDigest{GVK: cm, Namespace: ns, Name: r.Name, UID: "uid-" + ns}
		want[ns] = d
		kc.putObj(ns, "configmaps", r.Name, M{"apiVersion": "v1", "kind": cm.Kind,
			"metadata": M{"uid": d.UID, "namespace": ns, "name": r.Name}, "data": M{"site": ns}})
		bs := v.BindingState{UID: d.UID}
		if ns == "edge" {
			stable.Resources = append(stable.Resources, d) // Legacy binding predates GVK and namespace.
		} else {
			bs.BundleGVK, bs.BundleNamespace = cm, ns // Retained beyond stable and previous.
		}
		fixtureRecord(t, db, store.Bindings, r.BindingName(ns), v.Binding{Target: target, Resource: r}, bs)
	}
	fixtureRecord(t, db, store.Targets, target.ID(), target, v.TargetState{Bundle: &v.BundleState{Mode: "active", Stable: stable}})
	e := testEngine(t, db, &executor.Kubernetes{Client: kc.client, DB: db}, &now)
	checkBundleLiveScopes(t, e, target, want)
}
