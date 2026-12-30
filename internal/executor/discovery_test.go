package executor

import (
	"sync/atomic"
	"testing"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/store"
	"agentcd/internal/workflow"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

func TestBundleBindingRejectsCrossGroupReuseAndUnknownRepair(t *testing.T) {
	group := schema.GroupVersion{Group: "samples.example.org", Version: "v1"}
	other := schema.GroupVersion{Group: "other.example.org", Version: "v1"}
	mapper := meta.NewDefaultRESTMapper([]schema.GroupVersion{group, other})
	for _, gv := range []schema.GroupVersion{group, other} {
		mapper.AddSpecific(gv.WithKind("Mouse"), gv.WithResource("mice"), gv.WithResource("mouse"), meta.RESTScopeNamespace)
	}
	first, second := gvkFromSchema(group.WithKind("Mouse")), gvkFromSchema(other.WithKind("Mouse"))
	b := sampleBundleSpec()
	b.Scope.AllowedGVKs = []v.GVK{first, second}
	manifest := mustUnstructured(M{"apiVersion": group.String(), "kind": first.Kind, "metadata": M{"name": "shared", "namespace": "shop"}})
	collision := manifest.DeepCopy()
	collision.SetAPIVersion(other.String())
	k := &Kubernetes{Mapper: mapper}
	if _, err := k.validateBundleManifests(b, []*obj{manifest, collision}); !isFault(err, "INVALID_RESOURCE") {
		t.Fatalf("two groups shared one binding: %v", err)
	}
	for _, tc := range []struct {
		name        string
		stored      v.GVK
		previous    v.GVK
		retainedUID string
		repair      bool
	}{
		{"foreign binding", second, v.GVK{}, "", false},
		{"foreign legacy inventory", v.GVK{}, second, "", false},
		{"unknown legacy inventory", v.GVK{}, v.GVK{}, "", false},
		{"known repair", first, v.GVK{}, "", true},
		{"legacy repair", v.GVK{}, first, "", true},
		{"retained legacy repair", v.GVK{}, first, "old", true},
		{"retained foreign group", v.GVK{}, second, "old", false},
		{"retained different UID", v.GVK{}, first, "different", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bm, db := newBundleMockServer(t), newSecPropStore()
			k := &Kubernetes{Client: bm.client, DB: db, Mapper: mapper}
			r := res(first.Kind, "shared")
			s := v.BindingState{UID: "old", BundleGVK: tc.stored}
			if tc.stored.Kind != "" {
				s.BundleNamespace = "shop"
			}
			db.seedBinding(b.Target, r, s)
			var inventory []v.BundleManifestDigest
			if tc.previous.Kind != "" {
				inventory = []v.BundleManifestDigest{{GVK: tc.previous, Namespace: "shop", Name: r.Name, UID: s.UID}}
			}
			objects := []*obj{manifest}
			ctx := t.Context()
			if tc.retainedUID != "" {
				inventory[0].UID = tc.retainedUID
				row, err := db.Create(ctx, store.Targets, b.Target.ID(), b.Target)
				if err != nil {
					t.Fatal(err)
				}
				state := v.TargetState{Bundle: &v.BundleState{Mode: "active", Stable: &v.BundleVersionRef{Version: "v2"},
					Previous: &v.BundleVersionRef{Version: "v1", Resources: inventory}}}
				if _, err = db.Update(ctx, store.Targets, row, state); err != nil {
					t.Fatal(err)
				}
				inventory = nil
			}
			preview, err := k.BundlePreview(ctx, b, "v1", "digest", objects, inventory, false)
			if err != nil || preview.Allowed != tc.repair {
				t.Fatalf("preview: %+v %v", preview, err)
			}
			task := &Task{Target: b.Target, Bundle: &b, BundleObjects: objects, BundlePrevious: inventory,
				Action: v.Action{Type: "bundleApply", BundleVersion: "v1"}, Op: v.Operation{ID: "op", State: v.Started, Sent: true}}
			k.Execute(ctx, task, false)
			_, got, found := k.bindingOf(ctx, b.Target, r)
			if tc.repair {
				if task.Op.State != v.Succeeded || !found || got.BundleGVK != first || got.UID == s.UID || got.UID == "" {
					t.Fatalf("repair failed: %+v %+v", task.Op, got)
				}
			} else if task.Op.Code != v.CodeOwnershipConflict || !found || got != s || atomic.LoadInt32(&bm.writeCalls) != 0 {
				t.Fatalf("blocked repair changed ownership: %+v %+v", task.Op, got)
			}
		})
	}
}

func TestBundleDiscoveryRejectsScopeAndVersionAliases(t *testing.T) {
	bm := newBundleMockServer(t)
	gv := schema.GroupVersion{Group: "samples.example.org", Version: "v1"}
	v2 := schema.GroupVersion{Group: gv.Group, Version: "v2"}
	m := meta.NewDefaultRESTMapper([]schema.GroupVersion{gv, v2})
	for _, version := range []schema.GroupVersion{gv, v2} {
		m.AddSpecific(version.WithKind("Mouse"), version.WithResource("mice"), version.WithResource("mouse"), meta.RESTScopeRoot)
	}
	k := &Kubernetes{Client: bm.client, Mapper: m}
	b := sampleBundleSpec()
	one, two := gvkFromSchema(gv.WithKind("Mouse")), gvkFromSchema(v2.WithKind("Mouse"))
	b.Scope.AllowedGVKs = []v.GVK{one, two}
	b.Source.Repository = "registry.example.org/demo/mice"
	b.Source.TagPattern = "^v.*$"
	b.WaitReady = true
	b.HealthChecks = []v.BundleHealthCheck{{GVK: one, Name: "shared", Conditions: []v.CRCondition{{Path: ".status.phase", Equals: "Running"}}}}
	if err := workflow.ManifestBundle(b); err != nil {
		t.Fatalf("unknown cluster-scoped GVK failed declaration validation: %v", err)
	}
	manifest := mustUnstructured(M{"apiVersion": gv.String(), "kind": one.Kind, "metadata": M{"name": "shared"}})
	if _, err := k.validateBundleManifests(b, []*obj{manifest}); err != nil {
		t.Fatal(err)
	}
	if gvr, ns, err := k.validateBundlePruneTarget(b, v.BundleResourceDiff{GVK: one, Name: "shared"}); err != nil || ns || gvr.Resource != "mice" {
		t.Fatalf("scope and plural must come from discovery: %+v %t %v", gvr, ns, err)
	}
	bad := manifest.DeepCopy()
	bad.SetNamespace("shop")
	if _, err := k.validateBundleManifests(b, []*obj{bad}); !isFault(err, "INVALID_RESOURCE") {
		t.Fatalf("cluster-scoped object carrying a namespace accepted: %v", err)
	}
	if _, err := k.getGVK(t.Context(), gv.WithKind(one.Kind), "shop", "shared"); !isFault(err, v.CodeUnsupportedResource) {
		t.Fatalf("namespaced operator followed a cluster-scoped mapping: %v", err)
	}
	alias := manifest.DeepCopy()
	alias.SetAPIVersion(v2.String())
	if _, err := k.validateBundleManifests(b, []*obj{manifest, alias}); !isFault(err, "INVALID_RESOURCE") {
		t.Fatalf("two API versions of one object accepted: %v", err)
	}
	if _, err := k.validateBundleManifests(b, []*obj{alias}); !isFault(err, "INVALID_RESOURCE") {
		t.Fatalf("health check for another served version accepted: %v", err)
	}
	if _, _, err := k.resolveGVR(gv.WithKind("Missing")); !isFault(err, v.CodeUnsupportedResource) {
		t.Fatalf("missing GVK guessed after discovery failure: %v", err)
	}
}
