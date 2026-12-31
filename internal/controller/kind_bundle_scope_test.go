//go:build integration

package controller

import (
	"context"
	"strings"
	"testing"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/executor"
	"agentcd/internal/store"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/wait"
)

func TestKindBundleNamespaceBootstrap(t *testing.T) {
	_, driver, target := kindEnvironment(t)
	ctx, ns := t.Context(), target.Namespace+"-new"
	b := v.ManifestBundle{Target: target, WaitReady: true, TimeoutSeconds: 20,
		Scope: v.BundleScope{Namespaces: []string{ns}, AllowedGVKs: []v.GVK{
			{Version: "v1", Kind: "Namespace"}, {Version: "v1", Kind: "ConfigMap"},
		}}}
	cm := bundleObj("v1", "ConfigMap", ns, "settings", M{"data": M{"mode": "active"}}).Object
	cm.SetFinalizers([]string{"example.org/cleanup"})
	objects := []*unstructured.Unstructured{cm, bundleObj("v1", "Namespace", "", ns, nil).Object}
	digest := "sha256:" + strings.Repeat("a", 64)
	p, err := driver.BundlePreview(ctx, b, "v1", digest, objects, nil, false)
	if err != nil || !p.Allowed || len(p.Diffs) != 2 {
		t.Fatalf("bootstrap preview: %+v %v", p, err)
	}
	namespaces := driver.Core.Namespaces()
	if _, err := namespaces.Get(ctx, ns, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("preview wrote Namespace or GET failed: %v", err)
	}
	task := &executor.Task{Target: target, Bundle: &b, BundleObjects: objects,
		BundleExpected: reviewedBundleResources(p.Diffs),
		Action:         v.Action{Type: "bundleApply", BundleVersion: "v1", BundleDigest: digest},
		Op:             v.Operation{ID: "bootstrap", State: v.Started, Sent: true}}
	driver.Execute(ctx, task, false)
	created, err := namespaces.Get(ctx, ns, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		if err := namespaces.Delete(ctx, ns, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &created.UID}}); err != nil {
			t.Error(err)
		}
	})
	if task.Op.State != v.Succeeded || len(task.AppliedBundle) != 2 {
		t.Fatalf("apply: %+v", task.Op)
	}
	configs := driver.Core.ConfigMaps(ns)
	live, err := configs.Get(ctx, cm.GetName(), metav1.GetOptions{})
	if err != nil || len(live.Finalizers) != 1 || live.Finalizers[0] != "example.org/cleanup" {
		t.Fatalf("config: %+v %v", live, err)
	}
	live.Finalizers = nil
	if _, err := configs.Update(ctx, live, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	stable := v.BundleVersionRef{Version: "v1", Digest: digest, Resources: task.AppliedBundle}
	plan, err := driver.BundleObserve(ctx, b, stable, objects)
	if err != nil {
		t.Fatal(err)
	}
	for _, d := range plan.Diffs {
		if d.GVK.Kind == "ConfigMap" && d.Op == v.BundleOpUpdate && d.BeforeDigest != d.AfterDigest {
			return
		}
	}
	t.Fatalf("missing finalizer drift: %+v", plan)
}

func TestKindBundleDiscoveryAndLive(t *testing.T) {
	db, driver, target := kindEnvironment(t)
	_, _, edge := kindEnvironment(t)
	ctx, group := t.Context(), target.Namespace+".test.agentcd.io"
	cm, mouse := v.GVK{Version: "v1", Kind: "ConfigMap"}, v.GVK{Group: group, Version: "v1", Kind: "Mouse"}
	if _, err := driver.Mapper.RESTMapping(schema.GroupKind{Kind: cm.Kind}, cm.Version); err != nil {
		t.Fatal(err)
	}
	crds := driver.Client.Resource(schema.GroupVersionResource{Group: "apiextensions.k8s.io", Version: "v1", Resource: "customresourcedefinitions"})
	crd := bundleObj("apiextensions.k8s.io/v1", "CustomResourceDefinition", "", "mice."+group, M{"spec": M{
		"group": group, "scope": "Cluster", "names": M{"kind": mouse.Kind, "plural": "mice"},
		"versions": []any{M{"name": "v1", "served": true, "storage": true, "schema": M{"openAPIV3Schema": M{
			"type": "object", "properties": M{"spec": M{"type": "object", "properties": M{"mode": M{"type": "string"}}}},
		}}}},
	}}).Object
	created, err := crds.Create(ctx, crd, metav1.CreateOptions{FieldManager: "fixture"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		if err := crds.Delete(ctx, created.GetName(), metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: new(created.GetUID())}}); err != nil {
			t.Error(err)
		}
	})
	if err := wait.PollUntilContextTimeout(ctx, 200*time.Millisecond, 30*time.Second, true, func(ctx context.Context) (bool, error) {
		o, err := crds.Get(ctx, created.GetName(), metav1.GetOptions{})
		if err != nil {
			return false, err
		}
		status, _ := o.Object["status"].(M)
		conditions, _ := status["conditions"].([]any)
		for _, c := range conditions {
			if c.(M)["type"] == "Established" && c.(M)["status"] == "True" {
				return true, nil
			}
		}
		return false, nil
	}); err != nil {
		t.Fatal(err)
	}

	b := v.ManifestBundle{Target: target, Source: v.BundleSource{Repository: "registry.example.org/demo/infra", TagPattern: "^v.*$"},
		Scope:     v.BundleScope{Namespaces: []string{target.Namespace, edge.Namespace}, AllowedGVKs: []v.GVK{cm, mouse}},
		WaitReady: true, TimeoutSeconds: 20}
	fixtureRecord(t, db, store.Bundles, bundleName(target), b, nil)
	objects := []*unstructured.Unstructured{
		bundleObj("v1", cm.Kind, target.Namespace, "shared", M{"data": M{"site": "home"}}).Object,
		bundleObj("v1", cm.Kind, edge.Namespace, "shared", M{"data": M{"site": "edge"}}).Object,
		bundleObj(group+"/v1", mouse.Kind, "", target.Namespace, M{"spec": M{"mode": "active"}}).Object,
	}
	digest := "sha256:" + strings.Repeat("a", 64)
	preview, err := driver.BundlePreview(ctx, b, "v1", digest, objects, nil, false)
	if err != nil || !preview.Allowed {
		t.Fatalf("bundle preview: %+v %v", preview, err)
	}
	summary, err := driver.BundleApply(ctx, b, "v1", digest, objects, nil, "scope-test")
	if err != nil || summary.Created != len(objects) || summary.Ready != len(objects) {
		t.Fatalf("bundle apply: %+v %v", summary, err)
	}
	want := map[string]v.BundleManifestDigest{}
	for _, d := range summary.Diffs {
		want[d.Namespace] = v.BundleManifestDigest{GVK: d.GVK, Namespace: d.Namespace, Name: d.Name, UID: d.UID, Digest: d.AfterDigest}
		t.Logf("created %s namespace=%q name=%s uid=%s", d.GVK, d.Namespace, d.Name, d.UID)
	}
	if len(want) != len(objects) || want[""].GVK != mouse {
		t.Fatalf("wrong scopes: %+v", want)
	}
	// Exercise persisted binding metadata before a stable revision exists.
	fixtureRecord(t, db, store.Targets, target.ID(), target, v.TargetState{Bundle: &v.BundleState{Mode: "active"}})
	now := time.Now().UTC()
	checkBundleLiveScopes(t, testEngine(t, db, driver, &now), target, want)
}
