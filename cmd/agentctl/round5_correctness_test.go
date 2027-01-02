package main

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
)

func TestRound5DiscoverImageValidationSanitizationAndRootWrite(t *testing.T) {
	// 1. Malicious container images (* wildcard, whitespace, ANSI/Bidi control) MUST produce blocker INVALID_IMAGE_REF
	// and suppress draft generation (Readiness == "red").
	badImages := []string{
		"registry.example.org/app*:v1",
		"registry.example.org/app:v1\x1b[31mFAKE",
		"registry.example.org/app:v1\u202eevil",
		"registry.example.org/app with space:v1",
	}
	for i, img := range badImages {
		dep := &appsv1.Deployment{
			ObjectMeta: metav1.ObjectMeta{Name: "api", Namespace: "shop"},
			Spec: appsv1.DeploymentSpec{
				Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "api"}},
				Template: corev1.PodTemplateSpec{
					ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "api"}},
					Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "api", Image: img}}},
				},
			},
		}
		cs := fake.NewClientset(dep)
		rep, err := ScanNamespace(t.Context(), cs, "shop", "agentcd")
		if err != nil {
			t.Fatalf("case %d ScanNamespace failed: %v", i, err)
		}
		if len(rep.Resources) != 1 || rep.Resources[0].Readiness != "red" {
			t.Fatalf("case %d expected red readiness for bad image %q, got %+v", i, img, rep.Resources)
		}
		if !slices.ContainsFunc(rep.Resources[0].Findings, func(f DiscoverFinding) bool { return f.Code == "INVALID_IMAGE_REF" && f.Severity == "blocker" }) {
			t.Fatalf("case %d expected INVALID_IMAGE_REF blocker, got %+v", i, rep.Resources[0].Findings)
		}
		if len(rep.Drafts) != 0 {
			t.Fatalf("case %d emitted drafts for red invalid-image workload: %+v", i, rep.Drafts)
		}
	}

	// 2. renderDiscoverText MUST strip ANSI escapes and Unicode Bidi controls from YAML drafts while preserving newlines.
	rendered := renderDiscoverText(DiscoverReport{
		Namespace: "shop",
		Drafts: []DiscoverDraft{{
			Name:     "shop.api",
			Filename: "shop.api.yaml",
			Kind:     "DeliveryApplication",
			YAML:     "kind: DeliveryApplication\nname: api\x1b[31m\u202e\r\n",
		}},
	}, true)
	if strings.ContainsAny(rendered, "\x1b\r\u202e") {
		t.Fatalf("renderDiscoverText leaked control/Bidi sequences: %q", rendered)
	}
	if !strings.Contains(rendered, "kind: DeliveryApplication\nname: api") {
		t.Fatalf("renderDiscoverText corrupted YAML newlines: %q", rendered)
	}

	// 3. writeDiscoverDrafts MUST reject path traversal and symlinks via os.OpenRoot.
	dir := t.TempDir()
	outside := filepath.Join(t.TempDir(), "victim.txt")
	if err := os.WriteFile(outside, []byte("original"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(dir, "link.yaml")); err != nil {
		t.Fatal(err)
	}
	if err := writeDiscoverDrafts(dir, []DiscoverDraft{{Filename: "../escape.yaml", YAML: "x"}}); err == nil {
		t.Fatal("writeDiscoverDrafts allowed path traversal filename")
	}
	if err := writeDiscoverDrafts(dir, []DiscoverDraft{{Filename: "link.yaml", YAML: "pwned"}}); err == nil {
		t.Fatal("writeDiscoverDrafts followed symlink in output dir")
	}
	gotOutside, err := os.ReadFile(outside)
	if err != nil || string(gotOutside) != "original" {
		t.Fatalf("symlink target was modified: %q err=%v", string(gotOutside), err)
	}
	if err := writeDiscoverDrafts(dir, []DiscoverDraft{{Filename: "ok.yaml", YAML: "apiVersion: v1\n"}}); err != nil {
		t.Fatalf("writeDiscoverDrafts rejected valid filename: %v", err)
	}
}
