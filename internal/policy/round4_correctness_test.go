package policy

import (
	"strings"
	"testing"

	v "agentcd/api/v1alpha1"
)

func TestRound4CheckRestorePodTemplateAndProtectedCR(t *testing.T) {
	ctx := t.Context()
	tgt := v.Target{Namespace: "shop", App: "orders"}
	img := "registry.example.org/shop/orders@sha256:" + strings.Repeat("a", 64)

	// Without deploy grant, restoring a Deployment change with podTemplate must be denied.
	imgOnly := compile(acl("img-only", v.Rule{
		Subjects: []string{"agent"}, Namespaces: []string{"shop"}, Apps: []string{"orders"},
		Actions:   []string{"observe", "image", "rollback"},
		Resources: map[string][]string{"Deployment": {"orders-blue"}},
		Images:    []string{img},
	}))
	ptChange := &v.Change{
		Resource: v.Resource{Kind: "Deployment", Name: "orders-blue"},
		Before:   v.Patch{"image": img, "podTemplate": M{"terminationGracePeriodSeconds": int64(30)}},
	}
	if err := CheckRestore(ctx, imgOnly, "agent", tgt, ptChange); err == nil {
		t.Fatal("CheckRestore allowed Deployment podTemplate restore without deploy grant")
	}

	// With deploy grant, valid map podTemplate passes, while malformed non-map podTemplate fails.
	withDeploy := compile(acl("with-deploy", v.Rule{
		Subjects: []string{"agent"}, Namespaces: []string{"shop"}, Apps: []string{"orders"},
		Actions:   []string{"observe", "image", "deploy", "rollback"},
		Resources: map[string][]string{"Deployment": {"orders-blue"}},
		Images:    []string{img},
	}))
	if err := CheckRestore(ctx, withDeploy, "agent", tgt, ptChange); err != nil {
		t.Fatalf("CheckRestore rejected valid podTemplate restore: %v", err)
	}
	badPT := &v.Change{
		Resource: v.Resource{Kind: "Deployment", Name: "orders-blue"},
		Before:   v.Patch{"image": img, "podTemplate": "not-a-map"},
	}
	if err := CheckRestore(ctx, withDeploy, "agent", tgt, badPT); err == nil {
		t.Fatal("CheckRestore accepted malformed non-map podTemplate")
	}

	// Protected CustomResourceDefinition must be rejected by both Check and CheckRestore.
	crdRule := compile(acl("crd-rule", v.Rule{
		Subjects: []string{"ops"}, Namespaces: []string{"shop"}, Apps: []string{"orders"},
		Actions:   []string{"crPatch", "rollback"},
		Resources: map[string][]string{"CustomResource": {"foos.example.org"}, "apiextensions.k8s.io/v1/CustomResourceDefinition": {"foos.example.org"}},
		Images:    []string{img},
	}))
	if _, err := crdRule.Check(ctx, "ops", tgt, v.Action{
		Type: "crPatch", Name: "foos.example.org", APIVersion: "apiextensions.k8s.io/v1", ResourceKind: "CustomResourceDefinition", Image: img,
	}); err == nil {
		t.Fatal("policy.Check allowed crPatch on CustomResourceDefinition")
	}
	crdCh := &v.Change{
		Resource: v.Resource{Kind: "CustomResourceDefinition", Name: "foos.example.org"},
		Before:   v.Patch{"apiVersion": "apiextensions.k8s.io/v1", "image": img},
	}
	if err := CheckRestore(ctx, crdRule, "ops", tgt, crdCh); err == nil {
		t.Fatal("policy.CheckRestore allowed restore on CustomResourceDefinition")
	}
}
