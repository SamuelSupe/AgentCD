package policy

import (
	"strings"
	"testing"

	v "agentcd/api/v1alpha1"
)

func TestRound5CheckRestoreAbsentCRPreimage(t *testing.T) {
	ctx := t.Context()
	tgt := v.Target{Namespace: "data", App: "pg"}
	img := "registry.example.org/data/pg@sha256:" + strings.Repeat("a", 64)

	crRule := compile(acl("cr-ok", v.Rule{
		Subjects: []string{"human:dba"}, Namespaces: []string{"data"}, Apps: []string{"pg"},
		Actions:   []string{"crPatch"},
		Resources: map[string][]string{"postgresql.cnpg.io/v1/Cluster": {"orders-pg"}},
		Images:    []string{img},
	}))

	// 1. Genuine absent-before-patch CR preimage (image: nil, .spec.imageName: nil, After matches) MUST succeed.
	genuineAbsent := &v.Change{
		Resource: v.Resource{Kind: "Cluster", Name: "orders-pg"},
		Before:   v.Patch{"apiVersion": "postgresql.cnpg.io/v1", "image": nil, ".spec.imageName": nil},
		After:    v.Patch{"apiVersion": "postgresql.cnpg.io/v1", "image": img, ".spec.imageName": img},
	}
	if err := CheckRestore(ctx, crRule, "human:dba", tgt, genuineAbsent); err != nil {
		t.Fatalf("CheckRestore rejected genuine absent-before-patch CR preimage: %v", err)
	}

	// 2. Wrong resource name MUST still be denied even on absent preimage.
	wrongName := &v.Change{
		Resource: v.Resource{Kind: "Cluster", Name: "other-pg"},
		Before:   v.Patch{"apiVersion": "postgresql.cnpg.io/v1", "image": nil, ".spec.imageName": nil},
		After:    v.Patch{"apiVersion": "postgresql.cnpg.io/v1", "image": img, ".spec.imageName": img},
	}
	if err := CheckRestore(ctx, crRule, "human:dba", tgt, wrongName); err == nil {
		t.Fatal("CheckRestore allowed absent CR preimage for unauthorized resource name")
	}

	// 3. Forged nil image without matching .spec.* nil preimage and non-empty After MUST remain denied.
	for _, forged := range []*v.Change{
		{
			Resource: v.Resource{Kind: "Cluster", Name: "orders-pg"},
			Before:   v.Patch{"apiVersion": "postgresql.cnpg.io/v1", "image": nil},
			After:    v.Patch{"apiVersion": "postgresql.cnpg.io/v1", "image": img},
		},
		{
			Resource: v.Resource{Kind: "Cluster", Name: "orders-pg"},
			Before:   v.Patch{"apiVersion": "postgresql.cnpg.io/v1", "image": nil, ".spec.imageName": nil},
			After:    v.Patch{"apiVersion": "postgresql.cnpg.io/v1"},
		},
		{
			Resource: v.Resource{Kind: "Cluster", Name: "orders-pg"},
			Before:   v.Patch{"apiVersion": "postgresql.cnpg.io/v1", "image": ""},
			After:    v.Patch{"apiVersion": "postgresql.cnpg.io/v1", "image": img},
		},
	} {
		if err := CheckRestore(ctx, crRule, "human:dba", tgt, forged); err == nil {
			t.Fatalf("CheckRestore accepted forged CR absent preimage: %+v", forged)
		}
	}
}
