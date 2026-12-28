package policy

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/store"
)

func acl(name string, rules ...v.Rule) store.Record {
	b, _ := json.Marshal(v.Policy{Rules: rules})
	return store.Record{Name: name, Version: "42", Spec: b}
}
func TestTemplateGrantIsAtomicAndTargetBound(t *testing.T) {
	target := v.Target{Namespace: "shop", App: "orders"}
	image := "example.io/verify@sha256:" + strings.Repeat("a", 64)
	act := v.Action{Type: "job", Template: "verify"}
	fixed := v.JobTemplate{Name: "verify", Purpose: "check", Image: image, Interpreter: "/bin/sh", ServiceAccount: "dedicated", Script: "echo ok", Direct: true, BoundTarget: &target}
	newRule := func(job v.JobTemplate) v.Rule {
		return v.Rule{Subjects: []string{"owner"}, Apps: []string{"orders", "other"}, Namespaces: []string{"shop"}, Actions: []string{"job"}, Jobs: []v.JobTemplate{job}}
	}
	rows := []store.Record{acl("fixed", newRule(fixed))}
	g, err := Evaluate(rows, "owner", target, act)
	if err != nil || !g.RequireEvidence || g.Version != "fixed@42" {
		t.Fatal("direct call has no policy or completion proof", g, err)
	}
	if _, err = Evaluate(rows, "owner", v.Target{Namespace: "shop", App: "other"}, act); err == nil {
		t.Fatal("direct identity not bound to one application")
	}
	if g.Job == nil || *g.Job.BoundTarget != target || g.Job.Script != fixed.Script {
		t.Fatal("wrong template", g.Job)
	}
	act.Template = "missing"
	if _, err = Evaluate(rows, "owner", target, act); err == nil {
		t.Fatal("unknown template granted")
	}
	act.Template = fixed.Name
	missingImage, missingAccount := fixed, fixed
	missingImage.Image = "mutable:latest"
	missingAccount.ServiceAccount = ""
	if _, err = Evaluate([]store.Record{acl("fragmented", newRule(missingImage), newRule(missingAccount))}, "owner", target, act); err == nil {
		t.Fatal("combined rules")
	}
	fixed.Purpose = "migration"
	fixed.Direct = false
	g, err = Evaluate([]store.Record{acl("migration", newRule(fixed))}, "owner", target, act)
	if err != nil || !g.RequireEvidence {
		t.Fatal("migration requires completion evidence", err)
	}
	for _, effect := range []v.JobEffect{{Type: "none"}, {Type: "database", Verification: "jobExit"}, {Type: "database", Reversibility: "automatic"}, {Type: "unexpected"}} {
		fixed.Effect = &effect
		if _, err = Evaluate([]store.Record{acl("bad", newRule(fixed))}, "owner", target, act); err == nil {
			t.Fatalf("accepted unsafe migration declaration %+v", effect)
		}
	}
	fixed.Effect = &v.JobEffect{Type: "database", Reversibility: "compensatable", Instructions: "Read the transaction ledger by operation ID."}
	snap := compile(acl("migration", newRule(fixed)))
	risks, err := TemplateRisks(t.Context(), snap, "owner", target)
	if err != nil || len(risks) != 1 || risks[0].Effect.Verification != "externalReceipt" || risks[0].Effect.Instructions != fixed.Effect.Instructions {
		t.Fatal(risks, err)
	}
	if risks, err = TemplateRisks(t.Context(), snap, "other", target); err != nil || len(risks) != 0 {
		t.Fatal("foreign templates", risks, err)
	}

}

func TestRestoreRechecksResourceGrants(t *testing.T) {
	target := v.Target{Namespace: "shop", App: "orders"}
	rule := v.Rule{Subjects: []string{"agent"}, Namespaces: []string{"shop"}, Apps: []string{"orders"}, Actions: []string{"image", "configure"}, Resources: map[string][]string{"Deployment": {"orders"}, "Secret": {"allowed"}}, Images: []string{"approved:v2"}}
	access := compile(acl("shop", rule))
	ctx := context.Background()
	c := v.Change{Resource: v.Resource{Kind: "Deployment", Name: "orders"}, Before: v.Patch{"image": "revoked:v1"}}
	if err := CheckRestore(ctx, access, "agent", target, &c); err == nil {
		t.Fatal("revoked image restored")
	}
	c.Before = v.Patch{"envFrom": []any{map[string]any{"secretRef": map[string]any{"name": "outside"}}}}
	if err := CheckRestore(ctx, access, "agent", target, &c); err == nil {
		t.Fatal("unauthorized Secret reference restored")
	}
}

func TestRestoreChecksRemovalAndTemplatePermissions(t *testing.T) {
	target := v.Target{Namespace: "shop", App: "orders"}
	for action, fields := range map[string]v.Patch{"configure": {"envFrom": nil}, "restart": {"restart": nil}, "deploy": {"containerPort": 8080, "track": "stable", "application": "orders"}} {
		t.Run(action, func(t *testing.T) {
			rule := v.Rule{Subjects: []string{"agent"}, Namespaces: []string{"shop"}, Apps: []string{"orders"}, Actions: []string{"observe", "rollback"}, Resources: map[string][]string{"Deployment": {"orders"}}}
			c := &v.Change{Resource: v.Resource{Kind: "Deployment", Name: "orders"}, Before: fields}
			if err := CheckRestore(t.Context(), compile(acl("shop", rule)), "agent", target, c); err == nil {
				t.Errorf("restored %v without %s", fields, action)
			}
			rule.Actions = append(rule.Actions, action)
			if err := CheckRestore(t.Context(), compile(acl("shop", rule)), "agent", target, c); err != nil {
				t.Error("granted inverse was refused", err)
			}
		})
	}
}

func TestSnapshotPreservesOrderedDecisions(t *testing.T) {
	target := v.Target{Namespace: "shop", App: "orders"}
	allowed := acl("first", v.Rule{Subjects: []string{"owner"}, Namespaces: []string{"shop"}, Apps: []string{"orders"}, Actions: []string{"read"}})
	late := acl("last", v.Rule{Subjects: []string{"owner"}, Namespaces: []string{"shop"}, Apps: []string{"orders"}, Actions: []string{"read", "release"}})
	unreadable := store.Record{Name: "invalid", Spec: json.RawMessage(`{"rules":false}`)}
	for _, rows := range [][]store.Record{{allowed, unreadable, late}, {allowed, late}, {unreadable, allowed}} {
		snap := compile(rows...)
		for _, name := range []string{"read", "release", "rollback"} {
			action := v.Action{Type: name}
			want, wantErr := Evaluate(rows, "owner", target, action)
			got, gotErr := snap.Check(t.Context(), "owner", target, action)
			if got.Version != want.Version || fmt.Sprint(gotErr) != fmt.Sprint(wantErr) {
				t.Fatalf("action %s got %v %v, want %v %v", name, got, gotErr, want, wantErr)
			}
		}
	}
}

func TestImageGrantBindsExactRepositoryAndDigest(t *testing.T) {
	target := v.Target{Namespace: "shop", App: "orders"}
	const repo = "registry.example.org:5000/team/orders"
	digest := strings.Repeat("f", 64)
	rule := v.Rule{Subjects: []string{"ci"}, Namespaces: []string{"shop"}, Apps: []string{"orders"}, Actions: []string{"register", "deploy"}, Images: []string{repo + "@sha256:*"}, Resources: map[string][]string{"Deployment": {"orders-blue"}}}
	grants := []store.Record{acl("release", rule)}
	for _, action := range []v.Action{{Type: "register"}, {Type: "deploy", Name: "orders-blue"}} {
		action.Image = repo + "@sha256:" + digest
		if _, err := Evaluate(grants, "ci", target, action); err != nil {
			t.Fatal(err)
		}
		for _, bad := range []string{repo + ":latest", repo + "-dev@sha256:" + digest, repo + "/sibling@sha256:" + digest, repo + "@sha256:aa"} {
			action.Image = bad
			if _, err := Evaluate(grants, "ci", target, action); err == nil {
				t.Fatalf("%s allowed %s", action.Type, bad)
			}
		}
	}
}
