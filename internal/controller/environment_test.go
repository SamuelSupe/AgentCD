package controller

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/policy"
	"agentcd/internal/store"
)

func TestEnvironmentProvisionRequiresOneExplicitRuleAndFreshTemplate(t *testing.T) {
	ctx, now, db := t.Context(), origin, memory()
	e := managedEngine(t, db, &now)
	e.Policy = policy.Engine{DB: db}
	app := managedApp()
	app.Target = v.Target{Namespace: "${namespace}", App: "${app}"}
	app.Service = "${app}-live"
	raw, _ := json.Marshal(app)
	rule := v.Rule{Subjects: []string{"agent"}, Namespaces: []string{target.Namespace}, Apps: []string{target.App},
		Actions: []string{"*"}, Environments: []v.EnvironmentTemplate{{Name: "web", Application: raw}}}
	install := func(rules ...v.Rule) {
		t.Helper()
		if old, err := db.Get(ctx, store.Policies, "env"); err == nil {
			if err = db.Delete(ctx, store.Policies, old); err != nil {
				t.Fatal(err)
			}
		}
		fixtureRecord(t, db, store.Policies, "env", v.Policy{Rules: rules}, nil)
	}
	input := v.Input{Target: &target, Mode: "preview", EnvironmentAction: "provision", EnvironmentTemplate: "web"}
	install(rule)
	_, err := e.EnvironmentPlan(ctx, "agent", input)
	checkError(t, err, "FORBIDDEN")
	grant := rule
	grant.Actions, grant.Environments = []string{"read", "provision"}, nil
	install(rule, grant)
	_, err = e.EnvironmentPlan(ctx, "agent", input)
	checkError(t, err, "FORBIDDEN")
	rule.Actions = grant.Actions
	install(rule, rule)
	_, err = e.EnvironmentPlan(ctx, "agent", input)
	checkError(t, err, "FORBIDDEN")
	install(rule)
	preview, err := e.EnvironmentPlan(ctx, "agent", input)
	if err != nil {
		t.Fatal(err)
	}
	input.Mode, input.PreviewDigest, input.Reason = "apply", preview.PreviewDigest, "team onboarding"
	app.Port = 9000
	rule.Environments[0].Application, _ = json.Marshal(app)
	install(rule)
	cmd := v.Command{Kind: "environment", Input: input}
	_, err = e.Submit(ctx, "agent", key(now, "env-stale"), cmd)
	checkError(t, err, "PREVIEW_STALE")
	if rows, _ := db.List(ctx, store.Applications); len(rows) != 0 {
		t.Fatal("stale template created an application")
	}
	fresh, err := e.EnvironmentPlan(ctx, "agent", input)
	if err != nil {
		t.Fatal(err)
	}
	cmd.Input.PreviewDigest = fresh.PreviewDigest
	accepted := applyCommand(t, e, key(now, "env-create"), cmd)
	replay := applyCommand(t, e, key(now, "env-create"), cmd)
	spec, _, err := e.appSpec(ctx, target)
	if err != nil || spec.Port != 9000 || spec.Service != target.App+"-live" || !replay.Replayed || replay.RunID != accepted.RunID {
		t.Fatalf("provision/replay: %v %+v %+v", err, spec, replay)
	}
}

// Simulate a process loss after deleting the declaration but before saving
// the completed run. The replay must not remove a recreated declaration.
type lostEnvironmentCommit struct {
	store.Store
	failSave bool
}

func (db *lostEnvironmentCommit) Update(ctx context.Context, kind string, rec store.Record, status any) (store.Record, error) {
	if kind == store.Targets && db.failSave {
		db.failSave = false
		return store.Record{}, errors.New("lost target write")
	}
	return db.Store.Update(ctx, kind, rec, status)
}

func TestEnvironmentCleanupRecoveryProtectsReplacementAndAdoptedResources(t *testing.T) {
	for _, replace := range []bool{false, true} {
		t.Run(map[bool]string{false: "absent", true: "recreated"}[replace], func(t *testing.T) {
			now, db, who := origin, memory(), "oidc:operator"
			ctx := humanCtx(t.Context(), who)
			fixtureRecord(t, db, store.Policies, "env", v.Policy{Rules: []v.Rule{{
				Subjects: []string{who}, Namespaces: []string{target.Namespace}, Apps: []string{target.App}, Actions: []string{"read", "uninstall"},
			}}}, nil)
			fixtureRecord(t, db, store.Applications, applicationName(target), managedApp(), nil)
			fixtureRecord(t, db, store.Targets, target.ID(), target, v.TargetState{Application: &v.ApplicationState{Mode: "archived"}})
			r := v.Resource{Kind: "Deployment", Name: "first"}
			fixtureRecord(t, db, store.Bindings, r.BindingName(target.Namespace), v.Binding{Target: target, Resource: r}, v.BindingState{UID: "adopted"})
			wrapper := &lostEnvironmentCommit{Store: db}
			e := managedEngine(t, wrapper, &now)
			e.Policy = policy.Engine{DB: db}
			in := v.Input{Target: &target, Mode: "preview", EnvironmentAction: "uninstall"}
			p, err := e.EnvironmentPlan(ctx, who, in)
			if err != nil || len(p.Resources) != 1 || p.Resources[0].Operation != "retain" {
				t.Fatal(err, p.Resources)
			}
			id := key(now, "uninstall")
			in.Mode, in.PreviewDigest, in.Reason = "apply", p.PreviewDigest, "decommission"
			wrapper.failSave = true
			if _, err = e.Submit(ctx, who, id, v.Command{Kind: "environment", Input: in}); err == nil {
				t.Fatal("missing simulated interruption")
			}
			if _, err = db.Get(ctx, store.Applications, applicationName(target)); !errors.Is(err, store.NotFound) {
				t.Fatalf("not interrupted after removal: %v", err)
			}
			if replace {
				fixtureRecord(t, db, store.Applications, applicationName(target), managedApp(), nil)
			}
			pending, err := db.Get(ctx, store.Requests, v.RequestName(who, id))
			if err != nil {
				t.Fatal(err)
			}
			restarted := New(db, policy.Engine{DB: db}, &appDriver{})
			restarted.Clock = e.Clock
			result, err := restarted.process(t.Context(), pending, true)
			if replace {
				checkError(t, err, "PREVIEW_STALE")
				if _, err = db.Get(ctx, store.Applications, applicationName(target)); err != nil {
					t.Fatal("removed a replacement", err)
				}
			} else if err != nil || result.State != "Applied" {
				t.Fatal(result, err)
			}
		})
	}
}
