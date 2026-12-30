package workflow

import (
	"testing"

	v "agentcd/api/v1alpha1"
)

func TestManagedRebaselinePolicyValidation(t *testing.T) {
	base := func() v.Application {
		app := hookTestBGApp(nil)
		app.Versions = []v.Artifact{
			{Version: "v1", Image: "shop:loader", Replicas: 2},
			{Version: "v2", Image: "shop:loader", Replicas: 2},
		}
		app.Rebaseline = &v.RebaselinePolicy{
			Managed:    true,
			VersionEnv: "ARTIFACT",
			Pins:       map[string]string{"v1": "build-41", "v2": "build-42"},
		}
		return app
	}

	// Valid single-container managed pin with explicit pins.
	if err := Application(base()); err != nil {
		t.Fatalf("valid single-container managed app rejected: %v", err)
	}

	// Valid single-container managed pin with omitted pins (version names used as pins).
	app := base()
	app.Rebaseline.Pins = nil
	if err := Application(app); err != nil {
		t.Fatalf("valid managed app with omitted pins rejected: %v", err)
	}

	// Valid shared initContainer managed pin.
	app = base()
	app.Rebaseline.InitContainer = "fetch"
	if err := Application(app); err != nil {
		t.Fatalf("valid shared initContainer managed app rejected: %v", err)
	}

	// Invalid VersionEnv names.
	for _, env := range []string{"", "1BAD", "BAD-ENV", "BAD ENV", "A$B"} {
		app = base()
		app.Rebaseline.VersionEnv = env
		if err := Application(app); err == nil {
			t.Errorf("accepted invalid versionEnv %q", env)
		}
	}

	// Invalid InitContainer names (including same as app.Container).
	for _, initName := range []string{app.Container, "Bad_Name", "a.b", "-fetch"} {
		app = base()
		app.Rebaseline.InitContainer = initName
		if err := Application(app); err == nil {
			t.Errorf("accepted invalid initContainer %q", initName)
		}
	}

	// Invalid pin values (empty, whitespace, control chars, $, duplicates).
	for _, pin := range []string{"", "build 42", "build\t42", "build\n42", "$(VERSION)", "build$42", "build-41"} {
		app = base()
		app.Rebaseline.Pins["v2"] = pin
		if err := Application(app); err == nil {
			t.Errorf("accepted invalid pin %q", pin)
		}
	}

	// Missing pin for a declared version when Pins map is set.
	app = base()
	app.Versions = append(app.Versions, v.Artifact{Version: "v3", Image: "shop:loader", Replicas: 2})
	if err := Application(app); err == nil {
		t.Fatal("accepted managed app with version v3 missing from pins")
	}

	// Managed == false still allows Pins to omit versions not yet rebaselined.
	app.Rebaseline.Managed = false
	if err := Application(app); err != nil {
		t.Fatalf("non-managed rebaseline regressed: %v", err)
	}
}

func TestManagedPinActionPlanAndStableActions(t *testing.T) {
	reps := 2
	// Standalone workflow.Action MUST reject versionEnv/versionPin/initContainer!
	for name, a := range map[string]v.Action{
		"deploy with versionEnv+versionPin": {Type: "deploy", Name: "green", Container: "app", Image: "shop:loader", Replicas: &reps, Track: "green", Port: 8080, VersionEnv: "ARTIFACT", VersionPin: "build-42"},
		"deploy with initContainer":         {Type: "deploy", Name: "green", Container: "app", Image: "shop:loader", Replicas: &reps, Track: "green", Port: 8080, VersionEnv: "ARTIFACT", VersionPin: "build-42", InitContainer: "fetch"},
		"deploy with only versionEnv":       {Type: "deploy", Name: "green", Container: "app", Image: "shop:loader", Replicas: &reps, Track: "green", Port: 8080, VersionEnv: "ARTIFACT"},
		"scale with versionPin":             {Type: "scale", Name: "green", Replicas: &reps, VersionPin: "build-42"},
	} {
		if err := Action(a); err == nil {
			t.Errorf("workflow.Action accepted standalone %s", name)
		}
	}

	// Plan allows managed pins ONLY on deploy with valid fields.
	validDeploy := v.Action{Type: "deploy", Name: "green", Container: "app", Image: "shop:loader", Replicas: &reps, Track: "green", Port: 8080, VersionEnv: "ARTIFACT", VersionPin: "build-42", InitContainer: "fetch"}
	if err := Plan(v.Plan{Steps: []v.Step{{ID: "candidate", Action: validDeploy}}}); err != nil {
		t.Fatalf("Plan rejected valid managed deploy step: %v", err)
	}
	for name, bad := range map[string]v.Action{
		"non-deploy scale": {Type: "scale", Name: "green", Replicas: &reps, VersionEnv: "ARTIFACT", VersionPin: "build-42"},
		"missing pin":      {Type: "deploy", Name: "green", Container: "app", Image: "shop:loader", Replicas: &reps, Track: "green", Port: 8080, VersionEnv: "ARTIFACT"},
		"missing env":      {Type: "deploy", Name: "green", Container: "app", Image: "shop:loader", Replicas: &reps, Track: "green", Port: 8080, VersionPin: "build-42"},
		"bad pin dollar":   {Type: "deploy", Name: "green", Container: "app", Image: "shop:loader", Replicas: &reps, Track: "green", Port: 8080, VersionEnv: "ARTIFACT", VersionPin: "$BUILD"},
		"init equals main": {Type: "deploy", Name: "green", Container: "app", Image: "shop:loader", Replicas: &reps, Track: "green", Port: 8080, VersionEnv: "ARTIFACT", VersionPin: "build-42", InitContainer: "app"},
	} {
		if err := Plan(v.Plan{Steps: []v.Step{{ID: "candidate", Action: bad}}}); err == nil {
			t.Errorf("Plan accepted invalid step %s", name)
		}
	}

	// ApplicationPlan populates managed pin fields on candidate deploy iff Managed == true.
	app := hookTestBGApp(nil)
	app.Versions = []v.Artifact{
		{Version: "v1", Image: "shop:loader", Replicas: 2},
		{Version: "v2", Image: "shop:loader", Replicas: 2},
	}
	app.Rebaseline = &v.RebaselinePolicy{
		Managed:       true,
		VersionEnv:    "ARTIFACT",
		InitContainer: "fetch",
		Pins:          map[string]string{"v1": "build-41", "v2": "build-42"},
	}
	plan, err := ApplicationPlan(app, app.Versions[1], app.Slots[1], false, false)
	if err != nil {
		t.Fatal(err)
	}
	idx := Index(plan, "candidate")
	if idx < 0 {
		t.Fatal("missing candidate step")
	}
	cand := plan.Steps[idx].Action
	if cand.VersionEnv != "ARTIFACT" || cand.VersionPin != "build-42" || cand.InitContainer != "fetch" {
		t.Fatalf("unexpected candidate action: %+v", cand)
	}

	// When Managed == false, candidate deploy leaves pin fields empty.
	app.Rebaseline.Managed = false
	plan2, err := ApplicationPlan(app, app.Versions[1], app.Slots[1], false, false)
	if err != nil {
		t.Fatal(err)
	}
	cand2 := plan2.Steps[Index(plan2, "candidate")].Action
	if cand2.VersionEnv != "" || cand2.VersionPin != "" || cand2.InitContainer != "" {
		t.Fatalf("non-managed plan populated pin fields: %+v", cand2)
	}

	// StableActions carries confirmed pin from ref even after app.Rebaseline is removed.
	app.Rebaseline = nil
	stable := v.VersionRef{
		Version: "v2", Image: "shop:loader", Replicas: 2, Slot: app.Slots[1],
		VersionEnv: "ARTIFACT", VersionPin: "build-42", InitContainer: "fetch",
	}
	acts := StableActions(app, stable)
	if acts[0].VersionEnv != "ARTIFACT" || acts[0].VersionPin != "build-42" || acts[0].InitContainer != "fetch" {
		t.Fatalf("StableActions lost confirmed pin after policy removal: %+v", acts[0])
	}

	// Adopted ref leaves StableActions deploy without pin fields (handled by checkOriginal).
	stable.Adopted = &v.Adoption{}
	actsAdopted := StableActions(app, stable)
	if actsAdopted[0].VersionEnv != "" || actsAdopted[0].VersionPin != "" || actsAdopted[0].InitContainer != "" {
		t.Fatalf("StableActions should not set pin fields on adopted ref: %+v", actsAdopted[0])
	}
}
