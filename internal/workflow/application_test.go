package workflow

import (
	"slices"
	"testing"

	v "agentcd/api/v1alpha1"
)

func TestRebaselinePinsMustIdentifyOneLiteralArtifact(t *testing.T) {
	app := hookTestBGApp(nil)
	app.Rebaseline = &v.RebaselinePolicy{VersionEnv: "ARTIFACT_ID", InitContainer: "fetch", Pins: map[string]string{"v1": "build-1", "v2": "build-2"}}
	if err := Application(app); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{app.Container, "not.a.container", "-fetch", "Fetch"} {
		app.Rebaseline.InitContainer = name
		if Application(app) == nil {
			t.Errorf("accepted invalid loader name %q", name)
		}
	}
	app.Rebaseline.InitContainer = ""
	for _, value := range []string{"build-1", "$(CURRENT_VERSION)", "build$$2", ""} {
		app.Rebaseline.Pins["v2"] = value
		if Application(app) == nil {
			t.Errorf("accepted ambiguous or non-literal pin %q", value)
		}
	}
}

func TestCanaryRecoveryBeforeAndAfterRouteNormalization(t *testing.T) {
	// The old Service must select stable before the controller waits for
	// stable traffic. Reversing the preview or its deployment is always last.
	for _, last := range []string{"traffic100", "promote", "officialRoute"} {
		r := &v.Run{Release: &v.ReleaseRecord{Strategy: "canary"}, Plan: v.Plan{Protect: &v.Availability{Service: "public"}}}
		for _, step := range []struct{ id, kind, name, action string }{
			{"candidate", "Deployment", "blue", "deploy"}, {"preview", "Service", "preview", "service"}, {"traffic25", "HTTPRoute", "entry", "traffic"}, {"traffic100", "HTTPRoute", "entry", "traffic"}, {"promote", "Service", "public", "service"}, {"officialRoute", "HTTPRoute", "entry", "traffic"},
		} {
			c := &v.Change{UID: step.name, Resource: v.Resource{Kind: step.kind, Name: step.name}}
			if step.action == "traffic" {
				c.Drain = &v.Drain{Seconds: 5}
			}
			r.Steps = append(r.Steps, v.Attempt{StepID: step.id, Operation: v.Operation{ID: step.id, Type: step.action, State: v.Succeeded, Change: c}})
			if step.id == last {
				break
			}
		}
		route := "traffic100"
		if last == "officialRoute" {
			route = last
		}
		want := []string{route, "drain:" + route, "preview", "candidate", "ready:candidate"}
		if last != "traffic100" {
			want = append([]string{"promote", "endpoints:promote"}, want...)
		}
		if got := RestoreOrder(r); !slices.Equal(got, want) {
			t.Fatalf("%s rollback=%v want=%v", last, got, want)
		}
	}
}
