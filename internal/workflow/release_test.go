package workflow

import (
	"slices"
	"testing"

	v "agentcd/api/v1alpha1"
)

func rollout() v.Application {
	return v.Application{
		Strategy: "canary", Service: "orders", PreviewService: "preview", Port: 8080, Container: "app",
		Percentages: []int{5, 30, 100}, Route: &v.GatewayRoute{Name: "orders", Gateway: "gw", Host: "orders.test", Path: "/orders"},
		MinReady: 2, DrainSeconds: 3,
	}
}

func TestApplicationPlanBindsGatesAndRestoresPublicRoute(t *testing.T) {
	app := rollout()
	art := v.Artifact{Replicas: 2, Image: "orders:v2", ConfigMap: "v2", Config: map[string]string{"env": "production"}}
	p, err := ApplicationPlan(app, art, v.Slot{Deployment: "green", Track: "candidate"}, false, false)
	if err != nil {
		t.Fatal(err)
	}
	if p.Protect == nil || p.Protect.MinReady != 2 || p.Protect.Service != "orders" || p.Steps[0].Action.Type != "config" {
		t.Fatal("missing configuration or service protection")
	}
	var weights []int
	for _, s := range p.Steps {
		if s.Action.Traffic != nil {
			weights = append(weights, *s.Action.Traffic.Percent)
		}
	}
	if !slices.Equal(weights, []int{5, 30, 100, 0}) || Index(p, "review100") >= Index(p, "promote") || Index(p, "officialAccepted") >= Index(p, "drain") {
		t.Fatal("100% must pass review before switching back to the public service and draining", weights)
	}
	for _, id := range []string{"5", "30", "100"} {
		i := Index(p, "review"+id)
		if i < 1 || p.Steps[i-1].ID != "accepted"+id || p.Steps[i].Timeout != EffectiveRisk(app).DecisionTimeoutSeconds {
			t.Fatal("each traffic stage needs a bounded decision immediately after acceptance", id)
		}
	}
	for _, bootstrap := range []bool{false, true} {
		blue := app
		blue.Strategy, blue.Route, blue.Percentages = "blueGreen", nil, nil
		plan, err := ApplicationPlan(blue, art, v.Slot{Deployment: "green", Track: "candidate"}, bootstrap, false)
		i := Index(plan, "review100")
		if err != nil || i < 1 || plan.Steps[i-1].ID != "routed" || plan.Steps[i].Timeout < 1 {
			t.Fatal("Service switch lacks a bounded full-traffic gate", bootstrap, err)
		}
	}
}

func TestReleaseRejectsAmbiguousTransitions(t *testing.T) {
	for name, change := range map[string]func(*v.Application){
		"no gateway":            func(r *v.Application) { r.Route = nil },
		"insufficient capacity": func(r *v.Application) { r.MinReady = 3 },
		"same service":          func(r *v.Application) { r.PreviewService = r.Service },
		"mixed strategies":      func(r *v.Application) { r.Strategy = "blueGreen" },

		"incomplete rollout": func(r *v.Application) { r.Percentages = []int{5, 30} },
		"empty cohort":       func(r *v.Application) { r.Percentages = []int{0, 100} },
		"duplicate":          func(r *v.Application) { r.Percentages = []int{5, 5, 100} },
		"decrease":           func(r *v.Application) { r.Percentages = []int{10, 5, 100} },
		"overflow":           func(r *v.Application) { r.Percentages = []int{101, 100} },
		"too many stages":    func(r *v.Application) { r.Percentages = []int{5, 10, 20, 35, 50, 70, 85, 100} },
	} {
		app := rollout()
		change(&app)
		if _, err := ApplicationPlan(app, v.Artifact{Image: "orders:v2", Replicas: 2}, v.Slot{Deployment: "green", Track: "candidate"}, false, false); err == nil {
			t.Errorf("accepted %s", name)
		}
	}
	// BUG-08: 7 canary stages generate 31 <= MaxSteps (32) steps and must succeed.
	app := rollout()
	app.Percentages = []int{5, 10, 20, 35, 50, 75, 100}
	p, err := ApplicationPlan(app, v.Artifact{Image: "orders:v2", Replicas: 2, ConfigMap: "v2", Config: map[string]string{"a": "b"}}, v.Slot{Deployment: "green", Track: "candidate"}, false, false)
	if err != nil || len(p.Steps) > v.MaxSteps {
		t.Fatalf("BUG-08: 7 canary stages failed: len=%d err=%v", len(p.Steps), err)
	}
}
