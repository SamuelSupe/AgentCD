package workflow

import (
	"fmt"
	"regexp"
	"slices"
	"strings"

	v "agentcd/api/v1alpha1"
	"k8s.io/apimachinery/pkg/util/validation"
)

var routingHeader = regexp.MustCompile("^[A-Za-z][A-Za-z0-9-]{0,62}$")
var routingValue = regexp.MustCompile("^[ -~]{1,128}$")

func validateRoute(a v.Action) error {
	tr := a.Traffic
	if tr == nil || tr.Percent == nil || *tr.Percent < 0 || *tr.Percent > 100 || !Name(tr.Gateway) || !Name(tr.StableService) || !Name(tr.CandidateService) || tr.StableService == tr.CandidateService {
		return Invalid("traffic requires a gateway, distinct same-namespace Services and an explicit percent in 0..100")
	}
	if len(validation.IsDNS1123Subdomain(a.Host)) != 0 || len(a.Path) > 512 || !strings.HasPrefix(a.Path, "/") || strings.ContainsAny(a.Path, "?# \r\n") || strings.Contains(a.Path, "//") {
		return Invalid("traffic requires a DNS host and an absolute path prefix")
	}
	if h := tr.Header; h != nil {
		if !routingHeader.MatchString(h.Name) || !routingValue.MatchString(h.Value) || strings.TrimSpace(h.Value) != h.Value || slices.Contains([]string{"host", "authorization", "cookie", "proxy-authorization"}, strings.ToLower(h.Name)) {
			return Invalid("use a non-sensitive, exact application routing header and value")
		}
	}
	return nil
}

func checkDelivery(a v.Action) error {
	if a.MinReady < 0 || a.MinReady > 10000 || a.DrainSeconds < 0 || a.DrainSeconds > 240 {
		return Invalid("invalid minReady or drainSeconds")
	}
	switch a.Type {
	case "traffic":
		return validateRoute(a)
	case "drain":
		if a.Seconds < 1 || a.Seconds > 240 || !slices.Contains([]string{"stable", "candidate"}, a.Track) {
			return Invalid("drain requires 1..240 seconds, a stable or candidate track")
		}
	}
	return nil
}

func validateStrategy(app v.Application) error {
	if app.Strategy == "canary" {
		if app.Route == nil || len(app.Percentages) == 0 || app.Percentages[len(app.Percentages)-1] != 100 {
			return Invalid("canary requires a Gateway route and stages ending at 100")
		}
		prev := 0
		for _, weight := range app.Percentages {
			if weight <= prev || weight > 100 {
				return Invalid("canary stages must increase in 1..100")
			}
			prev = weight
		}
		if err := Action(officialRoute(app)); err != nil {
			return err
		}
	} else if app.Strategy != "blueGreen" || app.Route != nil || len(app.Percentages) > 0 {
		return Invalid("choose blueGreen with a Service or canary with an HTTPRoute")
	}
	return nil
}

func deployVersion(app v.Application, slot v.Slot, art v.Artifact) v.Action {
	return v.Action{Type: "deploy", Name: slot.Deployment, Container: app.Container, Track: slot.Track, Port: app.Port, Image: art.Image, Replicas: &art.Replicas, ConfigMap: art.ConfigMap, Secret: app.Secret}
}
func officialRoute(app v.Application) v.Action {
	zero := 0
	return v.Action{Type: "traffic", Name: app.Route.Name, Host: app.Route.Host, Path: app.Route.Path, Port: app.PublicPort(), MinReady: app.MinReady, Traffic: &v.Traffic{StableService: app.Service, CandidateService: app.PreviewService, Gateway: app.Route.Gateway, Percent: &zero}}
}

// ApplicationPlan builds every release from the registered topology. A
// candidate must pass its own gate before we normalize the public route.
func ApplicationPlan(app v.Application, art v.Artifact, slot v.Slot, bootstrap, reuse bool) (v.Plan, error) {
	p := v.Plan{}
	if err := validateStrategy(app); err != nil {
		return p, err
	}
	if art.Replicas < app.MinReady {
		return p, Invalid("candidate replicas are below minReady")
	}
	risk := EffectiveRisk(app)
	add := func(id string, a v.Action) {
		s := v.Step{ID: id, Action: a, OnFailure: "pause"}
		switch a.Type {
		case "decision":
			s.Timeout = risk.DecisionTimeoutSeconds
			if !bootstrap {
				s.OnFailure = ""
			}
		case "drain":
			s.Timeout = a.Seconds + 30
		}
		p.Steps = append(p.Steps, s)
	}
	service := func(name string) v.Action {
		a := v.Action{Type: "service", Name: name, Port: app.PublicPort(), Track: slot.Track, MinReady: app.MinReady}
		if app.PublicPort() != app.Port {
			a.TargetPort = app.Port
		}
		return a
	}
	endpoints := func(name string) v.Action {
		return v.Action{Type: "endpoints", Name: name, MinReady: app.MinReady}
	}
	gate := func(percent int) {
		add("review"+fmt.Sprint(percent), v.Action{Type: "decision"})
	}
	withDrain := func(a v.Action) v.Action {
		a.DrainSeconds = app.DrainSeconds
		return a
	}

	if !bootstrap {
		p.Protect = &v.Availability{Service: app.Service, MinReady: app.MinReady}
	}
	if art.ConfigMap != "" && !reuse {
		add("config", v.Action{Type: "config", Name: art.ConfigMap, Data: art.Config})
	}
	add("candidate", deployVersion(app, slot, art))
	add("ready", v.Action{Type: "ready", Name: slot.Deployment})
	if bootstrap {
		add("switch", service(app.Service))
		add("routed", endpoints(app.Service))
		if app.Route != nil {
			add("officialRoute", officialRoute(app))
			add("accepted", v.Action{Type: "routeReady", Name: app.Route.Name})
		}
		gate(100)
	} else {
		add("previewService", service(app.PreviewService))
		add("backends", endpoints(app.PreviewService))

		if app.Strategy == "canary" {
			for _, weight := range app.Percentages {
				route := withDrain(officialRoute(app))
				route.Traffic.Percent = &weight
				suffix := fmt.Sprint(weight)
				add("traffic"+suffix, route)
				add("accepted"+suffix, v.Action{Type: "routeReady", Name: app.Route.Name})
				gate(weight)
			}
			// The preview backend still serves 100% while the public Service changes.
			add("promote", service(app.Service))
			add("promotedBackends", endpoints(app.Service))
			add("officialRoute", withDrain(officialRoute(app)))
			add("officialAccepted", v.Action{Type: "routeReady", Name: app.Route.Name})
		} else {
			add("switch", withDrain(service(app.Service)))
			add("routed", endpoints(app.Service))
			gate(100)
		}
		add("drain", v.Action{Type: "drain", Track: "stable", Seconds: app.DrainSeconds})
	}

	return p, Plan(p)
}
