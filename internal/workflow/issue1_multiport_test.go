package workflow

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"

	v "agentcd/api/v1alpha1"
)

func issue1BlueGreenApp(svcs []v.ServiceSpec, ports []v.PortSpec, hasConfig bool) v.Application {
	versions := []v.Artifact{
		{Version: "v1", Image: "registry.example.org/edge/rgnix@sha256:1111111111111111111111111111111111111111111111111111111111111111", Replicas: 2},
		{Version: "v2", Image: "registry.example.org/edge/rgnix@sha256:2222222222222222222222222222222222222222222222222222222222222222", Replicas: 2},
	}
	if hasConfig {
		versions[0].ConfigMap, versions[0].Config = "rgnix-cfg-v1", map[string]string{"mode": "v1"}
		versions[1].ConfigMap, versions[1].Config = "rgnix-cfg-v2", map[string]string{"mode": "v2"}
	}
	return v.Application{
		Target:         v.Target{Namespace: "edge", App: "rgnix"},
		Strategy:       "blueGreen",
		Slots:          []v.Slot{{Deployment: "rgnix", Track: "blue"}, {Deployment: "rgnix-green", Track: "green"}},
		Services:       svcs,
		PreviewService: "rgnix-preview",
		Container:      "gateway",
		Ports:          ports,
		MinReady:       2,
		DrainSeconds:   30,
		Versions:       versions,
		Risk: v.RiskPolicy{
			OnBreach:               "rollback",
			DecisionTimeoutSeconds: 300,
			OnDecisionTimeout:      "rollback",
			MaxStepPercent:         100,
			MaxReplicas:            8,
			MaxScaleDelta:          4,
			MaxChangedResources:    12,
		},
	}
}

func TestPortNameIANASvcName(t *testing.T) {
	valid := []string{"a", "http", "https", "http-80", "grpc-tls", "a1-b2-c3", "abcdefghijklmno"}
	for _, s := range valid {
		if !PortName(s) {
			t.Errorf("PortName(%q) = false, want true", s)
		}
	}
	invalid := []string{"", "80", "12345", "1-2", "-http", "http-", "http--1", "HTTP", "http_80", "http.80", "abcdefghijklmnop"}
	for _, s := range invalid {
		if PortName(s) {
			t.Errorf("PortName(%q) = true, want false", s)
		}
	}
}

// TestProperty_INV_WF_BG_SERVICES_BOUNDED verifies INV-WF-BG-SERVICES-BOUNDED:
// For all valid blueGreen Applications with len(Services) in [1..8] and len(Ports) in [1..8],
// Application(app) == nil implies ApplicationPlan produces 1 <= len(Steps) <= MaxSteps (32)
// and total attempts <= MaxAttempts (64). Lengths > 8 or canary with Services are always rejected.
func TestProperty_INV_WF_BG_SERVICES_BOUNDED(t *testing.T) {
	rng := rand.New(rand.NewPCG(1001, 2026))
	modes := []string{"", "requireOverlap", "preserveNodes", "anyNode"}
	slot := v.Slot{Deployment: "rgnix-green", Track: "green"}

	makePorts := func(n int) []v.PortSpec {
		out := make([]v.PortSpec, n)
		for i := range n {
			name := fmt.Sprintf("p%d-tcp", i+1)
			tpName := ""
			if rng.IntN(2) == 0 {
				tpName = name
			}
			out[i] = v.PortSpec{Name: name, Port: 80 + i*10, ContainerPort: 8080 + i*10, TargetPortName: tpName}
		}
		return out
	}

	for sCount := 1; sCount <= MaxServices; sCount++ {
		for pCount := 1; pCount <= MaxPorts; pCount++ {
			ports := makePorts(pCount)
			svcs := make([]v.ServiceSpec, sCount)
			for i := range sCount {
				var sub []string
				if pCount > 1 && rng.IntN(3) == 0 {
					sub = []string{ports[rng.IntN(pCount)].Name}
				}
				svcs[i] = v.ServiceSpec{
					Name:             fmt.Sprintf("rgnix-svc-%d", i+1),
					Ports:            sub,
					LocalTrafficMode: modes[rng.IntN(len(modes))],
				}
			}
			for _, hasCfg := range []bool{false, true} {
				app := issue1BlueGreenApp(svcs, ports, hasCfg)
				if err := Application(app); err != nil {
					t.Fatalf("s=%d p=%d cfg=%v: valid Application rejected: %v", sCount, pCount, hasCfg, err)
				}
				for _, bootstrap := range []bool{false, true} {
					for _, reuse := range []bool{false, true} {
						plan, err := ApplicationPlan(app, app.Versions[1], slot, bootstrap, reuse)
						if err != nil {
							t.Fatalf("s=%d p=%d cfg=%v boot=%v reuse=%v: ApplicationPlan failed: %v", sCount, pCount, hasCfg, bootstrap, reuse, err)
						}
						if len(plan.Steps) < 1 || len(plan.Steps) > v.MaxSteps {
							t.Fatalf("s=%d p=%d: len(Steps)=%d exceeds [1..%d]", sCount, pCount, len(plan.Steps), v.MaxSteps)
						}
						attempts := 0
						for _, st := range plan.Steps {
							attempts += 1 + st.Retries
						}
						if attempts > v.MaxAttempts {
							t.Fatalf("s=%d p=%d: attempts=%d > MaxAttempts=%d", sCount, pCount, attempts, v.MaxAttempts)
						}
						if err := Plan(plan); err != nil {
							t.Fatalf("s=%d p=%d: Plan rejected generated plan: %v", sCount, pCount, err)
						}
						if !bootstrap {
							if plan.Protect == nil || !slices.Equal(plan.Protect.AllServices(), app.ServiceNames()) {
								t.Fatalf("s=%d: Protect=%+v want %v", sCount, plan.Protect, app.ServiceNames())
							}
							if sCount == 1 && (plan.Protect.Service != svcs[0].Name || len(plan.Protect.Services) != 0) {
								t.Fatalf("single-Service Protect should use Service field, got %+v", plan.Protect)
							}
							if sCount > 1 && (plan.Protect.Service != "" || len(plan.Protect.Services) != sCount) {
								t.Fatalf("multi-Service Protect should use Services slice, got %+v", plan.Protect)
							}
						}
						// Verify review100 immediately follows the last routed step.
						revIdx := Index(plan, "review100")
						wantPrev := "routed"
						if sCount > 1 {
							wantPrev = fmt.Sprintf("routed-%d", sCount)
						}
						if revIdx < 1 || plan.Steps[revIdx-1].ID != wantPrev {
							t.Fatalf("s=%d: review100 prev=%q want %q", sCount, plan.Steps[revIdx-1].ID, wantPrev)
						}
					}
				}
				// Verify StableActions covers deploy + every Service with exact port subset.
				stable := StableActions(app, v.VersionRef{
					Version: "v1", Image: app.Versions[0].Image, Replicas: 2,
					ConfigMap: app.Versions[0].ConfigMap, Slot: app.Slots[0],
				})
				if len(stable) != 1+sCount {
					t.Fatalf("s=%d: StableActions len=%d want %d", sCount, len(stable), 1+sCount)
				}
				for i, svc := range svcs {
					if stable[1+i].Name != svc.Name || !slices.Equal(stable[1+i].Ports, app.ServicePorts(svc.Name)) {
						t.Fatalf("s=%d svc=%s: StableActions mismatch %+v", sCount, svc.Name, stable[1+i])
					}
				}
			}
		}
	}

	// Reject > MaxServices (9..16) and > MaxPorts (9..12).
	for badS := MaxServices + 1; badS <= 16; badS++ {
		svcs := make([]v.ServiceSpec, badS)
		for i := range badS {
			svcs[i] = v.ServiceSpec{Name: fmt.Sprintf("svc-%d", i+1)}
		}
		app := issue1BlueGreenApp(svcs, makePorts(2), false)
		if err := Application(app); err == nil {
			t.Fatalf("Application accepted %d Services (> MaxServices=%d)", badS, MaxServices)
		}
		if _, err := ApplicationPlan(app, app.Versions[1], slot, false, false); err == nil {
			t.Fatalf("ApplicationPlan accepted %d Services", badS)
		}
	}
	for badP := MaxPorts + 1; badP <= 12; badP++ {
		app := issue1BlueGreenApp([]v.ServiceSpec{{Name: "svc-1"}}, makePorts(badP), false)
		if err := Application(app); err == nil {
			t.Fatalf("Application accepted %d Ports (> MaxPorts=%d)", badP, MaxPorts)
		}
	}

	// Reject canary + Services, canary + multi-port, XOR violations, bad modes, duplicate/unknown ports.
	rejectCases := map[string]func(*v.Application){
		"canary with services": func(a *v.Application) {
			a.Strategy = "canary"
			a.Route = &v.GatewayRoute{Name: "r", Gateway: "gw", Host: "a.test", Path: "/"}
			a.Percentages = []int{50, 100}
		},
		"canary with multi-port": func(a *v.Application) {
			a.Strategy = "canary"
			a.Service, a.Services = "rgnix", nil
			a.Route = &v.GatewayRoute{Name: "r", Gateway: "gw", Host: "a.test", Path: "/"}
			a.Percentages = []int{50, 100}
		},
		"both service and services": func(a *v.Application) { a.Service = "legacy" },
		"neither service":           func(a *v.Application) { a.Service, a.Services = "", nil },
		"both port and ports":       func(a *v.Application) { a.Port = 8080 },
		"neither port":              func(a *v.Application) { a.Port, a.Ports = 0, nil },
		"servicePort with ports":    func(a *v.Application) { a.ServicePort = 80 },
		"duplicate service name": func(a *v.Application) {
			a.Services = []v.ServiceSpec{{Name: "dup"}, {Name: "dup"}}
		},
		"service equals preview": func(a *v.Application) {
			a.Services = []v.ServiceSpec{{Name: a.PreviewService}}
		},
		"unknown service port subset": func(a *v.Application) {
			a.Services[0].Ports = []string{"nonexistent"}
		},
		"duplicate service port subset": func(a *v.Application) {
			a.Services[0].Ports = []string{"http", "http"}
		},
		"invalid localTrafficMode": func(a *v.Application) {
			a.Services[0].LocalTrafficMode = "invalidMode"
		},
		"duplicate port number": func(a *v.Application) {
			a.Ports[1].Port = a.Ports[0].Port
		},
		"duplicate containerPort": func(a *v.Application) {
			a.Ports[1].ContainerPort = a.Ports[0].ContainerPort
		},
		"duplicate port name": func(a *v.Application) {
			a.Ports[1].Name = a.Ports[0].Name
		},
		"missing name on multi-port": func(a *v.Application) {
			a.Ports[1].Name = ""
		},
		"invalid IANA port name": func(a *v.Application) {
			a.Ports[0].Name = "80"
		},
		"invalid targetPortName": func(a *v.Application) {
			a.Ports[0].TargetPortName = "bad--name"
		},
	}
	baseSvcs := []v.ServiceSpec{{Name: "rgnix-internal"}, {Name: "rgnix-public"}}
	basePorts := []v.PortSpec{
		{Name: "http", Port: 80, ContainerPort: 8080, TargetPortName: "http"},
		{Name: "https", Port: 443, ContainerPort: 8443, TargetPortName: "https"},
	}
	for name, mutate := range rejectCases {
		app := issue1BlueGreenApp(slices.Clone(baseSvcs), slices.Clone(basePorts), false)
		mutate(&app)
		if err := Application(app); err == nil {
			t.Errorf("Application accepted invalid case %q", name)
		}
	}

	// Verify Action validation for port XOR ports and localTrafficMode.
	rep := 2
	validActions := []v.Action{
		{Type: "deploy", Name: "rgnix", Image: "rgnix:v2", Replicas: &rep, Track: "green", Ports: basePorts},
		{Type: "service", Name: "rgnix-public", Track: "green", Ports: basePorts, MinReady: 2, DrainSeconds: 10, LocalTrafficMode: "preserveNodes"},
		{Type: "endpoints", Name: "rgnix-public", MinReady: 2, Ports: basePorts, LocalTrafficMode: "requireOverlap"},
	}
	for _, a := range validActions {
		if err := Action(a); err != nil {
			t.Fatalf("Action rejected valid %s: %v", a.Type, err)
		}
	}
	invalidActions := []v.Action{
		{Type: "deploy", Name: "rgnix", Image: "rgnix:v2", Replicas: &rep, Track: "green", Port: 8080, Ports: basePorts},
		{Type: "deploy", Name: "rgnix", Image: "rgnix:v2", Replicas: &rep, Track: "green"},
		{Type: "service", Name: "rgnix-public", Track: "green", Port: 80, Ports: basePorts},
		{Type: "service", Name: "rgnix-public", Track: "green", TargetPort: 8080, Ports: basePorts},
		{Type: "service", Name: "rgnix-public", Track: "green", Ports: basePorts, LocalTrafficMode: "bogus"},
		{Type: "endpoints", Name: "rgnix-public", Ports: []v.PortSpec{{Port: 80, ContainerPort: 8080}, {Port: 443, ContainerPort: 8443}}}, // missing names
		{Type: "ingress", Name: "ing", Host: "a.test", Service: "s", Port: 80, Path: "/", Ports: basePorts},
	}
	for i, a := range invalidActions {
		if err := Action(a); err == nil {
			t.Errorf("invalid Action[%d] (%s) was accepted", i, a.Type)
		}
	}
}

// TestProperty_INV_WF_TOPOLOGY_COMPAT verifies INV-WF-TOPOLOGY-COMPAT:
// For all legacy single-port, single-Service Applications, workflow.Topology(app)
// returns the EXACT v1.0.0 SHA-256 digest.
func TestProperty_INV_WF_TOPOLOGY_COMPAT(t *testing.T) {
	rng := rand.New(rand.NewPCG(1002, 2026))
	for i := range 200 {
		canary := rng.IntN(2) == 0
		hasCfg := rng.IntN(2) == 0
		app := v.Application{
			Target:         v.Target{Namespace: fmt.Sprintf("ns-%d", i%5), App: fmt.Sprintf("app-%d", i)},
			Strategy:       "blueGreen",
			Slots:          []v.Slot{{Deployment: "a-blue", Track: "blue"}, {Deployment: "a-green", Track: "green"}},
			Service:        "svc-main",
			PreviewService: "svc-preview",
			Container:      "app",
			Port:           8000 + rng.IntN(1000),
			MinReady:       1 + rng.IntN(3),
			DrainSeconds:   5 + rng.IntN(30),
			Versions:       []v.Artifact{{Version: "v1", Image: "img:v1", Replicas: 2}},
		}
		if rng.IntN(2) == 0 {
			app.ServicePort = 80
		}
		if rng.IntN(2) == 0 {
			app.Secret = "app-secret"
		}
		if hasCfg {
			app.Versions[0].ConfigMap = "cfg-v1"
			app.Versions[0].Config = map[string]string{"k": "v"}
		}
		if canary {
			app.Strategy = "canary"
			app.Route = &v.GatewayRoute{Name: "rt", Gateway: "gw", Host: "a.test", Path: "/"}
			app.Percentages = []int{50, 100}
		}
		v1Digest := v.Digest([]any{
			app.Target, app.Strategy, app.Slots, app.Service, app.PreviewService,
			app.Container, app.Port, app.PublicPort(), app.Route, app.Secret, configured(app),
		})
		if got := Topology(app); got != v1Digest {
			t.Fatalf("case=%d: Topology=%s != v1.0.0 digest=%s", i, got, v1Digest)
		}
	}

	// Verify multi-port/multi-Service topology sensitivity to ports, services, and localTrafficMode.
	svcs := []v.ServiceSpec{{Name: "rgnix-internal"}, {Name: "rgnix-public", LocalTrafficMode: "requireOverlap"}}
	ports := []v.PortSpec{{Name: "http", Port: 80, ContainerPort: 8080}, {Name: "https", Port: 443, ContainerPort: 8443}}
	base := issue1BlueGreenApp(svcs, ports, false)
	dBase := Topology(base)

	modMode := issue1BlueGreenApp([]v.ServiceSpec{{Name: "rgnix-internal"}, {Name: "rgnix-public", LocalTrafficMode: "preserveNodes"}}, ports, false)
	modPort := issue1BlueGreenApp(svcs, []v.PortSpec{{Name: "http", Port: 80, ContainerPort: 8080}, {Name: "https", Port: 443, ContainerPort: 9443}}, false)
	modSvc := issue1BlueGreenApp([]v.ServiceSpec{{Name: "rgnix-internal"}, {Name: "rgnix-public"}, {Name: "rgnix-admin"}}, ports, false)
	for label, other := range map[string]v.Application{"localTrafficMode": modMode, "port": modPort, "services": modSvc} {
		if Topology(other) == dBase {
			t.Fatalf("Topology did not change when %s changed", label)
		}
	}
}

// TestProperty_INV_RB_MULTI_SVC_COMPENSATION verifies INV-RB-MULTI-SVC-COMPENSATION:
// On any partial-switch failure (Services 1..k succeeded, k+1 failed) or full-cutover rollback,
// RestoreOrder restores Services k..1 in reverse order FIRST, then endpoints:<op> for all k Services,
// then ONE shared drain:<op>, and ONLY AFTER THAT removes previewService and candidate Deployment.
func TestProperty_INV_RB_MULTI_SVC_COMPENSATION(t *testing.T) {
	for sCount := 2; sCount <= MaxServices; sCount++ {
		svcNames := make([]string, sCount)
		for i := range sCount {
			svcNames[i] = fmt.Sprintf("svc-%d", i+1)
		}
		for k := 1; k <= sCount; k++ {
			for _, createdCandidate := range []bool{true, false} {
				r := &v.Run{
					Release: &v.ReleaseRecord{Strategy: "blueGreen"},
					Plan:    v.Plan{Protect: &v.Availability{Services: svcNames, MinReady: 2}},
				}
				r.Steps = append(r.Steps,
					v.Attempt{StepID: "candidate", Operation: v.Operation{
						ID: "op-candidate", Type: "deploy", State: v.Succeeded,
						Change: &v.Change{UID: "uid-dep", Created: createdCandidate, Resource: v.Resource{Kind: "Deployment", Name: "rgnix-green"}},
					}},
					v.Attempt{StepID: "previewService", Operation: v.Operation{
						ID: "op-preview", Type: "service", State: v.Succeeded,
						Change: &v.Change{UID: "uid-prev", Created: true, Resource: v.Resource{Kind: "Service", Name: "rgnix-preview"}},
					}},
				)
				for i := range k {
					stepID := "switch"
					if i > 0 {
						stepID = fmt.Sprintf("switch-%d", i+1)
					}
					r.Steps = append(r.Steps, v.Attempt{StepID: stepID, Operation: v.Operation{
						ID: fmt.Sprintf("op-svc-%d", i+1), Type: "service", State: v.Succeeded,
						Change: &v.Change{
							UID:      fmt.Sprintf("uid-svc-%d", i+1),
							Resource: v.Resource{Kind: "Service", Name: svcNames[i]},
							Drain:    &v.Drain{Seconds: 30},
						},
					}})
				}
				if k < sCount {
					// Simulate Service k+1 failing (not succeeded -> must NOT appear in RestoreOrder).
					r.Steps = append(r.Steps, v.Attempt{StepID: fmt.Sprintf("switch-%d", k+1), Operation: v.Operation{
						ID: fmt.Sprintf("op-svc-%d", k+1), Type: "service", State: v.Failed,
						Code: "RESOURCE_DRIFT",
					}})
				}

				got := RestoreOrder(r)

				// Build exact expected sequence:
				// 1. op-svc-k .. op-svc-1 (reverse order, no interleaved drains)
				// 2. endpoints:op-svc-k .. endpoints:op-svc-1
				// 3. ONE shared drain:<op>
				// 4. candidate restore (if !createdCandidate) + ready:op-candidate, then op-preview removal, then op-candidate removal (if createdCandidate)
				var want []string
				for i := k; i >= 1; i-- {
					want = append(want, fmt.Sprintf("op-svc-%d", i))
				}
				for i := k; i >= 1; i-- {
					want = append(want, fmt.Sprintf("endpoints:op-svc-%d", i))
				}
				want = append(want, "drain:op-svc-1")
				if !createdCandidate {
					want = append(want, "op-candidate", "ready:op-candidate", "op-preview")
				} else {
					want = append(want, "op-preview", "op-candidate")
				}
				if !slices.Equal(got, want) {
					t.Fatalf("S=%d k=%d created=%v:\n got=%v\nwant=%v", sCount, k, createdCandidate, got, want)
				}
				// Explicitly assert single shared drain and preview/candidate strictly after drain.
				drainCount := 0
				for _, item := range got {
					if strings.HasPrefix(item, "drain:") {
						drainCount++
					}
				}
				if drainCount != 1 {
					t.Fatalf("S=%d k=%d: expected exactly 1 shared drain, got %d in %v", sCount, k, drainCount, got)
				}
			}
		}
	}
}
