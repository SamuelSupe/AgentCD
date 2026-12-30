package workflow

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"
	"time"

	v "agentcd/api/v1alpha1"
)

func invPropCanaryApp(pcts []int, hasConfig bool) v.Application {
	versions := []v.Artifact{
		{Version: "v1", Image: "ghcr.io/acme/orders@sha256:1111111111111111111111111111111111111111111111111111111111111111", Replicas: 2},
		{Version: "v2", Image: "ghcr.io/acme/orders@sha256:2222222222222222222222222222222222222222222222222222222222222222", Replicas: 2},
	}
	if hasConfig {
		versions[0].ConfigMap, versions[0].Config = "orders-cfg-v1", map[string]string{"mode": "v1"}
		versions[1].ConfigMap, versions[1].Config = "orders-cfg-v2", map[string]string{"mode": "v2"}
	}
	return v.Application{
		Target:         v.Target{Namespace: "shop", App: "orders"},
		Strategy:       "canary",
		Slots:          []v.Slot{{Deployment: "orders-blue", Track: "blue"}, {Deployment: "orders-green", Track: "green"}},
		Service:        "orders",
		PreviewService: "orders-preview",
		Container:      "app",
		Port:           8080,
		MinReady:       1,
		DrainSeconds:   5,
		Route:          &v.GatewayRoute{Name: "orders-route", Gateway: "gw", Host: "orders.example.com", Path: "/"},
		Percentages:    pcts,
		Versions:       versions,
		Risk: v.RiskPolicy{
			OnBreach:               "rollback",
			DecisionTimeoutSeconds: 300,
			OnDecisionTimeout:      "rollback",
			MaxStepPercent:         100,
			MaxReplicas:            10,
			MaxScaleDelta:          5,
			MaxChangedResources:    10,
		},
	}
}

func invPropStrictPcts(rng *rand.Rand, k int) []int {
	if k <= 0 {
		return nil
	}
	if k == 1 {
		return []int{100}
	}
	// Sample k-1 distinct values from [1..99], sort ascending, append 100.
	pool := make([]int, 99)
	for i := range pool {
		pool[i] = i + 1
	}
	for i := range k - 1 {
		j := i + rng.IntN(len(pool)-i)
		pool[i], pool[j] = pool[j], pool[i]
	}
	out := append([]int(nil), pool[:k-1]...)
	slices.Sort(out)
	return append(out, 100)
}

// TestProperty_CE4_CanaryStepsBounded verifies INV-WF-CANARY-STEPS (CE-4):
// For all len(Percentages) in [0..100], Application(app) == nil implies
// ApplicationPlan succeeds with len(Steps) <= MaxSteps (32) for all
// (hasConfig, bootstrap, reuse) combinations, and len(Percentages) == 0 or >= 8
// is always rejected.
func TestProperty_CE4_CanaryStepsBounded(t *testing.T) {
	rng := rand.New(rand.NewPCG(404, 2026))
	slot := v.Slot{Deployment: "orders-green", Track: "green"}

	// 1. Valid lengths 1..7: boundary + randomized strictly increasing sequences ending at 100.
	for k := 1; k <= 7; k++ {
		cases := [][]int{
			// Smallest strictly increasing ending at 100: [1, 2, ..., k-1, 100]
			func() []int {
				s := make([]int, k)
				for i := range k - 1 {
					s[i] = i + 1
				}
				s[k-1] = 100
				return s
			}(),
			// Largest strictly increasing ending at 100: [100-k+1, ..., 100]
			func() []int {
				s := make([]int, k)
				for i := range k {
					s[i] = 100 - k + 1 + i
				}
				return s
			}(),
		}
		for range 25 {
			cases = append(cases, invPropStrictPcts(rng, k))
		}
		for _, pcts := range cases {
			for _, hasCfg := range []bool{false, true} {
				app := invPropCanaryApp(pcts, hasCfg)
				if err := Application(app); err != nil {
					t.Fatalf("k=%d pcts=%v hasCfg=%v: Application() rejected valid canary: %v", k, pcts, hasCfg, err)
				}
				art := app.Versions[1]
				for _, bootstrap := range []bool{false, true} {
					for _, reuse := range []bool{false, true} {
						plan, err := ApplicationPlan(app, art, slot, bootstrap, reuse)
						if err != nil {
							t.Fatalf("CE-4 violation: Application() accepted pcts=%v (k=%d, hasCfg=%v) but ApplicationPlan(bootstrap=%v, reuse=%v) failed: %v",
								pcts, k, hasCfg, bootstrap, reuse, err)
						}
						if len(plan.Steps) < 1 || len(plan.Steps) > v.MaxSteps {
							t.Fatalf("k=%d pcts=%v: len(Steps)=%d out of [1,%d]", k, pcts, len(plan.Steps), v.MaxSteps)
						}
						if err := Plan(plan); err != nil {
							t.Fatalf("k=%d pcts=%v: Plan() rejected generated ApplicationPlan: %v", k, pcts, err)
						}
					}
				}
			}
		}
	}

	// 2. Invalid lengths: 0 and EVERY length in [8..100] must ALWAYS be rejected!
	invalidLens := make([]int, 0, 94)
	invalidLens = append(invalidLens, 0)
	for k := 8; k <= 100; k++ {
		invalidLens = append(invalidLens, k)
	}
	for _, k := range invalidLens {
		pcts := invPropStrictPcts(rng, k)
		for _, hasCfg := range []bool{false, true} {
			app := invPropCanaryApp(pcts, hasCfg)
			if err := Application(app); err == nil {
				t.Fatalf("CE-4 violation: Application() accepted canary with len(Percentages)=%d (hasCfg=%v)", k, hasCfg)
			}
			for _, bootstrap := range []bool{false, true} {
				for _, reuse := range []bool{false, true} {
					if _, err := ApplicationPlan(app, app.Versions[1], slot, bootstrap, reuse); err == nil {
						t.Fatalf("CE-4 violation: ApplicationPlan(bootstrap=%v,reuse=%v) accepted len(Percentages)=%d", bootstrap, reuse, k)
					}
				}
			}
		}
	}

	// 3. Invalid content within length 1..7 (non-monotonic, duplicate, wrong terminal, out-of-range).
	badSeqs := [][]int{
		{50},
		{10, 50, 99},
		{10, 10, 100},
		{50, 25, 100},
		{0, 100},
		{-5, 100},
		{10, 101},
		{100, 100},
	}
	for _, pcts := range badSeqs {
		app := invPropCanaryApp(pcts, false)
		if err := Application(app); err == nil {
			t.Fatalf("Application() accepted invalid percentages %v", pcts)
		}
	}
}

// TestProperty_CE5_ResumeRefreshesDeadlineForward verifies INV-SM-RESUME-DEADLINE (CE-5 forward):
// Resuming any unsent v.Ready attempt after arbitrary pause durations Delta in [1s, 24h]
// refreshes StartedAt == resumeTime and Deadline == stepDeadline(step, resumeTime) > resumeTime.
func TestProperty_CE5_ResumeRefreshesDeadlineForward(t *testing.T) {
	rng := rand.New(rand.NewPCG(505, 2026))
	t0 := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	rep := 2
	pct := 25
	actions := []v.Action{
		{Type: "deploy", Name: "orders-blue", Image: "shop:v1", Replicas: &rep, Track: "blue", Port: 8080},
		{Type: "scale", Name: "orders-blue", Replicas: &rep},
		{Type: "image", Name: "orders-blue", Image: "shop:v2"},
		{Type: "restart", Name: "orders-blue"},
		{Type: "configure", Name: "orders-blue", ConfigMap: "cfg-v1"},
		{Type: "config", Name: "cfg-v1", Data: map[string]string{"k": "v"}},
		{Type: "service", Name: "orders", Track: "blue", Port: 8080},
		{Type: "ingress", Name: "orders-ing", Host: "orders.test", Service: "orders", Port: 8080, Path: "/"},
		{Type: "observe", Name: "orders-blue"},
		{Type: "ready", Name: "orders-blue"},
		{Type: "endpoints", Name: "orders", MinReady: 1},
		{Type: "traffic", Name: "orders-route", Host: "orders.test", Path: "/", Port: 8080, Traffic: &v.Traffic{Gateway: "gw", StableService: "orders", CandidateService: "orders-preview", Percent: &pct}},
		{Type: "routeReady", Name: "orders-route"},
		{Type: "drain", Seconds: 15, Track: "stable"},
		{Type: "job", Template: "smoke"},
	}

	for trial := range 500 {
		act := actions[trial%len(actions)]
		var timeout int
		if rng.IntN(2) == 0 {
			timeout = 0 // use action default timeout
		} else {
			timeout = 1 + rng.IntN(3600)
		}
		step := v.Step{ID: "step1", Action: act, Timeout: timeout}
		r := &v.Run{
			ID:       fmt.Sprintf("run-ce5-%d", trial),
			Target:   v.Target{Namespace: "shop", App: "orders"},
			Subject:  "alice",
			State:    v.Paused,
			Revision: 1,
			Plan:     v.Plan{Steps: []v.Step{step}},
			Control:  v.Control{Mode: v.Managed, Epoch: 2, Holder: "alice"},
		}
		att := Start(r, step, 1, 1, 1, "alice", t0)
		if att.Deadline == nil {
			t.Fatalf("trial %d (%s): expected non-nil deadline", trial, act.Type)
		}
		origDeadline := *att.Deadline
		// Simulate freezeAttempt on unsent attempt during pause.
		att.Sent = false
		att.State = v.Ready
		r.Steps = []v.Attempt{att}

		// Pick pause duration Delta in [1s, 24h], biasing > original timeout on most trials.
		var delta time.Duration
		switch trial % 5 {
		case 0:
			delta = origDeadline.Sub(t0) // exact original deadline boundary
		case 1:
			delta = origDeadline.Sub(t0) + time.Second
		case 2:
			delta = 24 * time.Hour
		case 3:
			delta = time.Second
		default:
			delta = time.Duration(1+rng.IntN(86400)) * time.Second
		}
		resumeTime := t0.Add(delta)

		if err := CheckResume(r, &v.Position{StepID: "step1", Iteration: 1}); err != nil {
			t.Fatalf("trial %d: CheckResume rejected Ready attempt: %v", trial, err)
		}
		changed := Advance(r, resumeTime, func(*v.Attempt) v.Step { return step })
		if !changed {
			t.Fatalf("trial %d: Advance did not resume Ready attempt", trial)
		}
		got := &r.Steps[0]
		wantDL := stepDeadline(step, resumeTime)
		if got.State != v.Started || r.State != v.Running {
			t.Fatalf("trial %d (%s): want Started/Running, got %s/%s", trial, act.Type, got.State, r.State)
		}
		if !got.StartedAt.Equal(resumeTime) {
			t.Fatalf("CE-5 violation trial %d (%s): StartedAt=%v, want resumeTime=%v", trial, act.Type, got.StartedAt, resumeTime)
		}
		if got.Deadline == nil || !got.Deadline.After(resumeTime) || !got.Deadline.Equal(*wantDL) {
			t.Fatalf("CE-5 violation trial %d (%s, delta=%v): Deadline=%v (orig=%v), want %v > resumeTime=%v",
				trial, act.Type, delta, got.Deadline, origDeadline, wantDL, resumeTime)
		}
	}
}

// TestProperty_Proved_PlanDAGAcyclicBounded verifies INV-SM-DAG-ACYCLIC-BOUNDED:
// workflow.Plan accepts iff steps form a topologically ordered acyclic DAG of 1..32
// unique valid steps with total worst-case attempts <= 64 and rollback only last.
func TestProperty_Proved_PlanDAGAcyclicBounded(t *testing.T) {
	rng := rand.New(rand.NewPCG(707, 2026))

	makeValidDAG := func() v.Plan {
		n := 1 + rng.IntN(v.MaxSteps)
		steps := make([]v.Step, n)
		budget := v.MaxAttempts - n
		for i := range n {
			retries := 0
			if budget > 0 && rng.IntN(3) == 0 {
				retries = rng.IntN(min(v.MaxRetries, budget) + 1)
				budget -= retries
			}
			var needs []string
			if i == 0 {
				if rng.IntN(2) == 0 {
					needs = []string{}
				}
			} else if rng.IntN(3) == 0 {
				needs = nil // implicit previous-step dependency
			} else {
				needs = []string{}
				for j := range i {
					if rng.IntN(4) == 0 {
						needs = append(needs, steps[j].ID)
					}
				}
			}
			act := v.Action{Type: "observe", Name: fmt.Sprintf("dep-%d", i)}
			if i == n-1 && rng.IntN(4) == 0 {
				act = v.Action{Type: "rollback"}
			}
			steps[i] = v.Step{
				ID:      fmt.Sprintf("step_%d", i),
				Needs:   needs,
				Action:  act,
				Retries: retries,
			}
		}
		p := v.Plan{Steps: steps}
		if rng.IntN(2) == 0 {
			p.Protect = &v.Availability{Service: "orders", MinReady: 1 + rng.IntN(5)}
		}
		return p
	}

	// 1. 300 random valid DAGs must all be accepted and satisfy every structural invariant.
	for trial := range 300 {
		p := makeValidDAG()
		if err := Plan(p); err != nil {
			t.Fatalf("trial %d: valid DAG rejected: %v", trial, err)
		}
		total := 0
		for i, s := range p.Steps {
			total += 1 + s.Retries
			for _, dep := range Needs(p, i) {
				if idx := Index(p, dep); idx < 0 || idx >= i {
					t.Fatalf("trial %d: accepted non-topological dep %s -> %s (%d -> %d)", trial, s.ID, dep, i, idx)
				}
			}
			if s.Action.Type == "rollback" && i != len(p.Steps)-1 {
				t.Fatalf("trial %d: accepted non-terminal rollback at %d/%d", trial, i, len(p.Steps))
			}
		}
		if total > v.MaxAttempts || len(p.Steps) < 1 || len(p.Steps) > v.MaxSteps {
			t.Fatalf("trial %d: accepted out-of-bounds plan steps=%d attempts=%d", trial, len(p.Steps), total)
		}
	}

	// 2. Empty and >MaxSteps plans must always be rejected.
	if err := Plan(v.Plan{}); err == nil {
		t.Fatal("accepted empty plan")
	}
	for n := v.MaxSteps + 1; n <= v.MaxSteps+8; n++ {
		steps := make([]v.Step, n)
		for i := range n {
			steps[i] = v.Step{ID: fmt.Sprintf("s%d", i), Action: v.Action{Type: "observe", Name: "d"}}
		}
		if err := Plan(v.Plan{Steps: steps}); err == nil {
			t.Fatalf("accepted plan with %d > MaxSteps (%d) steps", n, v.MaxSteps)
		}
	}

	// 3. 300 randomized invalid mutations (cycles, forward edges, dup deps, unknown deps,
	//    dup IDs, attempt overflow > 64, retries > 4, non-last rollback) must ALL be rejected.
	for trial := range 300 {
		p := makeValidDAG()
		if len(p.Steps) < 2 {
			p.Steps = append(p.Steps, v.Step{ID: "step_extra", Action: v.Action{Type: "observe", Name: "d"}})
		}
		switch trial % 8 {
		case 0: // Self-loop
			idx := rng.IntN(len(p.Steps))
			p.Steps[idx].Needs = []string{p.Steps[idx].ID}
		case 1: // Forward edge / 2-cycle
			i := rng.IntN(len(p.Steps) - 1)
			j := i + 1 + rng.IntN(len(p.Steps)-1-i)
			p.Steps[i].Needs = []string{p.Steps[j].ID}
			p.Steps[j].Needs = []string{p.Steps[i].ID}
		case 2: // Duplicate dependency in Needs
			p.Steps[1].Needs = []string{p.Steps[0].ID, p.Steps[0].ID}
		case 3: // Unknown dependency
			p.Steps[1].Needs = []string{"nonexistent"}
		case 4: // Duplicate step ID
			p.Steps[1].ID = p.Steps[0].ID
		case 5: // Total worst-case attempts > MaxAttempts (64) with len <= 32 and each Retries <= 4
			steps := make([]v.Step, 17) // 17 * (1 + 3) = 68 > 64
			for i := range steps {
				steps[i] = v.Step{ID: fmt.Sprintf("ov%d", i), Action: v.Action{Type: "observe", Name: "d"}, Retries: 3}
			}
			p.Steps = steps
		case 6: // Retries > MaxRetries (4)
			p.Steps[0].Retries = v.MaxRetries + 1
		case 7: // Rollback placed before last step
			idx := rng.IntN(len(p.Steps) - 1)
			p.Steps[idx].Action = v.Action{Type: "rollback"}
		}
		if err := Plan(p); err == nil {
			t.Fatalf("trial %d (mutation %d): Plan() accepted invalid graph/bounds: %+v", trial, trial%8, p.Steps)
		}
	}
}

// TestProperty_Proved_ApprovalWindowHalfOpen exhaustively verifies INV-WINDOW-HALF-OPEN
// over all 1440 UTC minutes x boundary and randomized (StartUTC, EndUTC) pairs,
// including wrap-around midnight windows and non-UTC caller timezones.
func TestProperty_Proved_ApprovalWindowHalfOpen(t *testing.T) {
	rng := rand.New(rand.NewPCG(808, 2026))
	day := time.Date(2026, 2, 28, 0, 0, 0, 0, time.UTC)
	fmtMin := func(m int) string { return fmt.Sprintf("%02d:%02d", m/60, m%60) }

	// Empty window is always open across all 1440 minutes.
	empty := v.ApprovalPolicy{}
	for m := range 1440 {
		if !empty.Open(day.Add(time.Duration(m) * time.Minute)) {
			t.Fatalf("empty window closed at minute %d", m)
		}
	}

	type pair struct{ s, e int }
	bounds := []int{0, 1, 59, 60, 119, 120, 540, 720, 1020, 1379, 1380, 1438, 1439}
	pairs := make([]pair, 0, len(bounds)*(len(bounds)-1)+150)
	for _, s := range bounds {
		for _, e := range bounds {
			if s != e {
				pairs = append(pairs, pair{s, e})
			}
		}
	}
	for range 150 {
		s := rng.IntN(1440)
		e := (s + 1 + rng.IntN(1439)) % 1440
		pairs = append(pairs, pair{s, e})
	}

	cst := time.FixedZone("UTC+8", 8*3600)
	est := time.FixedZone("UTC-5", -5*3600)

	for _, pr := range pairs {
		p := v.ApprovalPolicy{StartUTC: fmtMin(pr.s), EndUTC: fmtMin(pr.e)}
		comp := v.ApprovalPolicy{StartUTC: fmtMin(pr.e), EndUTC: fmtMin(pr.s)}

		// Half-open endpoints: Start inclusive, End exclusive.
		if !p.Open(day.Add(time.Duration(pr.s) * time.Minute)) {
			t.Fatalf("window [%s,%s) closed at start", p.StartUTC, p.EndUTC)
		}
		if p.Open(day.Add(time.Duration(pr.e) * time.Minute)) {
			t.Fatalf("window [%s,%s) open at end", p.StartUTC, p.EndUTC)
		}

		openCount := 0
		for m := range 1440 {
			ts := day.Add(time.Duration(m) * time.Minute)
			got := p.Open(ts)
			if got {
				openCount++
			}
			// Exact complementarity: Open(S,E,t) <=> !Open(E,S,t)
			if got == comp.Open(ts) {
				t.Fatalf("complementarity violated for [%s,%s) at %s", p.StartUTC, p.EndUTC, ts.Format("15:04"))
			}
			// Timezone invariance: non-UTC Location representing the same instant must agree.
			if got != p.Open(ts.In(cst)) || got != p.Open(ts.In(est)) {
				t.Fatalf("timezone invariance violated for [%s,%s) at %s", p.StartUTC, p.EndUTC, ts.Format("15:04"))
			}
		}
		wantLen := (pr.e - pr.s + 1440) % 1440
		if openCount != wantLen || openCount < 1 || openCount > 1439 {
			t.Fatalf("window [%s,%s): open minutes=%d, want %d", p.StartUTC, p.EndUTC, openCount, wantLen)
		}
	}

	// Verify Application() rejects invalid windows (StartUTC == EndUTC, malformed, one-sided).
	for _, bad := range []v.ApprovalPolicy{
		{StartUTC: "09:00", EndUTC: "09:00"},
		{StartUTC: "09:00"},
		{EndUTC: "17:00"},
		{StartUTC: "9:00", EndUTC: "17:00"},
		{StartUTC: "24:00", EndUTC: "01:00"},
		{Mode: "dual"}, // dual requires an explicit UTC window
	} {
		app := invPropCanaryApp([]int{100}, false)
		app.Approval = bad
		if err := Application(app); err == nil {
			t.Fatalf("Application() accepted invalid ApprovalPolicy %+v", bad)
		}
	}
}

func TestActionIngressAndTrafficPathHardening(t *testing.T) {
	badPaths := []string{
		"",
		"relative",
		"/api?debug=1",
		"/api#frag",
		"/api path",
		"/api\r\nX-Injected: 1",
		"/api\tfoo",
		"/api\x00null",
		"/api\x7fdel",
		"/api\\win",
		"/api//double",
	}
	pct := 25
	for _, p := range badPaths {
		ing := v.Action{Type: "ingress", Name: "ing", Service: "svc", Host: "orders.test", Port: 8080, Path: p}
		if err := Action(ing); err == nil {
			t.Errorf("ingress Action accepted unsafe path %q", p)
		}
		tr := v.Action{
			Type: "traffic", Name: "rt", Host: "orders.test", Path: p, Port: 8080,
			Traffic: &v.Traffic{Gateway: "gw", StableService: "s", CandidateService: "c", Percent: &pct},
		}
		if err := Action(tr); err == nil {
			t.Errorf("traffic Action accepted unsafe path %q", p)
		}
	}
	if err := Action(v.Action{Type: "ingress", Name: "ing", Service: "svc", Host: "orders.test", Port: 8080, Path: "/api/v1/orders"}); err != nil {
		t.Fatalf("valid ingress path rejected: %v", err)
	}

	// Verify Finish handles non-positive or large Attempt.Number without panic.
	now := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)
	for _, num := range []int{0, -1, 1, 100} {
		att := v.Attempt{Operation: v.Operation{State: v.Failed, Retryable: true}, Number: num}
		Finish(&att, v.Step{Retries: 200, Backoff: 2}, now)
		if att.RetryAt == nil || !att.RetryAt.After(now) {
			t.Fatalf("Finish(num=%d) produced invalid RetryAt=%v", num, att.RetryAt)
		}
	}
}
