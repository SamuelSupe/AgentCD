package policy

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"testing"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/store"
)

func secPropRecord(name, version string, rules ...v.Rule) store.Record {
	b, _ := json.Marshal(v.Policy{Rules: rules})
	return store.Record{Name: name, Version: version, Spec: b}
}

func secPropCheckForbidden(t *testing.T, err error, context string) {
	t.Helper()
	if err == nil {
		t.Fatalf("%s: expected 403 FORBIDDEN, got nil", context)
	}
	var f *v.Error
	if !errors.As(err, &f) || f.Status != 403 || f.Code != "FORBIDDEN" {
		t.Fatalf("%s: expected 403 FORBIDDEN, got %v", context, err)
	}
}

func TestPropertySEC01CheckRestoreCreatedDeploymentAndIngress(t *testing.T) {
	rng := rand.New(rand.NewPCG(0x5ec01a01, 0xce090001))
	ctx := t.Context()
	target := v.Target{Namespace: "shop", App: "orders"}
	actor := "agent"

	images := []string{"registry.io/shop/app:v1", "registry.io/shop/app:v2", "registry.io/shop/app:v3"}
	secrets := []string{"db-creds", "api-key", "tls-secret"}
	configs := []string{"app-cfg-v1", "app-cfg-v2", "env-cfg"}
	tracks := []string{"blue", "green", "canary"}
	hosts := []string{"orders.example.com", "shop.example.com", "api.example.com"}
	services := []string{"orders-svc", "preview-svc", "alt-svc"}

	// Part A: Deployment restore/rollbackCreated (250 randomized cases).
	const depCases = 250
	for i := range depCases {
		created := rng.IntN(2) == 0
		depName := fmt.Sprintf("orders-dep-%d", rng.IntN(3))
		img := images[rng.IntN(len(images))]
		replicas := rng.IntN(12)
		track := tracks[rng.IntN(len(tracks))]
		secName := secrets[rng.IntN(len(secrets))]
		cfgName := configs[rng.IntN(len(configs))]
		port := 8000 + rng.IntN(200)

		patch := v.Patch{}
		hasImage := created || rng.IntN(3) != 0
		hasReplicas := created || rng.IntN(3) != 0
		hasTrack := rng.IntN(2) == 0
		hasApp := rng.IntN(2) == 0
		hasPort := rng.IntN(2) == 0
		if created && !hasTrack && !hasApp && !hasPort {
			hasTrack = true
		}
		hasEnvFrom := rng.IntN(2) == 0
		hasSecret := hasEnvFrom && rng.IntN(2) == 0
		hasConfig := hasEnvFrom && (!hasSecret || rng.IntN(2) == 0)
		hasRestart := rng.IntN(3) == 0

		if hasImage {
			patch["image"] = img
		}
		if hasReplicas {
			patch["replicas"] = replicas
		}
		if hasTrack {
			patch["track"] = track
		}
		if hasApp {
			patch["application"] = target.App
		}
		if hasPort {
			patch["containerPort"] = port
		}
		if hasEnvFrom {
			var ef []any
			if hasSecret {
				ef = append(ef, map[string]any{"secretRef": map[string]any{"name": secName}})
			}
			if hasConfig {
				ef = append(ef, map[string]any{"configMapRef": map[string]any{"name": cfgName}})
			}
			patch["envFrom"] = ef
		}
		if hasRestart {
			patch["restart"] = "op-1"
		}

		// Build a baseline full-grant rule that authorizes every present attribute.
		fullActions := []string{"observe"}
		if created {
			fullActions = append(fullActions, "rollbackCreated", "deploy")
		} else if hasTrack || hasApp || hasPort {
			fullActions = append(fullActions, "deploy")
		}
		if hasImage {
			fullActions = append(fullActions, "image")
		}
		if hasReplicas {
			fullActions = append(fullActions, "scale")
		}
		if hasEnvFrom {
			fullActions = append(fullActions, "configure")
		}
		if hasRestart {
			fullActions = append(fullActions, "restart")
		}

		fullRule := v.Rule{
			Subjects:   []string{actor},
			Namespaces: []string{target.Namespace},
			Apps:       []string{target.App},
			Actions:    slices.Clone(fullActions),
			Resources: map[string][]string{
				"Deployment": {depName},
				"Secret":     {secName},
				"ConfigMap":  {cfgName},
			},
			Images:      []string{img},
			MaxReplicas: max(1, replicas),
		}

		ch := &v.Change{Resource: v.Resource{Kind: "Deployment", Name: depName}, Created: created}
		if created {
			ch.After = patch
		} else {
			ch.Before = patch
		}

		// 1. Positive control: complete forward authorization MUST succeed.
		fullSnap := compile(secPropRecord("dep-full", fmt.Sprintf("full-%d", i), fullRule))
		if err := CheckRestore(ctx, fullSnap, actor, target, ch); err != nil {
			t.Fatalf("case=%d created=%v patch=%v: full grant unexpectedly denied: %v", i, created, patch, err)
		}

		// 2. Fail-closed on missing mandatory creation fields when Created == true, even under full wildcard rule.
		if created {
			badCh := &v.Change{Resource: ch.Resource, Created: true, After: v.Patch{}}
			for k, val := range patch {
				badCh.After[k] = val
			}
			dropKind := rng.IntN(4)
			switch dropKind {
			case 0:
				delete(badCh.After, "image")
			case 1:
				delete(badCh.After, "replicas")
			case 2:
				delete(badCh.After, "track")
				delete(badCh.After, "application")
				delete(badCh.After, "containerPort")
			case 3:
				badCh.After = nil
			}
			wildcard := v.Rule{
				Subjects: []string{"*"}, Namespaces: []string{"*"}, Apps: []string{"*"},
				Actions: []string{"*"}, Resources: map[string][]string{"*": {"*"}},
				Images: []string{"*"}, MaxReplicas: 100,
			}
			wildSnap := compile(secPropRecord("wild", fmt.Sprintf("wild-%d", i), wildcard))
			secPropCheckForbidden(t, CheckRestore(ctx, wildSnap, actor, target, badCh),
				fmt.Sprintf("case=%d created missing-field dropKind=%d after=%v", i, dropKind, badCh.After))
		}

		// 3. Withhold at least one required grant/constraint -> MUST return 403 FORBIDDEN.
		type omission struct {
			name  string
			apply func(*v.Rule)
		}
		var omissions []omission
		for _, act := range fullActions {
			a := act
			omissions = append(omissions, omission{
				name: "drop-action-" + a,
				apply: func(r *v.Rule) {
					r.Actions = slices.DeleteFunc(slices.Clone(r.Actions), func(x string) bool { return x == a })
				},
			})
		}
		omissions = append(omissions, omission{
			name: "wrong-deployment-resource",
			apply: func(r *v.Rule) {
				r.Resources = map[string][]string{"Deployment": {"other-dep"}, "Secret": {secName}, "ConfigMap": {cfgName}}
			},
		})
		if hasImage {
			omissions = append(omissions, omission{
				name:  "wrong-image-allowlist",
				apply: func(r *v.Rule) { r.Images = []string{"registry.io/other/app:v999"} },
			})
		}
		if hasReplicas && replicas > 0 {
			omissions = append(omissions, omission{
				name:  "maxReplicas-too-low",
				apply: func(r *v.Rule) { r.MaxReplicas = replicas - 1 },
			})
		} else if hasReplicas {
			omissions = append(omissions, omission{
				name:  "maxReplicas-zero",
				apply: func(r *v.Rule) { r.MaxReplicas = 0 },
			})
		}
		if hasSecret {
			omissions = append(omissions, omission{
				name: "wrong-secret-resource",
				apply: func(r *v.Rule) {
					r.Resources = map[string][]string{"Deployment": {depName}, "Secret": {"unmatched-secret"}, "ConfigMap": {cfgName}}
				},
			})
		}
		if hasConfig {
			omissions = append(omissions, omission{
				name: "wrong-configmap-resource",
				apply: func(r *v.Rule) {
					r.Resources = map[string][]string{"Deployment": {depName}, "Secret": {secName}, "ConfigMap": {"unmatched-cm"}}
				},
			})
		}

		// Apply 1..2 random omissions.
		withheld := fullRule
		withheld.Actions = slices.Clone(fullRule.Actions)
		withheld.Images = slices.Clone(fullRule.Images)
		withheld.Resources = map[string][]string{"Deployment": {depName}, "Secret": {secName}, "ConfigMap": {cfgName}}
		om1 := omissions[rng.IntN(len(omissions))]
		om1.apply(&withheld)
		chosenNames := om1.name
		if rng.IntN(2) == 0 && len(omissions) > 1 {
			om2 := omissions[rng.IntN(len(omissions))]
			om2.apply(&withheld)
			chosenNames += "+" + om2.name
		}
		deniedSnap := compile(secPropRecord("dep-deny", fmt.Sprintf("deny-%d", i), withheld))
		secPropCheckForbidden(t, CheckRestore(ctx, deniedSnap, actor, target, ch),
			fmt.Sprintf("case=%d created=%v withheld=%s patch=%v", i, created, chosenNames, patch))
	}

	// Part B: Ingress restore/rollbackCreated (200 randomized cases).
	const ingCases = 200
	for i := range ingCases {
		created := rng.IntN(2) == 0
		ingName := fmt.Sprintf("orders-ing-%d", rng.IntN(3))
		host := hosts[rng.IntN(len(hosts))]
		svc := services[rng.IntN(len(services))]

		patch := v.Patch{"host": host, "service": svc}
		ch := &v.Change{Resource: v.Resource{Kind: "Ingress", Name: ingName}, Created: created}
		if created {
			ch.After = patch
		} else {
			ch.Before = patch
		}

		fullActions := []string{"ingress"}
		if created {
			fullActions = append(fullActions, "rollbackCreated")
		}
		fullRule := v.Rule{
			Subjects:   []string{actor},
			Namespaces: []string{target.Namespace},
			Apps:       []string{target.App},
			Actions:    slices.Clone(fullActions),
			Resources:  map[string][]string{"Ingress": {ingName}, "Service": {svc}},
			Hosts:      []string{host},
		}

		fullSnap := compile(secPropRecord("ing-full", fmt.Sprintf("ifull-%d", i), fullRule))
		if err := CheckRestore(ctx, fullSnap, actor, target, ch); err != nil {
			t.Fatalf("ing case=%d created=%v: full grant denied: %v", i, created, err)
		}

		// Fail-closed on missing host/service (both Created and non-Created).
		badPatch := v.Patch{}
		switch rng.IntN(3) {
		case 0:
			badPatch = nil
		case 1:
			badPatch["host"] = host
		case 2:
			badPatch["service"] = svc
		}
		badCh := &v.Change{Resource: ch.Resource, Created: created}
		if created {
			badCh.After = badPatch
		} else {
			badCh.Before = badPatch
		}
		secPropCheckForbidden(t, CheckRestore(ctx, fullSnap, actor, target, badCh),
			fmt.Sprintf("ing case=%d created=%v missing-field patch=%v", i, created, badPatch))

		// Withhold at least one required grant/constraint -> 403 FORBIDDEN.
		withheld := fullRule
		withheld.Actions = slices.Clone(fullRule.Actions)
		withheld.Hosts = slices.Clone(fullRule.Hosts)
		withheld.Resources = map[string][]string{"Ingress": {ingName}, "Service": {svc}}
		omissionIdx := rng.IntN(4 + map[bool]int{true: 1}[created])
		omissionName := ""
		switch omissionIdx {
		case 0:
			omissionName = "drop-ingress-action"
			withheld.Actions = slices.DeleteFunc(withheld.Actions, func(x string) bool { return x == "ingress" })
		case 1:
			omissionName = "wrong-host"
			withheld.Hosts = []string{"denied.example.com"}
		case 2:
			omissionName = "wrong-service"
			withheld.Resources["Service"] = []string{"denied-svc"}
		case 3:
			omissionName = "wrong-ingress-resource"
			withheld.Resources["Ingress"] = []string{"denied-ing"}
		case 4:
			omissionName = "drop-rollbackCreated"
			withheld.Actions = slices.DeleteFunc(withheld.Actions, func(x string) bool { return x == "rollbackCreated" })
		}
		deniedSnap := compile(secPropRecord("ing-deny", fmt.Sprintf("ideny-%d", i), withheld))
		secPropCheckForbidden(t, CheckRestore(ctx, deniedSnap, actor, target, ch),
			fmt.Sprintf("ing case=%d created=%v withheld=%s", i, created, omissionName))
	}
}

func TestPropertySEC03ExactIntAndNegativeBounds(t *testing.T) {
	rng := rand.New(rand.NewPCG(0x5ec03b07, 0x00001e06))
	ctx := t.Context()
	target := v.Target{Namespace: "shop", App: "orders"}

	jsonRoundTrip := func(val any, useNumber bool) any {
		raw, err := json.Marshal(val)
		if err != nil {
			t.Fatal(err)
		}
		dec := json.NewDecoder(bytes.NewReader(raw))
		if useNumber {
			dec.UseNumber()
		}
		var out any
		if err := dec.Decode(&out); err != nil {
			t.Fatal(err)
		}
		return out
	}

	// Part A: >= 500 randomized cases over CheckRestore replicas & exactInt.
	const restoreCases = 600
	for i := range restoreCases {
		maxRep := rng.IntN(10001) // [0, 10000]
		if i%20 == 0 {
			maxRep = 0
		}
		rule := v.Rule{
			Subjects:    []string{"agent"},
			Namespaces:  []string{"shop"},
			Apps:        []string{"orders"},
			Actions:     []string{"observe", "scale"},
			Resources:   map[string][]string{"Deployment": {"orders"}},
			MaxReplicas: maxRep,
		}
		snap := compile(secPropRecord("sec03-r", fmt.Sprintf("r-%d", i), rule))

		var repVal any
		var wantAllow bool
		var label string

		switch rng.IntN(10) {
		case 0, 1: // JSON-round-tripped float64 integer in [-1e9, 1e9]
			n := rng.Int64N(2_000_000_001) - 1_000_000_000
			repVal = jsonRoundTrip(n, false)
			wantAllow = maxRep > 0 && n >= 0 && n <= int64(maxRep)
			label = fmt.Sprintf("json-float64(%d)", n)
		case 2: // Scientific notation boundary >= 1e6 (explicit BUG-07 regression class)
			n := int64(1_000_000) + rng.Int64N(999_000_000)
			if rng.IntN(3) == 0 {
				n = int64(1_000_000) * int64(1+rng.IntN(9)) // exact powers like 1e6, 2e6..9e6
			}
			repVal = jsonRoundTrip(n, false)
			wantAllow = maxRep > 0 && n <= int64(maxRep)
			label = fmt.Sprintf("sci-float64(%d)", n)
		case 3: // In-range valid integer JSON-round-tripped (exercises both allow & boundary)
			n := int64(rng.IntN(max(1, maxRep+10)))
			repVal = jsonRoundTrip(n, rng.IntN(2) == 0)
			wantAllow = maxRep > 0 && n >= 0 && n <= int64(maxRep)
			label = fmt.Sprintf("near-bound(%d)", n)
		case 4: // json.Number in [-1e9, 1e9]
			n := rng.Int64N(2_000_000_001) - 1_000_000_000
			repVal = jsonRoundTrip(n, true)
			wantAllow = maxRep > 0 && n >= 0 && n <= int64(maxRep)
			label = fmt.Sprintf("json.Number(%d)", n)
		case 5: // Direct int64 in [-1e9, 1e9]
			n := rng.Int64N(2_000_000_001) - 1_000_000_000
			repVal = n
			wantAllow = maxRep > 0 && n >= 0 && n <= int64(maxRep)
			label = fmt.Sprintf("int64(%d)", n)
		case 6: // Non-integer float (e.g. 1.5, 0.1, -2.5)
			f := float64(rng.IntN(100)) + 0.5
			if rng.IntN(2) == 0 {
				f = -f
			}
			repVal = jsonRoundTrip(f, false)
			wantAllow = false
			label = fmt.Sprintf("non-int-float(%v)", f)
		case 7: // String (including numeric string like "1" or "2")
			repVal = fmt.Sprintf("%d", rng.IntN(5))
			wantAllow = false
			label = fmt.Sprintf("string(%v)", repVal)
		case 8: // nil (for Created == false, nil defaults to 1 in K8s)
			repVal = nil
			wantAllow = maxRep >= 1
			label = "nil"
		case 9: // Special IEEE-754 / overflow values
			specials := []any{math.NaN(), math.Inf(1), math.Inf(-1), float64(math.MaxInt32) + 1, int64(math.MaxInt32) + 1, json.Number("99999999999999999999")}
			repVal = specials[rng.IntN(len(specials))]
			wantAllow = false
			label = fmt.Sprintf("special(%#v)", repVal)
		}

		ch := &v.Change{
			Resource: v.Resource{Kind: "Deployment", Name: "orders"},
			Created:  false,
			Before:   v.Patch{"replicas": repVal},
		}
		err := CheckRestore(ctx, snap, "agent", target, ch)
		if wantAllow && err != nil {
			t.Fatalf("case=%d %s maxRep=%d: expected allow, got %v", i, label, maxRep, err)
		}
		if !wantAllow {
			secPropCheckForbidden(t, err, fmt.Sprintf("case=%d %s maxRep=%d", i, label, maxRep))
		}
	}

	// Part B: >= 500 randomized cases over policy.Evaluate for scale (*a.Replicas) and traffic (*tr.Percent).
	const evalCases = 600
	for i := range evalCases {
		maxRep := rng.IntN(10001) // [0, 10000]
		maxPct := rng.IntN(101)   // [0, 100]
		rule := v.Rule{
			Subjects:   []string{"agent"},
			Namespaces: []string{"shop"},
			Apps:       []string{"orders"},
			Actions:    []string{"scale", "traffic"},
			Resources: map[string][]string{
				"Deployment": {"orders"},
				"Gateway":    {"gw"},
				"Service":    {"stable", "cand"},
				"HTTPRoute":  {"route"},
			},
			Hosts:       []string{"orders.test"},
			MaxReplicas: maxRep,
			TrafficLimits: &v.TrafficLimits{
				MaxPercent:       maxPct,
				StableService:    "stable",
				CandidateService: "cand",
			},
		}
		rows := []store.Record{secPropRecord("sec03-e", fmt.Sprintf("e-%d", i), rule)}

		// Generate replicas spanning negative, boundary, and large values in [-1e9, 1e9].
		var rep int
		switch rng.IntN(4) {
		case 0:
			rep = -(1 + rng.IntN(1_000_000_000)) // strictly negative
		case 1:
			rep = rng.IntN(max(1, maxRep+5))
		case 2:
			rep = maxRep + 1 + rng.IntN(1000)
		case 3:
			rep = rng.IntN(2_000_000_001) - 1_000_000_000
		}
		_, err := Evaluate(rows, "agent", target, v.Action{Type: "scale", Name: "orders", Replicas: &rep})
		wantScale := maxRep > 0 && rep >= 0 && rep <= maxRep
		if wantScale && err != nil {
			t.Fatalf("eval scale case=%d rep=%d maxRep=%d: expected allow, got %v", i, rep, maxRep, err)
		}
		if !wantScale {
			secPropCheckForbidden(t, err, fmt.Sprintf("eval scale case=%d rep=%d maxRep=%d", i, rep, maxRep))
		}

		// Generate percent spanning [-1000, 1000].
		var pct int
		switch rng.IntN(3) {
		case 0:
			pct = -(1 + rng.IntN(1000)) // strictly negative
		case 1:
			pct = rng.IntN(101)
		case 2:
			pct = rng.IntN(2001) - 1000
		}
		_, err = Evaluate(rows, "agent", target, v.Action{
			Type: "traffic", Name: "route", Host: "orders.test",
			Traffic: &v.Traffic{Gateway: "gw", StableService: "stable", CandidateService: "cand", Percent: &pct},
		})
		wantTraffic := pct >= 0 && pct <= maxPct
		if wantTraffic && err != nil {
			t.Fatalf("eval traffic case=%d pct=%d maxPct=%d: expected allow, got %v", i, pct, maxPct, err)
		}
		if !wantTraffic {
			secPropCheckForbidden(t, err, fmt.Sprintf("eval traffic case=%d pct=%d maxPct=%d", i, pct, maxPct))
		}
	}
}
