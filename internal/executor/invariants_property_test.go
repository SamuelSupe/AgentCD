package executor

import (
	"testing"

	v "agentcd/api/v1alpha1"
)

// TestProperty_Proved_RoutePatchWeightsExhaustive exhaustively verifies INV-TRAFFIC-WEIGHTS
// across all 202 (percent in [0..100], hasHeader in {false, true}) configurations on real
// routePatch, plus dedicatedRoute round-trip and progressive update compatibility.
func TestProperty_Proved_RoutePatchWeightsExhaustive(t *testing.T) {
	checked := 0
	prevCandidateShare := [2]int{-1, -1}

	for pct := 0; pct <= 100; pct++ {
		p := pct
		for hIdx, hdr := range []*v.HeaderMatch{nil, {Name: "X-Canary", Value: "true"}} {
			act := v.Action{
				Type: "traffic",
				Name: "orders-route",
				Host: "orders.example.com",
				Path: "/api",
				Port: 8080,
				Traffic: &v.Traffic{
					Gateway:          "main-gw",
					StableService:    "orders",
					CandidateService: "orders-preview",
					Header:           hdr,
					Percent:          &p,
				},
			}
			patch := routePatch(nil, act, true)
			rules, ok := patch["rules"].([]any)
			wantRules := 1
			if hdr != nil {
				wantRules = 2
			}
			if !ok || len(rules) != wantRules {
				t.Fatalf("pct=%d hdr=%v: got %d rules, want %d (%#v)", pct, hdr != nil, len(rules), wantRules, patch["rules"])
			}

			for rIdx, rawRule := range rules {
				rule, ok := rawRule.(M)
				if !ok {
					t.Fatalf("pct=%d rule %d not a map", pct, rIdx)
				}
				refs, ok := rule["backendRefs"].([]any)
				if !ok || len(refs) < 1 || len(refs) > 2 {
					t.Fatalf("pct=%d hdr=%v rule %d: invalid backendRefs count=%d (blackhole or bloat)", pct, hdr != nil, rIdx, len(refs))
				}
				var sum int64
				seen := map[string]bool{}
				for _, rawRef := range refs {
					ref := rawRef.(M)
					w, ok := ref["weight"].(int64)
					if !ok || w < 1 || w > 100 {
						t.Fatalf("pct=%d hdr=%v rule %d: weight %v outside [1,100]", pct, hdr != nil, rIdx, ref["weight"])
					}
					name := ref["name"].(string)
					if name != "orders" && name != "orders-preview" {
						t.Fatalf("pct=%d: unexpected backend service %q", pct, name)
					}
					if seen[name] {
						t.Fatalf("pct=%d hdr=%v rule %d: duplicate backend service %q", pct, hdr != nil, rIdx, name)
					}
					seen[name] = true
					sum += w
				}
				if sum != 100 {
					t.Fatalf("pct=%d hdr=%v rule %d: weight sum=%d, want 100", pct, hdr != nil, rIdx, sum)
				}
				// Header override rule (rule 0 when hdr != nil) must route 100% strictly to candidate.
				if hdr != nil && rIdx == 0 {
					if len(refs) != 1 || refs[0].(M)["name"] != "orders-preview" || refs[0].(M)["weight"].(int64) != 100 {
						t.Fatalf("pct=%d: header override rule must route 100%% to candidate, got %#v", pct, refs)
					}
				}
			}

			// Default (last) rule candidate share must equal pct exactly and stable share == 100-pct.
			defaultRefs := rules[len(rules)-1].(M)["backendRefs"].([]any)
			var candShare, stableShare int
			for _, rawRef := range defaultRefs {
				ref := rawRef.(M)
				switch ref["name"].(string) {
				case "orders-preview":
					candShare += int(ref["weight"].(int64))
				case "orders":
					stableShare += int(ref["weight"].(int64))
				}
			}
			if candShare != pct || stableShare != 100-pct {
				t.Fatalf("pct=%d hdr=%v: default share cand=%d stable=%d, want %d/%d", pct, hdr != nil, candShare, stableShare, pct, 100-pct)
			}
			if candShare <= prevCandidateShare[hIdx] {
				t.Fatalf("pct=%d hdr=%v: candidate share %d not strictly monotonic after %d", pct, hdr != nil, candShare, prevCandidateShare[hIdx])
			}
			prevCandidateShare[hIdx] = candShare

			// Round-trip: apply to a real HTTPRoute object and verify dedicatedRoute + subsequent update!
			routeObj := initial(v.Target{Namespace: "shop", App: "orders"}, act)
			apply(routeObj, "", patch)
			if !dedicatedRoute(routeObj, act) {
				t.Fatalf("pct=%d hdr=%v: generated HTTPRoute failed dedicatedRoute check", pct, hdr != nil)
			}
			nextPct := (pct + 17) % 101
			nextAct := act
			nextTr := *act.Traffic
			nextTr.Percent = &nextPct
			nextAct.Traffic = &nextTr
			nextPatch := routePatch(routeObj, nextAct, false)
			if len(nextPatch["rules"].([]any)) != wantRules {
				t.Fatalf("pct=%d -> %d: update patch rules mismatch", pct, nextPct)
			}

			checked++
		}
	}
	if checked != 202 {
		t.Fatalf("checked %d configs, want 202", checked)
	}
}
