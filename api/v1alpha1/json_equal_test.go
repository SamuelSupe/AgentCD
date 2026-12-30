package v1alpha1

import (
	"encoding/json"
	"testing"
)

func TestJSONEqual(t *testing.T) {
	cases := []struct {
		name string
		a, b any
		want bool
	}{
		{"nil-nil", nil, nil, true},
		{"typed-nil-map", Patch(nil), nil, true},
		{"typed-nil-slice", []any(nil), nil, true},
		{"nil-vs-empty-map", Patch(nil), map[string]any{}, false},
		{"nil-vs-empty-slice", []any(nil), []any{}, false},
		{"empty-maps", Patch{}, map[string]any{}, true},
		{"int-float-num", int(42), float64(42), true},
		{"int64-json-num", int64(42), json.Number("42"), true},
		{"int-json-float", int(42), json.Number("42.0"), true},
		{"large-int64-precision", int64(1<<53 + 1), float64(1 << 53), false},
		{"float-mismatch", float64(1.5), int(1), false},
		{"float-json-num", float64(1.5), json.Number("1.5"), true},
		{"patch-nested", Patch{"replicas": int(3), "labels": map[string]string{"a": "b"}, "list": []int{1, 2}}, map[string]any{"replicas": float64(3), "labels": map[string]any{"a": "b"}, "list": []any{json.Number("1"), int64(2)}}, true},
		{"patch-diff-key", Patch{"a": 1}, Patch{"b": 1}, false},
		{"patch-diff-val", Patch{"a": 1}, Patch{"a": 2}, false},
		{"struct-fallback", Target{Namespace: "prod", App: "api"}, Target{Namespace: "prod", App: "api"}, true},
		{"struct-fallback-diff", Target{Namespace: "prod", App: "api"}, Target{Namespace: "prod", App: "web"}, false},
		{"pointer-to-int", new(42), int64(42), true},
		{"typed-nil-pointer", (*int)(nil), nil, true},
		{"uint-vs-int", uint64(42), int64(42), true},
		{"uint-vs-float", uint32(7), float64(7), true},
		{"typed-int-map", map[string]int{"a": 1, "b": 2}, map[string]any{"a": float64(1), "b": int64(2)}, true},
		{"typed-int-map-diff", map[string]int{"a": 1}, map[string]any{"a": int64(2)}, false},
	}
	for _, tc := range cases {
		if got := JSONEqual(tc.a, tc.b); got != tc.want {
			t.Errorf("%s: JSONEqual(%T, %T) = %v, want %v", tc.name, tc.a, tc.b, got, tc.want)
		}
		if got := JSONEqual(tc.b, tc.a); got != tc.want {
			t.Errorf("%s (sym): JSONEqual(%T, %T) = %v, want %v", tc.name, tc.b, tc.a, got, tc.want)
		}
	}
	p1 := Patch{"image": "repo/app@sha256:abc", "replicas": int64(3), "labels": map[string]any{"track": "stable"}}
	p2 := map[string]any{"image": "repo/app@sha256:abc", "replicas": float64(3), "labels": map[string]string{"track": "stable"}}
	if allocs := testing.AllocsPerRun(100, func() {
		if !JSONEqual(p1, p2) {
			t.Fatal("expected equal")
		}
	}); allocs != 0 {
		t.Fatalf("JSONEqual allocated %v times, want 0", allocs)
	}
}
