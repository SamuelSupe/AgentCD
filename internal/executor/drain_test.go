package executor

import (
	"context"
	"encoding/json"
	"math"
	"testing"
	"time"

	v "agentcd/api/v1alpha1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

func TestDrainRequiresUninterruptedGrace(t *testing.T) {
	k := &Kubernetes{}
	task := &Task{Action: v.Action{Type: "drain", Track: "stable", Seconds: 1}}
	ctx, cancel := context.WithTimeout(t.Context(), 70*time.Millisecond)
	defer cancel()
	k.drain(ctx, task)
	if task.Op.State != v.Failed {
		t.Fatal("interrupted grace period succeeded", task.Op)
	}
	task.Op = v.Operation{}
	begin := time.Now()
	k.drain(t.Context(), task)
	if task.Op.State != v.Succeeded || time.Since(begin) < time.Second || task.Op.Result["method"] != "gracePeriod" || task.Op.Result["verifiedRoute"] != false {
		t.Fatal("did not wait the full grace period or overstated verification", task.Op)
	}
}

func TestBUG04AdoptedServiceProtectionAndKeyExistence(t *testing.T) {
	dep := &unstructured.Unstructured{Object: M{
		"metadata": M{"name": "orders-blue", "uid": "dep-uid-1"},
		"spec": M{"template": M{"metadata": M{"labels": M{
			"app": "orders", appLabel: "orders", trackLabel: "blue",
		}}}},
	}}
	// Adopted Service lacks agentcd.io/track; selector matches via general labels.
	adoptedSel := M{"app": "orders"}
	if !threatens(adoptedSel, dep, v.Patch{"replicas": 0}, 2, "") {
		t.Fatal("BUG-04: adopted Service not protected on scale down")
	}
	// Explicit nil replicas defaults to 1, which is < minReady=2.
	if !threatens(adoptedSel, dep, v.Patch{"replicas": nil}, 2, "dep-uid-1") {
		t.Fatal("BUG-04: nil replicas deletion not caught as < minReady")
	}
	// Explicit nil track deletion on managed selector.
	managedSel := M{appLabel: "orders", trackLabel: "blue"}
	if !threatens(managedSel, dep, v.Patch{"track": nil}, 1, "") {
		t.Fatal("BUG-04: track label deletion not caught")
	}
	// Application label change on managed selector.
	if !threatens(managedSel, dep, v.Patch{"application": "other"}, 1, "") {
		t.Fatal("BUG-04: application label change not caught")
	}
}

func TestBUG05RequiredReadyEnforcesProtectMinReady(t *testing.T) {
	task := &Task{
		Action:  v.Action{Type: "drain", MinReady: 0},
		Protect: &v.Availability{Service: "orders", MinReady: 3},
	}
	if got := requiredReady(task, "orders"); got != 3 {
		t.Fatalf("BUG-05: requiredReady=%d want 3", got)
	}
	if got := requiredReady(task, ""); got != 3 {
		t.Fatalf("BUG-05: wildcard requiredReady=%d want 3", got)
	}
	if got := requiredReady(task, "preview"); got != 1 {
		t.Fatalf("BUG-05: non-protected service requiredReady=%d want 1", got)
	}
}

func TestBUG07StrictValueInt(t *testing.T) {
	if got := valueInt(float64(1e6)); got != 1000000 {
		t.Fatalf("BUG-07: float64(1e6) parsed as %d", got)
	}
	if got := valueInt(json.Number("8080")); got != 8080 {
		t.Fatalf("BUG-07: json.Number parsed as %d", got)
	}
	for _, bad := range []any{-1, float64(1.5), math.NaN(), math.Inf(1), "8080"} {
		if got := valueInt(bad); got != 0 {
			t.Fatalf("BUG-07: invalid value %#v parsed as %d", bad, got)
		}
	}
}

func BenchmarkCanonical(b *testing.B) {
	b.Run("ScalarString", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if canonical("nginx:1.25") != "nginx:1.25" {
				b.Fatal("bad")
			}
		}
	})
	b.Run("ScalarInt64", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if canonical(int64(42)) != int64(42) {
				b.Fatal("bad")
			}
		}
	})
	m := M{"a": "orders", "b": int64(8080), "c": M{"x": "y"}}
	b.Run("NestedMap", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			_ = canonical(m)
		}
	})
}

func BenchmarkDifferentFields(b *testing.B) {
	p1 := v.Patch{"image": "orders:v2", "replicas": int64(3), "track": "green", "application": "orders", "containerPort": int64(8080), "restart": "op-1"}
	p2 := v.Patch{"image": "orders:v2", "replicas": int64(3), "track": "green", "application": "orders", "containerPort": int64(8080), "restart": "op-1"}
	b.ReportAllocs()
	for b.Loop() {
		if len(differentFields(p1, p2)) != 0 {
			b.Fatal("mismatch")
		}
	}
}

func BenchmarkCheckPreimage25(b *testing.B) {
	res := v.Resource{Kind: "Deployment", Name: "orders-green"}
	r := &v.Run{Steps: make([]v.Attempt, 25)}
	for i := range r.Steps {
		r.Steps[i] = v.Attempt{Operation: v.Operation{
			State: v.Succeeded,
			Change: &v.Change{
				Resource: res, UID: "u1", Container: "app",
				After: v.Patch{"image": "orders:v2", "replicas": int64(3), "track": "green"},
			},
		}}
	}
	c := &v.Change{Resource: res, UID: "u1", Container: "app", Before: v.Patch{"image": "orders:v2", "replicas": int64(3), "track": "green"}}
	b.ReportAllocs()
	for b.Loop() {
		if err := CheckPreimage(r, c); err != nil {
			b.Fatal(err)
		}
	}
}
