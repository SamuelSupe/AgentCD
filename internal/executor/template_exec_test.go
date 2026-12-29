package executor

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"

	v "agentcd/api/v1alpha1"
)

func fixtureProbe(spec M) M {
	return spec["containers"].([]any)[0].(M)["startupProbe"].(M)
}

func newExecProbeFixture(t *testing.T) *rebaselineFixture {
	t.Helper()
	f := newLoaderFixture(t, "shop:v1", "v1", "v2", "fetch")
	f.app.TemplateReconciliation = &v.TemplatePolicy{}
	f.editLoader(func(spec M) {
		testStartup(spec)
		probe := fixtureProbe(spec)
		delete(probe, "httpGet")
		probe["exec"] = M{"command": []any{"/app/private-check", "--private-arg", "private-value"}}
		f.app.TemplateReconciliation.ExecStartupProbeDigest = v.Digest(probe)
	})
	return f
}

func checkProbeRedaction(t *testing.T, value any) {
	t.Helper()
	raw, err := json.Marshal(value)
	if err != nil || strings.Contains(string(raw), "private-") || strings.Contains(string(raw), "do-not-leak") {
		t.Fatal("expected a public observation without command, arguments or Secret data")
	}
}

func TestReconcileExecStartupProbe(t *testing.T) {
	for _, telemetry := range []bool{false, true} {
		f := newExecProbeFixture(t)
		pin := f.app.TemplateReconciliation.ExecStartupProbeDigest
		if telemetry {
			f.addTelemetry()
			f.app.TemplateReconciliation.ExecStartupProbeDigest = ""
			f.reconcile(t, "v2", "TEMPLATE_CONFLICT")
			f.app.TemplateReconciliation.ExecStartupProbeDigest = pin
		}
		before := v.Digest(f.objects)
		f.inspect(t, "REBASELINE_CONFLICT")
		out := f.reconcile(t, "v2", "")
		checkProbeRedaction(t, out)
		b := out.Proposed.Template
		if b == nil || b.ProbeDigest != pin || b.Policy.ExecStartupProbeDigest != pin || b.Policy.StartupProbe != nil ||
			(b.SecretUID == "secret-1") != telemetry || out.Proposed.VersionPin != "v2" || len(out.Backends) != 2 {
			t.Fatal("incomplete template binding or backend evidence")
		}
		if !slices.ContainsFunc(out.Differences, func(d v.Difference) bool {
			return d.Field == "spec.template.spec.containers[gateway].startupProbe" && !d.Repairable && strings.Contains(d.Actual, pin)
		}) {
			t.Fatal("expected a digest-only probe difference")
		}
		if v.Digest(f.objects) != before || len(f.puts) != 0 {
			t.Fatal("inspection modified the workload")
		}
		f.app.TemplateReconciliation = nil
		k := &Kubernetes{Client: f.client, DB: f.db}
		if err := k.CheckStable(t.Context(), f.app, out.Proposed); err != nil {
			t.Fatal(err)
		}
	}
}

func TestReconcileExecStartupProbeRequiresExactMatch(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(M)
		repin  bool
	}{
		{"reordered arguments", func(p M) {
			args := p["exec"].(M)["command"].([]any)
			args[1], args[2] = args[2], args[1]
		}, false},
		{"changed timing", func(p M) { p["timeoutSeconds"] = int64(2) }, false},
		// A matching digest must never authorize a malformed exec probe.
		{"extra handler", func(p M) { p["httpGet"] = M{"path": "/health", "port": int64(8080)} }, true},
		{"empty command", func(p M) { p["exec"].(M)["command"] = []any{} }, true},
		{"malformed argument", func(p M) { p["exec"].(M)["command"].([]any)[1] = true }, true},
		{"unknown action field", func(p M) { p["exec"].(M)["extra"] = "private-field" }, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newExecProbeFixture(t)
			f.editLoader(func(spec M) {
				probe := fixtureProbe(spec)
				tc.change(probe)
				if tc.repin {
					f.app.TemplateReconciliation.ExecStartupProbeDigest = v.Digest(probe)
				}
			})
			k := &Kubernetes{Client: f.client, DB: f.db}
			out, err := k.InspectTemplateReconciliation(t.Context(), f.app, f.old, "v2")
			assertCode(t, err, "TEMPLATE_CONFLICT")
			checkProbeRedaction(t, []any{out, err.Error()})
		})
	}
}

func TestReconcileExecStartupProbeChecksEachBackend(t *testing.T) {
	for name, change := range map[string]func(M){
		"admission mutation": func(p M) { fixtureProbe(p["spec"].(M))["exec"].(M)["command"].([]any)[2] = "private-mutation" },
		"incomplete startup": func(p M) { p["status"].(M)["containerStatuses"].([]any)[0].(M)["started"] = false },
	} {
		t.Run(name, func(t *testing.T) {
			f := newExecProbeFixture(t)
			ref := f.reconcile(t, "v2", "").Proposed
			pod := f.get("pods", "2")
			change(pod)
			f.put("pods", "2", pod)
			f.reconcile(t, "v2", "TEMPLATE_CONFLICT")
			f.app.TemplateReconciliation = nil
			k := &Kubernetes{Client: f.client, DB: f.db}
			assertCode(t, k.CheckStable(t.Context(), f.app, ref), "RESOURCE_DRIFT")
			view, err := k.ObserveStable(t.Context(), f.app, ref)
			if err != nil || view.Status != "Drifted" || view.ObservedVersion != "" {
				t.Fatal("expected drift on a single changed backend")
			}
			checkProbeRedaction(t, view)
		})
	}
}

func TestReconcileExecStartupProbePreservesBinding(t *testing.T) {
	f := newExecProbeFixture(t)
	f.old = f.reconcile(t, "v2", "").Proposed
	f.app.TemplateReconciliation = &v.TemplatePolicy{}
	f.addTelemetry()
	next := f.reconcile(t, "v2", "").Proposed.Template
	if next == nil || next.Policy.ExecStartupProbeDigest != f.old.Template.ProbeDigest || next.SecretUID != "secret-1" || f.old.Template.Policy.Telemetry != nil {
		t.Fatal("telemetry-only reconciliation must retain the exec binding")
	}
	f.app.TemplateReconciliation.ExecStartupProbeDigest = strings.Repeat("a", 64)
	f.reconcile(t, "v2", "TEMPLATE_CONFLICT")
	f.app.TemplateReconciliation.ExecStartupProbeDigest = ""
	f.app.TemplateReconciliation.StartupProbe = &v.HTTPStartupProbe{Path: "/health", Port: 8080}
	f.reconcile(t, "v2", "TEMPLATE_CONFLICT")
}
