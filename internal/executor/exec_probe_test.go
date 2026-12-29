package executor

import (
	"encoding/json"
	"strings"
	"testing"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/workflow"
)

const (
	execPath = "/app/private-check"
	execArg  = "private-argument"
)

func (f *rebaselineFixture) addExecProbe(t *testing.T) {
	t.Helper()
	// The reviewed file omits defaults. Kubernetes has materialized them
	// on the Deployment, but one backend omits them in its representation.
	cmd := M{"command": []any{execPath, execArg, "two words"}}
	digest, err := workflow.ExecProbeDigest(M{"exec": cmd})
	if err != nil {
		t.Fatal(err)
	}
	f.app.TemplateReconciliation = &v.TemplatePolicy{ExecStartupProbe: &v.ExecStartupProbe{Digest: digest}}
	f.editLoader(func(spec M) {
		testStartup(spec)
		probe := spec["containers"].([]any)[0].(M)["startupProbe"].(M)
		delete(probe, "httpGet")
		probe["exec"] = cmd
	})
	for _, name := range []string{"1", "2"} {
		pod := f.get("pods", name)
		pod["status"].(M)["containerStatuses"].([]any)[0].(M)["started"] = true
		if name == "1" {
			pod["spec"].(M)["containers"].([]any)[0].(M)["startupProbe"] = M{"exec": cmd}
		}
		f.put("pods", name, pod)
	}
}

func checkExecPrivacy(t *testing.T, values ...any) {
	t.Helper()
	raw, err := json.Marshal(values)
	if err != nil || strings.Contains(string(raw), execPath) || strings.Contains(string(raw), execArg) {
		t.Fatal("probe command or argument exposed in observation or diagnostic", err)
	}
}

func TestReconcileExecStartupProbe(t *testing.T) {
	for _, tc := range []struct {
		name, init, version string
		mount               bool
		diffs               int
	}{
		{"same version", "", "v1", false, 1},
		{"shared pin", "fetch", "v2", false, 3},
		{"shared pin and telemetry", "fetch", "v2", true, 5},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newLoaderFixture(t, "shop:v1", "v1", "v2", tc.init)
			f.rollout("2", "shop:v1", tc.version)
			f.addExecProbe(t)
			if tc.mount {
				f.addTelemetry()
			}
			before := v.Digest(f.objects)
			policy := f.app.TemplateReconciliation
			expected := policy.ExecStartupProbe
			policy.ExecStartupProbe = nil
			policy.StartupProbe = &v.HTTPStartupProbe{Path: "/health", Port: 8080}
			f.reconcile(t, tc.version, "TEMPLATE_CONFLICT")
			policy.StartupProbe = nil
			if tc.mount {
				f.reconcile(t, tc.version, "TEMPLATE_CONFLICT")
			}
			policy.ExecStartupProbe = &v.ExecStartupProbe{Digest: "sha256:" + v.Hash("other probe")}
			f.reconcile(t, tc.version, "TEMPLATE_CONFLICT")
			policy.ExecStartupProbe = expected
			if tc.version == "v2" {
				f.inspect(t, "REBASELINE_CONFLICT")
			}
			obs := f.reconcile(t, tc.version, "")
			checkExecPrivacy(t, obs)
			b := obs.Proposed.Template
			if b == nil || !v.JSONEqual(b.Policy, *policy) || "sha256:"+b.ProbeDigest != expected.Digest ||
				len(obs.Differences) != tc.diffs || len(obs.Backends) != 2 || (b.SecretUID != "") != tc.mount {
				t.Fatal("missing or mismatched reviewed binding, differences or backends")
			}
			if next := f.reconcile(t, tc.version, ""); !v.JSONEqual(obs, next) || v.Digest(f.objects) != before || len(f.puts) != 0 {
				t.Fatal("preview changed the workload or returned unstable evidence")
			}
		})
	}
}

func TestExecProbeMustVerifyOnDeploymentAndEveryBackend(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(probe, status M)
	}{
		{"argument boundaries", func(p, _ M) { p["exec"].(M)["command"] = []any{execPath, execArg, "two", "words"} }},
		{"argument order", func(p, _ M) { p["exec"].(M)["command"] = []any{execPath, "two words", execArg} }},
		{"timeout", func(p, _ M) { p["timeoutSeconds"] = int64(2) }},
		{"additional handler", func(p, _ M) { p["httpGet"] = M{"path": "/health", "port": int64(8080)} }},
		{"missing started", func(_, s M) { delete(s, "started") }},
		{"not started", func(_, s M) { s["started"] = false }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newRebaselineFixture(t, "shop:v1", "v1", "v2")
			f.addExecProbe(t)
			ref := f.reconcile(t, "v2", "").Proposed
			pod := f.get("pods", "2")
			tc.change(pod["spec"].(M)["containers"].([]any)[0].(M)["startupProbe"].(M),
				pod["status"].(M)["containerStatuses"].([]any)[0].(M))
			f.put("pods", "2", pod)
			k := &Kubernetes{Client: f.client, DB: f.db}
			out, err := k.InspectTemplateReconciliation(t.Context(), f.app, f.old, "v2")
			assertCode(t, err, "TEMPLATE_CONFLICT")
			checkExecPrivacy(t, out, err, err.Error())
			f.app.TemplateReconciliation = nil
			assertCode(t, k.CheckStable(t.Context(), f.app, ref), "RESOURCE_DRIFT")
			view, err := k.ObserveStable(t.Context(), f.app, ref)
			if err != nil || view.Status != "Drifted" || view.Health != "Unhealthy" || view.ObservedVersion != "" {
				t.Fatal("backend drift not detected after policy removal", err)
			}
			checkExecPrivacy(t, view)
		})
	}
	t.Run("Deployment only", func(t *testing.T) {
		f := newRebaselineFixture(t, "shop:v1", "v1", "v2")
		f.addExecProbe(t)
		dep := f.get("deployments", "blue")
		probe := dep["spec"].(M)["template"].(M)["spec"].(M)["containers"].([]any)[0].(M)["startupProbe"].(M)
		probe["failureThreshold"] = int64(4)
		f.put("deployments", "blue", dep)
		f.reconcile(t, "v2", "TEMPLATE_CONFLICT")
	})
}

func TestExecProbeBindingSurvivesLaterAdditionsAndPinChanges(t *testing.T) {
	f := newLoaderFixture(t, "shop:v1", "v1", "v2", "fetch")
	f.addExecProbe(t)
	f.old = f.reconcile(t, "v2", "").Proposed
	f.app.TemplateReconciliation = &v.TemplatePolicy{}
	f.addTelemetry()
	// Review of a new mount must not silently approve a new probe digest.
	f.app.TemplateReconciliation.ExecStartupProbe = &v.ExecStartupProbe{Digest: "sha256:" + v.Hash("other probe")}
	f.reconcile(t, "v2", "TEMPLATE_CONFLICT")
	f.app.TemplateReconciliation.ExecStartupProbe = nil
	next := f.reconcile(t, "v2", "").Proposed
	if next.Template.ProbeDigest != f.old.Template.ProbeDigest || next.Template.Policy.ExecStartupProbe == nil {
		t.Fatal("telemetry confirmation lost the approved probe")
	}
	// Even a declaration matching the replacement cannot change the binding.
	f.addProbe()
	f.addTelemetry()
	f.reconcile(t, "v2", "TEMPLATE_CONFLICT")

	f.app.Versions = append(f.app.Versions, v.Artifact{Version: "v3", Image: "shop:v1", Replicas: 2})
	f.app.Rebaseline.Pins["v3"] = "v3"
	f.rollout("3", "shop:v1", "v3")
	f.addExecProbe(t)
	f.addTelemetry()
	f.app.TemplateReconciliation = nil
	k := &Kubernetes{Client: f.client, DB: f.db}
	got, err := k.InspectRebaseline(t.Context(), f.app, next, "v3")
	if err != nil || !v.JSONEqual(got.Proposed.Template, next.Template) {
		t.Fatal("artifact-only update lost the accepted template", err)
	}
	f.editLoader(func(spec M) {
		spec["containers"].([]any)[0].(M)["startupProbe"].(M)["periodSeconds"] = int64(6)
	})
	_, err = k.InspectRebaseline(t.Context(), f.app, next, "v3")
	assertCode(t, err, "REBASELINE_CONFLICT")
}

func TestExecProbeVerifiedBeforeRoutingAndRestore(t *testing.T) {
	f := newRebaselineFixture(t, "shop:v1", "v1", "v2")
	f.addExecProbe(t)
	checkTemplateRouting(t, f, "startupProbe")
}

func TestExecProbeRecheckedWhenUndoReusesDeployment(t *testing.T) {
	ctx := t.Context()
	f := newRebaselineFixture(t, "shop:v1", "v1", "v2")
	f.addExecProbe(t)
	candidate := f.reconcile(t, "v2", "").Proposed
	candidate.Adopted = nil
	k := &Kubernetes{Client: f.client, DB: f.db}
	task := func() *Task {
		return &Task{Target: f.app.Target, Release: &v.ReleaseRecord{Candidate: candidate},
			Action: v.Action{Type: "rollback"}, InRestore: true, Op: v.Operation{ID: "undo", State: v.Started},
			Undo: &v.Change{Resource: res("Deployment", "blue"), Container: f.app.Container, UID: "dep",
				Before: v.Patch{"image": "shop:previous"}, After: v.Patch{"image": candidate.Image}}}
	}
	prepared := task()
	if err := k.Prepare(ctx, prepared); err != nil {
		t.Fatal(err)
	}
	dep := f.get("deployments", "blue")
	main := container(&obj{Object: dep}, f.app.Container, true)
	main["startupProbe"].(M)["exec"].(M)["command"] = []any{execPath, "changed"}
	f.put("deployments", "blue", dep)
	assertCode(t, k.Prepare(ctx, task()), "RESOURCE_DRIFT")
	k.Execute(ctx, prepared, false)
	if prepared.Op.State != v.Failed || prepared.Op.Code != "RESOURCE_DRIFT" || len(f.puts) != 0 {
		t.Fatal("undo started the old image with an unreviewed probe")
	}
	checkExecPrivacy(t, prepared.Op)
}
