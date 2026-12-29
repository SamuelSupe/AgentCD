package executor

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"

	v "agentcd/api/v1alpha1"
	c "agentcd/internal/contract"
)

func testStartup(spec M) {
	main := spec["containers"].([]any)[0].(M)
	main["startupProbe"] = M{"httpGet": M{"path": "/health", "port": int64(8080), "scheme": "HTTP"},
		"timeoutSeconds": int64(1), "periodSeconds": int64(10), "successThreshold": int64(1), "failureThreshold": int64(3)}
}

func testTelemetry(spec M) {
	main := spec["containers"].([]any)[0].(M)
	main["volumeMounts"] = []any{M{"name": "telemetry", "mountPath": "/etc/telemetry", "readOnly": true}}
	spec["volumes"] = []any{M{"name": "telemetry", "secret": M{"secretName": "fixture-telemetry", "defaultMode": int64(0644)}}}
}

func (f *rebaselineFixture) addTelemetry() {
	f.app.TemplateReconciliation.Telemetry = &v.TelemetryMount{VolumeName: "telemetry", SecretName: "fixture-telemetry", MountPath: "/etc/telemetry"}
	f.put("secrets", "fixture-telemetry", M{"apiVersion": "v1", "kind": "Secret", "metadata": M{"name": "fixture-telemetry", "namespace": "shop", "uid": "secret-1", "resourceVersion": "1"}, "immutable": true, "data": M{"private-key": "do-not-leak"}})
	f.editLoader(testTelemetry)
}

func (f *rebaselineFixture) addProbe() {
	f.app.TemplateReconciliation = &v.TemplatePolicy{StartupProbe: &v.HTTPStartupProbe{Path: "/health", Port: 8080}}
	f.editLoader(testStartup)
}

func (f *rebaselineFixture) reconcile(t *testing.T, version, code string) v.RebaselineObservation {
	t.Helper()
	k := &Kubernetes{Client: f.client, DB: f.db}
	out, err := k.InspectTemplateReconciliation(t.Context(), f.app, f.old, version)
	if code != "" {
		assertCode(t, err, code)
	} else if err != nil {
		t.Fatal(err)
	}
	return out
}

func TestReconcileTemplateVerifiesOnlyDeclaredAdditions(t *testing.T) {
	for _, tc := range []struct {
		name, init, version, pin string
		diffs                    int
	}{
		{"same version", "", "v1", "", 3},
		{"main", "", "v2", "v2", 4},
		{"shared", "fetch", "v2", "v2", 5},
		{"same version with shared pin", "fetch", "v1", "v1", 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newLoaderFixture(t, "shop:v1", "v1", "v2", tc.init)
			k := &Kubernetes{Client: f.client, DB: f.db}
			f.rollout("2", "shop:v1", "v1")
			previous := v.Digest(f.get("deployments", "blue")["spec"].(M)["template"])
			f.rollout("2", "shop:v1", tc.version)
			f.addProbe()
			f.addTelemetry()
			live := v.Digest(f.get("deployments", "blue")["spec"].(M)["template"])
			before := v.Digest(f.objects)
			out := f.reconcile(t, tc.version, "")
			ref := out.Proposed
			if ref.Version != tc.version || ref.InitContainer != tc.init || ref.VersionPin != tc.pin || ref.Template == nil ||
				ref.Template.SecretUID != "secret-1" || out.TemplateChange == nil || out.TemplateChange.PreviousDigest != previous || out.TemplateChange.ProposedDigest != live ||
				len(out.Backends) != 2 || len(out.Differences) != tc.diffs || (tc.pin == "") != (ref.VersionEnv == "") {
				t.Fatal(out)
			}
			for _, d := range out.Differences {
				if d.UID != "dep" || d.Repairable || !strings.HasPrefix(d.Field, "spec.template.spec.") {
					t.Fatal(d)
				}
			}
			raw, err := json.Marshal(out)
			if err != nil || strings.Contains(string(raw), "never-export-this") || strings.Contains(string(raw), "do-not-leak") || strings.Contains(string(raw), "private-key") {
				t.Fatal("unexpected values in observation", err)
			}
			if next := f.reconcile(t, tc.version, ""); v.Digest(next) != v.Digest(out) || v.Digest(f.objects) != before || len(f.puts) != 0 {
				t.Fatal("preview changed the workload or returned unstable evidence")
			}
			if tc.version == "v2" {
				f.inspect(t, "REBASELINE_CONFLICT")
			}
			secret := f.get("secrets", "fixture-telemetry")
			secret["metadata"].(M)["resourceVersion"] = "2"
			f.put("secrets", "fixture-telemetry", secret)
			if updated := f.reconcile(t, tc.version, ""); updated.LiveDigest == out.LiveDigest || !v.JSONEqual(updated.Proposed, ref) {
				t.Fatal("Secret revisions must invalidate old previews without causing durable drift")
			}
			f.app.TemplateReconciliation = nil
			if err := k.CheckStable(t.Context(), f.app, ref); err != nil {
				t.Fatal(err)
			}
			view, err := k.ObserveStable(t.Context(), f.app, ref)
			if err != nil || view.Status != "Healthy" || view.ObservedVersion != tc.version {
				t.Fatal(view, err)
			}
		})
	}
}

func TestReconcileTemplateCarriesConfirmedFieldsAcrossVersions(t *testing.T) {
	f := newLoaderFixture(t, "shop:v1", "v1", "v2", "fetch")
	f.addProbe()
	f.old = f.reconcile(t, "v2", "").Proposed
	f.app.TemplateReconciliation = &v.TemplatePolicy{}
	f.addTelemetry()
	out := f.reconcile(t, "v2", "")
	if len(out.Differences) != 2 || out.Proposed.Template.ProbeDigest != f.old.Template.ProbeDigest || out.Proposed.Template.SecretUID != "secret-1" || f.old.Template.Policy.Telemetry != nil {
		t.Fatal("lost or mutated previous binding", out)
	}
	f.app.TemplateReconciliation = nil
	f.app.Versions = append(f.app.Versions, v.Artifact{Version: "v3", Image: "shop:v1", Replicas: 2})
	f.app.Rebaseline.Pins["v3"] = "v3"
	f.rollout("3", "shop:v1", "v3")
	f.editLoader(testStartup)
	f.editLoader(testTelemetry)
	k := &Kubernetes{Client: f.client, DB: f.db}
	next, err := k.InspectRebaseline(t.Context(), f.app, out.Proposed, "v3")
	if err != nil || next.Proposed.VersionPin != "v3" || !v.JSONEqual(next.Proposed.Template, out.Proposed.Template) || next.TemplateChange != nil {
		t.Fatal(next, err)
	}
	secret := f.get("secrets", "fixture-telemetry")
	secret["metadata"].(M)["uid"] = "recreated"
	f.put("secrets", "fixture-telemetry", secret)
	_, err = k.InspectRebaseline(t.Context(), f.app, out.Proposed, "v3")
	assertCode(t, err, "TEMPLATE_CONFLICT")
}

func TestReconcileTemplateRejectsUnprovenChanges(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(M, M, M, M)
	}{
		{"HTTP headers", func(_, _, probe, _ M) {
			probe["httpGet"].(M)["httpHeaders"] = []any{M{"name": "Authorization", "value": "private"}}
		}},
		{"different host", func(_, _, probe, _ M) { probe["httpGet"].(M)["host"] = "outside" }},
		{"different timing", func(_, _, probe, _ M) { probe["failureThreshold"] = int64(4) }},
		{"extra handler", func(_, _, probe, _ M) { probe["exec"] = M{"command": []any{"other"}} }},
		{"another path", func(_, _, probe, _ M) { probe["httpGet"].(M)["path"] = "/different" }},
		{"unrelated spec", func(spec, _, _, _ M) { spec["hostNetwork"] = true }},
		{"changed command", func(_, main, _, _ M) { main["command"] = []any{"new"} }},
		{"alternate volume", func(spec, _, _, _ M) { spec["volumes"].([]any)[0].(M)["hostPath"] = M{"path": "/etc"} }},
		{"optional", func(spec, _, _, _ M) { spec["volumes"].([]any)[0].(M)["secret"].(M)["optional"] = true }},
		{"Secret projection", func(spec, _, _, _ M) {
			spec["volumes"].([]any)[0].(M)["secret"].(M)["items"] = []any{M{"key": "x", "path": "y"}}
		}},
		{"missing mount", func(_, main, _, _ M) { delete(main, "volumeMounts") }},
		{"writable", func(_, _, _, mount M) { mount["readOnly"] = false }},
		{"subPath", func(_, _, _, mount M) { mount["subPath"] = "another" }},
		{"unexpected directory", func(_, _, _, mount M) { mount["mountPath"] = "/etc" }},
		{"duplicate mount", func(_, main, _, mount M) { main["volumeMounts"] = []any{mount, mount} }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newRebaselineFixture(t, "shop:v1", "v1", "v2")
			f.addProbe()
			f.addTelemetry()
			f.editLoader(func(spec M) {
				main := spec["containers"].([]any)[0].(M)
				tc.change(spec, main, main["startupProbe"].(M), main["volumeMounts"].([]any)[0].(M))
			})
			f.reconcile(t, "v2", "TEMPLATE_CONFLICT")
		})
	}
}

func TestReconcileTemplateChecksEveryBackendAndSecret(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(M, M)
	}{
		{"mutable Secret", func(_, secret M) { secret["immutable"] = false }},
		{"no UID", func(_, secret M) { delete(secret["metadata"].(M), "uid") }},
		{"Pod-only drift", func(pod, _ M) { delete(pod["spec"].(M)["containers"].([]any)[0].(M), "startupProbe") }},
		{"startup incomplete", func(pod, _ M) { pod["status"].(M)["containerStatuses"].([]any)[0].(M)["started"] = false }},
		{"sidecar", func(pod, _ M) {
			spec := pod["spec"].(M)
			spec["containers"] = append(spec["containers"].([]any), M{"name": "extra", "volumeMounts": []any{M{"name": "telemetry", "mountPath": "/elsewhere"}}})
		}},
		{"init env", func(pod, _ M) {
			pod["spec"].(M)["initContainers"] = []any{M{"name": "extra", "envFrom": []any{M{"secretRef": M{"name": "fixture-telemetry"}}}}}
		}},
		{"alias", func(pod, _ M) {
			spec := pod["spec"].(M)
			spec["volumes"] = append(spec["volumes"].([]any), M{"name": "other", "secret": M{"secretName": "fixture-telemetry"}})
		}},
		{"overlap", func(pod, _ M) {
			main := pod["spec"].(M)["containers"].([]any)[0].(M)
			main["volumeMounts"] = append(main["volumeMounts"].([]any), M{"name": "extra", "mountPath": "/etc/telemetry/subdir"})
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newRebaselineFixture(t, "shop:v1", "v1", "v2")
			f.addProbe()
			f.addTelemetry()
			ref := f.reconcile(t, "v2", "").Proposed
			pod, secret := f.get("pods", "2"), f.get("secrets", "fixture-telemetry")
			tc.change(pod, secret)
			f.put("pods", "2", pod)
			f.put("secrets", "fixture-telemetry", secret)
			f.reconcile(t, "v2", "TEMPLATE_CONFLICT")
			k := &Kubernetes{Client: f.client, DB: f.db}
			f.app.TemplateReconciliation = nil
			assertCode(t, k.CheckStable(t.Context(), f.app, ref), "RESOURCE_DRIFT")
			view, err := k.ObserveStable(t.Context(), f.app, ref)
			if err != nil || view.Status != "Drifted" || view.Health != "Unhealthy" || view.ObservedVersion != "" || !slices.ContainsFunc(view.Differences, func(d v.Difference) bool { return d.Field == "runningTemplate" && !d.Repairable && !d.HealthOnly }) {
				t.Fatal(view, err)
			}
		})
	}
}

func TestReconciledTemplateVerifiedBeforeRouting(t *testing.T) {
	f := newRebaselineFixture(t, "shop:v1", "v1", "v2")
	f.addProbe()
	checkTemplateRouting(t, f, "volumeMounts")
}

func checkTemplateRouting(t *testing.T, f *rebaselineFixture, removeField string) {
	t.Helper()
	f.addTelemetry()
	stable := f.reconcile(t, "v2", "").Proposed
	f.app.TemplateReconciliation = nil
	k := &Kubernetes{Client: f.client, DB: f.db}
	service := res("Service", "primary")
	task := &Task{Target: f.app.Target, ApplicationContainer: "gateway", Release: &v.ReleaseRecord{Stable: &stable}, Protect: &v.Availability{Services: f.app.ServiceNames(), MinReady: 2}, Undo: &v.Change{}}
	check := func(selector M, code string) {
		t.Helper()
		err := c.Try(func() {
			pods := k.routingPods(t.Context(), task, service, "uid-primary", selector)
			if len(pods) != 2 {
				t.Fatal("expected both Pods")
			}
		})
		if code != "" {
			assertCode(t, err, code)
		} else if err != nil {
			t.Fatal(err)
		}
	}
	check(M{"primary": "yes"}, "")
	secret := f.get("secrets", "fixture-telemetry")
	secret["metadata"].(M)["uid"] = "replacement"
	f.put("secrets", "fixture-telemetry", secret)
	check(M{"primary": "yes"}, "RESOURCE_DRIFT")
	secret["metadata"].(M)["uid"] = "secret-1"
	f.put("secrets", "fixture-telemetry", secret)

	// A later managed release must carry the same effective fields.
	managed := stable
	managed.Adopted = nil
	selector := M{appLabel: "orders", trackLabel: managed.Slot.Track}
	dep := f.get("deployments", "blue")
	dep["spec"].(M)["template"].(M)["metadata"].(M)["labels"] = selector
	f.put("deployments", "blue", dep)
	for _, name := range f.app.ServiceNames() {
		svc := f.get("services", name)
		svc["spec"].(M)["selector"] = selector
		f.put("services", name, svc)
	}
	for _, name := range []string{"1", "2"} {
		pod := f.get("pods", name)
		pod["metadata"].(M)["labels"] = selector
		f.put("pods", name, pod)
	}
	task.Undo = nil
	task.Release.Candidate = managed
	check(selector, "")
	if err := k.CheckStable(t.Context(), f.app, managed); err != nil {
		t.Fatal(err)
	}
	pod := f.get("pods", "2")
	delete(pod["spec"].(M)["containers"].([]any)[0].(M), removeField)
	f.put("pods", "2", pod)
	check(selector, "RESOURCE_DRIFT")
	assertCode(t, k.CheckStable(t.Context(), f.app, managed), "RESOURCE_DRIFT")
	view, err := k.ObserveStable(t.Context(), f.app, managed)
	if err != nil || view.Status != "Drifted" || view.ObservedVersion != "" {
		t.Fatal(view, err)
	}
	task.Release.Stable = &managed
	task.Undo = &v.Change{}
	check(selector, "RESOURCE_DRIFT")
}

func TestTemplateSecretMustNotPostdateServingPods(t *testing.T) {
	f := newLoaderFixture(t, "shop:v1", "v1", "v2", "fetch")
	f.app.TemplateReconciliation = &v.TemplatePolicy{}
	f.addTelemetry()
	for n, created := range map[string]string{"1": "2026-01-01T00:00:00Z", "2": "2026-01-01T00:00:02Z"} {
		pod := f.get("pods", n)
		pod["metadata"].(M)["creationTimestamp"] = created
		f.put("pods", n, pod)
	}
	secret := f.get("secrets", "fixture-telemetry")
	secret["metadata"].(M)["creationTimestamp"] = "2026-01-01T00:00:01Z"
	f.put("secrets", "fixture-telemetry", secret)
	f.reconcile(t, "v2", "TEMPLATE_CONFLICT")
	secret["metadata"].(M)["creationTimestamp"] = "2026-01-01T00:00:00Z"
	f.put("secrets", "fixture-telemetry", secret)
	accepted := f.reconcile(t, "v2", "").Proposed
	secret["metadata"].(M)["uid"] = "different"
	f.put("secrets", "fixture-telemetry", secret)
	k := &Kubernetes{Client: f.client, DB: f.db}
	assertCode(t, k.CheckStable(t.Context(), f.app, accepted), "RESOURCE_DRIFT")
}

func TestReconcileTemplateRequiresNewFieldsAndUnchangedImage(t *testing.T) {
	f := newRebaselineFixture(t, "shop:v1", "v1", "v2")
	f.reconcile(t, "v2", "TEMPLATE_CONFLICT")
	f.addProbe()
	f.app.TemplateReconciliation.StartupProbe.Path = "/health?token=private"
	f.editLoader(func(spec M) {
		spec["containers"].([]any)[0].(M)["startupProbe"].(M)["httpGet"].(M)["path"] = "/health?token=private"
	})
	if out := f.reconcile(t, "v2", "TEMPLATE_CONFLICT"); len(out.Differences) != 0 {
		t.Fatal("returned unreviewable probe details")
	}

	// An older adoption may have a startupProbe without any TemplateBinding.
	// The prior fingerprint alone must still prevent changing it.
	f.rollout("1", "shop:v1", "v1")
	f.addProbe()
	f.editLoader(func(spec M) {
		spec["containers"].([]any)[0].(M)["startupProbe"].(M)["httpGet"].(M)["path"] = "/old"
	})
	k := &Kubernetes{Client: f.client, DB: f.db}
	old, err := k.InspectAdoption(t.Context(), f.app, "v1")
	if err != nil {
		t.Fatal(err)
	}
	original := f.old
	f.old = old
	f.rollout("2", "shop:v1", "v2")
	f.addProbe()
	f.reconcile(t, "v2", "TEMPLATE_CONFLICT")

	f.old = original
	f.app.Versions[1].Image = "shop@sha256:" + strings.Repeat("a", 64)
	f.rollout("3", f.app.Versions[1].Image, "v2")
	f.addProbe()
	f.reconcile(t, "v2", "TEMPLATE_CONFLICT")
}
