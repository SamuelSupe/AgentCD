package executor

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"

	v "agentcd/api/v1alpha1"
	c "agentcd/internal/contract"
	"agentcd/internal/workflow"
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

func TestTelemetrySecretModeItemsAndOptionalMatrix(t *testing.T) {
	const (
		projKey1   = "secret-otel-key"
		projPath1  = "nested/otel-private.yaml"
		projKey2   = "secret-ca-key"
		projPath2  = "certs/ca-private.pem"
		extraKey   = "unprojected-secret-key"
		secretVal1 = "super-secret-value-1"
		secretVal2 = "super-secret-value-2"
		extraVal   = "never-projected-value"
	)
	mode440 := 0440
	mode400 := 0400
	mode644 := 0644
	items := []any{
		M{"key": projKey1, "path": projPath1},
		M{"key": projKey2, "path": projPath2, "mode": int64(0400)},
	}
	itemsDigest, err := workflow.TelemetryItemsDigest(items)
	if err != nil {
		t.Fatal(err)
	}
	checkNoSecretLeak := func(t *testing.T, values ...any) {
		t.Helper()
		raw, err := json.Marshal(values)
		if err != nil {
			t.Fatal(err)
		}
		text := string(raw)
		for _, sensitive := range []string{projKey1, projPath1, projKey2, projPath2, extraKey, secretVal1, secretVal2, extraVal} {
			if strings.Contains(text, sensitive) {
				t.Fatalf("sensitive telemetry detail %q leaked into %s", sensitive, text)
			}
		}
	}

	setup := func(t *testing.T, policyMode *int, policyItems string, secretVol M, secretData M) *rebaselineFixture {
		t.Helper()
		f := newRebaselineFixture(t, "shop:v1", "v1", "v2")
		f.rollout("2", "shop:v1", "v1")
		f.app.TemplateReconciliation = &v.TemplatePolicy{
			Telemetry: &v.TelemetryMount{
				VolumeName:  "telemetry",
				SecretName:  "fixture-telemetry",
				MountPath:   "/etc/telemetry",
				DefaultMode: policyMode,
				ItemsDigest: policyItems,
			},
		}
		f.put("secrets", "fixture-telemetry", M{
			"apiVersion": "v1", "kind": "Secret",
			"metadata":  M{"name": "fixture-telemetry", "namespace": "shop", "uid": "secret-1", "resourceVersion": "1"},
			"immutable": true,
			"data":      secretData,
		})
		f.editLoader(func(spec M) {
			main := spec["containers"].([]any)[0].(M)
			main["volumeMounts"] = []any{M{"name": "telemetry", "mountPath": "/etc/telemetry", "readOnly": true}}
			spec["volumes"] = []any{M{"name": "telemetry", "secret": secretVol}}
		})
		return f
	}
	fullData := M{projKey1: secretVal1, projKey2: secretVal2, extraKey: extraVal}

	// Issue #8 matrix: control, mode-only, optional-only, items-only, mode+items, mode+items+optional.
	for _, tc := range []struct {
		name        string
		policyMode  *int
		policyItems string
		secretVol   M
		secretData  M
		wantErr     string
	}{
		{
			name:       "control legacy 0644 no items",
			secretVol:  M{"secretName": "fixture-telemetry", "defaultMode": int64(0644)},
			secretData: fullData,
		},
		{
			name:       "control legacy omitted defaultMode",
			secretVol:  M{"secretName": "fixture-telemetry"},
			secretData: fullData,
		},
		{
			name:       "explicit 0644 policy with omitted live defaultMode",
			policyMode: &mode644,
			secretVol:  M{"secretName": "fixture-telemetry"},
			secretData: fullData,
		},
		{
			name:       "mode 0440 only accepted",
			policyMode: &mode440,
			secretVol:  M{"secretName": "fixture-telemetry", "defaultMode": int64(0440)},
			secretData: fullData,
		},
		{
			name:       "mode 0400 only accepted",
			policyMode: &mode400,
			secretVol:  M{"secretName": "fixture-telemetry", "defaultMode": int64(0400)},
			secretData: fullData,
		},
		{
			name:       "mode 0440 policy rejects omitted live defaultMode",
			policyMode: &mode440,
			secretVol:  M{"secretName": "fixture-telemetry"},
			secretData: fullData,
			wantErr:    "TEMPLATE_CONFLICT",
		},
		{
			name:       "mode 0440 policy rejects live 0644",
			policyMode: &mode440,
			secretVol:  M{"secretName": "fixture-telemetry", "defaultMode": int64(0644)},
			secretData: fullData,
			wantErr:    "TEMPLATE_CONFLICT",
		},
		{
			name:       "legacy policy rejects live 0440",
			secretVol:  M{"secretName": "fixture-telemetry", "defaultMode": int64(0440)},
			secretData: fullData,
			wantErr:    "TEMPLATE_CONFLICT",
		},
		{
			name:       "optional true only rejected",
			secretVol:  M{"secretName": "fixture-telemetry", "defaultMode": int64(0644), "optional": true},
			secretData: fullData,
			wantErr:    "TEMPLATE_CONFLICT",
		},
		{
			name:        "items only with matching digest accepted",
			policyItems: itemsDigest,
			secretVol:   M{"secretName": "fixture-telemetry", "defaultMode": int64(0644), "items": items},
			secretData:  fullData,
		},
		{
			name:        "items only with empty string Secret value accepted",
			policyItems: itemsDigest,
			secretVol:   M{"secretName": "fixture-telemetry", "items": items},
			secretData:  M{projKey1: "", projKey2: ""},
		},
		{
			name:        "items only with mismatched digest rejected",
			policyItems: "sha256:" + v.Hash("other-items"),
			secretVol:   M{"secretName": "fixture-telemetry", "items": items},
			secretData:  fullData,
			wantErr:     "TEMPLATE_CONFLICT",
		},
		{
			name:        "items digest declared without live items rejected",
			policyItems: itemsDigest,
			secretVol:   M{"secretName": "fixture-telemetry", "defaultMode": int64(0644)},
			secretData:  fullData,
			wantErr:     "TEMPLATE_CONFLICT",
		},
		{
			name:       "live items without itemsDigest rejected",
			secretVol:  M{"secretName": "fixture-telemetry", "defaultMode": int64(0644), "items": items},
			secretData: fullData,
			wantErr:    "TEMPLATE_CONFLICT",
		},
		{
			name:        "items referencing missing Secret key rejected without leaking key",
			policyItems: itemsDigest,
			secretVol:   M{"secretName": "fixture-telemetry", "defaultMode": int64(0644), "items": items},
			secretData:  M{projKey1: secretVal1},
			wantErr:     "TEMPLATE_CONFLICT",
		},
		{
			name:        "items with nil Secret data rejected",
			policyItems: itemsDigest,
			secretVol:   M{"secretName": "fixture-telemetry", "defaultMode": int64(0644), "items": items},
			secretData:  nil,
			wantErr:     "TEMPLATE_CONFLICT",
		},
		{
			name:        "mode 0440 and items together accepted",
			policyMode:  &mode440,
			policyItems: itemsDigest,
			secretVol:   M{"secretName": "fixture-telemetry", "defaultMode": int64(0440), "optional": false, "items": items},
			secretData:  fullData,
		},
		{
			name:        "mode 0440 items and optional true rejected",
			policyMode:  &mode440,
			policyItems: itemsDigest,
			secretVol:   M{"secretName": "fixture-telemetry", "defaultMode": int64(0440), "optional": true, "items": items},
			secretData:  fullData,
			wantErr:     "TEMPLATE_CONFLICT",
		},
		{
			name:        "extra unknown field on volume secret rejected",
			policyMode:  &mode440,
			policyItems: itemsDigest,
			secretVol:   M{"secretName": "fixture-telemetry", "defaultMode": int64(0440), "items": items, "unexpected": "x"},
			secretData:  fullData,
			wantErr:     "TEMPLATE_CONFLICT",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := setup(t, tc.policyMode, tc.policyItems, tc.secretVol, tc.secretData)
			before := v.Digest(f.objects)
			k := &Kubernetes{Client: f.client, DB: f.db}
			obs, err := k.InspectTemplateReconciliation(t.Context(), f.app, f.old, "v1")
			if v.Digest(f.objects) != before || len(f.puts) != 0 {
				t.Fatal("preview mutated objects or issued writes")
			}
			if tc.wantErr != "" {
				assertCode(t, err, tc.wantErr)
				checkNoSecretLeak(t, obs, err, err.Error())
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			checkNoSecretLeak(t, obs)
			if tc.policyMode != nil && obs.Proposed.Template.Policy.Telemetry.DefaultMode == tc.policyMode {
				t.Fatal("Proposed.Template.Policy.Telemetry aliased caller DefaultMode pointer")
			}
			// Verify patrol checks succeed even after removing TemplateReconciliation from spec.
			f.app.TemplateReconciliation = nil
			if err := k.CheckStable(t.Context(), f.app, obs.Proposed); err != nil {
				t.Fatal(err)
			}
			view, err := k.ObserveStable(t.Context(), f.app, obs.Proposed)
			if err != nil || view.Status != "Healthy" || view.ObservedVersion != "v1" {
				t.Fatal(view, err)
			}
			checkNoSecretLeak(t, view)
		})
	}
}

func TestTelemetryModeAndItemsCarryForwardAndDetectDrift(t *testing.T) {
	const projKey, projPath = "private-telemetry-key", "conf/private-telemetry.yaml"
	items := []any{M{"key": projKey, "path": projPath, "mode": int64(0400)}}
	itemsDigest, err := workflow.TelemetryItemsDigest(items)
	if err != nil {
		t.Fatal(err)
	}
	mode1, mode2, modeOther := 0440, 0440, 0400

	f := newRebaselineFixture(t, "shop:v1", "v1", "v2")
	f.rollout("2", "shop:v1", "v1")
	f.app.TemplateReconciliation = &v.TemplatePolicy{
		Telemetry: &v.TelemetryMount{
			VolumeName: "telemetry", SecretName: "fixture-telemetry", MountPath: "/etc/telemetry",
			DefaultMode: &mode1, ItemsDigest: itemsDigest,
		},
	}
	f.put("secrets", "fixture-telemetry", M{
		"apiVersion": "v1", "kind": "Secret",
		"metadata":  M{"name": "fixture-telemetry", "namespace": "shop", "uid": "secret-1", "resourceVersion": "1"},
		"immutable": true,
		"data":      M{projKey: "secret-payload"},
	})
	f.editLoader(func(spec M) {
		main := spec["containers"].([]any)[0].(M)
		main["volumeMounts"] = []any{M{"name": "telemetry", "mountPath": "/etc/telemetry", "readOnly": true}}
		spec["volumes"] = []any{M{"name": "telemetry", "secret": M{"secretName": "fixture-telemetry", "defaultMode": int64(0440), "items": items}}}
	})
	first := f.reconcile(t, "v1", "").Proposed
	if !strings.Contains(f.reconcile(t, "v1", "").Differences[0].Actual, "defaultMode=0440") ||
		!strings.Contains(f.reconcile(t, "v1", "").Differences[0].Actual, "itemsDigest="+itemsDigest) {
		t.Fatal("expected public mode and itemsDigest in volume diff")
	}

	// Second reconciliation adding startupProbe while keeping telemetry declared with a
	// distinct *int pointer pointing to the same value 0440 must succeed!
	f.old = first
	f.editLoader(testStartup)
	f.app.TemplateReconciliation = &v.TemplatePolicy{
		StartupProbe: &v.HTTPStartupProbe{Path: "/health", Port: 8080},
		Telemetry: &v.TelemetryMount{
			VolumeName: "telemetry", SecretName: "fixture-telemetry", MountPath: "/etc/telemetry",
			DefaultMode: &mode2, ItemsDigest: itemsDigest,
		},
	}
	second := f.reconcile(t, "v1", "").Proposed
	if second.Template.Policy.Telemetry == nil || *second.Template.Policy.Telemetry.DefaultMode != 0440 ||
		second.Template.Policy.Telemetry.ItemsDigest != itemsDigest {
		t.Fatal("second reconciliation lost telemetry mode or itemsDigest")
	}

	// Attempting to change DefaultMode or ItemsDigest on an already-verified mount must fail.
	f.app.TemplateReconciliation.Telemetry.DefaultMode = &modeOther
	f.reconcile(t, "v1", "TEMPLATE_CONFLICT")
	f.app.TemplateReconciliation.Telemetry.DefaultMode = nil
	f.reconcile(t, "v1", "TEMPLATE_CONFLICT")
	f.app.TemplateReconciliation.Telemetry.DefaultMode = &mode2
	f.app.TemplateReconciliation.Telemetry.ItemsDigest = "sha256:" + v.Hash("changed")
	f.reconcile(t, "v1", "TEMPLATE_CONFLICT")

	// Pod-only drift on mode, optional, or items must cause RESOURCE_DRIFT without leaking keys.
	k := &Kubernetes{Client: f.client, DB: f.db}
	f.app.TemplateReconciliation = nil
	for name, mutate := range map[string]func(M){
		"pod mode drift":     func(sec M) { sec["defaultMode"] = int64(0644) },
		"pod optional drift": func(sec M) { sec["optional"] = true },
		"pod items drift":    func(sec M) { sec["items"] = []any{M{"key": projKey, "path": "other.yaml"}} },
	} {
		t.Run(name, func(t *testing.T) {
			pod := f.get("pods", "2")
			sec := pod["spec"].(M)["volumes"].([]any)[0].(M)["secret"].(M)
			backup := M{"secretName": sec["secretName"], "defaultMode": sec["defaultMode"], "items": sec["items"]}
			mutate(sec)
			f.put("pods", "2", pod)
			err := k.CheckStable(t.Context(), f.app, second)
			assertCode(t, err, "RESOURCE_DRIFT")
			if strings.Contains(err.Error(), projKey) || strings.Contains(err.Error(), projPath) {
				t.Fatalf("drift error leaked key/path: %v", err)
			}
			pod["spec"].(M)["volumes"].([]any)[0].(M)["secret"] = backup
			f.put("pods", "2", pod)
		})
	}

	// Missing projected key in Secret causes RESOURCE_DRIFT without leaking key name.
	secret := f.get("secrets", "fixture-telemetry")
	secret["data"] = M{"different-key": "val"}
	f.put("secrets", "fixture-telemetry", secret)
	err = k.CheckStable(t.Context(), f.app, second)
	assertCode(t, err, "RESOURCE_DRIFT")
	if strings.Contains(err.Error(), projKey) || strings.Contains(err.Error(), projPath) {
		t.Fatalf("missing-key drift error leaked key/path: %v", err)
	}
}

func TestReconcileTemplateReadonlySecretMountsMultiAndUpgrade(t *testing.T) {
	f := newLoaderFixture(t, "shop:v1", "v1", "v2", "")
	k := &Kubernetes{Client: f.client, DB: f.db}
	f.rollout("2", "shop:v1", "v1")

	// Step 1: Reconcile legacy single Telemetry mount first.
	f.app.TemplateReconciliation = &v.TemplatePolicy{}
	f.addTelemetry()
	out1 := f.reconcile(t, "v1", "")
	if out1.Proposed.Template == nil || out1.Proposed.Template.SecretUID != "secret-1" {
		t.Fatalf("expected legacy telemetry SecretUID, got %+v", out1.Proposed.Template)
	}
	f.old = out1.Proposed

	// Step 2: Upgrade to generalized readonlySecretMounts keeping the legacy mount
	// and adding a second immutable Secret mount (e.g. mTLS cert bundle).
	mode0400 := 0400
	f.app.TemplateReconciliation = &v.TemplatePolicy{
		ReadonlySecretMounts: []v.ReadonlySecretMount{
			{VolumeName: "telemetry", SecretName: "fixture-telemetry", MountPath: "/etc/telemetry"},
			{VolumeName: "mtls", SecretName: "fixture-mtls", MountPath: "/etc/certs", DefaultMode: &mode0400},
		},
	}
	f.put("secrets", "fixture-mtls", M{
		"apiVersion": "v1", "kind": "Secret",
		"metadata":  M{"name": "fixture-mtls", "namespace": "shop", "uid": "secret-2", "resourceVersion": "1"},
		"immutable": true,
		"data":      M{"tls.crt": "cert-bytes"},
	})
	f.editLoader(func(spec M) {
		main := spec["containers"].([]any)[0].(M)
		main["volumeMounts"] = append(main["volumeMounts"].([]any), M{"name": "mtls", "mountPath": "/etc/certs", "readOnly": true})
		spec["volumes"] = append(spec["volumes"].([]any), M{"name": "mtls", "secret": M{"secretName": "fixture-mtls", "defaultMode": int64(0400)}})
	})

	out2 := f.reconcile(t, "v1", "")
	ref := out2.Proposed
	if ref.Template == nil || len(ref.Template.SecretMounts) != 2 ||
		ref.Template.SecretMounts[0].SecretUID != "secret-1" ||
		ref.Template.SecretMounts[1].SecretUID != "secret-2" {
		t.Fatalf("expected two verified secret mount bindings, got %+v", ref.Template)
	}
	if ref.Template.Policy.Telemetry != nil {
		t.Fatalf("expected clean migration off legacy telemetry field")
	}
	// Verify CheckStable and ObserveStable accept multi-mount template even after clearing declaration.
	f.app.TemplateReconciliation = nil
	if err := k.CheckStable(t.Context(), f.app, ref); err != nil {
		t.Fatalf("CheckStable multi-mount failed: %v", err)
	}
	view, err := k.ObserveStable(t.Context(), f.app, ref)
	if err != nil || view.Status != "Healthy" {
		t.Fatalf("ObserveStable multi-mount failed: %+v %v", view, err)
	}
	// Rotating the second Secret UID must trigger drift.
	sec2 := f.get("secrets", "fixture-mtls")
	sec2["metadata"].(M)["uid"] = "secret-2-rotated"
	f.put("secrets", "fixture-mtls", sec2)
	if err := k.CheckStable(t.Context(), f.app, ref); err == nil {
		t.Fatalf("expected drift when second mounted Secret UID changed")
	}
}
