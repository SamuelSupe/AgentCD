package executor

import (
	"strings"
	"testing"

	v "agentcd/api/v1alpha1"
)

// Change the template and both ready Pods together to model a completed rollout.
func (f *rebaselineFixture) editLoader(change func(M)) {
	dep := f.get("deployments", "blue")
	change(dep["spec"].(M)["template"].(M)["spec"].(M))
	f.put("deployments", "blue", dep)
	for _, name := range []string{"1", "2"} {
		pod := f.get("pods", name)
		change(pod["spec"].(M))
		f.put("pods", name, pod)
	}
}

func TestRebaselineSharedPin(t *testing.T) {
	f := newLoaderFixture(t, "shop:v1", "build-41", "build-42", "fetch")
	k := &Kubernetes{Client: f.client, DB: f.db}
	ctx := t.Context()
	before := v.Digest(f.objects)
	out := f.inspect(t, "")
	ref := out.Proposed
	if ref.InitContainer != "fetch" || ref.VersionEnv != "ARTIFACT" || ref.VersionPin != "build-42" || len(out.Differences) != 2 {
		t.Fatal(out)
	}
	for i, path := range []string{"containers[gateway]", "initContainers[fetch]"} {
		d := out.Differences[i]
		if d.UID != "dep" || d.Field != "spec.template.spec."+path+".env[ARTIFACT].value" || d.Expected != "build-41" || d.Actual != "build-42" || d.Repairable {
			t.Fatal(d)
		}
	}
	if next := f.inspect(t, ""); v.Digest(next) != v.Digest(out) || v.Digest(f.objects) != before || len(f.puts) != 0 {
		t.Fatal("shared preview is not stable and read-only")
	}
	f.app.Versions = append(f.app.Versions, v.Artifact{Version: "v3", Image: "shop:v1", Replicas: 2})
	f.app.Rebaseline.Pins["v3"] = "build-43"
	f.rollout("3", "shop:v1", "build-43")
	next, err := k.InspectRebaseline(ctx, f.app, ref, "v3")
	if err != nil || next.Proposed.InitContainer != "fetch" || next.Proposed.VersionPin != "build-43" {
		t.Fatal(next, err)
	}

	// This live template would satisfy a main-only comparison if removing
	// the policy could silently drop the previously confirmed init binding.
	f.editLoader(func(spec M) {
		spec["initContainers"].([]any)[0].(M)["env"].([]any)[0].(M)["value"] = "build-42"
	})
	for _, name := range []string{"", "replacement"} {
		f.app.Rebaseline.InitContainer = name
		if _, err = k.InspectRebaseline(ctx, f.app, ref, "v3"); err == nil {
			t.Fatalf("accepted changed binding %q", name)
		}
	}
	f.app.Rebaseline = nil
	f.rollout("4", "shop:v1", "v3")
	f.editLoader(func(spec M) {
		spec["initContainers"].([]any)[0].(M)["env"].([]any)[0].(M)["value"] = "build-42"
	})
	if _, err = k.InspectRebaseline(ctx, f.app, ref, "v3"); err == nil {
		t.Fatal("removing the policy disabled the shared binding")
	}
}

func TestRebaselineSharedPinRequiresExactTemplateChanges(t *testing.T) {
	f := newLoaderFixture(t, "shop:v1", "build-41", "build-42", "fetch")
	f.app.Rebaseline.InitContainer = ""
	f.inspect(t, "REBASELINE_CONFLICT")
	f.editLoader(func(spec M) {
		spec["initContainers"].([]any)[0].(M)["env"].([]any)[0].(M)["value"] = "build-41"
	})
	// A legacy main-only policy still accepts changes to just the application.
	mainOnly := f.inspect(t, "").Proposed
	f.app.Rebaseline.InitContainer = "fetch"
	k := &Kubernetes{Client: f.client, DB: f.db}
	if _, err := k.InspectRebaseline(t.Context(), f.app, f.old, "v2"); err == nil {
		t.Fatal("accepted a main-only change with a shared binding")
	}
	f.rollout("3", "shop:v1", "build-42")
	f.editLoader(func(spec M) {
		spec["containers"].([]any)[0].(M)["env"].([]any)[0].(M)["value"] = "build-41"
	})
	if _, err := k.InspectRebaseline(t.Context(), f.app, f.old, "v2"); err == nil {
		t.Fatal("accepted an init-only change")
	}
	f.rollout("4", "shop:v1", "build-42")
	f.editLoader(func(spec M) {
		spec["volumes"] = []any{M{"name": "telemetry", "configMap": M{"name": "telemetry"}}}
		spec["containers"].([]any)[0].(M)["volumeMounts"] = []any{M{"name": "telemetry", "mountPath": "/etc/telemetry", "readOnly": true}}
	})
	f.inspect(t, "REBASELINE_CONFLICT")
	// A legacy main-only baseline recorded two different values. Reversing
	// both to build-42 must not silently accept an unproven old init pin.
	f.app.Versions = append(f.app.Versions, v.Artifact{Version: "v3", Image: "shop:v1", Replicas: 2})
	f.app.Rebaseline.Pins["v3"] = "build-43"
	f.rollout("5", "shop:v1", "build-43")
	_, err := k.InspectRebaseline(t.Context(), f.app, mainOnly, "v3")
	assertCode(t, err, "REBASELINE_CONFLICT")
	image := "shop@sha256:" + strings.Repeat("a", 64)
	f.app.Versions[1].Image = image
	f.rollout("6", image, "build-42")
	if _, err := k.InspectRebaseline(t.Context(), f.app, f.old, "v2"); err == nil {
		t.Fatal("accepted a simultaneous main image change")
	}
}

func TestSharedPinAdoptionChecksTemplateIndependentlyOfPods(t *testing.T) {
	f := newLoaderFixture(t, "shop:v1", "v1", "v2", "fetch")
	f.app.Rebaseline.Pins = nil
	k := &Kubernetes{Client: f.client, DB: f.db}
	f.editLoader(func(spec M) {
		unrelated := M{"name": "setup", "image": "shop:setup", "env": []any{M{"name": "OTHER", "value": "v2"}}}
		spec["initContainers"] = append([]any{unrelated}, spec["initContainers"].([]any)...)
	})
	if _, err := k.InspectAdoption(t.Context(), f.app, "v2"); err != nil {
		t.Fatal("unrelated init container before the named loader", err)
	}
	dep := f.get("deployments", "blue")
	spec := dep["spec"].(M)["template"].(M)["spec"].(M)
	spec["initContainers"].([]any)[1].(M)["env"].([]any)[0].(M)["value"] = "v1"
	f.put("deployments", "blue", dep)
	if _, err := k.InspectAdoption(t.Context(), f.app, "v2"); err == nil {
		t.Fatal("adopted a stale template despite matching Pod pins")
	}
}

func TestRebaselineSharedPinChecksEachAdmittedPod(t *testing.T) {
	f := newLoaderFixture(t, "shop:v1", "build-41", "build-42", "fetch")
	k := &Kubernetes{Client: f.client, DB: f.db}
	ctx := t.Context()
	ref := f.inspect(t, "").Proposed
	adopted, err := k.InspectAdoption(ctx, f.app, "v2")
	if err != nil || adopted.InitContainer != "fetch" || adopted.VersionEnv != "ARTIFACT" || adopted.VersionPin != "build-42" {
		t.Fatal("first adoption did not bind the shared artifact", adopted, err)
	}
	app := f.app
	app.Rebaseline = nil
	if err := k.CheckStable(ctx, app, adopted); err != nil {
		t.Fatal(err)
	}
	other := M{"name": "extra", "image": "shop:extra", "env": []any{M{"name": "ARTIFACT", "value": "build-42"}}}
	for _, tc := range []struct {
		name   string
		change func(spec, loader, status M)
	}{
		{"missing init", func(s, l, st M) { delete(s, "initContainers") }},
		{"duplicate init", func(s, l, st M) { s["initContainers"] = []any{l, l} }},
		{"duplicate app", func(s, l, st M) { s["containers"] = append(s["containers"].([]any), s["containers"].([]any)[0]) }},
		{"undeclared init pin", func(s, l, st M) { s["initContainers"] = []any{l, other} }},
		{"undeclared sidecar pin", func(s, l, st M) { s["containers"] = append(s["containers"].([]any), other) }},
		{"different image", func(s, l, st M) { l["image"] = "shop:replacement" }},
		{"restartable init", func(s, l, st M) { l["restartPolicy"] = "Always" }},
		{"missing pin", func(s, l, st M) { delete(l, "env") }},
		{"old pin", func(s, l, st M) { l["env"].([]any)[0].(M)["value"] = "build-41" }},
		{"duplicate pin", func(s, l, st M) { l["env"] = append(l["env"].([]any), l["env"].([]any)[0]) }},
		{"indirect pin", func(s, l, st M) {
			l["env"] = []any{M{"name": "ARTIFACT", "valueFrom": M{"configMapKeyRef": M{"name": "pins", "key": "version"}}}}
		}},
		{"missing status", func(s, l, st M) { delete(st, "initContainerStatuses") }},
		{"unknown tagged init image", func(s, l, st M) { delete(st["initContainerStatuses"].([]any)[0].(M), "imageID") }},
		{"mixed tagged init images", func(s, l, st M) { st["initContainerStatuses"].([]any)[0].(M)["imageID"] = "sha256:different" }},
		{"duplicate status", func(s, l, st M) {
			st["initContainerStatuses"] = append(st["initContainerStatuses"].([]any), st["initContainerStatuses"].([]any)[0])
		}},
		{"running", func(s, l, st M) { st["initContainerStatuses"].([]any)[0].(M)["state"] = M{"running": M{}} }},
		{"missing exit code", func(s, l, st M) { st["initContainerStatuses"].([]any)[0].(M)["state"] = M{"terminated": M{}} }},
		{"failed", func(s, l, st M) {
			st["initContainerStatuses"].([]any)[0].(M)["state"] = M{"terminated": M{"exitCode": int64(1)}}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			original := f.get("pods", "2")
			defer f.put("pods", "2", original)
			pod := f.get("pods", "2")
			spec := pod["spec"].(M)
			tc.change(spec, spec["initContainers"].([]any)[0].(M), pod["status"].(M))
			f.put("pods", "2", pod)
			if _, err := k.InspectAdoption(ctx, f.app, "v2"); err == nil {
				t.Error("first adoption accepted an unproven backend")
			}
			if _, err := k.InspectRebaseline(ctx, f.app, f.old, "v2"); err == nil {
				t.Error("preview accepted an unproven backend")
			}
			assertCode(t, k.CheckStable(ctx, app, ref), "RESOURCE_DRIFT")
			assertCode(t, k.CheckStable(ctx, app, adopted), "RESOURCE_DRIFT")
		})
	}
}
