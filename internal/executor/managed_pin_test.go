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

func TestManagedPinAdoptionSingleAndShared(t *testing.T) {
	ctx := t.Context()
	for _, initName := range []string{"", "fetch"} {
		name := "single"
		if initName != "" {
			name = "shared"
		}
		t.Run(name, func(t *testing.T) {
			f := newLoaderFixture(t, "shop:v1", "build-41", "build-42", initName)
			f.rollout("1", "shop:v1", "build-41")
			f.app.Rebaseline = &v.RebaselinePolicy{
				Managed:       true,
				VersionEnv:    "ARTIFACT",
				InitContainer: initName,
				Pins:          map[string]string{"v1": "build-41", "v2": "build-42"},
			}
			k := &Kubernetes{Client: f.client, DB: f.db}
			ref, err := k.InspectAdoption(ctx, f.app, "v1")
			if err != nil {
				t.Fatalf("InspectAdoption failed: %v", err)
			}
			if ref.VersionEnv != "ARTIFACT" || ref.VersionPin != "build-41" || ref.InitContainer != initName {
				t.Fatalf("adopted ref missing pin fields: %+v", ref)
			}

			// Mismatched Deployment pin fails adoption with ARTIFACT_MISMATCH.
			_, err = k.InspectAdoption(ctx, f.app, "v2")
			assertCode(t, err, "ARTIFACT_MISMATCH")

			// Mismatched Pod pin fails adoption with RESOURCE_DRIFT.
			pod := f.get("pods", "2")
			podContainer(&obj{Object: pod}, "gateway", "spec", "containers")["env"] = []any{M{"name": "ARTIFACT", "value": "build-40"}}
			f.put("pods", "2", pod)
			_, err = k.InspectAdoption(ctx, f.app, "v1")
			assertCode(t, err, "RESOURCE_DRIFT")

			// Undeclared 3rd container declaring ARTIFACT on Deployment fails adoption with AMBIGUOUS_VERSION.
			f.rollout("1", "shop:v1", "build-41")
			dep := f.get("deployments", "blue")
			spec := dep["spec"].(M)["template"].(M)["spec"].(M)
			spec["containers"] = append(spec["containers"].([]any), M{"name": "sidecar", "image": "shop:side", "env": []any{M{"name": "ARTIFACT", "value": "build-41"}}})
			f.put("deployments", "blue", dep)
			_, err = k.InspectAdoption(ctx, f.app, "v1")
			assertCode(t, err, "AMBIGUOUS_VERSION")

			// After adoption, removing spec.rebaseline MUST still catch an undeclared 3rd container
			// declaring ARTIFACT on a serving Pod in both CheckStable and ObserveStable!
			f.rollout("1", "shop:v1", "build-41")
			adopted, err := k.InspectAdoption(ctx, f.app, "v1")
			if err != nil {
				t.Fatal(err)
			}
			for _, b := range adopted.Adopted.Resources {
				state := v.BindingState{UID: b.UID}
				if b.Resource.Kind == "Service" {
					state.Original = &v.OriginalBackend{DeploymentUID: "dep", SelectorDigest: adopted.Adopted.SelectorDigestFor(b.Resource.Name)}
				}
				f.db.seedBinding(f.app.Target, b.Resource, state)
			}
			appNoPolicy := f.app
			appNoPolicy.Rebaseline = nil
			if err := k.CheckStable(ctx, appNoPolicy, adopted); err != nil {
				t.Fatalf("CheckStable on clean adopted baseline without policy failed: %v", err)
			}
			driftedPod := f.get("pods", "2")
			pSpec := driftedPod["spec"].(M)
			pSpec["containers"] = append(pSpec["containers"].([]any), M{"name": "rogue", "image": "shop:side", "env": []any{M{"name": "ARTIFACT", "value": "build-41"}}})
			f.put("pods", "2", driftedPod)
			assertCode(t, k.CheckStable(ctx, appNoPolicy, adopted), "RESOURCE_DRIFT")
			view, err := k.ObserveStable(ctx, appNoPolicy, adopted)
			if err != nil || view.Status != "Drifted" || view.Health != "Unhealthy" || view.ObservedVersion != "" ||
				!slices.ContainsFunc(view.Differences, func(d v.Difference) bool { return d.Field == "runningVersionPin" }) {
				t.Fatalf("ObserveStable missed undeclared 3rd container on adopted Pod after policy removal: %+v err=%v", view, err)
			}
		})
	}
}

func TestManagedPinDeployUpdatesOnlyLiteralPinAndFailsClosed(t *testing.T) {
	ctx := t.Context()
	for _, initName := range []string{"", "fetch"} {
		mode := "single"
		if initName != "" {
			mode = "shared"
		}
		t.Run(mode, func(t *testing.T) {
			f := newLoaderFixture(t, "shop:v1", "build-41", "build-42", initName)
			f.rollout("1", "shop:v1", "build-41")
			f.app.Rebaseline = &v.RebaselinePolicy{
				Managed:       true,
				VersionEnv:    "ARTIFACT",
				InitContainer: initName,
				Pins:          map[string]string{"v1": "build-41", "v2": "build-42"},
			}
			k := &Kubernetes{Client: f.client, DB: f.db}
			stable, err := k.InspectAdoption(ctx, f.app, "v1")
			if err != nil {
				t.Fatal(err)
			}
			for _, b := range stable.Adopted.Resources {
				state := v.BindingState{UID: b.UID}
				if b.Resource.Kind == "Service" {
					state.Original = &v.OriginalBackend{DeploymentUID: "dep", SelectorDigest: stable.Adopted.SelectorDigestFor(b.Resource.Name)}
				}
				f.db.seedBinding(f.app.Target, b.Resource, state)
			}
			reps := 2
			act := v.Action{
				Type: "deploy", Name: "green", Container: "gateway", Image: "shop:v1", Replicas: &reps,
				Track: "green", Port: 8080, VersionEnv: "ARTIFACT", VersionPin: "build-42", InitContainer: initName,
			}
			cand := v.VersionRef{
				Version: "v2", Image: "shop:v1", Replicas: 2, Slot: f.app.Slots[1],
				VersionEnv: "ARTIFACT", VersionPin: "build-42", InitContainer: initName,
			}
			rel := &v.ReleaseRecord{Stable: &stable, Candidate: cand}

			// Standalone task (Release == nil) MUST be rejected!
			standalone := &Task{Target: f.app.Target, Action: act, Op: v.Operation{ID: "op-standalone"}}
			assertCode(t, k.Prepare(ctx, standalone), "INVALID_PLAN")

			// Valid first release clones adopted blue and records before->after pin in Change!
			task := &Task{ApplicationContainer: "gateway", Target: f.app.Target, Release: rel, Action: act, Op: v.Operation{ID: "op-deploy-green", State: v.Started}}
			if err := k.Prepare(ctx, task); err != nil {
				t.Fatalf("Prepare green failed: %v", err)
			}
			ch := task.Op.Change
			if ch == nil || !ch.Created || !v.JSONEqual(ch.Before["versionPin"], M{"env": "ARTIFACT", "value": "build-41"}) || !v.JSONEqual(ch.After["versionPin"], M{"env": "ARTIFACT", "value": "build-42"}) {
				t.Fatalf("unexpected change pin pair: before=%+v after=%+v", ch.Before, ch.After)
			}
			if initName != "" {
				if !v.JSONEqual(ch.Before["initVersionPin"], M{"container": initName, "env": "ARTIFACT", "value": "build-41"}) ||
					!v.JSONEqual(ch.After["initVersionPin"], M{"container": initName, "env": "ARTIFACT", "value": "build-42"}) {
					t.Fatalf("unexpected initVersionPin pair: before=%+v after=%+v", ch.Before, ch.After)
				}
			}

			// Execute creates green with build-42 and preserves OTHER env untouched!
			k.Execute(ctx, task, false)
			if task.Op.State != v.Succeeded {
				t.Fatalf("Execute green failed: %+v", task.Op)
			}
			green := &obj{Object: f.get("deployments", "green")}
			mainEnv := at[[]any](container(green, "gateway", true), "env")
			if len(mainEnv) != 2 || c.As[M](mainEnv[0])["value"] != "build-42" || c.As[M](mainEnv[1])["name"] != "OTHER" || c.As[M](mainEnv[1])["value"] != "never-export-this" {
				t.Fatalf("deploy corrupted main container env: %+v", mainEnv)
			}
			if initName != "" {
				initCt := podContainer(green, initName, "spec", "template", "spec", "initContainers")
				if c.As[M](at[[]any](initCt, "env")[0])["value"] != "build-42" {
					t.Fatalf("deploy did not update initContainer pin: %+v", initCt)
				}
			}

			// Fail-closed mutations on existing slot green before patching to build-43.
			for _, tc := range []struct {
				name, code string
				mutate     func(spec M)
			}{
				{"missing main env", "ARTIFACT_MISMATCH", func(s M) { delete(s["containers"].([]any)[0].(M), "env") }},
				{"duplicate main env", "AMBIGUOUS_VERSION", func(s M) {
					ct := s["containers"].([]any)[0].(M)
					ct["env"] = append(ct["env"].([]any), M{"name": "ARTIFACT", "value": "build-42"})
				}},
				{"valueFrom main env", "ARTIFACT_MISMATCH", func(s M) {
					s["containers"].([]any)[0].(M)["env"] = []any{M{"name": "ARTIFACT", "valueFrom": M{"configMapKeyRef": M{"name": "cm", "key": "v"}}}}
				}},
				{"undeclared sidecar env", "AMBIGUOUS_VERSION", func(s M) {
					s["containers"] = append(s["containers"].([]any), M{"name": "sidecar", "image": "shop:side", "env": []any{M{"name": "ARTIFACT", "value": "build-42"}}})
				}},
				{"undeclared init env", "AMBIGUOUS_VERSION", func(s M) {
					inits := at[[]any](s, "initContainers")
					s["initContainers"] = append(inits, M{"name": "extra-init", "image": "shop:extra", "env": []any{M{"name": "ARTIFACT", "value": "build-42"}}})
				}},
				{"undeclared ephemeral env", "AMBIGUOUS_VERSION", func(s M) {
					s["ephemeralContainers"] = []any{M{"name": "dbg", "image": "shop:dbg", "env": []any{M{"name": "ARTIFACT", "value": "build-42"}}}}
				}},
			} {
				t.Run(tc.name, func(t *testing.T) {
					saved := f.get("deployments", "green")
					defer f.put("deployments", "green", saved)
					mut := f.get("deployments", "green")
					tc.mutate(mut["spec"].(M)["template"].(M)["spec"].(M))
					f.put("deployments", "green", mut)
					act3 := act
					act3.VersionPin = "build-43"
					t3 := &Task{ApplicationContainer: "gateway", Target: f.app.Target, Release: rel, Action: act3, Op: v.Operation{ID: "op-bad"}}
					assertCode(t, k.Prepare(ctx, t3), tc.code)
				})
			}

			if initName != "" {
				for _, tc := range []struct {
					name, code string
					mutate     func(spec M)
				}{
					{"missing initContainer", "ARTIFACT_MISMATCH", func(s M) { delete(s, "initContainers") }},
					{"restartPolicy Always", "ARTIFACT_MISMATCH", func(s M) { s["initContainers"].([]any)[0].(M)["restartPolicy"] = "Always" }},
					{"missing init env", "ARTIFACT_MISMATCH", func(s M) { delete(s["initContainers"].([]any)[0].(M), "env") }},
					{"duplicate init env", "AMBIGUOUS_VERSION", func(s M) {
						ic := s["initContainers"].([]any)[0].(M)
						ic["env"] = append(ic["env"].([]any), M{"name": "ARTIFACT", "value": "build-42"})
					}},
					{"valueFrom init env", "ARTIFACT_MISMATCH", func(s M) {
						s["initContainers"].([]any)[0].(M)["env"] = []any{M{"name": "ARTIFACT", "valueFrom": M{"configMapKeyRef": M{"name": "cm", "key": "v"}}}}
					}},
				} {
					t.Run(tc.name, func(t *testing.T) {
						saved := f.get("deployments", "green")
						defer f.put("deployments", "green", saved)
						mut := f.get("deployments", "green")
						tc.mutate(mut["spec"].(M)["template"].(M)["spec"].(M))
						f.put("deployments", "green", mut)
						act3 := act
						act3.VersionPin = "build-43"
						t3 := &Task{ApplicationContainer: "gateway", Target: f.app.Target, Release: rel, Action: act3, Op: v.Operation{ID: "op-bad-init"}}
						assertCode(t, k.Prepare(ctx, t3), tc.code)
					})
				}
			}
		})
	}
}

func TestManagedPinPromotedSlotPatrolDriftAndColdScaleVerify(t *testing.T) {
	ctx := t.Context()
	for _, initName := range []string{"", "fetch"} {
		mode := "single"
		if initName != "" {
			mode = "shared"
		}
		t.Run(mode, func(t *testing.T) {
			f := newLoaderFixture(t, "shop:v1", "build-41", "build-42", initName)
			k := &Kubernetes{Client: f.client, DB: f.db}
			// Simulate promoted non-adopted slot green (Adopted == nil).
			sel := M{appLabel: "orders", trackLabel: "green"}
			podLabels := M{appLabel: "orders", trackLabel: "green", instanceLabel: "green"}
			ct := M{
				"name": "gateway", "image": "shop:v1",
				"ports": []any{M{"name": "http", "containerPort": int64(8080), "protocol": "TCP"}},
				"env":   []any{M{"name": "ARTIFACT", "value": "build-42"}},
			}
			spec := M{"containers": []any{ct}}
			if initName != "" {
				spec["initContainers"] = []any{M{"name": initName, "image": "shop:fetch", "env": []any{M{"name": "ARTIFACT", "value": "build-42"}}}}
			}
			f.put("deployments", "green", M{
				"apiVersion": "apps/v1", "kind": "Deployment",
				"metadata": M{"name": "green", "namespace": "shop", "uid": "uid-green", "generation": int64(2), "resourceVersion": "1", "labels": M{appLabel: "orders"}},
				"spec":     M{"replicas": int64(2), "selector": M{"matchLabels": podLabels}, "template": M{"metadata": M{"labels": podLabels}, "spec": spec}},
				"status":   M{"observedGeneration": int64(2), "replicas": int64(2), "updatedReplicas": int64(2), "availableReplicas": int64(2)},
			})
			f.db.seedBinding(f.app.Target, res("Deployment", "green"), v.BindingState{UID: "uid-green"})
			f.put("replicasets", "rs-green", makeRS("shop", "rs-green", "rs-uid-green", "green", "uid-green"))
			var eps []any
			for _, n := range []string{"g1", "g2"} {
				ip := "10.2.0." + n[1:]
				pod := makePod("shop", n, "pod-"+n, "rs-green", "rs-uid-green", "node-"+n[1:], podLabels, true)
				pod["spec"].(M)["containers"] = []any{ct}
				setReadyContainerStatuses(pod)
				if initName != "" {
					pod["spec"].(M)["initContainers"] = spec["initContainers"]
					pod["status"].(M)["initContainerStatuses"] = []any{M{"name": initName, "image": "shop:fetch", "imageID": "sha256:fetch", "state": M{"terminated": M{"exitCode": int64(0)}}}}
				}
				pod["status"].(M)["podIP"] = ip
				f.put("pods", n, pod)
				eps = append(eps, M{"conditions": M{"ready": true}, "addresses": []any{ip}, "targetRef": M{"kind": "Pod", "name": n, "uid": "pod-" + n}})
			}
			for _, svcName := range f.app.ServiceNames() {
				svc := f.get("services", svcName)
				svc["spec"].(M)["selector"] = sel
				f.put("services", svcName, svc)
				ep := f.get("endpointslices", svcName)
				ep["endpoints"] = eps
				f.put("endpointslices", svcName, ep)
			}

			promoted := v.VersionRef{
				Version: "v2", Image: "shop:v1", Replicas: 2, Slot: f.app.Slots[1], RunID: "run-v2",
				VersionEnv: "ARTIFACT", VersionPin: "build-42", InitContainer: initName,
			}
			// Remove Rebaseline policy from app to verify patrol STILL checks confirmed ref pin!
			appNoPolicy := f.app
			appNoPolicy.Rebaseline = nil

			if err := k.CheckStable(ctx, appNoPolicy, promoted); err != nil {
				t.Fatalf("CheckStable on healthy promoted slot failed: %v", err)
			}
			view, err := k.ObserveStable(ctx, appNoPolicy, promoted)
			if err != nil || view.Status != "Healthy" || view.ObservedVersion != "v2" || len(view.Differences) != 0 {
				t.Fatalf("ObserveStable healthy mismatch: %+v err=%v", view, err)
			}

			// Pod-only drift (e.g. admission webhook) on promoted slot (Adopted == nil).
			origPod := f.get("pods", "g2")
			driftedPod := f.get("pods", "g2")
			podContainer(&obj{Object: driftedPod}, "gateway", "spec", "containers")["env"] = []any{M{"name": "ARTIFACT", "value": "secret-private-pin"}}
			f.put("pods", "g2", driftedPod)
			assertCode(t, k.CheckStable(ctx, appNoPolicy, promoted), "RESOURCE_DRIFT")
			view, err = k.ObserveStable(ctx, appNoPolicy, promoted)
			if err != nil || view.Status != "Drifted" || view.Health != "Unhealthy" || view.ObservedVersion != "" ||
				!slices.ContainsFunc(view.Differences, func(d v.Difference) bool { return d.Field == "runningVersionPin" && !d.Repairable }) {
				t.Fatalf("ObserveStable missed Pod pin drift on promoted slot: %+v err=%v", view, err)
			}
			if raw, _ := json.Marshal(view); strings.Contains(string(raw), "secret-private-pin") {
				t.Fatalf("unexpected live pin leaked into ObserveStable: %s", raw)
			}
			f.put("pods", "g2", origPod)

			// Shared initContainer non-zero exitCode on promoted slot.
			if initName != "" {
				badInit := f.get("pods", "g2")
				badInit["status"].(M)["initContainerStatuses"].([]any)[0].(M)["state"] = M{"terminated": M{"exitCode": int64(1)}}
				f.put("pods", "g2", badInit)
				assertCode(t, k.CheckStable(ctx, appNoPolicy, promoted), "RESOURCE_DRIFT")
				f.put("pods", "g2", origPod)
			}

			// Deployment pin drift on promoted slot (Adopted == nil).
			origDep := f.get("deployments", "green")
			driftedDep := f.get("deployments", "green")
			container(&obj{Object: driftedDep}, "gateway", true)["env"] = []any{M{"name": "ARTIFACT", "value": "secret-dep-pin"}}
			f.put("deployments", "green", driftedDep)
			assertCode(t, k.CheckStable(ctx, appNoPolicy, promoted), "RESOURCE_DRIFT")
			view, err = k.ObserveStable(ctx, appNoPolicy, promoted)
			if err != nil || view.Status != "Drifted" || view.ObservedVersion != "" ||
				!slices.ContainsFunc(view.Differences, func(d v.Difference) bool { return d.Field == "versionPin" }) {
				t.Fatalf("ObserveStable missed Deployment pin drift on promoted slot: %+v err=%v", view, err)
			}
			if raw, _ := json.Marshal(view); strings.Contains(string(raw), "secret-dep-pin") {
				t.Fatalf("unexpected Deployment pin leaked into ObserveStable: %s", raw)
			}

			// Move both protected Services back to blue, then test a cold
			// rollback to green. Only the pin differs between the two attempts.
			f.rollout("3", "shop:v1", "build-41")
			driftedDep["spec"].(M)["replicas"], origDep["spec"].(M)["replicas"] = int64(0), int64(0)
			f.put("deployments", "green", driftedDep)
			coldTask := &Task{
				ApplicationContainer: "gateway", Target: f.app.Target, InRestore: true,
				Protect:  &v.Availability{Services: f.app.ServiceNames(), MinReady: f.app.MinReady},
				Release:  &v.ReleaseRecord{Stable: &promoted},
				Expected: &v.Run{Plan: v.Plan{Steps: []v.Step{{ID: "candidate", Action: workflow.StableActions(f.app, promoted)[0]}}}},
				Action:   v.Action{Type: "scale", Name: "green", Replicas: new(2)},
				Op:       v.Operation{ID: "op-cold"},
			}
			assertCode(t, k.Prepare(ctx, coldTask), "RESOURCE_DRIFT")
			f.put("deployments", "green", origDep)
			if err := k.Prepare(ctx, coldTask); err != nil {
				t.Fatalf("cold-rollback scale rejected clean pin Deployment: %v", err)
			}
		})
	}
}
