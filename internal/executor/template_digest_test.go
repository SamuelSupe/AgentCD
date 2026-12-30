package executor

import (
	"encoding/json"
	"strings"
	"testing"

	v "agentcd/api/v1alpha1"
	c "agentcd/internal/contract"
	"agentcd/internal/workflow"
)

func computeReviewed(t *testing.T, f *rebaselineFixture, versionEnv string) string {
	t.Helper()
	dep := f.get("deployments", "blue")
	_, rev, _, err := workflow.SplitDeploymentTemplate(dep["spec"].(M), f.app.Container, versionEnv)
	if err != nil {
		t.Fatal(err)
	}
	return rev
}

func (f *rebaselineFixture) setMinReady(n int64) {
	dep := f.get("deployments", "blue")
	dep["spec"].(M)["minReadySeconds"] = n
	f.put("deployments", "blue", dep)
}

func TestReconcileTemplateReviewedDigestIssue10Cases(t *testing.T) {
	cases := []struct {
		name      string
		telemetry bool
		edit      func(f *rebaselineFixture)
	}{
		{
			name: "minReadySeconds=15",
			edit: func(f *rebaselineFixture) {
				f.setMinReady(15)
			},
		},
		{
			name: "literal env EXAMPLE_FORMAT=v2",
			edit: func(f *rebaselineFixture) {
				f.editLoader(func(spec M) {
					ct := spec["containers"].([]any)[0].(M)
					ct["env"] = append(ct["env"].([]any), M{"name": "EXAMPLE_FORMAT", "value": "v2"})
				})
			},
		},
		{
			name: "bounded emptyDir 256Mi at /work/scratch",
			edit: func(f *rebaselineFixture) {
				f.editLoader(func(spec M) {
					spec["volumes"] = []any{M{"name": "scratch", "emptyDir": M{"sizeLimit": "256Mi"}}}
					ct := spec["containers"].([]any)[0].(M)
					ct["volumeMounts"] = []any{M{"name": "scratch", "mountPath": "/work/scratch"}}
				})
			},
		},
		{
			name:      "all #10 fields combined plus telemetry",
			telemetry: true,
			edit: func(f *rebaselineFixture) {
				f.setMinReady(15)
				f.editLoader(func(spec M) {
					spec["terminationGracePeriodSeconds"] = int64(60)
					spec["volumes"] = []any{
						M{"name": "telemetry", "secret": M{"secretName": "fixture-telemetry", "defaultMode": int64(0644)}},
						M{"name": "scratch", "emptyDir": M{"sizeLimit": "256Mi"}},
					}
					ct := spec["containers"].([]any)[0].(M)
					ct["env"] = append(ct["env"].([]any), M{"name": "EXAMPLE_FORMAT", "value": "v2"})
					ct["resources"] = M{
						"requests": M{"cpu": "250m", "memory": "256Mi"},
						"limits":   M{"cpu": "500m", "memory": "512Mi"},
					}
					ct["readinessProbe"] = M{"httpGet": M{"path": "/ready", "port": int64(8080)}, "successThreshold": int64(2)}
					ct["volumeMounts"] = []any{
						M{"name": "telemetry", "mountPath": "/etc/telemetry", "readOnly": true},
						M{"name": "scratch", "mountPath": "/work/scratch"},
					}
				})
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newRebaselineFixture(t, "shop:v1", "v1", "v2")
			if f.old.Adopted == nil || len(f.old.Adopted.CoreDigest) != 64 {
				t.Fatalf("adoption did not record CoreDigest: %+v", f.old.Adopted)
			}
			f.rollout("2", "shop:v1", "v1")
			if tc.telemetry {
				f.put("secrets", "fixture-telemetry", M{
					"apiVersion": "v1", "kind": "Secret",
					"metadata":  M{"name": "fixture-telemetry", "namespace": "shop", "uid": "secret-1", "resourceVersion": "1"},
					"immutable": true,
					"data":      M{"private-key": "do-not-leak"},
				})
			}
			tc.edit(f)

			reviewed := computeReviewed(t, f, "")
			f.app.TemplateReconciliation = &v.TemplatePolicy{ReviewedDigest: reviewed}
			if tc.telemetry {
				f.app.TemplateReconciliation.Telemetry = &v.TelemetryMount{
					VolumeName: "telemetry", SecretName: "fixture-telemetry", MountPath: "/etc/telemetry",
				}
			}

			out := f.reconcile(t, "v1", "")
			if out.Proposed.Template == nil || out.Proposed.Template.ReviewedDigest != reviewed ||
				out.Proposed.Template.Policy.ReviewedDigest != reviewed || out.Proposed.Template.HasExecStartupProbe {
				t.Fatalf("unexpected template binding: %+v", out.Proposed.Template)
			}
			if out.TemplateChange == nil || out.TemplateChange.PreviousDigest == out.TemplateChange.ProposedDigest {
				t.Fatalf("unexpected TemplateChange: %+v", out.TemplateChange)
			}
			raw, _ := json.Marshal(out)
			if strings.Contains(string(raw), "never-export-this") || strings.Contains(string(raw), "EXAMPLE_FORMAT") ||
				strings.Contains(string(raw), "do-not-leak") {
				t.Fatalf("observation leaked env value or secret: %s", raw)
			}

			// Post-confirmation verification persists even if policy is removed.
			k := &Kubernetes{Client: f.client, DB: f.db}
			f.app.TemplateReconciliation = nil
			if err := k.CheckStable(t.Context(), f.app, out.Proposed); err != nil {
				t.Fatalf("CheckStable failed: %v", err)
			}
			view, err := k.ObserveStable(t.Context(), f.app, out.Proposed)
			if err != nil || view.Status != "Healthy" || view.ObservedVersion != "v1" {
				t.Fatalf("ObserveStable failed: %+v err=%v", view, err)
			}

			// Pod-only drift (e.g. mutating webhook adds literal env on one Pod) MUST fail closed!
			pod := f.get("pods", "1")
			ctr := pod["spec"].(M)["containers"].([]any)[0].(M)
			ctr["env"] = append(ctr["env"].([]any), M{"name": "POD_ONLY_DRIFT", "value": "sneaky"})
			f.put("pods", "1", pod)
			assertCode(t, k.CheckStable(t.Context(), f.app, out.Proposed), "RESOURCE_DRIFT")
			driftedView, err := k.ObserveStable(t.Context(), f.app, out.Proposed)
			if err != nil || driftedView.Status != "Drifted" || driftedView.ObservedVersion != "" {
				t.Fatalf("expected Pod-only drift with withheld version, got %+v err=%v", driftedView, err)
			}
		})
	}
}

func TestReconcileTemplateReviewedDigestRejectsUnsafeAndCoreEdits(t *testing.T) {
	const secretVal = "TOP_SECRET_NEVER_LEAK_42"

	cases := []struct {
		name      string
		telemetry bool
		edit      func(f *rebaselineFixture)
	}{
		{
			name: "unbounded emptyDir",
			edit: func(f *rebaselineFixture) {
				f.editLoader(func(spec M) {
					spec["volumes"] = []any{M{"name": "scratch", "emptyDir": M{}}}
					spec["containers"].([]any)[0].(M)["volumeMounts"] = []any{M{"name": "scratch", "mountPath": "/work/scratch"}}
				})
			},
		},
		{
			name: "emptyDir subPath",
			edit: func(f *rebaselineFixture) {
				f.editLoader(func(spec M) {
					spec["volumes"] = []any{M{"name": "scratch", "emptyDir": M{"sizeLimit": "256Mi"}}}
					spec["containers"].([]any)[0].(M)["volumeMounts"] = []any{M{"name": "scratch", "mountPath": "/work/scratch", "subPath": "sub"}}
				})
			},
		},
		{
			name:      "emptyDir overlapping telemetry mount",
			telemetry: true,
			edit: func(f *rebaselineFixture) {
				f.editLoader(func(spec M) {
					spec["volumes"] = []any{
						M{"name": "telemetry", "secret": M{"secretName": "fixture-telemetry", "defaultMode": int64(0644)}},
						M{"name": "scratch", "emptyDir": M{"sizeLimit": "256Mi"}},
					}
					spec["containers"].([]any)[0].(M)["volumeMounts"] = []any{
						M{"name": "telemetry", "mountPath": "/etc/telemetry", "readOnly": true},
						M{"name": "scratch", "mountPath": "/etc/telemetry/scratch"},
					}
				})
			},
		},
		{
			name: "valueFrom env added",
			edit: func(f *rebaselineFixture) {
				f.editLoader(func(spec M) {
					ct := spec["containers"].([]any)[0].(M)
					ct["env"] = append(ct["env"].([]any), M{"name": "FROM_SEC", "valueFrom": M{"secretKeyRef": M{"name": "s", "key": "k"}}})
				})
			},
		},
		{
			name: "secret-looking env literal",
			edit: func(f *rebaselineFixture) {
				f.editLoader(func(spec M) {
					ct := spec["containers"].([]any)[0].(M)
					ct["env"] = append(ct["env"].([]any), M{"name": "API_KEY", "value": secretVal})
				})
			},
		},
		{
			name: "core field serviceAccountName changed",
			edit: func(f *rebaselineFixture) {
				f.editLoader(func(spec M) {
					spec["serviceAccountName"] = "privileged-sa"
				})
			},
		},
		{
			name: "core field command changed",
			edit: func(f *rebaselineFixture) {
				f.editLoader(func(spec M) {
					spec["containers"].([]any)[0].(M)["command"] = []any{"/bin/sh", "-c", secretVal}
				})
			},
		},
		{
			name: "core field sidecar added",
			edit: func(f *rebaselineFixture) {
				f.editLoader(func(spec M) {
					spec["containers"] = append(spec["containers"].([]any), M{"name": "sidecar", "image": "sidecar:v1"})
				})
			},
		},
		{
			name: "core field exec startupProbe invalid without leak",
			edit: func(f *rebaselineFixture) {
				f.editLoader(func(spec M) {
					spec["containers"].([]any)[0].(M)["startupProbe"] = M{
						"exec":             M{"command": []any{"/app/check", secretVal}},
						"successThreshold": int64(2),
					}
				})
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newRebaselineFixture(t, "shop:v1", "v1", "v2")
			f.rollout("2", "shop:v1", "v1")
			if tc.telemetry {
				f.put("secrets", "fixture-telemetry", M{
					"apiVersion": "v1", "kind": "Secret",
					"metadata":  M{"name": "fixture-telemetry", "namespace": "shop", "uid": "secret-1", "resourceVersion": "1"},
					"immutable": true,
					"data":      M{"k": "v"},
				})
			}
			tc.edit(f)

			dep := f.get("deployments", "blue")
			rev, _, _, err := workflow.SplitDeploymentTemplate(dep["spec"].(M), f.app.Container, "")
			if err != nil {
				// Invalid reviewed input -> even with any syntactically valid digest, reconcile MUST fail closed without leaking.
				rev = "sha256:" + v.Hash("anything")
			} else {
				_, rev, _, _ = workflow.SplitDeploymentTemplate(dep["spec"].(M), f.app.Container, "")
			}
			f.app.TemplateReconciliation = &v.TemplatePolicy{ReviewedDigest: rev}
			if tc.telemetry {
				f.app.TemplateReconciliation.Telemetry = &v.TelemetryMount{
					VolumeName: "telemetry", SecretName: "fixture-telemetry", MountPath: "/etc/telemetry",
				}
			}
			k := &Kubernetes{Client: f.client, DB: f.db}
			out, rerr := k.InspectTemplateReconciliation(t.Context(), f.app, f.old, "v1")
			assertCode(t, rerr, "TEMPLATE_CONFLICT")
			if len(out.Differences) != 0 || strings.Contains(rerr.Error(), secretVal) {
				t.Fatalf("unsafe case %q leaked details: err=%v diffs=%v", tc.name, rerr, out.Differences)
			}
		})
	}

	// Legacy adoption without CoreDigest that already drifted MUST fail closed!
	f := newRebaselineFixture(t, "shop:v1", "v1", "v2")
	f.old.Adopted.CoreDigest = ""
	f.rollout("2", "shop:v1", "v1")
	f.setMinReady(15)
	f.app.TemplateReconciliation = &v.TemplatePolicy{ReviewedDigest: computeReviewed(t, f, "")}
	f.reconcile(t, "v1", "TEMPLATE_CONFLICT")
}

func TestReconcileTemplateReviewedDigestRejectsDeploymentMetadataTampering(t *testing.T) {
	// Deployment revision annotation bump (deployment.kubernetes.io/revision)
	// alongside a benign minReadySeconds edit MUST still succeed.
	fOK := newRebaselineFixture(t, "shop:v1", "v1", "v2")
	fOK.rollout("2", "shop:v1", "v1")
	depOK := fOK.get("deployments", "blue")
	depOK["spec"].(M)["minReadySeconds"] = int64(15)
	depOK["metadata"].(M)["annotations"] = M{"deployment.kubernetes.io/revision": "2"}
	fOK.put("deployments", "blue", depOK)
	fOK.app.TemplateReconciliation = &v.TemplatePolicy{ReviewedDigest: computeReviewed(t, fOK, "")}
	fOK.reconcile(t, "v1", "")

	// Tampering with Deployment metadata labels, annotations, finalizers, or
	// non-controller ownerReferences alongside minReadySeconds=15 MUST fail closed!
	metaCases := []struct {
		name   string
		mutate func(meta M)
	}{
		{"label added", func(meta M) { meta["labels"] = M{"tampered": "yes"} }},
		{"annotation added", func(meta M) { meta["annotations"] = M{"example.com/inject": "true"} }},
		{"finalizer added", func(meta M) { meta["finalizers"] = []any{"example.com/hold"} }},
		{"non-controller ownerReference added", func(meta M) {
			meta["ownerReferences"] = []any{M{"apiVersion": "v1", "kind": "ConfigMap", "name": "cm", "uid": "u1", "controller": false}}
		}},
	}
	for _, tc := range metaCases {
		t.Run(tc.name, func(t *testing.T) {
			f := newRebaselineFixture(t, "shop:v1", "v1", "v2")
			f.rollout("2", "shop:v1", "v1")
			dep := f.get("deployments", "blue")
			dep["spec"].(M)["minReadySeconds"] = int64(15)
			tc.mutate(dep["metadata"].(M))
			f.put("deployments", "blue", dep)
			f.app.TemplateReconciliation = &v.TemplatePolicy{ReviewedDigest: computeReviewed(t, f, "")}
			f.reconcile(t, "v1", "TEMPLATE_CONFLICT")
			k := &Kubernetes{Client: f.client, DB: f.db}
			_, _, reconcilable, err := k.AdoptedCoreDigest(t.Context(), f.app, f.old)
			if err != nil || reconcilable {
				t.Fatalf("expected reconcilable=false for metadata tamper %q, got reconcilable=%v err=%v", tc.name, reconcilable, err)
			}
		})
	}
}

func TestReviewedDigestHTTPStartupProbeEnforcesStartedAndCloneMinReadyInt(t *testing.T) {
	f := newRebaselineFixture(t, "shop:v1", "v1", "v2")
	f.rollout("2", "shop:v1", "v1")
	f.setMinReady(15)
	f.editLoader(func(spec M) {
		ct := spec["containers"].([]any)[0].(M)
		ct["startupProbe"] = M{"httpGet": M{"path": "/health", "port": int64(8080)}}
	})
	reviewed := computeReviewed(t, f, "")
	f.app.TemplateReconciliation = &v.TemplatePolicy{ReviewedDigest: reviewed}
	out := f.reconcile(t, "v1", "")
	if out.Proposed.Template == nil || out.Proposed.Template.HasExecStartupProbe {
		t.Fatalf("expected non-exec startupProbe binding, got %+v", out.Proposed.Template)
	}

	k := &Kubernetes{Client: f.client, DB: f.db}
	// HTTP startupProbe with started=false on a serving Pod MUST fail closed!
	pod1 := f.get("pods", "1")
	pod1["status"].(M)["containerStatuses"].([]any)[0].(M)["started"] = false
	f.put("pods", "1", pod1)
	assertCode(t, k.CheckStable(t.Context(), f.app, out.Proposed), "RESOURCE_DRIFT")

	// started=true (or omitted, matching legacy HTTP startupProbe semantics) passes!
	pod1["status"].(M)["containerStatuses"].([]any)[0].(M)["started"] = true
	f.put("pods", "1", pod1)
	if err := k.CheckStable(t.Context(), f.app, out.Proposed); err != nil {
		t.Fatalf("CheckStable with started=true failed: %v", err)
	}

	// Verify cloneSlot preserves minReadySeconds across int, int32, and int64.
	for _, rawMin := range []any{int(15), int32(15), int64(15)} {
		dep := &obj{Object: f.get("deployments", "blue")}
		dep.Object["spec"].(M)["minReadySeconds"] = rawMin
		svc := &obj{Object: f.get("services", "primary")}
		cloned := cloneSlot(dep, []*obj{svc}, f.app.Target, v.Action{
			Type: "deploy", Name: "green", Track: "green", Container: f.app.Container, Port: 8080,
		})
		got, ok := c.ExactInt(mapAt(cloned, "spec")["minReadySeconds"])
		if !ok || got != 15 {
			t.Fatalf("cloneSlot lost minReadySeconds for type %T: got=%v ok=%v", rawMin, got, ok)
		}
	}
}

func TestReconcileTemplateReviewedDigestIssue12ExecProbeMemoryAndSharedPin(t *testing.T) {
	const execSecretArg = "PRIVATE_PROBE_ARG_777"
	f := newLoaderFixture(t, "shop:v1", "v1", "v2", "fetch")
	// Initial adopted Deployment already has an exec startupProbe; re-adopt with
	// Rebaseline configured before adoption (matching Issue #12 shared pin setup).
	f.rollout("1", "shop:v1", "v1")
	f.editLoader(func(spec M) {
		ct := spec["containers"].([]any)[0].(M)
		ct["startupProbe"] = M{"exec": M{"command": []any{"/app/check", "v1-probe"}}}
		ct["resources"] = M{"requests": M{"memory": "128Mi"}, "limits": M{"memory": "256Mi"}}
	})
	for _, n := range []string{"1", "2"} {
		pod := f.get("pods", n)
		pod["status"].(M)["containerStatuses"].([]any)[0].(M)["started"] = true
		f.put("pods", n, pod)
	}
	k := &Kubernetes{Client: f.client, DB: f.db}
	adopted, err := k.InspectAdoption(t.Context(), f.app, "v1")
	if err != nil {
		t.Fatal(err)
	}
	if adopted.Adopted.CoreDigest == "" || adopted.VersionEnv != "ARTIFACT" || adopted.InitContainer != "fetch" {
		t.Fatalf("expected CoreDigest and shared pin on adoption: %+v", adopted)
	}
	f.old = adopted

	// Migration Job modifies exec startupProbe + memory requests/limits + shared pin v1 -> v2!
	f.rollout("2", "shop:v1", "v2")
	f.editLoader(func(spec M) {
		ct := spec["containers"].([]any)[0].(M)
		ct["startupProbe"] = M{"exec": M{"command": []any{"/app/check", execSecretArg}}, "failureThreshold": int64(20)}
		ct["resources"] = M{"requests": M{"memory": "512Mi"}, "limits": M{"memory": "1Gi"}}
	})
	for _, n := range []string{"1", "2"} {
		pod := f.get("pods", n)
		pod["status"].(M)["containerStatuses"].([]any)[0].(M)["started"] = true
		f.put("pods", n, pod)
	}

	// AdoptedCoreDigest read-only triage classifies this as reconcilable!
	_, matchesBase, reconcilable, err := k.AdoptedCoreDigest(t.Context(), f.app, f.old)
	if err != nil || matchesBase || !reconcilable {
		t.Fatalf("expected reconcilable=true matchesBase=false, got matchesBase=%v reconcilable=%v err=%v", matchesBase, reconcilable, err)
	}

	reviewed := computeReviewed(t, f, "ARTIFACT")
	f.app.TemplateReconciliation = &v.TemplatePolicy{ReviewedDigest: reviewed}
	out := f.reconcile(t, "v2", "")
	if out.Proposed.Version != "v2" || out.Proposed.VersionPin != "v2" || out.Proposed.InitContainer != "fetch" ||
		out.Proposed.Template == nil || out.Proposed.Template.ReviewedDigest != reviewed || !out.Proposed.Template.HasExecStartupProbe {
		t.Fatalf("unexpected Issue #12 reconciliation result: %+v", out.Proposed)
	}
	raw, _ := json.Marshal(out)
	if strings.Contains(string(raw), execSecretArg) || strings.Contains(string(raw), "never-export-this") {
		t.Fatalf("Issue #12 observation leaked probe arg or env: %s", raw)
	}

	// Verify HasExecStartupProbe enforces started==true on every serving Pod!
	pod1 := f.get("pods", "1")
	pod1["status"].(M)["containerStatuses"].([]any)[0].(M)["started"] = false
	f.put("pods", "1", pod1)
	assertCode(t, k.CheckStable(t.Context(), f.app, out.Proposed), "RESOURCE_DRIFT")
	pod1["status"].(M)["containerStatuses"].([]any)[0].(M)["started"] = true
	f.put("pods", "1", pod1)
	if err := k.CheckStable(t.Context(), f.app, out.Proposed); err != nil {
		t.Fatalf("CheckStable after started=true failed: %v", err)
	}

	// Verify verifyDeploymentTemplate rejects tampered reviewed fields before in-place undo and deploy!
	dep := f.get("deployments", "blue")
	depObj := &obj{Object: dep}
	tampered := depObj.DeepCopy()
	container(tampered, "gateway", true)["resources"].(M)["limits"].(M)["memory"] = "2Gi"
	err = c.Try(func() {
		k.verifyDeploymentTemplate(t.Context(), &Task{
			Target:  f.app.Target,
			Release: &v.ReleaseRecord{Candidate: out.Proposed},
			Undo:    &v.Change{Resource: res("Deployment", "blue"), Container: "gateway", Created: false},
		}, tampered)
	})
	assertCode(t, err, "RESOURCE_DRIFT")
}
