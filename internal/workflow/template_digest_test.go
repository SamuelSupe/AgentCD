package workflow

import (
	"strings"
	"testing"

	v "agentcd/api/v1alpha1"
)

func baseDeploymentSpec() map[string]any {
	return map[string]any{
		"replicas": int64(2),
		"selector": map[string]any{
			"matchLabels": map[string]any{"app": "orders"},
		},
		"template": map[string]any{
			"metadata": map[string]any{
				"labels": map[string]any{"app": "orders"},
			},
			"spec": map[string]any{
				"serviceAccountName": "orders-sa",
				"containers": []any{
					map[string]any{
						"name":  "app",
						"image": "registry.example/orders@sha256:" + strings.Repeat("a", 64),
						"ports": []any{map[string]any{"containerPort": int64(8080), "protocol": "TCP"}},
						"env": []any{
							map[string]any{"name": "APP_VERSION", "value": "v1"},
							map[string]any{"name": "DB_HOST", "valueFrom": map[string]any{"configMapKeyRef": map[string]any{"name": "cfg", "key": "db"}}},
						},
					},
				},
			},
		},
	}
}

func mainCtr(depSpec map[string]any) map[string]any {
	return depSpec["template"].(map[string]any)["spec"].(map[string]any)["containers"].([]any)[0].(map[string]any)
}

func podSpecOf(depSpec map[string]any) map[string]any {
	return depSpec["template"].(map[string]any)["spec"].(map[string]any)
}

func TestSplitDeploymentTemplateIssue10FieldsPreserveCoreDigest(t *testing.T) {
	base := baseDeploymentSpec()
	beforeJSON := v.Digest(base)
	baseCore, baseReviewed, baseExec, err := SplitDeploymentTemplate(base, "app", "APP_VERSION")
	if err != nil || len(baseCore) != 64 || !SHA256Digest(baseReviewed) || baseExec {
		t.Fatalf("base split failed: core=%q reviewed=%q exec=%v err=%v", baseCore, baseReviewed, baseExec, err)
	}
	if v.Digest(base) != beforeJSON {
		t.Fatal("SplitDeploymentTemplate mutated input depSpec")
	}

	// Default minReadySeconds=0 matches omitted minReadySeconds.
	zeroMin := deepCopyMap(base)
	zeroMin["minReadySeconds"] = int64(0)
	c0, r0, _, err := SplitDeploymentTemplate(zeroMin, "app", "APP_VERSION")
	if err != nil || c0 != baseCore || r0 != baseReviewed {
		t.Fatalf("explicit minReadySeconds=0 changed digest: c=%q r=%q err=%v", c0, r0, err)
	}

	// 1. minReadySeconds=15 individually
	withMinReady := deepCopyMap(base)
	withMinReady["minReadySeconds"] = int64(15)
	c1, r1, e1, err := SplitDeploymentTemplate(withMinReady, "app", "APP_VERSION")
	if err != nil || c1 != baseCore || r1 == baseReviewed || e1 {
		t.Fatalf("minReadySeconds=15: core match=%v reviewed diff=%v err=%v", c1 == baseCore, r1 != baseReviewed, err)
	}

	// 2. literal env EXAMPLE_FORMAT=v2 individually
	withEnv := deepCopyMap(base)
	mainCtr(withEnv)["env"] = append(mainCtr(withEnv)["env"].([]any), map[string]any{"name": "EXAMPLE_FORMAT", "value": "v2"})
	c2, r2, e2, err := SplitDeploymentTemplate(withEnv, "app", "APP_VERSION")
	if err != nil || c2 != baseCore || r2 == baseReviewed || r2 == r1 || e2 {
		t.Fatalf("literal env: core match=%v reviewed=%q err=%v", c2 == baseCore, r2, err)
	}

	// Literal env ordering must be canonicalized (order-independent).
	envOrderA := deepCopyMap(base)
	mainCtr(envOrderA)["env"] = append(mainCtr(envOrderA)["env"].([]any),
		map[string]any{"name": "EXAMPLE_FORMAT", "value": "v2"},
		map[string]any{"name": "LOG_LEVEL", "value": "debug"},
	)
	envOrderB := deepCopyMap(base)
	mainCtr(envOrderB)["env"] = append(mainCtr(envOrderB)["env"].([]any),
		map[string]any{"name": "LOG_LEVEL", "value": "debug"},
		map[string]any{"name": "EXAMPLE_FORMAT", "value": "v2"},
	)
	ca, ra, _, errA := SplitDeploymentTemplate(envOrderA, "app", "APP_VERSION")
	cb, rb, _, errB := SplitDeploymentTemplate(envOrderB, "app", "APP_VERSION")
	if errA != nil || errB != nil || ca != baseCore || cb != baseCore || ra != rb {
		t.Fatalf("literal env canonicalization failed: ra=%q rb=%q errA=%v errB=%v", ra, rb, errA, errB)
	}

	// 3. Bounded disk-backed emptyDir 256Mi at /work/scratch individually
	withScratch := deepCopyMap(base)
	podSpecOf(withScratch)["volumes"] = []any{
		map[string]any{"name": "scratch", "emptyDir": map[string]any{"sizeLimit": "256Mi"}},
	}
	mainCtr(withScratch)["volumeMounts"] = []any{
		map[string]any{"name": "scratch", "mountPath": "/work/scratch"},
	}
	c3, r3, e3, err := SplitDeploymentTemplate(withScratch, "app", "APP_VERSION")
	if err != nil || c3 != baseCore || r3 == baseReviewed || r3 == r1 || r3 == r2 || e3 {
		t.Fatalf("bounded emptyDir: core match=%v reviewed=%q err=%v", c3 == baseCore, r3, err)
	}

	// 4. Resources + probes (exec startup, httpGet readiness, grpc liveness) + terminationGracePeriodSeconds
	//    + all #10 fields combined!
	combined := deepCopyMap(withScratch)
	combined["minReadySeconds"] = int64(15)
	podSpecOf(combined)["terminationGracePeriodSeconds"] = int64(45)
	mc := mainCtr(combined)
	mc["env"] = append(mc["env"].([]any), map[string]any{"name": "EXAMPLE_FORMAT", "value": "v2"})
	mc["resources"] = map[string]any{
		"requests": map[string]any{"cpu": "500m", "memory": "256Mi"},
		"limits":   map[string]any{"cpu": "1", "memory": "512Mi"},
	}
	mc["startupProbe"] = map[string]any{
		"exec":             map[string]any{"command": []any{"/app/check", "ready"}},
		"failureThreshold": int64(30),
	}
	mc["readinessProbe"] = map[string]any{
		"httpGet":          map[string]any{"path": "/ready", "port": int64(8080)},
		"successThreshold": int64(2),
	}
	mc["livenessProbe"] = map[string]any{
		"grpc": map[string]any{"port": int64(9090)},
	}
	c4, r4, e4, err := SplitDeploymentTemplate(combined, "app", "APP_VERSION")
	if err != nil || c4 != baseCore || r4 == baseReviewed || !e4 {
		t.Fatalf("combined failed: core match=%v reviewed=%q hasExec=%v err=%v", c4 == baseCore, r4, e4, err)
	}

	// Resource quantity canonicalization: 0.5 == 500m, 1000m == 1
	combinedCanon := deepCopyMap(combined)
	mainCtr(combinedCanon)["resources"] = map[string]any{
		"requests": map[string]any{"cpu": "0.5", "memory": "256Mi"},
		"limits":   map[string]any{"cpu": "1000m", "memory": "512Mi"},
	}
	_, r4Canon, _, err := SplitDeploymentTemplate(combinedCanon, "app", "APP_VERSION")
	if err != nil || r4Canon != r4 {
		t.Fatalf("quantity canonicalization mismatch: %q vs %q (err=%v)", r4Canon, r4, err)
	}

	// Pod-level ReviewedPodDigest matches Deployment's pod spec and detects Pod-only drift.
	podDigBefore := v.Digest(podSpecOf(combined))
	podDig, podExec, err := ReviewedPodDigest(podSpecOf(combined), "app", "APP_VERSION")
	if err != nil || !SHA256Digest(podDig) || !podExec {
		t.Fatalf("ReviewedPodDigest failed: dig=%q exec=%v err=%v", podDig, podExec, err)
	}
	if v.Digest(podSpecOf(combined)) != podDigBefore {
		t.Fatal("ReviewedPodDigest mutated podSpec")
	}
	driftedPod := deepCopyMap(podSpecOf(combined))
	driftedPod["containers"].([]any)[0].(map[string]any)["resources"].(map[string]any)["limits"].(map[string]any)["memory"] = "1Gi"
	podDig2, _, err := ReviewedPodDigest(driftedPod, "app", "APP_VERSION")
	if err != nil || podDig2 == podDig {
		t.Fatalf("ReviewedPodDigest missed memory limit change: %q vs %q (err=%v)", podDig2, podDig, err)
	}
}

func TestSplitDeploymentTemplateCoreFieldsFailClosed(t *testing.T) {
	base := baseDeploymentSpec()
	baseCore, _, _, err := SplitDeploymentTemplate(base, "app", "APP_VERSION")
	if err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name   string
		mutate func(map[string]any)
	}{
		{"replicas", func(s map[string]any) { s["replicas"] = int64(3) }},
		{"paused", func(s map[string]any) { s["paused"] = true }},
		{"selector", func(s map[string]any) { s["selector"].(map[string]any)["matchLabels"].(map[string]any)["tier"] = "web" }},
		{"pod label", func(s map[string]any) {
			s["template"].(map[string]any)["metadata"].(map[string]any)["labels"].(map[string]any)["extra"] = "1"
		}},
		{"pod annotation", func(s map[string]any) {
			s["template"].(map[string]any)["metadata"].(map[string]any)["annotations"] = map[string]any{"a": "b"}
		}},
		{"serviceAccountName", func(s map[string]any) { podSpecOf(s)["serviceAccountName"] = "other-sa" }},
		{"hostNetwork", func(s map[string]any) { podSpecOf(s)["hostNetwork"] = true }},
		{"hostPID", func(s map[string]any) { podSpecOf(s)["hostPID"] = true }},
		{"hostIPC", func(s map[string]any) { podSpecOf(s)["hostIPC"] = true }},
		{"main image", func(s map[string]any) {
			mainCtr(s)["image"] = "registry.example/orders@sha256:" + strings.Repeat("b", 64)
		}},
		{"main ports", func(s map[string]any) {
			mainCtr(s)["ports"] = []any{map[string]any{"containerPort": int64(9090), "protocol": "TCP"}}
		}},
		{"main command", func(s map[string]any) { mainCtr(s)["command"] = []any{"/bin/sh"} }},
		{"main args", func(s map[string]any) { mainCtr(s)["args"] = []any{"--flag"} }},
		{"main envFrom", func(s map[string]any) {
			mainCtr(s)["envFrom"] = []any{map[string]any{"secretRef": map[string]any{"name": "sec"}}}
		}},
		{"main securityContext", func(s map[string]any) { mainCtr(s)["securityContext"] = map[string]any{"privileged": true} }},
		{"main lifecycle", func(s map[string]any) {
			mainCtr(s)["lifecycle"] = map[string]any{"preStop": map[string]any{"exec": map[string]any{"command": []any{"/bin/true"}}}}
		}},
		{"versionEnv value", func(s map[string]any) { mainCtr(s)["env"].([]any)[0].(map[string]any)["value"] = "v2" }},
		{"valueFrom env edited", func(s map[string]any) {
			mainCtr(s)["env"].([]any)[1].(map[string]any)["valueFrom"].(map[string]any)["configMapKeyRef"].(map[string]any)["key"] = "other"
		}},
		{"valueFrom env added", func(s map[string]any) {
			mainCtr(s)["env"] = append(mainCtr(s)["env"].([]any), map[string]any{"name": "NEW_REF", "valueFrom": map[string]any{"secretKeyRef": map[string]any{"name": "s", "key": "k"}}})
		}},
		{"sidecar added", func(s map[string]any) {
			podSpecOf(s)["containers"] = append(podSpecOf(s)["containers"].([]any), map[string]any{"name": "sidecar", "image": "sidecar:v1"})
		}},
		{"initContainer added", func(s map[string]any) {
			podSpecOf(s)["initContainers"] = []any{map[string]any{"name": "init", "image": "init:v1"}}
		}},
		{"secret volume added", func(s map[string]any) {
			podSpecOf(s)["volumes"] = []any{map[string]any{"name": "tel", "secret": map[string]any{"secretName": "otel-secret"}}}
		}},
		{"pvc volume added", func(s map[string]any) {
			podSpecOf(s)["volumes"] = []any{map[string]any{"name": "data", "persistentVolumeClaim": map[string]any{"claimName": "pvc-1"}}}
		}},
		{"hostPath volume added", func(s map[string]any) {
			podSpecOf(s)["volumes"] = []any{map[string]any{"name": "host", "hostPath": map[string]any{"path": "/var/log"}}}
		}},
		{"unknown top-level field", func(s map[string]any) { s["futureField"] = "surprise" }},
		{"unknown podSpec field", func(s map[string]any) { podSpecOf(s)["futurePodField"] = true }},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			mod := deepCopyMap(base)
			tc.mutate(mod)
			core, _, _, err := SplitDeploymentTemplate(mod, "app", "APP_VERSION")
			if err != nil {
				return // rejected outright is also fail-closed
			}
			if core == baseCore {
				t.Fatalf("core field mutation %q did not change coreDigest!", tc.name)
			}
		})
	}
}

func TestSplitDeploymentTemplateRejectsUnsafeFieldsWithoutLeaks(t *testing.T) {
	const sentinel = "SUPER_PRIVATE_VALUE_98765"

	cases := []struct {
		name   string
		mutate func(map[string]any)
	}{
		{"minReadySeconds negative", func(s map[string]any) { s["minReadySeconds"] = int64(-1) }},
		{"minReadySeconds > 600", func(s map[string]any) { s["minReadySeconds"] = int64(601) }},
		{"terminationGracePeriodSeconds 0", func(s map[string]any) { podSpecOf(s)["terminationGracePeriodSeconds"] = int64(0) }},
		{"terminationGracePeriodSeconds > 3600", func(s map[string]any) { podSpecOf(s)["terminationGracePeriodSeconds"] = int64(3601) }},
		{"negative resource quantity", func(s map[string]any) {
			mainCtr(s)["resources"] = map[string]any{"limits": map[string]any{"memory": "-128Mi"}}
		}},
		{"invalid resource quantity", func(s map[string]any) {
			mainCtr(s)["resources"] = map[string]any{"limits": map[string]any{"memory": sentinel}}
		}},
		{"unknown resources field claims", func(s map[string]any) {
			mainCtr(s)["resources"] = map[string]any{"claims": []any{map[string]any{"name": "gpu"}}}
		}},
		{"unbounded emptyDir no sizeLimit", func(s map[string]any) {
			podSpecOf(s)["volumes"] = []any{map[string]any{"name": "scratch", "emptyDir": map[string]any{}}}
			mainCtr(s)["volumeMounts"] = []any{map[string]any{"name": "scratch", "mountPath": "/work/scratch"}}
		}},
		{"unbounded emptyDir nil", func(s map[string]any) {
			podSpecOf(s)["volumes"] = []any{map[string]any{"name": "scratch", "emptyDir": nil}}
			mainCtr(s)["volumeMounts"] = []any{map[string]any{"name": "scratch", "mountPath": "/work/scratch"}}
		}},
		{"emptyDir sizeLimit > 1Gi", func(s map[string]any) {
			podSpecOf(s)["volumes"] = []any{map[string]any{"name": "scratch", "emptyDir": map[string]any{"sizeLimit": "1025Mi"}}}
			mainCtr(s)["volumeMounts"] = []any{map[string]any{"name": "scratch", "mountPath": "/work/scratch"}}
		}},
		{"emptyDir sizeLimit 0", func(s map[string]any) {
			podSpecOf(s)["volumes"] = []any{map[string]any{"name": "scratch", "emptyDir": map[string]any{"sizeLimit": "0"}}}
			mainCtr(s)["volumeMounts"] = []any{map[string]any{"name": "scratch", "mountPath": "/work/scratch"}}
		}},
		{"emptyDir medium Memory", func(s map[string]any) {
			podSpecOf(s)["volumes"] = []any{map[string]any{"name": "scratch", "emptyDir": map[string]any{"sizeLimit": "256Mi", "medium": "Memory"}}}
			mainCtr(s)["volumeMounts"] = []any{map[string]any{"name": "scratch", "mountPath": "/work/scratch"}}
		}},
		{"emptyDir subPath", func(s map[string]any) {
			podSpecOf(s)["volumes"] = []any{map[string]any{"name": "scratch", "emptyDir": map[string]any{"sizeLimit": "256Mi"}}}
			mainCtr(s)["volumeMounts"] = []any{map[string]any{"name": "scratch", "mountPath": "/work/scratch", "subPath": "a"}}
		}},
		{"emptyDir subPathExpr", func(s map[string]any) {
			podSpecOf(s)["volumes"] = []any{map[string]any{"name": "scratch", "emptyDir": map[string]any{"sizeLimit": "256Mi"}}}
			mainCtr(s)["volumeMounts"] = []any{map[string]any{"name": "scratch", "mountPath": "/work/scratch", "subPathExpr": "$(POD)"}}
		}},
		{"emptyDir root mount", func(s map[string]any) {
			podSpecOf(s)["volumes"] = []any{map[string]any{"name": "scratch", "emptyDir": map[string]any{"sizeLimit": "256Mi"}}}
			mainCtr(s)["volumeMounts"] = []any{map[string]any{"name": "scratch", "mountPath": "/"}}
		}},
		{"emptyDir non-canonical mount", func(s map[string]any) {
			podSpecOf(s)["volumes"] = []any{map[string]any{"name": "scratch", "emptyDir": map[string]any{"sizeLimit": "256Mi"}}}
			mainCtr(s)["volumeMounts"] = []any{map[string]any{"name": "scratch", "mountPath": "/work/../scratch"}}
		}},
		{"emptyDir overlapping telemetry mount", func(s map[string]any) {
			podSpecOf(s)["volumes"] = []any{
				map[string]any{"name": "telemetry", "secret": map[string]any{"secretName": "otel-sec"}},
				map[string]any{"name": "scratch", "emptyDir": map[string]any{"sizeLimit": "256Mi"}},
			}
			mainCtr(s)["volumeMounts"] = []any{
				map[string]any{"name": "telemetry", "mountPath": "/etc/otel", "readOnly": true},
				map[string]any{"name": "scratch", "mountPath": "/etc/otel/tmp"},
			}
		}},
		{"emptyDir parent overlaps telemetry mount", func(s map[string]any) {
			podSpecOf(s)["volumes"] = []any{
				map[string]any{"name": "telemetry", "secret": map[string]any{"secretName": "otel-sec"}},
				map[string]any{"name": "scratch", "emptyDir": map[string]any{"sizeLimit": "256Mi"}},
			}
			mainCtr(s)["volumeMounts"] = []any{
				map[string]any{"name": "telemetry", "mountPath": "/etc/otel", "readOnly": true},
				map[string]any{"name": "scratch", "mountPath": "/etc"},
			}
		}},
		{"emptyDir mounted on sidecar", func(s map[string]any) {
			podSpecOf(s)["volumes"] = []any{map[string]any{"name": "scratch", "emptyDir": map[string]any{"sizeLimit": "256Mi"}}}
			mainCtr(s)["volumeMounts"] = []any{map[string]any{"name": "scratch", "mountPath": "/work/scratch"}}
			podSpecOf(s)["containers"] = append(podSpecOf(s)["containers"].([]any), map[string]any{
				"name": "sidecar", "image": "side:v1",
				"volumeMounts": []any{map[string]any{"name": "scratch", "mountPath": "/tmp/s"}},
			})
		}},
		{"emptyDir mounted on initContainer", func(s map[string]any) {
			podSpecOf(s)["volumes"] = []any{map[string]any{"name": "scratch", "emptyDir": map[string]any{"sizeLimit": "256Mi"}}}
			mainCtr(s)["volumeMounts"] = []any{map[string]any{"name": "scratch", "mountPath": "/work/scratch"}}
			podSpecOf(s)["initContainers"] = []any{map[string]any{
				"name": "init", "image": "init:v1",
				"volumeMounts": []any{map[string]any{"name": "scratch", "mountPath": "/tmp/s"}},
			}}
		}},
		{"emptyDir unmounted", func(s map[string]any) {
			podSpecOf(s)["volumes"] = []any{map[string]any{"name": "scratch", "emptyDir": map[string]any{"sizeLimit": "256Mi"}}}
		}},
		{"duplicate env name", func(s map[string]any) {
			mainCtr(s)["env"] = append(mainCtr(s)["env"].([]any),
				map[string]any{"name": "LOG_LEVEL", "value": "info"},
				map[string]any{"name": "LOG_LEVEL", "value": sentinel},
			)
		}},
		{"secret env name API_KEY", func(s map[string]any) {
			mainCtr(s)["env"] = append(mainCtr(s)["env"].([]any), map[string]any{"name": "API_KEY", "value": sentinel})
		}},
		{"secret env name DB_PASSWORD", func(s map[string]any) {
			mainCtr(s)["env"] = append(mainCtr(s)["env"].([]any), map[string]any{"name": "DB_PASSWORD", "value": sentinel})
		}},
		{"secret env name AUTH_TOKEN", func(s map[string]any) {
			mainCtr(s)["env"] = append(mainCtr(s)["env"].([]any), map[string]any{"name": "AUTH_TOKEN", "value": sentinel})
		}},
		{"secret env value bearer", func(s map[string]any) {
			mainCtr(s)["env"] = append(mainCtr(s)["env"].([]any), map[string]any{"name": "CUSTOM_CFG", "value": "Bearer " + sentinel})
		}},
		{"secret env value PEM", func(s map[string]any) {
			mainCtr(s)["env"] = append(mainCtr(s)["env"].([]any), map[string]any{"name": "CUSTOM_CFG", "value": "-----BEGIN PRIVATE KEY-----\n" + sentinel})
		}},
		{"secret env value URL credentials", func(s map[string]any) {
			mainCtr(s)["env"] = append(mainCtr(s)["env"].([]any), map[string]any{"name": "ENDPOINT", "value": "postgres://user:" + sentinel + "@db:5432/app"})
		}},
		{"secret env value sk- key", func(s map[string]any) {
			mainCtr(s)["env"] = append(mainCtr(s)["env"].([]any), map[string]any{"name": "CUSTOM_CFG", "value": "sk-" + sentinel})
		}},
		{"startupProbe exec successThreshold=2", func(s map[string]any) {
			mainCtr(s)["startupProbe"] = map[string]any{
				"exec":             map[string]any{"command": []any{"/bin/check", sentinel}},
				"successThreshold": int64(2),
			}
		}},
		{"probe unknown field with secret exec argv", func(s map[string]any) {
			mainCtr(s)["startupProbe"] = map[string]any{
				"exec":    map[string]any{"command": []any{"/bin/check", sentinel}},
				"unknown": sentinel,
			}
		}},
		{"probe multiple handlers", func(s map[string]any) {
			mainCtr(s)["readinessProbe"] = map[string]any{
				"exec":    map[string]any{"command": []any{"/bin/check", sentinel}},
				"httpGet": map[string]any{"path": "/health", "port": int64(8080)},
			}
		}},
		{"httpGet probe header authorization", func(s map[string]any) {
			mainCtr(s)["readinessProbe"] = map[string]any{
				"httpGet": map[string]any{
					"path":        "/health",
					"port":        int64(8080),
					"httpHeaders": []any{map[string]any{"name": "Authorization", "value": "Bearer " + sentinel}},
				},
			}
		}},
		{"httpGet probe path with query token", func(s map[string]any) {
			mainCtr(s)["readinessProbe"] = map[string]any{
				"httpGet": map[string]any{"path": "/health?token=" + sentinel, "port": int64(8080)},
			}
		}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			mod := deepCopyMap(baseDeploymentSpec())
			tc.mutate(mod)
			c, r, _, err := SplitDeploymentTemplate(mod, "app", "APP_VERSION")
			if err == nil || c != "" || r != "" {
				t.Fatalf("expected error for %q, got core=%q reviewed=%q err=%v", tc.name, c, r, err)
			}
			if strings.Contains(err.Error(), sentinel) {
				t.Fatalf("error leaked sensitive value: %v", err)
			}
		})
	}
}

func TestValidateTemplatePolicyReviewedDigest(t *testing.T) {
	app := hookTestBGApp(nil)
	validDig := "sha256:" + v.Hash("reviewed-template")

	// 1. Standalone reviewedDigest is valid.
	app.TemplateReconciliation = &v.TemplatePolicy{ReviewedDigest: validDig}
	if err := Application(app); err != nil {
		t.Fatalf("standalone reviewedDigest rejected: %v", err)
	}

	// 2. reviewedDigest combined with telemetry is valid.
	app.TemplateReconciliation = &v.TemplatePolicy{
		ReviewedDigest: validDig,
		Telemetry:      &v.TelemetryMount{VolumeName: "tel", SecretName: "otel-sec", MountPath: "/etc/otel"},
	}
	if err := Application(app); err != nil {
		t.Fatalf("reviewedDigest + telemetry rejected: %v", err)
	}

	// 3. Reject mixing reviewedDigest with startupProbe or execStartupProbe.
	app.TemplateReconciliation = &v.TemplatePolicy{
		ReviewedDigest: validDig,
		StartupProbe:   &v.HTTPStartupProbe{Path: "/health", Port: 8080},
	}
	if Application(app) == nil {
		t.Fatal("accepted reviewedDigest mixed with startupProbe")
	}
	app.TemplateReconciliation = &v.TemplatePolicy{
		ReviewedDigest:   validDig,
		ExecStartupProbe: &v.ExecStartupProbe{Digest: validDig},
	}
	if Application(app) == nil {
		t.Fatal("accepted reviewedDigest mixed with execStartupProbe")
	}

	// 4. Reject malformed reviewedDigest and empty policy.
	for _, bad := range []string{"", v.Hash("no-prefix"), "sha256:" + strings.Repeat("A", 64), "sha256:short"} {
		app.TemplateReconciliation = &v.TemplatePolicy{ReviewedDigest: bad}
		if Application(app) == nil {
			t.Fatalf("accepted malformed reviewedDigest %q", bad)
		}
	}
}
