package executor

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/policy"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/rest"
)

// TestProperty_HookOutcomeFailClosed verifies INV-HOOK-MISSING-DATA-FAIL-CLOSED and
// INV-HOOK-ZERO-SECRET-LEAK across 1,500+ randomized and adversarial combinations of
// (terminal, exitCode, rawTerminationMsg).
func TestProperty_HookOutcomeFailClosed(t *testing.T) {
	rng := rand.New(rand.NewPCG(202602, 75))
	runID, stage, attID := "run-prop-hook", "postPromote", "op-prop-123"

	secrets := []string{
		"Bearer super-secret-token-xyz",
		"bearer lower-token-999",
		"Basic dXNlcjpwYXNzd29yZA==",
		"-----BEGIN RSA PRIVATE KEY-----\nMIIEowIBAAKCAQEA",
		"eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJzdWIiOiIxMjM0NTY3ODkwIn0.dozjgNryP4J3jVmNHl0w5N_XgL0n3I9PlFUP0THsR8U",
		"api_key=sk_live_9876543210abcdef",
		"apiKey:my-secret-api-key",
		"password=hunter2",
		"secret=topsecretvalue",
		"token=tok_abcdef123456",
		"Authorization: secret-header-val",
		"ghp_1234567890abcdefghij1234567890",
		"sk-1234567890abcdefghij",
		"AKIAIOSFODNN7EXAMPLE",
		"xoxb-1234567890-abcdefghij",
	}
	secretMarkers := []string{
		"super-secret-token-xyz", "lower-token-999", "dXNlcjpwYXNzd29yZA==",
		"MIIEowIBAAKCAQEA", "dozjgNryP4J3jVmNHl0w5N_XgL0n3I9PlFUP0THsR8U",
		"sk_live_9876543210abcdef", "my-secret-api-key", "hunter2",
		"topsecretvalue", "tok_abcdef123456", "secret-header-val",
		"ghp_1234567890", "sk-1234567890", "AKIAIOSFODNN7EXAMPLE", "xoxb-1234567890",
	}

	assertInvariants := func(label string, ev v.HookEvidence, mustNotPass bool) {
		t.Helper()
		if mustNotPass && ev.Outcome == "Passed" {
			t.Fatalf("%s: INV-HOOK-MISSING-DATA-FAIL-CLOSED violated: got Passed (%+v)", label, ev)
		}
		raw, err := json.Marshal(ev)
		if err != nil {
			t.Fatalf("%s: marshal HookEvidence failed: %v", label, err)
		}
		if len(raw) > maxHookEvidenceBytes {
			t.Fatalf("%s: INV-HOOK-ZERO-SECRET-LEAK size bound violated: %d > %d", label, len(raw), maxHookEvidenceBytes)
		}
		s := string(raw)
		for _, m := range secretMarkers {
			if strings.Contains(s, m) {
				t.Fatalf("%s: INV-HOOK-ZERO-SECRET-LEAK violated: secret %q leaked into %s", label, m, s)
			}
		}
		for k, val := range ev.Metrics {
			if math.IsNaN(val) || math.IsInf(val, 0) {
				t.Fatalf("%s: non-finite metric %s=%v", label, k, val)
			}
		}
		for k, val := range ev.Baseline {
			if math.IsNaN(val) || math.IsInf(val, 0) {
				t.Fatalf("%s: non-finite baseline %s=%v", label, k, val)
			}
		}
	}

	// 1. Exhaustive deterministic truth-table verification.
	ec := func(n int) *int { return &n }
	exact := []struct {
		name        string
		term        string
		exit        *int
		msg         string
		wantOutcome string
		wantInvalid bool
		wantCode    string
	}{
		{"complete-missing-pod", v.Succeeded, nil, "", "Inconclusive", true, "INVALID_HOOK_OUTPUT"},
		{"complete-0-empty", v.Succeeded, ec(0), "", "Passed", false, ""},
		{"complete-0-passed", v.Succeeded, ec(0), `{"status":"passed","summary":"all green","metrics":{"err_5xx":0.001},"evidenceRefs":["https://dash.example.com/d/1"]}`, "Passed", false, ""},
		{"complete-0-inconclusive", v.Succeeded, ec(0), `{"status":"inconclusive","code":"LOW_TRAFFIC","summary":"only 2 req/s"}`, "Inconclusive", false, "LOW_TRAFFIC"},
		{"complete-0-failed", v.Succeeded, ec(0), `{"status":"failed","code":"ERR_5XX_SPIKE","summary":"5xx 4.5%"}`, "Failed", false, "ERR_5XX_SPIKE"},
		{"complete-0-malformed", v.Succeeded, ec(0), `not-json`, "Inconclusive", true, "INVALID_HOOK_OUTPUT"},
		{"complete-0-unknown-field", v.Succeeded, ec(0), `{"status":"passed","extra":1}`, "Inconclusive", true, "INVALID_HOOK_OUTPUT"},
		{"complete-0-unknown-status", v.Succeeded, ec(0), `{"status":"ok"}`, "Inconclusive", true, "INVALID_HOOK_OUTPUT"},
		{"complete-0-oversized-raw", v.Succeeded, ec(0), strings.Repeat(" ", 4097), "Inconclusive", true, "INVALID_HOOK_OUTPUT"},
		{"complete-0-stale-run", v.Succeeded, ec(0), `{"status":"passed","runId":"other-run"}`, "Inconclusive", true, "STALE_HOOK_RESULT"},
		{"complete-0-stale-stage", v.Succeeded, ec(0), `{"status":"passed","stage":"prePromote"}`, "Inconclusive", true, "STALE_HOOK_RESULT"},
		{"complete-0-stale-attempt", v.Succeeded, ec(0), `{"status":"passed","attemptId":"op-old"}`, "Inconclusive", true, "STALE_HOOK_RESULT"},
		{"complete-0-matching-echo", v.Succeeded, ec(0), fmt.Sprintf(`{"status":"passed","runId":%q,"stage":%q,"attemptId":%q}`, runID, stage, attID), "Passed", false, ""},
		{"complete-0-userinfo-ref", v.Succeeded, ec(0), `{"status":"passed","evidenceRefs":["https://user:pass@dash.example.com/view"]}`, "Inconclusive", true, "INVALID_HOOK_OUTPUT"},
		{"complete-0-query-ref", v.Succeeded, ec(0), `{"status":"passed","evidenceRefs":["https://dash.example.com/view?token=abc"]}`, "Inconclusive", true, "INVALID_HOOK_OUTPUT"},
		{"complete-0-fragment-ref", v.Succeeded, ec(0), `{"status":"passed","evidenceRefs":["https://dash.example.com/view#secret"]}`, "Inconclusive", true, "INVALID_HOOK_OUTPUT"},
		{"complete-0-nan-metric", v.Succeeded, ec(0), `{"status":"passed","metrics":{"a":NaN}}`, "Inconclusive", true, "INVALID_HOOK_OUTPUT"},
		{"complete-0-too-many-metrics", v.Succeeded, ec(0), `{"status":"passed","metrics":{"m1":1,"m2":2,"m3":3,"m4":4,"m5":5,"m6":6,"m7":7,"m8":8,"m9":9,"m10":10,"m11":11,"m12":12,"m13":13,"m14":14,"m15":15,"m16":16,"m17":17}}`, "Inconclusive", true, "INVALID_HOOK_OUTPUT"},
		{"failed-75-empty", v.Failed, ec(75), "", "Inconclusive", false, "HOOK_INCONCLUSIVE"},
		{"failed-75-inconclusive", v.Failed, ec(75), `{"status":"inconclusive","code":"NO_DATA"}`, "Inconclusive", false, "NO_DATA"},
		{"failed-75-failed", v.Failed, ec(75), `{"status":"failed","code":"ERR_5XX"}`, "Failed", false, "ERR_5XX"},
		{"failed-75-contradictory-passed", v.Failed, ec(75), `{"status":"passed"}`, "Inconclusive", true, "HOOK_INCONCLUSIVE"},
		{"failed-1-empty", v.Failed, ec(1), "", "Failed", false, "HOOK_FAILED"},
		{"failed-1-contradictory-passed", v.Failed, ec(1), `{"status":"passed"}`, "Failed", false, "HOOK_FAILED"},
		{"failed-137-oom", v.Failed, ec(137), "", "Failed", false, "HOOK_FAILED"},
		{"timeout-with-passed-json", "Timeout", ec(0), `{"status":"passed"}`, "Timeout", false, "HOOK_TIMEOUT"},
		{"unknown-terminal", "", nil, `{"status":"passed"}`, "Unknown", false, "RESULT_UNKNOWN"},
	}
	for _, tc := range exact {
		ev := ParseHookEvidence(tc.term, tc.exit, tc.msg, runID, stage, attID)
		assertInvariants(tc.name, ev, tc.wantOutcome != "Passed")
		if ev.Outcome != tc.wantOutcome || ev.OutputInvalid != tc.wantInvalid || ev.Code != tc.wantCode {
			t.Errorf("%s: got (outcome=%q invalid=%v code=%q), want (%q %v %q)", tc.name, ev.Outcome, ev.OutputInvalid, ev.Code, tc.wantOutcome, tc.wantInvalid, tc.wantCode)
		}
	}

	// 2. Secret redaction across all patterns (in summary, evidenceRefs, and malformed raw logs).
	for i, sec := range secrets {
		payload, _ := json.Marshal(M{"status": "passed", "summary": "probe saw " + sec})
		ev := ParseHookEvidence(v.Succeeded, ec(0), string(payload), runID, stage, attID)
		assertInvariants(fmt.Sprintf("secret-summary-%d", i), ev, true)
		if !ev.OutputInvalid || ev.Summary != "[redacted]" {
			t.Fatalf("secret-summary-%d: expected OutputInvalid=true and Summary=[redacted], got %+v", i, ev)
		}
		refPayload, _ := json.Marshal(M{"status": "passed", "evidenceRefs": []string{"https://dash.example.com/" + strings.ReplaceAll(sec, " ", "%20")}})
		ev2 := ParseHookEvidence(v.Succeeded, ec(0), string(refPayload), runID, stage, attID)
		assertInvariants(fmt.Sprintf("secret-ref-%d", i), ev2, true)
	}

	// 3. Serialized size cap > 2048B (valid fields individually, combined > 2048B) degrades fail-closed!
	bigMetrics := map[string]float64{}
	for i := range 16 {
		bigMetrics[fmt.Sprintf("very_long_metric_name_padding_xxxxxxxxxxxxxxxxxxxxxxxx_%02d", i)] = float64(i) + 0.123456789
	}
	bigPayload, _ := json.Marshal(M{
		"status":       "passed",
		"summary":      strings.Repeat("a", 250),
		"metrics":      bigMetrics,
		"baseline":     bigMetrics,
		"evidenceRefs": []string{strings.Repeat("r", 250), strings.Repeat("s", 250), strings.Repeat("t", 250), strings.Repeat("u", 250)},
	})
	if len(bigPayload) > maxHookRawBytes {
		t.Fatalf("test setup error: payload %d > %d", len(bigPayload), maxHookRawBytes)
	}
	evBig := ParseHookEvidence(v.Succeeded, ec(0), string(bigPayload), runID, stage, attID)
	assertInvariants("oversized-serialized", evBig, true)
	if !evBig.OutputInvalid || evBig.Outcome != "Inconclusive" {
		t.Fatalf("oversized serialized HookEvidence must fail closed: %+v", evBig)
	}

	// 4. Randomized property fuzzing (1,500 trials).
	terms := []string{v.Succeeded, v.Failed, "Timeout", ""}
	exits := []*int{ec(0), ec(1), ec(2), ec(75), ec(137), nil}
	statuses := []string{"passed", "failed", "inconclusive", "bogus", ""}
	for trial := range 1500 {
		term := terms[rng.IntN(len(terms))]
		exit := exits[rng.IntN(len(exits))]
		var raw string
		canPass := term == v.Succeeded && exit != nil && *exit == 0
		switch rng.IntN(10) {
		case 0:
			raw = ""
		case 1:
			st := statuses[rng.IntN(len(statuses))]
			canPass = canPass && st == "passed"
			b, _ := json.Marshal(M{"status": st, "summary": "check ok", "metrics": M{"p95_ms": rng.Float64() * 500}})
			raw = string(b)
		case 2:
			canPass = false
			b, _ := json.Marshal(M{"status": "passed", "summary": "leaked " + secrets[rng.IntN(len(secrets))]})
			raw = string(b)
		case 3:
			canPass = false
			raw = "corrupt{" + secrets[rng.IntN(len(secrets))]
		case 4:
			canPass = false
			raw = strings.Repeat("x", maxHookRawBytes+1+rng.IntN(256))
		case 5:
			canPass = false
			b, _ := json.Marshal(M{"status": "passed", "runId": "stale-run"})
			raw = string(b)
		case 6:
			canPass = false
			b, _ := json.Marshal(M{"status": "passed", "evidenceRefs": []string{"https://u:p@host.local/a?k=v"}})
			raw = string(b)
		case 7:
			canPass = false
			b, _ := json.Marshal(M{"status": "passed", "summary": strings.Repeat("z", maxHookSummaryBytes+10)})
			raw = string(b)
		case 8:
			canPass = false
			b, _ := json.Marshal(M{"status": "passed", "metrics": M{"bad key!": 1.0}})
			raw = string(b)
		default:
			canPass = false
			b, _ := json.Marshal(M{"status": "inconclusive", "code": "LOW_SAMPLES"})
			raw = string(b)
		}
		ev := ParseHookEvidence(term, exit, raw, runID, stage, attID)
		assertInvariants(fmt.Sprintf("fuzz-%d", trial), ev, !canPass)
	}
}

func TestHookJobEnvSecretRefsAndMatchesJob(t *testing.T) {
	var mu sync.Mutex
	var createdJob M
	createCount := 0
	podTermMsg := `{"status":"passed","summary":"preview healthy","metrics":{"latency_ms":14.2},"evidenceRefs":["prom/preview-1"]}`
	podExit := int64(0)
	podRemoved := false

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		mu.Lock()
		defer mu.Unlock()
		switch {
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/jobs"):
			createCount++
			var body M
			_ = json.NewDecoder(r.Body).Decode(&body)
			body["metadata"].(M)["uid"] = "job-uid-1"
			body["status"] = M{"active": int64(0), "terminating": int64(0), "conditions": []any{M{"type": "Complete", "status": "True"}}}
			createdJob = body
			_ = json.NewEncoder(w).Encode(body)
		case r.Method == http.MethodGet && strings.Contains(r.URL.Path, "/jobs/"):
			if createdJob == nil {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			_ = json.NewEncoder(w).Encode(createdJob)
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/pods"):
			if podRemoved {
				_ = json.NewEncoder(w).Encode(M{"apiVersion": "v1", "kind": "PodList", "items": []any{}})
				return
			}
			pod := M{
				"apiVersion": "v1",
				"kind":       "Pod",
				"metadata": M{
					"name":              "ac-op-1-pod",
					"uid":               "pod-uid-1",
					"creationTimestamp": "2026-12-28T12:00:01Z",
					"ownerReferences":   []any{M{"kind": "Job", "uid": "job-uid-1", "controller": true}},
				},
				"status": M{
					"phase": "Succeeded",
					"containerStatuses": []any{M{
						"name": "script",
						"state": M{
							"terminated": M{
								"exitCode": podExit,
								"message":  podTermMsg,
							},
						},
					}},
				},
			}
			_ = json.NewEncoder(w).Encode(M{"apiVersion": "v1", "kind": "PodList", "items": []any{pod}})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	dyn, err := dynamic.NewForConfig(&rest.Config{Host: srv.URL, QPS: -1})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)
	k := &Kubernetes{Client: dyn, Clock: func() time.Time { return now }}
	gt := &v.JobTemplate{
		Name:           "guance-smoke",
		Purpose:        "check",
		Image:          "ghcr.io/shop/probe@sha256:1111111111111111111111111111111111111111111111111111111111111111",
		ServiceAccount: "probe-sa",
		Interpreter:    "/bin/sh",
		Script:         "echo ok",
		SecretRefs:     []string{"guance-api-secret"},
	}
	dl := now.Add(60 * time.Second)
	task := &Task{
		Target: v.Target{Namespace: "shop", App: "shipping"},
		Actor:  "agent",
		Action: v.Action{Type: "job", Template: "guance-smoke"},
		Grant:  policy.Grant{Job: gt, Version: "pol@1"},
		Hook: &HookTaskContext{
			Cluster:            "prod-1",
			RunID:              "run-hook-1",
			Stage:              "prePromote",
			StepID:             "hook_prePromote",
			Attempt:            1,
			Strategy:           "blueGreen",
			TargetVersion:      "v2",
			TargetImage:        "ghcr.io/shop/shipping@sha256:2222222222222222222222222222222222222222222222222222222222222222",
			TargetDeployment:   "shipping-green",
			TargetTrack:        "green",
			StableVersion:      "v1",
			StableDeployment:   "shipping-blue",
			StableTrack:        "blue",
			ProductionService:  "shipping-public",
			ProductionServices: []string{"shipping-public", "shipping-internal"},
			PreviewService:     "shipping-preview",
			ServicePort:        80,
			Ports:              []v.PortSpec{{Name: "http", Port: 80, ContainerPort: 8080}, {Name: "https", Port: 443, ContainerPort: 8443}},
			StageReadyAt:       "2026-12-28T11:59:50Z",
			BaselineJSON:       `{"err_5xx":0.001}`,
		},
		Op: v.Operation{ID: "op-hook-1", Type: "job", State: v.Started, Deadline: &dl},
		Checkpoint: func(op v.Operation) (bool, error) {
			return false, nil
		},
	}

	if err := k.Prepare(context.Background(), task); err != nil {
		t.Fatalf("Prepare failed: %v", err)
	}
	if task.Op.Job == nil || task.Op.Job.EnvDigest == "" || len(task.Op.Job.SecretRefs) != 1 {
		t.Fatalf("Prepare did not populate EnvDigest and SecretRefs: %+v", task.Op.Job)
	}
	k.Execute(context.Background(), task, false)
	if task.Op.State != v.Succeeded || task.Op.Job.Hook == nil || task.Op.Job.Hook.Outcome != "Passed" || task.Op.Job.Hook.Metrics["latency_ms"] != 14.2 {
		t.Fatalf("Execute failed: state=%s code=%s hook=%+v", task.Op.State, task.Op.Code, task.Op.Job.Hook)
	}
	if createCount != 1 {
		t.Fatalf("createCount = %d, want 1", createCount)
	}

	// Verify created Job manifest labels, terminationMessagePolicy, envFrom, and env vars.
	mu.Lock()
	jobCopy := createdJob
	mu.Unlock()
	lbls := jobCopy["metadata"].(M)["labels"].(M)
	if lbls[runLabel] != "run-hook-1" || lbls[hookLabel] != "prePromote" {
		t.Fatalf("missing hook labels: %+v", lbls)
	}
	ctr := jobCopy["spec"].(M)["template"].(M)["spec"].(M)["containers"].([]any)[0].(M)
	if ctr["terminationMessagePolicy"] != "File" || ctr["terminationMessagePath"] != HookOutputPath {
		t.Fatalf("bad termination message config: %+v", ctr)
	}
	envFrom := ctr["envFrom"].([]any)
	if len(envFrom) != 1 || envFrom[0].(M)["secretRef"].(M)["name"] != "guance-api-secret" {
		t.Fatalf("missing secretRef envFrom: %+v", envFrom)
	}
	envMap := map[string]string{}
	for _, raw := range ctr["env"].([]any) {
		e := raw.(M)
		envMap[e["name"].(string)] = e["value"].(string)
	}
	for k, want := range map[string]string{
		"AGENTCD_RUN_ID":                  "run-hook-1",
		"AGENTCD_HOOK_STAGE":              "prePromote",
		"AGENTCD_STEP_ID":                 "hook_prePromote",
		"AGENTCD_ATTEMPT_ID":              "op-hook-1",
		"AGENTCD_BASELINE_JSON":           `{"err_5xx":0.001}`,
		"AGENTCD_STAGE_READY_AT":          "2026-12-28T11:59:50Z",
		"AGENTCD_PRODUCTION_SERVICE_HOST": "shipping-public.shop.svc",
		"AGENTCD_PRODUCTION_SERVICE_PORT": "80",
		"AGENTCD_PREVIEW_SERVICE_HOST":    "shipping-preview.shop.svc",
		"AGENTCD_OUTPUT_PATH":             "/dev/termination-log",
		"AGENTCD_EXIT_INCONCLUSIVE":       "75",
	} {
		if envMap[k] != want {
			t.Errorf("env %s = %q, want %q", k, envMap[k], want)
		}
	}
	if !strings.Contains(envMap["AGENTCD_PRODUCTION_SERVICES_JSON"], "shipping-internal") || !strings.Contains(envMap["AGENTCD_PORTS_JSON"], "8443") {
		t.Fatalf("missing multi-service/multi-port JSON env vars: %+v", envMap)
	}

	// Verify matchesJob rejects tampered labels, env, secretRef, or terminationMessagePolicy during recovery!
	origObj := &obj{Object: jobCopy}
	if !matchesJob(origObj, task, task.Op.Job) {
		t.Fatal("matchesJob rejected valid Job")
	}
	tamper := func(name string, mut func(*obj)) {
		cp := origObj.DeepCopy()
		mut(cp)
		if matchesJob(cp, task, task.Op.Job) {
			t.Errorf("matchesJob accepted tampered Job (%s)", name)
		}
	}
	tamper("runLabel", func(o *obj) { o.Object["metadata"].(M)["labels"].(M)[runLabel] = "other-run" })
	tamper("hookLabel", func(o *obj) { o.Object["metadata"].(M)["labels"].(M)[hookLabel] = "postPromote" })
	tamper("terminationPolicy", func(o *obj) {
		o.Object["spec"].(M)["template"].(M)["spec"].(M)["containers"].([]any)[0].(M)["terminationMessagePolicy"] = "FallbackToLogsOnError"
	})
	tamper("secretRef", func(o *obj) {
		o.Object["spec"].(M)["template"].(M)["spec"].(M)["containers"].([]any)[0].(M)["envFrom"].([]any)[0].(M)["secretRef"].(M)["name"] = "stolen-secret"
	})
	tamper("envValue", func(o *obj) {
		o.Object["spec"].(M)["template"].(M)["spec"].(M)["containers"].([]any)[0].(M)["env"].([]any)[0].(M)["value"] = "tampered"
	})

	// Recovery ProbeOnly with nil Grant.Job MUST still succeed without creating a second Job!
	recTask := &Task{
		Target:    task.Target,
		Actor:     task.Actor,
		Action:    task.Action,
		Hook:      task.Hook,
		ProbeOnly: true,
		Op:        v.Operation{ID: task.Op.ID, Type: "job", State: v.Started, Sent: true, Job: &v.JobStatus{Name: task.Op.Job.Name, Image: task.Op.Job.Image, ScriptDigest: task.Op.Job.ScriptDigest, EnvDigest: task.Op.Job.EnvDigest, SecretRefs: task.Op.Job.SecretRefs, Template: task.Op.Job.Template, Interpreter: task.Op.Job.Interpreter, Identity: task.Op.Job.Identity}},
	}
	k.Execute(context.Background(), recTask, true)
	if recTask.Op.State != v.Succeeded || recTask.Op.Job.Hook == nil || recTask.Op.Job.Hook.Outcome != "Passed" {
		t.Fatalf("ProbeOnly recovery failed: %+v", recTask.Op)
	}
	if createCount != 1 {
		t.Fatalf("ProbeOnly recovery called jobs.Create! createCount=%d", createCount)
	}

	mu.Lock()
	podRemoved = true
	mu.Unlock()
	// A fully checkpointed verdict survives Pod cleanup.
	recTask.Op.State = v.Started
	k.Execute(context.Background(), recTask, true)
	if recTask.Op.State != v.Succeeded || recTask.Op.Job.Hook.Summary != "preview healthy" {
		t.Fatalf("lost a persisted verdict after Pod removal: %+v", recTask.Op.Job)
	}
	// A previously seen exit code alone cannot recover the missing verdict.
	recTask.Op.State, recTask.Op.Job.Stopped, recTask.Op.Job.Hook = v.Started, false, nil
	k.Execute(context.Background(), recTask, true)
	if recTask.Op.State != v.Failed || recTask.Op.Code != "INVALID_HOOK_OUTPUT" || recTask.Op.Job.Hook.Outcome != "Inconclusive" {
		t.Fatalf("accepted incomplete evidence after Pod removal: %+v", recTask.Op)
	}
}
