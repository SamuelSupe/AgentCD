package contract

import (
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"

	v "agentcd/api/v1alpha1"
)

func TestArtifactTemplateRegistrationContract(t *testing.T) {
	op, _ := Lookup("artifact_register")
	input := invPropResolveSchema(t, op.Schema())
	for _, test := range []struct {
		body string
		ok   bool
	}{
		{`{"env":{"REGION":"east"},"remove":{"requests":["cpu"],"readinessProbe":true}}`, true},
		{`{"startupProbe":{"path":"/health","port":8080}}`, true},
		{`{"remove":{"startupProbe":false}}`, false},
		{`{"remove":{"env":["LEVEL","LEVEL"]}}`, false},
		{`{"env":{"REGION":null}}`, false},
		{`{"resources":{"limits":{"gpu":"1"}}}`, false},
		{`{"readinessProbe":{"exec":{"command":["echo"]}}}`, false},
		{`null`, false},
	} {
		body := []byte(`{"target":{"namespace":"shop","app":"orders"},"image":"registry.example.org/orders@sha256:` + strings.Repeat("a", 64) + `","releaseVersion":"v3","podTemplate":` + test.body + `}`)
		var object map[string]any
		var args Args
		if err := json.Unmarshal(body, &object); err != nil {
			t.Fatal(err)
		}
		if err := input.Validate(object); (err == nil) != test.ok {
			t.Fatalf("schema disagrees for %s: %v", test.body, err)
		}
		if err := op.Decode(body, &args); (err == nil) != test.ok {
			t.Fatalf("decoder disagrees for %s: %v", test.body, err)
		}
		if test.ok && (args.PodTemplate == nil || op.Validate(args) != nil || ValidateCommand(op.Command(args)) != nil) {
			t.Fatal("lost registration body", test.body)
		}
	}
}

func TestRebaselinePreviewAndApproval(t *testing.T) {
	op, _ := Lookup("app_rebaseline")
	if !slices.Contains(EligibleTools(map[string]bool{"rebaseline": true}), op.Name) || slices.Contains(EligibleTools(map[string]bool{"adopt": true, "repair": true}), op.Name) {
		t.Fatal("tool discovery must use the dedicated rebaseline grant")
	}
	preview := Args{Input: v.Input{Target: &v.Target{Namespace: "shop", App: "orders"}, Mode: "preview", ReleaseVersion: "v2", EvidenceRefs: []string{"incident/42"}}}
	if !op.Preview(preview) || op.Validate(preview) != nil || ValidateCommand(op.Command(preview)) == nil {
		t.Fatal("a valid preview must be read-only")
	}
	input := invPropResolveSchema(t, op.Schema())
	if err := input.Validate(invPropToMap(t, preview)); err != nil {
		t.Fatal(err)
	}
	for _, mutate := range []func(*Args){
		func(a *Args) { a.RequestID = "20261229T090000Z-apply" },
		func(a *Args) { a.ApprovalDigest = strings.Repeat("a", 64) },
		func(a *Args) { a.Mode = "apply" },
		func(a *Args) { a.EvidenceRefs = []string{""} },
		func(a *Args) { a.ReleaseVersion = "bad/version" },
	} {
		args := preview
		mutate(&args)
		if op.Validate(args) == nil || input.Validate(invPropToMap(t, args)) == nil {
			t.Fatalf("invalid rebaseline arguments accepted: %+v", args)
		}
	}
	propose, _ := Lookup("approval_request")
	review := preview
	review.Mode, review.Reason, review.PreviewDigest = "rebaseline", "confirmed live artifact", strings.Repeat("c", 64)
	if err := invPropResolveSchema(t, propose.Schema()).Validate(invPropToMap(t, review)); err != nil {
		t.Fatal(err)
	}
	if err := ValidateCommand(propose.Command(review)); err != nil {
		t.Fatal(err)
	}
	review.ReleaseVersion = ""
	if err := ValidateCommand(propose.Command(review)); err == nil {
		t.Fatal("accepted an unversioned rebaseline proposal")
	}
}

func TestTemplateReconciliationContract(t *testing.T) {
	op, _ := Lookup("app_reconcile_template")
	proposal, _ := Lookup("approval_request")
	if ToolRole(op.Name) != "onboarding" || !slices.Contains(EligibleTools(map[string]bool{"reconcileTemplate": true}), op.Name) || slices.Contains(EligibleTools(map[string]bool{"adopt": true, "repair": true, "rebaseline": true}), op.Name) {
		t.Fatal("template reconciliation needs a dedicated onboarding grant")
	}
	wildcard := EligibleTools(map[string]bool{"*": true})
	if slices.Contains(wildcard, op.Name) || !slices.Contains(wildcard, "app_rebaseline") ||
		!slices.Contains(EligibleTools(map[string]bool{"*": true, "reconcileTemplate": true}), op.Name) {
		t.Fatal("a wildcard must leave template reconciliation opt-in and preserve other grants")
	}
	digest := strings.Repeat("a", 64)
	evidence := "sha256:" + digest
	var refs []string
	for _, hex := range "012345678" {
		refs = append(refs, "sha256:"+strings.Repeat(string(hex), 64))
	}
	preview := Args{Input: v.Input{Target: &v.Target{Namespace: "shop", App: "orders"}, Mode: "preview", ReleaseVersion: "v1", EvidenceRefs: []string{evidence}}}
	review := preview
	review.Mode, review.Reason, review.PreviewDigest = "reconcileTemplate", "verified both backends", digest
	apply := review
	apply.Mode, apply.ApprovalDigest = "apply", strings.Repeat("b", 64)
	for _, tc := range []struct {
		op   Operation
		args Args
	}{{op, preview}, {proposal, review}, {op, apply}} {
		input := invPropResolveSchema(t, tc.op.Schema())
		check := func(a Args, valid bool) {
			t.Helper()
			if (tc.op.Validate(a) == nil) != valid || (input.Validate(invPropToMap(t, a)) == nil) != valid || (ValidateCommand(tc.op.Command(a)) == nil) != (valid && a.Mode != "preview") {
				t.Fatalf("%s %s schema, validation or command admission mismatch for %+v (valid=%v)", tc.op.Name, a.Mode, a, valid)
			}
		}
		check(tc.args, true)
		atLimit := tc.args
		atLimit.EvidenceRefs = refs[:8]
		check(atLimit, true)
		bad := tc.args
		for _, invalid := range [][]string{nil, refs, {"build/42"}, {"sha256:" + strings.ToUpper(digest)}, {evidence, evidence}, {evidence + "0"}} {
			bad.EvidenceRefs = invalid
			check(bad, false)
		}
		bad = tc.args
		bad.ReleaseVersion = ""
		check(bad, false)
		if tc.args.Mode == "preview" {
			bad = tc.args
			bad.RequestID = "20261229T090000Z-apply"
			check(bad, false)
		} else {
			bad = tc.args
			bad.PreviewDigest = ""
			check(bad, false)
			bad = tc.args
			bad.Reason = " "
			check(bad, false)
		}
		if tc.args.Mode == "apply" {
			bad = tc.args
			bad.ApprovalDigest = ""
			check(bad, false)
		}
	}
}

func TestRebaselineResponses(t *testing.T) {
	op, _ := Lookup("app_rebaseline")
	target := v.Target{Namespace: "shop", App: "orders"}
	plan := v.RebaselinePlan{
		Target: target, Previous: v.VersionRef{Version: "v1"}, Generation: 1,
		EvidenceRefs: []string{"incident/42"}, PreviewDigest: strings.Repeat("c", 64), Allowed: true,
		RebaselineObservation: v.RebaselineObservation{
			Proposed: v.VersionRef{Version: "v2"}, LiveDigest: strings.Repeat("a", 64),
			Differences: []v.Difference{{Field: "version", Expected: "v1", Actual: "v2"}},
			Backends:    []v.BackendReadiness{{Service: "orders", Ready: 1, Required: 1, PodUIDs: []string{"pod-1"}}},
		},
	}
	args := Args{Input: v.Input{Target: &target, Mode: "preview", ReleaseVersion: "v2", EvidenceRefs: plan.EvidenceRefs}}
	data, err := json.Marshal(plan)
	if err != nil {
		t.Fatal(err)
	}
	if err := op.ValidateReply(data, args, ""); err != nil {
		t.Fatal(err)
	}
	reply := invPropToMap(t, plan)
	delete(reply, "backends")
	if err := invPropResolveSchema(t, op.OutputSchema()).Validate(reply); err == nil {
		t.Fatal("preview without backend evidence accepted")
	}
	history, _ := Lookup("release_history")
	page := map[string]any{"target": target, "state": v.ApplicationState{}, "items": []any{
		map[string]any{"runId": "run-2", "runState": "Completed", "createdAt": "2026-12-29T09:00:00Z", "result": "Rebaselined", "candidate": plan.Proposed, "from": plan.Previous, "rollbackAvailable": false,
			"outcome": v.DeliveryOutcome{DeliveryOutcome: "Rebaselined", BusinessVerdict: "NotEvaluated", Recovery: "NotRequired", ResourceVerification: "Passed", DriftStatus: "Healthy", StableVersion: "v2", RequestedVersion: "v2"}},
	}}
	if err := invPropResolveSchema(t, history.OutputSchema()).Validate(invPropToMap(t, page)); err != nil {
		t.Fatal(err)
	}

	template, _ := Lookup("app_reconcile_template")
	plan.EvidenceRefs = []string{"sha256:" + strings.Repeat("a", 64)}
	args.EvidenceRefs = plan.EvidenceRefs
	plan.Proposed.Template = &v.TemplateBinding{Policy: v.TemplatePolicy{StartupProbe: &v.HTTPStartupProbe{Path: "/health", Port: 8080}}}
	plan.Differences = append(plan.Differences, v.Difference{Field: "spec.template.spec.containers[app].startupProbe", Expected: "absent", Actual: "HTTP GET /health"})
	if err := template.ValidateReply(Must(json.Marshal(plan)), args, ""); err == nil {
		t.Fatal("accepted template preview without old and new template digests")
	}
	plan.TemplateChange = &v.TemplateChange{PreviousDigest: strings.Repeat("e", 64), ProposedDigest: strings.Repeat("f", 64)}
	if err := template.ValidateReply(Must(json.Marshal(plan)), args, ""); err != nil {
		t.Fatal(err)
	}
}

func TestCE4PercentagesMaxItems(t *testing.T) {
	app := infer(reflect.TypeFor[v.Application]())
	props := app["properties"].(schema)
	pct := props["percentages"].(schema)
	if got := pct["maxItems"]; got != 7 {
		t.Fatalf("percentages maxItems = %v, want 7 (CE-4: 10+3*7=31 <= MaxSteps=32)", got)
	}
	in := infer(reflect.TypeFor[v.Input]())["properties"].(schema)
	if got := in["evidenceRefs"].(schema)["maxItems"]; got != 8 {
		t.Fatalf("evidenceRefs maxItems = %v, want 8", got)
	}
}

func TestInboxAcceptsUnevaluatedCompletion(t *testing.T) {
	op, _ := Lookup("agent_inbox")
	page := []byte(`{"items":[{"target":{"namespace":"shop","app":"orders"},
		"cursor":"1.event","acknowledged":0,"latestSequence":1,"floor":0,
		"events":[{"id":"1.event","sequence":1,"type":"operation.completed","at":"2026-12-28T00:00:00Z",
			"summary":{"kind":"standalone_operation","businessVerdict":"NotEvaluated"}}]}]}`)
	if err := op.ValidateReply(page, Args{}, ""); err != nil {
		t.Fatal(err)
	}
}

func TestValidateCommandParity(t *testing.T) {
	hex64 := strings.Repeat("a", 64)
	hex64b := strings.Repeat("b", 64)
	tgt := &v.Target{Namespace: "shop", App: "orders"}
	img := "ghcr.io/acme/orders@sha256:" + hex64
	validCases := []v.Command{
		{Kind: "release", Input: v.Input{Target: tgt, ReleaseVersion: "v1.2.3", PreviewDigest: hex64, ExternalTaskID: "ticket/42"}},
		{Kind: "register", Input: v.Input{Target: tgt, ReleaseVersion: "v1", Image: img}},
		{Kind: "adopt", Input: v.Input{Target: tgt, ReleaseVersion: "v1", PreviewDigest: hex64, Reason: "adopt live"}},
		{Kind: "repair", Input: v.Input{Target: tgt, PreviewDigest: hex64, Reason: "fix drift"}},
		{Kind: "manage", Input: v.Input{Target: tgt, Mode: "suspended", AppDigest: hex64, Reason: "maintenance"}},
		{Kind: "propose", Input: v.Input{Target: tgt, Mode: "release", ReleaseVersion: "v1", PreviewDigest: hex64, Reason: "ship", EvidenceRefs: []string{"ci/1"}}},
		{Kind: "propose", Input: v.Input{Target: tgt, Mode: "repair", PreviewDigest: hex64, Reason: "fix", EvidenceRefs: []string{"ci/1"}}},
		{Kind: "review", Input: v.Input{Target: tgt, Mode: "withdraw", ApprovalDigest: hex64, Reason: "cancel"}},
		{Kind: "vote", Input: v.Input{RunID: "run-1", BaseRevision: 1, Epoch: 1, StepID: "gate", Iteration: 1, ApprovalDigest: hex64, Mode: "approve", Reason: "lgtm", EvidenceRefs: []string{"dash/1"}}},
		{Kind: "coordinate", Input: v.Input{RunID: "run-1", BaseRevision: 1, Epoch: 1, Mode: "claim", Reason: "owning", LeaseSeconds: 60}},
		{Kind: "coordinate", Input: v.Input{RunID: "run-1", BaseRevision: 1, Epoch: 1, Mode: "offer", Assignee: "bob", Reason: "handoff"}},
		{Kind: "delivery", Input: v.Input{Target: tgt, Mode: "isolate", EventID: "ev-1", Reason: "poison", Lane: "incident"}},
		{Kind: "delivery", Input: v.Input{Target: tgt, Mode: "replay", FromRoute: hex64, ToRoute: hex64, Reason: "retry"}},
		{Kind: "delivery", Input: v.Input{Target: tgt, Mode: "migrate", FromRoute: hex64, ToRoute: hex64b, Reason: "new hook"}},
		{Kind: "inboxAck", Input: v.Input{Target: tgt, Cursor: "c-1", Subscription: "ops", ReconcileDigest: hex64}},
		{Kind: "subscribe", Input: v.Input{Target: tgt, Subscription: "ops", EventTypes: []string{"release.completed"}, Cursor: "latest"}},
		{Kind: "unsubscribe", Input: v.Input{Target: tgt, Subscription: "_inbox"}},
		{Kind: "operation", Input: v.Input{Target: tgt, Action: &v.Action{Type: "rollback", SourceRunID: "run-old"}, Timeout: 60}},
		{Kind: "control", Input: v.Input{RunID: "run-1", BaseRevision: 1, Epoch: 1, Control: "takeover", LeaseSeconds: 120, CancelActive: true}},
		{Kind: "control", Input: v.Input{RunID: "run-1", BaseRevision: 1, Epoch: 1, Control: "resolve", OperationID: "op-1", Resolution: "Succeeded", Evidence: "confirmed"}},
		{Kind: "decide", Input: v.Input{RunID: "run-1", BaseRevision: 1, Epoch: 1, StepID: "gate", Iteration: 1, Decision: "continue", BusinessVerdict: "Passed", Reason: "green", EvidenceRefs: []string{"m/1"}}},
	}
	for _, cmd := range validCases {
		if err := ValidateCommand(cmd); err != nil {
			t.Errorf("valid %s rejected: %v", cmd.Kind, err)
		}
	}
	invalidCases := []struct {
		name string
		cmd  v.Command
	}{
		{"unknown-kind", v.Command{Kind: "bogus"}},
		{"rebaseline-without-evidence", v.Command{Kind: "rebaseline", Input: v.Input{Target: tgt, Mode: "apply", ReleaseVersion: "v2", PreviewDigest: hex64, Reason: "updated"}}},
		{"rebaseline-blank-reference", v.Command{Kind: "rebaseline", Input: v.Input{Target: tgt, Mode: "apply", ReleaseVersion: "v2", PreviewDigest: hex64, Reason: "updated", EvidenceRefs: []string{" "}}}},
		{"unexpected-field", v.Command{Kind: "repair", Input: v.Input{Target: tgt, PreviewDigest: hex64, Reason: "x", Image: img}}},
		{"bad-ext-task-kind", v.Command{Kind: "repair", Input: v.Input{Target: tgt, PreviewDigest: hex64, Reason: "x", ExternalTaskID: "t1"}}},
		{"propose-repair-version", v.Command{Kind: "propose", Input: v.Input{Target: tgt, Mode: "repair", ReleaseVersion: "v1", PreviewDigest: hex64, Reason: "x", EvidenceRefs: []string{"a"}}}},
		{"vote-withdraw", v.Command{Kind: "vote", Input: v.Input{RunID: "r", BaseRevision: 1, Epoch: 1, StepID: "s", Iteration: 1, ApprovalDigest: hex64, Mode: "withdraw", Reason: "x", EvidenceRefs: []string{"a"}}}},
		{"coord-bad-lease", v.Command{Kind: "coordinate", Input: v.Input{RunID: "r", BaseRevision: 1, Epoch: 1, Mode: "release", Reason: "x", LeaseSeconds: 60}}},
		{"coord-offer-space", v.Command{Kind: "coordinate", Input: v.Input{RunID: "r", BaseRevision: 1, Epoch: 1, Mode: "offer", Assignee: "a b", Reason: "x"}}},
		{"delivery-migrate-event", v.Command{Kind: "delivery", Input: v.Input{Target: tgt, Mode: "migrate", FromRoute: hex64, ToRoute: hex64b, EventID: "e1", Reason: "x"}}},
		{"subscribe-inbox", v.Command{Kind: "subscribe", Input: v.Input{Target: tgt, Subscription: "_inbox"}}},
		{"subscribe-dup-event", v.Command{Kind: "subscribe", Input: v.Input{Target: tgt, Subscription: "s1", EventTypes: []string{"release.completed", "release.completed"}}}},
		{"register-unpinned", v.Command{Kind: "register", Input: v.Input{Target: tgt, ReleaseVersion: "v1", Image: "nginx:latest"}}},
		{"op-delegated-wait", v.Command{Kind: "operation", Input: v.Input{RunID: "r1", BaseRevision: 1, Epoch: 1, Action: &v.Action{Type: "wait"}}}},
		{"control-bad-cancel", v.Command{Kind: "control", Input: v.Input{RunID: "r1", BaseRevision: 1, Epoch: 1, Control: "resume", CancelActive: true}}},
		{"verdict-mismatch", v.Command{Kind: "decide", Input: v.Input{RunID: "r1", BaseRevision: 1, Epoch: 1, StepID: "s", Iteration: 1, Decision: "continue", BusinessVerdict: "Failed", Reason: "bad", EvidenceRefs: []string{"e"}}}},
		{"lease-on-continue", v.Command{Kind: "decide", Input: v.Input{RunID: "r1", BaseRevision: 1, Epoch: 1, StepID: "s", Iteration: 1, Decision: "continue", LeaseSeconds: 10}}},
	}
	for _, tc := range invalidCases {
		err := ValidateCommand(tc.cmd)
		var fault *v.Error
		if !errors.As(err, &fault) || fault.Status != 422 || fault.Code != "INVALID_PLAN" {
			t.Errorf("%s: expected 422 INVALID_PLAN, got %v", tc.name, err)
		}
	}
}

func TestDecodeAndValidateZeroAlloc(t *testing.T) {
	op, _ := Lookup("operation_submit")
	var args Args
	if err := op.Decode([]byte(`{"target":{"namespace":"shop","app":"orders"},"action":{"type":"job","template":"smoke"}}`), &args); err != nil {
		t.Fatal(err)
	}
	if err := op.Decode([]byte(`null`), &args); err == nil {
		t.Fatal("accepted null")
	}
	if err := op.Decode([]byte(`{"action":{"type":"job","template":"smoke","name":"extra"}}`), &args); err == nil {
		t.Fatal("accepted extra job field")
	}
	var fault *v.Error
	err := op.Decode([]byte(`{"action":{"type":"job","template":"smoke","name":"extra"}}`), &args)
	if !errors.As(err, &fault) || fault.Code != "INVALID_PLAN" {
		t.Fatalf("expected INVALID_PLAN for extra job field, got %v", err)
	}
	relOp, _ := Lookup("release_submit")
	hex64 := strings.Repeat("a", 64)
	relArgs := Args{Input: v.Input{Target: &v.Target{Namespace: "shop", App: "orders"}, ReleaseVersion: "v1.0.0", PreviewDigest: hex64}}
	if allocs := testing.AllocsPerRun(100, func() {
		if err := relOp.Validate(relArgs); err != nil {
			t.Fatal(err)
		}
	}); allocs != 0 {
		t.Fatalf("Operation.Validate allocated %v times, want 0", allocs)
	}
	cmd := relOp.Command(relArgs)
	if allocs := testing.AllocsPerRun(100, func() {
		if err := ValidateCommand(cmd); err != nil {
			t.Fatal(err)
		}
	}); allocs != 0 {
		t.Fatalf("ValidateCommand allocated %v times, want 0", allocs)
	}
}

func TestOpenAPIAndSchemaConcurrency(t *testing.T) {
	var wg sync.WaitGroup
	for _, ver := range []string{"v1", "v2", "v3", "v4"} {
		wg.Go(func() {
			doc := OpenAPI(ver)
			if doc["info"].(schema)["version"] != ver {
				t.Errorf("version mismatch: %v", doc["info"])
			}
			for _, op := range Operations {
				if op.Schema()["type"] != "object" || op.OutputSchema()["type"] != "object" {
					t.Errorf("invalid schema for %s", op.Name)
				}
			}
		})
	}
	wg.Wait()
}

func TestIssue1MultiPortActionAndAppSchemas(t *testing.T) {
	actSchema := invPropResolveSchema(t, infer(reflect.TypeFor[v.Action]()))
	validActions := []map[string]any{
		{"type": "deploy", "name": "rgnix", "image": "rgnix:v2", "replicas": 2, "track": "green", "port": 8080},
		{"type": "deploy", "name": "rgnix", "image": "rgnix:v2", "replicas": 2, "track": "green", "ports": []any{
			map[string]any{"name": "http", "port": 80, "containerPort": 8080, "targetPortName": "http"},
			map[string]any{"name": "https", "port": 443, "containerPort": 8443, "targetPortName": "https"},
		}},
		{"type": "service", "name": "rgnix-public", "track": "green", "port": 80, "targetPort": 8080},
		{"type": "service", "name": "rgnix-public", "track": "green", "localTrafficMode": "preserveNodes", "ports": []any{
			map[string]any{"name": "http", "port": 80, "containerPort": 8080},
		}},
		{"type": "endpoints", "name": "rgnix-public", "minReady": 2, "ports": []any{
			map[string]any{"name": "http", "port": 80, "containerPort": 8080},
		}},
	}
	for i, a := range validActions {
		if err := actSchema.Validate(a); err != nil {
			t.Errorf("valid action[%d] rejected by schema: %v", i, err)
		}
	}
	invalidActions := []map[string]any{
		{"type": "deploy", "name": "rgnix", "image": "rgnix:v2", "replicas": 2, "track": "green"},
		{"type": "deploy", "name": "rgnix", "image": "rgnix:v2", "replicas": 2, "track": "green", "port": 8080, "ports": []any{map[string]any{"port": 80, "containerPort": 8080}}},
		{"type": "service", "name": "rgnix-public", "track": "green"},
		{"type": "service", "name": "rgnix-public", "track": "green", "port": 80, "ports": []any{map[string]any{"port": 80, "containerPort": 8080}}},
		{"type": "service", "name": "rgnix-public", "track": "green", "targetPort": 8080, "ports": []any{map[string]any{"port": 80, "containerPort": 8080}}},
		{"type": "service", "name": "rgnix-public", "track": "green", "localTrafficMode": "bogus", "ports": []any{map[string]any{"port": 80, "containerPort": 8080}}},
	}
	for i, a := range invalidActions {
		if err := actSchema.Validate(a); err == nil {
			t.Errorf("invalid action[%d] accepted by schema: %v", i, a)
		}
	}
	// app_inspect output schema includes optional services: []string.
	op, _ := Lookup("app_inspect")
	props := op.successSchema()["properties"].(schema)
	if props["services"] == nil {
		t.Fatal("app_inspect output schema missing services property")
	}
}

func TestStatefulApprovalRunAssessAndBundleContracts(t *testing.T) {
	hex64 := strings.Repeat("a", 64)
	tgt := &v.Target{Namespace: "data", App: "redis"}

	// 1. approval_request mode=operation (both operationTemplate and action variants)
	proposeOp, ok := Lookup("approval_request")
	if !ok {
		t.Fatal("missing approval_request")
	}
	proposeSchema := invPropResolveSchema(t, proposeOp.Schema())
	validOpProposals := []Args{
		{Input: v.Input{Target: tgt, Mode: "operation", OperationTemplate: "redis-stepdown", Reason: "step down primary before partition 0", EvidenceRefs: []string{"prom/repl-lag-0"}}},
		{Input: v.Input{Target: tgt, Mode: "operation", Action: &v.Action{Type: "job", Template: "redis-stepdown"}, Reason: "step down primary", EvidenceRefs: []string{"prom/1"}}},
		{Input: v.Input{Target: tgt, Mode: "operation", OperationTemplate: "pvc-expand", PreviewDigest: hex64, Reason: "expand pvc", EvidenceRefs: []string{"alert/disk-85"}}},
		{Input: v.Input{Target: &v.Target{Namespace: "shop", App: "infra"}, Mode: "bundle", BundleVersion: "v1.0.0", PreviewDigest: hex64, Reason: "apply infra bundle", EvidenceRefs: []string{"ci/run-9"}}},
		{Input: v.Input{Target: &v.Target{Namespace: "shop", App: "infra"}, Mode: "bundleRepair", PreviewDigest: hex64, Reason: "repair bundle drift", EvidenceRefs: []string{"patrol/1"}}},
	}
	for i, a := range validOpProposals {
		if err := proposeSchema.Validate(invPropToMap(t, a)); err != nil {
			t.Fatalf("valid proposal[%d] rejected by schema: %v", i, err)
		}
		if err := proposeOp.Validate(a); err != nil {
			t.Fatalf("valid proposal[%d] rejected by Validate: %v", i, err)
		}
		if err := ValidateCommand(proposeOp.Command(a)); err != nil {
			t.Fatalf("valid proposal[%d] rejected by ValidateCommand: %v", i, err)
		}
	}
	invalidOpProposals := []Args{
		{Input: v.Input{Target: tgt, Mode: "operation", Reason: "missing template and action", EvidenceRefs: []string{"ci/1"}}},
		{Input: v.Input{Target: tgt, Mode: "operation", OperationTemplate: "redis-stepdown", Action: &v.Action{Type: "job", Template: "redis-stepdown"}, Reason: "both template and action forbidden", EvidenceRefs: []string{"ci/1"}}},
		{Input: v.Input{Target: tgt, Mode: "operation", Action: &v.Action{Type: ""}, Reason: "empty action type", EvidenceRefs: []string{"ci/1"}}},
		{Input: v.Input{Target: tgt, Mode: "operation", Action: &v.Action{Type: "rollback", SourceRunID: "run-1"}, Reason: "rollback forbidden in operation proposal", EvidenceRefs: []string{"ci/1"}}},
		{Input: v.Input{Target: tgt, Mode: "operation", Action: &v.Action{Type: "statefulPatch", Name: "redis"}, Reason: "internal statefulPatch forbidden", EvidenceRefs: []string{"ci/1"}}},
		{Input: v.Input{Target: tgt, Mode: "operation", Action: &v.Action{Type: "bundleApply", Name: "infra"}, Reason: "internal bundleApply forbidden", EvidenceRefs: []string{"ci/1"}}},
		{Input: v.Input{Target: tgt, Mode: "operation", OperationTemplate: "redis-stepdown", ReleaseVersion: "v1", Reason: "no releaseVersion allowed", EvidenceRefs: []string{"ci/1"}}},
		{Input: v.Input{Target: tgt, Mode: "release", ReleaseVersion: "v1", OperationTemplate: "redis-stepdown", PreviewDigest: hex64, Reason: "template forbidden on release", EvidenceRefs: []string{"ci/1"}}},
		{Input: v.Input{Target: tgt, Mode: "bundle", PreviewDigest: hex64, Reason: "missing bundleVersion", EvidenceRefs: []string{"ci/1"}}},
	}
	for i, a := range invalidOpProposals {
		if proposeSchema.Validate(invPropToMap(t, a)) == nil || proposeOp.Validate(a) == nil || ValidateCommand(proposeOp.Command(a)) == nil {
			t.Fatalf("invalid proposal[%d] accepted: %+v", i, a)
		}
	}

	// 2. run_review mode=assess (allowed with assess grant, optional approvalDigest, recommendation + summary)
	if !slices.Contains(EligibleTools(map[string]bool{"assess": true}), "run_review") {
		t.Fatal("assess grant must make run_review discoverable")
	}
	reviewOp, _ := Lookup("run_review")
	reviewSchema := invPropResolveSchema(t, reviewOp.Schema())
	assessArgs := Args{Input: v.Input{
		RunID: "run-1", BaseRevision: 1, Epoch: 1, StepID: "reviewPartition-4", Iteration: 1,
		Mode: "assess", Recommendation: v.RecommendationProceed, Summary: "pod-4 replication lag 0ms, error rate 0%",
		Reason: "checked prometheus and redis info", EvidenceRefs: []string{"prom/redis-lag-0"},
	}}
	if err := reviewSchema.Validate(invPropToMap(t, assessArgs)); err != nil {
		t.Fatalf("valid assess rejected by schema: %v", err)
	}
	if err := reviewOp.Validate(assessArgs); err != nil {
		t.Fatalf("valid assess rejected by Validate: %v", err)
	}
	if err := ValidateCommand(reviewOp.Command(assessArgs)); err != nil {
		t.Fatalf("valid assess rejected by ValidateCommand: %v", err)
	}
	// Approve without approvalDigest or with recommendation must be rejected.
	badApprove1 := assessArgs
	badApprove1.Mode, badApprove1.Recommendation, badApprove1.Summary = "approve", "", ""
	if reviewSchema.Validate(invPropToMap(t, badApprove1)) == nil || reviewOp.Validate(badApprove1) == nil || ValidateCommand(reviewOp.Command(badApprove1)) == nil {
		t.Fatal("approve without approvalDigest accepted")
	}
	badApprove2 := badApprove1
	badApprove2.ApprovalDigest, badApprove2.Recommendation = hex64, v.RecommendationProceed
	if reviewSchema.Validate(invPropToMap(t, badApprove2)) == nil || reviewOp.Validate(badApprove2) == nil || ValidateCommand(reviewOp.Command(badApprove2)) == nil {
		t.Fatal("approve with recommendation accepted")
	}

	// 3. Bundle MCP role & catalog & preview/apply contracts.
	bundleOps, err := Catalog("bundle")
	if err != nil {
		t.Fatalf("Catalog(bundle) failed: %v", err)
	}
	var bundleNames []string
	for _, op := range bundleOps {
		if ToolRole(op.Name) == "bundle" {
			bundleNames = append(bundleNames, op.Name)
		}
	}
	slices.Sort(bundleNames)
	wantBundles := []string{"bundle_adopt", "bundle_inspect", "bundle_list", "bundle_plan", "bundle_register", "bundle_repair", "bundle_rollback", "bundle_submit"}
	if !slices.Equal(bundleNames, wantBundles) {
		t.Fatalf("bundle role tools = %v, want %v", bundleNames, wantBundles)
	}
	adoptOp, _ := Lookup("bundle_adopt")
	adoptPreview := Args{Input: v.Input{Target: &v.Target{Namespace: "shop", App: "infra"}, Mode: "preview", BundleVersion: "v1.0.0"}}
	if !adoptOp.Preview(adoptPreview) || adoptOp.Validate(adoptPreview) != nil || ValidateCommand(adoptOp.Command(adoptPreview)) == nil {
		t.Fatal("bundle_adopt preview must be read-only")
	}
	// Verify BundlePreview response validates against bundle_plan OutputSchema.
	planOp, _ := Lookup("bundle_plan")
	prev := v.BundlePreview{
		Target: v.Target{Namespace: "shop", App: "infra"}, Mode: "apply", BundleVersion: "v1.0.0",
		BundleDigest: "sha256:" + hex64, Allowed: true, PreviewDigest: hex64,
		Diffs:    []v.BundleResourceDiff{{GVK: v.GVK{Version: "v1", Kind: "ConfigMap"}, Namespace: "shop", Name: "cfg", AfterDigest: hex64, Op: v.BundleOpCreate}},
		Findings: []v.Finding{},
	}
	if err := planOp.ValidateReply(Must(json.Marshal(prev)), Args{Namespace: "shop", App: "infra", Input: v.Input{BundleVersion: "v1.0.0"}}, ""); err != nil {
		t.Fatalf("bundle_plan ValidateReply failed: %v", err)
	}

	proposal := Args{Input: v.Input{Target: &prev.Target, Mode: "bundleRollback", BundleVersion: prev.BundleVersion,
		PreviewDigest: hex64, Reason: "revert", EvidenceRefs: []string{"ci/revert"}}}
	rollback, _ := Lookup("bundle_rollback")
	cmd := Args{Input: v.Input{Target: &prev.Target, BundleVersion: prev.BundleVersion, PreviewDigest: hex64,
		ApprovalDigest: hex64, Reason: "revert", Prune: true}}
	if proposeOp.Validate(proposal) != nil || ValidateCommand(proposeOp.Command(proposal)) != nil ||
		rollback.Validate(cmd) != nil || ValidateCommand(rollback.Command(cmd)) != nil {
		t.Fatal("reviewed rollback cleanup rejected")
	}
	for _, clear := range []func(*Args){
		func(a *Args) { a.ApprovalDigest = "" },
		func(a *Args) { a.PreviewDigest = "" },
		func(a *Args) { a.BundleVersion = "" },
	} {
		bad := cmd
		clear(&bad)
		if rollback.Validate(bad) == nil || ValidateCommand(rollback.Command(bad)) == nil {
			t.Fatalf("unbound rollback cleanup accepted: %+v", bad)
		}
	}

	// 4. identity_get reply with isHuman + principalClass validates.
	idOp, _ := Lookup("identity_get")
	idRaw := Must(json.Marshal(Identity{Subject: "oidc:alice@example.com", Cluster: "prod", IsHuman: true, PrincipalClass: v.PrincipalClassHuman}))
	if err := idOp.ValidateReply(idRaw, Args{}, ""); err != nil {
		t.Fatalf("identity_get ValidateReply failed: %v", err)
	}
}

func BenchmarkContractHotPaths(b *testing.B) {
	op, _ := Lookup("release_submit")
	hex64 := strings.Repeat("a", 64)
	args := Args{Input: v.Input{Target: &v.Target{Namespace: "shop", App: "orders"}, ReleaseVersion: "v1.0.0", PreviewDigest: hex64}}
	cmd := op.Command(args)
	raw := []byte(`{"target":{"namespace":"shop","app":"orders"},"releaseVersion":"v1.0.0","previewDigest":"` + hex64 + `"}`)
	b.Run("Schema", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if op.Schema() == nil {
				b.Fatal("nil")
			}
		}
	})
	b.Run("OpenAPI", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if OpenAPI("v1") == nil {
				b.Fatal("nil")
			}
		}
	})
	b.Run("Validate", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if err := op.Validate(args); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("ValidateCommand", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if err := ValidateCommand(cmd); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("Decode", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			var dst Args
			if err := op.Decode(raw, &dst); err != nil {
				b.Fatal(err)
			}
		}
	})
}
