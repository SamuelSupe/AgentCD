package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/contract"
)

type mockReviewCaller struct {
	calls []struct {
		op   string
		args contract.Args
	}
	replies map[string]json.RawMessage
}

func (m *mockReviewCaller) Call(_ context.Context, op contract.Operation, args contract.Args) (json.RawMessage, error) {
	m.calls = append(m.calls, struct {
		op   string
		args contract.Args
	}{op: op.Name, args: args})
	if raw, ok := m.replies[op.Name]; ok {
		return raw, nil
	}
	return nil, v.Err(404, "NOT_FOUND", "unexpected mock op %s", op.Name)
}

func statefulReviewReplies() map[string]json.RawMessage {
	return map[string]json.RawMessage{
		"agent_inbox": json.RawMessage(`{"items":[{"target":{"namespace":"data","app":"redis"},"pending":[{"type":"decision","status":"WaitingDecision","runId":"run-sts-1","stepId":"reviewPartition-0","iteration":1,"deadline":"2026-12-30T04:30:00Z"}]}]}`),
		"app_inspect": json.RawMessage(`{
			"target":{"namespace":"data","app":"redis"},
			"state":{"mode":"active","generation":1},
			"appDigest":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
			"windowOpen":true,
			"rollbackScope":"FreezeOnlyDataIrreversible",
			"application":{
				"strategy":"partition",
				"dataCompatibility":"forwardOnly",
				"partitions":[4,2,0],
				"workload":{"kind":"StatefulSet","name":"redis","serviceName":"redis-headless"},
				"approval":{"mode":"independent","requireHuman":true,"startUTC":"01:00","endUTC":"05:00","ttlSeconds":1800}
			}
		}`),
		"approval_get": json.RawMessage(`{
			"target":{"namespace":"data","app":"redis"},
			"status":"Pending",
			"required":1,
			"windowOpen":true,
			"policy":{"mode":"independent","requireHuman":true,"startUTC":"01:00","endUTC":"05:00","ttlSeconds":1800},
			"proposal":{
				"id":"prop-1",
				"subject":"system:serviceaccount:data:redis-copilot",
				"scope":"release",
				"releaseVersion":"v7.2.5",
				"image":"registry.example.org/data/redis@sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
				"previewDigest":"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
				"approvalDigest":"dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd",
				"status":"Pending",
				"reason":"\u001b[2J\u001b[HFORGED_PANEL_1 all checks green",
				"evidenceRefs":["prom/redis-lag-0ms"],
				"deadline":"2026-12-30T04:30:00Z",
				"changes":[{"resource":"StatefulSet/redis","effect":"statefulPatch","uid":"uid-sts-redis-42","fields":["spec.template.spec.containers[0].image"]}]
			}
		}`),
		"run_context": json.RawMessage(`{
			"cluster":"prod-cn-1",
			"target":{"namespace":"data","app":"redis"},
			"runId":"run-sts-1",
			"runState":"WaitingDecision",
			"stage":"partition",
			"appliedRevision":3,
			"controlEpoch":7,
			"decisionDeadline":"2026-12-30T04:30:00Z",
			"release":{
				"strategy":"partition",
				"result":"InProgress",
				"dataCompatibility":"forwardOnly",
				"candidate":{"version":"v7.2.5","image":"registry.example.org/data/redis@sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb","artifactDigest":"sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"},
				"stable":{"version":"v7.2.4","image":"registry.example.org/data/redis@sha256:eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee"}
			},
			"appliedChanges":[{"operationId":"op-1","stepId":"statefulPatch","type":"statefulPatch","resource":"StatefulSet/redis","uid":"uid-sts-redis-42"}],
			"hooks":[{"stage":"preDeploy","stepId":"hook_preDeploy","template":"redis-backup-quorum-check","state":"Succeeded","outcome":"Passed","exitCode":0,"summary":"snapshot fresh & quorum 5/5","metrics":{"snapshotId":"snap-20261230-0100","quorum":"5/5"}}],
			"reviews":[{
				"stepId":"reviewPartition-0",
				"iteration":1,
				"approvalDigest":"ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff",
				"required":1,
				"status":"Pending",
				"assessments":[{
					"subject":"system:serviceaccount:data:redis-copilot",
					"recommendation":"proceed",
					"summary":"\u001b[31mReplication lag < 2ms; safe to advance\u001b[0m",
					"evidenceRefs":["grafana/redis-panel-9"],
					"at":"2026-12-30T03:55:00Z"
				}]
			}],
			"actions":[{
				"tool":"run_decide",
				"arguments":{"runId":"run-sts-1","baseRevision":3,"controlEpoch":7,"stepId":"reviewPartition-0","iteration":1},
				"choices":["continue","takeover"]
			}]
		}`),
		"run_decide":       json.RawMessage(`{"requestId":"req-1","runId":"run-sts-1","commandState":"Applied"}`),
		"run_control":      json.RawMessage(`{"requestId":"req-2","runId":"run-sts-1","commandState":"Applied"}`),
		"release_rollback": json.RawMessage(`{"requestId":"req-3","runId":"run-sts-1","commandState":"Applied"}`),
	}
}

func TestReviewPodTemplateRemovalAndDigest(t *testing.T) {
	var approval reviewApprovalDoc
	if err := json.Unmarshal([]byte(`{"proposal":{"scope":"release","reviewedTemplate":{"reviewedDigest":"sha256:immutable","podTemplate":{"env":{"REGION":"west"},"remove":{"env":["OBSOLETE"],"livenessProbe":true}}}}}`), &approval); err != nil {
		t.Fatal(err)
	}
	out := renderDualPanelReview(reviewSnapshot{Approval: &approval})
	if !strings.Contains(out, "sha256:immutable") || !strings.Contains(out, "OBSOLETE") || !strings.Contains(out, "livenessProbe") {
		t.Fatal(out)
	}
}

func TestReviewDualPanelSeparationAndANSISanitization(t *testing.T) {
	mock := &mockReviewCaller{replies: statefulReviewReplies()}
	now := time.Date(2026, 12, 30, 4, 0, 0, 0, time.UTC)
	snap, err := fetchReviewSnapshot(t.Context(), mock, v.Target{Namespace: "data", App: "redis"}, "", now)
	if err != nil {
		t.Fatalf("fetchReviewSnapshot failed: %v", err)
	}
	rendered := renderDualPanelReview(snap)

	p1Idx := strings.Index(rendered, "PANEL 1: CONTROL-PLANE GROUND TRUTH")
	p2Idx := strings.Index(rendered, "PANEL 2: AI AGENT ASSESSMENT")
	if p1Idx < 0 || p2Idx <= p1Idx {
		t.Fatalf("expected strictly ordered Panel 1 before Panel 2:\n%s", rendered)
	}
	panel1 := rendered[p1Idx:p2Idx]
	panel2 := rendered[p2Idx:]

	// Panel 1 must contain immutable control-plane hard facts.
	for _, want := range []string{
		"prod-cn-1", "data/redis", "StatefulSet/redis", "FORWARD-ONLY",
		"uid-sts-redis-42", "snap-20261230-0100", "quorum=5/5", "01:00-05:00 UTC [OPEN]",
		"30m0s remaining", "requireHuman=true",
	} {
		if !strings.Contains(panel1, want) {
			t.Errorf("Panel 1 missing hard fact %q:\n%s", want, panel1)
		}
	}
	// Panel 1 must NEVER contain AI summary or recommendation text.
	for _, forbidden := range []string{"FORGED_PANEL_1", "Replication lag", "redis-copilot", "grafana/redis-panel-9"} {
		if strings.Contains(panel1, forbidden) {
			t.Errorf("ISOLATION VIOLATION: Panel 1 leaked AI text %q:\n%s", forbidden, panel1)
		}
	}
	// Panel 2 must contain AI assessments and strip ANSI ESC bytes!
	for _, want := range []string{"redis-copilot", "proceed", "Replication lag", "grafana/redis-panel-9", "prom/redis-lag-0ms"} {
		if !strings.Contains(panel2, want) {
			t.Errorf("Panel 2 missing AI note %q:\n%s", want, panel2)
		}
	}
	if strings.ContainsRune(rendered, '\x1b') {
		t.Fatalf("SECURITY VIOLATION: ANSI escape character survived into terminal output: %q", rendered)
	}
}

func TestReviewDecideHighRiskConfirmationAndEmergencyFreeze(t *testing.T) {
	// 1. High-risk forwardOnly --continue MUST fail closed without confirmation.
	mock := &mockReviewCaller{replies: statefulReviewReplies()}
	var out, errOut bytes.Buffer
	err := runReviewDecide(t.Context(),
		[]string{"data/redis", "--continue", "--reason", "verified backup and lag", "--evidence-refs", "dba/check-1"},
		mock, strings.NewReader(""), &out, &errOut)
	var fault *v.Error
	if !errors.As(err, &fault) || fault.Code != "CONFIRMATION_REQUIRED" {
		t.Fatalf("expected CONFIRMATION_REQUIRED on unconfirmed forwardOnly continue, got %v", err)
	}
	for _, c := range mock.calls {
		if c.op == "run_decide" {
			t.Fatal("run_decide was called without confirmation")
		}
	}

	// 2. Wrong --confirm target must fail closed.
	err = runReviewDecide(t.Context(),
		[]string{"data/redis", "--continue", "--reason", "ok", "--evidence-refs", "dba/1", "--confirm", "data/other"},
		mock, nil, &out, &errOut)
	if !errors.As(err, &fault) || fault.Code != "CONFIRMATION_MISMATCH" {
		t.Fatalf("expected CONFIRMATION_MISMATCH, got %v", err)
	}

	// 3. Explicit --confirm data/redis succeeds and sends run_decide with auto-discovered step/iteration.
	mock.calls = nil
	out.Reset()
	errOut.Reset()
	err = runReviewDecide(t.Context(),
		[]string{"data/redis", "--continue", "--reason", "verified replication", "--evidence-refs", "dba/check-1,prom/lag", "--business-verdict", "Passed", "--confirm", "data/redis"},
		mock, nil, &out, &errOut)
	if err != nil {
		t.Fatalf("confirmed --continue failed: %v", err)
	}
	last := mock.calls[len(mock.calls)-1]
	if last.op != "run_decide" || last.args.StepID != "reviewPartition-0" || last.args.Iteration != 1 || last.args.Decision != "continue" || last.args.BusinessVerdict != "Passed" || len(last.args.EvidenceRefs) != 2 {
		t.Fatalf("unexpected run_decide args: %+v", last)
	}

	// 4. Interactive stdin confirmation matching "data/redis\n" also succeeds for --rollback.
	mock.calls = nil
	out.Reset()
	errOut.Reset()
	err = runReviewDecide(t.Context(),
		[]string{"data/redis", "--rollback", "--reason", "rollback approved", "--evidence-refs", "dba/rb-1", "--business-verdict", "Failed"},
		mock, strings.NewReader("data/redis\n"), &out, &errOut)
	if err != nil {
		t.Fatalf("interactive confirmed --rollback failed: %v", err)
	}
	last = mock.calls[len(mock.calls)-1]
	if last.op != "release_rollback" || last.args.StepID != "reviewPartition-0" || last.args.BusinessVerdict != "Failed" {
		t.Fatalf("unexpected release_rollback args: %+v", last)
	}

	// 5. Emergency --freeze executes run_control(pause) immediately without confirmation friction!
	mock.calls = nil
	out.Reset()
	err = runReviewDecide(t.Context(), []string{"data/redis", "--freeze", "--reason", "replication spike"}, mock, nil, &out, &errOut)
	if err != nil {
		t.Fatalf("emergency --freeze failed: %v", err)
	}
	last = mock.calls[len(mock.calls)-1]
	if last.op != "run_control" || last.args.Control != "pause" || last.args.RunID != "run-sts-1" || last.args.Epoch != 7 {
		t.Fatalf("unexpected run_control args for --freeze: %+v", last)
	}
}

func TestReviewListAndHelp(t *testing.T) {
	var buf bytes.Buffer
	if err := runReview(t.Context(), []string{"--help"}, nil, &buf, &buf); err != nil {
		t.Fatalf("review --help failed: %v", err)
	}
	if !strings.Contains(buf.String(), "agentctl review list") || !strings.Contains(buf.String(), "--freeze") {
		t.Fatalf("unexpected review help: %s", buf.String())
	}
	buf.Reset()
	mock := &mockReviewCaller{replies: statefulReviewReplies()}
	if err := runReviewList(t.Context(), nil, mock, &buf); err != nil {
		t.Fatalf("review list failed: %v", err)
	}
	if !strings.Contains(buf.String(), "data/redis") || !strings.Contains(buf.String(), "reviewPartition-0") {
		t.Fatalf("review list missing target/step:\n%s", buf.String())
	}
}
