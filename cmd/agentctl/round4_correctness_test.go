package main

import (
	"bytes"
	"encoding/json"
	"slices"
	"strings"
	"testing"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/contract"
	"agentcd/internal/workflow"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/kubernetes/fake"
	"sigs.k8s.io/yaml"
)

func TestRound4ReviewTargetMismatchBundlePanelWaitingGateAndFreezeID(t *testing.T) {
	// 1. Cross-target --run-id MUST fail with TARGET_MISMATCH before any mutation.
	mcMismatch := &round2MockCaller{
		fn: func(op string, args contract.Args) (json.RawMessage, error) {
			switch op {
			case "app_inspect":
				return json.RawMessage(`{"target":{"namespace":"staging","app":"api"},"application":{"strategy":"blueGreen"}}`), nil
			case "approval_get":
				return nil, v.Err(404, "NOT_FOUND", "none")
			case "run_context":
				return json.RawMessage(`{"target":{"namespace":"prod","app":"payments"},"runId":"run-prod-1","runState":"WaitingDecision","appliedRevision":1,"controlEpoch":1}`), nil
			default:
				return nil, v.Err(500, "UNEXPECTED", "unexpected call %s", op)
			}
		},
	}
	err := runReviewDecide(t.Context(), []string{"staging/api", "--rollback", "--run-id", "run-prod-1", "--confirm", "staging/api"}, mcMismatch, strings.NewReader(""), &bytes.Buffer{}, &bytes.Buffer{})
	if err == nil || !strings.Contains(err.Error(), "prod/payments") {
		t.Fatalf("expected TARGET_MISMATCH rejecting cross-target --run-id, got %v", err)
	}

	// 2. reviewContextDoc must preserve run_context.bundle (Candidate, Prune, DeferredDryRun) in Panel 1 & highRiskReasons.
	mcBundle := &round2MockCaller{
		fn: func(op string, args contract.Args) (json.RawMessage, error) {
			switch op {
			case "app_inspect":
				return nil, v.Err(404, "NOT_FOUND", "not app")
			case "bundle_inspect":
				return json.RawMessage(`{"target":{"namespace":"shop","app":"infra"},"state":{"mode":"active","lastRunId":"run-b1"}}`), nil
			case "approval_get":
				return nil, v.Err(404, "NOT_FOUND", "none")
			case "agent_inbox", "run_list":
				return json.RawMessage(`{"items":[]}`), nil
			case "run_context":
				return json.RawMessage(`{
					"target":{"namespace":"shop","app":"infra"},
					"runId":"run-b1",
					"runState":"WaitingDecision",
					"appliedRevision":1,
					"controlEpoch":2,
					"bundle":{
						"prune":true,
						"candidate":{
							"version":"v2",
							"digest":"sha256:1111111111111111111111111111111111111111111111111111111111111111",
							"resources":[{"gvk":{"version":"v1","kind":"ConfigMap"},"namespace":"shop","name":"cfg","deferredDryRun":true}]
						},
						"summary":{
							"diffs":[{"gvk":{"version":"v1","kind":"ConfigMap"},"namespace":"shop","name":"cfg","op":"create","deferredDryRun":true}]
						}
					}
				}`), nil
			default:
				return nil, v.Err(404, "NOT_FOUND", "unexpected %s", op)
			}
		},
	}
	var showOut bytes.Buffer
	if err := runReviewShow(t.Context(), []string{"shop/infra"}, mcBundle, &showOut); err != nil {
		t.Fatalf("review show failed: %v", err)
	}
	rendered := showOut.String()
	for _, want := range []string{"Bundle Candidate:", "prune=true", "[DEFERRED DRY-RUN]"} {
		if !strings.Contains(rendered, want) {
			t.Fatalf("Panel 1 missing %q:\n%s", want, rendered)
		}
	}

	// 3. Non-404 errors on bundle_inspect / approval_get must NOT be swallowed.
	mcErr := &round2MockCaller{
		fn: func(op string, args contract.Args) (json.RawMessage, error) {
			switch op {
			case "app_inspect":
				return nil, v.Err(404, "APP_NOT_FOUND", "not app")
			case "bundle_inspect":
				return nil, v.Err(503, "RECOVERING", "leader recovering")
			default:
				return nil, v.Err(404, "NOT_FOUND", "none")
			}
		},
	}
	if err := runReviewShow(t.Context(), []string{"shop/infra"}, mcErr, &bytes.Buffer{}); err == nil || !strings.Contains(err.Error(), "leader recovering") {
		t.Fatalf("expected 503 RECOVERING from bundle_inspect to propagate, got %v", err)
	}

	// 4. waitingGate resolves stepId/iteration from release_rollback when run_decide is omitted (dual approval pending),
	// and highRiskReasons honors explicit --step-id.
	var rbArgs contract.Args
	mcDualRB := &round2MockCaller{
		fn: func(op string, args contract.Args) (json.RawMessage, error) {
			switch op {
			case "app_inspect":
				return json.RawMessage(`{"target":{"namespace":"shop","app":"web"},"application":{"strategy":"blueGreen"},"activeRunId":"run-dual"}`), nil
			case "approval_get":
				return nil, v.Err(404, "NOT_FOUND", "none")
			case "run_context":
				return json.RawMessage(`{
					"target":{"namespace":"shop","app":"web"},
					"runId":"run-dual",
					"runState":"WaitingDecision",
					"appliedRevision":1,
					"controlEpoch":1,
					"actions":[{"tool":"release_rollback","arguments":{"stepId":"review100","iteration":1}}]
				}`), nil
			case "release_rollback":
				rbArgs = args
				return json.RawMessage(`{"runId":"run-dual","state":"Running"}`), nil
			default:
				return nil, v.Err(404, "NOT_FOUND", "unexpected %s", op)
			}
		},
	}
	if err := runReviewDecide(t.Context(), []string{"shop/web", "--rollback", "--reason", "SLO breach", "--business-verdict", "Failed", "--confirm", "shop/web"}, mcDualRB, strings.NewReader(""), &bytes.Buffer{}, &bytes.Buffer{}); err != nil {
		t.Fatalf("dual-gate --rollback --business-verdict failed: %v", err)
	}
	if rbArgs.StepID != "review100" || rbArgs.Iteration != 1 {
		t.Fatalf("expected release_rollback to carry stepId=review100 iteration=1, got %+v", rbArgs.Input)
	}

	// 5. --freeze 403 FORBIDDEN fallback must clear RequestID before retrying CancelActive=false,
	// and must NOT retry on non-FORBIDDEN 403 (e.g., HUMAN_APPROVAL_REQUIRED).
	var seenReqIDs []string
	mcFreeze := &round2MockCaller{
		fn: func(op string, args contract.Args) (json.RawMessage, error) {
			switch op {
			case "app_inspect":
				return json.RawMessage(`{"target":{"namespace":"shop","app":"web"},"activeRunId":"run-f1"}`), nil
			case "approval_get":
				return nil, v.Err(404, "NOT_FOUND", "none")
			case "run_context":
				return json.RawMessage(`{"target":{"namespace":"shop","app":"web"},"runId":"run-f1","runState":"Running","appliedRevision":1,"controlEpoch":1}`), nil
			case "run_control":
				seenReqIDs = append(seenReqIDs, args.RequestID)
				if args.CancelActive {
					return nil, v.Err(403, "FORBIDDEN", "no cancelActive")
				}
				return json.RawMessage(`{"runId":"run-f1","state":"Paused"}`), nil
			default:
				return nil, v.Err(404, "NOT_FOUND", "none")
			}
		},
	}
	if err := runReviewDecide(t.Context(), []string{"shop/web", "--freeze", "--request-id", "20270102T080000Z-freeze1"}, mcFreeze, strings.NewReader(""), &bytes.Buffer{}, &bytes.Buffer{}); err != nil {
		t.Fatalf("--freeze fallback failed: %v", err)
	}
	if !slices.Equal(seenReqIDs, []string{"20270102T080000Z-freeze1", ""}) {
		t.Fatalf("expected --freeze fallback to clear RequestID on retry, got %v", seenReqIDs)
	}
}

func TestRound4DiscoverNonTCPServiceGreenCollisionAndTerminalSanitize(t *testing.T) {
	pinned := "registry.example.org/prod/svc@sha256:" + strings.Repeat("b", 64)
	longGreen := strings.Repeat("a", 57) + "-green" // 63 chars ending in "-green"
	cs := fake.NewSimpleClientset(
		// 1. Deployment backed only by a UDP Service must NOT be green.
		&appsv1.Deployment{
			ObjectMeta: metav1.ObjectMeta{
				Name: "dns-proxy", Namespace: "prod",
				Annotations: map[string]string{
					"meta.helm.sh/release-name": "dns\x1b[31mSPOOF\u202e",
				},
			},
			Spec: appsv1.DeploymentSpec{
				Replicas: i32(2),
				Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "dns-proxy"}},
				Template: corev1.PodTemplateSpec{
					ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "dns-proxy"}},
					Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "dns", Image: pinned}}},
				},
			},
			Status: appsv1.DeploymentStatus{ReadyReplicas: 2},
		},
		&corev1.Service{
			ObjectMeta: metav1.ObjectMeta{Name: "dns-proxy", Namespace: "prod"},
			Spec: corev1.ServiceSpec{
				Type:     corev1.ServiceTypeClusterIP,
				Selector: map[string]string{"app": "dns-proxy"},
				Ports:    []corev1.ServicePort{{Name: "dns", Protocol: corev1.ProtocolUDP, Port: 53, TargetPort: intstr.FromInt32(53)}},
			},
		},
		// 2. 63-char Deployment ending in "-green" must NOT emit duplicate blue/green slots.
		&appsv1.Deployment{
			ObjectMeta: metav1.ObjectMeta{Name: longGreen, Namespace: "prod"},
			Spec: appsv1.DeploymentSpec{
				Replicas: i32(1),
				Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "long"}},
				Template: corev1.PodTemplateSpec{
					ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "long"}},
					Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "app", Image: pinned}}},
				},
			},
			Status: appsv1.DeploymentStatus{ReadyReplicas: 1},
		},
		&corev1.Service{
			ObjectMeta: metav1.ObjectMeta{Name: "long-svc", Namespace: "prod"},
			Spec: corev1.ServiceSpec{
				Type:     corev1.ServiceTypeClusterIP,
				Selector: map[string]string{"app": "long"},
				Ports:    []corev1.ServicePort{{Name: "http", Protocol: corev1.ProtocolTCP, Port: 80, TargetPort: intstr.FromInt32(8080)}},
			},
		},
		// 3. Existing "web" and "web-green" must NOT collide on "web-green" slot name.
		&appsv1.Deployment{
			ObjectMeta: metav1.ObjectMeta{Name: "web", Namespace: "prod"},
			Spec: appsv1.DeploymentSpec{
				Replicas: i32(1),
				Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "web"}},
				Template: corev1.PodTemplateSpec{
					ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "web"}},
					Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "web", Image: pinned}}},
				},
			},
			Status: appsv1.DeploymentStatus{ReadyReplicas: 1},
		},
		&appsv1.Deployment{
			ObjectMeta: metav1.ObjectMeta{Name: "web-green", Namespace: "prod"},
			Spec: appsv1.DeploymentSpec{
				Replicas: i32(1),
				Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "web-green"}},
				Template: corev1.PodTemplateSpec{
					ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "web-green"}},
					Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "web", Image: pinned}}},
				},
			},
			Status: appsv1.DeploymentStatus{ReadyReplicas: 1},
		},
		&corev1.Service{
			ObjectMeta: metav1.ObjectMeta{Name: "web", Namespace: "prod"},
			Spec: corev1.ServiceSpec{
				Type: corev1.ServiceTypeClusterIP, Selector: map[string]string{"app": "web"},
				Ports: []corev1.ServicePort{{Name: "http", Protocol: corev1.ProtocolTCP, Port: 80, TargetPort: intstr.FromInt32(8080)}},
			},
		},
		&corev1.Service{
			ObjectMeta: metav1.ObjectMeta{Name: "web-green", Namespace: "prod"},
			Spec: corev1.ServiceSpec{
				Type: corev1.ServiceTypeClusterIP, Selector: map[string]string{"app": "web-green"},
				Ports: []corev1.ServicePort{{Name: "http", Protocol: corev1.ProtocolTCP, Port: 80, TargetPort: intstr.FromInt32(8080)}},
			},
		},
	)

	report, err := ScanNamespace(t.Context(), cs, "prod", "agentcd")
	if err != nil {
		t.Fatalf("scanNamespace failed: %v", err)
	}

	// Verify dns-proxy is NOT green and warns NON_TCP_SERVICE_PORT.
	for _, r := range report.Resources {
		if r.Kind == "Deployment" && r.Name == "dns-proxy" {
			if r.Readiness == "green" {
				t.Fatalf("UDP-only Deployment dns-proxy was misclassified as green: %+v", r)
			}
			if !slices.ContainsFunc(r.Findings, func(f DiscoverFinding) bool { return f.Code == "NON_TCP_SERVICE_PORT" }) {
				t.Fatalf("expected NON_TCP_SERVICE_PORT finding on dns-proxy, got %+v", r.Findings)
			}
		}
	}

	// Verify rendered text output strips ANSI escape & Bidi controls from Helm annotation.
	txt := renderDiscoverText(report, false)
	if strings.ContainsAny(txt, "\x1b\u202e") {
		t.Fatalf("renderDiscoverText leaked raw ANSI/Bidi control chars: %q", txt)
	}

	// Verify every generated DeliveryApplication draft passes workflow.Application (no duplicate/colliding slots!).
	seenGreenSlots := map[string]bool{}
	for _, d := range report.Drafts {
		if d.Kind != "DeliveryApplication" {
			continue
		}
		var doc struct {
			Spec v.Application `json:"spec"`
		}
		if err := yaml.Unmarshal([]byte(d.YAML), &doc); err != nil {
			t.Fatalf("unmarshal draft %s: %v", d.Filename, err)
		}
		if err := workflow.Application(doc.Spec); err != nil {
			t.Fatalf("generated DeliveryApplication %s failed workflow validation: %v\n%s", d.Filename, err, d.YAML)
		}
		if len(doc.Spec.Slots) == 2 {
			if doc.Spec.Slots[0].Deployment == doc.Spec.Slots[1].Deployment {
				t.Fatalf("duplicate blue/green slot %q in %s", doc.Spec.Slots[0].Deployment, d.Filename)
			}
			if doc.Spec.Slots[0].Deployment == "web" && doc.Spec.Slots[1].Deployment == "web-green" {
				t.Fatalf("web draft collided with existing Deployment web-green")
			}
			if seenGreenSlots[doc.Spec.Slots[1].Deployment] {
				t.Fatalf("two drafts generated colliding green slot %q", doc.Spec.Slots[1].Deployment)
			}
			seenGreenSlots[doc.Spec.Slots[1].Deployment] = true
		}
	}
}
