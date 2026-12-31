package main

import (
	"bytes"
	"context"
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

func TestRound2SanitizeTerminalAndImageRepository(t *testing.T) {
	got := sanitizeTerminal("ok\u202eSPOOF\u2066\u200f\ufeff\u2028next", 100)
	if strings.ContainsAny(got, "\u202e\u2066\u200f\ufeff\u2028") || !strings.Contains(got, "SPOOF next") {
		t.Fatalf("sanitizeTerminal failed on bidi/separator input: %q", got)
	}
	repo := imageRepository("registry.example.org:5000/org/app:v1.2.3@sha256:" + strings.Repeat("a", 64))
	if repo != "registry.example.org:5000/org/app" {
		t.Fatalf("imageRepository failed to strip :tag before @digest: got %q", repo)
	}
}

func TestRound2DiscoverRejectsDottedNamesAndGeneratesValidMultiServiceDrafts(t *testing.T) {
	pinned := "registry.example.org/shop/web:v1.0.0@sha256:" + strings.Repeat("a", 64)
	cs := fake.NewSimpleClientset(
		// Dotted Deployment name is invalid in AgentCD (must be DNS-1123 label).
		&appsv1.Deployment{
			ObjectMeta: metav1.ObjectMeta{Name: "web.v1", Namespace: "prod"},
			Spec: appsv1.DeploymentSpec{
				Replicas: i32(2),
				Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "web-v1"}},
				Template: corev1.PodTemplateSpec{
					ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "web-v1"}},
					Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "web", Image: pinned}}},
				},
			},
		},
		// Valid Deployment with two Services (one named api-preview to test previewSvc dedup,
		// distinct ports across the two Services, plus a NodePort Service that must be excluded).
		&appsv1.Deployment{
			ObjectMeta: metav1.ObjectMeta{Name: "api", Namespace: "prod"},
			Spec: appsv1.DeploymentSpec{
				Replicas: i32(2),
				Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "api"}},
				Template: corev1.PodTemplateSpec{
					ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "api"}},
					Spec: corev1.PodSpec{Containers: []corev1.Container{{
						Name:  "api",
						Image: pinned,
						Ports: []corev1.ContainerPort{{Name: "http", ContainerPort: 8080}, {Name: "grpc", ContainerPort: 9090}},
					}}},
				},
			},
			Status: appsv1.DeploymentStatus{ReadyReplicas: 2},
		},
		&corev1.Service{
			ObjectMeta: metav1.ObjectMeta{Name: "api", Namespace: "prod"},
			Spec: corev1.ServiceSpec{
				Type: corev1.ServiceTypeClusterIP, Selector: map[string]string{"app": "api"},
				Ports: []corev1.ServicePort{{Name: "http", Port: 80, TargetPort: intstr.FromInt32(8080)}},
			},
		},
		&corev1.Service{
			ObjectMeta: metav1.ObjectMeta{Name: "api-preview", Namespace: "prod"},
			Spec: corev1.ServiceSpec{
				Type: corev1.ServiceTypeClusterIP, Selector: map[string]string{"app": "api"},
				Ports: []corev1.ServicePort{{Name: "grpc", Port: 9000, TargetPort: intstr.FromInt32(9090)}},
			},
		},
		&corev1.Service{
			ObjectMeta: metav1.ObjectMeta{Name: "api-nodeport", Namespace: "prod"},
			Spec: corev1.ServiceSpec{
				Type: corev1.ServiceTypeNodePort, Selector: map[string]string{"app": "api"},
				Ports: []corev1.ServicePort{{Name: "np", Port: 30080, TargetPort: intstr.FromInt32(8080)}},
			},
		},
	)
	report, err := ScanNamespace(t.Context(), cs, "prod", "agentcd")
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range report.Resources {
		if r.Kind == "Deployment" && r.Name == "web.v1" {
			if r.Readiness != "red" || !slices.ContainsFunc(r.Findings, func(f DiscoverFinding) bool { return f.Code == "INVALID_WORKLOAD_NAME" }) {
				t.Fatalf("expected red INVALID_WORKLOAD_NAME for web.v1, got %+v", r)
			}
		}
	}
	var foundAPI bool
	for _, d := range report.Drafts {
		if d.Filename != "prod.api-application.yaml" {
			continue
		}
		foundAPI = true
		var parsed struct {
			Spec v.Application `json:"spec"`
		}
		if err := yaml.Unmarshal([]byte(d.YAML), &parsed); err != nil {
			t.Fatalf("invalid api draft YAML: %v\n%s", err, d.YAML)
		}
		if err := workflow.Application(parsed.Spec); err != nil {
			t.Fatalf("generated multi-service api draft rejected by workflow.Application: %v\n%s", err, d.YAML)
		}
		if parsed.Spec.PreviewService == "api-preview" {
			t.Fatalf("previewService collided with existing Service api-preview: %+v", parsed.Spec)
		}
		for _, svc := range parsed.Spec.Services {
			if svc.Name == "api-nodeport" {
				t.Fatalf("NodePort Service leaked into blueGreen draft: %+v", parsed.Spec.Services)
			}
		}
		if parsed.Spec.ArtifactSource == nil || parsed.Spec.ArtifactSource.Repository != "registry.example.org/shop/web" {
			t.Fatalf("unexpected artifactSource.repository: %+v", parsed.Spec.ArtifactSource)
		}
	}
	if !foundAPI {
		t.Fatal("missing prod.api-application.yaml draft")
	}

	// Duplicate (port, containerPort) differing only by targetPortName must be flagged as conflict, not emitted twice!
	dep := appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: "web", Namespace: "prod"},
		Spec: appsv1.DeploymentSpec{
			Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{
				Name: "web", Image: pinned, Ports: []corev1.ContainerPort{{Name: "http", ContainerPort: 8080}},
			}}}},
		},
	}
	sA := corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Name: "web-a", Namespace: "prod"},
		Spec:       corev1.ServiceSpec{Type: corev1.ServiceTypeClusterIP, Ports: []corev1.ServicePort{{Name: "http", Port: 80, TargetPort: intstr.FromString("http")}}},
	}
	sB := corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Name: "web-b", Namespace: "prod"},
		Spec:       corev1.ServiceSpec{Type: corev1.ServiceTypeClusterIP, Ports: []corev1.ServicePort{{Name: "http", Port: 80, TargetPort: intstr.FromInt32(8080)}}},
	}
	ports, _, conflicts := collectDeploymentPorts(dep, "web", 8080, []corev1.Service{sA, sB})
	if len(ports) != 1 || len(conflicts) != 1 {
		t.Fatalf("expected 1 deduplicated port + 1 targetPortName conflict, got ports=%+v conflicts=%+v", ports, conflicts)
	}
}

type round2MockCaller struct {
	calls []string
	last  contract.Args
	fn    func(op string, args contract.Args) (json.RawMessage, error)
}

func (m *round2MockCaller) Call(_ context.Context, op contract.Operation, args contract.Args) (json.RawMessage, error) {
	m.calls = append(m.calls, op.Name)
	m.last = args
	return m.fn(op.Name, args)
}

func TestRound2ReviewShowIncludesBundleAndFreezeCancelsRunning(t *testing.T) {
	mc := &round2MockCaller{
		fn: func(op string, _ contract.Args) (json.RawMessage, error) {
			switch op {
			case "app_inspect":
				return nil, v.Err(404, "NOT_FOUND", "not an app")
			case "bundle_inspect":
				return json.RawMessage(`{"target":{"namespace":"shop","app":"infra"},"state":{"mode":"active"},"specDigest":"abc"}`), nil
			case "approval_get":
				return nil, v.Err(404, "NOT_FOUND", "no approval")
			case "agent_inbox":
				return json.RawMessage(`{"items":[]}`), nil
			case "run_list":
				return json.RawMessage(`{"items":[{"runId":"run-active-1","state":"Running"}]}`), nil
			case "run_context":
				return json.RawMessage(`{"runId":"run-active-1","runState":"Running","appliedRevision":2,"controlEpoch":3,"finished":false}`), nil
			case "run_control":
				return json.RawMessage(`{"runId":"run-active-1","state":"Paused"}`), nil
			default:
				return nil, v.Err(404, "NOT_FOUND", "unexpected op %s", op)
			}
		},
	}

	var showOut bytes.Buffer
	if err := runReviewShow(t.Context(), []string{"shop/infra", "--json"}, mc, &showOut); err != nil {
		t.Fatalf("review show --json failed: %v", err)
	}
	var doc map[string]any
	if err := json.Unmarshal(showOut.Bytes(), &doc); err != nil {
		t.Fatal(err)
	}
	if doc["bundle"] == nil {
		t.Fatalf("review show --json dropped bundle field: %s", showOut.String())
	}
	if doc["context"] == nil {
		t.Fatalf("review show failed to discover Running run via run_list fallback: %s", showOut.String())
	}

	var decideOut bytes.Buffer
	if err := runReviewDecide(t.Context(), []string{"shop/infra", "--freeze"}, mc, strings.NewReader(""), &decideOut, &bytes.Buffer{}); err != nil {
		t.Fatalf("review decide --freeze failed: %v", err)
	}
	if mc.last.Control != "pause" || !mc.last.CancelActive {
		t.Fatalf("expected --freeze on Running run to send pause with CancelActive=true, got %+v", mc.last.Input)
	}

	// If caller lacks cancelActive (403), --freeze must automatically fall back to CancelActive=false!
	var attempts []bool
	mcFallback := &round2MockCaller{
		fn: func(op string, args contract.Args) (json.RawMessage, error) {
			if op == "run_control" {
				attempts = append(attempts, args.CancelActive)
				if args.CancelActive {
					return nil, v.Err(403, "FORBIDDEN", "cancelActive not granted")
				}
				return json.RawMessage(`{"runId":"run-active-1","state":"Paused"}`), nil
			}
			return mc.fn(op, args)
		},
	}
	var fbOut bytes.Buffer
	if err := runReviewDecide(t.Context(), []string{"shop/infra", "--freeze"}, mcFallback, strings.NewReader(""), &fbOut, &bytes.Buffer{}); err != nil {
		t.Fatalf("--freeze 403 fallback failed: %v", err)
	}
	if !slices.Equal(attempts, []bool{true, false}) {
		t.Fatalf("expected freeze attempts [true false], got %v", attempts)
	}
}
