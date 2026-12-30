package main

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	v "agentcd/api/v1alpha1"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/kubernetes/fake"
)

func TestReviewBundleFallbackAndActiveRunningFreeze(t *testing.T) {
	mock := &mockReviewCaller{
		replies: map[string]json.RawMessage{
			"agent_inbox": json.RawMessage(`{"items":[{"target":{"namespace":"infra","app":"networking"},"pending":[{"type":"drift","status":"Drifted"}]}]}`),
			"bundle_inspect": json.RawMessage(`{
				"target":{"namespace":"infra","app":"networking"},
				"state":{"mode":"active","generation":2,"lastRunId":"run-bundle-9"},
				"bundle":{"source":{"repository":"reg.example.org/infra/net","tagPattern":"^v.*$"},"scope":{"namespaces":["infra"],"allowedGVKs":[{"version":"v1","kind":"ConfigMap"}]}}
			}`),
			"approval_get": json.RawMessage(`{"target":{"namespace":"infra","app":"networking"},"status":"None"}`),
			"run_context": json.RawMessage(`{
				"cluster":"prod",
				"target":{"namespace":"infra","app":"networking"},
				"runId":"run-bundle-9",
				"runState":"Running",
				"appliedRevision":4,
				"controlEpoch":2
			}`),
		},
	}
	now := time.Date(2026, 12, 30, 5, 0, 0, 0, time.UTC)
	snap, err := fetchReviewSnapshot(t.Context(), mock, v.Target{Namespace: "infra", App: "networking"}, "", now)
	if err != nil {
		t.Fatalf("fetchReviewSnapshot on ManifestBundle failed: %v", err)
	}
	if snap.Context == nil || snap.Context.RunID != "run-bundle-9" {
		t.Fatalf("expected active bundle run-bundle-9, got %+v", snap.Context)
	}
	if snap.Bundle == nil || snap.Bundle.State.LastRunID != "run-bundle-9" {
		t.Fatalf("expected bundle fallback inspect doc, got %+v", snap.Bundle)
	}
}

func TestDiscoverDockerHubNormalizationMultiPortDaemonSetAndCollisions(t *testing.T) {
	if got := imageRepository("nginx:1.25"); got != "docker.io/library/nginx" {
		t.Fatalf("imageRepository(nginx:1.25) = %q, want docker.io/library/nginx", got)
	}
	if got := imageRepository("myorg/api:v2"); got != "docker.io/myorg/api" {
		t.Fatalf("imageRepository(myorg/api:v2) = %q, want docker.io/myorg/api", got)
	}
	longLabel := dnsLabelWithSuffix(strings.Repeat("a", 60), "-preview")
	if len(longLabel) > 63 || !strings.HasSuffix(longLabel, "-preview") {
		t.Fatalf("dnsLabelWithSuffix exceeded 63 chars or lost suffix: %q (len=%d)", longLabel, len(longLabel))
	}

	const ns = "shop"
	cs := fake.NewSimpleClientset(
		&appsv1.Deployment{
			ObjectMeta: metav1.ObjectMeta{Name: "web", Namespace: ns},
			Spec: appsv1.DeploymentSpec{
				Replicas: i32(2),
				Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "web"}},
				Template: corev1.PodTemplateSpec{
					ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "web"}},
					Spec: corev1.PodSpec{Containers: []corev1.Container{{
						Name:  "app",
						Image: "nginx:1.25",
						Ports: []corev1.ContainerPort{
							{Name: "http", ContainerPort: 8080, Protocol: corev1.ProtocolTCP},
							{Name: "grpc", ContainerPort: 9090, Protocol: corev1.ProtocolTCP},
						},
					}}},
				},
			},
			Status: appsv1.DeploymentStatus{ReadyReplicas: 2},
		},
		&appsv1.DaemonSet{
			ObjectMeta: metav1.ObjectMeta{Name: "web", Namespace: ns},
			Spec: appsv1.DaemonSetSpec{
				Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "web-ds"}},
				Template: corev1.PodTemplateSpec{
					ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "web-ds"}},
					Spec: corev1.PodSpec{Containers: []corev1.Container{{
						Name:  "agent",
						Image: "myorg/node-agent:v1",
					}}},
				},
			},
		},
		&corev1.Service{
			ObjectMeta: metav1.ObjectMeta{Name: "web-http", Namespace: ns},
			Spec: corev1.ServiceSpec{
				Type:     corev1.ServiceTypeClusterIP,
				Selector: map[string]string{"app": "web"},
				Ports: []corev1.ServicePort{
					{Name: "http", Port: 80, TargetPort: intstr.FromString("http"), Protocol: corev1.ProtocolTCP},
					{Name: "grpc", Port: 9000, TargetPort: intstr.FromInt32(9090), Protocol: corev1.ProtocolTCP},
				},
			},
		},
		&corev1.Service{
			ObjectMeta: metav1.ObjectMeta{Name: "web-internal", Namespace: ns},
			Spec: corev1.ServiceSpec{
				Type:     corev1.ServiceTypeClusterIP,
				Selector: map[string]string{"app": "web"},
				Ports:    []corev1.ServicePort{{Name: "http", Port: 8080, TargetPort: intstr.FromInt32(8080), Protocol: corev1.ProtocolTCP}},
			},
		},
		&corev1.Service{
			ObjectMeta: metav1.ObjectMeta{Name: "web-ds-svc", Namespace: ns},
			Spec: corev1.ServiceSpec{
				Type:     corev1.ServiceTypeClusterIP,
				Selector: map[string]string{"app": "web-ds"},
				Ports:    []corev1.ServicePort{{Name: "metrics", Port: 9100, TargetPort: intstr.FromInt32(9100), Protocol: corev1.ProtocolTCP}},
			},
		},
	)

	report, err := ScanNamespace(t.Context(), cs, ns, "agentcd-system")
	if err != nil {
		t.Fatalf("ScanNamespace failed: %v", err)
	}
	// Verify colliding Deployment/web and DaemonSet/web got distinct draft filenames & app names.
	seenFiles := map[string]bool{}
	var depAppYAML, dsPolicyYAML string
	for _, d := range report.Drafts {
		if seenFiles[d.Filename] {
			t.Fatalf("duplicate draft filename %q", d.Filename)
		}
		seenFiles[d.Filename] = true
		if d.Kind == "DeliveryApplication" && strings.Contains(d.YAML, "docker.io/library/nginx") {
			depAppYAML = d.YAML
		}
		if d.Kind == "ReleasePolicy" && strings.Contains(d.YAML, "daemonPatch") {
			dsPolicyYAML = d.YAML
		}
	}
	if depAppYAML == "" {
		t.Fatalf("missing Deployment DeliveryApplication draft with normalized docker.io/library/nginx")
	}
	if !strings.Contains(depAppYAML, "services:") || !strings.Contains(depAppYAML, "targetPortName: http") || !strings.Contains(depAppYAML, "containerPort: 9090") {
		t.Fatalf("Deployment draft missing multi-service or multi-port targetPort:\n%s", depAppYAML)
	}
	if dsPolicyYAML == "" || !strings.Contains(dsPolicyYAML, "- register") || !strings.Contains(dsPolicyYAML, "- operation") || !strings.Contains(dsPolicyYAML, "- takeover") {
		t.Fatalf("DaemonSet policy missing register or human governance actions:\n%s", dsPolicyYAML)
	}
	// Verify DaemonSet Service web-ds-svc was matched to DaemonSet/web instead of standalone ManifestBundle.
	for _, r := range report.Resources {
		if r.Kind == "Service" && r.Name == "web-ds-svc" && r.RecommendedTrack == "ManifestBundle" {
			t.Fatalf("Service web-ds-svc was not matched to DaemonSet/web: %+v", r)
		}
	}
}
