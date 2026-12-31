package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	v "agentcd/api/v1alpha1"
	appsv1 "k8s.io/api/apps/v1"
	autoscalingv2 "k8s.io/api/autoscaling/v2"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	policyv1 "k8s.io/api/policy/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"
	"sigs.k8s.io/yaml"
)

func i32(n int32) *int32 { return &n }

func TestDiscoverReadOnlyClassificationAndDrafts(t *testing.T) {
	const ns = "shop"
	pinnedImg := "registry.example.org/shop/checkout@sha256:" + strings.Repeat("a", 64)
	isCtrl := true

	cs := fake.NewSimpleClientset(
		// 1. Green Deployment: native, immutable digest, matchLabels, ready, exclusive ClusterIP Service.
		&appsv1.Deployment{
			ObjectMeta: metav1.ObjectMeta{Name: "checkout", Namespace: ns},
			Spec: appsv1.DeploymentSpec{
				Replicas: i32(2),
				Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "checkout"}},
				Template: corev1.PodTemplateSpec{
					ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "checkout"}},
					Spec: corev1.PodSpec{
						Containers: []corev1.Container{{
							Name:  "app",
							Image: pinnedImg,
							Ports: []corev1.ContainerPort{{ContainerPort: 8080, Protocol: corev1.ProtocolTCP}},
						}},
					},
				},
			},
			Status: appsv1.DeploymentStatus{ReadyReplicas: 2},
		},
		&corev1.Service{
			ObjectMeta: metav1.ObjectMeta{Name: "checkout", Namespace: ns},
			Spec: corev1.ServiceSpec{
				Type:     corev1.ServiceTypeClusterIP,
				Selector: map[string]string{"app": "checkout"},
				Ports:    []corev1.ServicePort{{Port: 80, TargetPort: intstr.FromInt32(8080), Protocol: corev1.ProtocolTCP}},
			},
		},
		// 2. Yellow Deployment: Argo tracked + HPA + matchExpressions + mutable tag.
		&appsv1.Deployment{
			ObjectMeta: metav1.ObjectMeta{
				Name:        "catalog",
				Namespace:   ns,
				Annotations: map[string]string{"argocd.argoproj.io/tracking-id": "shop-app:apps/Deployment:shop/catalog"},
				Labels:      map[string]string{"app.kubernetes.io/instance": "shop-app"},
			},
			Spec: appsv1.DeploymentSpec{
				Replicas: i32(2),
				Selector: &metav1.LabelSelector{
					MatchLabels: map[string]string{"app": "catalog"},
					MatchExpressions: []metav1.LabelSelectorRequirement{{
						Key: "tier", Operator: metav1.LabelSelectorOpIn, Values: []string{"web"},
					}},
				},
				Template: corev1.PodTemplateSpec{
					ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "catalog", "tier": "web"}},
					Spec: corev1.PodSpec{
						Containers: []corev1.Container{{Name: "app", Image: "registry.example.org/shop/catalog:v1.2.3"}},
					},
				},
			},
			Status: appsv1.DeploymentStatus{ReadyReplicas: 2},
		},
		&corev1.Service{
			ObjectMeta: metav1.ObjectMeta{Name: "catalog", Namespace: ns},
			Spec: corev1.ServiceSpec{
				Type:                  corev1.ServiceTypeLoadBalancer,
				ExternalTrafficPolicy: corev1.ServiceExternalTrafficPolicyLocal,
				Selector:              map[string]string{"app": "catalog"},
				Ports:                 []corev1.ServicePort{{Port: 443, TargetPort: intstr.FromInt32(8080), Protocol: corev1.ProtocolTCP}},
			},
		},
		&autoscalingv2.HorizontalPodAutoscaler{
			ObjectMeta: metav1.ObjectMeta{Name: "catalog-hpa", Namespace: ns},
			Spec: autoscalingv2.HorizontalPodAutoscalerSpec{
				ScaleTargetRef: autoscalingv2.CrossVersionObjectReference{Kind: "Deployment", Name: "catalog"},
			},
		},
		// 3. Red Deployment: mounts a PVC.
		&appsv1.Deployment{
			ObjectMeta: metav1.ObjectMeta{Name: "legacy-pvc", Namespace: ns},
			Spec: appsv1.DeploymentSpec{
				Replicas: i32(1),
				Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "legacy-pvc"}},
				Template: corev1.PodTemplateSpec{
					ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "legacy-pvc"}},
					Spec: corev1.PodSpec{
						Containers: []corev1.Container{{Name: "app", Image: pinnedImg}},
						Volumes: []corev1.Volume{{
							Name: "data",
							VolumeSource: corev1.VolumeSource{
								PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "legacy-data"},
							},
						}},
					},
				},
			},
			Status: appsv1.DeploymentStatus{ReadyReplicas: 1},
		},
		// 4. Yellow StatefulSet: RollingUpdate + headless Service + volumeClaimTemplates + live PVCs + Argo marker.
		&appsv1.StatefulSet{
			ObjectMeta: metav1.ObjectMeta{
				Name:        "redis",
				Namespace:   ns,
				Annotations: map[string]string{"argocd.argoproj.io/tracking-id": "data:apps/StatefulSet:shop/redis"},
			},
			Spec: appsv1.StatefulSetSpec{
				ServiceName: "redis-headless",
				Replicas:    i32(5),
				UpdateStrategy: appsv1.StatefulSetUpdateStrategy{
					Type: appsv1.RollingUpdateStatefulSetStrategyType,
				},
				Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "redis"}},
				Template: corev1.PodTemplateSpec{
					ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "redis"}},
					Spec: corev1.PodSpec{
						Containers: []corev1.Container{{Name: "redis", Image: "registry.example.org/data/redis@sha256:" + strings.Repeat("b", 64)}},
					},
				},
				VolumeClaimTemplates: []corev1.PersistentVolumeClaim{{ObjectMeta: metav1.ObjectMeta{Name: "data"}}},
			},
			Status: appsv1.StatefulSetStatus{ReadyReplicas: 5},
		},
		&corev1.Service{
			ObjectMeta: metav1.ObjectMeta{Name: "redis-headless", Namespace: ns},
			Spec: corev1.ServiceSpec{
				ClusterIP: corev1.ClusterIPNone,
				Selector:  map[string]string{"app": "redis"},
				Ports:     []corev1.ServicePort{{Port: 6379, Protocol: corev1.ProtocolTCP}},
			},
		},
		&corev1.Service{
			ObjectMeta: metav1.ObjectMeta{Name: "redis-readers", Namespace: ns},
			Spec:       corev1.ServiceSpec{Selector: map[string]string{"app": "redis"}},
		},
		&corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: "data-redis-0", Namespace: ns}},
		&corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: "data-redis-1", Namespace: ns}},
		// 5. Red StatefulSet: owned by third-party Operator (should recommend CustomResource).
		&appsv1.StatefulSet{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "orders-pg",
				Namespace: ns,
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "postgresql.cnpg.io/v1", Kind: "Cluster", Name: "orders-pg", Controller: &isCtrl,
				}},
			},
			Spec: appsv1.StatefulSetSpec{
				ServiceName: "orders-pg-r",
				Replicas:    i32(3),
				Selector:    &metav1.LabelSelector{MatchLabels: map[string]string{"cnpg.io/cluster": "orders-pg"}},
				Template: corev1.PodTemplateSpec{
					ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"cnpg.io/cluster": "orders-pg"}},
					Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "postgres", Image: "ghcr.io/cloudnative-pg/postgresql:16"}}},
				},
			},
		},
		// 6. Yellow DaemonSet (RollingUpdate -> warns OnDelete required).
		&appsv1.DaemonSet{
			ObjectMeta: metav1.ObjectMeta{Name: "log-agent", Namespace: ns},
			Spec: appsv1.DaemonSetSpec{
				UpdateStrategy: appsv1.DaemonSetUpdateStrategy{Type: appsv1.RollingUpdateDaemonSetStrategyType},
				Selector:       &metav1.LabelSelector{MatchLabels: map[string]string{"app": "log-agent"}},
				Template: corev1.PodTemplateSpec{
					ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "log-agent"}},
					Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "agent", Image: pinnedImg}}},
				},
			},
		},
		// 7. Yellow CronJob -> Track B ManifestBundle.
		&batchv1.CronJob{
			ObjectMeta: metav1.ObjectMeta{Name: "nightly-report", Namespace: ns},
			Spec: batchv1.CronJobSpec{
				Schedule: "0 2 * * *",
				JobTemplate: batchv1.JobTemplateSpec{
					Spec: batchv1.JobSpec{
						Template: corev1.PodTemplateSpec{
							Spec: corev1.PodSpec{
								RestartPolicy: corev1.RestartPolicyOnFailure,
								Containers:    []corev1.Container{{Name: "report", Image: pinnedImg}},
							},
						},
					},
				},
			},
		},
		// 8. Red NodePort Service.
		&corev1.Service{
			ObjectMeta: metav1.ObjectMeta{Name: "legacy-nodeport", Namespace: ns},
			Spec: corev1.ServiceSpec{
				Type:     corev1.ServiceTypeNodePort,
				Selector: map[string]string{"app": "checkout"},
				Ports:    []corev1.ServicePort{{Port: 8080, NodePort: 30080, Protocol: corev1.ProtocolTCP}},
			},
		},
		// Infrastructure resources triggering ManifestBundle allowedGVKs.
		&policyv1.PodDisruptionBudget{ObjectMeta: metav1.ObjectMeta{Name: "checkout-pdb", Namespace: ns}},
		&networkingv1.NetworkPolicy{ObjectMeta: metav1.ObjectMeta{Name: "shop-netpol", Namespace: ns}},
		// Secret in namespace must NEVER be accessed.
		&corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: "db-password", Namespace: ns},
			Data:       map[string][]byte{"password": []byte("TOP_SECRET_VALUE")},
		},
	)

	// Enforce strictly read-only & zero-Secret boundary!
	cs.PrependReactor("*", "*", func(action ktesting.Action) (bool, runtime.Object, error) {
		if action.GetResource().Resource == "secrets" {
			t.Errorf("SECURITY VIOLATION: discover attempted %s on secrets", action.GetVerb())
		}
		if action.GetVerb() != "list" && action.GetVerb() != "get" {
			t.Errorf("READ-ONLY VIOLATION: discover attempted %s on %s", action.GetVerb(), action.GetResource().Resource)
		}
		return false, nil, nil
	})

	report, err := ScanNamespace(t.Context(), cs, ns, "agentcd")
	if err != nil {
		t.Fatalf("ScanNamespace failed: %v", err)
	}

	find := func(kind, name string) DiscoverResource {
		t.Helper()
		for _, r := range report.Resources {
			if r.Kind == kind && r.Name == name {
				return r
			}
		}
		t.Fatalf("resource %s/%s not found in report", kind, name)
		return DiscoverResource{}
	}
	hasCode := func(r DiscoverResource, code string) bool {
		return slices.ContainsFunc(r.Findings, func(f DiscoverFinding) bool { return f.Code == code })
	}

	// Verify checkout Deployment (warning only because legacy-nodeport also selects app=checkout -> check Service warning!).
	// Checkout Deployment matches both checkout & legacy-nodeport so check exact codes:
	checkout := find("Deployment", "checkout")
	if checkout.Readiness != "yellow" || !hasCode(checkout, "UNSUPPORTED_SERVICE_TYPE") {
		t.Fatalf("checkout expected yellow due to legacy-nodeport selector overlap, got %+v", checkout)
	}
	checkoutSvc := find("Service", "checkout")
	if checkoutSvc.Readiness != "green" {
		t.Fatalf("checkout ClusterIP service should be green, got %+v", checkoutSvc)
	}

	catalog := find("Deployment", "catalog")
	if catalog.Readiness != "yellow" || !catalog.ArgoManaged {
		t.Fatalf("catalog expected yellow+ArgoManaged, got %+v", catalog)
	}
	for _, want := range []string{"ARGO_TRACKING_DETECTED", "HPA_MANAGED_REPLICAS", "SELECTOR_MATCH_EXPRESSIONS", "MUTABLE_IMAGE_TAG", "LOCAL_TRAFFIC_POLICY"} {
		if !hasCode(catalog, want) {
			t.Errorf("catalog missing expected finding %s; got %+v", want, catalog.Findings)
		}
	}

	legacyPVC := find("Deployment", "legacy-pvc")
	if legacyPVC.Readiness != "red" || !hasCode(legacyPVC, "PVC_MOUNTED_ON_DEPLOYMENT") {
		t.Fatalf("legacy-pvc expected red+PVC_MOUNTED_ON_DEPLOYMENT, got %+v", legacyPVC)
	}

	redis := find("StatefulSet", "redis")
	if redis.Readiness != "yellow" || redis.Strategy != "partition" || len(redis.PVCs) != 2 {
		t.Fatalf("redis expected yellow partition StatefulSet with 2 PVCs, got %+v", redis)
	}
	for _, want := range []string{"STATEFUL_HUMAN_GOVERNANCE_REQUIRED", "PVC_PROTECTED_BASELINE", "ARGO_TRACKING_DETECTED"} {
		if !hasCode(redis, want) {
			t.Errorf("redis missing finding %s; got %+v", want, redis.Findings)
		}
	}

	pg := find("StatefulSet", "orders-pg")
	if pg.Readiness != "red" || !hasCode(pg, "OPERATOR_OWNED_STATEFULSET") || pg.Strategy != "operator" {
		t.Fatalf("orders-pg expected red OPERATOR_OWNED_STATEFULSET recommending operator strategy, got %+v", pg)
	}

	ds := find("DaemonSet", "log-agent")
	if ds.Readiness != "yellow" || !hasCode(ds, "DAEMONSET_ONDELETE_REQUIRED") {
		t.Fatalf("log-agent expected yellow+DAEMONSET_ONDELETE_REQUIRED, got %+v", ds)
	}

	cj := find("CronJob", "nightly-report")
	if cj.Readiness != "yellow" || cj.RecommendedTrack != "ManifestBundle" || !hasCode(cj, "CRONJOB_USE_MANIFEST_BUNDLE") {
		t.Fatalf("nightly-report expected yellow ManifestBundle CronJob, got %+v", cj)
	}

	npSvc := find("Service", "legacy-nodeport")
	if npSvc.Readiness != "red" || !hasCode(npSvc, "UNSUPPORTED_SERVICE_TYPE") {
		t.Fatalf("legacy-nodeport expected red UNSUPPORTED_SERVICE_TYPE, got %+v", npSvc)
	}

	// Verify emitted YAML drafts are valid YAML, never contain secrets, and obey stateful/bundle invariants.
	var sawRedisApp, sawRedisPolicy, sawBundle bool
	for _, d := range report.Drafts {
		if strings.Contains(d.YAML, "TOP_SECRET_VALUE") {
			t.Fatal("secret value leaked into draft")
		}
		var doc map[string]any
		if err := yaml.Unmarshal([]byte(d.YAML), &doc); err != nil {
			t.Fatalf("draft %s invalid YAML: %v\n%s", d.Filename, err, d.YAML)
		}
		if d.Filename == "shop.redis-application.yaml" {
			sawRedisApp = true
			spec := doc["spec"].(map[string]any)
			if spec["strategy"] != "partition" || spec["dataCompatibility"] != "forwardOnly" {
				t.Fatalf("redis draft missing partition/forwardOnly: %+v", spec)
			}
			approval := spec["approval"].(map[string]any)
			if approval["requireHuman"] != true {
				t.Fatalf("redis draft must require human approval: %+v", approval)
			}
		}
		if d.Filename == "shop-redis-policy.yaml" {
			sawRedisPolicy = true
			var policy struct{ Spec v.Policy }
			if err := yaml.Unmarshal([]byte(d.YAML), &policy); err != nil {
				t.Fatal(err)
			}
			if !slices.ContainsFunc(policy.Spec.Rules, func(r v.Rule) bool {
				return slices.Contains(r.Actions, "propose") && slices.Contains(r.Actions, "assess") && !slices.Contains(r.Actions, "adopt")
			}) || !slices.ContainsFunc(policy.Spec.Rules, func(r v.Rule) bool {
				return slices.Contains(r.Actions, "adopt") && slices.Contains(r.Actions, "service") &&
					slices.Contains(r.Actions, "endpoints") && slices.Equal(r.Resources["Service"], []string{"redis-headless"})
			}) {
				t.Fatalf("redis policy must allow copilot proposals and scope adoption to the governing Service:\n%s", d.YAML)
			}
		}
		if d.Kind == "ManifestBundle" {
			sawBundle = true
			if strings.Contains(d.YAML, "kind: Secret") || strings.Contains(d.YAML, `kind: "*"`) {
				t.Fatalf("ManifestBundle draft must never allow Secret or wildcard GVK:\n%s", d.YAML)
			}
		}
	}
	if !sawRedisApp || !sawRedisPolicy || !sawBundle {
		t.Fatalf("missing expected drafts: redisApp=%v redisPolicy=%v bundle=%v", sawRedisApp, sawRedisPolicy, sawBundle)
	}
	// Red Deployment legacy-pvc must NOT get a blueGreen draft.
	for _, d := range report.Drafts {
		if strings.Contains(d.Filename, "legacy-pvc") {
			t.Fatalf("red Deployment legacy-pvc should not emit DeliveryApplication draft: %s", d.Filename)
		}
	}

	// Verify output renderers (text, json, yaml) and --out-dir file writing.
	var textBuf, jsonBuf, yamlBuf bytes.Buffer
	if err := writeDiscoverOutput(&textBuf, report, "text", true); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(textBuf.String(), "[GREEN ]") || !strings.Contains(textBuf.String(), "[YELLOW]") || !strings.Contains(textBuf.String(), "[RED   ]") {
		t.Fatalf("text report missing readiness badges:\n%s", textBuf.String())
	}
	if err := writeDiscoverOutput(&jsonBuf, report, "json", true); err != nil {
		t.Fatal(err)
	}
	var decoded DiscoverReport
	if err := json.Unmarshal(jsonBuf.Bytes(), &decoded); err != nil || decoded.Summary.Total != len(report.Resources) {
		t.Fatalf("json output invalid: %v", err)
	}
	if err := writeDiscoverOutput(&yamlBuf, report, "yaml", true); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(yamlBuf.String(), "kind: DeliveryApplication") || !strings.Contains(yamlBuf.String(), "kind: ReleasePolicy") {
		t.Fatalf("yaml output missing manifests:\n%s", yamlBuf.String())
	}
	outDir := t.TempDir()
	if err := writeDiscoverDrafts(outDir, report.Drafts); err != nil {
		t.Fatal(err)
	}
	entries, err := os.ReadDir(outDir)
	if err != nil || len(entries) != len(report.Drafts) {
		t.Fatalf("expected %d draft files in %s, got %d (err=%v)", len(report.Drafts), outDir, len(entries), err)
	}
	if _, err := os.Stat(filepath.Join(outDir, "shop.redis-application.yaml")); err != nil {
		t.Fatalf("expected redis draft file: %v", err)
	}
}

func TestDiscoverGreenDeploymentPure(t *testing.T) {
	pinnedImg := "registry.example.org/shop/api@sha256:" + strings.Repeat("c", 64)
	cs := fake.NewSimpleClientset(
		&appsv1.Deployment{
			ObjectMeta: metav1.ObjectMeta{Name: "api", Namespace: "prod"},
			Spec: appsv1.DeploymentSpec{
				Replicas: i32(3),
				Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "api"}},
				Template: corev1.PodTemplateSpec{
					ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "api"}},
					Spec: corev1.PodSpec{
						Containers: []corev1.Container{{Name: "api", Image: pinnedImg, Ports: []corev1.ContainerPort{{ContainerPort: 8080}}}},
					},
				},
			},
			Status: appsv1.DeploymentStatus{ReadyReplicas: 3},
		},
		&corev1.Service{
			ObjectMeta: metav1.ObjectMeta{Name: "api", Namespace: "prod"},
			Spec: corev1.ServiceSpec{
				Type:     corev1.ServiceTypeClusterIP,
				Selector: map[string]string{"app": "api"},
				Ports:    []corev1.ServicePort{{Port: 80, TargetPort: intstr.FromInt32(8080), Protocol: corev1.ProtocolTCP}},
			},
		},
	)
	report, err := ScanNamespace(t.Context(), cs, "prod", "agentcd")
	if err != nil {
		t.Fatal(err)
	}
	if report.Summary.Green != 2 || report.Summary.Yellow != 0 || report.Summary.Red != 0 {
		t.Fatalf("expected 2 green resources (Deployment + Service), got %+v (%+v)", report.Summary, report.Resources)
	}
	hpa := &autoscalingv2.HorizontalPodAutoscaler{
		ObjectMeta: metav1.ObjectMeta{Name: "keda-hpa-api", Namespace: "prod", OwnerReferences: []metav1.OwnerReference{{
			APIVersion: "keda.sh/v1alpha1", Kind: v.ScaledObject, Name: "api-scaler", Controller: new(true),
		}}},
		Spec: autoscalingv2.HorizontalPodAutoscalerSpec{MinReplicas: i32(2), MaxReplicas: 10, ScaleTargetRef: autoscalingv2.CrossVersionObjectReference{Kind: "Deployment", APIVersion: "apps/v1", Name: "api"}},
	}
	if _, err := cs.AutoscalingV2().HorizontalPodAutoscalers("prod").Create(t.Context(), hpa, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	report, err = ScanNamespace(t.Context(), cs, "prod", "agentcd")
	if err != nil {
		t.Fatal(err)
	}
	var app struct {
		Spec v.Application `json:"spec"`
	}
	var access struct {
		Spec v.Policy `json:"spec"`
	}
	for _, draft := range report.Drafts {
		switch draft.Kind {
		case "DeliveryApplication":
			if err := yaml.Unmarshal([]byte(draft.YAML), &app); err != nil {
				t.Fatal(err)
			}
		case "ReleasePolicy":
			if err := yaml.Unmarshal([]byte(draft.YAML), &access); err != nil {
				t.Fatal(err)
			}
		}
	}
	s := app.Spec.Autoscaling
	if s == nil || s.Kind != v.ScaledObject || s.Name != "api-scaler" || app.Spec.MinReady != 2 || app.Spec.Risk.MaxReplicas != 10 ||
		!slices.ContainsFunc(access.Spec.Rules, func(r v.Rule) bool {
			return slices.Contains(r.Actions, v.RetargetAutoscaler) && slices.Equal(r.Resources[v.ScaledObject], []string{"api-scaler"})
		}) {
		t.Fatalf("draft failed to grant the ScaledObject instead of its generated HPA: %+v %+v", app, access)
	}
}

func TestDiscoverHelpAndFlagValidation(t *testing.T) {
	var buf bytes.Buffer
	if err := runDiscover(t.Context(), []string{"--help"}, &buf); err != nil {
		t.Fatalf("discover --help failed: %v", err)
	}
	if !strings.Contains(buf.String(), "agentctl discover --namespace NS") {
		t.Fatalf("unexpected help text: %s", buf.String())
	}
	if _, _, err := parseDiscoverFlags(nil); err == nil {
		t.Fatal("expected error when --namespace is omitted")
	}
	if _, _, err := parseDiscoverFlags([]string{"--namespace", "shop", "--output", "xml"}); err == nil {
		t.Fatal("expected error on invalid --output")
	}
}

func TestDiscoverSingleReplicaStatefulSetAndPolicyActions(t *testing.T) {
	pinnedImg := "registry.example.org/data/db@sha256:" + strings.Repeat("d", 64)
	cs := fake.NewSimpleClientset(
		&appsv1.StatefulSet{
			ObjectMeta: metav1.ObjectMeta{Name: "solo-db", Namespace: "data"},
			Spec: appsv1.StatefulSetSpec{
				ServiceName: "solo-db-headless",
				Replicas:    i32(1),
				UpdateStrategy: appsv1.StatefulSetUpdateStrategy{
					Type: appsv1.RollingUpdateStatefulSetStrategyType,
				},
				Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "solo-db"}},
				Template: corev1.PodTemplateSpec{
					ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "solo-db"}},
					Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "db", Image: pinnedImg}}},
				},
			},
			Status: appsv1.StatefulSetStatus{ReadyReplicas: 1},
		},
		&corev1.Service{
			ObjectMeta: metav1.ObjectMeta{Name: "solo-db-headless", Namespace: "data"},
			Spec:       corev1.ServiceSpec{ClusterIP: corev1.ClusterIPNone, Selector: map[string]string{"app": "solo-db"}},
		},
		&appsv1.DaemonSet{
			ObjectMeta: metav1.ObjectMeta{Name: "node-agent", Namespace: "data"},
			Spec: appsv1.DaemonSetSpec{
				UpdateStrategy: appsv1.DaemonSetUpdateStrategy{Type: appsv1.OnDeleteDaemonSetStrategyType},
				Selector:       &metav1.LabelSelector{MatchLabels: map[string]string{"app": "node-agent"}},
				Template: corev1.PodTemplateSpec{
					ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "node-agent"}},
					Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "agent", Image: pinnedImg}}},
				},
			},
		},
	)

	report, err := ScanNamespace(t.Context(), cs, "data", "agentcd")
	if err != nil {
		t.Fatal(err)
	}

	// 1. Single-replica StatefulSet emits SINGLE_REPLICA_STATEFULSET warning and valid 2-element partitions [1, 0].
	var foundWarn bool
	for _, r := range report.Resources {
		if r.Kind == "StatefulSet" && r.Name == "solo-db" {
			foundWarn = slices.ContainsFunc(r.Findings, func(f DiscoverFinding) bool { return f.Code == "SINGLE_REPLICA_STATEFULSET" })
		}
	}
	if !foundWarn {
		t.Fatalf("expected SINGLE_REPLICA_STATEFULSET warning for 1-replica StatefulSet: %+v", report.Resources)
	}

	var sawSTSApp, sawSTSPolicy, sawDSPolicy bool
	for _, d := range report.Drafts {
		var doc map[string]any
		if err := yaml.Unmarshal([]byte(d.YAML), &doc); err != nil {
			t.Fatalf("invalid YAML for %s: %v", d.Filename, err)
		}
		switch d.Filename {
		case "data.solo-db-application.yaml":
			sawSTSApp = true
			spec := doc["spec"].(map[string]any)
			parts := spec["partitions"].([]any)
			if len(parts) != 2 || parts[0].(float64) != 1 || parts[1].(float64) != 0 {
				t.Fatalf("expected 2-element partitions [1, 0] satisfying CRD minItems=2, got %v", parts)
			}
		case "data-solo-db-policy.yaml":
			sawSTSPolicy = true
			rules := doc["spec"].(map[string]any)["rules"].([]any)
			humanActions := rules[2].(map[string]any)["actions"].([]any)
			if !slices.ContainsFunc(humanActions, func(x any) bool { return x == "job" }) {
				t.Fatalf("StatefulSet human policy rule missing 'job' action for preDeploy hook: %v", humanActions)
			}
		case "data-node-agent-policy.yaml":
			sawDSPolicy = true
			rules := doc["spec"].(map[string]any)["rules"].([]any)
			ciActions := rules[0].(map[string]any)["actions"].([]any)
			if !slices.ContainsFunc(ciActions, func(x any) bool { return x == "register" }) {
				t.Fatalf("DaemonSet CI policy rule missing 'register' action: %v", ciActions)
			}
			humanActions := rules[2].(map[string]any)["actions"].([]any)
			for _, req := range []string{"daemonPatch", "daemonWave", "decision", "cancel", "resolve", "operation"} {
				if !slices.ContainsFunc(humanActions, func(x any) bool { return x == req }) {
					t.Fatalf("DaemonSet human policy rule missing required action %q: %v", req, humanActions)
				}
			}
		}
	}
	if !sawSTSApp || !sawSTSPolicy || !sawDSPolicy {
		t.Fatalf("missing drafts: stsApp=%v stsPolicy=%v dsPolicy=%v", sawSTSApp, sawSTSPolicy, sawDSPolicy)
	}
}

func TestDiscoverDetectsFluxAndHelmManagers(t *testing.T) {
	const ns = "platform"
	pinnedImg := "registry.example.org/platform/api@sha256:" + strings.Repeat("c", 64)
	cs := fake.NewSimpleClientset(
		&appsv1.Deployment{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "flux-api",
				Namespace: ns,
				Labels: map[string]string{
					"kustomize.toolkit.fluxcd.io/name":      "apps",
					"kustomize.toolkit.fluxcd.io/namespace": "flux-system",
				},
			},
			Spec: appsv1.DeploymentSpec{
				Replicas: i32(2),
				Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "flux-api"}},
				Template: corev1.PodTemplateSpec{
					ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "flux-api"}},
					Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "app", Image: pinnedImg}}},
				},
			},
			Status: appsv1.DeploymentStatus{ReadyReplicas: 2},
		},
		&corev1.Service{
			ObjectMeta: metav1.ObjectMeta{
				Name:        "flux-api",
				Namespace:   ns,
				Annotations: map[string]string{"meta.helm.sh/release-name": "platform-rel"},
				Labels:      map[string]string{"app.kubernetes.io/managed-by": "Helm"},
			},
			Spec: corev1.ServiceSpec{
				Type:     corev1.ServiceTypeClusterIP,
				Selector: map[string]string{"app": "flux-api"},
				Ports:    []corev1.ServicePort{{Port: 80, TargetPort: intstr.FromInt32(8080), Protocol: corev1.ProtocolTCP}},
			},
		},
	)

	report, err := ScanNamespace(t.Context(), cs, ns, "agentcd")
	if err != nil {
		t.Fatalf("ScanNamespace failed: %v", err)
	}
	var dep, svc *DiscoverResource
	for i := range report.Resources {
		r := &report.Resources[i]
		if r.Kind == "Deployment" && r.Name == "flux-api" {
			dep = r
		}
		if r.Kind == "Service" && r.Name == "flux-api" {
			svc = r
		}
	}
	if dep == nil || !slices.Equal(dep.GitOpsManagers, []string{"flux"}) || dep.ArgoManaged {
		t.Fatalf("expected flux manager on Deployment, got %+v", dep)
	}
	if !slices.ContainsFunc(dep.Findings, func(f DiscoverFinding) bool { return f.Code == "FLUX_TRACKING_DETECTED" }) {
		t.Fatalf("expected FLUX_TRACKING_DETECTED finding, got %+v", dep.Findings)
	}
	if svc == nil || !slices.Equal(svc.GitOpsManagers, []string{"helm"}) {
		t.Fatalf("expected helm manager on Service, got %+v", svc)
	}
	if !slices.ContainsFunc(svc.Findings, func(f DiscoverFinding) bool { return f.Code == "HELM_MANAGED_DETECTED" }) {
		t.Fatalf("expected HELM_MANAGED_DETECTED finding, got %+v", svc.Findings)
	}
	rendered := renderDiscoverText(report, false)
	if !strings.Contains(rendered, "[Flux]") || !strings.Contains(rendered, "[Helm]") {
		t.Fatalf("expected [Flux] and [Helm] badges in text output:\n%s", rendered)
	}
}
