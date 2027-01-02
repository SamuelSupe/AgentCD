package main

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"unicode"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/workflow"
	appsv1 "k8s.io/api/apps/v1"
	autoscalingv2 "k8s.io/api/autoscaling/v2"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/clientcmd"
	"sigs.k8s.io/yaml"
)

const discoverHelpText = `agentctl discover - read-only Kubernetes namespace migration readiness scanner

Usage:
  agentctl discover --namespace NS [flags]

Flags:
  --namespace, -n NS               Target Kubernetes namespace to scan (required)
  --kubeconfig PATH                Path to kubeconfig (defaults to KUBECONFIG / ~/.kube/config)
  --context NAME                   Kubeconfig context override
  --control-plane-namespace NS     Namespace for generated AgentCD manifests (default: agentcd)
  --output, -o FORMAT              Output format: text | json | yaml (default: text)
  --drafts                         Include ready-to-edit YAML drafts in text output (default: true)
  --out-dir DIR                    Write generated YAML draft files into DIR

Read-only scanner: only lists Deployments, StatefulSets, DaemonSets, CronJobs, Services,
HorizontalPodAutoscalers, PersistentVolumeClaims, PodDisruptionBudgets, and NetworkPolicies.
Never reads Secrets and never modifies cluster state.
`

type (
	DiscoverFinding struct {
		Severity string `json:"severity"` // info | warning | blocker
		Code     string `json:"code"`
		Message  string `json:"message"`
	}
	DiscoverResource struct {
		Kind             string            `json:"kind"`
		Name             string            `json:"name"`
		Readiness        string            `json:"readiness"` // green | yellow | red
		RecommendedTrack string            `json:"recommendedTrack"`
		Strategy         string            `json:"strategy,omitempty"`
		ArgoManaged      bool              `json:"argoManaged,omitempty"`
		GitOpsManagers   []string          `json:"gitopsManagers,omitempty"`
		Images           []string          `json:"images,omitempty"`
		MatchedServices  []string          `json:"matchedServices,omitempty"`
		HPAs             []string          `json:"hpas,omitempty"`
		Autoscaling      *v.Autoscaling    `json:"autoscaling,omitempty"`
		PVCs             []string          `json:"pvcs,omitempty"`
		Findings         []DiscoverFinding `json:"findings,omitempty"`
	}
	DiscoverDraft struct {
		Name     string `json:"name"`
		Filename string `json:"filename"`
		Kind     string `json:"kind"`
		YAML     string `json:"yaml"`
	}
	DiscoverSummary struct {
		Total  int `json:"total"`
		Green  int `json:"green"`
		Yellow int `json:"yellow"`
		Red    int `json:"red"`
	}
	DiscoverReport struct {
		Namespace             string             `json:"namespace"`
		ControlPlaneNamespace string             `json:"controlPlaneNamespace"`
		Summary               DiscoverSummary    `json:"summary"`
		Warnings              []DiscoverFinding  `json:"warnings,omitempty"`
		Resources             []DiscoverResource `json:"resources"`
		Drafts                []DiscoverDraft    `json:"drafts,omitempty"`
	}
	discoverOptions struct {
		namespace             string
		kubeconfig            string
		kubeContext           string
		controlPlaneNamespace string
		output                string
		includeDrafts         bool
		outDir                string
	}
)

func runDiscover(ctx context.Context, argv []string, out io.Writer) error {
	opts, showHelp, err := parseDiscoverFlags(argv)
	if err != nil {
		return err
	}
	if showHelp {
		_, err := io.WriteString(out, discoverHelpText)
		return err
	}
	cs, err := newKubeClientset(opts.kubeconfig, opts.kubeContext)
	if err != nil {
		return err
	}
	report, err := ScanNamespace(ctx, cs, opts.namespace, opts.controlPlaneNamespace)
	if err != nil {
		return err
	}
	if opts.outDir != "" {
		if err := writeDiscoverDrafts(opts.outDir, report.Drafts); err != nil {
			return err
		}
	}
	return writeDiscoverOutput(out, report, opts.output, opts.includeDrafts)
}

func parseDiscoverFlags(argv []string) (discoverOptions, bool, error) {
	opts := discoverOptions{
		controlPlaneNamespace: "agentcd",
		output:                "text",
		includeDrafts:         true,
	}
	fs := flag.NewFlagSet("discover", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	fs.StringVar(&opts.namespace, "namespace", "", "")
	fs.StringVar(&opts.namespace, "n", "", "")
	fs.StringVar(&opts.kubeconfig, "kubeconfig", "", "")
	fs.StringVar(&opts.kubeContext, "context", "", "")
	fs.StringVar(&opts.controlPlaneNamespace, "control-plane-namespace", "agentcd", "")
	fs.StringVar(&opts.output, "output", "text", "")
	fs.StringVar(&opts.output, "o", "text", "")
	fs.BoolVar(&opts.includeDrafts, "drafts", true, "")
	fs.StringVar(&opts.outDir, "out-dir", "", "")
	if err := fs.Parse(argv); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return opts, true, nil
		}
		return opts, false, v.Err(400, "INVALID_ARGUMENT", "%s", err.Error())
	}
	if fs.NArg() > 0 {
		if fs.NArg() == 1 && opts.namespace == "" && workflow.Name(fs.Arg(0)) {
			opts.namespace = fs.Arg(0)
		} else {
			return opts, false, v.Err(400, "INVALID_ARGUMENT", "unexpected positional argument; use --namespace NS")
		}
	}
	if !workflow.Name(opts.namespace) {
		return opts, false, v.Err(400, "INVALID_ARGUMENT", "valid --namespace is required")
	}
	if !workflow.Name(opts.controlPlaneNamespace) {
		return opts, false, v.Err(400, "INVALID_ARGUMENT", "invalid --control-plane-namespace")
	}
	switch opts.output {
	case "text", "json", "yaml":
	default:
		return opts, false, v.Err(400, "INVALID_ARGUMENT", "unsupported --output %q; expected text, json or yaml", opts.output)
	}
	return opts, false, nil
}

func newKubeClientset(kubeconfigPath, kubeContext string) (kubernetes.Interface, error) {
	rules := clientcmd.NewDefaultClientConfigLoadingRules()
	if kubeconfigPath != "" {
		rules.ExplicitPath = kubeconfigPath
	}
	overrides := &clientcmd.ConfigOverrides{}
	if kubeContext != "" {
		overrides.CurrentContext = kubeContext
	}
	restCfg, err := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(rules, overrides).ClientConfig()
	if err != nil {
		return nil, v.Err(400, "KUBECONFIG_ERROR", "failed to load kubeconfig: %v", err)
	}
	cs, err := kubernetes.NewForConfig(restCfg)
	if err != nil {
		return nil, v.Err(500, "KUBE_CLIENT_ERROR", "failed to construct Kubernetes client: %v", err)
	}
	return cs, nil
}

// ScanNamespace performs a strictly read-only scan of one namespace and
// classifies Deployments, StatefulSets, DaemonSets, CronJobs, and Services
// for AgentCD migration readiness, emitting ready-to-edit YAML drafts.
// It never lists or reads Secrets and never writes to the cluster.
func ScanNamespace(ctx context.Context, cs kubernetes.Interface, namespace, controlPlaneNS string) (DiscoverReport, error) {
	if !workflow.Name(namespace) {
		return DiscoverReport{}, v.Err(400, "INVALID_ARGUMENT", "invalid namespace %q", namespace)
	}
	controlPlaneNS = cmp.Or(controlPlaneNS, "agentcd")
	report := DiscoverReport{
		Namespace:             namespace,
		ControlPlaneNamespace: controlPlaneNS,
		Resources:             []DiscoverResource{},
		Drafts:                []DiscoverDraft{},
	}

	deploys, err := cs.AppsV1().Deployments(namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		return report, v.Err(502, "KUBE_LIST_FAILED", "list deployments in %s: %v", namespace, err)
	}
	stsList, err := cs.AppsV1().StatefulSets(namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		return report, v.Err(502, "KUBE_LIST_FAILED", "list statefulsets in %s: %v", namespace, err)
	}
	dsList, err := cs.AppsV1().DaemonSets(namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		return report, v.Err(502, "KUBE_LIST_FAILED", "list daemonsets in %s: %v", namespace, err)
	}
	cjList, err := cs.BatchV1().CronJobs(namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		return report, v.Err(502, "KUBE_LIST_FAILED", "list cronjobs in %s: %v", namespace, err)
	}
	svcList, err := cs.CoreV1().Services(namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		return report, v.Err(502, "KUBE_LIST_FAILED", "list services in %s: %v", namespace, err)
	}

	// Best-effort secondary reads (HPA, PVC, PDB, NetworkPolicy): warn on RBAC denial instead of failing.
	var hpas []autoscalingv2.HorizontalPodAutoscaler
	if list, herr := cs.AutoscalingV2().HorizontalPodAutoscalers(namespace).List(ctx, metav1.ListOptions{}); herr == nil {
		hpas = list.Items
	} else if !apierrors.IsNotFound(herr) {
		report.Warnings = append(report.Warnings, DiscoverFinding{
			Severity: "warning", Code: "HPA_SCAN_SKIPPED",
			Message: fmt.Sprintf("could not list HorizontalPodAutoscalers in %s: %v", namespace, herr),
		})
	}
	var pvcs []corev1.PersistentVolumeClaim
	if list, perr := cs.CoreV1().PersistentVolumeClaims(namespace).List(ctx, metav1.ListOptions{}); perr == nil {
		pvcs = list.Items
	} else if !apierrors.IsNotFound(perr) {
		report.Warnings = append(report.Warnings, DiscoverFinding{
			Severity: "warning", Code: "PVC_SCAN_SKIPPED",
			Message: fmt.Sprintf("could not list PersistentVolumeClaims in %s: %v", namespace, perr),
		})
	}
	hasPDB := false
	if list, perr := cs.PolicyV1().PodDisruptionBudgets(namespace).List(ctx, metav1.ListOptions{}); perr == nil {
		hasPDB = len(list.Items) > 0
	}
	hasNetPol := false
	if list, nerr := cs.NetworkingV1().NetworkPolicies(namespace).List(ctx, metav1.ListOptions{}); nerr == nil {
		hasNetPol = len(list.Items) > 0
	}

	// Deterministic ordering.
	slices.SortFunc(deploys.Items, func(a, b appsv1.Deployment) int { return strings.Compare(a.Name, b.Name) })
	slices.SortFunc(stsList.Items, func(a, b appsv1.StatefulSet) int { return strings.Compare(a.Name, b.Name) })
	slices.SortFunc(dsList.Items, func(a, b appsv1.DaemonSet) int { return strings.Compare(a.Name, b.Name) })
	slices.SortFunc(cjList.Items, func(a, b batchv1.CronJob) int { return strings.Compare(a.Name, b.Name) })
	slices.SortFunc(svcList.Items, func(a, b corev1.Service) int { return strings.Compare(a.Name, b.Name) })

	// Index HPAs by target kind/name.
	hpaByTarget := map[string][]string{}
	hpaByName := map[string]autoscalingv2.HorizontalPodAutoscaler{}
	for _, h := range hpas {
		hpaByName[h.Name] = h
		key := h.Spec.ScaleTargetRef.Kind + "/" + h.Spec.ScaleTargetRef.Name
		hpaByTarget[key] = append(hpaByTarget[key], h.Name)
	}
	for k := range hpaByTarget {
		slices.Sort(hpaByTarget[k])
	}

	// Index Services -> matched workloads, and headless services by name.
	svcByName := make(map[string]corev1.Service, len(svcList.Items))
	svcTargets := make(map[string][]string, len(svcList.Items))
	workloadServices := map[string][]corev1.Service{}
	for _, svc := range svcList.Items {
		svcByName[svc.Name] = svc
		if len(svc.Spec.Selector) == 0 {
			continue
		}
		sel := labels.SelectorFromSet(svc.Spec.Selector)
		for _, d := range deploys.Items {
			if sel.Matches(labels.Set(d.Spec.Template.Labels)) {
				key := "Deployment/" + d.Name
				svcTargets[svc.Name] = append(svcTargets[svc.Name], key)
				workloadServices[key] = append(workloadServices[key], svc)
			}
		}
		for _, s := range stsList.Items {
			if sel.Matches(labels.Set(s.Spec.Template.Labels)) {
				key := "StatefulSet/" + s.Name
				svcTargets[svc.Name] = append(svcTargets[svc.Name], key)
			}
		}
		for _, ds := range dsList.Items {
			if sel.Matches(labels.Set(ds.Spec.Template.Labels)) {
				key := "DaemonSet/" + ds.Name
				svcTargets[svc.Name] = append(svcTargets[svc.Name], key)
			}
		}
	}

	usedApps := map[string]bool{}
	claimApp := func(base, fallbackSuffix string) string {
		if !usedApps[base] {
			usedApps[base] = true
			return base
		}
		cand := dnsLabelWithSuffix(base, fallbackSuffix)
		for i := 2; usedApps[cand]; i++ {
			cand = dnsLabelWithSuffix(base, fmt.Sprintf("%s-%d", fallbackSuffix, i))
		}
		usedApps[cand] = true
		return cand
	}

	// Classify Deployments.
	existingDeploys := make(map[string]bool, len(deploys.Items))
	for _, d := range deploys.Items {
		existingDeploys[d.Name] = true
	}
	existingSvcs := make(map[string]bool, len(svcByName))
	for name := range svcByName {
		existingSvcs[name] = true
	}
	for _, d := range deploys.Items {
		svcs := workloadServices["Deployment/"+d.Name]
		res := classifyDeployment(d, svcs, svcTargets, hpaByTarget["Deployment/"+d.Name])
		var hpa *autoscalingv2.HorizontalPodAutoscaler
		invalidScalerName := false
		if len(res.HPAs) == 1 {
			h := hpaByName[res.HPAs[0]]
			hpa = &h
			res.Autoscaling = &v.Autoscaling{Kind: v.HorizontalPodAutoscaler, Name: h.Name}
			if owner := controllerOwner(h.ObjectMeta); owner != nil {
				if owner.Kind == v.ScaledObject && strings.HasPrefix(owner.APIVersion, "keda.sh/") {
					res.Autoscaling = &v.Autoscaling{Kind: v.ScaledObject, Name: owner.Name}
				} else {
					res.Autoscaling = nil
				}
			}
			if res.Autoscaling != nil && !workflow.Name(res.Autoscaling.Name) {
				invalidScalerName = true
				res.Readiness = "red"
				res.Findings = append(res.Findings, DiscoverFinding{
					Severity: "blocker", Code: "INVALID_AUTOSCALER_NAME",
					Message: fmt.Sprintf("%s name %q is not a valid DNS-1123 label required by AgentCD", res.Autoscaling.Kind, res.Autoscaling.Name),
				})
				res.Autoscaling = nil
			}
		}
		if len(res.HPAs) > 0 && res.Autoscaling == nil && !invalidScalerName {
			res.Readiness = "red"
			res.Findings = append(res.Findings, DiscoverFinding{Severity: "blocker", Code: "AUTOSCALER_CONFLICT", Message: "Resolve conflicting or controller-owned HPAs before adoption."})
		}
		report.Resources = append(report.Resources, res)
		if res.Readiness != "red" {
			appName := claimApp(d.Name, "-deploy")
			report.Drafts = append(report.Drafts, buildDeploymentDrafts(namespace, controlPlaneNS, appName, d, svcs, res.Autoscaling, hpa, existingDeploys, existingSvcs)...)
		}
	}

	// Classify StatefulSets.
	for _, s := range stsList.Items {
		matchedPVCs := statefulSetPVCs(s, pvcs)
		res := classifyStatefulSet(s, svcByName, hpaByTarget["StatefulSet/"+s.Name], matchedPVCs)
		report.Resources = append(report.Resources, res)
		if res.Readiness != "red" {
			appName := claimApp(s.Name, "-sts")
			report.Drafts = append(report.Drafts, buildStatefulSetDrafts(namespace, controlPlaneNS, appName, s)...)
		}
	}

	// Classify DaemonSets.
	for _, ds := range dsList.Items {
		res := classifyDaemonSet(ds)
		report.Resources = append(report.Resources, res)
		if res.Readiness != "red" {
			appName := claimApp(ds.Name, "-ds")
			report.Drafts = append(report.Drafts, buildDaemonSetDrafts(namespace, controlPlaneNS, appName, ds)...)
		}
	}

	// Classify CronJobs.
	for _, cj := range cjList.Items {
		res := classifyCronJob(cj)
		report.Resources = append(report.Resources, res)
	}

	// Classify Services.
	stsHeadless := map[string]string{}
	for _, s := range stsList.Items {
		if s.Spec.ServiceName != "" {
			stsHeadless[s.Spec.ServiceName] = s.Name
		}
	}
	hasStandaloneService := false
	for _, svc := range svcList.Items {
		res := classifyService(svc, svcTargets[svc.Name], stsHeadless[svc.Name])
		report.Resources = append(report.Resources, res)
		if res.RecommendedTrack == "ManifestBundle" {
			hasStandaloneService = true
		}
	}

	// Emit Track B ManifestBundle draft when namespace contains CronJobs or static infra objects.
	if len(cjList.Items) > 0 || len(hpas) > 0 || hasPDB || hasNetPol || hasStandaloneService {
		bundleApp := claimApp("infra", "-bundle")
		report.Drafts = append(report.Drafts, buildManifestBundleDraft(namespace, controlPlaneNS, bundleApp, len(cjList.Items) > 0, len(hpas) > 0, hasPDB, hasNetPol, hasStandaloneService))
	}

	for _, r := range report.Resources {
		report.Summary.Total++
		switch r.Readiness {
		case "green":
			report.Summary.Green++
		case "yellow":
			report.Summary.Yellow++
		case "red":
			report.Summary.Red++
		}
	}
	return report, nil
}

type externalManagers struct {
	argo        bool
	argoMarkers []string
	flux        bool
	fluxMarkers []string
	helm        bool
	helmMarkers []string
	names       []string
}

func detectExternalManagers(meta metav1.ObjectMeta) externalManagers {
	var out externalManagers
	out.argo, out.argoMarkers = hasArgoTracking(meta)
	if out.argo {
		out.names = append(out.names, "argocd")
	}
	for _, k := range []string{
		"kustomize.toolkit.fluxcd.io/name",
		"kustomize.toolkit.fluxcd.io/namespace",
		"helm.toolkit.fluxcd.io/name",
		"helm.toolkit.fluxcd.io/namespace",
	} {
		if val, ok := meta.Labels[k]; ok && val != "" {
			out.fluxMarkers = append(out.fluxMarkers, "label:"+k+"="+sanitizeTerminal(val, 128))
		}
		if val, ok := meta.Annotations[k]; ok && val != "" {
			out.fluxMarkers = append(out.fluxMarkers, "annotation:"+k+"="+sanitizeTerminal(val, 128))
		}
	}
	if len(out.fluxMarkers) > 0 {
		out.flux = true
		out.names = append(out.names, "flux")
	}
	for _, k := range []string{"meta.helm.sh/release-name", "meta.helm.sh/release-namespace"} {
		if val, ok := meta.Annotations[k]; ok && val != "" {
			out.helmMarkers = append(out.helmMarkers, "annotation:"+k+"="+sanitizeTerminal(val, 128))
		}
	}
	if val, ok := meta.Labels["app.kubernetes.io/managed-by"]; ok && strings.EqualFold(val, "Helm") {
		out.helmMarkers = append(out.helmMarkers, "label:app.kubernetes.io/managed-by="+sanitizeTerminal(val, 128))
	}
	if len(out.helmMarkers) > 0 {
		out.helm = true
		out.names = append(out.names, "helm")
	}
	return out
}

func appendExternalManagerFindings(dst *[]DiscoverFinding, mgr externalManagers, argoMsg, fluxMsg, helmMsg string) {
	if mgr.argo {
		*dst = append(*dst, DiscoverFinding{
			Severity: "warning", Code: "ARGO_TRACKING_DETECTED",
			Message: fmt.Sprintf(argoMsg, strings.Join(mgr.argoMarkers, ", ")),
		})
	}
	if mgr.flux {
		*dst = append(*dst, DiscoverFinding{
			Severity: "warning", Code: "FLUX_TRACKING_DETECTED",
			Message: fmt.Sprintf(fluxMsg, strings.Join(mgr.fluxMarkers, ", ")),
		})
	}
	if mgr.helm {
		*dst = append(*dst, DiscoverFinding{
			Severity: "warning", Code: "HELM_MANAGED_DETECTED",
			Message: fmt.Sprintf(helmMsg, strings.Join(mgr.helmMarkers, ", ")),
		})
	}
}

func hasArgoTracking(meta metav1.ObjectMeta) (bool, []string) {
	var markers []string
	for _, k := range []string{"argocd.argoproj.io/tracking-id", "argocd.argoproj.io/sync-options", "argocd.argoproj.io/hook"} {
		if _, ok := meta.Annotations[k]; ok {
			markers = append(markers, "annotation:"+k)
		}
	}
	if val, ok := meta.Labels["app.kubernetes.io/instance"]; ok && val != "" {
		if len(markers) > 0 || strings.Contains(strings.ToLower(val), "argo") {
			markers = append(markers, "label:app.kubernetes.io/instance="+val)
		}
	}
	return len(markers) > 0, markers
}

func controllerOwner(meta metav1.ObjectMeta) *metav1.OwnerReference {
	for i := range meta.OwnerReferences {
		if meta.OwnerReferences[i].Controller != nil && *meta.OwnerReferences[i].Controller {
			return &meta.OwnerReferences[i]
		}
	}
	return nil
}

func podVolumesSummary(spec corev1.PodSpec) (pvcs []string, hostPaths []string) {
	for _, vol := range spec.Volumes {
		if vol.PersistentVolumeClaim != nil {
			pvcs = append(pvcs, vol.PersistentVolumeClaim.ClaimName)
		}
		if vol.HostPath != nil {
			hostPaths = append(hostPaths, vol.HostPath.Path)
		}
	}
	slices.Sort(pvcs)
	slices.Sort(hostPaths)
	return pvcs, hostPaths
}

func validDiscoverImage(img string) bool {
	if img == "" || len(img) > 512 || strings.Contains(img, "*") {
		return false
	}
	for _, r := range img {
		if unicode.IsSpace(r) || r < 0x20 || r == 0x7f || (r >= 0x80 && r <= 0x9f) ||
			r == 0x061c || r == 0x200e || r == 0x200f ||
			(r >= 0x202a && r <= 0x202e) || (r >= 0x2066 && r <= 0x2069) || r == 0xfeff ||
			r == 0x2028 || r == 0x2029 {
			return false
		}
	}
	return workflow.Repository(imageRepository(img))
}

func appendInvalidImageFindings(dst *[]DiscoverFinding, spec corev1.PodSpec) {
	for _, c := range spec.Containers {
		if !validDiscoverImage(c.Image) {
			*dst = append(*dst, DiscoverFinding{
				Severity: "blocker", Code: "INVALID_IMAGE_REF",
				Message: fmt.Sprintf("container %q has invalid or unsafe image reference %q", c.Name, sanitizeTerminal(c.Image, 128)),
			})
		}
	}
}

func safeDraftImageAndRepo(img string) (string, string) {
	repo := imageRepository(img)
	if !validDiscoverImage(img) || !workflow.Repository(repo) {
		return "registry.example.org/app@sha256:REPLACE_WITH_DIGEST", "registry.example.org/app"
	}
	return img, repo
}

func sanitizeTerminalMultiline(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	for _, r := range s {
		if r == '\n' {
			b.WriteRune(r)
			continue
		}
		if r == '\r' || r == 0x2028 || r == 0x2029 ||
			r < 0x20 || r == 0x7f || (r >= 0x80 && r <= 0x9f) ||
			r == 0x061c || r == 0x200e || r == 0x200f ||
			(r >= 0x202a && r <= 0x202e) || (r >= 0x2066 && r <= 0x2069) || r == 0xfeff {
			continue
		}
		b.WriteRune(r)
	}
	return b.String()
}

func podImages(spec corev1.PodSpec) (all []string, mutable []string) {
	for _, c := range spec.Containers {
		all = append(all, c.Image)
		if !strings.Contains(c.Image, "@sha256:") {
			mutable = append(mutable, c.Name+"="+c.Image)
		}
	}
	return all, mutable
}

func computeReadiness(findings []DiscoverFinding, defaultLevel string) string {
	level := defaultLevel
	for _, f := range findings {
		if f.Severity == "blocker" {
			return "red"
		}
		if f.Severity == "warning" && level == "green" {
			level = "yellow"
		}
	}
	return level
}

func classifyDeployment(d appsv1.Deployment, svcs []corev1.Service, svcTargets map[string][]string, hpas []string) DiscoverResource {
	images, mutable := podImages(d.Spec.Template.Spec)
	pvcs, hostPaths := podVolumesSummary(d.Spec.Template.Spec)
	mgr := detectExternalManagers(d.ObjectMeta)
	res := DiscoverResource{
		Kind:             "Deployment",
		Name:             d.Name,
		RecommendedTrack: "DeliveryApplication",
		Strategy:         "blueGreen",
		ArgoManaged:      mgr.argo,
		GitOpsManagers:   mgr.names,
		Images:           images,
		HPAs:             hpas,
		PVCs:             pvcs,
	}
	for _, s := range svcs {
		res.MatchedServices = append(res.MatchedServices, s.Name)
	}
	if !workflow.Name(d.Name) {
		res.Findings = append(res.Findings, DiscoverFinding{
			Severity: "blocker", Code: "INVALID_WORKLOAD_NAME",
			Message: fmt.Sprintf("Deployment name %q is not a valid DNS-1123 label required by AgentCD", d.Name),
		})
	}
	if owner := controllerOwner(d.ObjectMeta); owner != nil {
		res.Findings = append(res.Findings, DiscoverFinding{
			Severity: "blocker", Code: "CONTROLLER_OWNED",
			Message: fmt.Sprintf("controlled by %s/%s (%s); migrate to native Deployment or manage the parent CustomResource", owner.Kind, owner.Name, owner.APIVersion),
		})
	}
	if len(pvcs) > 0 {
		res.Findings = append(res.Findings, DiscoverFinding{
			Severity: "blocker", Code: "PVC_MOUNTED_ON_DEPLOYMENT",
			Message: fmt.Sprintf("mounts PVC(s) %s; blue-green dual-slot cloning rejects PVC mounts (migrate to StatefulSet partition strategy)", strings.Join(pvcs, ", ")),
		})
	}
	if len(hostPaths) > 0 {
		res.Findings = append(res.Findings, DiscoverFinding{
			Severity: "blocker", Code: "HOSTPATH_VOLUME_REJECTED",
			Message: fmt.Sprintf("mounts hostPath volume(s) %s; rejected by Deployment adoption", strings.Join(hostPaths, ", ")),
		})
	}
	if len(d.Spec.Template.Spec.Containers) == 0 {
		res.Findings = append(res.Findings, DiscoverFinding{
			Severity: "blocker", Code: "NO_CONTAINERS",
			Message: "Deployment pod template defines zero containers",
		})
	}
	appendInvalidImageFindings(&res.Findings, d.Spec.Template.Spec)
	if d.Spec.Selector != nil && len(d.Spec.Selector.MatchExpressions) > 0 {
		res.Findings = append(res.Findings, DiscoverFinding{
			Severity: "warning", Code: "SELECTOR_MATCH_EXPRESSIONS",
			Message: "spec.selector uses matchExpressions; AgentCD adoption requires matchLabels-only selectors",
		})
	}
	appendExternalManagerFindings(&res.Findings, mgr,
		"Argo CD tracking markers detected (%s); disable syncPolicy.automated and strip top-level tracking metadata before app_adopt",
		"Flux tracking markers detected (%s); suspend the managing Kustomization/HelmRelease and remove workload reconciliation before app_adopt",
		"Helm release markers detected (%s); stop running helm upgrade against this workload to prevent concurrent writes",
	)
	if len(hpas) > 0 {
		res.Findings = append(res.Findings, DiscoverFinding{
			Severity: "warning", Code: "HPA_MANAGED_REPLICAS",
			Message: fmt.Sprintf("targeted by HPA %s; verify spec.autoscaling, policy bounds and the agentcd-autoscaling role before adoption", strings.Join(hpas, ", ")),
		})
	}
	if len(mutable) > 0 {
		res.Findings = append(res.Findings, DiscoverFinding{
			Severity: "warning", Code: "MUTABLE_IMAGE_TAG",
			Message: fmt.Sprintf("runs mutable image tag(s) (%s); pin current image in spec.versions for adoption and register @sha256: digests via CI", strings.Join(mutable, ", ")),
		})
	}
	if d.Spec.Paused {
		res.Findings = append(res.Findings, DiscoverFinding{
			Severity: "warning", Code: "WORKLOAD_PAUSED",
			Message: "Deployment rollout is paused; unpause before zero-downtime adoption",
		})
	}
	wantReplicas := int32(1)
	if d.Spec.Replicas != nil {
		wantReplicas = *d.Spec.Replicas
	}
	if d.Status.ReadyReplicas < wantReplicas {
		res.Findings = append(res.Findings, DiscoverFinding{
			Severity: "warning", Code: "NOT_FULLY_READY",
			Message: fmt.Sprintf("readyReplicas=%d < desired replicas=%d", d.Status.ReadyReplicas, wantReplicas),
		})
	}
	if len(svcs) == 0 {
		res.Findings = append(res.Findings, DiscoverFinding{
			Severity: "warning", Code: "NO_MATCHING_SERVICE",
			Message: "no Service selector matches this Deployment; attach an exclusive ClusterIP/LoadBalancer Service for blueGreen routing",
		})
	} else {
		for _, svc := range svcs {
			if targets := svcTargets[svc.Name]; len(targets) > 1 {
				res.Findings = append(res.Findings, DiscoverFinding{
					Severity: "warning", Code: "FOREIGN_BACKEND_RISK",
					Message: fmt.Sprintf("Service %s matches multiple workloads (%s); split exclusive Service to avoid FOREIGN_BACKEND", svc.Name, strings.Join(targets, ", ")),
				})
			}
			if svc.Spec.ClusterIP == corev1.ClusterIPNone {
				res.Findings = append(res.Findings, DiscoverFinding{
					Severity: "warning", Code: "HEADLESS_SERVICE_UNSUPPORTED",
					Message: fmt.Sprintf("Service %s is headless (clusterIP: None); blueGreen requires ClusterIP or LoadBalancer Service", svc.Name),
				})
			}
			if svc.Spec.Type == corev1.ServiceTypeNodePort || svc.Spec.Type == corev1.ServiceTypeExternalName {
				res.Findings = append(res.Findings, DiscoverFinding{
					Severity: "warning", Code: "UNSUPPORTED_SERVICE_TYPE",
					Message: fmt.Sprintf("Service %s has type %s; blueGreen supports ClusterIP or existing LoadBalancer", svc.Name, svc.Spec.Type),
				})
			}
			if svc.Spec.PublishNotReadyAddresses {
				res.Findings = append(res.Findings, DiscoverFinding{
					Severity: "warning", Code: "PUBLISH_NOT_READY_ADDRESSES",
					Message: fmt.Sprintf("Service %s sets publishNotReadyAddresses=true; unsupported for blueGreen adoption", svc.Name),
				})
			}
			if svc.Spec.ExternalTrafficPolicy == corev1.ServiceExternalTrafficPolicyLocal {
				res.Findings = append(res.Findings, DiscoverFinding{
					Severity: "warning", Code: "LOCAL_TRAFFIC_POLICY",
					Message: fmt.Sprintf("Service %s uses externalTrafficPolicy=Local; configure localTrafficMode in DeliveryApplication", svc.Name),
				})
			}
			if !workflow.Name(svc.Name) {
				res.Findings = append(res.Findings, DiscoverFinding{
					Severity: "warning", Code: "INVALID_SERVICE_NAME",
					Message: fmt.Sprintf("Service %q is not a valid DNS-1123 label required by DeliveryApplication", svc.Name),
				})
			}
			if serviceHasNonTCPPort(svc) {
				res.Findings = append(res.Findings, DiscoverFinding{
					Severity: "warning", Code: "NON_TCP_SERVICE_PORT",
					Message: fmt.Sprintf("Service %s exposes non-TCP port(s); blueGreen supports TCP ports only", svc.Name),
				})
			}
		}
		eligible := eligibleDeploymentServices(svcs)
		if len(eligible) == 0 {
			res.Findings = append(res.Findings, DiscoverFinding{
				Severity: "warning", Code: "NO_ELIGIBLE_SERVICE",
				Message: fmt.Sprintf("none of the matching Services for Deployment %s are eligible for blueGreen adoption", d.Name),
			})
		}
		if len(eligible) > workflow.MaxServices {
			res.Findings = append(res.Findings, DiscoverFinding{
				Severity: "warning", Code: "TOO_MANY_SERVICES",
				Message: fmt.Sprintf("%d eligible Services match Deployment %s; DeliveryApplication supports at most %d", len(eligible), d.Name, workflow.MaxServices),
			})
		}
		container, _, cPort := primaryContainer(d.Spec.Template.Spec)
		ports, _, conflicts := collectDeploymentPorts(d, container, cPort, eligible)
		if len(ports) > workflow.MaxPorts {
			res.Findings = append(res.Findings, DiscoverFinding{
				Severity: "warning", Code: "TOO_MANY_PORTS",
				Message: fmt.Sprintf("%d distinct ports exposed across eligible Services; DeliveryApplication supports at most %d", len(ports), workflow.MaxPorts),
			})
		}
		for _, conflict := range conflicts {
			res.Findings = append(res.Findings, DiscoverFinding{
				Severity: "warning", Code: "PORT_MAPPING_CONFLICT",
				Message: conflict,
			})
		}
	}
	res.Readiness = computeReadiness(res.Findings, "green")
	return res
}

func statefulSetPVCs(s appsv1.StatefulSet, pvcs []corev1.PersistentVolumeClaim) []string {
	var out []string
	seen := map[string]bool{}
	for _, tpl := range s.Spec.VolumeClaimTemplates {
		prefix := tpl.Name + "-" + s.Name + "-"
		for _, p := range pvcs {
			if strings.HasPrefix(p.Name, prefix) && !seen[p.Name] {
				seen[p.Name] = true
				out = append(out, p.Name)
			}
		}
	}
	for _, vol := range s.Spec.Template.Spec.Volumes {
		if vol.PersistentVolumeClaim != nil && !seen[vol.PersistentVolumeClaim.ClaimName] {
			seen[vol.PersistentVolumeClaim.ClaimName] = true
			out = append(out, vol.PersistentVolumeClaim.ClaimName)
		}
	}
	slices.Sort(out)
	return out
}

func classifyStatefulSet(s appsv1.StatefulSet, svcByName map[string]corev1.Service, hpas []string, matchedPVCs []string) DiscoverResource {
	images, mutable := podImages(s.Spec.Template.Spec)
	mgr := detectExternalManagers(s.ObjectMeta)
	res := DiscoverResource{
		Kind:             "StatefulSet",
		Name:             s.Name,
		RecommendedTrack: "DeliveryApplication",
		Strategy:         "partition",
		ArgoManaged:      mgr.argo,
		GitOpsManagers:   mgr.names,
		Images:           images,
		HPAs:             hpas,
		PVCs:             matchedPVCs,
	}
	if s.Spec.ServiceName != "" {
		res.MatchedServices = []string{s.Spec.ServiceName}
	}
	if !workflow.Name(s.Name) {
		res.Findings = append(res.Findings, DiscoverFinding{
			Severity: "blocker", Code: "INVALID_WORKLOAD_NAME",
			Message: fmt.Sprintf("StatefulSet name %q is not a valid DNS-1123 label required by AgentCD", s.Name),
		})
	}
	if s.Spec.ServiceName != "" && !workflow.Name(s.Spec.ServiceName) {
		res.Findings = append(res.Findings, DiscoverFinding{
			Severity: "blocker", Code: "INVALID_SERVICE_NAME",
			Message: fmt.Sprintf("StatefulSet serviceName %q is not a valid DNS-1123 label required by AgentCD", s.Spec.ServiceName),
		})
	}
	appendInvalidImageFindings(&res.Findings, s.Spec.Template.Spec)
	if owner := controllerOwner(s.ObjectMeta); owner != nil {
		res.RecommendedTrack = "DeliveryApplication(CustomResource)"
		res.Strategy = "operator"
		res.Findings = append(res.Findings, DiscoverFinding{
			Severity: "blocker", Code: "OPERATOR_OWNED_STATEFULSET",
			Message: fmt.Sprintf("owned by %s/%s (%s); do not manage child StatefulSet directly — configure workload.kind=CustomResource with strategy=operator on the parent CR", owner.Kind, owner.Name, owner.APIVersion),
		})
	}
	if s.Spec.UpdateStrategy.Type != "" && s.Spec.UpdateStrategy.Type != appsv1.RollingUpdateStatefulSetStrategyType {
		res.Findings = append(res.Findings, DiscoverFinding{
			Severity: "blocker", Code: "UNSUPPORTED_UPDATE_STRATEGY",
			Message: fmt.Sprintf("updateStrategy.type=%s; partition strategy requires RollingUpdate", s.Spec.UpdateStrategy.Type),
		})
	}
	if s.Spec.ServiceName == "" {
		res.Findings = append(res.Findings, DiscoverFinding{
			Severity: "blocker", Code: "MISSING_HEADLESS_SERVICE",
			Message: "spec.serviceName is empty; StatefulSet adoption verifies matching headless Service",
		})
	} else if _, ok := svcByName[s.Spec.ServiceName]; !ok {
		res.Findings = append(res.Findings, DiscoverFinding{
			Severity: "blocker", Code: "MISSING_HEADLESS_SERVICE",
			Message: fmt.Sprintf("referenced serviceName %q not found in namespace %s", s.Spec.ServiceName, s.Namespace),
		})
	}
	// Mandatory human-gated safety note for every StatefulSet.
	res.Findings = append(res.Findings, DiscoverFinding{
		Severity: "warning", Code: "STATEFUL_HUMAN_GOVERNANCE_REQUIRED",
		Message: "stateful delivery requires approval.requireHuman=true, UTC maintenance window, dataCompatibility=forwardOnly (default), and a preDeploy backup/quorum hook",
	})
	if len(s.Spec.VolumeClaimTemplates) > 0 || len(matchedPVCs) > 0 {
		res.Findings = append(res.Findings, DiscoverFinding{
			Severity: "warning", Code: "PVC_PROTECTED_BASELINE",
			Message: fmt.Sprintf("has %d volumeClaimTemplates and %d live PVC(s); AgentCD records PVCs read-only and hard-forbids PVC deletion or volumeClaimTemplates mutation", len(s.Spec.VolumeClaimTemplates), len(matchedPVCs)),
		})
	}
	if s.Spec.Selector != nil && len(s.Spec.Selector.MatchExpressions) > 0 {
		res.Findings = append(res.Findings, DiscoverFinding{
			Severity: "warning", Code: "SELECTOR_MATCH_EXPRESSIONS",
			Message: "spec.selector uses matchExpressions; review selector compatibility before adoption",
		})
	}
	appendExternalManagerFindings(&res.Findings, mgr,
		"Argo CD tracking markers detected (%s); disable automated sync and detach without cascade delete before app_adopt",
		"Flux tracking markers detected (%s); suspend Kustomization/HelmRelease with prune disabled before app_adopt",
		"Helm release markers detected (%s); avoid concurrent helm upgrade while AgentCD manages partitions",
	)
	if len(hpas) > 0 {
		res.Findings = append(res.Findings, DiscoverFinding{
			Severity: "warning", Code: "HPA_MANAGED_REPLICAS",
			Message: fmt.Sprintf("targeted by HPA %s; verify replica ceiling and partition bounds", strings.Join(hpas, ", ")),
		})
	}
	if len(mutable) > 0 {
		res.Findings = append(res.Findings, DiscoverFinding{
			Severity: "warning", Code: "MUTABLE_IMAGE_TAG",
			Message: fmt.Sprintf("runs mutable image tag(s) (%s); adopt baseline and switch new versions to @sha256: digests", strings.Join(mutable, ", ")),
		})
	}
	wantReplicas := int32(1)
	if s.Spec.Replicas != nil {
		wantReplicas = *s.Spec.Replicas
	}
	if wantReplicas < 2 {
		res.Findings = append(res.Findings, DiscoverFinding{
			Severity: "warning", Code: "SINGLE_REPLICA_STATEFULSET",
			Message: fmt.Sprintf("StatefulSet has %d replica; partition strategy requires 2..6 partitions (draft uses [1, 0] — scale to >=2 replicas or review before adoption)", wantReplicas),
		})
	}
	if s.Status.ReadyReplicas < wantReplicas {
		res.Findings = append(res.Findings, DiscoverFinding{
			Severity: "warning", Code: "NOT_FULLY_READY",
			Message: fmt.Sprintf("readyReplicas=%d < desired replicas=%d", s.Status.ReadyReplicas, wantReplicas),
		})
	}
	res.Readiness = computeReadiness(res.Findings, "yellow")
	return res
}

func classifyDaemonSet(ds appsv1.DaemonSet) DiscoverResource {
	images, mutable := podImages(ds.Spec.Template.Spec)
	pvcs, hostPaths := podVolumesSummary(ds.Spec.Template.Spec)
	mgr := detectExternalManagers(ds.ObjectMeta)
	res := DiscoverResource{
		Kind:             "DaemonSet",
		Name:             ds.Name,
		RecommendedTrack: "DeliveryApplication",
		Strategy:         "wave",
		ArgoManaged:      mgr.argo,
		GitOpsManagers:   mgr.names,
		Images:           images,
		PVCs:             pvcs,
	}
	if !workflow.Name(ds.Name) {
		res.Findings = append(res.Findings, DiscoverFinding{
			Severity: "blocker", Code: "INVALID_WORKLOAD_NAME",
			Message: fmt.Sprintf("DaemonSet name %q is not a valid DNS-1123 label required by AgentCD", ds.Name),
		})
	}
	appendInvalidImageFindings(&res.Findings, ds.Spec.Template.Spec)
	if owner := controllerOwner(ds.ObjectMeta); owner != nil {
		res.Findings = append(res.Findings, DiscoverFinding{
			Severity: "blocker", Code: "CONTROLLER_OWNED",
			Message: fmt.Sprintf("controlled by %s/%s (%s); do not manage child DaemonSet directly", owner.Kind, owner.Name, owner.APIVersion),
		})
	}
	if ds.Spec.UpdateStrategy.Type != appsv1.OnDeleteDaemonSetStrategyType {
		res.Findings = append(res.Findings, DiscoverFinding{
			Severity: "warning", Code: "DAEMONSET_ONDELETE_REQUIRED",
			Message: fmt.Sprintf("updateStrategy.type=%s; wave rollout requires OnDelete so template updates restart 0 Pods until wave dispatch", cmp.Or(string(ds.Spec.UpdateStrategy.Type), "RollingUpdate")),
		})
	}
	if len(hostPaths) > 0 {
		res.Findings = append(res.Findings, DiscoverFinding{
			Severity: "info", Code: "HOSTPATH_VOLUME_PRESENT",
			Message: fmt.Sprintf("uses hostPath volume(s) (%s); review node-level blast radius and canary node wave selector", strings.Join(hostPaths, ", ")),
		})
	}
	if ds.Spec.Selector != nil && len(ds.Spec.Selector.MatchExpressions) > 0 {
		res.Findings = append(res.Findings, DiscoverFinding{
			Severity: "warning", Code: "SELECTOR_MATCH_EXPRESSIONS",
			Message: "spec.selector uses matchExpressions; review selector before adoption",
		})
	}
	appendExternalManagerFindings(&res.Findings, mgr,
		"Argo CD tracking markers detected (%s); disable automated sync and strip top-level markers",
		"Flux tracking markers detected (%s); suspend Kustomization/HelmRelease before wave adoption",
		"Helm release markers detected (%s); avoid concurrent helm upgrade while AgentCD manages waves",
	)
	if len(mutable) > 0 {
		res.Findings = append(res.Findings, DiscoverFinding{
			Severity: "warning", Code: "MUTABLE_IMAGE_TAG",
			Message: fmt.Sprintf("runs mutable image tag(s) (%s); prefer @sha256: immutable digests", strings.Join(mutable, ", ")),
		})
	}
	res.Readiness = computeReadiness(res.Findings, "yellow")
	return res
}

func classifyCronJob(cj batchv1.CronJob) DiscoverResource {
	images, mutable := podImages(cj.Spec.JobTemplate.Spec.Template.Spec)
	pvcs, hostPaths := podVolumesSummary(cj.Spec.JobTemplate.Spec.Template.Spec)
	mgr := detectExternalManagers(cj.ObjectMeta)
	res := DiscoverResource{
		Kind:             "CronJob",
		Name:             cj.Name,
		RecommendedTrack: "ManifestBundle",
		ArgoManaged:      mgr.argo,
		GitOpsManagers:   mgr.names,
		Images:           images,
		PVCs:             pvcs,
	}
	if owner := controllerOwner(cj.ObjectMeta); owner != nil {
		res.Findings = append(res.Findings, DiscoverFinding{
			Severity: "blocker", Code: "CONTROLLER_OWNED",
			Message: fmt.Sprintf("controlled by %s/%s (%s)", owner.Kind, owner.Name, owner.APIVersion),
		})
	}
	res.Findings = append(res.Findings, DiscoverFinding{
		Severity: "warning", Code: "CRONJOB_USE_MANIFEST_BUNDLE",
		Message: "manage CronJob manifests via Track B ManifestBundle (batch/v1 CronJob); use pre-registered JobTemplate for dry-run verification",
	})
	appendExternalManagerFindings(&res.Findings, mgr,
		"Argo CD tracking markers detected (%s); detach from Argo before bundle_adopt",
		"Flux tracking markers detected (%s); suspend Flux reconciliation before bundle_adopt",
		"Helm release markers detected (%s); avoid concurrent helm upgrade after bundle_adopt",
	)
	if len(pvcs) > 0 || len(hostPaths) > 0 {
		res.Findings = append(res.Findings, DiscoverFinding{
			Severity: "warning", Code: "CRONJOB_STORAGE_ATTACHED",
			Message: fmt.Sprintf("attaches storage (PVCs=%d, hostPaths=%d); ensure PVC is never pruned", len(pvcs), len(hostPaths)),
		})
	}
	if len(mutable) > 0 {
		res.Findings = append(res.Findings, DiscoverFinding{
			Severity: "warning", Code: "MUTABLE_IMAGE_TAG",
			Message: fmt.Sprintf("uses mutable image tag(s) (%s); pin immutable digests in OCI manifest bundle", strings.Join(mutable, ", ")),
		})
	}
	res.Readiness = computeReadiness(res.Findings, "yellow")
	return res
}

func classifyService(svc corev1.Service, targets []string, headlessOwnerSTS string) DiscoverResource {
	mgr := detectExternalManagers(svc.ObjectMeta)
	res := DiscoverResource{
		Kind:             "Service",
		Name:             svc.Name,
		RecommendedTrack: "DeliveryApplication",
		ArgoManaged:      mgr.argo,
		GitOpsManagers:   mgr.names,
	}
	if headlessOwnerSTS != "" {
		res.Findings = append(res.Findings, DiscoverFinding{
			Severity: "info", Code: "HEADLESS_STATEFUL_SERVICE",
			Message: fmt.Sprintf("headless Service bound to StatefulSet/%s", headlessOwnerSTS),
		})
		appendExternalManagerFindings(&res.Findings, mgr,
			"Argo CD tracking markers detected (%s); detach cleanly without touching selector",
			"Flux tracking markers detected (%s); suspend Flux reconciliation without touching selector",
			"Helm release markers detected (%s); avoid concurrent helm upgrade on this Service",
		)
		res.Readiness = computeReadiness(res.Findings, "green")
		return res
	}
	if svc.Spec.Type == corev1.ServiceTypeNodePort || svc.Spec.Type == corev1.ServiceTypeExternalName {
		res.RecommendedTrack = "ManifestBundle"
		res.Findings = append(res.Findings, DiscoverFinding{
			Severity: "blocker", Code: "UNSUPPORTED_SERVICE_TYPE",
			Message: fmt.Sprintf("Service type %s is not supported as a DeliveryApplication blue-green frontend; manage via ManifestBundle", svc.Spec.Type),
		})
	}
	if len(svc.Spec.Selector) == 0 {
		res.RecommendedTrack = "ManifestBundle"
		res.Findings = append(res.Findings, DiscoverFinding{
			Severity: "blocker", Code: "SELECTORLESS_SERVICE",
			Message: "Service has no selector; cannot route DeliveryApplication slots (manage via ManifestBundle)",
		})
	}
	if svc.Spec.ClusterIP == corev1.ClusterIPNone {
		res.RecommendedTrack = "ManifestBundle"
		res.Findings = append(res.Findings, DiscoverFinding{
			Severity: "warning", Code: "HEADLESS_SERVICE_UNBOUND",
			Message: "headless Service not referenced by a StatefulSet; blueGreen does not adopt headless Services",
		})
	}
	if svc.Spec.PublishNotReadyAddresses {
		res.Findings = append(res.Findings, DiscoverFinding{
			Severity: "blocker", Code: "PUBLISH_NOT_READY_ADDRESSES",
			Message: "publishNotReadyAddresses=true is incompatible with blueGreen endpoint readiness gates",
		})
	}
	for _, p := range svc.Spec.Ports {
		if p.Protocol != "" && p.Protocol != corev1.ProtocolTCP {
			res.Findings = append(res.Findings, DiscoverFinding{
				Severity: "blocker", Code: "NON_TCP_SERVICE_PORT",
				Message: fmt.Sprintf("port %d uses protocol %s; DeliveryApplication supports TCP ports only", p.Port, p.Protocol),
			})
		}
	}
	if len(targets) > 1 {
		res.Findings = append(res.Findings, DiscoverFinding{
			Severity: "warning", Code: "FOREIGN_BACKEND_RISK",
			Message: fmt.Sprintf("selector matches multiple workloads (%s); split exclusive Service before adoption", strings.Join(targets, ", ")),
		})
	} else if len(targets) == 0 && len(svc.Spec.Selector) > 0 {
		res.RecommendedTrack = "ManifestBundle"
		res.Findings = append(res.Findings, DiscoverFinding{
			Severity: "warning", Code: "UNMATCHED_SERVICE",
			Message: "Service selector matched no Deployment or StatefulSet in this namespace",
		})
	}
	if len(svc.Spec.Ports) > 1 {
		res.Findings = append(res.Findings, DiscoverFinding{
			Severity: "info", Code: "MULTI_PORT_SERVICE",
			Message: fmt.Sprintf("Service exposes %d ports; use spec.ports and spec.services in DeliveryApplication", len(svc.Spec.Ports)),
		})
	}
	if svc.Spec.ExternalTrafficPolicy == corev1.ServiceExternalTrafficPolicyLocal {
		res.Findings = append(res.Findings, DiscoverFinding{
			Severity: "warning", Code: "LOCAL_TRAFFIC_POLICY",
			Message: "externalTrafficPolicy=Local; configure localTrafficMode (requireOverlap|preserveNodes|anyNode)",
		})
	}
	appendExternalManagerFindings(&res.Findings, mgr,
		"Argo CD tracking markers detected (%s); detach cleanly without touching selector",
		"Flux tracking markers detected (%s); suspend Flux reconciliation without touching selector",
		"Helm release markers detected (%s); avoid concurrent helm upgrade on this Service",
	)
	res.Readiness = computeReadiness(res.Findings, "green")
	return res
}

func primaryContainer(spec corev1.PodSpec) (name, image string, port int32) {
	if len(spec.Containers) == 0 {
		return "app", "registry.example.org/app@sha256:REPLACE_WITH_DIGEST", 8080
	}
	c := spec.Containers[0]
	port = 8080
	for _, p := range c.Ports {
		if p.Protocol == "" || p.Protocol == corev1.ProtocolTCP {
			port = p.ContainerPort
			break
		}
	}
	return c.Name, c.Image, port
}

func dnsLabelWithSuffix(base, suffix string) string {
	const maxLen = 63
	if len(base)+len(suffix) <= maxLen {
		return base + suffix
	}
	keep := maxLen - len(suffix)
	if keep < 1 {
		return strings.Trim(suffix[:min(len(suffix), maxLen)], "-")
	}
	trimmed := strings.TrimRight(base[:keep], "-_.")
	if trimmed == "" {
		trimmed = "a"
	}
	return trimmed + suffix
}

func imageRepository(image string) string {
	repo := image
	if r, _, ok := strings.Cut(image, "@"); ok {
		repo = r
	}
	lastSlash := strings.LastIndex(repo, "/")
	if colon := strings.LastIndex(repo, ":"); colon > lastSlash {
		repo = repo[:colon]
	}
	if repo == "" {
		return repo
	}
	first, _, hasSlash := strings.Cut(repo, "/")
	if !hasSlash {
		return "docker.io/library/" + repo
	}
	if !strings.ContainsAny(first, ".:") && first != "localhost" {
		return "docker.io/" + repo
	}
	return repo
}

func resolveServiceTargetPort(sp corev1.ServicePort, podSpec corev1.PodSpec, containerName string, fallback int32) int {
	if sp.TargetPort.IntVal > 0 {
		return int(sp.TargetPort.IntVal)
	}
	if sp.TargetPort.StrVal != "" {
		for _, c := range podSpec.Containers {
			if c.Name != containerName {
				continue
			}
			for _, cp := range c.Ports {
				if cp.Name == sp.TargetPort.StrVal && cp.ContainerPort > 0 {
					return int(cp.ContainerPort)
				}
			}
		}
	}
	if sp.Port > 0 {
		return int(sp.Port)
	}
	return int(fallback)
}

func buildPartitions(replicas int32) []int {
	if replicas <= 2 {
		return []int{1, 0}
	}
	if replicas <= 4 {
		return []int{int(replicas - 1), 0}
	}
	mid := int(replicas) / 2
	return []int{int(replicas - 1), mid, 0}
}

func marshalYAMLDoc(header string, doc any) string {
	b, err := yaml.Marshal(doc)
	if err != nil {
		return ""
	}
	return header + string(b)
}

func serviceHasNonTCPPort(s corev1.Service) bool {
	for _, p := range s.Spec.Ports {
		if p.Protocol != "" && p.Protocol != corev1.ProtocolTCP {
			return true
		}
	}
	return false
}

func eligibleDeploymentServices(svcs []corev1.Service) []corev1.Service {
	var eligible []corev1.Service
	for _, s := range svcs {
		if s.Spec.ClusterIP == corev1.ClusterIPNone ||
			s.Spec.Type == corev1.ServiceTypeNodePort ||
			s.Spec.Type == corev1.ServiceTypeExternalName ||
			s.Spec.PublishNotReadyAddresses ||
			!workflow.Name(s.Name) ||
			serviceHasNonTCPPort(s) {
			continue
		}
		eligible = append(eligible, s)
	}
	return eligible
}

func collectDeploymentPorts(d appsv1.Deployment, container string, cPort int32, eligible []corev1.Service) (ports []v.PortSpec, svcPortNames map[string][]string, conflicts []string) {
	svcPortNames = make(map[string][]string, len(eligible))
	type portKey struct {
		port           int
		containerPort  int
		targetPortName string
	}
	byKey := map[portKey]string{}
	byPort := map[int]int{}
	byCP := map[int]int{}
	usedNames := map[string]bool{}
	allocName := func(raw string, idx int) string {
		cand := raw
		if !workflow.PortName(cand) || usedNames[cand] {
			cand = fmt.Sprintf("port-%d", idx)
			for n := idx + 1; usedNames[cand]; n++ {
				cand = fmt.Sprintf("port-%d", n)
			}
		}
		usedNames[cand] = true
		return cand
	}
	for _, s := range eligible {
		for _, sp := range s.Spec.Ports {
			p := int(sp.Port)
			cp := resolveServiceTargetPort(sp, d.Spec.Template.Spec, container, cPort)
			tpName := sp.TargetPort.StrVal
			k := portKey{port: p, containerPort: cp, targetPortName: tpName}
			if name, ok := byKey[k]; ok {
				if !slices.Contains(svcPortNames[s.Name], name) {
					svcPortNames[s.Name] = append(svcPortNames[s.Name], name)
				}
				continue
			}
			if prevCP, ok := byPort[p]; ok {
				conflicts = append(conflicts, fmt.Sprintf("Service %s maps port %d to containerPort %d (targetPortName=%q), conflicting with earlier port %d -> containerPort %d", s.Name, p, cp, tpName, p, prevCP))
				continue
			}
			if prevP, ok := byCP[cp]; ok {
				conflicts = append(conflicts, fmt.Sprintf("Service %s maps containerPort %d via port %d (targetPortName=%q), conflicting with earlier port %d -> containerPort %d", s.Name, cp, p, tpName, prevP, cp))
				continue
			}
			name := allocName(sp.Name, len(ports)+1)
			byKey[k] = name
			byPort[p] = cp
			byCP[cp] = p
			ports = append(ports, v.PortSpec{
				Name:           name,
				Port:           p,
				ContainerPort:  cp,
				TargetPortName: tpName,
			})
			svcPortNames[s.Name] = append(svcPortNames[s.Name], name)
		}
	}
	return ports, svcPortNames, conflicts
}

func buildDeploymentDrafts(ns, cpNS, appName string, d appsv1.Deployment, svcs []corev1.Service, scaler *v.Autoscaling, hpa *autoscalingv2.HorizontalPodAutoscaler, existingDeploys, existingSvcs map[string]bool) []DiscoverDraft {
	container, img, cPort := primaryContainer(d.Spec.Template.Spec)
	img, repo := safeDraftImageAndRepo(img)
	replicas := int32(1)
	if d.Spec.Replicas != nil && *d.Spec.Replicas > 0 {
		replicas = *d.Spec.Replicas
	}
	maxReplicas := max(int(replicas)*2, 4)
	minReady := int(replicas)
	if hpa != nil {
		maxReplicas = max(maxReplicas, int(hpa.Spec.MaxReplicas))
		minReady = 1
		if hpa.Spec.MinReplicas != nil {
			minReady = max(1, min(int(*hpa.Spec.MinReplicas), int(replicas)))
		}
	}
	eligible := eligibleDeploymentServices(svcs)
	if len(eligible) > workflow.MaxServices {
		eligible = eligible[:workflow.MaxServices]
	}
	ports, svcPortNames, _ := collectDeploymentPorts(d, container, cPort, eligible)
	if len(ports) > workflow.MaxPorts {
		ports = ports[:workflow.MaxPorts]
	}
	svcName := d.Name
	svcPort := int(cPort)
	targetPort := int(cPort)
	if len(eligible) > 0 {
		svcName = eligible[0].Name
		if len(ports) > 0 {
			svcPort = ports[0].Port
			targetPort = ports[0].ContainerPort
		}
	}
	greenName := dnsLabelWithSuffix(d.Name, "-green")
	for i := 2; greenName == d.Name || existingDeploys[greenName]; i++ {
		greenName = dnsLabelWithSuffix(d.Name, fmt.Sprintf("-green-%d", i))
	}
	if existingDeploys != nil {
		existingDeploys[greenName] = true
	}
	takenSvc := map[string]bool{}
	for name := range existingSvcs {
		takenSvc[name] = true
	}
	for _, s := range eligible {
		takenSvc[s.Name] = true
	}
	if len(eligible) == 0 {
		takenSvc[svcName] = true
	}
	previewSvc := dnsLabelWithSuffix(svcName, "-preview")
	for i := 2; takenSvc[previewSvc]; i++ {
		previewSvc = dnsLabelWithSuffix(svcName, fmt.Sprintf("-preview-%d", i))
	}
	if existingSvcs != nil {
		existingSvcs[previewSvc] = true
	}

	appSpec := map[string]any{
		"target":         map[string]any{"namespace": ns, "app": appName},
		"strategy":       "blueGreen",
		"slots":          []map[string]any{{"deployment": d.Name, "track": "blue"}, {"deployment": greenName, "track": "green"}},
		"previewService": previewSvc,
		"container":      container,
		"minReady":       minReady,
		"drainSeconds":   10,
		"patrol":         map[string]any{"mode": "notify", "intervalSeconds": 60, "graceSeconds": 120},
		"risk": map[string]any{
			"onBreach":               "rollback",
			"onDecisionTimeout":      "rollback",
			"decisionTimeoutSeconds": 300,
			"maxStepPercent":         100,
			"maxReplicas":            maxReplicas,
			"maxScaleDelta":          max(int(replicas), 2),
			"maxChangedResources":    max(5, len(eligible)+3),
		},
		"versions": []map[string]any{
			{"version": "v0-adopted", "image": img, "replicas": int(replicas)},
		},
		"artifactSource": map[string]any{
			"repository": repo,
			"tagPattern": `v[0-9]+\.[0-9]+\.[0-9]+`,
			"replicas":   int(replicas),
		},
	}
	usePortsList := len(ports) > 1 || len(ports) == 1 && ports[0].TargetPortName != ""
	allowedPortNames := make(map[string]bool, len(ports))
	for _, p := range ports {
		allowedPortNames[p.Name] = true
	}
	svcNames := make([]string, 0, len(eligible)+1)
	if len(eligible) > 1 {
		svcList := make([]map[string]any, 0, len(eligible))
		for _, s := range eligible {
			entry := map[string]any{"name": s.Name}
			if usePortsList {
				var subset []string
				for _, pn := range svcPortNames[s.Name] {
					if allowedPortNames[pn] {
						subset = append(subset, pn)
					}
				}
				if len(subset) > 0 && len(subset) < len(ports) {
					entry["ports"] = subset
				}
			}
			svcList = append(svcList, entry)
			svcNames = append(svcNames, s.Name)
		}
		appSpec["services"] = svcList
	} else {
		appSpec["service"] = svcName
		svcNames = append(svcNames, svcName)
	}
	svcNames = append(svcNames, previewSvc)
	if usePortsList {
		portList := make([]map[string]any, 0, len(ports))
		for _, p := range ports {
			entry := map[string]any{
				"name":          p.Name,
				"port":          p.Port,
				"containerPort": p.ContainerPort,
			}
			if p.TargetPortName != "" {
				entry["targetPortName"] = p.TargetPortName
			}
			portList = append(portList, entry)
		}
		appSpec["ports"] = portList
	} else {
		appSpec["port"] = targetPort
		appSpec["servicePort"] = svcPort
	}
	actions := []string{"read", "subscribe", "adopt", "release", "submit", "operation", "decide", "control", "pause", "resume", "takeover", "handback", "renew", "cancel", "cancelActive", "resolve", "rollback", "rollbackCreated", "deploy", "image", "scale", "ready", "observe", "endpoints", "drain", "service", "decision"}
	resources := map[string][]string{"Deployment": {d.Name, greenName}, "Service": svcNames}
	if scaler != nil {
		appSpec["autoscaling"] = scaler
		actions = append(actions, v.RetargetAutoscaler)
		resources[scaler.Kind] = []string{scaler.Name}
	}
	appDoc := map[string]any{
		"apiVersion": "agentcd.io/v1alpha1",
		"kind":       "DeliveryApplication",
		"metadata":   map[string]any{"name": ns + "." + appName, "namespace": cpNS},
		"spec":       appSpec,
	}

	policyDoc := map[string]any{
		"apiVersion": "agentcd.io/v1alpha1",
		"kind":       "ReleasePolicy",
		"metadata":   map[string]any{"name": ns + "-" + appName, "namespace": cpNS},
		"spec": map[string]any{
			"rules": []map[string]any{
				{
					"subjects":   []string{fmt.Sprintf("system:serviceaccount:%s:%s-ci", ns, appName)},
					"namespaces": []string{ns},
					"apps":       []string{appName},
					"actions":    []string{"read", "register"},
					"images":     []string{repo + "@sha256:*"},
				},
				{
					"subjects":    []string{fmt.Sprintf("system:serviceaccount:%s:%s-agent", ns, appName)},
					"namespaces":  []string{ns},
					"apps":        []string{appName},
					"actions":     actions,
					"resources":   resources,
					"images":      []string{img, repo + "@sha256:*"},
					"maxReplicas": maxReplicas,
				},
			},
		},
	}
	return []DiscoverDraft{
		{
			Name:     ns + "." + appName,
			Filename: fmt.Sprintf("%s.%s-application.yaml", ns, appName),
			Kind:     "DeliveryApplication",
			YAML:     marshalYAMLDoc(fmt.Sprintf("# Draft DeliveryApplication for Deployment %s/%s (review before applying)\n", ns, d.Name), appDoc),
		},
		{
			Name:     ns + "-" + appName,
			Filename: fmt.Sprintf("%s-%s-policy.yaml", ns, appName),
			Kind:     "ReleasePolicy",
			YAML:     marshalYAMLDoc(fmt.Sprintf("# Draft ReleasePolicy for Deployment %s/%s (replace subjects as needed)\n", ns, d.Name), policyDoc),
		},
	}
}

func buildStatefulSetDrafts(ns, cpNS, appName string, s appsv1.StatefulSet) []DiscoverDraft {
	container, img, _ := primaryContainer(s.Spec.Template.Spec)
	img, repo := safeDraftImageAndRepo(img)
	replicas := int32(1)
	if s.Spec.Replicas != nil && *s.Spec.Replicas > 0 {
		replicas = *s.Spec.Replicas
	}
	appDoc := map[string]any{
		"apiVersion": "agentcd.io/v1alpha1",
		"kind":       "DeliveryApplication",
		"metadata":   map[string]any{"name": ns + "." + appName, "namespace": cpNS},
		"spec": map[string]any{
			"target": map[string]any{"namespace": ns, "app": appName},
			"workload": map[string]any{
				"kind":        "StatefulSet",
				"name":        s.Name,
				"serviceName": s.Spec.ServiceName,
			},
			"strategy":          "partition",
			"partitions":        buildPartitions(replicas),
			"container":         container,
			"dataCompatibility": "forwardOnly",
			"approval": map[string]any{
				"mode":         "independent",
				"requireHuman": true,
				"ttlSeconds":   1800,
				"startUTC":     "01:00",
				"endUTC":       "05:00",
			},
			"hooks": map[string]any{
				"preDeploy": map[string]any{"template": dnsLabelWithSuffix(s.Name, "-backup-quorum-check"), "timeoutSeconds": 180},
			},
			"risk": map[string]any{
				"onBreach":               "pause",
				"onDecisionTimeout":      "pause",
				"decisionTimeoutSeconds": 1800,
				"maxReplicas":            max(int(replicas), 2),
			},
			"versions": []map[string]any{
				{"version": "v0-adopted", "image": img, "replicas": int(replicas)},
			},
			"artifactSource": map[string]any{
				"repository": repo,
				"tagPattern": `v[0-9]+\.[0-9]+\.[0-9]+`,
				"replicas":   int(replicas),
			},
		},
	}

	// Adoption checks the governing Service, even if other Services select
	// the same Pods. Only grant access to the Service in the application.
	resources := map[string][]string{"StatefulSet": {s.Name}, "Service": {s.Spec.ServiceName}}
	policyDoc := map[string]any{
		"apiVersion": "agentcd.io/v1alpha1",
		"kind":       "ReleasePolicy",
		"metadata":   map[string]any{"name": ns + "-" + appName, "namespace": cpNS},
		"spec": map[string]any{
			"rules": []map[string]any{
				{
					"subjects":   []string{fmt.Sprintf("system:serviceaccount:%s:%s-ci", ns, appName)},
					"namespaces": []string{ns},
					"apps":       []string{appName},
					"actions":    []string{"read", "register"},
					"images":     []string{repo + "@sha256:*"},
				},
				{
					"subjects":   []string{fmt.Sprintf("system:serviceaccount:%s:%s-copilot", ns, appName)},
					"namespaces": []string{ns},
					"apps":       []string{appName},
					"actions":    []string{"read", "subscribe", "propose", "assess"},
					"images":     []string{img, repo + "@sha256:*"},
				},
				{
					"subjects":    []string{"oidc:dba-oncall@example.com"},
					"namespaces":  []string{ns},
					"apps":        []string{appName},
					"actions":     []string{"read", "subscribe", "adopt", "propose", "approve", "release", "submit", "operation", "decide", "control", "pause", "resume", "takeover", "handback", "renew", "cancel", "cancelActive", "resolve", "rollback", "job", "statefulPatch", "statefulPartition", "statefulReady", "decision", "service", "endpoints"},
					"resources":   resources,
					"images":      []string{img, repo + "@sha256:*"},
					"maxReplicas": max(int(replicas), 2),
				},
			},
		},
	}
	return []DiscoverDraft{
		{
			Name:     ns + "." + appName,
			Filename: fmt.Sprintf("%s.%s-application.yaml", ns, appName),
			Kind:     "DeliveryApplication",
			YAML:     marshalYAMLDoc(fmt.Sprintf("# Draft human-gated DeliveryApplication for StatefulSet %s/%s\n# Verify UTC window, backup hook template, and partitions before applying.\n", ns, s.Name), appDoc),
		},
		{
			Name:     ns + "-" + appName,
			Filename: fmt.Sprintf("%s-%s-policy.yaml", ns, appName),
			Kind:     "ReleasePolicy",
			YAML:     marshalYAMLDoc(fmt.Sprintf("# Draft three-tier ReleasePolicy for StatefulSet %s/%s (zero-write AI copilot + human DBA)\n", ns, s.Name), policyDoc),
		},
	}
}

func buildDaemonSetDrafts(ns, cpNS, appName string, ds appsv1.DaemonSet) []DiscoverDraft {
	container, img, _ := primaryContainer(ds.Spec.Template.Spec)
	img, repo := safeDraftImageAndRepo(img)
	appDoc := map[string]any{
		"apiVersion": "agentcd.io/v1alpha1",
		"kind":       "DeliveryApplication",
		"metadata":   map[string]any{"name": ns + "." + appName, "namespace": cpNS},
		"spec": map[string]any{
			"target": map[string]any{"namespace": ns, "app": appName},
			"workload": map[string]any{
				"kind": "DaemonSet",
				"name": ds.Name,
			},
			"strategy":  "wave",
			"container": container,
			"waves": []map[string]any{
				{"name": "canary", "nodeSelector": map[string]string{"agentcd.io/canary-node": "true"}, "maxUnavailable": 1},
				{"name": "batch-20", "percent": 20, "maxUnavailable": 2},
				{"name": "all", "percent": 100, "maxUnavailable": 4},
			},
			"approval": map[string]any{
				"mode":         "independent",
				"requireHuman": true,
				"ttlSeconds":   1800,
			},
			"risk": map[string]any{
				"onBreach":               "pause",
				"onDecisionTimeout":      "pause",
				"decisionTimeoutSeconds": 1800,
			},
			"versions": []map[string]any{
				{"version": "v0-adopted", "image": img, "replicas": 1},
			},
			"artifactSource": map[string]any{
				"repository": repo,
				"tagPattern": `v[0-9]+\.[0-9]+\.[0-9]+`,
				"replicas":   1,
			},
		},
	}
	policyDoc := map[string]any{
		"apiVersion": "agentcd.io/v1alpha1",
		"kind":       "ReleasePolicy",
		"metadata":   map[string]any{"name": ns + "-" + appName, "namespace": cpNS},
		"spec": map[string]any{
			"rules": []map[string]any{
				{
					"subjects":   []string{fmt.Sprintf("system:serviceaccount:%s:%s-ci", ns, appName)},
					"namespaces": []string{ns},
					"apps":       []string{appName},
					"actions":    []string{"read", "register"},
					"images":     []string{repo + "@sha256:*"},
				},
				{
					"subjects":   []string{fmt.Sprintf("system:serviceaccount:%s:%s-copilot", ns, appName)},
					"namespaces": []string{ns},
					"apps":       []string{appName},
					"actions":    []string{"read", "subscribe", "propose", "assess"},
				},
				{
					"subjects":   []string{"oidc:sre-oncall@example.com"},
					"namespaces": []string{ns},
					"apps":       []string{appName},
					"actions":    []string{"read", "subscribe", "adopt", "propose", "approve", "release", "submit", "operation", "decide", "control", "pause", "resume", "takeover", "handback", "renew", "cancel", "cancelActive", "resolve", "rollback", "daemonPatch", "daemonWave", "decision"},
					"resources":  map[string][]string{"DaemonSet": {ds.Name}},
					"images":     []string{img, repo + "@sha256:*"},
				},
			},
		},
	}
	return []DiscoverDraft{
		{
			Name:     ns + "." + appName,
			Filename: fmt.Sprintf("%s.%s-application.yaml", ns, appName),
			Kind:     "DeliveryApplication",
			YAML:     marshalYAMLDoc(fmt.Sprintf("# Draft wave DeliveryApplication for DaemonSet %s/%s (switch updateStrategy to OnDelete first)\n", ns, ds.Name), appDoc),
		},
		{
			Name:     ns + "-" + appName,
			Filename: fmt.Sprintf("%s-%s-policy.yaml", ns, appName),
			Kind:     "ReleasePolicy",
			YAML:     marshalYAMLDoc(fmt.Sprintf("# Draft ReleasePolicy for DaemonSet %s/%s\n", ns, ds.Name), policyDoc),
		},
	}
}

func buildManifestBundleDraft(ns, cpNS, bundleApp string, hasCronJob, hasHPA, hasPDB, hasNetPol, hasSvc bool) DiscoverDraft {
	gvks := []map[string]string{
		{"group": "", "version": "v1", "kind": "ServiceAccount"},
		{"group": "", "version": "v1", "kind": "ConfigMap"},
	}
	if hasSvc {
		gvks = append(gvks, map[string]string{"group": "", "version": "v1", "kind": "Service"})
	}
	if hasPDB {
		gvks = append(gvks, map[string]string{"group": "policy", "version": "v1", "kind": "PodDisruptionBudget"})
	}
	if hasHPA {
		gvks = append(gvks, map[string]string{"group": "autoscaling", "version": "v2", "kind": "HorizontalPodAutoscaler"})
	}
	if hasNetPol {
		gvks = append(gvks, map[string]string{"group": "networking.k8s.io", "version": "v1", "kind": "NetworkPolicy"})
	}
	if hasCronJob {
		gvks = append(gvks, map[string]string{"group": "batch", "version": "v1", "kind": "CronJob"})
	}
	bundleDoc := map[string]any{
		"apiVersion": "agentcd.io/v1alpha1",
		"kind":       "ManifestBundle",
		"metadata":   map[string]any{"name": ns + "." + bundleApp, "namespace": cpNS},
		"spec": map[string]any{
			"target": map[string]any{"namespace": ns, "app": bundleApp},
			"source": map[string]any{
				"repository": fmt.Sprintf("registry.example.org/platform/%s-%s", ns, bundleApp),
				"tagPattern": `v[0-9]+\.[0-9]+\.[0-9]+`,
			},
			"scope": map[string]any{
				"namespaces":  []string{ns},
				"allowedGVKs": gvks,
			},
			"prunePolicy": "manual",
			"patrol":      map[string]any{"mode": "notify", "intervalSeconds": 300},
			"approval":    map[string]any{"mode": "independent", "requireHuman": true, "ttlSeconds": 1800},
		},
	}
	return DiscoverDraft{
		Name:     ns + "." + bundleApp,
		Filename: fmt.Sprintf("%s.%s-bundle.yaml", ns, bundleApp),
		Kind:     "ManifestBundle",
		YAML:     marshalYAMLDoc(fmt.Sprintf("# Draft Track B ManifestBundle for non-workload infrastructure in %s\n# Explicitly excludes v1/Secret and forbids deleting PVC/PV/Namespace/CRD.\n", ns), bundleDoc),
	}
}

func writeDiscoverDrafts(dir string, drafts []DiscoverDraft) error {
	if err := os.MkdirAll(dir, 0750); err != nil {
		return v.Err(500, "IO_ERROR", "create output directory %s: %v", dir, err)
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return v.Err(500, "IO_ERROR", "open output directory %s: %v", dir, err)
	}
	defer root.Close()
	for _, d := range drafts {
		if d.Filename == "" || d.Filename == "." || d.Filename == ".." ||
			strings.ContainsAny(d.Filename, `/\`) || filepath.Base(d.Filename) != d.Filename {
			return v.Err(400, "IO_ERROR", "unsafe draft filename %q", d.Filename)
		}
		if info, lerr := root.Lstat(d.Filename); lerr == nil {
			if info.Mode()&os.ModeSymlink != 0 || info.IsDir() {
				return v.Err(400, "IO_ERROR", "refusing to overwrite non-regular file %q", d.Filename)
			}
		} else if !errors.Is(lerr, os.ErrNotExist) {
			return v.Err(500, "IO_ERROR", "stat draft %s: %v", d.Filename, lerr)
		}
		f, oerr := root.OpenFile(d.Filename, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0640)
		if oerr != nil {
			return v.Err(500, "IO_ERROR", "write draft %s: %v", filepath.Join(dir, d.Filename), oerr)
		}
		_, werr := f.WriteString(d.YAML)
		cerr := f.Close()
		if werr != nil || cerr != nil {
			return v.Err(500, "IO_ERROR", "write draft %s: %v", filepath.Join(dir, d.Filename), cmp.Or(werr, cerr))
		}
	}
	return nil
}

func writeDiscoverOutput(out io.Writer, report DiscoverReport, format string, includeDrafts bool) error {
	switch format {
	case "json":
		enc := json.NewEncoder(out)
		enc.SetIndent("", "  ")
		return enc.Encode(report)
	case "yaml":
		var buf bytes.Buffer
		for i, d := range report.Drafts {
			if i > 0 {
				buf.WriteString("---\n")
			}
			buf.WriteString(d.YAML)
		}
		_, err := out.Write(buf.Bytes())
		return err
	default:
		_, err := io.WriteString(out, renderDiscoverText(report, includeDrafts))
		return err
	}
}

func readinessBadge(level string) string {
	switch level {
	case "green":
		return "[GREEN ]"
	case "yellow":
		return "[YELLOW]"
	default:
		return "[RED   ]"
	}
}

func renderDiscoverText(r DiscoverReport, includeDrafts bool) string {
	var b strings.Builder
	fmt.Fprintf(&b, "AgentCD Read-Only Migration Discovery — Namespace: %s\n", sanitizeTerminal(r.Namespace, 64))
	fmt.Fprintf(&b, "Summary: total=%d  green=%d  yellow=%d  red=%d\n", r.Summary.Total, r.Summary.Green, r.Summary.Yellow, r.Summary.Red)
	if len(r.Warnings) > 0 {
		b.WriteString("\nScanner Warnings:\n")
		for _, w := range r.Warnings {
			fmt.Fprintf(&b, "  ! [%s] %s\n", sanitizeTerminal(w.Code, 64), sanitizeTerminal(w.Message, 512))
		}
	}
	b.WriteString("\nResources:\n")
	if len(r.Resources) == 0 {
		b.WriteString("  (no Deployments, StatefulSets, DaemonSets, CronJobs, or Services found)\n")
	}
	for _, res := range r.Resources {
		extra := res.RecommendedTrack
		if res.Strategy != "" {
			extra += " (" + res.Strategy + ")"
		}
		for _, m := range res.GitOpsManagers {
			switch m {
			case "argocd":
				extra += " [ArgoCD]"
			case "flux":
				extra += " [Flux]"
			case "helm":
				extra += " [Helm]"
			}
		}
		if len(res.GitOpsManagers) == 0 && res.ArgoManaged {
			extra += " [ArgoCD]"
		}
		fmt.Fprintf(&b, "  %s %-12s %-28s -> %s\n", readinessBadge(res.Readiness), sanitizeTerminal(res.Kind, 32), sanitizeTerminal(res.Name, 128), sanitizeTerminal(extra, 128))
		if len(res.MatchedServices) > 0 || len(res.HPAs) > 0 || len(res.PVCs) > 0 {
			var meta []string
			if len(res.MatchedServices) > 0 {
				meta = append(meta, "services="+sanitizeTerminal(strings.Join(res.MatchedServices, ","), 256))
			}
			if len(res.HPAs) > 0 {
				meta = append(meta, "hpa="+sanitizeTerminal(strings.Join(res.HPAs, ","), 256))
			}
			if len(res.PVCs) > 0 {
				meta = append(meta, "pvcs="+strconv.Itoa(len(res.PVCs)))
			}
			fmt.Fprintf(&b, "           %s\n", strings.Join(meta, "  "))
		}
		for _, f := range res.Findings {
			mark := "i"
			if f.Severity == "warning" {
				mark = "!"
			} else if f.Severity == "blocker" {
				mark = "X"
			}
			fmt.Fprintf(&b, "           %s [%s] %s\n", mark, sanitizeTerminal(f.Code, 64), sanitizeTerminal(f.Message, 512))
		}
	}
	if includeDrafts && len(r.Drafts) > 0 {
		b.WriteString("\n=== Ready-to-Edit YAML Drafts ===\n")
		for i, d := range r.Drafts {
			if i > 0 {
				b.WriteString("---\n")
			}
			b.WriteString(sanitizeTerminalMultiline(d.YAML))
		}
	}
	return b.String()
}
