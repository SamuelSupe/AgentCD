package executor

import (
	"context"
	"errors"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/store"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
)

func adoptionConflict(r v.Resource, why string) error {
	return v.Err(409, "ADOPTION_CONFLICT", "%s: %s", r, why)
}

// Discover only the named slot and the declared application container.
// Unmanaged objects must not widen namespace listing or expose a Pod spec.
func (k *Kubernetes) AdoptionCandidate(ctx context.Context, app v.Application, slot v.Slot) (*v.AdoptionCandidate, error) {
	dep, err := k.get(ctx, app.Target, v.Resource{Kind: "Deployment", Name: slot.Deployment})
	if apierrors.IsNotFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if dep.GetDeletionTimestamp() != nil || metav1.GetControllerOf(dep) != nil {
		return nil, nil
	}
	if owner := dep.GetLabels()[appLabel]; owner != "" && owner != app.Target.App {
		return nil, nil
	}
	c, err := containerMap(dep, app.Container)
	if err != nil {
		return nil, nil
	}
	image, _ := c["image"].(string)
	return &v.AdoptionCandidate{Slot: slot, UID: string(dep.GetUID()), Image: image, Replicas: int(integer(dep, "spec", "replicas")), Ready: deploymentFacts(dep)["ready"] == true && field(dep, "spec", "paused") != true}, nil
}

// Read existing objects without labelling, patching or restarting the live
// workload. Only objects explicitly named by the operator can be considered.
func (k *Kubernetes) InspectAdoption(ctx context.Context, app v.Application, version string) (v.VersionRef, error) {
	var ref v.VersionRef
	var dep *obj
	for _, slot := range app.Slots {
		r := v.Resource{Kind: "Deployment", Name: slot.Deployment}
		o, err := k.get(ctx, app.Target, r)
		if apierrors.IsNotFound(err) {
			continue
		}
		if err != nil {
			return ref, err
		}
		if dep != nil {
			return ref, adoptionConflict(r, "the other slot must be empty")
		}
		dep = o
		ref.Slot = slot
	}
	if dep == nil {
		return ref, v.Err(409, "ADOPTION_CONFLICT", "expected one live Deployment in a declared slot")
	}
	preview := v.Resource{Kind: "Service", Name: app.PreviewService}
	if _, err := k.get(ctx, app.Target, preview); !apierrors.IsNotFound(err) {
		if err != nil {
			return ref, err
		}
		return ref, adoptionConflict(preview, "preview Service must be absent")
	}
	c, err := containerMap(dep, app.Container)
	if err != nil {
		return ref, err
	}
	for _, art := range app.Versions {
		if version != "" && art.Version != version || c["image"] != art.Image || int64(art.Replicas) != integer(dep, "spec", "replicas") {
			continue
		}
		if ref.Version != "" {
			return ref, v.Err(409, "AMBIGUOUS_VERSION", "select the matching releaseVersion explicitly")
		}
		ref.Version, ref.Image, ref.Replicas = art.Version, art.Image, art.Replicas
		ref.ConfigMap, ref.ArtifactDigest = art.ConfigMap, v.Digest(art)
		if art.ConfigMap != "" {
			ref.ConfigDigest = v.Digest(art.Config)
		}
	}
	if ref.Version == "" {
		return ref, v.Err(409, "ARTIFACT_MISMATCH", "register a version matching the live image and replica count")
	}
	if ref.Replicas > app.Risk.MaxReplicas {
		return ref, v.Err(409, "REPLICA_LIMIT", "live replica count exceeds the application limit")
	}
	ref.Adopted, err = k.inspectOriginal(ctx, app, ref, dep, nil)
	return ref, err
}

func (k *Kubernetes) checkOriginal(ctx context.Context, app v.Application, ref v.VersionRef, report *observation) error {
	for _, b := range ref.Adopted.Resources {
		row, err := k.DB.Get(ctx, store.Bindings, b.Resource.BindingName(app.Target.Namespace))
		if err != nil {
			return err
		}
		var binding v.Binding
		var state v.BindingState
		if row.Decode(&binding, &state) != nil || binding.Target != app.Target || binding.Resource != b.Resource || state.UID != b.UID {
			return drift(b.Resource, "adopted resource ownership changed")
		}
	}
	dep, err := k.get(ctx, app.Target, v.Resource{Kind: "Deployment", Name: ref.Slot.Deployment})
	if err != nil {
		return err
	}
	current, err := k.inspectOriginal(ctx, app, ref, dep, report)
	if err != nil {
		return err
	}
	if v.Digest(current) != v.Digest(ref.Adopted) {
		return v.Err(409, "RESOURCE_DRIFT", "adopted resources changed since confirmation")
	}
	return nil
}

func (k *Kubernetes) inspectOriginal(ctx context.Context, app v.Application, ref v.VersionRef, dep *obj, report *observation) (*v.Adoption, error) {
	t := app.Target
	state := &v.Adoption{}
	add := func(r v.Resource, o *obj) error {
		if o.GetDeletionTimestamp() != nil || o.GetUID() == "" || metav1.GetControllerOf(o) != nil {
			return adoptionConflict(r, "resource is being deleted or managed by another controller")
		}
		if label := o.GetLabels()[appLabel]; label != "" && label != t.App {
			return adoptionConflict(r, "labelled for another target")
		}
		state.Resources = append(state.Resources, baseline(r, o))
		return nil
	}
	load := func(kind, name string) (*obj, error) {
		r := v.Resource{Kind: kind, Name: name}
		o, err := k.get(ctx, t, r)
		if apierrors.IsNotFound(err) {
			return nil, adoptionConflict(r, "resource is missing")
		}
		if err != nil {
			return nil, err
		}
		return o, add(r, o)
	}
	d := v.Resource{Kind: "Deployment", Name: ref.Slot.Deployment}
	if err := add(d, dep); err != nil {
		return nil, err
	}
	if deploymentFacts(dep)["ready"] != true || field(dep, "spec", "paused") == true {
		return nil, adoptionConflict(d, "Deployment must be ready and unpaused")
	}
	for key, want := range map[string]string{appLabel: t.App, trackLabel: ref.Slot.Track, instanceLabel: d.Name} {
		if label := textAt(dep, "spec", "template", "metadata", "labels", key); label != "" && label != want {
			return nil, adoptionConflict(d, "Pod labels conflict with the declared slot")
		}
	}
	action := v.Action{Type: "deploy", Name: d.Name, Image: ref.Image, Container: app.Container, Replicas: &ref.Replicas, Port: app.Port, Track: ref.Slot.Track, ConfigMap: ref.ConfigMap, Secret: app.Secret}
	fields, err := desired(dep, t, action, "", false)
	if err != nil {
		return nil, err
	}
	delete(fields, "track")
	delete(fields, "application")
	if compare(dep, app.Container, fields) != nil {
		return nil, adoptionConflict(d, "container, port or configuration differs from the selected version")
	}
	svc, err := load("Service", app.Service)
	if err != nil {
		return nil, err
	}
	sel, ok := field(svc, "spec", "selector").(M)
	sr := v.Resource{Kind: "Service", Name: app.Service}
	if !ok || len(sel) == 0 || textAt(svc, "spec", "type") != "ClusterIP" || textAt(svc, "spec", "clusterIP") == "None" || field(svc, "spec", "publishNotReadyAddresses") == true {
		return nil, adoptionConflict(sr, "require a selector-based, non-headless ClusterIP Service with ready endpoints")
	}
	spec, _ := svc.Object["spec"].(M)
	port, err := one(spec, "ports")
	c, containerErr := containerMap(dep, app.Container)
	if err != nil || containerErr != nil {
		return nil, adoptionConflict(sr, "expected one port and a declared container")
	}
	containerPort, err := one(c, "ports")
	named := port["targetPort"] != nil && port["targetPort"] == containerPort["name"]
	if err != nil || port["protocol"] != "TCP" || containerPort["protocol"] != "TCP" || valueInt(port["port"]) != app.PublicPort() || !named && valueInt(port["targetPort"]) != app.Port {
		return nil, adoptionConflict(sr, "port or targetPort does not match the application")
	}
	pods, selected, err := k.selectedPods(ctx, t, sel, string(dep.GetUID()))
	if err != nil {
		return nil, err
	}
	if report != nil {
		report.runningPods(app, ref, pods, selected)
	}
	if len(pods) != ref.Replicas {
		return nil, adoptionConflict(sr, "Service does not exclusively select all replicas")
	}
	if err = k.verifyEndpoints(ctx, t, svc, ref.Replicas, pods, app.Port); err != nil {
		return nil, err
	}
	state.ServiceSelectorDigest = v.Digest(sel)
	if ref.ConfigMap != "" {
		cfg, err := load("ConfigMap", ref.ConfigMap)
		if err != nil {
			return nil, err
		}
		if !matchesConfig(cfg, ref.ConfigDigest) {
			return nil, adoptionConflict(d, "need the matching immutable ConfigMap")
		}
	}
	if rt := app.Route; rt != nil {
		route, err := load("HTTPRoute", rt.Name)
		if err != nil {
			return nil, err
		}
		if err = k.gatewayReady(ctx, t, rt.Gateway); err != nil {
			return nil, err
		}
		if err = stableRoute(app, route); err != nil {
			return nil, err
		}
	}
	slot := app.Slots[0]
	if slot == ref.Slot {
		slot = app.Slots[1]
	}
	if _, err = cloneSlot(dep, svc, t, v.Action{Type: "deploy", Name: slot.Deployment, Track: slot.Track, Container: app.Container, Port: app.Port}); err != nil {
		return nil, err
	}
	return state, nil
}

// Build the other slot from the verified live template at execution time.
// No environment values, annotations or PodSpec are copied to the journal.
func cloneSlot(dep, svc *obj, t v.Target, a v.Action) (*obj, error) {
	r := v.Resource{Kind: "Deployment", Name: dep.GetName()}
	original, _ := field(dep, "spec", "selector").(M)
	selector := metav1.LabelSelector{}
	if runtime.DefaultUnstructuredConverter.FromUnstructured(original, &selector) != nil || len(selector.MatchLabels) == 0 || len(selector.MatchExpressions) != 0 {
		return nil, adoptionConflict(r, "only matchLabels Deployment selectors are supported")
	}
	template, found, err := unstructured.NestedMap(dep.Object, "spec", "template")
	if err != nil || !found {
		return nil, adoptionConflict(r, "missing Pod template")
	}
	vols, _, _ := unstructured.NestedSlice(template, "spec", "volumes")
	for _, raw := range vols {
		vol, _ := raw.(M)
		if vol["persistentVolumeClaim"] != nil || vol["hostPath"] != nil {
			return nil, adoptionConflict(r, "a second slot cannot share persistent or host volumes")
		}
	}
	serviceLabels, ok, _ := unstructured.NestedStringMap(svc.Object, "spec", "selector")
	if !ok || len(serviceLabels) == 0 {
		return nil, adoptionConflict(r, "missing Service selector")
	}
	labelsMap, _, _ := unstructured.NestedStringMap(template, "metadata", "labels")
	if len(labelsMap) == 0 {
		return nil, adoptionConflict(r, "missing Pod labels")
	}
	for key := range selector.MatchLabels {
		delete(labelsMap, key)
	}
	for key := range serviceLabels {
		delete(labelsMap, key)
	}
	labelsMap[appLabel], labelsMap[trackLabel], labelsMap[instanceLabel] = t.App, a.Track, a.Name
	if labels.SelectorFromSet(selector.MatchLabels).Matches(labels.Set(labelsMap)) || labels.SelectorFromSet(serviceLabels).Matches(labels.Set(labelsMap)) {
		return nil, adoptionConflict(r, "candidate would overlap the live selectors")
	}
	if err := unstructured.SetNestedStringMap(template, labelsMap, "metadata", "labels"); err != nil {
		return nil, err
	}
	next := initial(t, a)
	next.Object["spec"].(M)["template"] = template
	return next, nil
}

// The live source must still match the adopted fingerprint when first
// creating the other slot. Preview and execution use the same construction.
func (k *Kubernetes) newObject(ctx context.Context, t *Task) (*obj, error) {
	if t.Action.Type != "deploy" || t.Release == nil || t.Release.Stable == nil || t.Release.Stable.Adopted == nil {
		return initial(t.Target, t.Action), nil
	}
	var dep, svc *obj
	for _, b := range t.Release.Stable.Adopted.Resources {
		if b.Resource.Kind != "Deployment" && b.Resource.Kind != "Service" {
			continue
		}
		o, err := k.get(ctx, t.Target, b.Resource)
		if err != nil {
			return nil, err
		}
		if baseline(b.Resource, o) != b || o.GetDeletionTimestamp() != nil || metav1.GetControllerOf(o) != nil {
			return nil, drift(b.Resource, "adoption baseline changed")
		}
		if err = k.owned(ctx, t.Target, b.Resource, o); err != nil {
			return nil, err
		}
		if b.Resource.Kind == "Deployment" {
			dep = o
		} else {
			svc = o
		}
	}
	if dep == nil || svc == nil {
		return nil, errors.New("missing adoption baseline")
	}
	return cloneSlot(dep, svc, t.Target, t.Action)
}

// Original Kubernetes selectors are allowed only for the exact Service UID
// and selector observed during adoption. The same test guards rollback.
func (k *Kubernetes) originalOwner(ctx context.Context, t v.Target, r v.Resource, uid string, selector M) (string, error) {
	if uid != "" && len(selector) > 0 {
		row, err := k.DB.Get(ctx, store.Bindings, r.BindingName(t.Namespace))
		if err != nil && !errors.Is(err, store.NotFound) {
			return "", err
		}
		var b v.Binding
		var s v.BindingState
		if err == nil && row.Decode(&b, &s) == nil && b.Target == t && b.Resource == r && s.UID == uid && s.Original != nil && s.Original.SelectorDigest == v.Digest(selector) && s.Original.DeploymentUID != "" {
			return s.Original.DeploymentUID, nil
		}
	}
	return "", v.Err(409, "INVALID_BACKEND", "expected the managed or the verified original selector for this Service")
}

func (k *Kubernetes) servicePods(ctx context.Context, t v.Target, r v.Resource, uid string, selector M) (map[string]bool, error) {
	var ownerUID string
	if selector[appLabel] != t.App || selector[trackLabel] == nil {
		var err error
		ownerUID, err = k.originalOwner(ctx, t, r, uid, selector)
		if err != nil {
			return nil, err
		}
	}
	return k.podsForSelector(ctx, t, selector, ownerUID)
}
