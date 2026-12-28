package executor

import (
	"context"
	"errors"
	"slices"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/store"
	"agentcd/internal/workflow"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
)

type (
	observedObject struct {
		obj *obj
		uid string
		err error
	}
	workloadView struct {
		*Kubernetes
		target  v.Target
		objects map[v.Resource]observedObject
		live    M
	}
)

func isClusterIP(svc *obj) bool {
	return textAt(svc, "spec", "type") == "ClusterIP" && textAt(svc, "spec", "clusterIP") != "None" && field(svc, "spec", "publishNotReadyAddresses") != true
}
func matchesSelector(selector, podLabels M) bool {
	if len(selector) == 0 {
		return false
	}
	for k, val := range selector {
		if podLabels[k] != val {
			return false
		}
	}
	return true
}
func threatens(selector M, dep *obj, after v.Patch, minimum int, adoptedDepUID string) bool {
	if (adoptedDepUID == "" || string(dep.GetUID()) != adoptedDepUID) && !matchesSelector(selector, mapAt(dep, "spec", "template", "metadata", "labels")) {
		return false
	}
	for _, pair := range [][2]string{{"track", trackLabel}, {"application", appLabel}} {
		if val, ok := after[pair[0]]; ok {
			if selVal, has := selector[pair[1]]; has && val != selVal {
				return true
			}
		}
	}
	val, hasRep := after["replicas"]
	return hasRep && pick(val != nil, valueInt(val), 1) < minimum
}
func (k *Kubernetes) serviceBackend(ctx context.Context, svc *obj, t v.Target, port int) error {
	spec := mapAt(svc, "spec")
	if p, err := one(spec, "ports"); err == nil && valueInt(p["port"]) == port && spec["type"] == "ClusterIP" && svc.GetDeletionTimestamp() == nil {
		if textAt(svc, "spec", "selector", appLabel) == t.App {
			return nil
		}
		_, err = k.originalOwner(ctx, t, v.Resource{Kind: "Service", Name: svc.GetName()}, string(svc.GetUID()), mapAt(svc, "spec", "selector"))
		return err
	}
	return v.Err(422, "INVALID_BACKEND", "Service %s must select this application and expose the requested port", svc.GetName())
}
func podReady(o *obj) bool {
	return o.GetDeletionTimestamp() == nil && slices.ContainsFunc(sliceAt(o, "status", "conditions"), func(raw any) bool {
		c := as[M](raw)
		return c["type"] == "Ready" && c["status"] == "True"
	})
}
func (k *Kubernetes) podsForSelector(ctx context.Context, t v.Target, selector M, depUID string) (map[string]bool, error) {
	ready, _, err := k.selectedPods(ctx, t, selector, depUID)
	return ready, err
}
func (k *Kubernetes) selectedPods(ctx context.Context, t v.Target, selector M, depUID string) (ready map[string]bool, items []obj, err error) {
	defer catch(&err)
	ensure(len(selector) > 0, v.Err(409, "INVALID_BACKEND", "empty Service selector"))
	sel := labels.Set{}
	for key, val := range selector {
		s, ok := val.(string)
		ensure(ok, v.Err(409, "INVALID_BACKEND", "malformed Service selector"))
		sel[key] = s
	}
	l := must(k.client(t, "Pod").List(ctx, metav1.ListOptions{LabelSelector: sel.String()}))
	ready, selected := map[string]bool{}, map[string]bool{}
	var setName string
	for i := range l.Items {
		o := &l.Items[i]
		if depUID != "" {
			ref := ownerRef(o, "ReplicaSet")
			selected[string(ref.UID)], setName = true, ref.Name
		}
		if podReady(o) {
			ready[string(o.GetUID())] = true
		}
	}
	if len(selected) > 0 {
		owners := must(k.podOwners(ctx, t, map[string]bool{depUID: true}, pick(len(selected) > 1, "", setName)))
		for uid := range selected {
			ensure(owners[uid], v.Err(409, "FOREIGN_BACKEND", "Service also selects Pods outside the adopted Deployment"))
		}
	}
	return ready, l.Items, nil
}
func (k *Kubernetes) readyService(ctx context.Context, t v.Target, svc *obj, minimum int) error {
	pods, err := k.servicePods(ctx, t, v.Resource{Kind: "Service", Name: svc.GetName()}, string(svc.GetUID()), mapAt(svc, "spec", "selector"))
	if err != nil {
		return err
	}
	return k.verifyEndpoints(ctx, t, svc, minimum, pods, 0)
}
func (k *Kubernetes) walkEndpoints(ctx context.Context, t v.Target, svc *obj, fn func(s *obj, uid string, eps []any) error) error {
	l, err := k.client(t, "EndpointSlice").List(ctx, metav1.ListOptions{LabelSelector: "kubernetes.io/service-name=" + svc.GetName()})
	for i := 0; err == nil && i < len(l.Items); i++ {
		if s := &l.Items[i]; s.GetDeletionTimestamp() == nil {
			err = fn(s, owner(s, "Service"), sliceAt(s, "endpoints"))
		}
	}
	return err
}
func (k *Kubernetes) verifyEndpoints(ctx context.Context, t v.Target, svc *obj, minimum int, pods map[string]bool, adoptionPort int) error {
	seen := map[string]bool{}
	if err := k.walkEndpoints(ctx, t, svc, func(s *obj, uid string, eps []any) error {
		owned := uid == string(svc.GetUID())
		if adoptionPort != 0 && len(eps) > 0 {
			if port, err := one(s.Object, "ports"); !owned || err != nil || port["protocol"] != "TCP" || valueInt(port["port"]) != adoptionPort {
				return v.Err(409, "FOREIGN_BACKEND", "Service %s has an unverified EndpointSlice or backend port", svc.GetName())
			}
		}
		if !owned {
			return nil
		}
		for _, raw := range eps {
			if item := as[M](raw); at[M](item, "conditions")["ready"] == true {
				podUID := at[string](at[M](item, "targetRef"), "uid")
				if !pods[podUID] {
					return v.Err(409, "BACKENDS_CONVERGING", "Service %s still includes a stale backend", svc.GetName())
				}
				seen[podUID] = true
			}
		}
		return nil
	}); err != nil {
		return err
	}
	if len(seen) < minimum {
		return v.Err(409, "INSUFFICIENT_BACKENDS", "Service %s has %d verified backends, need %d", svc.GetName(), len(seen), minimum)
	}
	return nil
}
func deploymentFacts(o *obj) M {
	desired, observed, available, updated := integer(o, "spec", "replicas"), integer(o, "status", "observedGeneration"), integer(o, "status", "availableReplicas"), integer(o, "status", "updatedReplicas")
	list := sliceAt(o, "spec", "template", "spec", "containers")
	containers := make([]M, 0, len(list))
	for _, item := range list {
		c := as[M](item)
		containers = append(containers, M{"name": c["name"], "image": c["image"], "envFrom": c["envFrom"]})
	}
	return M{"name": o.GetName(), "uid": string(o.GetUID()), "generation": o.GetGeneration(), "observedGeneration": observed,
		"replicas": desired, "updated": updated, "available": available, "containers": containers,
		"ready": o.GetDeletionTimestamp() == nil && observed >= o.GetGeneration() && available == desired && updated == desired && integer(o, "status", "replicas") == desired,
		"track": field(o, "spec", "template", "metadata", "labels", trackLabel)}
}
func (k *Kubernetes) endpoints(ctx context.Context, t v.Target, svc *obj) (M, error) {
	name := svc.GetName()
	if svc.GetDeletionTimestamp() != nil {
		return nil, drift(v.Resource{Kind: "Service", Name: name}, "deletion in progress")
	}
	backends, count, ready := []M{}, 0, 0
	err := k.walkEndpoints(ctx, t, svc, func(_ *obj, uid string, eps []any) error {
		if uid != "" && uid != string(svc.GetUID()) {
			return nil
		}
		for _, item := range eps {
			ep := as[M](item)
			cond := at[M](ep, "conditions")
			count++
			if cond["ready"] == true {
				ready++
			}
			if len(backends) < 24 {
				backends = append(backends, M{"addresses": ep["addresses"], "pod": at[M](ep, "targetRef")["name"], "ready": cond["ready"]})
			}
		}
		return nil
	})
	return M{"service": name, "uid": string(svc.GetUID()), "count": count, "ready": ready, "backends": backends, "truncated": count > len(backends)}, err
}
func owner(o *obj, kind string) string { return string(ownerRef(o, kind).UID) }
func ownerRef(o *obj, kind string) metav1.OwnerReference {
	for _, ref := range o.GetOwnerReferences() {
		if ref.Controller != nil && *ref.Controller && ref.Kind == kind {
			return ref
		}
	}
	return metav1.OwnerReference{}
}
func (k *Kubernetes) podOwners(ctx context.Context, t v.Target, allowed map[string]bool, name string) (map[string]bool, error) {
	var opts metav1.ListOptions
	if name != "" {
		opts.FieldSelector = fields.OneTermEqualSelector("metadata.name", name).String()
	}
	sets, err := k.client(t, "ReplicaSet").List(ctx, opts)
	if err != nil {
		return nil, err
	}
	out := map[string]bool{}
	for i := range sets.Items {
		if o := &sets.Items[i]; o.GetUID() != "" && allowed[owner(o, "Deployment")] {
			out[string(o.GetUID())] = true
		}
	}
	return out, nil
}
func (view *workloadView) Live() any { return view.live }
func (view *workloadView) get(ctx context.Context, t v.Target, r v.Resource) (*obj, error) {
	if seen, ok := view.objects[r]; ok && t == view.target {
		return seen.obj, seen.err
	}
	return view.Kubernetes.get(ctx, t, r)
}
func (view *workloadView) owned(ctx context.Context, t v.Target, r v.Resource, o *obj) error {
	if view.objects == nil || t != view.target {
		return view.Kubernetes.owned(ctx, t, r, o)
	}
	if uid := view.objects[r].uid; uid == "" || uid != string(o.GetUID()) || o.GetDeletionTimestamp() != nil {
		return drift(r, "object is not the original managed resource")
	}
	return nil
}
func (k *Kubernetes) Observe(ctx context.Context, t v.Target, bindings []BoundResource) (out Inspection, err error) {
	defer catch(&err)
	view := &workloadView{Kubernetes: k, target: t, objects: make(map[v.Resource]observedObject, len(bindings))}
	objects, pods, allowed := []M{}, []M{}, map[string]bool{}
	for _, b := range bindings {
		if b.Target != t {
			continue
		}
		r := b.Resource
		o, gerr := k.get(ctx, t, r)
		view.objects[r] = observedObject{o, b.UID, gerr}
		facts := M{"resource": r.String(), "expectedUid": b.UID}
		objects = append(objects, facts)
		if apierrors.IsNotFound(gerr) {
			facts["missing"] = true
			continue
		}
		check(gerr)
		if b.UID == "" || string(o.GetUID()) != b.UID {
			facts["uidChanged"] = true
			continue
		}
		facts["uid"], facts["resourceVersion"], allowed[b.UID] = b.UID, o.GetResourceVersion(), true
		switch r.Kind {
		case "Deployment":
			facts["status"] = deploymentFacts(o)
		case "ConfigMap":
			facts["digest"] = v.Digest(o.Object["data"])
		case "Service":
			facts["selector"], facts["ports"], facts["endpoints"] = field(o, "spec", "selector"), field(o, "spec", "ports"), must(k.endpoints(ctx, t, o))
		case "HTTPRoute":
			facts["rules"], facts["hostnames"], facts["parentRefs"], facts["accepted"] = field(o, "spec", "rules"), field(o, "spec", "hostnames"), field(o, "spec", "parentRefs"), routeAccepted(o)
		case "Ingress":
			facts["rules"], facts["class"] = field(o, "spec", "rules"), field(o, "spec", "ingressClassName")
		}
	}
	sets := must(k.podOwners(ctx, t, allowed, ""))
	list := must(k.client(t, "Pod").List(ctx, metav1.ListOptions{}))
	for i := range list.Items {
		if o := &list.Items[i]; sets[owner(o, "ReplicaSet")] && len(pods) < 100 {
			pods = append(pods, M{"name": o.GetName(), "phase": field(o, "status", "phase"), "ready": podReady(o), "ip": field(o, "status", "podIP")})
		}
	}
	view.live = M{"resources": objects, "pods": pods, "podLimit": 100}
	return view, nil
}
func (k *Kubernetes) Stopped(ctx context.Context, t v.Target, op v.Operation) (bool, error) {
	if c := op.Change; c != nil && c.Remove {
		o, err := k.get(ctx, t, c.Resource)
		if apierrors.IsNotFound(err) {
			return false, nil
		}
		return err == nil && c.UID != "" && string(o.GetUID()) == c.UID && o.GetDeletionTimestamp() == nil, err
	}
	if op.Job == nil {
		return true, nil
	}
	j := op.Job
	o, err := k.get(ctx, t, v.Resource{Kind: "Job", Name: j.Name})
	if apierrors.IsNotFound(err) {
		return j.Stopped && j.UID != "", nil
	}
	if err != nil {
		return false, err
	}
	if string(o.GetUID()) != j.UID || token(o) != op.ID {
		return false, v.Err(409, "UID_CHANGED", "Job UID or marker changed")
	}
	pods, err := k.jobPods(ctx, t, j.Name, j.UID)
	return err == nil && stoppedJob(o, pods), err
}
func adoptionConflict(r v.Resource, why string) error {
	return v.Err(409, "ADOPTION_CONFLICT", "%s: %s", r, why)
}
func (k *Kubernetes) AdoptionCandidate(ctx context.Context, app v.Application, slot v.Slot) (*v.AdoptionCandidate, error) {
	dep, err := k.get(ctx, app.Target, v.Resource{Kind: "Deployment", Name: slot.Deployment})
	if apierrors.IsNotFound(err) || err != nil || dep.GetDeletionTimestamp() != nil || metav1.GetControllerOf(dep) != nil || dep.GetLabels()[appLabel] != "" && dep.GetLabels()[appLabel] != app.Target.App {
		return nil, pick[error](apierrors.IsNotFound(err), nil, err)
	}
	c, err := containerMap(dep, app.Container)
	if err != nil {
		return nil, nil
	}
	return &v.AdoptionCandidate{Slot: slot, UID: string(dep.GetUID()), Image: at[string](c, "image"), Replicas: int(integer(dep, "spec", "replicas")), Ready: deploymentFacts(dep)["ready"] == true && field(dep, "spec", "paused") != true}, nil
}
func (k *Kubernetes) InspectAdoption(ctx context.Context, app v.Application, version string) (ref v.VersionRef, err error) {
	defer catch(&err)
	var dep *obj
	for _, slot := range app.Slots {
		r := v.Resource{Kind: "Deployment", Name: slot.Deployment}
		if o, gerr := k.get(ctx, app.Target, r); !apierrors.IsNotFound(gerr) {
			check(gerr)
			ensure(dep == nil, adoptionConflict(r, "the other slot must be empty"))
			dep, ref.Slot = o, slot
		}
	}
	ensure(dep != nil, v.Err(409, "ADOPTION_CONFLICT", "expected one live Deployment in a declared slot"))
	prev := v.Resource{Kind: "Service", Name: app.PreviewService}
	if _, perr := k.get(ctx, app.Target, prev); !apierrors.IsNotFound(perr) {
		check(perr)
		return ref, adoptionConflict(prev, "preview Service must be absent")
	}
	c := must(containerMap(dep, app.Container))
	for _, art := range app.Versions {
		if version != "" && art.Version != version || c["image"] != art.Image || int64(art.Replicas) != integer(dep, "spec", "replicas") {
			continue
		}
		ensure(ref.Version == "", v.Err(409, "AMBIGUOUS_VERSION", "select the matching releaseVersion explicitly"))
		ref.Version, ref.Image, ref.Replicas, ref.ConfigMap, ref.ArtifactDigest = art.Version, art.Image, art.Replicas, art.ConfigMap, v.Digest(art)
		if art.ConfigMap != "" {
			ref.ConfigDigest = v.Digest(art.Config)
		}
	}
	ensure(ref.Version != "", v.Err(409, "ARTIFACT_MISMATCH", "register a version matching the live image and replica count"))
	ensure(ref.Replicas <= app.Risk.MaxReplicas, v.Err(409, "REPLICA_LIMIT", "live replica count exceeds the application limit"))
	ref.Adopted = must(k.inspectOriginal(ctx, app, ref, dep, nil))
	return ref, nil
}
func (k *Kubernetes) checkOriginal(ctx context.Context, app v.Application, ref v.VersionRef, report *observation) (err error) {
	defer catch(&err)
	for _, b := range ref.Adopted.Resources {
		_, bind, state, berr := decodeBinding(ctx, k.DB, app.Target, b.Resource)
		check(berr)
		ensure(bind.Target == app.Target && bind.Resource == b.Resource && state.UID == b.UID, drift(b.Resource, "adopted resource ownership changed"))
	}
	dep := must(k.get(ctx, app.Target, v.Resource{Kind: "Deployment", Name: ref.Slot.Deployment}))
	ensure(v.Digest(must(k.inspectOriginal(ctx, app, ref, dep, report))) == v.Digest(ref.Adopted), v.Err(409, "RESOURCE_DRIFT", "adopted resources changed since confirmation"))
	return nil
}
func (k *Kubernetes) inspectOriginal(ctx context.Context, app v.Application, ref v.VersionRef, dep *obj, report *observation) (state *v.Adoption, err error) {
	defer catch(&err)
	t, state := app.Target, &v.Adoption{}
	add := func(r v.Resource, o *obj) {
		ensure(o.GetDeletionTimestamp() == nil && o.GetUID() != "" && metav1.GetControllerOf(o) == nil, adoptionConflict(r, "resource is being deleted or managed by another controller"))
		ensure(o.GetLabels()[appLabel] == "" || o.GetLabels()[appLabel] == t.App, adoptionConflict(r, "labelled for another target"))
		state.Resources = append(state.Resources, baseline(r, o))
	}
	load := func(kind, name string) *obj {
		r := v.Resource{Kind: kind, Name: name}
		o, gerr := k.get(ctx, t, r)
		ensure(!apierrors.IsNotFound(gerr), adoptionConflict(r, "resource is missing"))
		check(gerr)
		add(r, o)
		return o
	}
	d := v.Resource{Kind: "Deployment", Name: ref.Slot.Deployment}
	add(d, dep)
	ensure(deploymentFacts(dep)["ready"] == true && field(dep, "spec", "paused") != true, adoptionConflict(d, "Deployment must be ready and unpaused"))
	for key, want := range map[string]string{appLabel: t.App, trackLabel: ref.Slot.Track, instanceLabel: d.Name} {
		label := textAt(dep, "spec", "template", "metadata", "labels", key)
		ensure(label == "" || label == want, adoptionConflict(d, "Pod labels conflict with the declared slot"))
	}
	fields := must(desired(dep, t, v.Action{Type: "deploy", Name: d.Name, Image: ref.Image, Container: app.Container, Replicas: &ref.Replicas, Port: app.Port, Track: ref.Slot.Track, ConfigMap: ref.ConfigMap, Secret: app.Secret}, "", false))
	delete(fields, "track")
	delete(fields, "application")
	ensure(compare(dep, app.Container, fields) == nil, adoptionConflict(d, "container, port or configuration differs from the selected version"))
	svc := load("Service", app.Service)
	sel, sr := mapAt(svc, "spec", "selector"), v.Resource{Kind: "Service", Name: app.Service}
	ensure(len(sel) > 0 && isClusterIP(svc), adoptionConflict(sr, "require a selector-based, non-headless ClusterIP Service with ready endpoints"))
	port, perr := one(mapAt(svc, "spec"), "ports")
	c, cerr := containerMap(dep, app.Container)
	ensure(perr == nil && cerr == nil, adoptionConflict(sr, "expected one port and a declared container"))
	cp, cperr := one(c, "ports")
	ensure(cperr == nil && port["protocol"] == "TCP" && cp["protocol"] == "TCP" && valueInt(port["port"]) == app.PublicPort() && (port["targetPort"] != nil && port["targetPort"] == cp["name"] || valueInt(port["targetPort"]) == app.Port), adoptionConflict(sr, "port or targetPort does not match the application"))
	pods, selected, serr := k.selectedPods(ctx, t, sel, string(dep.GetUID()))
	check(serr)
	if report != nil {
		report.runningPods(app, ref, pods, selected)
	}
	ensure(len(pods) == ref.Replicas, adoptionConflict(sr, "Service does not exclusively select all replicas"))
	check(k.verifyEndpoints(ctx, t, svc, ref.Replicas, pods, app.Port))
	state.ServiceSelectorDigest = v.Digest(sel)
	if ref.ConfigMap != "" {
		ensure(matchesConfig(load("ConfigMap", ref.ConfigMap), ref.ConfigDigest), adoptionConflict(d, "need the matching immutable ConfigMap"))
	}
	if rt := app.Route; rt != nil {
		route := load("HTTPRoute", rt.Name)
		check(k.gatewayReady(ctx, t, rt.Gateway))
		check(stableRoute(app, route))
	}
	slot := pick(app.Slots[0] == ref.Slot, app.Slots[1], app.Slots[0])
	must(cloneSlot(dep, svc, t, v.Action{Type: "deploy", Name: slot.Deployment, Track: slot.Track, Container: app.Container, Port: app.Port}))
	return state, nil
}
func cloneSlot(dep, svc *obj, t v.Target, a v.Action) (next *obj, err error) {
	defer catch(&err)
	r := v.Resource{Kind: "Deployment", Name: dep.GetName()}
	var selector metav1.LabelSelector
	ensure(runtime.DefaultUnstructuredConverter.FromUnstructured(mapAt(dep, "spec", "selector"), &selector) == nil && len(selector.MatchLabels) > 0 && len(selector.MatchExpressions) == 0, adoptionConflict(r, "only matchLabels Deployment selectors are supported"))
	template, found, terr := unstructured.NestedMap(dep.Object, "spec", "template")
	ensure(terr == nil && found, adoptionConflict(r, "missing Pod template"))
	vols, _, _ := unstructured.NestedSlice(template, "spec", "volumes")
	ensure(!slices.ContainsFunc(vols, func(raw any) bool {
		vol := as[M](raw)
		return vol["persistentVolumeClaim"] != nil || vol["hostPath"] != nil
	}), adoptionConflict(r, "a second slot cannot share persistent or host volumes"))
	svcLabels, ok, _ := unstructured.NestedStringMap(svc.Object, "spec", "selector")
	labelsMap, _, _ := unstructured.NestedStringMap(template, "metadata", "labels")
	ensure(ok && len(svcLabels) > 0 && len(labelsMap) > 0, adoptionConflict(r, "missing Service selector or Pod labels"))
	for _, m := range []map[string]string{selector.MatchLabels, svcLabels} {
		for key := range m {
			delete(labelsMap, key)
		}
	}
	labelsMap[appLabel], labelsMap[trackLabel], labelsMap[instanceLabel] = t.App, a.Track, a.Name
	ensure(!labels.SelectorFromSet(selector.MatchLabels).Matches(labels.Set(labelsMap)) && !labels.SelectorFromSet(svcLabels).Matches(labels.Set(labelsMap)), adoptionConflict(r, "candidate would overlap the live selectors"))
	check(unstructured.SetNestedStringMap(template, labelsMap, "metadata", "labels"))
	next = initial(t, a)
	next.Object["spec"].(M)["template"] = template
	return next, nil
}
func (k *Kubernetes) newObject(ctx context.Context, t *Task) (out *obj, err error) {
	if t.Action.Type != "deploy" || t.Release == nil || t.Release.Stable == nil || t.Release.Stable.Adopted == nil {
		return initial(t.Target, t.Action), nil
	}
	defer catch(&err)
	var dep, svc *obj
	for _, b := range t.Release.Stable.Adopted.Resources {
		if b.Resource.Kind != "Deployment" && b.Resource.Kind != "Service" {
			continue
		}
		o := must(k.get(ctx, t.Target, b.Resource))
		ensure(baseline(b.Resource, o) == b && o.GetDeletionTimestamp() == nil && metav1.GetControllerOf(o) == nil, drift(b.Resource, "adoption baseline changed"))
		check(k.owned(ctx, t.Target, b.Resource, o))
		if b.Resource.Kind == "Deployment" {
			dep = o
		} else {
			svc = o
		}
	}
	ensure(dep != nil && svc != nil, errors.New("missing adoption baseline"))
	return cloneSlot(dep, svc, t.Target, t.Action)
}
func (k *Kubernetes) originalOwner(ctx context.Context, t v.Target, r v.Resource, uid string, selector M) (string, error) {
	if uid != "" && len(selector) > 0 {
		_, b, s, err := decodeBinding(ctx, k.DB, t, r)
		if err != nil && !errors.Is(err, store.NotFound) {
			return "", err
		}
		if err == nil && b.Target == t && b.Resource == r && s.UID == uid && s.Original != nil && s.Original.SelectorDigest == v.Digest(selector) && s.Original.DeploymentUID != "" {
			return s.Original.DeploymentUID, nil
		}
	}
	return "", v.Err(409, "INVALID_BACKEND", "expected the managed or the verified original selector for this Service")
}
func (k *Kubernetes) servicePods(ctx context.Context, t v.Target, r v.Resource, uid string, selector M) (map[string]bool, error) {
	var ownerUID string
	if selector[appLabel] != t.App || selector[trackLabel] == nil {
		var err error
		if ownerUID, err = k.originalOwner(ctx, t, r, uid, selector); err != nil {
			return nil, err
		}
	}
	return k.podsForSelector(ctx, t, selector, ownerUID)
}
func (k *Kubernetes) VerifyGate(ctx context.Context, r *v.Run) (err error) {
	defer catch(&err)
	ready := workflow.Latest(r, "ready")
	ensure(workflow.Done(ready), v.Err(409, "NOT_READY", "candidate readiness is missing"))
	check(k.verifyReadiness(ctx, &v.Run{Target: r.Target, Steps: []v.Attempt{*ready}}))
	for i := len(r.Steps) - 1; i >= 0; i-- {
		if a := &r.Steps[i]; !a.Manual && a.UndoOf == "" && a.State == v.Succeeded && (a.Type == "traffic" || a.StepID == "switch") {
			j := workflow.Index(r.Plan, a.StepID)
			if j < 0 || a.Change == nil {
				break
			}
			ensure(must(k.routeReadyNow(ctx, &Task{Target: r.Target, Action: r.Plan.Steps[j].Action, DrainRoute: a.Change, Protect: r.Plan.Protect, Baselines: PendingBaselines(r)})), v.Err(409, "NOT_READY", "routing or backend readiness changed while waiting"))
			return nil
		}
	}
	return v.Err(409, "NOT_READY", "no applied route for the waiting decision")
}
func (k *Kubernetes) owned(ctx context.Context, t v.Target, res v.Resource, o *obj) error {
	_, b, s, err := decodeBinding(ctx, k.DB, t, res)
	if err != nil && !errors.Is(err, store.NotFound) {
		return err
	}
	if err != nil || b.Target != t || b.Resource != res || s.UID == "" || s.UID != string(o.GetUID()) || o.GetDeletionTimestamp() != nil {
		return drift(res, "object is not the original managed resource")
	}
	return nil
}
func matchesConfig(o *obj, digest string) bool {
	return o.Object["immutable"] == true && o.Object["binaryData"] == nil && v.Digest(o.Object["data"]) == digest
}
func (k *Kubernetes) VerifyConfig(ctx context.Context, t v.Target, ref v.VersionRef) string {
	res := v.Resource{Kind: "ConfigMap", Name: ref.ConfigMap}
	o, err := k.get(ctx, t, res)
	switch {
	case apierrors.IsNotFound(err):
		return "CONFIG_MISSING"
	case err != nil:
		return "CONFIG_UNAVAILABLE"
	case k.owned(ctx, t, res, o) != nil:
		return "CONFIG_OWNERSHIP_CHANGED"
	case !matchesConfig(o, ref.ConfigDigest):
		return "CONFIG_MISMATCH"
	}
	return "Available"
}
func (k *Kubernetes) ReuseConfig(ctx context.Context, t v.Target, art v.Artifact) (bool, error) {
	if art.ConfigMap == "" {
		return false, nil
	}
	res := v.Resource{Kind: "ConfigMap", Name: art.ConfigMap}
	o, err := k.get(ctx, t, res)
	if apierrors.IsNotFound(err) || err != nil {
		return false, pick[error](apierrors.IsNotFound(err), nil, err)
	}
	if err = k.owned(ctx, t, res, o); err != nil {
		return false, err
	}
	if !matchesConfig(o, v.Digest(art.Config)) {
		return false, drift(res, "registered config differs from the retained immutable version")
	}
	return true, nil
}
func (k *Kubernetes) GatewayStatus(ctx context.Context, t v.Target, name string) error {
	return k.gatewayReady(ctx, t, name)
}
func (k *Kubernetes) CheckStable(ctx context.Context, app v.Application, ref v.VersionRef) error {
	return (&workloadView{Kubernetes: k}).CheckStable(ctx, app, ref)
}
func (k *workloadView) CheckStable(ctx context.Context, app v.Application, ref v.VersionRef) (err error) {
	if ref.Adopted != nil {
		return k.Kubernetes.checkOriginal(ctx, app, ref, nil)
	}
	defer catch(&err)
	t := app.Target
	load := func(res v.Resource, missing string) *obj {
		o, gerr := k.get(ctx, t, res)
		ensure(!apierrors.IsNotFound(gerr), drift(res, missing))
		check(gerr)
		check(k.owned(ctx, t, res, o))
		return o
	}
	for _, a := range workflow.StableActions(app, ref)[:2] {
		res := a.Resource()
		o := load(res, "stable resource disappeared")
		check(compare(o, a.Container, must(desired(o, t, a, "", false))))
		if a.Type == "deploy" {
			ensure(deploymentFacts(o)["ready"] == true, drift(res, "stable Deployment is not ready"))
		} else {
			check(k.readyService(ctx, t, o, app.MinReady))
		}
	}
	if ref.ConfigMap != "" {
		res := v.Resource{Kind: "ConfigMap", Name: ref.ConfigMap}
		ensure(matchesConfig(load(res, "stable config disappeared"), ref.ConfigDigest), drift(res, "stable configuration changed"))
	}
	if rt := app.Route; rt != nil {
		check(stableRoute(app, load(v.Resource{Kind: "HTTPRoute", Name: rt.Name}, "stable route disappeared")))
	}
	return nil
}
func stableRoute(app v.Application, route *obj) error {
	rt, zero := app.Route, 0
	want, err := routePatch(nil, v.Action{Type: "traffic", Name: rt.Name, Port: app.PublicPort(), Host: rt.Host, Path: rt.Path, Traffic: &v.Traffic{Gateway: rt.Gateway, StableService: app.Service, CandidateService: app.PreviewService, Percent: &zero}}, true)
	var got v.Patch
	if err == nil {
		got, err = values(route, "", want)
	}
	if err == nil && (!routeAccepted(route) || !sameBaseline(got, want)) {
		return drift(v.Resource{Kind: "HTTPRoute", Name: rt.Name}, "expected an accepted route to the official Service")
	}
	return err
}
