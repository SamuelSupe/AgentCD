package executor

import (
	"context"

	v "agentcd/api/v1alpha1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/fields"
)

func deploymentFacts(o *obj) M {
	desired := integer(o, "spec", "replicas")
	observed := integer(o, "status", "observedGeneration")
	available := integer(o, "status", "availableReplicas")
	updated := integer(o, "status", "updatedReplicas")
	ready := o.GetDeletionTimestamp() == nil && observed >= o.GetGeneration() && available == desired && updated == desired && integer(o, "status", "replicas") == desired
	list, _ := field(o, "spec", "template", "spec", "containers").([]any)
	containers := make([]M, 0, len(list))
	for _, item := range list {
		c, _ := item.(M)
		containers = append(containers, M{"name": c["name"], "image": c["image"], "envFrom": c["envFrom"]})
	}
	return M{"name": o.GetName(), "uid": string(o.GetUID()), "generation": o.GetGeneration(), "observedGeneration": observed,
		"replicas": desired, "updated": updated, "available": available, "ready": ready, "containers": containers,
		"track": field(o, "spec", "template", "metadata", "labels", trackLabel)}
}

func (k *Kubernetes) endpoints(ctx context.Context, t v.Target, svc *obj) (M, error) {
	name := svc.GetName()
	if svc.GetDeletionTimestamp() != nil {
		return nil, drift(v.Resource{Kind: "Service", Name: name}, "deletion in progress")
	}
	l, err := k.client(t, "EndpointSlice").List(ctx, metav1.ListOptions{LabelSelector: "kubernetes.io/service-name=" + name})
	if err != nil {
		return nil, err
	}
	backends := []M{}
	count, ready := 0, 0
	for i := range l.Items {
		slice := &l.Items[i]
		if uid := owner(slice, "Service"); slice.GetDeletionTimestamp() != nil || (uid != "" && uid != string(svc.GetUID())) {
			continue
		}
		data, _, _ := unstructured.NestedSlice(slice.Object, "endpoints")
		for _, item := range data {
			ep, _ := item.(M)
			ref, _ := ep["targetRef"].(M)
			cond, _ := ep["conditions"].(M)
			count++
			if cond["ready"] == true {
				ready++
			}
			if len(backends) < 24 {
				backends = append(backends, M{"addresses": ep["addresses"], "pod": ref["name"], "ready": cond["ready"]})
			}
		}
	}
	return M{"service": name, "uid": string(svc.GetUID()), "count": count, "ready": ready, "backends": backends, "truncated": count > len(backends)}, nil
}
func owner(o *obj, kind string) string {
	return string(ownerRef(o, kind).UID)
}

func ownerRef(o *obj, kind string) metav1.OwnerReference {
	for _, ref := range o.GetOwnerReferences() {
		if ref.Controller != nil && *ref.Controller && ref.Kind == kind {
			return ref
		}
	}
	return metav1.OwnerReference{}
}

func (k *Kubernetes) podOwners(ctx context.Context, t v.Target, allowed map[string]bool, name string) (map[string]bool, error) {
	var options metav1.ListOptions
	if name != "" {
		options.FieldSelector = fields.OneTermEqualSelector("metadata.name", name).String()
	}
	sets, err := k.client(t, "ReplicaSet").List(ctx, options)
	if err != nil {
		return nil, err
	}
	out := map[string]bool{}
	for i := range sets.Items {
		o := &sets.Items[i]
		if o.GetUID() != "" && allowed[owner(o, "Deployment")] {
			out[string(o.GetUID())] = true
		}
	}
	return out, nil
}

// A zero-value object map selects fresh reads, as required for dispatch
// and promotion. A populated map belongs only to one inspection request.
type workloadView struct {
	*Kubernetes
	target  v.Target
	objects map[v.Resource]observedObject
	live    M
}

type observedObject struct {
	obj *obj
	uid string
	err error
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
	uid := view.objects[r].uid
	if uid == "" || uid != string(o.GetUID()) || o.GetDeletionTimestamp() != nil {
		return drift(r, "object is not the original managed resource")
	}
	return nil
}

func (k *Kubernetes) Observe(ctx context.Context, t v.Target, bindings []BoundResource) (Inspection, error) {
	view := &workloadView{Kubernetes: k, target: t, objects: make(map[v.Resource]observedObject, len(bindings))}
	objects, pods := []M{}, []M{}
	allowed := map[string]bool{}
	for _, b := range bindings {
		if b.Target != t {
			continue
		}
		r := b.Resource
		o, err := k.get(ctx, t, r)
		view.objects[r] = observedObject{obj: o, uid: b.UID, err: err}
		facts := M{"resource": r.String(), "expectedUid": b.UID}
		objects = append(objects, facts)
		if apierrors.IsNotFound(err) {
			facts["missing"] = true
			continue
		}
		if err != nil {
			return nil, err
		}
		if b.UID == "" || string(o.GetUID()) != b.UID {
			facts["uidChanged"] = true
			continue
		}
		facts["uid"] = b.UID
		facts["resourceVersion"] = o.GetResourceVersion()
		allowed[b.UID] = true
		switch r.Kind {
		case "Deployment":
			facts["status"] = deploymentFacts(o)
		case "ConfigMap":
			facts["digest"] = v.Digest(o.Object["data"])
		case "Service":
			facts["selector"] = field(o, "spec", "selector")
			facts["ports"] = field(o, "spec", "ports")
			facts["endpoints"], err = k.endpoints(ctx, t, o)
			if err != nil {
				return nil, err
			}
		case "HTTPRoute":
			facts["rules"] = field(o, "spec", "rules")
			facts["hostnames"] = field(o, "spec", "hostnames")
			facts["parentRefs"] = field(o, "spec", "parentRefs")
			facts["accepted"] = routeAccepted(o)
		case "Ingress":
			facts["rules"] = field(o, "spec", "rules")
			facts["class"] = field(o, "spec", "ingressClassName")
		}
	}
	sets, err := k.podOwners(ctx, t, allowed, "")
	if err != nil {
		return nil, err
	}
	list, err := k.client(t, "Pod").List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, err
	}
	for i := range list.Items {
		o := &list.Items[i]
		if !sets[owner(o, "ReplicaSet")] {
			continue
		}
		conditions, _, _ := unstructured.NestedSlice(o.Object, "status", "conditions")
		ready := false
		for _, c := range conditions {
			m, _ := c.(M)
			if m["type"] == "Ready" {
				ready = m["status"] == "True"
			}
		}
		if len(pods) < 100 {
			pods = append(pods, M{"name": o.GetName(), "phase": field(o, "status", "phase"), "ready": ready, "ip": field(o, "status", "podIP")})
		}
	}
	view.live = M{"resources": objects, "pods": pods, "podLimit": 100}
	return view, nil
}

func (k *Kubernetes) Stopped(ctx context.Context, t v.Target, op v.Operation) (bool, error) {
	if c := op.Change; c != nil && c.Remove {
		// An authorized negative receipt can close a never-issued removal,
		// but must not make a pending foreground deletion look finished.
		o, err := k.get(ctx, t, c.Resource)
		if apierrors.IsNotFound(err) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		return c.UID != "" && string(o.GetUID()) == c.UID && o.GetDeletionTimestamp() == nil, nil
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
	if err != nil {
		return false, err
	}
	return stoppedJob(o, pods), nil
}
