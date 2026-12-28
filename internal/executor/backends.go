package executor

import (
	"context"
	"slices"

	v "agentcd/api/v1alpha1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
)

func (k *Kubernetes) serviceBackend(ctx context.Context, svc *obj, t v.Target, port int) error {
	spec, _ := svc.Object["spec"].(M)
	p, err := one(spec, "ports")
	if err == nil && valueInt(p["port"]) == port && spec["type"] == "ClusterIP" && svc.GetDeletionTimestamp() == nil {
		if textAt(svc, "spec", "selector", appLabel) == t.App {
			return nil
		}
		sel, _ := field(svc, "spec", "selector").(M)
		_, err = k.originalOwner(ctx, t, v.Resource{Kind: "Service", Name: svc.GetName()}, string(svc.GetUID()), sel)
		return err
	}

	return v.Err(422, "INVALID_BACKEND", "Service %s must select this application and expose the requested port", svc.GetName())
}

func threatens(selector M, dep *obj, after v.Patch, minimum int) bool {
	if selector[trackLabel] == nil || selector[trackLabel] != field(dep, "spec", "template", "metadata", "labels", trackLabel) || selector[appLabel] != field(dep, "spec", "template", "metadata", "labels", appLabel) {
		return false
	}
	return after["track"] != nil && after["track"] != selector[trackLabel] || after["replicas"] != nil && valueInt(after["replicas"]) < minimum
}

func (k *Kubernetes) podsForSelector(ctx context.Context, t v.Target, selector M, depUID string) (map[string]bool, error) {
	ready, _, err := k.selectedPods(ctx, t, selector, depUID)
	return ready, err
}

func (k *Kubernetes) selectedPods(ctx context.Context, t v.Target, selector M, depUID string) (map[string]bool, []obj, error) {
	if len(selector) == 0 {
		return nil, nil, v.Err(409, "INVALID_BACKEND", "empty Service selector")
	}
	sel := labels.Set{}
	for key, val := range selector {
		s, ok := val.(string)
		if !ok {
			return nil, nil, v.Err(409, "INVALID_BACKEND", "malformed Service selector")
		}
		sel[key] = s
	}
	l, err := k.client(t, "Pod").List(ctx, metav1.ListOptions{LabelSelector: sel.String()})
	if err != nil {
		return nil, nil, err
	}
	ready := map[string]bool{}
	selected := map[string]bool{}
	var setName string
	for i := range l.Items {
		o := &l.Items[i]
		if depUID != "" {
			ref := ownerRef(o, "ReplicaSet")
			selected[string(ref.UID)] = true
			setName = ref.Name
		}
		conditions, _ := field(o, "status", "conditions").([]any)
		if o.GetDeletionTimestamp() == nil && slices.ContainsFunc(conditions, func(raw any) bool { cond, _ := raw.(M); return cond["type"] == "Ready" && cond["status"] == "True" }) {
			ready[string(o.GetUID())] = true
		}
	}
	if len(selected) > 0 {
		// A steady Deployment usually has a single ReplicaSet. During a
		// rollout use one list for the whole set and still check every UID,
		// including owners of terminating or unready Pods.
		if len(selected) > 1 {
			setName = ""
		}
		owners, err := k.podOwners(ctx, t, map[string]bool{depUID: true}, setName)
		if err != nil {
			return nil, nil, err
		}
		for uid := range selected {
			if !owners[uid] {
				return nil, nil, v.Err(409, "FOREIGN_BACKEND", "Service also selects Pods outside the adopted Deployment")
			}
		}
	}
	return ready, l.Items, nil
}

// A nonzero count alone can describe the old backend set while EndpointSlices
// are converging. Match ready endpoint UIDs to the current Service selector.
func (k *Kubernetes) readyService(ctx context.Context, t v.Target, svc *obj, minimum int) error {
	selector, _ := field(svc, "spec", "selector").(M)
	pods, err := k.servicePods(ctx, t, v.Resource{Kind: "Service", Name: svc.GetName()}, string(svc.GetUID()), selector)
	if err != nil {
		return err
	}
	return k.verifyEndpoints(ctx, t, svc, minimum, pods, 0)
}

func (k *Kubernetes) verifyEndpoints(ctx context.Context, t v.Target, svc *obj, minimum int, pods map[string]bool, adoptionPort int) error {
	slicesList, err := k.client(t, "EndpointSlice").List(ctx, metav1.ListOptions{LabelSelector: "kubernetes.io/service-name=" + svc.GetName()})
	if err != nil {
		return err
	}
	seen := map[string]bool{}
	for i := range slicesList.Items {
		s := &slicesList.Items[i]
		if s.GetDeletionTimestamp() != nil {
			continue
		}
		eps, _ := field(s, "endpoints").([]any)
		owned := owner(s, "Service") == string(svc.GetUID())
		// A separately maintained slice can route traffic by service name
		// even when the selector matches only the intended Deployment.
		if adoptionPort != 0 && len(eps) > 0 {
			port, err := one(s.Object, "ports")
			if !owned || err != nil || port["protocol"] != "TCP" || valueInt(port["port"]) != adoptionPort {
				return v.Err(409, "FOREIGN_BACKEND", "Service %s has an unverified EndpointSlice or backend port", svc.GetName())
			}
		}
		if !owned {
			continue
		}
		for _, raw := range eps {
			item, _ := raw.(M)
			cond, _ := item["conditions"].(M)
			if cond["ready"] != true {
				continue
			}
			ref, _ := item["targetRef"].(M)
			uid, _ := ref["uid"].(string)
			if !pods[uid] {
				return v.Err(409, "BACKENDS_CONVERGING", "Service %s still includes a stale backend", svc.GetName())
			}
			seen[uid] = true
		}
	}
	if len(seen) < minimum {
		return v.Err(409, "INSUFFICIENT_BACKENDS", "Service %s has %d verified backends, need %d", svc.GetName(), len(seen), minimum)
	}
	return nil
}
