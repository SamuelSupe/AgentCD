package executor

import (
	"context"
	"encoding/json"
	"slices"
	"time"

	v "agentcd/api/v1alpha1"
	c "agentcd/internal/contract"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
)

func init() {
	resources[v.HorizontalPodAutoscaler] = schema.GroupVersionResource{Group: "autoscaling", Version: "v2", Resource: "horizontalpodautoscalers"}
	resources[v.ScaledObject] = schema.GroupVersionResource{Group: "keda.sh", Version: "v1alpha1", Resource: "scaledobjects"}
}

// The scale subresource is owned by another controller. Exclude it from
// fingerprints without relaxing checks on any other Deployment field.
func withoutScale(o *obj, scaler *v.Autoscaling) *obj {
	if o == nil || scaler == nil || o.GetKind() != "Deployment" {
		return o
	}
	cp := o.DeepCopy()
	delete(mapAt(cp, "spec"), "replicas")
	return cp
}

func managedBaseline(r v.Resource, o *obj, scaler *v.Autoscaling) v.Baseline {
	if scaler != nil && scaler.Resource() == r && o != nil {
		// Metrics, limits, and KEDA triggers are external policy. Limits are
		// checked live against the application availability and risk bounds.
		return v.Baseline{Resource: r, UID: uid(o), Digest: v.Digest(field(o, "spec", "scaleTargetRef"))}
	}
	return baseline(r, withoutScale(o, scaler))
}

func changeDigest(o *obj, ch *v.Change) string {
	if ch.DynamicReplicas {
		return objectDigest(withoutScale(o, &v.Autoscaling{}))
	}
	return objectDigest(o)
}

// A warm slot retains its last scale even when the application limits or
// the scaler policy have changed since it last served traffic.
func validateSlotCapacity(dep *obj, minimum, maximum int) {
	n := int(integer(dep, "spec", "replicas"))
	c.Ensure(n >= minimum && n <= maximum, v.Err(409, "REPLICA_LIMIT",
		"Deployment/%s has %d replicas outside minReady..maxReplicas (%d..%d)", dep.GetName(), n, minimum, maximum))
}

func validateScaler(t v.Target, scaler v.Autoscaling, o *obj, expected string, minimum, maximum int) {
	r := scaler.Resource()
	c.Ensure(unowned(o, t.App) && uid(o) != "" && o.GetKind() == r.Kind && o.GetName() == r.Name, drift(r, "missing, deleting, or owned by another controller"))
	ref := mapAt(o, "spec", "scaleTargetRef")
	api, kind := at[string](ref, "apiVersion"), at[string](ref, "kind")
	minReplicas, maxReplicas := 1, valueInt(field(o, "spec", "maxReplicas"))
	if raw := field(o, "spec", "minReplicas"); raw != nil {
		minReplicas = valueInt(raw)
	}
	if scaler.Kind == v.ScaledObject {
		if kind == "" {
			kind = "Deployment"
		}
		if api == "" {
			api = "apps/v1"
		}
		minReplicas, maxReplicas = valueInt(field(o, "spec", "minReplicaCount")), 100
		if raw := field(o, "spec", "maxReplicaCount"); raw != nil {
			maxReplicas = valueInt(raw)
		}
		c.Ensure(field(o, "spec", "idleReplicaCount") == nil, drift(r, "KEDA idleReplicaCount conflicts with ready serving capacity"))
	}
	c.Ensure(api == "apps/v1" && kind == "Deployment" && expected != "" && ref["name"] == expected, drift(r, "expected apps/v1 Deployment/"+expected))
	c.Ensure(minReplicas >= max(1, minimum) && maxReplicas >= minReplicas && maxReplicas <= maximum, v.Err(409, "REPLICA_LIMIT", "%s range %d..%d must fit minReady..maxReplicas (%d..%d)", r, minReplicas, maxReplicas, minimum, maximum))
}

func (k *Kubernetes) walkScalers(ctx context.Context, t v.Target, requireKEDA bool, visit func(kind string, scaler *obj)) {
	for _, kind := range []string{v.HorizontalPodAutoscaler, v.ScaledObject} {
		list, err := k.client(t, kind).List(ctx, metav1.ListOptions{})
		if kind == v.ScaledObject && !requireKEDA && apierrors.IsNotFound(err) {
			continue // KEDA is optional.
		}
		c.Check(err)
		for i := range list.Items {
			visit(kind, &list.Items[i])
		}
	}
}

// A ScaledObject owns a generated HPA. Never write that HPA directly, and
// reject a second controller already targeting either slot.
func (k *Kubernetes) checkScalerPeers(ctx context.Context, t v.Target, scaler v.Autoscaling, o *obj, slots ...string) {
	// KEDA publishes the generated HPA name in status. A stale or missing
	// child must not silently count as a successful handoff.
	hpaName := textAt(o, "status", "hpaName")
	k.walkScalers(ctx, t, scaler.Kind == v.ScaledObject, func(kind string, other *obj) {
		target := textAt(other, "spec", "scaleTargetRef", "name")
		targetKind := textAt(other, "spec", "scaleTargetRef", "kind")
		if kind == v.HorizontalPodAutoscaler && scaler.Kind == v.ScaledObject && scalerChild(o, other) {
			c.Ensure(target == textAt(o, "spec", "scaleTargetRef", "name") && targetKind == "Deployment" && !del(other), drift(scaler.Resource(), "KEDA child HPA has not switched to the expected Deployment"))
			if hpaName == other.GetName() {
				hpaName = ""
			}
			return
		}
		if uid(other) != uid(o) && slices.Contains(slots, target) && (targetKind == "" || targetKind == "Deployment") {
			c.Check(v.Err(409, v.CodeOwnershipConflict, "%s/%s already targets Deployment/%s", kind, other.GetName(), target))
		}
	})
	c.Ensure(scaler.Kind != v.ScaledObject || hpaName == "", drift(scaler.Resource(), "KEDA child HPA is missing or has a different owner"))
}

func scalerChild(parent, hpa *obj) bool {
	owner := metav1.GetControllerOf(hpa)
	return owner != nil && owner.UID == parent.GetUID() && owner.Kind == v.ScaledObject && owner.Name == parent.GetName()
}

func (k *Kubernetes) waitScalerChild(ctx context.Context, t *Task, o *obj) {
	name := textAt(o, "status", "hpaName")
	if name == "" {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	for {
		hpa, err := k.get(ctx, t.Target, res(v.HorizontalPodAutoscaler, name))
		if err == nil && !del(hpa) && scalerChild(o, hpa) && textAt(hpa, "spec", "scaleTargetRef", "kind") == "Deployment" &&
			textAt(hpa, "spec", "scaleTargetRef", "name") == textAt(o, "spec", "scaleTargetRef", "name") {
			return
		}
		ensureUnk(!t.ProbeOnly && until(ctx, 500*time.Millisecond), "waiting for KEDA to reconcile the child HPA")
	}
}

func scalerBefore(rel *v.ReleaseRecord) string {
	if rel.Stable != nil {
		return rel.Stable.Slot.Deployment
	}
	return rel.Candidate.Slot.Deployment
}

func validateRetarget(t *Task, o *obj) {
	a, rel := t.Action, t.Release
	c.Ensure(rel != nil && rel.Autoscaling != nil && rel.Autoscaling.Resource() == a.Resource() && a.ScaleTarget == rel.Candidate.Slot.Deployment, v.Err(422, "INVALID_ACTION", "autoscaling target must match this managed release"))
	before := scalerBefore(rel)
	if t.Undo != nil {
		c.Ensure(t.Undo.Before["scaleTarget"] == before && t.Undo.After["scaleTarget"] == a.ScaleTarget, drift(a.Resource(), "invalid scaler recovery target"))
		before = a.ScaleTarget
	}
	validateScaler(t.Target, *rel.Autoscaling, o, before, a.MinReady, rel.Risk.MaxReplicas)
}

func patchScaler(ctx context.Context, api dynamic.ResourceInterface, o *obj) (*obj, error) {
	payload := c.Must(json.Marshal(M{
		"metadata": M{"uid": uid(o), "resourceVersion": o.GetResourceVersion(), "annotations": M{opAnnotation: token(o)}},
		"spec":     M{"scaleTargetRef": M{"name": textAt(o, "spec", "scaleTargetRef", "name")}},
	}))
	return api.Patch(ctx, o.GetName(), types.MergePatchType, payload, metav1.PatchOptions{FieldManager: "agentcd"})
}
