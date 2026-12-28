package executor

import (
	"context"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/store"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// A rollback may remove a resource only if that run created it. Do not
// discard unrelated changes that would otherwise escape a managed-field diff.
func objectDigest(o *obj) string {
	a := o.GetAnnotations()
	delete(a, opAnnotation)
	if o.GetKind() == "Deployment" {
		delete(a, "deployment.kubernetes.io/revision")
	}
	return v.Digest(M{
		"spec": o.Object["spec"], "labels": o.GetLabels(), "annotations": a,
		"ownerReferences": o.GetOwnerReferences(), "finalizers": o.GetFinalizers(),
	})
}
func (k *Kubernetes) remove(ctx context.Context, t *Task, recovering bool) {
	c := t.Op.Change
	if t.Undo == nil || !t.Undo.Created || t.Undo.UID == "" || c.CreatedDigest == "" || t.Undo.UID != c.UID {
		Fail(&t.Op, drift(c.Resource, "no complete creation proof"))
		return
	}
	ctx, cancel := context.WithTimeout(ctx, 90*time.Second)
	defer cancel()
	api := k.client(t.Target, c.Resource.Kind)
	if !recovering {
		o, err := k.get(ctx, t.Target, c.Resource)
		if err != nil {
			Fail(&t.Op, err)
			return
		}
		if string(o.GetUID()) != c.UID || objectDigest(o) != c.CreatedDigest {
			Fail(&t.Op, drift(c.Resource, "UID or definition changed before removal"))
			return
		}
		if err := k.checkRouting(ctx, t, c); err != nil {
			Fail(&t.Op, err)
			return
		}
		uid, rv, mode := o.GetUID(), o.GetResourceVersion(), metav1.DeletePropagationForeground
		err = api.Delete(ctx, c.Resource.Name, metav1.DeleteOptions{
			Preconditions: &metav1.Preconditions{UID: &uid, ResourceVersion: &rv}, PropagationPolicy: &mode,
		})
		if err != nil && definitive(err) && !apierrors.IsNotFound(err) {
			Fail(&t.Op, err)
			return
		}
	}
	for {
		o, err := k.get(ctx, t.Target, c.Resource)
		if apierrors.IsNotFound(err) {
			break
		}
		if err != nil || string(o.GetUID()) != c.UID || o.GetDeletionTimestamp() == nil {
			Unknown(&t.Op, "unable to confirm termination of the created resource")
			return
		}
		if t.ProbeOnly || !until(ctx, 300*time.Millisecond) {
			Unknown(&t.Op, "object deletion is still pending")
			return
		}
	}
	// Keep the target's ownership while allowing it to recreate the name.
	rec, err := k.DB.Get(ctx, store.Bindings, c.Resource.BindingName(t.Target.Namespace))
	var spec v.Binding
	var state v.BindingState
	if err != nil || rec.Decode(&spec, &state) != nil || spec.Target != t.Target || spec.Resource != c.Resource {
		Unknown(&t.Op, "resource absent, binding cannot be verified")
		return
	}
	if state.UID == c.UID {
		_, err = k.DB.Update(ctx, store.Bindings, rec, v.BindingState{RetiredUID: c.UID})
	} else if state.RetiredUID != c.UID {
		Unknown(&t.Op, "resource absent, binding UID changed")
		return
	}
	if err != nil {
		Unknown(&t.Op, "resource absent, binding update unconfirmed")
		return
	}
	Succeed(&t.Op, M{"removed": true, "uid": c.UID, "resource": c.Resource.String()})
}
