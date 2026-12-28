package executor

import (
	"context"

	v "agentcd/api/v1alpha1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func (k *Kubernetes) write(ctx context.Context, t *Task, recovering bool) {
	c := t.Op.Change
	if c == nil {
		Unknown(&t.Op, "missing durable change record")
		return
	}
	if c.Remove {
		k.remove(ctx, t, recovering)
		return
	}
	if t.Undo != nil && t.Undo.Created {
		Succeed(&t.Op, M{"retained": true, "resource": c.Resource.String(), "uid": c.UID})
		return
	}
	if recovering {
		k.reconcile(ctx, t)
		return
	}
	var o *obj
	var err error
	if c.Created {
		o, err = k.newObject(ctx, t)
		if err != nil {
			t.Abandon(ctx)
			Fail(&t.Op, err)
			return
		}
	} else {
		o, err = k.get(ctx, t.Target, c.Resource)
		if err != nil {
			t.Abandon(ctx)
			Fail(&t.Op, err)
			return
		}
		if string(o.GetUID()) != c.UID || o.GetDeletionTimestamp() != nil {
			t.Abandon(ctx)
			Fail(&t.Op, drift(c.Resource, "UID changed or deletion in progress"))
			return
		}
		if err = compare(o, c.Container, c.Before); err != nil {
			t.Abandon(ctx)
			Fail(&t.Op, err)
			return
		}
	}
	api := k.client(t.Target, c.Resource.Kind)
	retryDeployment := !c.Created && c.Resource.Kind == "Deployment"
	for tries := 1; ; tries++ {
		before := o
		if retryDeployment {
			o = before.DeepCopy()
		}
		if err = k.prepareWrite(ctx, t, o); err != nil {
			t.Abandon(ctx)
			Fail(&t.Op, err)
			return
		}
		if c.Created {
			o, err = api.Create(ctx, o, metav1.CreateOptions{FieldManager: "agentcd"})
		} else {
			o, err = api.Update(ctx, o, metav1.UpdateOptions{FieldManager: "agentcd"})
		}
		// A Deployment status update can race our PUT. Retry only a definite
		// rejection of the same definition and marker. Re-run all routing
		// guards with the fresh object. A lost response goes to reconcile.
		if !retryDeployment || !apierrors.IsConflict(err) || tries >= 3 {
			break
		}
		latest, readErr := k.get(ctx, t.Target, c.Resource)
		if readErr != nil || latest.GetDeletionTimestamp() != nil || latest.GetUID() != before.GetUID() ||
			latest.GetResourceVersion() == before.GetResourceVersion() || latest.GetGeneration() != before.GetGeneration() ||
			token(latest) != token(before) || objectDigest(latest) != objectDigest(before) {
			break
		}
		o = latest
	}
	if err != nil {
		if definitive(err) {
			t.Abandon(ctx)
			Fail(&t.Op, err)
			return
		}
		k.reconcile(ctx, t)
		return
	}
	// Only a direct creation response can attest to the full definition at
	// creation. A later GET may already contain unrelated changes.
	if c.Created {
		c.CreatedDigest = objectDigest(o)
	}
	k.written(ctx, t, o)
}

func (k *Kubernetes) prepareWrite(ctx context.Context, t *Task, o *obj) error {
	c := t.Op.Change
	var err error
	if err = apply(o, c.Container, c.After); err != nil {
		return err
	}
	if err = k.checkRouting(ctx, t, c); err != nil {
		return err
	}
	if t.Expected != nil && (c.Resource.Kind == "Ingress" || c.Resource.Kind == "Service" || c.Resource.Kind == "HTTPRoute") {
		if t.Expected.Restore != nil {
			err = k.Verify(ctx, t.Expected)
		} else {
			err = k.verifyReadiness(ctx, t.Expected)
		}
		if err != nil {
			return err
		}
	}
	setMarker(o, t.Op.ID)
	return nil
}

func (k *Kubernetes) reconcile(ctx context.Context, t *Task) {
	c := t.Op.Change
	o, err := k.get(ctx, t.Target, c.Resource)
	if err != nil || c.Marker == "" || c.Marker != t.Op.ID || o.GetDeletionTimestamp() != nil || token(o) != c.Marker || (c.UID != "" && string(o.GetUID()) != c.UID) {
		Unknown(&t.Op, "cannot verify the original write by operation marker and UID")
		return
	}
	k.written(ctx, t, o)
}
func (k *Kubernetes) written(ctx context.Context, t *Task, o *obj) {
	c := t.Op.Change
	c.UID = string(o.GetUID())
	if token(o) != c.Marker || compare(o, c.Container, c.After) != nil {
		Unknown(&t.Op, "the observed fields or operation marker differ after write")
		return
	}
	var proof *v.ConfigProof
	if t.Release != nil && c.Resource.Kind == "ConfigMap" && c.Created && c.CreatedDigest != "" && t.Release.Candidate.ConfigMap == c.Resource.Name && o.Object["immutable"] == true && token(o) != "" {
		proof = &v.ConfigProof{RunID: t.Release.Candidate.RunID, Marker: c.Marker, Digest: configProofDigest(o), Created: o.GetCreationTimestamp().Time}
	}
	if _, err := binding(ctx, k.DB, t.Target, c, true, proof); err != nil {
		Unknown(&t.Op, "write observed, resource binding not confirmed")
		return
	}
	result := M{"uid": c.UID, "resourceVersion": o.GetResourceVersion(), "generation": o.GetGeneration(), "resource": c.Resource.String()}
	if c.Resource.Kind == "HTTPRoute" && t.Action.Traffic != nil {
		result["requestedPercent"] = *t.Action.Traffic.Percent
		result["gateway"] = t.Action.Traffic.Gateway
		result["headerOverride"] = t.Action.Traffic.Header != nil
	}
	if c.Resource.Kind == "Deployment" {
		result["replicas"] = integer(o, "spec", "replicas")
		result["available"] = integer(o, "status", "availableReplicas")
	}
	Succeed(&t.Op, result)
}
