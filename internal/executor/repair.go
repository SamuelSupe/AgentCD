package executor

import (
	"context"
	"slices"

	v "agentcd/api/v1alpha1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// RepairStable converges one object at a time. Every attempt observes the
// latest UIDs and original diff and writes with resourceVersion. An ambiguous
// response is resolved by observing again, never by replaying a stale write.
func (k *Kubernetes) RepairStable(ctx context.Context, app v.Application, ref v.VersionRef, preview v.Inspection, marker string, beforeWrite func() error) (*v.Inspection, error) {
	x, err := k.observeStable(ctx, app, ref)
	if err != nil {
		return nil, err
	}
	for _, diff := range x.Differences {
		if !diff.HealthOnly && (!diff.Repairable || !slices.Contains(preview.Differences, diff)) {
			return nil, v.Err(409, "PREVIEW_STALE", "drift changed during repair")
		}
	}
	if len(x.changes) == 0 {
		if x.Status != "Healthy" {
			return nil, nil
		}
		if err = k.CheckStable(ctx, app, ref); err != nil {
			return nil, err
		}
		return &x.Inspection, nil
	}
	c := x.changes[0]
	if c.action.Type != "deploy" && !x.ready {
		return nil, nil
	}
	switch c.action.Type {
	case "service":
		sel := M{appLabel: app.Target.App, trackLabel: ref.Slot.Track}
		pods, err := k.podsForSelector(ctx, app.Target, sel, string(x.deployment.GetUID()))
		if err != nil {
			return nil, err
		}
		if len(pods) < app.MinReady {
			return nil, nil
		}
	case "traffic":
		if !x.serving || !x.gateway {
			return nil, nil
		}
	}
	if marker == "" || token(c.live) == marker {
		return nil, v.Err(409, "REPAIR_CONFLICT", "the resource drifted again after a repair attempt")
	}
	obj := c.live.DeepCopy()
	if err = apply(obj, c.action.Container, c.patch); err != nil {
		return nil, err
	}
	if obj.GetResourceVersion() == "" || obj.GetUID() == "" {
		return nil, drift(c.action.Resource(), "unversioned object")
	}
	if err = beforeWrite(); err != nil {
		return nil, err
	}
	setMarker(obj, marker)
	_, err = k.client(app.Target, c.action.Resource().Kind).Update(ctx, obj, metav1.UpdateOptions{FieldManager: "agentcd"})
	if err != nil && definitive(err) && !apierrors.IsConflict(err) {
		return nil, v.Err(409, "REPAIR_REJECTED", "Kubernetes rejected the stable correction")
	}
	// A conflict, timeout, or successful update always requires observation.
	return nil, nil
}
