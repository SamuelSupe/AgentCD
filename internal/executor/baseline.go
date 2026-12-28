package executor

import (
	"context"

	v "agentcd/api/v1alpha1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
)

func (x *projection) references(r v.Resource) bool {
	p := x.report.Plan
	if p.Protect != nil && r.Kind == "Service" && p.Protect.Service == r.Name {
		return true
	}
	for _, step := range p.Steps {
		if referencesObject(step.Action, r) {
			return true
		}
	}
	return false
}

func referencesObject(a v.Action, r v.Resource) bool {
	if a.Resource() == r {
		return true
	}
	switch r.Kind {
	case "ConfigMap":
		return a.ConfigMap == r.Name
	case "Service":
		return a.Service == r.Name || a.Traffic != nil && (a.Traffic.StableService == r.Name || a.Traffic.CandidateService == r.Name)
	case "Gateway":
		return a.Traffic != nil && a.Traffic.Gateway == r.Name
	}
	return false
}

func baseline(r v.Resource, o *obj) v.Baseline {
	b := v.Baseline{Resource: r}
	if o != nil {
		b.UID = string(o.GetUID())
		// Ignore status, timestamps and bookkeeping annotations. Controller
		// reconciliation alone must not invalidate a preview.
		b.Digest = v.Digest([]any{o.Object["spec"], o.Object["data"], o.Object["binaryData"], o.Object["immutable"], o.GetLabels()[appLabel]})
	}
	return b
}

// After a successful write CheckPreimage and rollback records own the new
// preimage. A second traffic stage must not compare against stage zero.
func PendingBaselines(r *v.Run) []v.Baseline {
	if r.Restore != nil || len(r.Baselines) == 0 {
		return nil
	}
	written := map[v.Resource]bool{}
	for key := range managedFields(r) {
		written[key.resource] = true
	}
	var pending []v.Baseline
	for _, b := range r.Baselines {
		if !written[b.Resource] {
			pending = append(pending, b)
		}
	}
	return pending
}

func (k *Kubernetes) checkBaseline(ctx context.Context, t *Task) error {
	for _, b := range t.Baselines {
		r := b.Resource
		protected := t.Protect != nil && r.Kind == "Service" && r.Name == t.Protect.Service
		if !protected && !referencesObject(t.Action, r) {
			continue
		}
		o, err := k.get(ctx, t.Target, r)
		if apierrors.IsNotFound(err) {
			if b.UID != "" {
				return drift(r, "previewed resource disappeared")
			}
			continue
		}
		if err != nil {
			return err
		}
		if o.GetDeletionTimestamp() != nil || baseline(r, o) != b {
			return drift(r, "resource changed since preview")
		}
	}
	return nil
}
