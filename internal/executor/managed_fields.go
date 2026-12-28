package executor

import (
	"context"
	"slices"
	"strings"

	v "agentcd/api/v1alpha1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
)

func drift(r v.Resource, why string) error { return v.Err(409, "RESOURCE_DRIFT", "%s: %s", r, why) }

func compare(o *obj, container string, expected v.Patch) error {
	got, err := values(o, container, expected)
	if err != nil {
		return err
	}
	changed := differentFields(expected, got)
	if len(changed) > 0 {
		return drift(v.Resource{Kind: o.GetKind(), Name: o.GetName()}, "different managed fields: "+strings.Join(changed, ", "))
	}
	return nil
}

func differentFields(expected, got v.Patch) []string {
	var changed []string
	for key, want := range expected {
		if v.Digest(want) != v.Digest(got[key]) {
			changed = append(changed, key)
		}
	}
	slices.Sort(changed)
	return changed
}

type snapshot struct {
	uid     string
	values  v.Patch
	removed bool
}
type managedKey struct {
	resource  v.Resource
	container string
}

func fieldKey(c *v.Change, name string) managedKey {
	idx := managedKey{resource: c.Resource}
	if name == "image" || name == "envFrom" || name == "containerPort" {
		idx.container = c.Container
	}
	return idx
}

// Compare each field with its last successful write, allowing unrelated changes.
func managedFields(r *v.Run) map[managedKey]snapshot {
	last := map[managedKey]snapshot{}
	for i := range r.Steps {
		op := &r.Steps[i].Operation
		if op.State != v.Succeeded || op.Change == nil {
			continue
		}
		c := op.Change
		if c.Remove {
			for idx := range last {
				if idx.resource == c.Resource {
					delete(last, idx)
				}
			}
			last[managedKey{resource: c.Resource}] = snapshot{uid: c.UID, removed: true}
			continue
		}
		if c.Created {
			delete(last, managedKey{resource: c.Resource})
		}
		for name, value := range c.After {
			idx := fieldKey(c, name)
			item := last[idx]
			if item.values == nil {
				item.values = v.Patch{}
			}
			item.uid = c.UID
			item.values[name] = value
			last[idx] = item
		}
	}
	return last
}

// CheckPreimage prevents a later automatic step from silently overwriting
// changes by another controller between two writes in the same release.
func CheckPreimage(r *v.Run, c *v.Change) error {
	if c == nil || c.Created {
		return nil
	}
	last := managedFields(r)
	for name, current := range c.Before {
		expected, ok := last[fieldKey(c, name)]
		if !ok {
			continue
		}
		if expected.uid != c.UID {
			return drift(c.Resource, "UID changed between steps")
		}
		if previous, found := expected.values[name]; found && v.Digest(previous) != v.Digest(current) {
			return drift(c.Resource, "changed between steps: "+name)
		}
	}
	return nil
}

func verifyFields(o *obj, idx managedKey, s snapshot) error {
	if s.removed {
		return drift(idx.resource, "object present after removal")
	}
	if o.GetDeletionTimestamp() != nil {
		return drift(idx.resource, "deletion in progress")
	}
	if string(o.GetUID()) != s.uid {
		return drift(idx.resource, "UID changed")
	}
	return compare(o, idx.container, s.values)
}

func (k *Kubernetes) Verify(ctx context.Context, r *v.Run) error {
	view := workloadView{Kubernetes: k}
	return view.Verify(ctx, r)
}

func (k *workloadView) Verify(ctx context.Context, r *v.Run) error {
	ready := map[string]bool{}
	if r.Restore != nil && r.Restore.State == v.Running {
		for _, a := range r.Steps {
			if a.State == v.Succeeded && strings.HasPrefix(a.UndoOf, "ready:") {
				if uid, ok := a.Result["uid"].(string); ok && uid != "" {
					ready[uid] = true
				}
			}
		}
	}
	for idx, s := range managedFields(r) {
		o, err := k.get(ctx, r.Target, idx.resource)
		if err != nil {
			if apierrors.IsNotFound(err) {
				if s.removed {
					continue
				}
				return drift(idx.resource, "object missing")
			}
			return err
		}
		if err = verifyFields(o, idx, s); err != nil {
			return err
		}
		if ready[s.uid] && deploymentFacts(o)["ready"] != true {
			return drift(idx.resource, "restored workload is no longer ready")
		}
	}
	return nil
}
