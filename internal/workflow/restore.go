package workflow

import (
	"slices"

	v "agentcd/api/v1alpha1"
)

// RestoreOrder includes completed manual changes and respects resource dependencies.
func RestoreOrder(r *v.Run) []string {
	var ops []*v.Operation
	for i := range r.Steps {
		a := &r.Steps[i]
		if a.UndoOf != "" {
			continue
		}
		ops = append(ops, &a.Operation)
	}
	slices.Reverse(ops)
	created, candidate := map[string]bool{}, map[string]bool{}
	for _, op := range ops {
		if op.State != v.Succeeded || op.Change == nil || op.Change.Resource.Kind != "Deployment" {
			continue
		}
		if op.Change.Created {
			created[op.Change.UID] = true
		}
		if r.Plan.Protect != nil && op.Type == "deploy" {
			candidate[op.Change.UID] = true
		}
	}
	var result []string
	restoreWorkloads := func(afterSwitch bool) {
		checked := map[string]bool{}
		var ready []string
		for _, op := range ops {
			c := op.Change
			if op.State != v.Succeeded || c == nil || c.Resource.Kind != "Deployment" || c.Created || candidate[c.UID] != afterSwitch {
				continue
			}
			result = append(result, op.ID)
			if !created[c.UID] && !checked[c.UID] {
				checked[c.UID] = true
				ready = append(ready, "ready:"+op.ID)
			}
		}
		result = append(result, ready...)
	}
	// Restore a canary in one hop to the original split. Intermediate
	// percentages are observations, not desired states during rollback.
	routed := map[string]bool{}
	// During canary promotion the public Service may already select the
	// candidate. Restore its old selector before waiting for stable traffic.
	var promoted string
	if r.Release != nil && r.Release.Strategy == "canary" {
		if a := Latest(r, "promote"); a != nil && a.State == v.Succeeded && a.Change != nil && !a.Change.Created {
			promoted = a.ID
			result = append(result, promoted, "endpoints:"+promoted)
		}
	}
	for _, kind := range []string{"ConfigMap", "Deployment", "HTTPRoute", "Service", "Ingress"} {
		if kind == "Deployment" {
			restoreWorkloads(false)
			continue
		}
		for _, op := range ops {
			if op.ID != promoted && op.State == v.Succeeded && op.Change != nil && op.Change.Resource.Kind == kind && (!op.Change.Created || kind == "ConfigMap") {
				if kind == "HTTPRoute" {
					if routed[op.Change.UID] {
						continue
					}
					routed[op.Change.UID] = true
				}
				result = append(result, op.ID)
				if op.Change.Drain != nil {
					result = append(result, "drain:"+op.ID)
				}
			}
		}
	}
	restoreWorkloads(true)
	// Remove newly introduced traffic paths before retiring their backends.
	for _, kind := range []string{"HTTPRoute", "Ingress", "Service", "Deployment"} {
		for _, op := range ops {
			if op.State == v.Succeeded && op.Change != nil && op.Change.Created && op.Change.Resource.Kind == kind {
				result = append(result, op.ID)
			}
		}
	}
	return result
}

// RouteUndo combines only a contiguous sequence of writes to one route UID.
// A creation is retired separately, after the original definition is restored.
func RouteUndo(r *v.Run, op *v.Operation) (*v.Change, error) {
	if op == nil || op.Change == nil {
		return nil, Invalid("missing route change")
	}
	undo := *op.Change
	if undo.Resource.Kind != "HTTPRoute" || undo.Created {
		return &undo, nil
	}
	var first, last *v.Change
	for i := range r.Steps {
		a := &r.Steps[i]
		c := a.Change
		if a.UndoOf != "" || c == nil || a.State != v.Succeeded || c.Resource != undo.Resource || c.UID != undo.UID {
			continue
		}
		if last != nil && v.Digest(last.After) != v.Digest(c.Before) {
			return nil, v.Err(409, "RESOURCE_DRIFT", "non-contiguous HTTPRoute history")
		}
		if !c.Created && first == nil {
			first = c
		}
		last = c
		if a.ID == op.ID {
			break
		}
	}
	if first == nil {
		return nil, Invalid("unknown route preimage")
	}
	undo.Before = first.Before
	return &undo, nil
}
