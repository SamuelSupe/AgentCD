package executor

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/store"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
)

type projection struct {
	k         *Kubernetes
	report    *v.Preview
	live      map[v.Resource]*obj
	bindings  map[v.Resource]v.BindingState
	conflicts map[v.Resource]bool
	services  []string
}

func (k *Kubernetes) Preview(ctx context.Context, p *v.Preview) error {
	x := projection{k: k, report: p, live: map[v.Resource]*obj{}, bindings: map[v.Resource]v.BindingState{}, conflicts: map[v.Resource]bool{}}
	services := map[string]bool{}
	err := store.Walk(ctx, k.DB, store.Bindings, func(row store.Record) error {
		var b v.Binding
		var s v.BindingState
		if err := row.Decode(&b, &s); err != nil {
			return err
		}
		if b.Target.Namespace != p.Target.Namespace {
			return nil
		}
		if b.Target != p.Target {
			x.conflicts[b.Resource] = true
			return nil
		}
		x.bindings[b.Resource] = s
		if b.Resource.Kind == "Service" && s.UID != "" {
			services[b.Resource.Name] = true
		}
		return nil
	})
	if err != nil {
		return err
	}
	if guard := p.Plan.Protect; guard != nil {
		services[guard.Service] = true
		r := v.Resource{Kind: "Service", Name: guard.Service}
		svc, err := x.load(ctx, r)
		if err == nil && svc == nil {
			err = v.Err(409, "MISSING_BASELINE", "protected Service %s must already exist", r.Name)
		}
		if err == nil {
			err = k.readyService(ctx, p.Target, svc, guard.MinReady)
		}
		if err != nil {
			if err = x.block("", err); err != nil {
				return err
			}
		}
	}
	x.services = slices.Sorted(maps.Keys(services))
	for i, s := range p.Plan.Steps {
		if err = x.step(ctx, s, &p.Impacts[i]); err != nil {
			if err = x.block(s.ID, err); err != nil {
				return err
			}
		}
	}
	return nil
}

func (x *projection) block(id string, err error) error {
	var f *v.Error
	switch {
	case errors.As(err, &f) && f.Status < 500:
		x.report.Add(id, "block", f.Code, f.Message)
	case apierrors.IsNotFound(err):
		x.report.Add(id, "block", "NOT_FOUND", "resource not found")
	case apierrors.IsForbidden(err):
		x.report.Add(id, "block", "FORBIDDEN", "Kubernetes denied access to the referenced resource")
	default:
		return err
	}
	return nil
}
func (x *projection) load(ctx context.Context, r v.Resource) (*obj, error) {
	if o, ok := x.live[r]; ok {
		return o, nil
	}
	if x.conflicts[r] {
		return nil, v.Err(409, "OWNERSHIP_CONFLICT", "%s is bound to another application", r)
	}
	o, err := x.k.get(ctx, x.report.Target, r)
	if err != nil && !apierrors.IsNotFound(err) {
		return nil, err
	}
	if apierrors.IsNotFound(err) {
		o = nil
	}
	s := x.bindings[r]
	if s.UID != "" && (o == nil || string(o.GetUID()) != s.UID) || o != nil && s.RetiredUID != "" {
		return nil, drift(r, "resource was removed or replaced")
	}
	if x.references(r) {
		x.report.Baselines = append(x.report.Baselines, baseline(r, o))
	}
	x.live[r] = o
	return o, nil
}

func (x *projection) step(ctx context.Context, s v.Step, im *v.Impact) error {
	a := s.Action
	r := a.Resource()
	p := x.report
	if r.Kind == "" {
		return nil
	}
	if a.ConfigMap != "" {
		ref := v.Resource{Kind: "ConfigMap", Name: a.ConfigMap}
		cfg, err := x.load(ctx, ref)
		if err != nil {
			return err
		}
		if cfg == nil {
			return v.Err(409, "MISSING_CONFIG", "%s must exist before the workload references it", ref)
		}
		im.ConfigDigest = v.Digest(cfg.Object["data"])
	}
	if a.Traffic != nil {
		if _, err := x.load(ctx, v.Resource{Kind: "Gateway", Name: a.Traffic.Gateway}); err != nil {
			return err
		}
		if err := x.k.gatewayReady(ctx, p.Target, a.Traffic.Gateway); err != nil {
			return err
		}
	}
	o, err := x.load(ctx, r)
	if err != nil {
		return err
	}
	if p.Release != nil && !a.ReadOnly() && o != nil && token(o) != "<preview>" {
		if err = x.k.owned(ctx, p.Target, r, o); err != nil {
			return err
		}
	}
	if a.ReadOnly() {
		if o == nil {
			return v.Err(404, "NOT_FOUND", "%s is not present at this step", r)
		}
		im.UID = string(o.GetUID())
		return nil
	}
	task := &Task{Target: p.Target, Release: p.Release, Action: a, Op: v.Operation{ID: "<operation-id>"}}
	live := o
	missing := o == nil
	if missing {
		o, err = x.k.newObject(ctx, task)
		if err != nil {
			return err
		}
	}
	c, err := propose(task, r, o, missing)
	if err != nil {
		return err
	}
	if err := x.impact(ctx, s, im, live, c); err != nil {
		return err
	}
	if !c.Created {
		o = o.DeepCopy()
	}
	if err = apply(o, c.Container, c.After); err != nil {
		return err
	}
	setMarker(o, "<preview>")
	x.live[r] = o
	return nil
}

func (x *projection) impact(ctx context.Context, s v.Step, im *v.Impact, live *obj, c *v.Change) error {
	a, r, p := s.Action, c.Resource, x.report
	im.Effect = "update"
	im.Recovery = "restoreFields"
	im.Before = c.Before
	im.After = c.After
	im.UID = c.UID
	if c.Created {
		im.Effect = "create"
		im.Recovery = "removeIfUnchanged"
		if r.Kind == "ConfigMap" {
			im.Recovery = "retained"
		}
	}
	switch r.Kind {
	case "Deployment":
		return x.workload(ctx, s, im, live)
	case "Service":
		im.AffectedServices = []string{r.Name}
		if !slices.Contains(x.services, r.Name) {
			x.services = append(x.services, r.Name)
			slices.Sort(x.services)
		}
	case "Ingress":
		im.AffectedServices = []string{a.Service}
		if old, _ := c.Before["service"].(string); old != "" && old != a.Service {
			im.AffectedServices = append(im.AffectedServices, old)
		}
		if c.Before != nil && (a.Host != c.Before["host"] || a.Path != c.Before["path"]) {
			p.Add(s.ID, "warning", "ENTRYPOINT_CHANGED", "existing clients may lose access to the previous host or path")
		}
	case "HTTPRoute":
		return x.route(ctx, a, im, live, c)
	}
	return nil
}

func (x *projection) route(ctx context.Context, a v.Action, im *v.Impact, o *obj, c *v.Change) error {
	p := x.report
	tr := a.Traffic
	im.AffectedServices = []string{tr.StableService, tr.CandidateService}
	if p.Plan.Protect != nil {
		if c.Created {
			return v.Err(409, "MISSING_BASELINE", "establish the stable HTTPRoute before a protected canary")
		}
		// Only the first route action is compared with the live stable baseline.
		if token(o) != "<preview>" {
			stable := 0
			baseline := *tr
			baseline.Header = nil
			baseline.Percent = &stable
			initialAction := a
			initialAction.Traffic = &baseline
			want, err := routePatch(nil, initialAction, true)
			if err != nil {
				return err
			}
			if !routeAccepted(o) || !sameBaseline(c.Before, want) {
				return v.Err(409, "UNSAFE_BASELINE", "expected an accepted stable-only HTTPRoute")
			}
		}
	}
	for _, name := range im.AffectedServices {
		if name == tr.CandidateService && *tr.Percent == 0 && tr.Header == nil {
			continue
		}
		svc, err := x.load(ctx, v.Resource{Kind: "Service", Name: name})
		if err != nil {
			return err
		}
		if svc == nil {
			return v.Err(409, "MISSING_BACKEND", "Service %s must exist before switching", name)
		}
		if err = x.k.serviceBackend(ctx, svc, p.Target, a.Port); err != nil {
			return err
		}
	}
	return nil
}

func sameBaseline(got, want v.Patch) bool {
	if v.Digest(got) == v.Digest(want) {
		return true
	}
	// A sole backend has the entire share regardless of its positive weight.
	m := canonical(got).(M)
	rule, err := one(m, "rules")
	if err != nil {
		return false
	}
	ref, err := one(rule, "backendRefs")
	if err != nil || valueInt(ref["weight"]) < 1 {
		return false
	}
	ref["weight"] = int64(100)
	return v.Digest(m) == v.Digest(want)
}
func (x *projection) workload(ctx context.Context, s v.Step, im *v.Impact, dep *obj) error {
	p := x.report
	for _, name := range x.services {
		svc, err := x.load(ctx, v.Resource{Kind: "Service", Name: name})
		if err != nil {
			return err
		}
		if svc == nil {
			continue
		}
		sel, _ := field(svc, "spec", "selector").(M)
		if sel[appLabel] != p.Target.App || sel[trackLabel] == nil {
			continue
		}
		current := ""
		if dep != nil {
			current = textAt(dep, "spec", "template", "metadata", "labels", trackLabel)
		}
		if current != sel[trackLabel] && im.After["track"] != sel[trackLabel] {
			continue
		}
		im.AffectedServices = append(im.AffectedServices, name)
		minReady := 1
		severity := "warning"
		if guard := p.Plan.Protect; guard != nil && guard.Service == name {
			minReady = guard.MinReady
			severity = "block"
		}
		if dep != nil && threatens(sel, dep, im.After, minReady) {
			p.Add(s.ID, severity, "AVAILABILITY_RISK", fmt.Sprintf("%s may lose its serving backends before Service/%s switches. Keep the serving Deployment and create a separate candidate", im.Resource, name))
		} else if im.After["track"] == sel[trackLabel] && severity == "block" && s.Action.Type == "deploy" {
			p.Add(s.ID, severity, "TRACK_ALREADY_LIVE", "candidate track already receives requests from "+name)
		} else if current == sel[trackLabel] && s.Action.Type != "scale" {
			p.Add(s.ID, "warning", "LIVE_ROLLOUT", "the workload currently serves "+name+". Verify continuous traffic during replacement")
		}
	}
	return nil
}
