// Package policy interprets admin-managed ReleasePolicy resources.
package policy

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"maps"
	"math"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/store"
	"agentcd/internal/workflow"
)

type (
	Grant struct {
		Job             *v.JobTemplate
		TrafficGate     *v.TrafficGate
		Version         string
		RequireEvidence bool
	}
	Access interface {
		Check(context.Context, string, v.Target, v.Action) (Grant, error)
	}
	Engine struct{ DB store.Store }
	strSet struct {
		any  bool
		one  string
		many map[string]struct{}
	}
	compiledRule struct {
		raw                                                    v.Rule
		namespaces, apps, actions, images, hosts, repo, deploy strSet
		resources                                              map[string]strSet
		jobs                                                   map[string]*v.JobTemplate
	}
	compiledDoc struct {
		raw     []byte
		version string
		rules   []compiledRule
		bySub   map[string][]int
		wild    []int
	}
	snapshot struct {
		one  *compiledDoc
		docs []*compiledDoc
		err  error
	}
	denyErr struct{ err error }
)

var (
	docCache sync.Map
	docCount atomic.Int32
)

func pick[T any](c bool, a, b T) T {
	if c {
		return a
	}
	return b
}
func as[T any](x any) (z T) { z, _ = x.(T); return z }
func makeSet(list []string) (s strSet) {
	if slices.Contains(list, "*") {
		return strSet{any: true}
	}
	if len(list) == 1 {
		return strSet{one: list[0]}
	}
	if len(list) > 1 {
		s.many = make(map[string]struct{}, len(list))
		for _, x := range list {
			s.many[x] = struct{}{}
		}
	}
	return s
}
func (s strSet) has(x string) bool {
	if s.any {
		return true
	}
	if s.many == nil {
		return s.one != "" && s.one == x
	}
	_, ok := s.many[x]
	return ok
}
func PinnedImage(image string) bool {
	repo, pin, ok := strings.Cut(image, "@sha256:")
	if !ok || len(repo) == 0 || len(pin) != 64 {
		return false
	}
	for i := range len(repo) {
		if c := repo[i]; !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || strings.IndexByte("./_:-", c) >= 0) {
			return false
		}
	}
	for i := range 64 {
		if c := pin[i]; !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
			return false
		}
	}
	return true
}
func compileDoc(row store.Record) (*compiledDoc, error) {
	key := [3]string{row.Name, row.UID, row.Version}
	if val, ok := docCache.Load(key); ok {
		if c := val.(*compiledDoc); bytes.Equal(c.raw, row.Spec) {
			return c, nil
		}
	}
	var spec v.Policy
	if err := row.Decode(&spec, nil); err != nil {
		return nil, err
	}
	doc := &compiledDoc{raw: bytes.Clone(row.Spec), version: row.Name + "@" + row.Version, rules: make([]compiledRule, len(spec.Rules)), bySub: map[string][]int{}}
	for i, r := range spec.Rules {
		cr := compiledRule{raw: r, namespaces: makeSet(r.Namespaces), apps: makeSet(r.Apps), actions: makeSet(r.Actions), images: makeSet(r.Images), hosts: makeSet(r.Hosts)}
		var repos []string
		for _, img := range r.Images {
			if base, ok := strings.CutSuffix(img, "@sha256:*"); ok {
				repos = append(repos, base)
			}
		}
		cr.repo = makeSet(repos)
		if len(r.Resources) > 0 {
			cr.resources = make(map[string]strSet, len(r.Resources))
			for k, vals := range r.Resources {
				cr.resources[k] = makeSet(vals)
			}
			cr.deploy = cr.resources["Deployment"]
		}
		if len(r.Jobs) > 0 {
			cr.jobs = make(map[string]*v.JobTemplate, len(r.Jobs))
			for ji := range r.Jobs {
				j := &r.Jobs[ji]
				_, dup := cr.jobs[j.Name]
				cr.jobs[j.Name] = pick[*v.JobTemplate](!dup && workflow.Name(j.Name) && workflow.Name(j.ServiceAccount) && PinnedImage(j.Image) && (j.Purpose == "check" || j.Purpose == "migration") &&
					strings.HasPrefix(j.Interpreter, "/") && strings.IndexByte(j.Interpreter, 0) < 0 && j.Script != "" && len(j.Script) <= 16<<10 &&
					strings.IndexByte(j.Script, 0) < 0 && (!j.Direct || j.BoundTarget != nil) && validEffect(*j), j, nil)
			}
		}
		doc.rules[i] = cr
		for _, sub := range r.Subjects {
			if sub == "*" {
				if len(doc.wild) == 0 || doc.wild[len(doc.wild)-1] != i {
					doc.wild = append(doc.wild, i)
				}
			} else if s := doc.bySub[sub]; len(s) == 0 || s[len(s)-1] != i {
				doc.bySub[sub] = append(s, i)
			}
		}
	}
	if docCount.Add(1) > 256 {
		docCache.Clear()
		docCount.Store(1)
	}
	docCache.Store(key, doc)
	return doc, nil
}
func compile(rows ...store.Record) (s snapshot) {
	if len(rows) == 1 {
		s.one, s.err = compileDoc(rows[0])
		return s
	}
	if len(rows) > 1 {
		s.docs = make([]*compiledDoc, 0, len(rows))
		for _, row := range rows {
			doc, err := compileDoc(row)
			if err != nil {
				s.err = err
				break
			}
			s.docs = append(s.docs, doc)
		}
	}
	return s
}
func loadSnap(ctx context.Context, p Access) (snapshot, bool, error) {
	switch x := p.(type) {
	case snapshot:
		return x, true, nil
	case Engine:
		rows, err := x.DB.List(ctx, store.Policies)
		if err != nil {
			return snapshot{}, false, err
		}
		return compile(rows...), true, nil
	case *Engine:
		if x != nil {
			return loadSnap(ctx, *x)
		}
	}
	return snapshot{}, false, nil
}
func (e Engine) Check(ctx context.Context, actor string, t v.Target, a v.Action) (Grant, error) {
	s, _, err := loadSnap(ctx, e)
	if err != nil {
		return Grant{}, err
	}
	return s.check(actor, t, &a)
}
func Snapshot(ctx context.Context, p Access) (Access, error) {
	if s, ok, err := loadSnap(ctx, p); err != nil || ok {
		return s, err
	}
	return p, nil
}
func Evaluate(records []store.Record, actor string, t v.Target, a v.Action) (Grant, error) {
	s := compile(records...)
	return s.check(actor, t, &a)
}
func (s snapshot) Check(_ context.Context, actor string, t v.Target, a v.Action) (Grant, error) {
	return s.check(actor, t, &a)
}
func (d *compiledDoc) eachRule(actor string, fn func(*compiledRule) bool) bool {
	exact, wild := d.bySub[actor], d.wild
	for i, j := 0, 0; i < len(exact) || j < len(wild); {
		var idx int
		if j >= len(wild) || i < len(exact) && exact[i] < wild[j] {
			idx, i = exact[i], i+1
		} else {
			idx, j = wild[j], j+1
			if i < len(exact) && exact[i] == idx {
				i++
			}
		}
		if fn(&d.rules[idx]) {
			return true
		}
	}
	return false
}
func (s *snapshot) eachRule(actor string, fn func(*compiledDoc, *compiledRule) bool) bool {
	if s.one != nil {
		return s.one.eachRule(actor, func(r *compiledRule) bool { return fn(s.one, r) })
	}
	for _, d := range s.docs {
		if d.eachRule(actor, func(r *compiledRule) bool { return fn(d, r) }) {
			return true
		}
	}
	return false
}
func (s *snapshot) check(actor string, t v.Target, a *v.Action) (grant Grant, err error) {
	if s.eachRule(actor, func(d *compiledDoc, r *compiledRule) bool {
		if g, ok := d.checkRule(r, t, a); ok {
			grant = g
			return true
		}
		return false
	}) {
		return grant, nil
	}
	return Grant{}, cmp.Or(s.err, error(v.Err(403, "FORBIDDEN", "no matching authorization for %s on %s", a.Type, t)))
}
func (d *compiledDoc) checkRule(r *compiledRule, t v.Target, a *v.Action) (Grant, bool) {
	if !r.namespaces.has(t.Namespace) || !r.apps.has(t.App) || !r.actions.has(a.Type) || !r.allows(a) {
		return Grant{}, false
	}
	g := Grant{Version: d.version}
	if a.Type == "job" {
		if g.Job = r.jobFor(t, a.Template); g.Job == nil {
			return Grant{}, false
		}
		g.RequireEvidence = JobEffect(*g.Job).Verification == "externalReceipt"
	}
	if r.raw.TrafficLimits != nil {
		g.TrafficGate = r.raw.TrafficLimits.Gate
	}
	return g, true
}
func (r *compiledRule) jobFor(t v.Target, name string) *v.JobTemplate {
	if j := r.jobs[name]; j != nil && (j.BoundTarget == nil || *j.BoundTarget == t) {
		return j
	}
	return nil
}
func (r *compiledRule) allows(a *v.Action) bool {
	if obj := a.Resource(); obj.Kind != "" && (obj.Kind == "Deployment" && !r.deploy.has(obj.Name) || obj.Kind != "Deployment" && !r.resources[obj.Kind].has(obj.Name)) {
		return false
	}
	if tr := a.Traffic; tr != nil {
		if l := r.raw.TrafficLimits; l != nil && (l.MaxPercent < 0 || l.MaxPercent > 100 || l.StableService == "" || l.CandidateService == "" || l.StableService == l.CandidateService ||
			l.Gate != nil && (l.Gate.AfterPercent < 0 || l.Gate.AfterPercent > l.MaxPercent) ||
			tr.Percent == nil && (tr.StableService != tr.CandidateService || tr.StableService != l.StableService && tr.StableService != l.CandidateService) ||
			tr.Percent != nil && (*tr.Percent < 0 || *tr.Percent > l.MaxPercent || tr.StableService != l.StableService || tr.CandidateService != l.CandidateService || tr.Header != nil && (l.Header == nil || *tr.Header != *l.Header))) {
			return false
		}
		if !r.resources["Gateway"].has(tr.Gateway) || !r.resources["Service"].has(tr.StableService) || !r.resources["Service"].has(tr.CandidateService) {
			return false
		}
	}
	if a.Image != "" && !r.images.has(a.Image) {
		if repo, _, _ := strings.Cut(a.Image, "@"); !PinnedImage(a.Image) || !r.repo.has(repo) {
			return false
		}
	}
	return (a.Replicas == nil || *a.Replicas >= 0 && r.raw.MaxReplicas > 0 && *a.Replicas <= r.raw.MaxReplicas) &&
		(a.Host == "" || r.hosts.has(a.Host)) && (a.ConfigMap == "" || r.resources["ConfigMap"].has(a.ConfigMap)) &&
		(a.Secret == "" || r.resources["Secret"].has(a.Secret)) && (a.Service == "" || r.resources["Service"].has(a.Service))
}
func CheckPlan(ctx context.Context, p Access, actor string, t v.Target, plan v.Plan) error {
	snap, useSnap, err := loadSnap(ctx, p)
	if err != nil {
		return err
	}
	var fast *compiledDoc
	var idx []int
	if useSnap && snap.one != nil && snap.err == nil && len(snap.one.wild) == 0 {
		fast, idx = snap.one, snap.one.bySub[actor]
	}
	allow := func(a *v.Action) error {
		if fast != nil {
			for _, i := range idx {
				if _, ok := fast.checkRule(&fast.rules[i], t, a); ok {
					return nil
				}
			}
			return v.Err(403, "FORBIDDEN", "no matching authorization for %s on %s", a.Type, t)
		}
		if useSnap {
			_, err := snap.check(actor, t, a)
			return err
		}
		_, err := p.Check(ctx, actor, t, *a)
		return err
	}
	if plan.Protect != nil {
		if err = allow(&v.Action{Type: "endpoints", Name: plan.Protect.Service}); err != nil {
			return err
		}
	}
	drain, rb := v.Action{Type: "drain"}, v.Action{Type: "rollback"}
	for i := range plan.Steps {
		s := &plan.Steps[i]
		if err = allow(&s.Action); err == nil && s.Action.DrainSeconds > 0 {
			err = allow(&drain)
		}
		if err == nil && s.OnFailure == "rollback" {
			err = allow(&rb)
		}
		if err != nil {
			return err
		}
	}
	return nil
}
func Describe(p Access, actor string, t v.Target) ([]map[string]any, error) {
	out := []map[string]any{}
	if s, _ := p.(snapshot); s.err != nil {
		return nil, s.err
	} else {
		s.eachRule(actor, func(_ *compiledDoc, cr *compiledRule) bool {
			if cr.namespaces.has(t.Namespace) && cr.apps.has(t.App) {
				r, jobs := cr.raw, []map[string]any{}
				if cr.actions.has("job") {
					for _, j := range r.Jobs {
						if cr.jobFor(t, j.Name) != nil {
							e := JobEffect(j)
							jobs = append(jobs, map[string]any{"name": j.Name, "purpose": j.Purpose, "requireEvidence": e.Verification == "externalReceipt", "effect": e})
						}
					}
				}
				out = append(out, map[string]any{"jobTemplates": jobs, "actions": r.Actions, "resources": r.Resources, "images": r.Images, "hosts": r.Hosts, "maxReplicas": r.MaxReplicas, "trafficLimits": r.TrafficLimits})
			}
			return false
		})
	}
	return out, nil
}
func DiscoveryGrants(ctx context.Context, p Access, who string) (map[string]bool, error) {
	s, ok, err := loadSnap(ctx, p)
	if err != nil || !ok || s.err != nil {
		return nil, cmp.Or(err, s.err)
	}
	var reads, rules []*compiledRule
	s.eachRule(who, func(_ *compiledDoc, cr *compiledRule) bool {
		if len(cr.raw.Apps) > 0 && len(cr.raw.Namespaces) > 0 {
			rules = append(rules, cr)
			if cr.actions.has("read") {
				reads = append(reads, cr)
			}
		}
		return false
	})
	shared := func(a []string, b strSet) bool { return slices.Contains(a, "*") || slices.ContainsFunc(a, b.has) }
	out := map[string]bool{}
	for _, r := range rules {
		if slices.ContainsFunc(reads, func(rd *compiledRule) bool {
			return shared(r.raw.Namespaces, rd.namespaces) && shared(r.raw.Apps, rd.apps)
		}) {
			for _, a := range r.raw.Actions {
				out[a] = true
			}
		}
	}
	return out, nil
}
func JobEffect(j v.JobTemplate) (x v.JobEffect) {
	if j.Effect != nil {
		x = *j.Effect
	}
	x.Type = cmp.Or(x.Type, pick(j.Purpose == "migration", "database", pick(j.Direct, "cluster", "none")))
	x.Reversibility = cmp.Or(x.Reversibility, pick(x.Type == "none", "notApplicable", "irreversible"))
	x.Verification = cmp.Or(x.Verification, pick(j.RequireEvidence || j.Direct || j.Purpose == "migration" || x.Type != "none", "externalReceipt", "jobExit"))
	return x
}
func validEffect(j v.JobTemplate) bool {
	x := JobEffect(j)
	if len(x.Instructions) > 256 || strings.ContainsAny(x.Instructions, "\x00\r\n") ||
		x.Verification != "externalReceipt" && (x.Verification != "jobExit" || j.RequireEvidence || j.Direct || j.Purpose == "migration" || x.Type != "none") {
		return false
	}
	if x.Type == "none" {
		return !j.Direct && j.Purpose != "migration" && x.Reversibility == "notApplicable"
	}
	return slices.Contains([]string{"cluster", "database", "external"}, x.Type) && (x.Reversibility == "compensatable" || x.Reversibility == "irreversible")
}
func TemplateRisks(ctx context.Context, p Access, who string, t v.Target) (risks []v.TemplateRisk, err error) {
	s, ok := p.(snapshot)
	if !ok || s.err != nil {
		return nil, s.err
	}
	names := map[string]bool{}
	s.eachRule(who, func(_ *compiledDoc, cr *compiledRule) bool {
		if cr.namespaces.has(t.Namespace) && cr.apps.has(t.App) && cr.actions.has("job") {
			for _, j := range cr.raw.Jobs {
				if cr.jobFor(t, j.Name) != nil {
					names[j.Name] = true
				}
			}
		}
		return false
	})
	for _, name := range slices.Sorted(maps.Keys(names)) {
		g, gerr := s.check(who, t, &v.Action{Type: "job", Template: name})
		if gerr != nil {
			return nil, gerr
		}
		if g.Job != nil {
			if x := JobEffect(*g.Job); x.Type != "none" {
				risks = append(risks, v.TemplateRisk{Template: name, Effect: x})
			}
		}
	}
	return risks, nil
}
func exactInt(x any) (int, bool) {
	switch n := x.(type) {
	case float64:
		return int(n), !math.IsNaN(n) && !math.IsInf(n, 0) && math.Trunc(n) == n && n >= 0 && n <= math.MaxInt32
	case json.Number:
		i, err := n.Int64()
		return int(i), err == nil && i >= 0 && i <= math.MaxInt32
	}
	if rv := reflect.ValueOf(x); rv.CanInt() {
		i := rv.Int()
		return int(i), i >= 0 && i <= math.MaxInt32
	} else if rv.CanUint() {
		u := rv.Uint()
		return int(u), u <= math.MaxInt32
	}
	return 0, false
}
func CheckRestore(ctx context.Context, p Access, actor string, t v.Target, c *v.Change) (err error) {
	defer func() {
		if r := recover(); r != nil {
			if d, ok := r.(denyErr); ok {
				err = d.err
			} else {
				panic(r)
			}
		}
	}()
	if p, err = Snapshot(ctx, p); err != nil {
		return err
	}
	check := func(a v.Action) {
		if _, e := p.Check(ctx, actor, t, a); e != nil {
			panic(denyErr{e})
		}
	}
	require := func(ok bool, msg string) {
		if !ok {
			panic(denyErr{v.Err(403, "FORBIDDEN", "%s", msg)})
		}
	}
	res, fields := c.Resource, pick(c.Created, c.After, c.Before)
	if c.Created && res.Kind != "ConfigMap" {
		check(v.Action{Type: "rollbackCreated"})
	}
	action := v.Action{Name: res.Name}
	switch res.Kind {
	case "Deployment":
		action.Type = "observe"
		if c.Created {
			check(v.Action{Type: "deploy", Name: res.Name})
			_, realPolicy := p.(snapshot)
			require(len(fields) == 0 && !realPolicy || as[string](fields["image"]) != "" && fields["replicas"] != nil && (fields["track"] != nil || fields["application"] != nil || fields["containerPort"] != nil), "incomplete created deployment fields")
		}
		for _, g := range [][2]string{{"deploy", "track application containerPort"}, {"configure", "envFrom"}, {"restart", "restart"}} {
			if slices.ContainsFunc(strings.Fields(g[1]), func(k string) bool { _, ok := fields[k]; return ok }) {
				check(v.Action{Type: g[0], Name: res.Name})
			}
		}
		if raw, ok := fields["image"]; ok {
			img := as[string](raw)
			require(img != "", "invalid deployment image reference")
			check(v.Action{Type: "image", Name: res.Name, Image: img})
		}
		if rep, ok := fields["replicas"]; ok {
			count, ok := exactInt(pick[any](rep == nil, 1, rep))
			require(ok, "invalid deployment replica count")
			check(v.Action{Type: "scale", Name: res.Name, Replicas: &count})
		}
		if raw, ok := fields["envFrom"]; ok && raw != nil {
			refs, ok := raw.([]any)
			require(ok, "invalid deployment envFrom")
			for _, entry := range refs {
				m := as[map[string]any](entry)
				check(v.Action{Type: "configure", Name: res.Name, Secret: as[string](as[map[string]any](m["secretRef"])["name"]), ConfigMap: as[string](as[map[string]any](m["configMapRef"])["name"])})
			}
		}
	case "Service", "ConfigMap":
		action.Type = pick(res.Kind == "Service", "service", "config")
	case "HTTPRoute":
		action.Type = "traffic"
		host, parents, rules := as[[]any](fields["hostnames"]), as[[]any](fields["parentRefs"]), as[[]any](fields["rules"])
		require(len(host) == 1 && len(parents) == 1 && len(rules) > 0, "missing route parent, host or rules")
		gw, h := as[string](as[map[string]any](parents[0])["name"]), as[string](host[0])
		require(h != "" && gw != "", "invalid route restore references")
		action.Host = h
		for _, raw := range rules {
			refs := as[[]any](as[map[string]any](raw)["backendRefs"])
			require(len(refs) > 0, "missing route backend")
			for _, entry := range refs {
				svc := as[string](as[map[string]any](entry)["name"])
				require(svc != "", "invalid route backend")
				action.Traffic = &v.Traffic{Gateway: gw, StableService: svc, CandidateService: svc}
				check(action)
			}
		}
		return nil
	case "Ingress":
		action.Type, action.Host, action.Service = "ingress", as[string](fields["host"]), as[string](fields["service"])
		require(action.Host != "" && action.Service != "", "missing ingress host or service")
	default:
		require(false, "unknown restore resource")
	}
	check(action)
	return nil
}
