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
	M     = map[string]any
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
		all bool
		one string
		set map[string]bool
	}
	compiledRule struct {
		raw                                             v.Rule
		ns, app, act, img, host, repo, dep, svc, rt, gw strSet
		res                                             map[string]strSet
		jobs                                            map[string]*v.JobTemplate
	}
	compiledDoc struct {
		name, uid, ver, version string
		raw                     []byte
		rules                   []compiledRule
		bySub                   map[string][]int
		wild                    []int
	}
	snapshot struct {
		one  *compiledDoc
		docs []*compiledDoc
		err  error
	}
	denyErr struct{ err error }
)

var (
	lastDoc  atomic.Pointer[compiledDoc]
	docCache sync.Map
	docCount atomic.Int32
	drainAct = v.Action{Type: "drain"}
	rbAct    = v.Action{Type: "rollback"}
)

func pick[T any](c bool, a, b T) T {
	if c {
		return a
	}
	return b
}
func as[T any](x any) (z T)       { z, _ = x.(T); return z }
func mStr(m any, k string) string { return as[string](as[M](m)[k]) }
func forbid(a string, t v.Target) error {
	return v.Err(403, "FORBIDDEN", "no matching authorization for %s on %s", a, t)
}
func (s strSet) has(x string) bool {
	return s.all || x != "" && s.one == x || len(s.set) > 0 && s.set[x]
}
func makeSet(l []string) strSet {
	if slices.Contains(l, "*") {
		return strSet{all: true}
	}
	if len(l) <= 1 {
		return strSet{one: strings.Join(l, "")}
	}
	m := make(map[string]bool, len(l))
	for _, x := range l {
		m[x] = true
	}
	return strSet{set: m}
}
func PinnedImage(image string) bool {
	repo, pin, ok := strings.Cut(image, "@sha256:")
	return ok && len(repo) > 0 && len(pin) == 64 &&
		strings.IndexFunc(repo, func(c rune) bool {
			return !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || strings.IndexRune("./_:-", c) >= 0)
		}) < 0 &&
		strings.IndexFunc(pin, func(c rune) bool { return !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') }) < 0
}
func compileDoc(row store.Record) (*compiledDoc, error) {
	if c := lastDoc.Load(); c != nil && c.name == row.Name && c.uid == row.UID && c.ver == row.Version && bytes.Equal(c.raw, row.Spec) {
		return c, nil
	}
	key := [3]string{row.Name, row.UID, row.Version}
	if val, ok := docCache.Load(key); ok && bytes.Equal(val.(*compiledDoc).raw, row.Spec) {
		lastDoc.Store(val.(*compiledDoc))
		return val.(*compiledDoc), nil
	}
	var spec v.Policy
	if err := row.Decode(&spec, nil); err != nil {
		return nil, err
	}
	doc := &compiledDoc{row.Name, row.UID, row.Version, row.Name + "@" + row.Version, bytes.Clone(row.Spec), make([]compiledRule, len(spec.Rules)), map[string][]int{}, nil}
	for i, r := range spec.Rules {
		cr := compiledRule{raw: r, ns: makeSet(r.Namespaces), app: makeSet(r.Apps), act: makeSet(r.Actions), img: makeSet(r.Images), host: makeSet(r.Hosts), res: make(map[string]strSet, len(r.Resources)), jobs: make(map[string]*v.JobTemplate, len(r.Jobs))}
		var repos []string
		for _, img := range r.Images {
			if base, ok := strings.CutSuffix(img, "@sha256:*"); ok {
				repos = append(repos, base)
			}
		}
		for k, vals := range r.Resources {
			cr.res[k] = makeSet(vals)
		}
		cr.repo, cr.dep, cr.svc, cr.rt, cr.gw = makeSet(repos), cr.res["Deployment"], cr.res["Service"], cr.res["HTTPRoute"], cr.res["Gateway"]
		for ji := range r.Jobs {
			j := &r.Jobs[ji]
			_, dup := cr.jobs[j.Name]
			cr.jobs[j.Name] = pick[*v.JobTemplate](!dup && workflow.Name(j.Name) && workflow.Name(j.ServiceAccount) && PinnedImage(j.Image) && (j.Purpose == "check" || j.Purpose == "migration") &&
				strings.HasPrefix(j.Interpreter, "/") && strings.IndexByte(j.Interpreter, 0) < 0 && j.Script != "" && len(j.Script) <= 16<<10 &&
				strings.IndexByte(j.Script, 0) < 0 && (!j.Direct || j.BoundTarget != nil) && validEffect(*j), j, nil)
		}
		doc.rules[i] = cr
		for _, sub := range r.Subjects {
			if sub == "*" {
				doc.wild = append(doc.wild, i)
			} else {
				doc.bySub[sub] = append(doc.bySub[sub], i)
			}
		}
	}
	doc.wild = slices.Compact(doc.wild)
	for sub, list := range doc.bySub {
		if len(doc.wild) > 0 {
			list = append(list, doc.wild...)
			slices.Sort(list)
		}
		doc.bySub[sub] = slices.Compact(list)
	}
	if docCount.Add(1) > 256 {
		docCache.Clear()
		docCount.Store(1)
	}
	docCache.Store(key, doc)
	lastDoc.Store(doc)
	return doc, nil
}
func compile(rows ...store.Record) (s snapshot) {
	for _, row := range rows {
		if doc, err := compileDoc(row); err != nil {
			s.err = err
			break
		} else if len(rows) == 1 {
			s.one = doc
		} else {
			s.docs = append(s.docs, doc)
		}
	}
	return s
}
func loadSnap(ctx context.Context, p Access) (snapshot, bool, error) {
	if e, ok := p.(*Engine); ok && e != nil {
		p = *e
	}
	if s, ok := p.(snapshot); ok {
		return s, true, nil
	}
	if e, ok := p.(Engine); ok {
		rows, err := e.DB.List(ctx, store.Policies)
		return compile(rows...), err == nil, err
	}
	return snapshot{}, false, nil
}
func Snapshot(ctx context.Context, p Access) (Access, error) {
	if s, ok, err := loadSnap(ctx, p); err != nil || ok {
		return s, err
	}
	return p, nil
}
func Evaluate(r []store.Record, a string, t v.Target, act v.Action) (Grant, error) {
	return compile(r...).check(a, t, &act)
}
func (s snapshot) Check(_ context.Context, a string, t v.Target, act v.Action) (Grant, error) {
	return s.check(a, t, &act)
}
func (e Engine) Check(ctx context.Context, a string, t v.Target, act v.Action) (Grant, error) {
	if s, _, err := loadSnap(ctx, e); err != nil {
		return Grant{}, err
	} else {
		return s.check(a, t, &act)
	}
}
func (d *compiledDoc) subRules(actor string) []int {
	if idx, ok := d.bySub[actor]; ok {
		return idx
	}
	return d.wild
}
func (s snapshot) eachRule(actor string, fn func(*compiledDoc, *compiledRule) bool) {
	for _, d := range pick(s.one != nil, []*compiledDoc{s.one}, s.docs) {
		for _, idx := range d.subRules(actor) {
			if !fn(d, &d.rules[idx]) {
				return
			}
		}
	}
}
func (s snapshot) targetRules(actor string, t v.Target, fn func(*compiledDoc, *compiledRule) bool) {
	s.eachRule(actor, func(d *compiledDoc, r *compiledRule) bool {
		return !r.ns.has(t.Namespace) || !r.app.has(t.App) || fn(d, r)
	})
}
func (r *compiledRule) jobFor(t v.Target, name string) *v.JobTemplate {
	if j := r.jobs[name]; j != nil && (j.BoundTarget == nil || *j.BoundTarget == t) {
		return j
	}
	return nil
}
func (r *compiledRule) allows(t v.Target, a *v.Action) bool {
	if !r.act.has(a.Type) || a.Type == "job" && r.jobFor(t, a.Template) == nil {
		return false
	}
	if obj := a.Resource(); obj.Kind != "" && !(obj.Kind == "Deployment" && r.dep.has(obj.Name) || obj.Kind == "Service" && r.svc.has(obj.Name) || obj.Kind == "HTTPRoute" && r.rt.has(obj.Name) || obj.Kind != "Deployment" && obj.Kind != "Service" && obj.Kind != "HTTPRoute" && r.res[obj.Kind].has(obj.Name)) {
		return false
	}
	if tr := a.Traffic; tr != nil {
		if l := r.raw.TrafficLimits; l != nil && (l.MaxPercent < 0 || l.MaxPercent > 100 || l.StableService == "" || l.CandidateService == "" || l.StableService == l.CandidateService ||
			l.Gate != nil && (l.Gate.AfterPercent < 0 || l.Gate.AfterPercent > l.MaxPercent) ||
			tr.Percent == nil && (tr.StableService != tr.CandidateService || tr.StableService != l.StableService && tr.StableService != l.CandidateService) ||
			tr.Percent != nil && (*tr.Percent < 0 || *tr.Percent > l.MaxPercent || tr.StableService != l.StableService || tr.CandidateService != l.CandidateService || tr.Header != nil && (l.Header == nil || *tr.Header != *l.Header))) ||
			!r.gw.has(tr.Gateway) || !r.svc.has(tr.StableService) || !r.svc.has(tr.CandidateService) {
			return false
		}
	}
	if a.Image != "" && !r.img.has(a.Image) {
		if repo, _, _ := strings.Cut(a.Image, "@"); !PinnedImage(a.Image) || !r.repo.has(repo) {
			return false
		}
	}
	return (a.Replicas == nil || *a.Replicas >= 0 && r.raw.MaxReplicas > 0 && *a.Replicas <= r.raw.MaxReplicas) &&
		(a.Host == "" || r.host.has(a.Host)) && (a.ConfigMap == "" || r.res["ConfigMap"].has(a.ConfigMap)) &&
		(a.Secret == "" || r.res["Secret"].has(a.Secret)) && (a.Service == "" || r.svc.has(a.Service))
}
func (s snapshot) check(actor string, t v.Target, a *v.Action) (g Grant, err error) {
	found := false
	s.targetRules(actor, t, func(d *compiledDoc, r *compiledRule) bool {
		if !r.allows(t, a) {
			return true
		}
		g, found = Grant{Version: d.version}, true
		if a.Type == "job" {
			g.Job = r.jobFor(t, a.Template)
			g.RequireEvidence = JobEffect(*g.Job).Verification == "externalReceipt"
		}
		if r.raw.TrafficLimits != nil {
			g.TrafficGate = r.raw.TrafficLimits.Gate
		}
		return false
	})
	if found {
		return g, nil
	}
	return Grant{}, cmp.Or(s.err, forbid(a.Type, t))
}
func CheckPlan(ctx context.Context, p Access, actor string, t v.Target, plan v.Plan) error {
	snap, useSnap, err := loadSnap(ctx, p)
	if err != nil {
		return err
	}
	if useSnap && snap.one != nil && snap.err == nil {
		var r0 *compiledRule
		for _, i := range snap.one.subRules(actor) {
			if r := &snap.one.rules[i]; r.ns.has(t.Namespace) && r.app.has(t.App) {
				if r0 != nil {
					r0 = nil
					break
				}
				r0 = r
			}
		}
		if r0 != nil {
			if plan.Protect != nil && !r0.allows(t, &v.Action{Type: "endpoints", Name: plan.Protect.Service}) {
				return forbid("endpoints", t)
			}
			dOK, rOK := false, false
			for i := range plan.Steps {
				if s := &plan.Steps[i]; !r0.allows(t, &s.Action) {
					return forbid(s.Action.Type, t)
				} else if s.Action.DrainSeconds > 0 && !dOK {
					if !r0.allows(t, &drainAct) {
						return forbid("drain", t)
					}
					dOK = true
				}
				if plan.Steps[i].OnFailure == "rollback" && !rOK {
					if !r0.allows(t, &rbAct) {
						return forbid("rollback", t)
					}
					rOK = true
				}
			}
			return nil
		}
	}
	allow := func(a *v.Action) error {
		if useSnap {
			_, err := snap.check(actor, t, a)
			return err
		}
		_, err := p.Check(ctx, actor, t, *a)
		return err
	}
	if plan.Protect != nil {
		err = allow(&v.Action{Type: "endpoints", Name: plan.Protect.Service})
	}
	dOK, rOK := false, false
	for i := 0; err == nil && i < len(plan.Steps); i++ {
		s := &plan.Steps[i]
		if err = allow(&s.Action); err == nil && s.Action.DrainSeconds > 0 && !dOK {
			err, dOK = allow(&drainAct), useSnap
		}
		if err == nil && s.OnFailure == "rollback" && !rOK {
			err, rOK = allow(&rbAct), useSnap
		}
	}
	return err
}
func Describe(p Access, actor string, t v.Target) ([]M, error) {
	out := []M{}
	s, _ := p.(snapshot)
	if s.err != nil {
		return nil, s.err
	}
	s.targetRules(actor, t, func(_ *compiledDoc, cr *compiledRule) bool {
		r, jobs := cr.raw, []M{}
		for _, j := range pick(cr.act.has("job"), r.Jobs, nil) {
			if cr.jobFor(t, j.Name) != nil {
				e := JobEffect(j)
				jobs = append(jobs, M{"name": j.Name, "purpose": j.Purpose, "requireEvidence": e.Verification == "externalReceipt", "effect": e})
			}
		}
		out = append(out, M{"jobTemplates": jobs, "actions": r.Actions, "resources": r.Resources, "images": r.Images, "hosts": r.Hosts, "maxReplicas": r.MaxReplicas, "trafficLimits": r.TrafficLimits})
		return true
	})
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
			if cr.act.has("read") {
				reads = append(reads, cr)
			}
		}
		return true
	})
	shared := func(a []string, b strSet) bool { return slices.Contains(a, "*") || slices.ContainsFunc(a, b.has) }
	out := map[string]bool{}
	for _, r := range rules {
		if slices.ContainsFunc(reads, func(rd *compiledRule) bool { return shared(r.raw.Namespaces, rd.ns) && shared(r.raw.Apps, rd.app) }) {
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
	return len(x.Instructions) <= 256 && !strings.ContainsAny(x.Instructions, "\x00\r\n") &&
		(x.Verification == "externalReceipt" || x.Verification == "jobExit" && !j.RequireEvidence && !j.Direct && j.Purpose != "migration" && x.Type == "none") &&
		(x.Type == "none" && !j.Direct && j.Purpose != "migration" && x.Reversibility == "notApplicable" ||
			slices.Contains([]string{"cluster", "database", "external"}, x.Type) && (x.Reversibility == "compensatable" || x.Reversibility == "irreversible"))
}
func TemplateRisks(ctx context.Context, p Access, who string, t v.Target) (risks []v.TemplateRisk, err error) {
	s, ok := p.(snapshot)
	if !ok || s.err != nil {
		return nil, s.err
	}
	seen := map[string]v.JobEffect{}
	s.targetRules(who, t, func(_ *compiledDoc, cr *compiledRule) bool {
		for _, j := range pick(cr.act.has("job"), cr.raw.Jobs, nil) {
			if _, done := seen[j.Name]; !done && cr.jobFor(t, j.Name) != nil {
				seen[j.Name] = JobEffect(j)
			}
		}
		return true
	})
	for _, name := range slices.Sorted(maps.Keys(seen)) {
		if x := seen[name]; x.Type != "none" {
			risks = append(risks, v.TemplateRisk{Template: name, Effect: x})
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
		return int(rv.Int()), rv.Int() >= 0 && rv.Int() <= math.MaxInt32
	} else if rv.CanUint() {
		return int(rv.Uint()), rv.Uint() <= math.MaxInt32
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
	chk := func(a v.Action) {
		if _, e := p.Check(ctx, actor, t, a); e != nil {
			panic(denyErr{e})
		}
	}
	req := func(ok bool, msg string) {
		if !ok {
			panic(denyErr{v.Err(403, "FORBIDDEN", "%s", msg)})
		}
	}
	res, fields := c.Resource, pick(c.Created, c.After, c.Before)
	if c.Created && res.Kind != "ConfigMap" {
		chk(v.Action{Type: "rollbackCreated"})
	}
	action := v.Action{Name: res.Name}
	switch res.Kind {
	case "Deployment":
		action.Type = "observe"
		if c.Created {
			chk(v.Action{Type: "deploy", Name: res.Name})
			_, real := p.(snapshot)
			req(len(fields) == 0 && !real || as[string](fields["image"]) != "" && fields["replicas"] != nil && (fields["track"] != nil || fields["application"] != nil || fields["containerPort"] != nil), "incomplete created deployment fields")
		}
		for _, g := range [][2]string{{"deploy", "track application containerPort"}, {"configure", "envFrom"}, {"restart", "restart"}} {
			if slices.ContainsFunc(strings.Fields(g[1]), func(k string) bool { _, ok := fields[k]; return ok }) {
				chk(v.Action{Type: g[0], Name: res.Name})
			}
		}
		if raw, ok := fields["image"]; ok {
			req(as[string](raw) != "", "invalid deployment image reference")
			chk(v.Action{Type: "image", Name: res.Name, Image: as[string](raw)})
		}
		if rep, ok := fields["replicas"]; ok {
			n, ok := exactInt(pick[any](rep == nil, 1, rep))
			req(ok, "invalid deployment replica count")
			chk(v.Action{Type: "scale", Name: res.Name, Replicas: &n})
		}
		if raw, ok := fields["envFrom"]; ok && raw != nil {
			refs, ok := raw.([]any)
			req(ok, "invalid deployment envFrom")
			for _, e := range refs {
				chk(v.Action{Type: "configure", Name: res.Name, Secret: mStr(as[M](e)["secretRef"], "name"), ConfigMap: mStr(as[M](e)["configMapRef"], "name")})
			}
		}
	case "Service", "ConfigMap":
		action.Type = pick(res.Kind == "Service", "service", "config")
	case "HTTPRoute":
		host, parents, rules := as[[]any](fields["hostnames"]), as[[]any](fields["parentRefs"]), as[[]any](fields["rules"])
		req(len(host) == 1 && len(parents) == 1 && len(rules) > 0, "missing route parent, host or rules")
		gw, h := mStr(parents[0], "name"), as[string](host[0])
		req(h != "" && gw != "", "invalid route restore references")
		for _, raw := range rules {
			refs := as[[]any](as[M](raw)["backendRefs"])
			req(len(refs) > 0, "missing route backend")
			for _, e := range refs {
				svc := mStr(e, "name")
				req(svc != "", "invalid route backend")
				chk(v.Action{Type: "traffic", Name: res.Name, Host: h, Traffic: &v.Traffic{Gateway: gw, StableService: svc, CandidateService: svc}})
			}
		}
		return nil
	case "Ingress":
		action.Type, action.Host, action.Service = "ingress", as[string](fields["host"]), as[string](fields["service"])
		req(action.Host != "" && action.Service != "", "missing ingress host or service")
	default:
		req(false, "unknown restore resource")
	}
	chk(action)
	return nil
}
