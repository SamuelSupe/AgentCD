// Package policy interprets admin-managed ReleasePolicy resources.
package policy

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/store"
	"agentcd/internal/workflow"
)

const kDep, kSvc, kRt, kCfg, kIng, kGw, kSec, maxI32 = 0, 1, 2, 3, 4, 5, 6, 1<<31 - 1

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
	Engine       struct{ DB store.Store }
	strSet       []string
	compiledRule struct {
		v.Rule
		ns, app, act, img, host strSet
		res                     [7]strSet
	}
	compiledDoc struct {
		key     [3]string
		version string
		raw     []byte
		rules   []compiledRule
		bySub   map[string][]int
		snap    *snapshot
	}
	snapshot struct {
		docs []*compiledDoc
		err  error
	}
)

var (
	lastDoc  atomic.Pointer[compiledDoc]
	docCache sync.Map
	docCount atomic.Int32
	allSet   = strSet{"*"}
)

func pick[T any](c bool, a, b T) T {
	if c {
		return a
	}
	return b
}
func as[T any](x any) (z T) {
	z, _ = x.(T)
	return z
}
func mStr(m any, k string) string { return as[string](as[M](m)[k]) }
func makeSet(l []string) strSet   { return pick(slices.Contains(l, "*"), allSet, strSet(l)) }
func (s strSet) has(x string) bool {
	return len(s) > 0 && (s[0] == "*" || x != "" && slices.Contains(s, x))
}
func PinnedImage(image string) bool {
	repo, pin, ok := strings.Cut(image, "@")
	return ok && repo != "" && workflow.SHA256Digest(pin) && !strings.ContainsFunc(repo, func(c rune) bool {
		return !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || strings.IndexRune("./_:-", c) >= 0)
	})
}
func compileDoc(row store.Record) (*compiledDoc, error) {
	key := [3]string{row.Name, row.UID, row.Version}
	if c := lastDoc.Load(); c != nil && c.key == key && (row.UID != "" && row.Version != "" && len(c.raw) == len(row.Spec) || bytes.Equal(c.raw, row.Spec)) {
		return c, nil
	} else if val, ok := docCache.Load(key); ok {
		if c := val.(*compiledDoc); row.UID != "" && row.Version != "" && len(c.raw) == len(row.Spec) || bytes.Equal(c.raw, row.Spec) {
			lastDoc.Store(c)
			return c, nil
		}
	}
	var spec v.Policy
	if err := row.Decode(&spec, nil); err != nil {
		return nil, err
	}
	doc := &compiledDoc{key: key, version: row.Name + "@" + row.Version, raw: bytes.Clone(row.Spec), rules: make([]compiledRule, len(spec.Rules)), bySub: map[string][]int{}}
	doc.snap = &snapshot{docs: []*compiledDoc{doc}}
	for i, r := range spec.Rules {
		doc.rules[i] = compiledRule{Rule: r, ns: makeSet(r.Namespaces), app: makeSet(r.Apps), act: makeSet(r.Actions), img: makeSet(r.Images), host: makeSet(r.Hosts)}
		for ri, k := range [7]string{"Deployment", "Service", "HTTPRoute", "ConfigMap", "Ingress", "Gateway", "Secret"} {
			doc.rules[i].res[ri] = makeSet(r.Resources[k])
		}
		for _, sub := range r.Subjects {
			doc.bySub[sub] = append(doc.bySub[sub], i)
		}
	}
	for sub, list := range doc.bySub {
		list = append(list, doc.bySub["*"]...)
		slices.Sort(list)
		doc.bySub[sub] = slices.Compact(list)
	}
	if docCount.Add(1)&255 == 0 {
		docCache.Clear()
	}
	docCache.Store(key, doc)
	lastDoc.Store(doc)
	return doc, nil
}
func compile(rows ...store.Record) *snapshot {
	var docs []*compiledDoc
	for _, row := range rows {
		if d, err := compileDoc(row); err != nil {
			return &snapshot{docs, err}
		} else if len(rows) == 1 {
			return d.snap
		} else {
			docs = append(docs, d)
		}
	}
	return &snapshot{docs: docs}
}
func Snapshot(ctx context.Context, p Access) (Access, error) {
	if e, ok := p.(*Engine); ok && e != nil {
		p = *e
	}
	if e, ok := p.(Engine); ok {
		if rows, err := e.DB.List(ctx, store.Policies); err != nil {
			return nil, err
		} else {
			return compile(rows...), nil
		}
	}
	return p, nil
}
func Evaluate(r []store.Record, a string, t v.Target, x v.Action) (Grant, error) {
	return compile(r...).check(a, t, &x)
}
func (s *snapshot) Check(_ context.Context, a string, t v.Target, x v.Action) (Grant, error) {
	return s.check(a, t, &x)
}
func (e Engine) Check(ctx context.Context, a string, t v.Target, act v.Action) (Grant, error) {
	if p, err := Snapshot(ctx, e); err != nil {
		return Grant{}, err
	} else {
		return p.(*snapshot).check(a, t, &act)
	}
}
func (d *compiledDoc) sub(actor string) []int {
	if idx := d.bySub[actor]; idx != nil {
		return idx
	}
	return d.bySub["*"]
}
func (s *snapshot) eachRule(actor string, t *v.Target, fn func(*compiledDoc, *compiledRule) bool) {
	if s != nil {
		for _, d := range s.docs {
			for _, idx := range d.sub(actor) {
				if r := &d.rules[idx]; (t == nil || r.ns.has(t.Namespace) && r.app.has(t.App)) && !fn(d, r) {
					return
				}
			}
		}
	}
}
func (r *compiledRule) jobFor(t v.Target, name string) *v.JobTemplate {
	i := slices.IndexFunc(r.Jobs, func(j v.JobTemplate) bool { return j.Name == name })
	if i < 0 || slices.IndexFunc(r.Jobs[i+1:], func(j v.JobTemplate) bool { return j.Name == name }) >= 0 {
		return nil
	}
	j, x := &r.Jobs[i], JobEffect(r.Jobs[i])
	return pick((j.BoundTarget == nil || *j.BoundTarget == t) && workflow.Name(j.Name) && workflow.Name(j.ServiceAccount) && PinnedImage(j.Image) && (j.Purpose == "check" || j.Purpose == "migration") && strings.HasPrefix(j.Interpreter, "/") && !strings.Contains(j.Interpreter, "\x00") && j.Script != "" && len(j.Script) <= 16<<10 && !strings.Contains(j.Script, "\x00") && (!j.Direct || j.BoundTarget != nil) && len(x.Instructions) <= 256 && !strings.ContainsAny(x.Instructions, "\x00\r\n") && (x.Verification == "externalReceipt" || x.Verification == "jobExit" && !j.RequireEvidence && !j.Direct && j.Purpose != "migration" && x.Type == "none") && (x.Type == "none" && !j.Direct && j.Purpose != "migration" && x.Reversibility == "notApplicable" || slices.Contains([]string{"cluster", "database", "external"}, x.Type) && (x.Reversibility == "compensatable" || x.Reversibility == "irreversible")), j, nil)
}
func (r *compiledRule) allows(t *v.Target, a *v.Action) bool {
	at := a.Type
	if !r.act.has(at) || at == "job" && r.jobFor(*t, a.Template) == nil {
		return false
	}
	dep := at == "observe" || at == "deploy" || at == "ready" || at == "scale" || at == "image" || at == "configure" || at == "restart"
	if dep && !r.res[kDep].has(a.Name) || !dep && ((at == "service" || at == "endpoints") && !r.res[kSvc].has(a.Name) || (at == "traffic" || at == "routeReady") && !r.res[kRt].has(a.Name) || at == "config" && !r.res[kCfg].has(a.Name) || at == "ingress" && !r.res[kIng].has(a.Name)) {
		return false
	} else if a.Traffic == nil && a.Replicas == nil && (len(a.Image)|len(a.Host)|len(a.ConfigMap)|len(a.Secret)|len(a.Service)) == 0 {
		return true
	} else if tr, l := a.Traffic, r.TrafficLimits; tr != nil && (l != nil && (l.MaxPercent < 0 || l.MaxPercent > 100 || l.StableService == "" || l.CandidateService == "" || l.StableService == l.CandidateService || l.Gate != nil && (l.Gate.AfterPercent < 0 || l.Gate.AfterPercent > l.MaxPercent) || tr.Percent == nil && (tr.StableService != tr.CandidateService || tr.StableService != l.StableService && tr.StableService != l.CandidateService) || tr.Percent != nil && (*tr.Percent < 0 || *tr.Percent > l.MaxPercent || tr.StableService != l.StableService || tr.CandidateService != l.CandidateService || tr.Header != nil && (l.Header == nil || *tr.Header != *l.Header))) || !r.res[kGw].has(tr.Gateway) || !r.res[kSvc].has(tr.StableService) || !r.res[kSvc].has(tr.CandidateService)) {
		return false
	}
	if a.Image != "" && !r.img.has(a.Image) {
		repo, _, _ := strings.Cut(a.Image, "@")
		if !PinnedImage(a.Image) || !r.img.has(repo+"@sha256:*") && !r.img.has("*@sha256:*") {
			return false
		}
	}
	return (a.Replicas == nil || *a.Replicas >= 0 && r.MaxReplicas > 0 && *a.Replicas <= r.MaxReplicas) && (a.Host == "" || r.host.has(a.Host)) && (a.ConfigMap == "" || r.res[kCfg].has(a.ConfigMap)) && (a.Secret == "" || r.res[kSec].has(a.Secret)) && (a.Service == "" || r.res[kSvc].has(a.Service))
}
func (s *snapshot) check(actor string, t v.Target, a *v.Action) (g Grant, err error) {
	s.eachRule(actor, &t, func(d *compiledDoc, r *compiledRule) bool {
		if !r.allows(&t, a) {
			return true
		}
		g = Grant{Version: d.version}
		if a.Type == "job" {
			g.Job = r.jobFor(t, a.Template)
			g.RequireEvidence = JobEffect(*g.Job).Verification == "externalReceipt"
		}
		if r.TrafficLimits != nil {
			g.TrafficGate = r.TrafficLimits.Gate
		}
		return false
	})
	if g.Version != "" {
		return g, nil
	}
	return Grant{}, cmp.Or(s.err, error(v.Err(403, "FORBIDDEN", "no matching authorization for %s on %s", a.Type, t)))
}
func CheckPlan(ctx context.Context, p Access, actor string, t v.Target, plan v.Plan) (err error) {
	if p, err = Snapshot(ctx, p); err != nil {
		return err
	}
	snap, _ := p.(*snapshot)
	if snap != nil && len(snap.docs) == 1 && snap.err == nil {
		if sub := snap.docs[0].sub(actor); len(sub) == 1 && snap.docs[0].rules[sub[0]].ns.has(t.Namespace) && snap.docs[0].rules[sub[0]].app.has(t.App) {
			r0 := &snap.docs[0].rules[sub[0]]
			if plan.Protect != nil && (!r0.act.has("endpoints") || !r0.res[kSvc].has(plan.Protect.Service)) {
				return v.Err(403, "FORBIDDEN", "no matching authorization for endpoints on %s", t)
			}
			for i := range plan.Steps {
				if st := &plan.Steps[i]; !r0.allows(&t, &st.Action) {
					return v.Err(403, "FORBIDDEN", "no matching authorization for %s on %s", st.Action.Type, t)
				} else if st.Action.DrainSeconds > 0 && !r0.act.has("drain") {
					return v.Err(403, "FORBIDDEN", "no matching authorization for drain on %s", t)
				} else if st.OnFailure == "rollback" && !r0.act.has("rollback") {
					return v.Err(403, "FORBIDDEN", "no matching authorization for rollback on %s", t)
				}
			}
			return nil
		}
	}
	if plan.Protect != nil {
		_, err = p.Check(ctx, actor, t, v.Action{Type: "endpoints", Name: plan.Protect.Service})
	}
	for i, dOK, rOK := 0, false, false; err == nil && i < len(plan.Steps); i++ {
		st := &plan.Steps[i]
		if _, err = p.Check(ctx, actor, t, st.Action); err == nil && st.Action.DrainSeconds > 0 && !dOK {
			_, err = p.Check(ctx, actor, t, v.Action{Type: "drain"})
			dOK = snap != nil
		}
		if err == nil && st.OnFailure == "rollback" && !rOK {
			_, err = p.Check(ctx, actor, t, v.Action{Type: "rollback"})
			rOK = snap != nil
		}
	}
	return err
}
func Describe(p Access, actor string, t v.Target) ([]M, error) {
	s, _ := p.(*snapshot)
	if s != nil && s.err != nil {
		return nil, s.err
	}
	out := []M{}
	s.eachRule(actor, &t, func(_ *compiledDoc, cr *compiledRule) bool {
		jobs := []M{}
		for _, j := range pick(cr.act.has("job"), cr.Jobs, nil) {
			if cr.jobFor(t, j.Name) != nil {
				e := JobEffect(j)
				jobs = append(jobs, M{"name": j.Name, "purpose": j.Purpose, "requireEvidence": e.Verification == "externalReceipt", "effect": e})
			}
		}
		out = append(out, M{"jobTemplates": jobs, "actions": cr.Actions, "resources": cr.Resources, "images": cr.Images, "hosts": cr.Hosts, "maxReplicas": cr.MaxReplicas, "trafficLimits": cr.TrafficLimits})
		return true
	})
	return out, nil
}
func DiscoveryGrants(ctx context.Context, p Access, who string) (map[string]bool, error) {
	p, err := Snapshot(ctx, p)
	if s, _ := p.(*snapshot); err != nil || s == nil {
		return nil, err
	} else if s.err != nil {
		return nil, s.err
	} else {
		var rules []*compiledRule
		s.eachRule(who, nil, func(_ *compiledDoc, cr *compiledRule) bool {
			rules = append(rules, cr)
			return true
		})
		over := func(a, b strSet) bool {
			return len(a) > 0 && len(b) > 0 && (a[0] == "*" || b[0] == "*" || slices.ContainsFunc(a, b.has))
		}
		out := map[string]bool{}
		for _, r := range rules {
			for _, a := range pick(slices.ContainsFunc(rules, func(rd *compiledRule) bool { return rd.act.has("read") && over(r.ns, rd.ns) && over(r.app, rd.app) }), r.Actions, nil) {
				out[a] = true
			}
		}
		return out, nil
	}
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
func TemplateRisks(_ context.Context, p Access, who string, t v.Target) (risks []v.TemplateRisk, err error) {
	s, _ := p.(*snapshot)
	if s != nil && s.err != nil {
		return nil, s.err
	}
	seen := map[string]bool{}
	s.eachRule(who, &t, func(_ *compiledDoc, cr *compiledRule) bool {
		for _, j := range pick(cr.act.has("job"), cr.Jobs, nil) {
			if !seen[j.Name] && cr.jobFor(t, j.Name) != nil {
				if seen[j.Name] = true; JobEffect(j).Type != "none" {
					risks = append(risks, v.TemplateRisk{Template: j.Name, Effect: JobEffect(j)})
				}
			}
		}
		return true
	})
	slices.SortFunc(risks, func(a, b v.TemplateRisk) int { return strings.Compare(a.Template, b.Template) })
	return risks, nil
}
func exactInt(x any) (int, bool) {
	switch n := x.(type) {
	case float64:
		return int(n), float64(int32(n)) == n && n >= 0
	case json.Number:
		i, err := n.Int64()
		return int(i), err == nil && i >= 0 && i <= maxI32
	}
	if rv := reflect.ValueOf(x); rv.CanInt() {
		return int(rv.Int()), rv.Int() >= 0 && rv.Int() <= maxI32
	} else if rv.CanUint() {
		return int(rv.Uint()), rv.Uint() <= maxI32
	}
	return 0, false
}
func CheckRestore(ctx context.Context, p Access, actor string, t v.Target, c *v.Change) (err error) {
	if p, err = Snapshot(ctx, p); err != nil {
		return err
	}
	res, f := c.Resource, pick(c.Created, c.After, c.Before)
	need := func(ok bool, a v.Action) {
		if err == nil && !ok {
			err = v.Err(403, "FORBIDDEN", "invalid restore %s", res.Kind)
		} else if err == nil && a.Type != "" {
			_, err = p.Check(ctx, actor, t, a)
		}
	}
	need(true, pick(c.Created && res.Kind != "ConfigMap", v.Action{Type: "rollbackCreated"}, v.Action{}))
	switch res.Kind {
	case "Deployment":
		_, real := p.(*snapshot)
		has := func(ks ...string) bool {
			return slices.ContainsFunc(ks, func(k string) bool {
				_, ok := f[k]
				return ok
			})
		}
		need(!c.Created || len(f) == 0 && !real || as[string](f["image"]) != "" && f["replicas"] != nil && (f["track"] != nil || f["application"] != nil || f["containerPort"] != nil), v.Action{Type: "observe", Name: res.Name})
		for _, g := range [][2]string{{"deploy", "track application containerPort"}, {"configure", "envFrom"}, {"restart", "restart"}} {
			need(true, pick(c.Created && g[0] == "deploy" || has(strings.Fields(g[1])...), v.Action{Type: g[0], Name: res.Name}, v.Action{}))
		}
		need(!has("image") || as[string](f["image"]) != "", pick(has("image"), v.Action{Type: "image", Name: res.Name, Image: as[string](f["image"])}, v.Action{}))
		if rep, ok := f["replicas"]; ok {
			n, valid := exactInt(pick[any](rep == nil, 1, rep))
			need(valid, v.Action{Type: "scale", Name: res.Name, Replicas: &n})
		}
		need(f["envFrom"] == nil || as[[]any](f["envFrom"]) != nil, v.Action{})
		for _, e := range as[[]any](f["envFrom"]) {
			need(true, v.Action{Type: "configure", Name: res.Name, Secret: mStr(as[M](e)["secretRef"], "name"), ConfigMap: mStr(as[M](e)["configMapRef"], "name")})
		}
	case "Service", "ConfigMap":
		need(true, v.Action{Type: pick(res.Kind == "Service", "service", "config"), Name: res.Name})
	case "HTTPRoute":
		host, parents, rules := as[[]any](f["hostnames"]), as[[]any](f["parentRefs"]), as[[]any](f["rules"])
		need(len(host) == 1 && len(parents) == 1 && len(rules) > 0 && as[string](host[0]) != "" && mStr(parents[0], "name") != "", v.Action{})
		for _, raw := range pick(err == nil, rules, nil) {
			refs := as[[]any](as[M](raw)["backendRefs"])
			need(len(refs) > 0, v.Action{})
			for _, e := range refs {
				need(mStr(e, "name") != "", v.Action{Type: "traffic", Name: res.Name, Host: as[string](host[0]), Traffic: &v.Traffic{Gateway: mStr(parents[0], "name"), StableService: mStr(e, "name"), CandidateService: mStr(e, "name")}})
			}
		}
	case "Ingress":
		need(as[string](f["host"]) != "" && as[string](f["service"]) != "", v.Action{Type: "ingress", Name: res.Name, Host: as[string](f["host"]), Service: as[string](f["service"])})
	default:
		need(false, v.Action{})
	}
	return err
}
