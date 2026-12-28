// Package policy interprets admin-managed ReleasePolicy resources. Missing
// grants, unregistered templates and incomplete direct-access rules deny.
package policy

import (
	"context"
	"regexp"
	"slices"
	"strings"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/store"
	"agentcd/internal/workflow"
)

type Grant struct {
	Job             *v.JobTemplate
	TrafficGate     *v.TrafficGate
	Version         string
	RequireEvidence bool
}
type Access interface {
	Check(context.Context, string, v.Target, v.Action) (Grant, error)
}
type Engine struct{ DB store.Store }

func matches(list []string, s string) bool {
	return slices.Contains(list, s) || slices.Contains(list, "*")
}

var pinned = regexp.MustCompile(`^[A-Za-z0-9./_:-]+@sha256:[0-9a-f]{64}$`)

func PinnedImage(image string) bool { return pinned.MatchString(image) }

// The only prefix-like image grant is an exact repository and SHA-256 pin.
// In particular, it never authorizes mutable tags or sibling repositories.
func repositoryGrant(images []string, image string) bool {
	if !PinnedImage(image) {
		return false
	}
	repo, _, _ := strings.Cut(image, "@")
	return slices.Contains(images, repo+"@sha256:*")
}

func (e Engine) Check(ctx context.Context, actor string, t v.Target, a v.Action) (Grant, error) {
	records, err := e.DB.List(ctx, store.Policies)
	if err != nil {
		return Grant{}, err
	}
	return Evaluate(records, actor, t, a)
}

// A snapshot only lives for one validation pass. Retain the store order and
// stop at the first decode error, just as an individual rule lookup would.
type snapshot struct {
	documents []document
	err       error
}

type document struct {
	version string
	rules   []v.Rule
}

func decode(row store.Record) (document, error) {
	var spec v.Policy
	err := row.Decode(&spec, nil)
	return document{version: row.Name + "@" + row.Version, rules: spec.Rules}, err
}

func compile(rows ...store.Record) snapshot {
	s := snapshot{documents: make([]document, 0, len(rows))}
	for _, row := range rows {
		doc, err := decode(row)
		if err != nil {
			s.err = err
			break
		}
		s.documents = append(s.documents, doc)
	}
	return s
}

func (s snapshot) Check(_ context.Context, actor string, t v.Target, a v.Action) (Grant, error) {
	for _, d := range s.documents {
		if g, ok := d.match(actor, t, a); ok {
			return g, nil
		}
	}
	if s.err != nil {
		return Grant{}, s.err
	}
	return denied(a, t)
}

// Snapshot pins one policy list for a single validation pass. Execution takes a
// fresh snapshot to enforce revocations before dispatch.
func Snapshot(ctx context.Context, p Access) (Access, error) {
	var db store.Store
	switch engine := p.(type) {
	case Engine:
		db = engine.DB
	case *Engine:
		db = engine.DB
	default:
		return p, nil
	}
	rows, err := db.List(ctx, store.Policies)
	if err != nil {
		return nil, err
	}
	return compile(rows...), nil
}

func Evaluate(records []store.Record, actor string, t v.Target, a v.Action) (Grant, error) {
	for _, record := range records {
		d, err := decode(record)
		if err != nil {
			return Grant{}, err
		}
		if g, ok := d.match(actor, t, a); ok {
			return g, nil
		}
	}
	return denied(a, t)
}

func denied(a v.Action, t v.Target) (Grant, error) {
	return Grant{}, v.Err(403, "FORBIDDEN", "no matching authorization for %s on %s", a.Type, t)
}

func applies(rule *v.Rule, actor string, t v.Target) bool {
	return matches(rule.Subjects, actor) && matches(rule.Namespaces, t.Namespace) && matches(rule.Apps, t.App)
}

func (d document) match(actor string, t v.Target, a v.Action) (Grant, bool) {
	for i := range d.rules {
		rule := &d.rules[i]
		if !applies(rule, actor, t) || !matches(rule.Actions, a.Type) {
			continue
		}
		if allows(*rule, t, a) {
			grant := Grant{Version: d.version}
			if a.Type == "job" {
				j := template(*rule, t, a.Template)
				if j == nil {
					continue
				}
				grant.Job = j
				grant.RequireEvidence = JobEffect(*j).Verification == "externalReceipt"
			}
			if limits := rule.TrafficLimits; limits != nil {
				grant.TrafficGate = limits.Gate
			}
			return grant, true
		}
	}
	return Grant{}, false
}

func allows(r v.Rule, t v.Target, a v.Action) bool {
	obj := a.Resource()
	if obj.Kind != "" && !matches(r.Resources[obj.Kind], obj.Name) {
		return false
	}
	if tr := a.Traffic; tr != nil {
		if l := r.TrafficLimits; l != nil {
			if l.MaxPercent < 0 || l.MaxPercent > 100 || l.StableService == "" || l.CandidateService == "" || l.StableService == l.CandidateService {
				return false
			}
			// Restore checks each recorded backend under rollback authority.
			if tr.Percent == nil {
				if tr.StableService != tr.CandidateService || tr.StableService != l.StableService && tr.StableService != l.CandidateService {
					return false
				}
			} else if *tr.Percent > l.MaxPercent || tr.StableService != l.StableService || tr.CandidateService != l.CandidateService || tr.Header != nil && (l.Header == nil || *tr.Header != *l.Header) {
				return false
			}
			if g := l.Gate; g != nil && (g.AfterPercent < 0 || g.AfterPercent > l.MaxPercent) {
				return false
			}
		}
		if !matches(r.Resources["Gateway"], tr.Gateway) || !matches(r.Resources["Service"], tr.StableService) || !matches(r.Resources["Service"], tr.CandidateService) {
			return false
		}
	}
	if a.Image != "" && !matches(r.Images, a.Image) && !repositoryGrant(r.Images, a.Image) {
		return false
	}
	if a.Replicas != nil && (r.MaxReplicas <= 0 || *a.Replicas > r.MaxReplicas) {
		return false
	}
	if a.Host != "" && !matches(r.Hosts, a.Host) {
		return false
	}
	if a.ConfigMap != "" && !matches(r.Resources["ConfigMap"], a.ConfigMap) {
		return false
	}
	if a.Secret != "" && !matches(r.Resources["Secret"], a.Secret) {
		return false
	}
	if a.Service != "" && !matches(r.Resources["Service"], a.Service) {
		return false
	}
	return true
}

// A single rule must bind an entire, immutable job. Ambiguous names within
// a rule and incomplete direct-access bindings are not usable grants.
func template(rule v.Rule, t v.Target, name string) *v.JobTemplate {
	var found *v.JobTemplate
	for i := range rule.Jobs {
		j := &rule.Jobs[i]
		if j.Name != name {
			continue
		}
		if found != nil || !workflow.Name(j.Name) || !workflow.Name(j.ServiceAccount) || !PinnedImage(j.Image) ||
			(j.Purpose != "check" && j.Purpose != "migration") || !strings.HasPrefix(j.Interpreter, "/") || strings.IndexByte(j.Interpreter, 0) >= 0 ||
			j.Script == "" || len(j.Script) > 16<<10 || strings.IndexByte(j.Script, 0) >= 0 ||
			j.Direct && j.BoundTarget == nil || j.BoundTarget != nil && *j.BoundTarget != t {
			return nil
		}
		if !validEffect(*j) {
			return nil
		}
		found = j
	}
	return found
}

func CheckPlan(ctx context.Context, p Access, actor string, t v.Target, plan v.Plan) error {
	p, err := Snapshot(ctx, p)
	if err != nil {
		return err
	}
	if plan.Protect != nil {
		if _, err := p.Check(ctx, actor, t, v.Action{Type: "endpoints", Name: plan.Protect.Service}); err != nil {
			return err
		}
	}
	for _, s := range plan.Steps {
		if _, err := p.Check(ctx, actor, t, s.Action); err != nil {
			return err
		}
		if s.Action.DrainSeconds > 0 {
			if _, err := p.Check(ctx, actor, t, v.Action{Type: "drain"}); err != nil {
				return err
			}
		}
		if s.OnFailure == "rollback" {
			if _, err := p.Check(ctx, actor, t, v.Action{Type: "rollback"}); err != nil {
				return err
			}
		}
	}
	return nil
}

// Describe reports matching constraints separately. Never combine the image
// list from one grant with the scopes of another or expose other identities.
func Describe(p Access, actor string, t v.Target) ([]map[string]any, error) {
	out := []map[string]any{}
	s, _ := p.(snapshot)
	if s.err != nil {
		return nil, s.err
	}
	for _, doc := range s.documents {
		for _, r := range doc.rules {
			if !applies(&r, actor, t) {
				continue
			}
			jobs := []map[string]any{}
			if matches(r.Actions, "job") {
				for _, j := range r.Jobs {
					if template(r, t, j.Name) != nil {
						effect := JobEffect(j)
						jobs = append(jobs, map[string]any{"name": j.Name, "purpose": j.Purpose, "requireEvidence": effect.Verification == "externalReceipt", "effect": effect})
					}
				}
			}
			out = append(out, map[string]any{"jobTemplates": jobs, "actions": r.Actions, "resources": r.Resources, "images": r.Images, "hosts": r.Hosts, "maxReplicas": r.MaxReplicas, "trafficLimits": r.TrafficLimits})
		}
	}
	return out, nil
}

// DiscoveryGrants only considers scopes where the caller also has read
// access. It never reveals other subjects, resources, or action parameters.
func DiscoveryGrants(ctx context.Context, p Access, who string) (map[string]bool, error) {
	auth, err := Snapshot(ctx, p)
	if err != nil {
		return nil, err
	}
	s, ok := auth.(snapshot)
	if !ok || s.err != nil {
		return nil, s.err
	}
	var reads, rules []v.Rule
	for _, doc := range s.documents {
		for _, r := range doc.rules {
			if !matches(r.Subjects, who) || len(r.Apps) == 0 || len(r.Namespaces) == 0 {
				continue
			}
			rules = append(rules, r)
			if matches(r.Actions, "read") {
				reads = append(reads, r)
			}
		}
	}
	shared := func(a, b []string) bool {
		return slices.Contains(a, "*") || slices.ContainsFunc(a, func(v string) bool { return matches(b, v) })
	}
	out := map[string]bool{}
	for _, r := range rules {
		for _, read := range reads {
			if shared(r.Namespaces, read.Namespaces) && shared(r.Apps, read.Apps) {
				for _, a := range r.Actions {
					out[a] = true
				}
				break
			}
		}
	}
	return out, nil
}
