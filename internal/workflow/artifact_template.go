package workflow

import (
	"cmp"
	"maps"
	"slices"
	"strings"

	v "agentcd/api/v1alpha1"
	"k8s.io/apimachinery/pkg/api/resource"
)

// ArtifactTemplateBinding carries approved settings to the next slot. Missing
// fields keep their last approved values, including on image-only releases.
func ArtifactTemplateBinding(app v.Application, previous *v.TemplateBinding, change *v.ArtifactPodTemplate) (*v.TemplateBinding, error) {
	var b v.TemplateBinding
	if previous != nil {
		b = *previous
	}
	if change == nil && b.PodTemplate == nil {
		return previous, nil
	}
	if app.Approval.Required() == 0 {
		return nil, v.Err(409, "APPROVAL_REQUIRED", "releasing an artifact Pod template requires independent or dual approval")
	}
	if change != nil {
		if err := ValidateArtifactPodTemplate(app, change); err != nil {
			return nil, err
		}
		p := *change
		if change.Remove != nil && b.PodTemplate == nil {
			return nil, Invalid("podTemplate.remove requires a previously approved template")
		}
		if old := b.PodTemplate; old != nil {
			p.StartupProbe = cmp.Or(p.StartupProbe, old.StartupProbe)
			p.ReadinessProbe = cmp.Or(p.ReadinessProbe, old.ReadinessProbe)
			p.LivenessProbe = cmp.Or(p.LivenessProbe, old.LivenessProbe)
			p.TerminationGracePeriodSeconds = cmp.Or(p.TerminationGracePeriodSeconds, old.TerminationGracePeriodSeconds)
			p.Env = overlayStrings(old.Env, p.Env)
			if old.Resources != nil || p.Resources != nil {
				before, next := templateResources(old), templateResources(&p)
				p.Resources = &v.TemplateResources{Requests: overlayStrings(before.Requests, next.Requests), Limits: overlayStrings(before.Limits, next.Limits)}
			}
			if err := mergeRemovals(old, &p); err != nil {
				return nil, err
			}
		}
		b.PodTemplate = &p
	}
	if err := ValidateArtifactPodTemplate(app, b.PodTemplate); err != nil {
		return nil, err
	}
	// Require the preview executor to attest this projection independently.
	b.ReviewedDigest, b.Policy.ReviewedDigest = "", ""
	return &b, nil
}

func templateResources(p *v.ArtifactPodTemplate) v.TemplateResources {
	if p.Resources != nil {
		return *p.Resources
	}
	return v.TemplateResources{}
}

// Keep explicit absences when the alternate slot has an older template.
// A later explicit value takes ownership back from the removal list.
func mergeRemovals(old, p *v.ArtifactPodTemplate) error {
	if old.Remove == nil && p.Remove == nil {
		return nil
	}
	var prior, next v.TemplateRemoval
	if old.Remove != nil {
		prior = *old.Remove
	}
	if p.Remove != nil {
		next = *p.Remove
	}
	before, after := templateResources(old), templateResources(p)
	merge := func(prev []string, remove *[]string, approved, values map[string]string) error {
		for _, key := range *remove {
			if _, ok := approved[key]; !ok && !slices.Contains(prev, key) {
				return Invalid("podTemplate.remove may only clear previously approved keys")
			}
			delete(values, key)
		}
		var union []string
		for _, key := range append(slices.Clone(prev), (*remove)...) {
			if _, set := values[key]; !set && !slices.Contains(union, key) {
				union = append(union, key)
			}
		}
		slices.Sort(union)
		*remove = union
		return nil
	}
	if err := cmp.Or(merge(prior.Env, &next.Env, old.Env, p.Env),
		merge(prior.Requests, &next.Requests, before.Requests, after.Requests),
		merge(prior.Limits, &next.Limits, before.Limits, after.Limits)); err != nil {
		return err
	}
	if len(after.Requests)+len(after.Limits) == 0 {
		p.Resources = nil
	}
	for _, key := range next.Requests {
		if after.Limits[key] != "" {
			return Invalid("remove the limit when removing its request to avoid Kubernetes defaulting")
		}
	}
	if next.StartupProbe && old.StartupProbe == nil && !prior.StartupProbe ||
		next.ReadinessProbe && old.ReadinessProbe == nil && !prior.ReadinessProbe ||
		next.LivenessProbe && old.LivenessProbe == nil && !prior.LivenessProbe ||
		next.TerminationGracePeriodSeconds && old.TerminationGracePeriodSeconds == 0 && !prior.TerminationGracePeriodSeconds {
		return Invalid("podTemplate.remove may only clear previously approved fields")
	}
	next.StartupProbe = next.StartupProbe || prior.StartupProbe && p.StartupProbe == nil
	next.ReadinessProbe = next.ReadinessProbe || prior.ReadinessProbe && p.ReadinessProbe == nil
	next.LivenessProbe = next.LivenessProbe || prior.LivenessProbe && p.LivenessProbe == nil
	next.TerminationGracePeriodSeconds = next.TerminationGracePeriodSeconds || prior.TerminationGracePeriodSeconds && p.TerminationGracePeriodSeconds == 0
	if next.StartupProbe {
		p.StartupProbe = nil
	}
	if next.ReadinessProbe {
		p.ReadinessProbe = nil
	}
	if next.LivenessProbe {
		p.LivenessProbe = nil
	}
	if next.TerminationGracePeriodSeconds {
		p.TerminationGracePeriodSeconds = 0
	}
	p.Remove = nil
	if hasRemovals(next) {
		p.Remove = &next
	}
	return nil
}

func hasRemovals(r v.TemplateRemoval) bool {
	return len(r.Env)+len(r.Requests)+len(r.Limits) > 0 || r.StartupProbe || r.LivenessProbe || r.ReadinessProbe || r.TerminationGracePeriodSeconds
}

func validTemplateVariable(app v.Application, name string) bool {
	return validEnvName(name) && (app.Rebaseline == nil || name != app.Rebaseline.VersionEnv) &&
		!isSensitiveEnvName(name) && name != "PATH" && !strings.HasPrefix(name, "LD_") && !strings.HasPrefix(name, "AGENTCD_")
}

func overlayStrings(old, next map[string]string) map[string]string {
	out := make(map[string]string, len(old)+len(next))
	maps.Copy(out, old)
	maps.Copy(out, next)
	return out
}

func ValidateArtifactPodTemplate(app v.Application, p *v.ArtifactPodTemplate) error {
	if p == nil {
		return nil
	}
	if app.EffectiveWorkloadKind() != v.WorkloadDeployment {
		return Invalid("podTemplate is only supported by Deployment releases")
	}
	if len(p.Env) == 0 && p.Resources == nil && p.StartupProbe == nil && p.ReadinessProbe == nil && p.LivenessProbe == nil && p.TerminationGracePeriodSeconds == 0 && p.Remove == nil {
		return Invalid("podTemplate must specify a bounded change")
	}
	if len(p.Env) > 32 || v.Size(p) > v.MaxSnapshot/4 || outRange(p.TerminationGracePeriodSeconds, 0, maxPodGraceSeconds) {
		return Invalid("podTemplate exceeds the size, variable count or termination grace period limit")
	}
	for name, value := range p.Env {
		if !validTemplateVariable(app, name) || sensitiveEnvValueRe.MatchString(value) ||
			strings.Contains(value, "$(") || strings.ContainsRune(value, 0) || len(value) > maxEnvValueBytes {
			return Invalid("podTemplate requires non-sensitive literal environment variables distinct from the version pin")
		}
	}
	if r := p.Remove; r != nil {
		if !hasRemovals(*r) || len(r.Env) > 32 || r.StartupProbe && p.StartupProbe != nil ||
			r.ReadinessProbe && p.ReadinessProbe != nil || r.LivenessProbe && p.LivenessProbe != nil ||
			r.TerminationGracePeriodSeconds && p.TerminationGracePeriodSeconds != 0 {
			return Invalid("podTemplate.remove must be nonempty and disjoint from new settings")
		}
		for i, key := range r.Env {
			if _, set := p.Env[key]; set || !validTemplateVariable(app, key) || slices.Contains(r.Env[:i], key) {
				return Invalid("cannot remove a protected, duplicate or newly assigned environment variable")
			}
		}
		resources := templateResources(p)
		for i, keys := range [][]string{r.Requests, r.Limits} {
			for j, key := range keys {
				if key != "cpu" && key != "memory" || slices.Contains(keys[:j], key) || i == 0 && resources.Requests[key] != "" || i == 1 && resources.Limits[key] != "" {
					return Invalid("only distinct previously managed CPU or memory keys can be removed")
				}
			}
		}
	}
	for _, probe := range []*v.HTTPStartupProbe{p.StartupProbe, p.ReadinessProbe, p.LivenessProbe} {
		if probe != nil {
			app.TemplateReconciliation = &v.TemplatePolicy{StartupProbe: probe}
			if err := ValidateTemplatePolicy(app); err != nil {
				return err
			}
		}
	}
	if r := p.Resources; r != nil {
		if len(r.Requests)+len(r.Limits) == 0 {
			return Invalid("podTemplate resources must declare requests or limits")
		}
		for _, bucket := range []map[string]string{r.Requests, r.Limits} {
			for key, raw := range bucket {
				q, err := resource.ParseQuantity(raw)
				if (key != "memory" && key != "cpu") || err != nil || q.Sign() <= 0 {
					return Invalid("podTemplate resources require positive CPU and memory quantities")
				}
			}
		}
		for key, limit := range r.Limits {
			if request, ok := r.Requests[key]; ok {
				q := resource.MustParse(request)
				if q.Cmp(resource.MustParse(limit)) > 0 {
					return Invalid("podTemplate resource request exceeds the limit")
				}
			}
		}
	}
	return nil
}
