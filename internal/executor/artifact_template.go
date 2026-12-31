package executor

import (
	"cmp"
	"context"
	"maps"
	"slices"

	v "agentcd/api/v1alpha1"
	c "agentcd/internal/contract"
	"agentcd/internal/workflow"
	"k8s.io/apimachinery/pkg/api/resource"
)

// Only a managed release can carry this overlay. There is no raw workflow
// action for editing a Pod spec. Capture just the public fields we replace.
func artifactPodFields(dep *obj, name string, p *v.ArtifactPodTemplate) M {
	out := M{}
	remove := c.Deref(p.Remove)
	if len(p.Env)+len(remove.Env) != 0 {
		env := M{}
		for k, value := range p.Env {
			env[k] = value
		}
		if len(remove.Env) > 0 {
			positions := M{}
			for _, key := range remove.Env {
				env[key], positions[key] = nil, nil
			}
			out["envPositions"] = positions
		}
		out["env"] = env
	}
	if p.TerminationGracePeriodSeconds != 0 {
		out["terminationGracePeriodSeconds"] = int64(p.TerminationGracePeriodSeconds)
	} else if remove.TerminationGracePeriodSeconds || field(dep, "spec", "template", "spec", "terminationGracePeriodSeconds") == nil {
		// API default for newly constructed slots, also included in the digest.
		out["terminationGracePeriodSeconds"] = int64(30)
	}
	for key, clear := range map[string]bool{"startupProbe": remove.StartupProbe, "readinessProbe": remove.ReadinessProbe, "livenessProbe": remove.LivenessProbe} {
		if clear {
			out[key] = nil
		}
	}
	for key, probe := range map[string]*v.HTTPStartupProbe{
		"startupProbe": p.StartupProbe, "readinessProbe": p.ReadinessProbe, "livenessProbe": p.LivenessProbe,
	} {
		if probe == nil {
			continue
		}
		h := M{"httpGet": M{"path": probe.Path, "port": int64(probe.Port), "scheme": "HTTP"},
			"timeoutSeconds": int64(cmp.Or(probe.TimeoutSeconds, 1)), "periodSeconds": int64(cmp.Or(probe.PeriodSeconds, 10)),
			"successThreshold": int64(1), "failureThreshold": int64(cmp.Or(probe.FailureThreshold, 3))}
		if probe.InitialDelaySeconds != 0 {
			h["initialDelaySeconds"] = int64(probe.InitialDelaySeconds)
		}
		out[key] = h
	}
	if p.Resources != nil || len(remove.Requests)+len(remove.Limits) > 0 {
		desired := c.Deref(p.Resources)
		resources := M{}
		for bucket, updates := range map[string]map[string]string{"requests": desired.Requests, "limits": desired.Limits} {
			entries := M{}
			maps.Copy(entries, at[M](at[M](container(dep, name, true), "resources"), bucket))
			for _, key := range c.Pick(bucket == "requests", remove.Requests, remove.Limits) {
				delete(entries, key)
			}
			for key, val := range updates {
				q := c.Must(resource.ParseQuantity(val))
				entries[key] = q.String()
			}
			if len(entries) > 0 {
				resources[bucket] = entries
			}
		}
		for key, raw := range at[M](resources, "limits") {
			c.Ensure(!slices.Contains(remove.Requests, key), templateConflict("Kubernetes would default a removed request from an existing limit"))
			if desired.Requests[key] == "" && desired.Limits[key] == "" {
				continue
			}
			requests := ensureMap(resources, "requests", true)
			if requests[key] == nil {
				requests[key] = raw // Kubernetes defaults a missing request to the limit.
			}
			q := c.Must(resource.ParseQuantity(at[string](requests, key)))
			c.Ensure(q.Cmp(c.Must(resource.ParseQuantity(c.As[string](raw)))) <= 0, templateConflict("resource request would exceed the limit"))
		}
		out["resources"] = resources
	}
	return out
}

func artifactPodValues(dep *obj, name string, fields M) M {
	main := container(dep, name, true)
	out := M{}
	for key := range fields {
		switch key {
		case "env":
			env := M{}
			for k := range at[M](fields, key) {
				env[k] = nil
			}
			for _, raw := range at[[]any](main, key) {
				e := c.As[M](raw)
				k := at[string](e, "name")
				if _, tracked := env[k]; tracked {
					c.Ensure(e["valueFrom"] == nil && env[k] == nil, templateConflict("cannot replace a referenced or duplicate environment variable"))
					env[k] = at[string](e, "value")
				}
			}
			out[key] = env
		case "envPositions":
			positions := M{}
			for name := range at[M](fields, key) {
				positions[name] = nil
			}
			for i, raw := range at[[]any](main, "env") {
				name := at[string](c.As[M](raw), "name")
				if _, tracked := positions[name]; tracked {
					positions[name] = int64(i)
				}
			}
			out[key] = positions
		case "terminationGracePeriodSeconds":
			out[key] = field(dep, "spec", "template", "spec", key)
		case "startupProbe", "readinessProbe", "livenessProbe":
			probe := at[M](main, key)
			http := at[M](probe, "httpGet")
			// Never copy private command arguments or headers into a receipt.
			c.Ensure(probe["exec"] == nil && http["httpHeaders"] == nil && http["host"] == nil,
				templateConflict("cannot replace exec probes or custom HTTP hosts or headers"))
			out[key] = canonical(probe)
		case "resources":
			out[key] = canonical(main[key])
		default:
			c.Check(templateConflict("unsupported Pod template field"))
		}
	}
	return out
}

func applyArtifactPodFields(dep *obj, name string, fields M) {
	main := container(dep, name, true)
	for key, val := range fields {
		switch key {
		case "envPositions": // Applied together with the environment values below.
		case "env":
			// Preserve the order of existing variables, including valueFrom and pins.
			left := maps.Clone(c.As[M](val))
			var next []any
			for _, raw := range at[[]any](main, key) {
				entry := c.As[M](raw)
				k := at[string](entry, "name")
				if value, ok := left[k]; ok {
					c.Ensure(entry["valueFrom"] == nil, templateConflict("cannot replace a referenced environment variable"))
					delete(left, k)
					if value == nil {
						continue
					}
					entry["value"] = value
				}
				next = append(next, entry)
			}
			// Undo must restore ordering relative to unrelated variables and
			// valueFrom entries without storing their names or values.
			positions := at[M](fields, "envPositions")
			keys := slices.Sorted(maps.Keys(left))
			slices.SortStableFunc(keys, func(a, b string) int {
				return cmp.Compare(valueInt(positions[a]), valueInt(positions[b]))
			})
			for _, k := range keys {
				if left[k] != nil {
					entry := M{"name": k, "value": left[k]}
					if pos := positions[k]; pos != nil {
						i, ok := c.ExactInt(pos)
						c.Ensure(ok && i >= 0 && i <= len(next), templateConflict("cannot restore environment variable ordering"))
						next = slices.Insert(next, i, any(entry))
					} else {
						next = append(next, entry)
					}
				}
			}
			if len(next) == 0 {
				delete(main, key)
			} else {
				main[key] = next
			}
		case "terminationGracePeriodSeconds", "resources", "startupProbe", "readinessProbe", "livenessProbe":
			dst := main
			if key == "terminationGracePeriodSeconds" {
				dst = mapAt(dep, "spec", "template", "spec")
			}
			if val == nil {
				delete(dst, key)
			} else {
				dst[key] = canonical(val)
			}
		default:
			c.Check(templateConflict("unsupported Pod template field"))
		}
	}
}

func projectedArtifactPod(dep *obj, name string, p *v.ArtifactPodTemplate) *obj {
	next := dep.DeepCopy()
	if p == nil {
		return next
	}
	patch := artifactPodFields(dep, name, p)
	artifactPodValues(dep, name, patch)
	applyArtifactPodFields(next, name, patch)
	return next
}

// The executor defaults a missing request to its limit. Record that write in
// the reviewed overlay so it survives slot reuse and can be explicitly removed.
// Never infer ownership of a request already present on either slot.
func bindDefaultRequests(p *v.ArtifactPodTemplate, name string, candidate, serving *obj) *v.ArtifactPodTemplate {
	if p == nil || p.Resources == nil || len(p.Resources.Limits) == 0 {
		return p
	}
	hasRequest := func(dep *obj, key string) bool {
		return dep != nil && at[M](at[M](container(dep, name, true), "resources"), "requests")[key] != nil
	}
	next := *p
	for key, limit := range p.Resources.Limits {
		if p.Resources.Requests[key] != "" || hasRequest(candidate, key) || hasRequest(serving, key) {
			continue
		}
		if next.Resources == p.Resources {
			r := *p.Resources
			r.Requests = make(map[string]string, len(p.Resources.Requests)+1)
			maps.Copy(r.Requests, p.Resources.Requests)
			next.Resources = &r
		}
		next.Resources.Requests[key] = limit
	}
	c.Ensure(v.Size(next) <= v.MaxSnapshot/4, templateConflict("defaulted requests exceed the approved template size limit"))
	return &next
}

// pruneClearedRemovals drops removal tombstones once both slots have already
// shed those keys/fields, preventing unbounded accumulation across releases.
func pruneClearedRemovals(p *v.ArtifactPodTemplate, name string, candidate, serving *obj) *v.ArtifactPodTemplate {
	if p == nil || p.Remove == nil {
		return p
	}
	hasEnv := func(dep *obj, key string) bool {
		if dep == nil {
			return false
		}
		for _, raw := range at[[]any](container(dep, name, true), "env") {
			if at[string](c.As[M](raw), "name") == key {
				return true
			}
		}
		return false
	}
	hasRes := func(dep *obj, bucket, key string) bool {
		return dep != nil && at[M](at[M](container(dep, name, true), "resources"), bucket)[key] != nil
	}
	hasProbe := func(dep *obj, key string) bool {
		return dep != nil && container(dep, name, true)[key] != nil
	}
	hasCustomGrace := func(dep *obj) bool {
		if dep == nil {
			return false
		}
		raw := field(dep, "spec", "template", "spec", "terminationGracePeriodSeconds")
		return raw != nil && valueInt(raw) != 30
	}
	filterKeys := func(keys []string, present func(*obj, string) bool) []string {
		var keep []string
		for _, k := range keys {
			if present(candidate, k) || present(serving, k) {
				keep = append(keep, k)
			}
		}
		return keep
	}
	r := *p.Remove
	r.Env = filterKeys(r.Env, hasEnv)
	r.Requests = filterKeys(r.Requests, func(dep *obj, k string) bool { return hasRes(dep, "requests", k) })
	r.Limits = filterKeys(r.Limits, func(dep *obj, k string) bool { return hasRes(dep, "limits", k) })
	r.StartupProbe = r.StartupProbe && (hasProbe(candidate, "startupProbe") || hasProbe(serving, "startupProbe"))
	r.ReadinessProbe = r.ReadinessProbe && (hasProbe(candidate, "readinessProbe") || hasProbe(serving, "readinessProbe"))
	r.LivenessProbe = r.LivenessProbe && (hasProbe(candidate, "livenessProbe") || hasProbe(serving, "livenessProbe"))
	r.TerminationGracePeriodSeconds = r.TerminationGracePeriodSeconds && (hasCustomGrace(candidate) || hasCustomGrace(serving))
	next := *p
	if len(r.Env) == 0 && len(r.Requests) == 0 && len(r.Limits) == 0 &&
		!r.StartupProbe && !r.ReadinessProbe && !r.LivenessProbe && !r.TerminationGracePeriodSeconds {
		next.Remove = nil
		if len(next.Env) == 0 && next.Resources == nil &&
			next.StartupProbe == nil && next.ReadinessProbe == nil && next.LivenessProbe == nil &&
			next.TerminationGracePeriodSeconds == 0 {
			return nil
		}
	} else {
		next.Remove = &r
	}
	return &next
}

// Derive the approved digest from the serving template. A reused slot must
// produce that same reviewed projection without changing its protected core.
func (k *Kubernetes) reviewArtifactPod(ctx context.Context, t *Task, dep *obj) {
	if t.Release == nil || t.Action.Type != "deploy" {
		return
	}
	ref := &t.Release.Candidate
	b := ref.Template
	if b == nil || b.PodTemplate == nil {
		return
	}
	name := t.Action.Container
	var current *obj
	if stable := t.Release.Stable; stable != nil {
		_, changesPin := b.PodTemplate.Env[stable.VersionEnv]
		c.Ensure(!changesPin && !slices.Contains(c.Deref(b.PodTemplate.Remove).Env, stable.VersionEnv), templateConflict("cannot overwrite the confirmed version variable"))
		current = k.mustGet(ctx, t.Target, res("Deployment", stable.Slot.Deployment))
	}
	b.PodTemplate = pruneClearedRemovals(b.PodTemplate, name, dep, current)
	b.PodTemplate = bindDefaultRequests(b.PodTemplate, name, dep, current)
	project := func(source *obj) (string, bool) {
		core, _, _, err := workflow.SplitDeploymentTemplate(mapAt(source, "spec"), name, ref.VersionEnv)
		c.Check(err)
		next := projectedArtifactPod(source, name, b.PodTemplate)
		after, digest, exec, err := workflow.SplitDeploymentTemplate(mapAt(next, "spec"), name, ref.VersionEnv)
		c.Check(err)
		c.Ensure(core == after, templateConflict("Pod template change touches protected fields"))
		return digest, exec
	}
	digest, exec := project(dep)
	if current != nil {
		expected, _ := project(current)
		c.Ensure(expected == digest, templateConflict("candidate would change an undeclared reviewed Pod setting"))
	}
	b.Policy.StartupProbe, b.Policy.ExecStartupProbe, b.ProbeDigest = nil, nil, ""
	b.ReviewedDigest, b.Policy.ReviewedDigest, b.HasExecStartupProbe = digest, digest, exec
}
