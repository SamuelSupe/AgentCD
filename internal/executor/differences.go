package executor

import (
	"fmt"
	"maps"
	"slices"
	"strings"

	v "agentcd/api/v1alpha1"
)

type correction struct {
	live   *obj
	action v.Action
	patch  v.Patch
}
type observation struct {
	v.Inspection
	changes                 []correction
	deployment              *obj
	ready, serving, gateway bool
}

func (x *observation) add(res v.Resource, o *obj, key string, want, got any, repairable, health bool) {
	uid := ""
	if o != nil {
		uid = string(o.GetUID())
	}
	x.Differences = append(x.Differences, v.Difference{Resource: res, UID: uid, Field: key, Expected: displayField(key, want), Actual: displayField(key, got),
		Fingerprint: v.Digest([]any{want, got}), Repairable: repairable, HealthOnly: health})
	if health {
		x.Health = "Unhealthy"
	} else {
		x.Status = "Drifted"
	}
}

// Never copy arbitrary configuration, headers or Pod specifications into
// the target status. The fingerprint still binds the complete field.
func displayField(field string, value any) string {
	if value == nil {
		return "absent"
	}
	switch field {
	case "envFrom":
		var names []string
		entries, _ := value.([]any)
		for _, raw := range entries {
			m, _ := raw.(M)
			if ref, ok := m["configMapRef"].(M); ok {
				names = append(names, fmt.Sprint(ref["name"]))
			}
			if m["secretRef"] != nil {
				names = append(names, "[secret reference]")
			}
		}
		if len(names) == 0 {
			return "none"
		}
		value = strings.Join(names, ",")
	case "selector":
		if sel, ok := value.(M); ok && len(sel) == 2 && sel[appLabel] != nil && sel[trackLabel] != nil {
			value = fmt.Sprintf("%v/%v", sel[appLabel], sel[trackLabel])
		}
	case "rules":
		var refs []string
		rules, _ := value.([]any)
		for _, raw := range rules {
			rule, _ := raw.(M)
			backends, _ := rule["backendRefs"].([]any)
			for _, b := range backends {
				ref, _ := b.(M)
				refs = append(refs, fmt.Sprintf("%v:%v weight=%v", ref["name"], ref["port"], ref["weight"]))
			}
		}
		if len(refs) > 0 {
			value = strings.Join(refs, ",")
		}
	}
	switch value.(type) {
	case string, int, int32, int64, bool:
		if text := fmt.Sprint(value); len(text) <= 384 {
			return text
		}
	}
	return "sha256:" + v.Digest(value)
}

func unprefixedConfig(container M) string {
	refs, _ := container["envFrom"].([]any)
	name := ""
	for _, raw := range refs {
		entry, _ := raw.(M)
		if entry["prefix"] != nil && entry["prefix"] != "" {
			continue
		}
		if ref, ok := entry["configMapRef"].(M); ok {
			if name != "" {
				return "[multiple]"
			}
			name, _ = ref["name"].(string)
		}
	}
	return name
}

// The Deployment template is intent, not proof of the versions actually
// running. Report bounded aggregates only after checking ReplicaSet owners.
func (x *observation) runningPods(app v.Application, ref v.VersionRef, ready map[string]bool, pods []obj) {
	type revision struct{ image, config string }
	counts := map[revision]v.PodVersion{}
	mismatched := 0
	for i := range pods {
		p := &pods[i]
		if p.GetDeletionTimestamp() != nil {
			continue
		}
		var group revision
		entries, _ := field(p, "spec", "containers").([]any)
		for _, item := range entries {
			c, _ := item.(M)
			if c["name"] == app.Container {
				group.image, _ = c["image"].(string)
				group.config = unprefixedConfig(c)
				break
			}
		}
		if group.image != ref.Image || group.config != ref.ConfigMap {
			mismatched++
		}
		count := counts[group]
		count.Image, count.ConfigMap = displayField("image", group.image), group.config
		if ready[string(p.GetUID())] {
			count.Ready++
		}
		count.Replicas++
		counts[group] = count
	}
	x.Running = slices.SortedFunc(maps.Values(counts), func(a, b v.PodVersion) int {
		if n := strings.Compare(a.Image, b.Image); n != 0 {
			return n
		}
		return strings.Compare(a.ConfigMap, b.ConfigMap)
	})
	if len(x.Running) > 8 {
		others := v.PodVersion{Image: "[other revisions]"}
		for _, r := range x.Running[7:] {
			others.Replicas += r.Replicas
			others.Ready += r.Ready
		}
		x.Running = append(x.Running[:7], others)
	}
	// During rollout, old Pods can remain briefly even after their template
	// has been restored. Wait for them before allowing traffic changes.
	if mismatched > 0 {
		exact := x.ObservedImage == ref.Image && x.ObservedConfig == ref.ConfigMap
		x.add(v.Resource{Kind: "Deployment", Name: ref.Slot.Deployment}, x.deployment, "runningPodMismatch", 0, mismatched, false, !x.ready || !exact)
		x.Health = "Unhealthy"
		x.ready = false
	}
}
