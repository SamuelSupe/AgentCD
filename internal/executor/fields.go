package executor

import (
	"fmt"

	v "agentcd/api/v1alpha1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

func initial(t v.Target, a v.Action) *obj {
	r := a.Resource()
	o := &obj{Object: M{}}
	o.SetAPIVersion(resources[r.Kind].GroupVersion().String())
	o.SetKind(r.Kind)
	o.SetName(r.Name)
	o.SetNamespace(t.Namespace)
	o.SetLabels(map[string]string{appLabel: t.App})
	switch a.Type {
	case "deploy":
		labels := M{appLabel: t.App, instanceLabel: a.Name}
		container := a.Container
		if container == "" {
			container = "app"
		}
		o.Object["spec"] = M{
			"selector": M{"matchLabels": M{appLabel: t.App, instanceLabel: a.Name}},
			"template": M{
				"metadata": M{"labels": labels},
				"spec": M{
					"automountServiceAccountToken": false,
					"securityContext":              M{"runAsNonRoot": true, "seccompProfile": M{"type": "RuntimeDefault"}},
					"containers": []any{M{
						"name": container, "imagePullPolicy": "IfNotPresent",
						"securityContext": M{"allowPrivilegeEscalation": false, "capabilities": M{"drop": []any{"ALL"}}},
						"ports":           []any{M{"name": "http", "containerPort": int64(a.Port), "protocol": "TCP"}},
						"readinessProbe":  M{"tcpSocket": M{"port": "http"}, "periodSeconds": int64(2), "timeoutSeconds": int64(1)},
					}},
				},
			},
		}
	case "traffic":
		o.Object["spec"] = M{}
	case "service":
		o.Object["spec"] = M{"type": "ClusterIP", "ports": []any{M{"name": "http", "protocol": "TCP"}}}
	case "ingress":
		o.Object["spec"] = M{"rules": []any{M{"http": M{"paths": []any{M{"pathType": "Prefix", "backend": M{"service": M{"port": M{}}}}}}}}}
	case "config":
		o.Object["immutable"] = true
		o.Object["data"] = canonical(a.Data)
	}
	return o
}

func desired(o *obj, t v.Target, a v.Action, id string, creating bool) (v.Patch, error) {
	p := v.Patch{}
	switch a.Type {
	case "deploy":
		p["track"] = a.Track
		p["application"] = t.App
		p["image"] = a.Image
		p["replicas"] = int64(*a.Replicas)
		p["containerPort"] = int64(a.Port)
		if a.ConfigMap != "" || a.Secret != "" {
			refs, err := references(o, a)
			if err != nil {
				return nil, err
			}
			p["envFrom"] = refs
		}
	case "configure":
		refs, err := references(o, a)
		if err != nil {
			return nil, err
		}
		p["envFrom"] = refs
	case "scale":
		p["replicas"] = int64(*a.Replicas)
	case "image":
		p["image"] = a.Image
	case "restart":
		p["restart"] = id
	case "config":
		if !creating {
			return nil, v.Err(409, "CONFIG_VERSION_EXISTS", "use a new versioned ConfigMap name")
		}
		p["configDigest"] = v.Digest(a.Data)
	case "service":
		if typ := textAt(o, "spec", "type"); typ != "" && typ != "ClusterIP" {
			return nil, v.Err(422, "UNSUPPORTED_RESOURCE", "service must be ClusterIP")
		}
		p["selector"] = M{appLabel: t.App, trackLabel: a.Track}
		p["port"] = int64(a.Port)
		p["targetPort"] = int64(a.Port)
		if a.TargetPort != 0 {
			p["targetPort"] = int64(a.TargetPort)
		}
	case "traffic":
		return routePatch(o, a, creating)
	case "ingress":
		p["host"] = a.Host
		p["path"] = a.Path
		p["service"] = a.Service
		p["backendPort"] = int64(a.Port)
		if a.Class != "" {
			p["class"] = a.Class
		}
	default:
		return nil, v.Err(422, "INVALID_ACTION", "unsupported resource operation")
	}
	return p, nil
}
func containerMap(o *obj, name string) (M, error) {
	containers, _ := field(o, "spec", "template", "spec", "containers").([]any)
	for _, c := range containers {
		m, _ := c.(M)
		if (name == "" && len(containers) == 1) || (name != "" && m["name"] == name) {
			return m, nil
		}
	}
	return nil, v.Err(422, "INVALID_CONTAINER", "specify an existing container on %s", o.GetName())
}
func references(o *obj, a v.Action) ([]any, error) {
	c, err := containerMap(o, a.Container)
	if err != nil {
		return nil, err
	}
	current, _ := c["envFrom"].([]any)
	refs := append([]any(nil), current...)
	for _, source := range []struct{ key, value string }{{"configMapRef", a.ConfigMap}, {"secretRef", a.Secret}} {
		if source.value == "" {
			continue
		}
		idx := -1
		for i, f := range refs {
			m, _ := f.(M)
			if m[source.key] != nil && (m["prefix"] == nil || m["prefix"] == "") {
				if idx >= 0 {
					return nil, v.Err(422, "AMBIGUOUS_REFERENCE", "multiple unprefixed %s entries", source.key)
				}
				idx = i
			}
		}
		if idx == -1 {
			refs = append(refs, M{source.key: M{"name": source.value}})
		} else {
			entry := canonical(refs[idx]).(M)
			ref, _ := entry[source.key].(M)
			if ref == nil {
				return nil, v.Err(422, "INVALID_REFERENCE", "malformed %s", source.key)
			}
			ref["name"] = source.value
			refs[idx] = entry
		}
	}
	return refs, nil
}
func one(m M, key string) (M, error) {
	l, _ := m[key].([]any)
	if len(l) != 1 {
		return nil, v.Err(422, "UNSUPPORTED_RESOURCE", "expected a single %s entry", key)
	}
	item, _ := l[0].(M)
	if item == nil {
		return nil, v.Err(422, "UNSUPPORTED_RESOURCE", "invalid %s entry", key)
	}
	return item, nil
}

// slot locates precisely the fields owned by this operation. Sibling fields
// (annotations, probes, ports and other containers) remain on the live object.
func slot(o *obj, container, key string, write bool) (M, string, error) {
	spec, _ := o.Object["spec"].(M)
	if spec == nil {
		return nil, "", v.Err(422, "UNSUPPORTED_RESOURCE", "missing spec")
	}
	switch key {
	case "image", "envFrom", "containerPort":
		c, err := containerMap(o, container)
		if err != nil {
			return nil, "", err
		}
		if key == "containerPort" {
			port, err := one(c, "ports")
			return port, key, err
		}
		return c, key, nil
	case "replicas", "selector", "rules", "parentRefs", "hostnames":
		return spec, key, nil
	case "track", "application", "restart":
		sub, attr := "labels", trackLabel
		if key == "application" {
			attr = appLabel
		}
		if key == "restart" {
			sub, attr = "annotations", restartAnnotation
		}
		meta, _ := field(o, "spec", "template", "metadata").(M)
		if meta == nil && write {
			if err := unstructured.SetNestedMap(o.Object, M{}, "spec", "template", "metadata"); err != nil {
				return nil, "", err
			}
			meta, _ = field(o, "spec", "template", "metadata").(M)
		}
		d, _ := meta[sub].(M)
		if d == nil && write {
			d = M{}
			meta[sub] = d
		}
		return d, attr, nil
	case "port", "targetPort":
		p, err := one(spec, "ports")
		return p, key, err
	case "class":
		return spec, "ingressClassName", nil
	case "host", "path", "service", "backendPort":
		rule, err := one(spec, "rules")
		if err != nil {
			return nil, "", err
		}
		if key == "host" {
			return rule, key, nil
		}
		http, _ := rule["http"].(M)
		p, err := one(http, "paths")
		if err != nil {
			return nil, "", err
		}
		if key == "path" {
			return p, key, nil
		}
		backend, _ := p["backend"].(M)
		svc, _ := backend["service"].(M)
		port, _ := svc["port"].(M)
		if svc == nil || port == nil || port["name"] != nil {
			return nil, "", v.Err(422, "UNSUPPORTED_RESOURCE", "Ingress must use a numbered Service backend")
		}
		if key == "service" {
			return svc, "name", nil
		}
		return port, "number", nil
	}
	return nil, "", fmt.Errorf("unrecognized managed field %s", key)
}

func values(o *obj, container string, keys v.Patch) (v.Patch, error) {
	out := v.Patch{}
	for key := range keys {
		if key == "configDigest" {
			out[key] = v.Digest(o.Object["data"])
			continue
		}
		m, name, err := slot(o, container, key, false)
		if err != nil {
			return nil, err
		}
		out[key] = m[name]
	}
	return out, nil
}

func apply(o *obj, container string, patch v.Patch) error {
	for k, value := range patch {
		if k == "configDigest" {
			continue
		}
		m, name, err := slot(o, container, k, true)
		if err != nil {
			return err
		}
		if value == nil {
			delete(m, name)
		} else {
			m[name] = canonical(value)
		}
	}
	return nil
}
