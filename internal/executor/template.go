package executor

import (
	"cmp"
	"context"
	"fmt"
	"maps"
	"path"
	"slices"
	"strings"

	v "agentcd/api/v1alpha1"
	c "agentcd/internal/contract"
	"agentcd/internal/workflow"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

func templateConflict(reason string) error {
	return v.Err(409, "TEMPLATE_CONFLICT", "%s", reason)
}

// Only additions can be proved from a prior fingerprint without storing the
// old manifest. Existing accepted fields are carried forward independently of
// the current policy and may not be replaced by a new declaration.
func (p *rebaselineCheck) templateAdditions(app v.Application, prior, live *obj) {
	cfg := app.TemplateReconciliation
	c.Ensure(cfg != nil && workflow.ValidateTemplatePolicy(app) == nil, templateConflict("declare the expected template additions using a valid policy"))
	accepted := c.Deref(p.previous.Template)
	next := accepted
	spec := mapAt(prior, "spec", "template", "spec")
	main := container(prior, app.Container, true)
	prefix := "spec.template.spec.containers[" + app.Container + "]."
	changes := len(p.Differences)
	if probe := cfg.StartupProbe; probe != nil {
		c.Ensure(accepted.Policy.ExecStartupProbe == nil, templateConflict("the verified startup probe cannot be changed"))
		if old := accepted.Policy.StartupProbe; old != nil {
			c.Ensure(*old == *probe, templateConflict("the verified startup probe cannot be changed"))
		} else {
			next.Policy.StartupProbe = new(*probe)
			next.ProbeDigest = v.Digest(main["startupProbe"])
			delete(main, "startupProbe")
			p.add(prefix+"startupProbe", "absent", fmt.Sprintf("HTTP GET %s on port %d, initialDelaySeconds=%d timeoutSeconds=%d periodSeconds=%d failureThreshold=%d",
				probe.Path, probe.Port, probe.InitialDelaySeconds, cmp.Or(probe.TimeoutSeconds, 1), cmp.Or(probe.PeriodSeconds, 10), cmp.Or(probe.FailureThreshold, 3)))
		}
	}
	if probe := cfg.ExecStartupProbe; probe != nil {
		c.Ensure(accepted.Policy.StartupProbe == nil, templateConflict("the verified startup probe cannot be changed"))
		if old := accepted.Policy.ExecStartupProbe; old != nil {
			c.Ensure(*old == *probe, templateConflict("the verified startup probe cannot be changed"))
		} else {
			digest, err := workflow.ExecProbeDigest(at[M](main, "startupProbe"))
			c.Ensure(err == nil && digest == probe.Digest, templateConflict("the exec startup probe does not match the reviewed digest"))
			next.Policy.ExecStartupProbe = new(*probe)
			next.ProbeDigest = strings.TrimPrefix(digest, "sha256:")
			delete(main, "startupProbe")
			p.add(prefix+"startupProbe", "absent", "exec "+digest)
		}
	}
	if mount := cfg.Telemetry; mount != nil {
		if old := accepted.Policy.Telemetry; old != nil {
			c.Ensure(*old == *mount, templateConflict("the verified telemetry mount cannot be changed"))
		} else {
			next.Policy.Telemetry = new(*mount)
			next.VolumeDigest = removeAddition(spec, "volumes", mount.VolumeName)
			next.MountDigest = removeAddition(main, "volumeMounts", mount.VolumeName)
			p.add("spec.template.spec.volumes["+mount.VolumeName+"]", "absent", "immutable Secret "+mount.SecretName)
			p.add(prefix+"volumeMounts["+mount.VolumeName+"]", "absent", "readOnly "+mount.MountPath)
		}
	}
	c.Ensure(len(p.Differences) > changes, templateConflict("at least one new template field is required"))
	p.Proposed.Template = &next
	p.TemplateChange = &v.TemplateChange{PreviousDigest: v.Digest(mapAt(prior, "spec", "template")), ProposedDigest: v.Digest(mapAt(live, "spec", "template"))}
}

func removeAddition(parent M, key, name string) string {
	items := at[[]any](parent, key)
	i := slices.IndexFunc(items, func(raw any) bool { return c.As[M](raw)["name"] == name })
	c.Ensure(i >= 0, templateConflict("the declared volume and read-only mount are both required"))
	digest := v.Digest(items[i])
	if len(items) == 1 {
		delete(parent, key)
	} else {
		parent[key] = slices.Delete(items, i, i+1)
	}
	return digest
}

// Normalize only Kubernetes defaults. Whole-object equality also rejects
// exec, headers, custom hosts, alternate volume sources and subPath.
func matchesStartupProbe(raw M, probe *v.HTTPStartupProbe) bool {
	if raw == nil || at[M](raw, "httpGet") == nil {
		return false
	}
	get := M{"scheme": "HTTP"}
	maps.Copy(get, at[M](raw, "httpGet"))
	got := M{"initialDelaySeconds": 0, "timeoutSeconds": 1, "periodSeconds": 10, "successThreshold": 1, "failureThreshold": 3}
	maps.Copy(got, raw)
	got["httpGet"] = get
	return v.JSONEqual(got, M{
		"httpGet":             M{"scheme": "HTTP", "port": probe.Port, "path": probe.Path},
		"initialDelaySeconds": probe.InitialDelaySeconds, "timeoutSeconds": cmp.Or(probe.TimeoutSeconds, 1),
		"periodSeconds": cmp.Or(probe.PeriodSeconds, 10), "successThreshold": 1, "failureThreshold": cmp.Or(probe.FailureThreshold, 3),
	})
}

func matchesTelemetry(spec M, mainName string, binding *v.TemplateBinding) bool {
	m := binding.Policy.Telemetry
	var volume, mount M
	for _, raw := range at[[]any](spec, "volumes") {
		item := c.As[M](raw)
		if item["name"] == m.VolumeName {
			if volume != nil {
				return false
			}
			volume = item
		} else if at[M](item, "secret")["secretName"] == m.SecretName {
			return false
		}
		for _, source := range at[[]any](at[M](item, "projected"), "sources") {
			if at[M](c.As[M](source), "secret")["name"] == m.SecretName {
				return false
			}
		}
	}
	secret := at[M](volume, "secret")
	if len(volume) != 2 || secret["secretName"] != m.SecretName || v.Digest(volume) != binding.VolumeDigest {
		return false
	}
	allowed := M{"secretName": m.SecretName}
	if _, exists := secret["defaultMode"]; exists {
		allowed["defaultMode"] = 0644
	}
	if _, exists := secret["optional"]; exists {
		allowed["optional"] = false
	}
	if !v.JSONEqual(secret, allowed) {
		return false
	}
	for _, group := range []string{"containers", "initContainers", "ephemeralContainers"} {
		for _, item := range at[[]any](spec, group) {
			ct := c.As[M](item)
			main := group == "containers" && ct["name"] == mainName
			for _, raw := range at[[]any](ct, "volumeMounts") {
				entry := c.As[M](raw)
				if entry["name"] == m.VolumeName {
					if !main || mount != nil {
						return false
					}
					mount = entry
				} else if other := path.Clean(at[string](entry, "mountPath")); main &&
					(other == "/" || strings.HasPrefix(m.MountPath+"/", other+"/") || strings.HasPrefix(other+"/", m.MountPath+"/")) {
					return false
				}
			}
			for _, raw := range at[[]any](ct, "volumeDevices") {
				if c.As[M](raw)["name"] == m.VolumeName {
					return false
				}
			}
			for _, raw := range at[[]any](ct, "envFrom") {
				if at[M](c.As[M](raw), "secretRef")["name"] == m.SecretName {
					return false
				}
			}
			for _, raw := range at[[]any](ct, "env") {
				if at[M](at[M](c.As[M](raw), "valueFrom"), "secretKeyRef")["name"] == m.SecretName {
					return false
				}
			}
		}
	}
	return v.JSONEqual(mount, M{"name": m.VolumeName, "readOnly": true, "mountPath": m.MountPath}) &&
		v.Digest(mount) == binding.MountDigest
}

func matchesTemplate(spec M, mainName string, binding *v.TemplateBinding) bool {
	main := podContainer(&obj{Object: spec}, mainName, "containers")
	if main == nil {
		return false
	}
	if probe := binding.Policy.StartupProbe; probe != nil {
		raw := at[M](main, "startupProbe")
		if !matchesStartupProbe(raw, probe) || v.Digest(raw) != binding.ProbeDigest {
			return false
		}
	}
	if probe := binding.Policy.ExecStartupProbe; probe != nil {
		digest, err := workflow.ExecProbeDigest(at[M](main, "startupProbe"))
		if err != nil || digest != probe.Digest || digest != "sha256:"+binding.ProbeDigest {
			return false
		}
	}
	if binding.Policy.Telemetry != nil {
		return matchesTelemetry(spec, mainName, binding)
	}
	return binding.Policy.StartupProbe != nil || binding.Policy.ExecStartupProbe != nil
}

// Keep Secret reads out of the generic managed-resource path. The read is
// always by declared name. Neither object data nor API error bodies are used
// in a fingerprint, approval, status or log.
func (k *Kubernetes) verifyTelemetry(ctx context.Context, t v.Target, b *v.TemplateBinding, pods []obj, proof *rebaselineCheck) bool {
	m := b.Policy.Telemetry
	if m == nil {
		return true
	}
	if !workflow.Subdomain(m.SecretName) {
		return false
	}
	client := k.Client.Resource(schema.GroupVersionResource{Version: "v1", Resource: "secrets"}).Namespace(t.Namespace)
	secret, err := client.Get(ctx, m.SecretName, metav1.GetOptions{})
	if err != nil || secret == nil || del(secret) || uid(secret) == "" || secret.GetName() != m.SecretName ||
		secret.GetNamespace() != t.Namespace || secret.Object["immutable"] != true || secret.GetResourceVersion() == "" {
		return false
	}
	if proof != nil {
		proof.track(secret)
		if proof.reconcile && c.Deref(proof.previous.Template).Policy.Telemetry == nil {
			// A fresh Secret cannot prove what an older Pod mounted. The API
			// exposes timestamps at second precision, so ties need external evidence.
			created := secret.GetCreationTimestamp()
			for i := range pods {
				if started := pods[i].GetCreationTimestamp(); !started.IsZero() && created.Unix() > started.Unix() {
					return false
				}
			}
			if b.SecretUID == "" {
				b.SecretUID = uid(secret)
			}
		}
	}
	return uid(secret) == b.SecretUID
}

func (k *Kubernetes) verifyTemplate(ctx context.Context, t v.Target, ref v.VersionRef, mainName string, dep *obj, pods []obj, report *stableCheck, proof *rebaselineCheck) {
	b := ref.Template
	if b == nil {
		return
	}
	valid := dep != nil && matchesTemplate(mapAt(dep, "spec", "template", "spec"), mainName, b)
	for i := range pods {
		pod := &pods[i]
		valid = valid && matchesTemplate(mapAt(pod, "spec"), mainName, b)
		if b.Policy.StartupProbe != nil || b.Policy.ExecStartupProbe != nil {
			status := podContainer(pod, mainName, "status", "containerStatuses")
			valid = valid && status["ready"] == true && at[M](status, "state")["running"] != nil && status["started"] != false
			if b.Policy.ExecStartupProbe != nil {
				valid = valid && status["started"] == true
			}
		}
	}
	if valid && k.verifyTelemetry(ctx, t, b, pods, proof) {
		return
	}
	if proof != nil {
		c.Check(templateConflict("verify the declared startup probe, read-only mount and immutable Secret identity on every backend"))
	}
	r := res("Deployment", ref.Slot.Deployment)
	if report != nil {
		report.diff(true, r, dep, "runningTemplate", "confirmed", "unverified", false, false)
		report.ObservedVersion, report.Health, report.ready = "", "Unhealthy", false
	}
	c.Check(drift(r, "the confirmed template or immutable Secret no longer verifies"))
}

// A first candidate clones the adopted template. Existing slots are patched
// in place and must already carry the same safeguards before a deploy.
func (k *Kubernetes) verifyDeploymentTemplate(ctx context.Context, t *Task, dep *obj) {
	if t.Release == nil {
		return
	}
	if t.InRestore && t.Undo == nil && t.Action.Type == "scale" && t.Release.Stable != nil && t.Release.Stable.Template != nil {
		k.verifyTemplate(ctx, t.Target, *t.Release.Stable, t.ApplicationContainer, dep, nil, nil, nil)
		return
	}
	if t.Release.Candidate.Template == nil {
		return
	}
	ref := t.Release.Candidate
	if undo := t.Undo; undo != nil {
		// An in-place undo restores the old image without restoring probe
		// fields. Do not start that image with an externally changed command.
		// Deleting a newly created slot already requires its full fingerprint.
		if !undo.Created && undo.Resource.Kind == "Deployment" && ref.Template.Policy.ExecStartupProbe != nil {
			k.verifyTemplate(ctx, t.Target, ref, undo.Container, dep, nil, nil, nil)
		}
	} else if t.Action.Type == "deploy" {
		k.verifyTemplate(ctx, t.Target, ref, t.Action.Container, dep, nil, nil, nil)
	}
}
