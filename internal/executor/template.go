package executor

import (
	"cmp"
	"context"
	"errors"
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
	if accepted.Policy.Telemetry != nil {
		next.Policy.Telemetry = accepted.Policy.Telemetry.Clone()
	}
	if len(accepted.Policy.ReadonlySecretMounts) > 0 {
		next.Policy.ReadonlySecretMounts = v.CloneSecretMounts(accepted.Policy.ReadonlySecretMounts)
	}
	if len(accepted.SecretMounts) > 0 {
		next.SecretMounts = v.CloneSecretMountBindings(accepted.SecretMounts)
	}
	spec := mapAt(prior, "spec", "template", "spec")
	main := container(prior, app.Container, true)
	prefix := "spec.template.spec.containers[" + app.Container + "]."
	changes := len(p.Differences)
	if probe := cfg.StartupProbe; probe != nil {
		c.Ensure(accepted.Policy.ExecStartupProbe == nil && accepted.ReviewedDigest == "", templateConflict("the verified startup probe cannot be changed"))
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
		c.Ensure(accepted.Policy.StartupProbe == nil && accepted.ReviewedDigest == "", templateConflict("the verified startup probe cannot be changed"))
		if old := accepted.Policy.ExecStartupProbe; old != nil {
			c.Ensure(*old == *probe, templateConflict("the verified startup probe cannot be changed"))
		} else {
			digest, err := workflow.ExecProbeDigest(at[M](main, "startupProbe"))
			c.Ensure(err == nil && digest == probe.Digest, templateConflict("the exec startup probe does not match the reviewed digest"))
			next.Policy.ExecStartupProbe = new(*probe)
			next.ProbeDigest = strings.TrimPrefix(digest, "sha256:")
			next.HasExecStartupProbe = true
			delete(main, "startupProbe")
			p.add(prefix+"startupProbe", "absent", "exec "+digest)
		}
	}
	if mount := cfg.Telemetry; mount != nil {
		c.Ensure(len(accepted.Policy.ReadonlySecretMounts) == 0, templateConflict("cannot replace verified readonlySecretMounts with legacy telemetry"))
		if old := accepted.Policy.Telemetry; old != nil {
			c.Ensure(old.Equal(*mount), templateConflict("the verified telemetry mount cannot be changed"))
		} else {
			next.Policy.Telemetry = mount.Clone()
			next.VolumeDigest = removeAddition(spec, "volumes", mount.VolumeName)
			next.MountDigest = removeAddition(main, "volumeMounts", mount.VolumeName)
			desc := "immutable Secret " + mount.SecretName
			if mount.DefaultMode != nil {
				desc += fmt.Sprintf(" defaultMode=%04o", *mount.DefaultMode)
			}
			if mount.ItemsDigest != "" {
				desc += " itemsDigest=" + mount.ItemsDigest
			}
			p.add("spec.template.spec.volumes["+mount.VolumeName+"]", "absent", desc)
			p.add(prefix+"volumeMounts["+mount.VolumeName+"]", "absent", "readOnly "+mount.MountPath)
		}
	}
	if len(cfg.ReadonlySecretMounts) > 0 {
		acceptedMounts := accepted.Policy.EffectiveSecretMounts()
		acceptedByVol := make(map[string]v.ReadonlySecretMount, len(acceptedMounts))
		for _, old := range acceptedMounts {
			acceptedByVol[old.VolumeName] = old
		}
		// Every previously verified mount must remain declared identically.
		for _, old := range acceptedMounts {
			found := slices.ContainsFunc(cfg.ReadonlySecretMounts, func(cur v.ReadonlySecretMount) bool {
				return cur.Equal(old)
			})
			c.Ensure(found, templateConflict("verified readonlySecretMounts cannot be removed or modified"))
		}
		nextMounts := v.CloneSecretMounts(cfg.ReadonlySecretMounts)
		nextBindings := make([]v.SecretMountBinding, 0, len(nextMounts))
		for _, mount := range nextMounts {
			if _, existed := acceptedByVol[mount.VolumeName]; existed {
				prevBind, ok := accepted.SecretMountBindingFor(mount.VolumeName)
				c.Ensure(ok, templateConflict("missing binding for previously verified Secret mount"))
				nextBindings = append(nextBindings, prevBind)
				continue
			}
			volDig := removeAddition(spec, "volumes", mount.VolumeName)
			mntDig := removeAddition(main, "volumeMounts", mount.VolumeName)
			nextBindings = append(nextBindings, v.SecretMountBinding{
				VolumeName:   mount.VolumeName,
				SecretName:   mount.SecretName,
				VolumeDigest: volDig,
				MountDigest:  mntDig,
			})
			desc := "immutable Secret " + mount.SecretName
			if mount.DefaultMode != nil {
				desc += fmt.Sprintf(" defaultMode=%04o", *mount.DefaultMode)
			}
			if mount.ItemsDigest != "" {
				desc += " itemsDigest=" + mount.ItemsDigest
			}
			p.add("spec.template.spec.volumes["+mount.VolumeName+"]", "absent", desc)
			p.add(prefix+"volumeMounts["+mount.VolumeName+"]", "absent", "readOnly "+mount.MountPath)
		}
		// Migrate cleanly into the generalized multi-mount representation.
		next.Policy.Telemetry = nil
		next.SecretUID, next.VolumeDigest, next.MountDigest = "", "", ""
		next.Policy.ReadonlySecretMounts = nextMounts
		next.SecretMounts = nextBindings
	}
	if cfg.ReviewedDigest != "" {
		c.Ensure(p.previous.Adopted != nil && c.IsHex64(p.previous.Adopted.CoreDigest),
			templateConflict("the adopted baseline has no recorded coreDigest; verify a healthy baseline before reconciling with reviewedDigest"))
		priorCore, perr := deploymentCoreDigest(withoutScale(prior, app.Autoscaling), app.Container, p.previous.VersionEnv)
		c.Ensure(perr == nil && priorCore == p.previous.Adopted.CoreDigest,
			templateConflict("the Deployment changed core, topology, security or unsupported fields outside the reviewed projection"))
		_, liveReviewed, hasExecStartup, lerr := workflow.SplitDeploymentTemplate(mapAt(live, "spec"), app.Container, p.Proposed.VersionEnv)
		c.Ensure(lerr == nil && liveReviewed == cfg.ReviewedDigest,
			templateConflict("the live Deployment does not match the reviewed template digest"))
		next.Policy.StartupProbe = nil
		next.Policy.ExecStartupProbe = nil
		next.ProbeDigest = ""
		next.Policy.ReviewedDigest = cfg.ReviewedDigest
		next.ReviewedDigest = cfg.ReviewedDigest
		next.HasExecStartupProbe = hasExecStartup
		if accepted.ReviewedDigest != cfg.ReviewedDigest {
			p.add("spec.template.reviewedDigest", cmp.Or(accepted.ReviewedDigest, "baseline"), cfg.ReviewedDigest)
		}
	}
	c.Ensure(len(p.Differences) > changes, templateConflict("at least one new template field is required"))
	p.Proposed.Template = &next
	if cfg.ReviewedDigest != "" {
		r := res("Deployment", p.Proposed.Slot.Deployment)
		p.TemplateChange = &v.TemplateChange{PreviousDigest: p.original(r, p.deploymentUID).Digest, ProposedDigest: managedBaseline(r, live, app.Autoscaling).Digest}
	} else {
		p.TemplateChange = &v.TemplateChange{PreviousDigest: v.Digest(mapAt(prior, "spec", "template")), ProposedDigest: v.Digest(mapAt(live, "spec", "template"))}
	}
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

func matchesSingleSecretMount(spec M, mainName string, m v.ReadonlySecretMount, bind v.SecretMountBinding) bool {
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
	if len(volume) != 2 || secret["secretName"] != m.SecretName || v.Digest(volume) != bind.VolumeDigest {
		return false
	}
	expectedMode := 0644
	if m.DefaultMode != nil {
		if !workflow.ValidSecretMountMode(*m.DefaultMode) {
			return false
		}
		expectedMode = *m.DefaultMode
	}
	allowed := M{"secretName": m.SecretName}
	if rawMode, exists := secret["defaultMode"]; exists {
		mode, ok := c.ExactInt(rawMode)
		if !ok || mode != expectedMode {
			return false
		}
		allowed["defaultMode"] = expectedMode
	} else if expectedMode != 0644 {
		return false
	}
	if _, exists := secret["optional"]; exists {
		allowed["optional"] = false
	}
	if m.ItemsDigest != "" {
		rawItems, exists := secret["items"]
		if !exists {
			return false
		}
		digest, err := workflow.SecretMountItemsDigest(rawItems)
		if err != nil || digest != m.ItemsDigest {
			return false
		}
		allowed["items"] = rawItems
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
		v.Digest(mount) == bind.MountDigest
}

func matchesSecretMounts(spec M, mainName string, binding *v.TemplateBinding) bool {
	mounts := binding.Policy.EffectiveSecretMounts()
	bindings := binding.EffectiveSecretMountBindings()
	if len(mounts) == 0 {
		return true
	}
	if len(mounts) != len(bindings) {
		return false
	}
	for i, m := range mounts {
		bind := bindings[i]
		if bind.VolumeName != m.VolumeName || bind.SecretName != m.SecretName ||
			!matchesSingleSecretMount(spec, mainName, m, bind) {
			return false
		}
	}
	return true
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
	if len(binding.Policy.EffectiveSecretMounts()) > 0 {
		return matchesSecretMounts(spec, mainName, binding)
	}
	return binding.Policy.StartupProbe != nil || binding.Policy.ExecStartupProbe != nil
}

func secretHasProjectedKeys(dep *obj, volumeName string, secret *obj) bool {
	if dep == nil || secret == nil {
		return false
	}
	var items []any
	for _, raw := range at[[]any](mapAt(dep, "spec", "template", "spec"), "volumes") {
		item := c.As[M](raw)
		if item["name"] == volumeName {
			items = at[[]any](at[M](item, "secret"), "items")
			break
		}
	}
	if len(items) == 0 {
		return false
	}
	data := at[M](secret.Object, "data")
	if data == nil {
		return false
	}
	for _, raw := range items {
		key, ok := c.As[M](raw)["key"].(string)
		if !ok || key == "" {
			return false
		}
		if val, exists := data[key]; !exists || val == nil {
			return false
		}
	}
	return true
}

// Keep Secret reads out of the generic managed-resource path. The read is
// always by declared name. Neither object data nor API error bodies are used
// in a fingerprint, approval, status or log.
func (k *Kubernetes) verifySecretMounts(ctx context.Context, t v.Target, b *v.TemplateBinding, dep *obj, pods []obj, proof *rebaselineCheck) bool {
	mounts := b.Policy.EffectiveSecretMounts()
	if len(mounts) == 0 {
		return true
	}
	bindings := b.EffectiveSecretMountBindings()
	if len(mounts) != len(bindings) {
		return false
	}
	client := k.Client.Resource(schema.GroupVersionResource{Version: "v1", Resource: "secrets"}).Namespace(t.Namespace)
	for i, m := range mounts {
		if !workflow.Subdomain(m.SecretName) {
			return false
		}
		secret, err := client.Get(ctx, m.SecretName, metav1.GetOptions{})
		if err != nil || secret == nil || del(secret) || uid(secret) == "" || secret.GetName() != m.SecretName ||
			secret.GetNamespace() != t.Namespace || secret.Object["immutable"] != true || secret.GetResourceVersion() == "" {
			return false
		}
		if m.ItemsDigest != "" && !secretHasProjectedKeys(dep, m.VolumeName, secret) {
			return false
		}
		expectedUID := bindings[i].SecretUID
		if proof != nil {
			proof.track(secret)
			_, alreadyBound := c.Deref(proof.previous.Template).SecretMountBindingFor(m.VolumeName)
			if proof.reconcile && !alreadyBound {
				// A fresh Secret cannot prove what an older Pod mounted. The API
				// exposes timestamps at second precision, so ties need external evidence.
				created := secret.GetCreationTimestamp()
				for j := range pods {
					if started := pods[j].GetCreationTimestamp(); !started.IsZero() && created.Unix() > started.Unix() {
						return false
					}
				}
				if expectedUID == "" {
					expectedUID = uid(secret)
					if len(b.SecretMounts) > i {
						b.SecretMounts[i].SecretUID = expectedUID
					} else if b.Policy.Telemetry != nil {
						b.SecretUID = expectedUID
					}
				}
			}
		}
		if uid(secret) != expectedUID {
			return false
		}
	}
	return true
}

func (k *Kubernetes) verifyTemplate(ctx context.Context, t v.Target, ref v.VersionRef, mainName string, dep *obj, pods []obj, report *stableCheck, proof *rebaselineCheck) {
	b := ref.Template
	if b == nil {
		return
	}
	valid := dep != nil
	hasMounts := len(b.Policy.EffectiveSecretMounts()) > 0
	if valid && b.ReviewedDigest != "" {
		_, depReviewed, depExec, err := workflow.SplitDeploymentTemplate(mapAt(dep, "spec"), mainName, ref.VersionEnv)
		depPodReviewed, depPodExec, perr := workflow.ReviewedPodDigest(mapAt(dep, "spec", "template", "spec"), mainName, ref.VersionEnv)
		valid = err == nil && perr == nil &&
			depReviewed == b.ReviewedDigest &&
			depReviewed == b.Policy.ReviewedDigest &&
			depExec == b.HasExecStartupProbe &&
			depPodExec == b.HasExecStartupProbe
		if valid && hasMounts {
			valid = matchesSecretMounts(mapAt(dep, "spec", "template", "spec"), mainName, b)
		}
		depMain := podContainer(&obj{Object: mapAt(dep, "spec", "template", "spec")}, mainName, "containers")
		hasStartupProbe := b.HasExecStartupProbe || depMain != nil && depMain["startupProbe"] != nil
		for i := range pods {
			pod := &pods[i]
			podReviewed, podExec, podErr := workflow.ReviewedPodDigest(mapAt(pod, "spec"), mainName, ref.VersionEnv)
			valid = valid && podErr == nil && podReviewed == depPodReviewed && podExec == b.HasExecStartupProbe
			if valid && hasMounts {
				valid = matchesSecretMounts(mapAt(pod, "spec"), mainName, b)
			}
			if hasStartupProbe && (proof != nil || !del(pod)) {
				status := podContainer(pod, mainName, "status", "containerStatuses")
				valid = valid && status["ready"] == true && at[M](status, "state")["running"] != nil && status["started"] != false
				if b.HasExecStartupProbe {
					valid = valid && status["started"] == true
				}
			}
		}
	} else if valid {
		valid = matchesTemplate(mapAt(dep, "spec", "template", "spec"), mainName, b)
		for i := range pods {
			pod := &pods[i]
			valid = valid && matchesTemplate(mapAt(pod, "spec"), mainName, b)
			if (b.Policy.StartupProbe != nil || b.Policy.ExecStartupProbe != nil) && (proof != nil || !del(pod)) {
				status := podContainer(pod, mainName, "status", "containerStatuses")
				valid = valid && status["ready"] == true && at[M](status, "state")["running"] != nil && status["started"] != false
				if b.Policy.ExecStartupProbe != nil {
					valid = valid && status["started"] == true
				}
			}
		}
	}
	if valid && k.verifySecretMounts(ctx, t, b, dep, pods, proof) {
		return
	}
	if proof != nil {
		c.Check(templateConflict("verify the declared startup probe, reviewed template digest, read-only mount and immutable Secret identity on every backend"))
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
	if t.Undo == nil && t.Action.Type == "deploy" {
		a := t.Action
		c.Ensure(field(dep, "spec", "paused") != true &&
			inheritedEnvFromDigest(container(dep, a.Container, true), a.ConfigMap, a.Secret) == t.Release.Candidate.InheritedEnvFromDigest,
			drift(a.Resource(), "candidate Deployment paused or inherited configuration changed"))
	}
	if t.InRestore && t.Undo == nil && t.Action.Type == "scale" && t.Release.Stable != nil {
		// A cold slot has no running Pods yet. Check the intended template and
		// configuration before starting any replicas, including on a retry.
		ref, cont := t.Release.Stable, taskContainer(t, dep)
		verifyRunningArtifact(*ref, cont, dep, nil, nil)
		verifyDeploymentPin(*ref, cont, dep, t.Release.Candidate.VersionEnv != "" || ref.Adopted == nil)
		k.verifyTemplate(ctx, t.Target, *ref, cont, dep, nil, nil, nil)
		k.verifyDeploymentConfig(ctx, t.Target, ref)
		projected := dep.DeepCopy()
		mapAt(projected, "spec")["replicas"] = int64(ref.Replicas)
		if ref.Adopted != nil {
			r := res("Deployment", ref.Slot.Deployment)
			c.Ensure(unowned(dep, t.Target.App) && slices.Contains(ref.Adopted.Resources, baseline(r, projected)), drift(r, "adopted idle Deployment changed"))
		} else {
			verifyManagedRollbackSpec(t, ref, projected)
		}
		return
	}
	if t.Release.Candidate.Template == nil {
		return
	}
	ref := t.Release.Candidate
	if p := ref.Template.PodTemplate; p != nil {
		// Validate the projected candidate both before and after a write.
		// During undo, compare() checks the exact old and new field values
		// separately, so the remaining reviewed fields must still agree.
		if t.Undo != nil && !t.Undo.Created && t.Undo.Resource.Kind == "Deployment" {
			dep = projectedArtifactPod(dep, t.Undo.Container, p)
		} else if t.Undo == nil && t.Action.Type == "deploy" {
			dep = projectedArtifactPod(dep, t.Action.Container, p)
		}
	}
	if undo := t.Undo; undo != nil {
		// An in-place undo restores the old image without restoring probe or
		// reviewed template fields. Do not start that image with externally
		// changed fields. Deleting a newly created slot already checks its full fingerprint.
		if !undo.Created && undo.Resource.Kind == "Deployment" &&
			(ref.Template.Policy.ExecStartupProbe != nil || ref.Template.ReviewedDigest != "" || ref.Template.HasExecStartupProbe) {
			k.verifyTemplate(ctx, t.Target, ref, undo.Container, dep, nil, nil, nil)
		}
	} else if t.Action.Type == "deploy" {
		k.verifyTemplate(ctx, t.Target, ref, t.Action.Container, dep, nil, nil, nil)
	}
}

// deploymentCoreDigest combines the fail-closed Deployment spec core digest
// with objectDigest-filtered Deployment metadata (labels, annotations minus
// opAnnotation and deployment.kubernetes.io/revision, ownerReferences, and
// finalizers) so metadata mutations can never bypass CoreDigest verification.
func deploymentCoreDigest(dep *obj, mainContainer, versionEnv string) (string, error) {
	if dep == nil {
		return "", templateConflict("missing Deployment")
	}
	specCore, _, _, err := workflow.SplitDeploymentTemplate(mapAt(dep, "spec"), mainContainer, versionEnv)
	if err != nil {
		return "", err
	}
	ann := dep.GetAnnotations()
	delete(ann, opAnnotation)
	delete(ann, "deployment.kubernetes.io/revision")
	if len(ann) == 0 {
		ann = nil
	}
	lbls := dep.GetLabels()
	if len(lbls) == 0 {
		lbls = nil
	}
	owners := dep.GetOwnerReferences()
	if len(owners) == 0 {
		owners = nil
	}
	fins := dep.GetFinalizers()
	if len(fins) == 0 {
		fins = nil
	}
	return v.Digest(M{
		"specCore":        specCore,
		"labels":          lbls,
		"annotations":     ann,
		"ownerReferences": owners,
		"finalizers":      fins,
	}), nil
}

// AdoptedCoreDigest inspects the live adopted Deployment read-only for legacy
// CoreDigest backfill (only when matchesBaseline is true) and drift diagnosis
// triage (reconcilable vs unsupported baseline drift).
func (k *Kubernetes) AdoptedCoreDigest(ctx context.Context, app v.Application, ref v.VersionRef) (coreDigest string, matchesBaseline, reconcilable bool, err error) {
	if ref.Adopted == nil {
		return "", false, false, nil
	}
	r := res("Deployment", ref.Slot.Deployment)
	dep, gerr := k.get(ctx, app.Target, r)
	if gerr != nil || dep == nil || del(dep) {
		return "", false, false, gerr
	}
	if err := c.Try(func() { k.owned(ctx, app.Target, r, dep) }); err != nil {
		return "", false, false, err
	}
	matchesBaseline = slices.Contains(ref.Adopted.Resources, managedBaseline(r, dep, app.Autoscaling))
	coreDigest, err = deploymentCoreDigest(withoutScale(dep, app.Autoscaling), app.Container, ref.VersionEnv)
	if err != nil {
		return "", matchesBaseline, false, err
	}
	if ref.Adopted.CoreDigest == "" {
		return coreDigest, matchesBaseline, false, nil
	}
	if coreDigest == ref.Adopted.CoreDigest {
		return coreDigest, matchesBaseline, true, nil
	}
	if ref.VersionEnv != "" && ref.VersionPin != "" && app.Rebaseline != nil && app.Rebaseline.PreservesBinding(ref) {
		for _, art := range app.Versions {
			if art.Version == ref.Version || art.Image != ref.Image || art.Replicas != ref.Replicas || art.ConfigMap != ref.ConfigMap {
				continue
			}
			newPin := app.Rebaseline.Pin(art.Version)
			if newPin == "" || newPin == ref.VersionPin {
				continue
			}
			prior := dep.DeepCopy()
			cand := ref
			cand.VersionPin = newPin
			reverted := c.Try(func() {
				spec := mapAt(prior, "spec", "template", "spec")
				if ref.InitContainer != "" {
					mainPin, initPin, _ := sharedPins(spec, app.Container, cand)
					mainPin["value"], initPin["value"] = ref.VersionPin, ref.VersionPin
				} else {
					pin := literalPin(container(prior, app.Container, true), ref.VersionEnv, newPin)
					pin["value"] = ref.VersionPin
				}
			}) == nil
			if !reverted {
				continue
			}
			if priorCore, perr := deploymentCoreDigest(withoutScale(prior, app.Autoscaling), app.Container, ref.VersionEnv); perr == nil && priorCore == ref.Adopted.CoreDigest {
				return coreDigest, matchesBaseline, true, nil
			}
		}
	}
	return coreDigest, matchesBaseline, false, nil
}

// AdoptedDrift classifies drift on an adopted stable baseline read-only for
// release_plan triage (Layer 2) and single-approval convergence (Layer 3).
type AdoptedDrift struct {
	NonTopo        bool
	VersionChanged bool
	PreviousDigest string
	LiveReviewed   string
	HasExecStartup bool
	LiveDigest     string
	UpdatedStable  v.VersionRef
}

// InspectAdoptedDrift verifies read-only whether an adopted baseline drifted
// exclusively on the 5 bounded non-topological Deployment fields while every
// immutable core/topology/security/metadata field, Service, ConfigMap, Route,
// telemetry Secret, version pin, and serving Pod remains healthy and verified.
func (k *Kubernetes) InspectAdoptedDrift(ctx context.Context, app v.Application, ref v.VersionRef) (out AdoptedDrift, err error) {
	if ref.Adopted == nil || !c.IsHex64(ref.Adopted.CoreDigest) {
		return out, nil
	}
	revisions := map[string]string{}
	var dep *obj
	var oldDep v.Baseline
	var depRes v.Resource
	svcsByName := map[string]*obj{}
	var cfgObj, routeObj *obj

	if verr := c.Try(func() {
		for _, b := range ref.Adopted.Resources {
			row, bstate, ok := k.bindingOf(ctx, app.Target, b.Resource)
			c.Ensure(ok && bstate.UID == b.UID && bstate.RetiredUID == "", drift(b.Resource, "adopted binding changed"))
			revisions["binding/"+row.Name] = v.Digest([]any{row.UID, row.Version, bstate})
			o := k.getOpt(ctx, app.Target, b.Resource)
			c.Ensure(unowned(o, app.Target.App) && uid(o) == b.UID, drift(b.Resource, "adopted resource missing or replaced"))
			revisions[o.GetKind()+"/"+o.GetName()] = v.Digest([]any{uid(o), o.GetGeneration(), o.GetResourceVersion()})
			switch b.Resource.Kind {
			case "Deployment":
				c.Ensure(b.Resource.Name == ref.Slot.Deployment, drift(b.Resource, "unexpected adopted Deployment slot"))
				dep, oldDep, depRes = o, b, b.Resource
				if ct := container(o, app.Container, false); ct != nil {
					if at[string](ct, "image") != ref.Image {
						out.VersionChanged = true
					} else if ref.VersionEnv != "" && ref.VersionPin != "" {
						if c.Try(func() { verifyDeploymentPin(ref, app.Container, o, strictVersionPin(app, ref)) }) != nil {
							out.VersionChanged = true
						}
					}
				}
			default:
				c.Ensure(managedBaseline(b.Resource, o, app.Autoscaling) == b, drift(b.Resource, "adopted non-Deployment resource changed"))
				switch b.Resource.Kind {
				case v.HorizontalPodAutoscaler, v.ScaledObject:
					c.Ensure(app.Autoscaling != nil && app.Autoscaling.Resource() == b.Resource, drift(b.Resource, "undeclared autoscaler"))
					validateScaler(app.Target, *app.Autoscaling, o, ref.Slot.Deployment, app.MinReady, app.Risk.MaxReplicas)
					k.checkScalerPeers(ctx, app.Target, *app.Autoscaling, o, app.Slots[0].Deployment, app.Slots[1].Deployment)
				case "Service":
					sel := mapAt(o, "spec", "selector")
					selDig := v.Digest(sel)
					c.Ensure(selDig == ref.Adopted.SelectorDigestFor(b.Resource.Name) &&
						bstate.Original != nil && bstate.Original.SelectorDigest == selDig,
						drift(b.Resource, "adopted Service selector changed"))
					svcsByName[b.Resource.Name] = o
				case "ConfigMap":
					cfgObj = o
				case "HTTPRoute":
					routeObj = o
				}
			}
		}
		c.Ensure(dep != nil, drift(res("Deployment", ref.Slot.Deployment), "missing adopted Deployment"))
		for _, b := range ref.Adopted.Resources {
			if b.Resource.Kind == "Service" {
				_, bstate, ok := k.bindingOf(ctx, app.Target, b.Resource)
				c.Ensure(ok && bstate.Original != nil && bstate.Original.DeploymentUID == uid(dep), drift(b.Resource, "Service no longer bound to adopted Deployment"))
			}
		}
		c.Ensure(depReady(dep), drift(depRes, "adopted Deployment is not ready or is paused"))
		liveReplicas := ref.Replicas
		if app.Autoscaling != nil {
			n := int(integer(dep, "spec", "replicas"))
			c.Ensure(n >= app.MinReady && n <= app.Risk.MaxReplicas, drift(depRes, "live capacity outside application limits"))
			liveReplicas = n
		}
		liveDepBase := managedBaseline(depRes, dep, app.Autoscaling)
		c.Ensure(liveDepBase != oldDep, drift(depRes, "adopted Deployment did not drift"))
		for key, want := range map[string]string{appLabel: app.Target.App, trackLabel: ref.Slot.Track, instanceLabel: depRes.Name} {
			label := textAt(dep, "spec", "template", "metadata", "labels", key)
			c.Ensure(label == "" || label == want, drift(depRes, "Pod labels conflict with declared slot"))
		}
		depAct := v.Action{Type: "deploy", Name: depRes.Name, Image: ref.Image, Container: app.Container, Replicas: &liveReplicas, Track: ref.Slot.Track, ConfigMap: ref.ConfigMap, Secret: app.Secret}
		if len(app.Ports) > 0 {
			depAct.Ports = app.Ports
		} else {
			depAct.Port = app.Port
		}
		fields := desired(dep, app.Target, depAct, "", false, "")
		delete(fields, "track")
		delete(fields, "application")
		compare(dep, app.Container, fields)
		var legacyNamed string
		if len(app.Ports) == 0 {
			cp := one(container(dep, app.Container, false), "ports", false)
			c.Ensure(cp != nil && cp["protocol"] == "TCP", drift(depRes, "container port must be TCP"))
			legacyNamed = at[string](cp, "name")
		}
		coreDig, cerr := deploymentCoreDigest(withoutScale(dep, app.Autoscaling), app.Container, ref.VersionEnv)
		c.Ensure(cerr == nil && coreDig == ref.Adopted.CoreDigest, drift(depRes, "adopted Deployment core changed"))
		_, liveReviewed, hasExec, serr := workflow.SplitDeploymentTemplate(mapAt(dep, "spec"), app.Container, ref.VersionEnv)
		c.Ensure(serr == nil && workflow.SHA256Digest(liveReviewed), drift(depRes, "invalid reviewed template projection"))

		nextTemplate := c.Deref(ref.Template)
		if nextTemplate.Policy.Telemetry != nil {
			nextTemplate.Policy.Telemetry = nextTemplate.Policy.Telemetry.Clone()
		}
		if len(nextTemplate.Policy.ReadonlySecretMounts) > 0 {
			nextTemplate.Policy.ReadonlySecretMounts = v.CloneSecretMounts(nextTemplate.Policy.ReadonlySecretMounts)
		}
		if len(nextTemplate.SecretMounts) > 0 {
			nextTemplate.SecretMounts = v.CloneSecretMountBindings(nextTemplate.SecretMounts)
		}
		nextTemplate.Policy.StartupProbe = nil
		nextTemplate.Policy.ExecStartupProbe = nil
		nextTemplate.ProbeDigest = ""
		nextTemplate.Policy.ReviewedDigest = liveReviewed
		nextTemplate.ReviewedDigest = liveReviewed
		nextTemplate.HasExecStartupProbe = hasExec

		nextAdopted := *ref.Adopted
		nextAdopted.Resources = slices.Clone(ref.Adopted.Resources)
		for i := range nextAdopted.Resources {
			if nextAdopted.Resources[i].Resource == depRes {
				nextAdopted.Resources[i] = liveDepBase
			}
		}
		updated := ref
		updated.Adopted = &nextAdopted
		updated.Template = &nextTemplate

		svcsSpec := app.EffectiveServices()
		svcs := make([]*obj, 0, len(svcsSpec))
		for _, svcSpec := range svcsSpec {
			svc := svcsByName[svcSpec.Name]
			sr := res("Service", svcSpec.Name)
			c.Ensure(svc != nil, drift(sr, "missing adopted Service"))
			sel, wantPorts := mapAt(svc, "spec", "selector"), app.ServicePorts(svcSpec.Name)
			c.Ensure(len(sel) > 0 && isSupportedService(svc, true) && matchServicePorts(svc, wantPorts, legacyNamed), drift(sr, "Service mismatch"))
			ready, selected, owners := k.selectedPods(ctx, app.Target, sel, uid(dep))
			c.Ensure(len(ready) == liveReplicas && len(selected) == liveReplicas, drift(sr, "serving backends not fully ready"))
			for i := range selected {
				p := &selected[i]
				revisions["Pod/"+p.GetName()] = v.Digest([]any{uid(p), p.GetResourceVersion()})
				if rs := owners[owner(p, "ReplicaSet")]; rs != nil {
					revisions["ReplicaSet/"+rs.GetName()] = v.Digest([]any{uid(rs), rs.GetGeneration(), rs.GetResourceVersion()})
				}
			}
			verifyRunningArtifact(updated, app.Container, dep, selected, nil)
			k.verifyTemplate(ctx, app.Target, updated, app.Container, dep, selected, nil, nil)
			verifyRunningPin(ref, app.Container, dep, selected, nil, strictVersionPin(app, ref))
			k.verifyEndpoints(ctx, app.Target, svc, liveReplicas, ready, wantPorts, nil)
			svcs = append(svcs, svc)
		}
		if binds := nextTemplate.EffectiveSecretMountBindings(); len(binds) > 0 {
			secClient := k.Client.Resource(schema.GroupVersionResource{Version: "v1", Resource: "secrets"}).Namespace(app.Target.Namespace)
			for _, bind := range binds {
				sec, gerr := secClient.Get(ctx, bind.SecretName, metav1.GetOptions{})
				c.Ensure(gerr == nil && sec != nil && !del(sec) && uid(sec) == bind.SecretUID, drift(depRes, "read-only Secret mount unverified"))
				revisions["Secret/"+sec.GetName()] = v.Digest([]any{uid(sec), sec.GetResourceVersion()})
			}
		}
		if ref.ConfigMap != "" {
			c.Ensure(cfgObj != nil && matchesConfig(cfgObj, ref.ConfigDigest), drift(res("ConfigMap", ref.ConfigMap), "adopted ConfigMap mismatch"))
		}
		if app.Route != nil {
			c.Ensure(routeObj != nil, drift(res("HTTPRoute", app.Route.Name), "missing adopted HTTPRoute"))
			gw, gerr := k.programmedGateway(ctx, app.Target, app.Route.Gateway)
			c.Check(gerr)
			revisions["Gateway/"+gw.GetName()] = v.Digest([]any{uid(gw), gw.GetGeneration(), gw.GetResourceVersion()})
			stableRoute(app, routeObj)
		}
		idle := c.Pick(app.Slots[0] == ref.Slot, app.Slots[1], app.Slots[0])
		cloneAct := v.Action{Type: "deploy", Name: idle.Deployment, Track: idle.Track, Container: app.Container}
		if len(app.Ports) > 0 {
			cloneAct.Ports = app.Ports
		} else {
			cloneAct.Port = app.Port
		}
		cloneSlot(dep, svcs, app.Target, cloneAct)

		prevDigest := ""
		if ref.Template != nil {
			prevDigest = cmp.Or(ref.Template.ReviewedDigest, c.Deref(ref.Template.Policy.ExecStartupProbe).Digest)
		}
		if prevDigest == "" {
			prevDigest = "sha256:" + oldDep.Digest
		}
		out.NonTopo = true
		out.PreviousDigest = prevDigest
		out.LiveReviewed = liveReviewed
		out.HasExecStartup = hasExec
		out.UpdatedStable = updated
		out.LiveDigest = v.Digest([]any{revisions, nextAdopted, liveReviewed})
	}); verr != nil {
		var fault *v.Error
		if ctx.Err() != nil || !errors.As(verr, &fault) {
			return out, verr
		}
		return out, nil
	}
	return out, nil
}
