package executor

import (
	"context"
	"fmt"
	"maps"
	"slices"

	v "agentcd/api/v1alpha1"
	c "agentcd/internal/contract"
	"agentcd/internal/policy"
)

// Reuse the adoption reads so the digest, readiness checks and proposed
// fingerprints all describe the same objects. No adoption claims are created.
func (k *Kubernetes) InspectRebaseline(ctx context.Context, app v.Application, previous v.VersionRef, version string) (out v.RebaselineObservation, err error) {
	defer c.Catch(&err)
	c.Ensure(previous.Adopted != nil && version != "" && version != previous.Version, v.Err(409, "REBASELINE_CONFLICT", "choose a new version for an adopted stable application"))
	proof := rebaselineCheck{previous: previous, revisions: map[string]string{}}
	ref := k.inspectAdoption(ctx, app, version, &proof)
	c.Ensure(len(previous.Adopted.Resources) == len(ref.Adopted.Resources), v.Err(409, "REBASELINE_CONFLICT", "the adopted resource set changed"))
	for _, b := range ref.Adopted.Resources {
		old := proof.original(b.Resource, b.UID)
		c.Ensure(b.Resource.Kind == "Deployment" || b == old, v.Err(409, "REBASELINE_CONFLICT", "%s changed outside the application artifact", b.Resource))
		row, binding, ok := k.bindingOf(ctx, app.Target, b.Resource)
		c.Ensure(ok && binding.UID == b.UID && binding.RetiredUID == "", v.Err(409, "OWNERSHIP_CONFLICT", "%s is no longer bound to the adopted UID", b.Resource))
		if b.Resource.Kind == "Service" {
			selector := ref.Adopted.SelectorDigestFor(b.Resource.Name)
			c.Ensure(selector == previous.Adopted.SelectorDigestFor(b.Resource.Name) && binding.Original != nil && binding.Original.SelectorDigest == selector && binding.Original.DeploymentUID == proof.deploymentUID, v.Err(409, "OWNERSHIP_CONFLICT", "%s no longer has its original backend", b.Resource))
		}
		proof.revisions["binding/"+row.Name] = v.Digest([]any{row.UID, row.Version, binding})
	}
	proof.Proposed.Adopted = ref.Adopted
	proof.LiveDigest = v.Digest([]any{proof.revisions, ref.Adopted, proof.Backends})
	return proof.RebaselineObservation, nil
}

type rebaselineCheck struct {
	v.RebaselineObservation
	previous      v.VersionRef
	revisions     map[string]string
	deploymentUID string
	imageID       string
	pods          map[string]*obj
}

func (p *rebaselineCheck) original(r v.Resource, id string) v.Baseline {
	for _, b := range p.previous.Adopted.Resources {
		if b.Resource == r && b.UID == id && id != "" {
			return b
		}
	}
	c.Check(v.Err(409, "OWNERSHIP_CONFLICT", "%s is not the originally adopted object", r))
	return v.Baseline{}
}

func (p *rebaselineCheck) track(o *obj) {
	key := o.GetKind() + "/" + o.GetName()
	c.Ensure(!del(o) && uid(o) != "", v.Err(409, "OWNERSHIP_CONFLICT", "%s is missing its UID or being deleted", key))
	digest := v.Digest([]any{uid(o), o.GetGeneration(), o.GetResourceVersion()})
	before, seen := p.revisions[key]
	c.Ensure(!seen || digest == before, v.Err(409, "PREVIEW_STALE", "%s changed during backend verification", key))
	p.revisions[key] = digest
}

func (p *rebaselineCheck) deployment(app v.Application, ref v.VersionRef, dep *obj) {
	prev := p.previous
	p.Proposed = ref
	c.Ensure(ref.Slot == prev.Slot && ref.Replicas == prev.Replicas && ref.ConfigMap == prev.ConfigMap && ref.ConfigDigest == prev.ConfigDigest, v.Err(409, "REBASELINE_CONFLICT", "slot, replica count and configuration must match the adoption"))
	p.deploymentUID = uid(dep)
	r := res("Deployment", ref.Slot.Deployment)
	old := p.original(r, uid(dep))
	c.Ensure(baseline(r, dep) != old, v.Err(409, "NO_DRIFT", "the Deployment still matches its adopted baseline"))
	path := fmt.Sprintf("spec.template.spec.containers[%s].", app.Container)
	add := func(field, before, after string) {
		p.Differences = append(p.Differences, v.Difference{Resource: r, UID: uid(dep), Field: path + field, Expected: before, Actual: after, Fingerprint: v.Digest([]string{before, after})})
	}

	// Old adoptions only retain a fingerprint. Reverse exactly the proposed
	// changes on a private copy and require the entire old fingerprint.
	prior := dep.DeepCopy()
	ct := container(prior, app.Container, true)
	if prev.Image != ref.Image {
		c.Ensure(policy.PinnedImage(ref.Image), v.Err(409, "ARTIFACT_MISMATCH", "a changed image must be pinned by digest"))
		add("image", prev.Image, ref.Image)
		ct["image"] = prev.Image
	}
	if app.Rebaseline == nil && prev.VersionEnv == "" && prev.VersionPin == "" && baseline(r, prior) == old {
		for _, art := range app.Versions {
			c.Ensure(art.Version == ref.Version || art.Image != ref.Image || art.Replicas != ref.Replicas || art.ConfigMap != ref.ConfigMap, v.Err(409, "AMBIGUOUS_VERSION", "the new image matches more than one catalog version"))
		}
		return
	}
	oldPin, newPin, name := app.Rebaseline.Pin(prev.Version), app.Rebaseline.Pin(ref.Version), ""
	if cfg := app.Rebaseline; cfg != nil {
		name = cfg.VersionEnv
	}
	if prev.VersionEnv != "" || prev.VersionPin != "" {
		c.Ensure(prev.VersionEnv != "" && prev.VersionPin != "" && (name == "" || name == prev.VersionEnv), v.Err(409, "REBASELINE_CONFLICT", "the accepted version environment cannot change"))
		c.Ensure(app.Rebaseline == nil || len(app.Rebaseline.Pins) == 0 || oldPin == prev.VersionPin, v.Err(409, "ARTIFACT_MISMATCH", "the previously accepted pin was redefined"))
		name, oldPin = prev.VersionEnv, prev.VersionPin
	}
	c.Ensure(oldPin != "" && newPin != "" && oldPin != newPin, v.Err(409, "ARTIFACT_MISMATCH", "distinct pins must be declared for both versions"))
	pin := literalPin(ct, name, newPin)
	pin["value"] = oldPin
	c.Ensure(baseline(r, prior) == old, v.Err(409, "REBASELINE_CONFLICT", "the previous fingerprint cannot be reconstructed from only this image and version pin"))
	p.Proposed.VersionEnv, p.Proposed.VersionPin = at[string](pin, "name"), newPin
	add("env["+p.Proposed.VersionEnv+"].value", oldPin, newPin)
}

// Never report arbitrary live environment contents. Only the two known
// catalog versions or their declared public pin values may appear in a diff.
func literalPin(ct M, name, value string) M {
	var found M
	for _, raw := range at[[]any](ct, "env") {
		entry := c.As[M](raw)
		if name != "" && entry["name"] != name || name == "" && entry["value"] != value {
			continue
		}
		c.Ensure(found == nil, v.Err(409, "AMBIGUOUS_VERSION", "more than one environment entry matches the version pin"))
		found = entry
	}
	c.Ensure(at[string](found, "name") != "" && found["value"] == value && found["valueFrom"] == nil, v.Err(409, "ARTIFACT_MISMATCH", "a literal version pin matching the declared artifact is required"))
	if name == "" {
		return literalPin(ct, at[string](found, "name"), value)
	}
	return found
}

func (p *rebaselineCheck) backend(app v.Application, ref v.VersionRef, svc *obj, ready map[string]string, pods []obj, owners map[string]*obj) {
	ids := slices.Sorted(maps.Keys(ready))
	c.Ensure(len(pods) == ref.Replicas && (len(p.Backends) == 0 || slices.Equal(p.Backends[0].PodUIDs, ids)), v.Err(409, "BACKENDS_CONVERGING", "all Services must exclusively select the same ready Pods"))
	p.pods = make(map[string]*obj, len(pods))
	pinned := policy.PinnedImage(ref.Image)
	for i := range pods {
		pod := &pods[i]
		p.track(pod)
		p.track(owners[owner(pod, "ReplicaSet")])
		p.pods[uid(pod)] = pod
		main := podContainer(pod, app.Container, "spec", "containers")
		c.Ensure(main["image"] == ref.Image && unprefixedConfig(main) == ref.ConfigMap, v.Err(409, "ARTIFACT_MISMATCH", "a selected Pod is running another artifact"))
		if p.Proposed.VersionEnv != "" {
			literalPin(main, p.Proposed.VersionEnv, p.Proposed.VersionPin)
		}
		status := podContainer(pod, app.Container, "status", "containerStatuses")
		imageID := at[string](status, "imageID")
		if !pinned {
			c.Ensure(imageID != "" && status["ready"] == true && at[M](status, "state")["running"] != nil, v.Err(409, "ARTIFACT_MISMATCH", "an image tag requires a verified runtime image ID on each ready Pod"))
			c.Ensure(p.imageID == "" || p.imageID == imageID, v.Err(409, "AMBIGUOUS_VERSION", "the image tag resolves to different running images"))
			p.imageID = imageID
		}
		p.revisions["runtime/"+uid(pod)] = imageID
	}
	p.Backends = append(p.Backends, v.BackendReadiness{Service: svc.GetName(), UID: uid(svc), Ready: len(ready), Required: ref.Replicas, PodUIDs: ids})
}

// Pod admission can change the effective pin without touching the Deployment.
// Always check the accepted literal, even after its catalog policy changes.
func verifyRunningPin(ref v.VersionRef, containerName string, dep *obj, pods []obj, report *stableCheck) {
	if ref.VersionEnv == "" && ref.VersionPin == "" {
		return
	}
	for i := range pods {
		main := podContainer(&pods[i], containerName, "spec", "containers")
		if ref.VersionEnv != "" && ref.VersionPin != "" && c.Try(func() { literalPin(main, ref.VersionEnv, ref.VersionPin) }) == nil {
			continue
		}
		r := res("Deployment", ref.Slot.Deployment)
		if report != nil {
			report.diff(true, r, dep, "runningVersionPin", "confirmed", "unverified", false, false)
			report.ObservedVersion, report.Health, report.ready = "", "Unhealthy", false
		}
		c.Check(drift(r, "a selected Pod does not match the confirmed version pin"))
	}
}

// The official Service may still point at the candidate during rollback, so
// full CheckStable cannot run yet. Check the intended backend before preparing
// the undo and again before each Service or HTTPRoute write.
func (k *Kubernetes) routingPods(ctx context.Context, t *Task, service v.Resource, id string, selector M) map[string]string {
	if t.Undo == nil || !t.Protect.Contains(service.Name) || t.Release == nil || t.Release.Stable == nil || t.Release.Stable.Adopted == nil {
		return k.servicePods(ctx, t.Target, service, id, selector)
	}
	ref := t.Release.Stable
	r := res("Deployment", ref.Slot.Deployment)
	dep := k.getOpt(ctx, t.Target, r)
	c.Ensure(unowned(dep, t.Target.App) && slices.Contains(ref.Adopted.Resources, baseline(r, dep)) && depReady(dep),
		drift(r, "the adopted rollback destination changed or is not ready"))
	_, deploymentBinding, ok := k.bindingOf(ctx, t.Target, r)
	c.Ensure(ok && deploymentBinding.RetiredUID == "" && deploymentBinding.UID == uid(dep), drift(r, "the adopted Deployment binding changed"))
	_, svcBinding, ok := k.bindingOf(ctx, t.Target, service)
	c.Ensure(ok && svcBinding.RetiredUID == "" && originalDeploymentUID(svcBinding, id, selector) == uid(dep) &&
		ref.Adopted.SelectorDigestFor(service.Name) == v.Digest(selector) && slices.ContainsFunc(ref.Adopted.Resources, func(b v.Baseline) bool {
		return b.Resource == service && b.UID == id
	}), drift(service, "the original Service binding or selector changed"))
	ready, pods, _ := k.selectedPods(ctx, t.Target, selector, uid(dep))
	verifyRunningPin(*ref, t.ApplicationContainer, dep, pods, nil)
	return ready
}

func podContainer(pod *obj, name string, path ...string) M {
	for _, raw := range sliceAt(pod, path...) {
		if ct := c.As[M](raw); ct["name"] == name {
			return ct
		}
	}
	return nil
}

func (p *rebaselineCheck) endpoints(svc, slice *obj, owned bool, endpoints []any) {
	c.Ensure(owned, v.Err(409, "FOREIGN_BACKEND", "Service %s has an unowned EndpointSlice", svc.GetName()))
	p.track(slice)
	for _, raw := range endpoints {
		ep := c.As[M](raw)
		ref, cond := at[M](ep, "targetRef"), at[M](ep, "conditions")
		pod := p.pods[at[string](ref, "uid")]
		c.Ensure(pod != nil && ref["kind"] == "Pod" && (ref["name"] == nil || ref["name"] == pod.GetName()) && (ref["namespace"] == nil || ref["namespace"] == pod.GetNamespace()), v.Err(409, "FOREIGN_BACKEND", "Service %s references a different Pod", svc.GetName()))
		c.Ensure(cond["ready"] == true && cond["terminating"] != true && cond["serving"] != false, v.Err(409, "BACKENDS_CONVERGING", "Service %s still has unready endpoints", svc.GetName()))
		addresses := at[[]any](ep, "addresses")
		c.Ensure(len(addresses) > 0, v.Err(409, "FOREIGN_BACKEND", "Service %s has an endpoint without an address", svc.GetName()))
		for _, addr := range addresses {
			ip := c.As[string](addr)
			c.Ensure(ip != "" && (ip == textAt(pod, "status", "podIP") || slices.ContainsFunc(sliceAt(pod, "status", "podIPs"), func(x any) bool { return c.As[M](x)["ip"] == ip })), v.Err(409, "FOREIGN_BACKEND", "Service %s has an address outside the referenced Pod", svc.GetName()))
		}
	}
}
