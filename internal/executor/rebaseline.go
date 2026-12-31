package executor

import (
	"cmp"
	"context"
	"fmt"
	"maps"
	"slices"

	v "agentcd/api/v1alpha1"
	c "agentcd/internal/contract"
	"agentcd/internal/policy"
	"agentcd/internal/workflow"
)

// Reuse the adoption reads so the digest, readiness checks and proposed
// fingerprints all describe the same objects. No adoption claims are created.
func (k *Kubernetes) InspectRebaseline(ctx context.Context, app v.Application, previous v.VersionRef, version string) (v.RebaselineObservation, error) {
	return k.inspectBaseline(ctx, app, previous, version, false)
}

func (k *Kubernetes) InspectTemplateReconciliation(ctx context.Context, app v.Application, previous v.VersionRef, version string) (v.RebaselineObservation, error) {
	return k.inspectBaseline(ctx, app, previous, version, true)
}

func (k *Kubernetes) inspectBaseline(ctx context.Context, app v.Application, previous v.VersionRef, version string, reconcile bool) (out v.RebaselineObservation, err error) {
	defer c.Catch(&err)
	c.Ensure(previous.Adopted != nil && version != "" && (reconcile || version != previous.Version), v.Err(409, "REBASELINE_CONFLICT", "choose an eligible version for an adopted stable application"))
	proof := rebaselineCheck{previous: previous, revisions: map[string]string{}, reconcile: reconcile}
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
	reconcile     bool
	revisions     map[string]string
	deploymentUID string
	imageID       string
	loader        initLoader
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
	p.Proposed.Template = prev.Template
	c.Ensure(ref.Slot == prev.Slot && ref.Replicas == prev.Replicas && ref.ConfigMap == prev.ConfigMap && ref.ConfigDigest == prev.ConfigDigest, v.Err(409, "REBASELINE_CONFLICT", "slot, replica count and configuration must match the adoption"))
	p.deploymentUID = uid(dep)
	r := res("Deployment", ref.Slot.Deployment)
	old := p.original(r, uid(dep))
	c.Ensure(managedBaseline(r, dep, app.Autoscaling) != old, v.Err(409, "NO_DRIFT", "the Deployment still matches its adopted baseline"))
	// Old adoptions only retain a fingerprint. Reverse exactly the proposed
	// changes on a private copy and require the entire old fingerprint.
	prior := dep.DeepCopy()
	if p.reconcile {
		c.Ensure(prev.Image == ref.Image, templateConflict("the application image must stay unchanged"))
	}
	p.artifact(app, prior, old)
	if p.reconcile {
		p.templateAdditions(app, prior, dep)
		if app.TemplateReconciliation == nil || app.TemplateReconciliation.ReviewedDigest == "" {
			c.Ensure(managedBaseline(r, prior, app.Autoscaling) == old, templateConflict("the reviewed additions do not reproduce the original baseline"))
		}
		return
	}
	c.Ensure(managedBaseline(r, prior, app.Autoscaling) == old, v.Err(409, "REBASELINE_CONFLICT", "the previous fingerprint cannot be reconstructed from only this image and version pin"))
}

func (p *rebaselineCheck) add(field, before, after string) {
	p.Differences = append(p.Differences, v.Difference{Resource: res("Deployment", p.Proposed.Slot.Deployment), UID: p.deploymentUID, Field: field, Expected: before, Actual: after, Fingerprint: v.Digest([]string{before, after})})
}

func (p *rebaselineCheck) artifact(app v.Application, prior *obj, old v.Baseline) {
	prev, ref := p.previous, p.Proposed
	mainPath := fmt.Sprintf("spec.template.spec.containers[%s].", app.Container)
	ct := container(prior, app.Container, true)
	cfg := app.Rebaseline
	if cfg != nil {
		p.Proposed.InitContainer, p.Proposed.VersionEnv = cfg.InitContainer, cfg.VersionEnv
	}
	c.Ensure(cfg.PreservesBinding(prev), v.Err(409, "REBASELINE_CONFLICT", "keep the confirmed version variable and init container binding"))
	if prev.Version == ref.Version {
		c.Ensure(prev.ArtifactDigest == ref.ArtifactDigest, templateConflict("the version must retain its catalog identity"))
		if cfg == nil && prev.VersionEnv == "" && prev.VersionPin == "" {
			return
		}
	}
	if prev.Image != ref.Image {
		c.Ensure(p.Proposed.InitContainer == "", v.Err(409, "REBASELINE_CONFLICT", "shared pin confirmation requires unchanged images"))
		c.Ensure(policy.PinnedImage(ref.Image), v.Err(409, "ARTIFACT_MISMATCH", "a changed image must be pinned by digest"))
		p.add(mainPath+"image", prev.Image, ref.Image)
		ct["image"] = prev.Image
	}
	if !p.reconcile && cfg == nil && prev.VersionEnv == "" && prev.VersionPin == "" && managedBaseline(old.Resource, prior, app.Autoscaling) == old {
		for _, art := range app.Versions {
			c.Ensure(art.Version == ref.Version || art.Image != ref.Image || art.Replicas != ref.Replicas || art.ConfigMap != ref.ConfigMap, v.Err(409, "AMBIGUOUS_VERSION", "the new image matches more than one catalog version"))
		}
		return
	}
	oldPin, newPin := cfg.Pin(prev.Version), cfg.Pin(ref.Version)
	if prev.VersionEnv != "" || prev.VersionPin != "" {
		c.Ensure(prev.VersionEnv != "" && prev.VersionPin != "", v.Err(409, "REBASELINE_CONFLICT", "the accepted version pin is incomplete"))
		c.Ensure(cfg == nil || len(cfg.Pins) == 0 || oldPin == prev.VersionPin, v.Err(409, "ARTIFACT_MISMATCH", "the previously accepted pin was redefined"))
		p.Proposed.VersionEnv, oldPin = prev.VersionEnv, prev.VersionPin
	}
	if prev.Version == ref.Version {
		newPin = oldPin
	}
	c.Ensure(oldPin != "" && newPin != "" && (prev.Version == ref.Version || oldPin != newPin), v.Err(409, "ARTIFACT_MISMATCH", "distinct pins must be declared for different versions"))
	p.Proposed.VersionPin = newPin
	if p.Proposed.InitContainer != "" {
		mainPin, initPin, image := sharedPins(mapAt(prior, "spec", "template", "spec"), app.Container, p.Proposed)
		mainPin["value"], initPin["value"] = oldPin, oldPin
		p.loader.image = image
	} else if strictVersionPin(app, p.previous) {
		if p.Proposed.VersionEnv == "" {
			discovered := literalPin(ct, "", newPin)
			p.Proposed.VersionEnv = at[string](discovered, "name")
		}
		pin, _, _, _ := inspectManagedPins(mapAt(prior, "spec", "template", "spec"), app.Container, "", p.Proposed.VersionEnv)
		c.Ensure(pin["value"] == newPin, v.Err(409, "ARTIFACT_MISMATCH", "a literal version pin matching the declared artifact is required"))
		pin["value"] = oldPin
		p.Proposed.VersionEnv = at[string](pin, "name")
	} else {
		pin := literalPin(ct, p.Proposed.VersionEnv, newPin)
		pin["value"] = oldPin
		p.Proposed.VersionEnv = at[string](pin, "name")
	}
	if prev.Version == ref.Version {
		return
	}
	field := "env[" + p.Proposed.VersionEnv + "].value"
	p.add(mainPath+field, oldPin, newPin)
	if p.Proposed.InitContainer != "" {
		p.add("spec.template.spec.initContainers["+p.Proposed.InitContainer+"]."+field, oldPin, newPin)
	}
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

// Only the two declared containers may participate in a shared pin. Use the
// same checks for the template and for each Pod after admission.
func sharedPins(spec M, mainName string, ref v.VersionRef) (mainPin, initPin M, initImage string) {
	c.Ensure(ref.VersionEnv != "" && ref.VersionPin != "" && ref.InitContainer != mainName,
		v.Err(409, "ARTIFACT_MISMATCH", "the shared artifact requires an explicit variable and pin"))
	var main, loader M
	for _, group := range []string{"containers", "initContainers", "ephemeralContainers"} {
		for _, raw := range at[[]any](spec, group) {
			ct := c.As[M](raw)
			switch ct["name"] {
			case mainName:
				c.Ensure(group == "containers" && main == nil, v.Err(409, "AMBIGUOUS_VERSION", "the main container must be unique"))
				main = ct
			case ref.InitContainer:
				c.Ensure(group == "initContainers" && loader == nil, v.Err(409, "AMBIGUOUS_VERSION", "the init container must be unique"))
				loader = ct
			default:
				for _, env := range at[[]any](ct, "env") {
					c.Ensure(c.As[M](env)["name"] != ref.VersionEnv, v.Err(409, "AMBIGUOUS_VERSION", "an undeclared container also uses the shared pin"))
				}
			}
		}
	}
	initImage = at[string](loader, "image")
	c.Ensure(main["image"] == ref.Image && initImage != "" && loader["restartPolicy"] != "Always",
		v.Err(409, "ARTIFACT_MISMATCH", "the main image and a one-shot init container are required"))
	return literalPin(main, ref.VersionEnv, ref.VersionPin), literalPin(loader, ref.VersionEnv, ref.VersionPin), initImage
}

// inspectManagedPins verifies that a PodSpec declares envName as a single
// non-empty literal on mainName (and on initName when non-empty, which must be
// a one-shot initContainer with an image), and that NO other container,
// initContainer, or ephemeralContainer declares envName.
func inspectManagedPins(spec M, mainName, initName, envName string) (mainPin, initPin M, mainImage, initImage string) {
	c.Ensure(envName != "" && (initName == "" || initName != mainName),
		v.Err(409, "ARTIFACT_MISMATCH", "managed artifact pin requires a valid variable and distinct init container"))
	var main, loader M
	for _, group := range []string{"containers", "initContainers", "ephemeralContainers"} {
		for _, raw := range at[[]any](spec, group) {
			ct := c.As[M](raw)
			name := at[string](ct, "name")
			switch {
			case group == "containers" && (mainName != "" && name == mainName || mainName == "" && main == nil && len(at[[]any](spec, "containers")) == 1):
				c.Ensure(main == nil, v.Err(409, "AMBIGUOUS_VERSION", "the main container must be unique"))
				main = ct
			case initName != "" && name == initName:
				c.Ensure(group == "initContainers" && loader == nil, v.Err(409, "AMBIGUOUS_VERSION", "the init container must be unique"))
				loader = ct
			default:
				if mainName != "" && name == mainName {
					c.Check(v.Err(409, "AMBIGUOUS_VERSION", "the main container must be unique"))
				}
				for _, env := range at[[]any](ct, "env") {
					c.Ensure(c.As[M](env)["name"] != envName, v.Err(409, "AMBIGUOUS_VERSION", "an undeclared container also uses the managed version pin"))
				}
			}
		}
	}
	c.Ensure(main != nil, v.Err(422, "INVALID_CONTAINER", "specify an existing main container"))
	mainImage = at[string](main, "image")
	mainPin = literalEnvEntry(main, envName)
	if initName != "" {
		c.Ensure(loader != nil, v.Err(409, "ARTIFACT_MISMATCH", "the declared init container is missing"))
		initImage = at[string](loader, "image")
		c.Ensure(initImage != "" && loader["restartPolicy"] != "Always",
			v.Err(409, "ARTIFACT_MISMATCH", "a one-shot init container with an image is required"))
		initPin = literalEnvEntry(loader, envName)
	}
	return mainPin, initPin, mainImage, initImage
}

func literalEnvEntry(ct M, envName string) M {
	var found M
	for _, raw := range at[[]any](ct, "env") {
		entry := c.As[M](raw)
		if entry["name"] != envName {
			continue
		}
		c.Ensure(found == nil, v.Err(409, "AMBIGUOUS_VERSION", "more than one environment entry matches the version pin"))
		found = entry
	}
	val, ok := found["value"].(string)
	c.Ensure(found != nil && ok && val != "" && found["valueFrom"] == nil,
		v.Err(409, "ARTIFACT_MISMATCH", "a literal version pin matching the declared artifact is required"))
	return found
}

func singleManagedPin(spec M, mainName string, ref v.VersionRef) M {
	c.Ensure(ref.VersionEnv != "" && ref.VersionPin != "" && ref.InitContainer == "",
		v.Err(409, "ARTIFACT_MISMATCH", "the managed artifact requires an explicit variable and pin"))
	mainPin, _, mainImage, _ := inspectManagedPins(spec, mainName, "", ref.VersionEnv)
	c.Ensure(mainImage == ref.Image && mainPin["value"] == ref.VersionPin,
		v.Err(409, "ARTIFACT_MISMATCH", "a literal version pin matching the declared artifact is required"))
	return mainPin
}

func strictVersionPin(app v.Application, ref v.VersionRef) bool {
	return ref.Adopted == nil || app.Rebaseline == nil || app.Rebaseline.Managed
}

func verifyDeploymentPin(ref v.VersionRef, mainName string, dep *obj, strict bool) {
	if ref.VersionEnv == "" && ref.VersionPin == "" && ref.InitContainer == "" {
		return
	}
	r := res("Deployment", ref.Slot.Deployment)
	if err := c.Try(func() {
		c.Ensure(dep != nil && ref.VersionEnv != "" && ref.VersionPin != "",
			v.Err(409, "ARTIFACT_MISMATCH", "incomplete version pin binding"))
		spec := mapAt(dep, "spec", "template", "spec")
		if ref.InitContainer != "" {
			sharedPins(spec, mainName, ref)
		} else if strict {
			singleManagedPin(spec, mainName, ref)
		} else {
			literalPin(container(dep, mainName, true), ref.VersionEnv, ref.VersionPin)
		}
	}); err != nil {
		c.Check(drift(r, "the Deployment no longer matches the confirmed version pin"))
	}
}

func pinPatchSpec(keys v.Patch) (hasMain, hasInit bool, envName, initName string) {
	var mainEnv, initEnv string
	if raw, ok := keys["versionPin"]; ok {
		hasMain = true
		m := c.As[M](raw)
		mainEnv = at[string](m, "env")
		c.Ensure(mainEnv != "", v.Err(422, "INVALID_PLAN", "versionPin requires an explicit env name"))
	}
	if raw, ok := keys["initVersionPin"]; ok {
		hasInit = true
		m := c.As[M](raw)
		initName, initEnv = at[string](m, "container"), at[string](m, "env")
		c.Ensure(initName != "" && initEnv != "", v.Err(422, "INVALID_PLAN", "initVersionPin requires explicit container and env names"))
	}
	if hasMain && hasInit {
		c.Ensure(mainEnv == initEnv, v.Err(422, "INVALID_PLAN", "versionPin and initVersionPin must use the same env name"))
	}
	return hasMain, hasInit, cmp.Or(mainEnv, initEnv), initName
}

func taskContainer(t *Task, dep *obj) string {
	if t != nil && t.ApplicationContainer != "" {
		return t.ApplicationContainer
	}
	if t != nil && t.Action.Container != "" {
		return t.Action.Container
	}
	if t != nil && t.Expected != nil {
		if i := workflow.Index(t.Expected.Plan, "candidate"); i >= 0 && t.Expected.Plan.Steps[i].Action.Container != "" {
			return t.Expected.Plan.Steps[i].Action.Container
		}
	}
	if dep != nil {
		if ct := container(dep, "", false); ct != nil {
			return at[string](ct, "name")
		}
	}
	return ""
}

func hasVersionPin(ref *v.VersionRef) bool {
	return ref != nil && (ref.VersionEnv != "" || ref.VersionPin != "" || ref.InitContainer != "")
}

// A tag can resolve differently on different nodes. Compare runtime IDs
// within each observation without treating them as the artifact pin.
type initLoader struct {
	image, imageID string
}

func (loader *initLoader) checkPodPin(pod *obj, mainName string, ref v.VersionRef, strict bool) {
	if ref.InitContainer == "" {
		if strict {
			singleManagedPin(mapAt(pod, "spec"), mainName, ref)
			return
		}
		literalPin(podContainer(pod, mainName, "spec", "containers"), ref.VersionEnv, ref.VersionPin)
		return
	}
	_, _, image := sharedPins(mapAt(pod, "spec"), mainName, ref)
	status := podContainer(pod, ref.InitContainer, "status", "initContainerStatuses")
	terminated := at[M](at[M](status, "state"), "terminated")
	exitCode, ok := c.ExactInt(terminated["exitCode"])
	c.Ensure(image == loader.image && ok && exitCode == 0 && runtimeImageMatches(image, at[string](status, "image"), at[string](status, "imageID")),
		v.Err(409, "ARTIFACT_MISMATCH", "the expected init container must have completed successfully on every backend"))
	if !policy.PinnedImage(image) {
		id := at[string](status, "imageID")
		c.Ensure(id != "", v.Err(409, "ARTIFACT_MISMATCH", "a tagged init container requires a runtime image ID"))
		c.Ensure(loader.imageID == "" || loader.imageID == id, v.Err(409, "AMBIGUOUS_VERSION", "the init container tag resolves to different images"))
		loader.imageID = id
	}
}

func (p *rebaselineCheck) backend(app v.Application, ref v.VersionRef, svc *obj, ready map[string]string, pods []obj, owners map[string]*obj) {
	ids := slices.Sorted(maps.Keys(ready))
	c.Ensure(len(pods) == ref.Replicas && (len(p.Backends) == 0 || slices.Equal(p.Backends[0].PodUIDs, ids)), v.Err(409, "BACKENDS_CONVERGING", "all Services must exclusively select the same ready Pods"))
	p.pods = make(map[string]*obj, len(pods))
	pinned := policy.PinnedImage(ref.Image)
	strict := strictVersionPin(app, p.previous)
	for i := range pods {
		pod := &pods[i]
		p.track(pod)
		p.track(owners[owner(pod, "ReplicaSet")])
		p.pods[uid(pod)] = pod
		if p.Proposed.VersionEnv != "" {
			p.loader.checkPodPin(pod, app.Container, p.Proposed, strict)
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

// The Deployment fingerprint authenticates the template, not a Pod after
// admission. Verify the effective main container even for image-only releases.
func verifyRunningArtifact(ref v.VersionRef, name string, dep *obj, pods []obj, proof *rebaselineCheck) {
	main := container(dep, name, true)
	r := res("Deployment", dep.GetName())
	c.Ensure(field(dep, "spec", "paused") != true && main["image"] == ref.Image &&
		(ref.ConfigMap == "" || unprefixedConfig(main) == ref.ConfigMap), drift(r, "Deployment paused or running another artifact"))
	for i := range pods {
		if !podReady(&pods[i]) {
			continue
		}
		ct := podContainer(&pods[i], name, "spec", "containers")
		if ct["image"] != ref.Image || !v.JSONEqual(ct["envFrom"], main["envFrom"]) || !verifyPodRuntimeImage(&pods[i], name, ref.Image) {
			if proof != nil {
				c.Check(v.Err(409, "ARTIFACT_MISMATCH", "a selected Pod is running another artifact"))
			}
			c.Check(drift(r, "a ready Pod is running another image or configuration"))
		}
	}
}

// A retained immutable ConfigMap can be deleted and recreated with the same
// name. It may not have a write step in this run, so verify its binding too.
func (k *Kubernetes) verifyDeploymentConfig(ctx context.Context, target v.Target, ref *v.VersionRef) {
	if ref.ConfigMap == "" {
		return
	}
	cfg := res("ConfigMap", ref.ConfigMap)
	o := k.getOpt(ctx, target, cfg)
	k.owned(ctx, target, cfg, o)
	c.Ensure(matchesConfig(o, ref.ConfigDigest) && (ref.Adopted == nil ||
		unowned(o, target.App) && slices.Contains(ref.Adopted.Resources, baseline(cfg, o))), drift(cfg, "configuration changed"))
}

// Only references outside the application's declared unprefixed ConfigMap
// and Secret are inherited from adoption. Keep their order and options.
func inheritedEnvFromDigest(main M, config, secret string) string {
	var inherited []any
	for _, raw := range at[[]any](main, "envFrom") {
		e := c.As[M](raw)
		if (e["prefix"] == nil || e["prefix"] == "") &&
			(config != "" && e["configMapRef"] != nil || secret != "" && e["secretRef"] != nil) {
			continue
		}
		inherited = append(inherited, raw)
	}
	if len(inherited) == 0 {
		return ""
	}
	return v.Digest(inherited)
}

// Pod admission can change the effective pin without touching the Deployment.
// Always check the accepted literal, even after its catalog policy changes.
func verifyRunningPin(ref v.VersionRef, containerName string, dep *obj, pods []obj, report *stableCheck, strict bool) {
	if ref.VersionEnv == "" && ref.VersionPin == "" && ref.InitContainer == "" {
		return
	}
	var loader initLoader
	if ref.InitContainer != "" {
		loader.image = at[string](podContainer(dep, ref.InitContainer, "spec", "template", "spec", "initContainers"), "image")
	}
	for i := range pods {
		if ref.VersionEnv != "" && ref.VersionPin != "" && c.Try(func() { loader.checkPodPin(&pods[i], containerName, ref, strict) }) == nil {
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
	if t.Release == nil {
		return k.servicePods(ctx, t.Target, service, id, selector)
	}
	ref := t.Release.Stable
	restoring := (t.Undo != nil || t.InRestore) && t.Protect.Contains(service.Name)
	if !restoring && (t.Action.Type == "endpoints" || ref == nil || selector[trackLabel] == t.Release.Candidate.Slot.Track) {
		ref = &t.Release.Candidate
	}
	c.Ensure(ref != nil, drift(service, "missing rollback destination"))
	r := res("Deployment", ref.Slot.Deployment)
	dep := k.getOpt(ctx, t.Target, r)
	if ref.Adopted == nil {
		c.Ensure(selector[appLabel] == t.Target.App && selector[trackLabel] == ref.Slot.Track, drift(service, "unrecognized managed destination"))
		k.owned(ctx, t.Target, r, dep)
		return k.managedRoutingPods(ctx, t, ref, dep, selector, restoring)
	}
	checkAdoptedDestination(t, ref, dep)
	_, deploymentBinding, ok := k.bindingOf(ctx, t.Target, r)
	c.Ensure(ok && deploymentBinding.RetiredUID == "" && deploymentBinding.UID == uid(dep), drift(r, "the adopted Deployment binding changed"))
	_, svcBinding, ok := k.bindingOf(ctx, t.Target, service)
	c.Ensure(ok && svcBinding.RetiredUID == "" && originalDeploymentUID(svcBinding, id, selector) == uid(dep) &&
		ref.Adopted.SelectorDigestFor(service.Name) == v.Digest(selector) && slices.ContainsFunc(ref.Adopted.Resources, func(b v.Baseline) bool {
		return b.Resource == service && b.UID == id
	}), drift(service, "the original Service binding or selector changed"))
	ready, pods, _ := k.selectedPods(ctx, t.Target, selector, uid(dep))
	cont := taskContainer(t, dep)
	verifyRunningArtifact(*ref, cont, dep, pods, nil)
	k.verifyTemplate(ctx, t.Target, *ref, cont, dep, pods, nil, nil)
	verifyRunningPin(*ref, cont, dep, pods, nil, t.Release.Candidate.VersionEnv != "")
	c.Ensure(len(ready) == int(integer(dep, "spec", "replicas")), drift(service, "the original Service no longer selects all replicas"))
	k.verifyDeploymentConfig(ctx, t.Target, ref)
	return ready
}

// A rollback can move the autoscaler before any Service, or undo a subset
// of the switches after a partial release. An unchanged Service must not
// prevent compensation of the Services that were actually switched.
func (k *Kubernetes) preflightRollbackRouting(ctx context.Context, t *Task) {
	c.Ensure(len(t.Protect.AllServices()) > 0, drift(t.Undo.Resource, "missing rollback Service plan"))
	switches := make(map[v.Resource]*v.Change)
	for _, ch := range t.DrainRoutes {
		switches[ch.Resource] = ch
	}
	switches[t.Undo.Resource] = t.Undo
	previous := t.Release.Stable
	for _, name := range t.Protect.AllServices() {
		r := res("Service", name)
		ch := switches[r]
		if ch == nil {
			// The scaler handoff follows every official Service switch.
			c.Ensure(t.Action.Type != v.RetargetAutoscaler, drift(r, "missing original Service selector"))
			continue
		}
		svc := k.getOpt(ctx, t.Target, r)
		k.owned(ctx, t.Target, r, svc)
		c.Ensure(unowned(svc, t.Target.App) && uid(svc) == ch.UID && isSupportedService(svc, true), drift(r, "Service changed identity or type"))
		restored := r != t.Undo.Resource && t.Expected != nil && slices.ContainsFunc(t.Expected.Steps, func(a v.Attempt) bool {
			return a.State == v.Succeeded && a.UndoOf != "" && a.Change != nil && a.Change.Resource == r
		})
		compare(svc, ch.Container, c.Pick(restored, ch.Before, ch.After))
		projected := svc.DeepCopy()
		apply(projected, ch.Container, ch.Before)
		if previous.Adopted != nil {
			c.Ensure(slices.Contains(previous.Adopted.Resources, baseline(r, projected)), drift(r, "cannot restore the adopted Service definition"))
		} else if t.Expected != nil {
			for _, step := range t.Expected.Plan.Steps {
				if a := step.Action; a.Type == "service" && a.Name == name {
					dep := k.mustGet(ctx, t.Target, res("Deployment", previous.Slot.Deployment))
					legacyName := containerPortName(dep, taskContainer(t, dep), cmp.Or(a.TargetPort, a.Port))
					c.Ensure(matchServicePorts(projected, a.EffectivePorts(), legacyName), drift(r, "rollback Service ports changed"))
					break
				}
			}
		}
		ready := k.routingPods(ctx, t, r, ch.UID, mapAt(projected, "spec", "selector"))
		minimum := requiredReady(t, name)
		c.Ensure(len(ready) >= minimum, v.Err(409, "INSUFFICIENT_BACKENDS", "Service %s lacks ready rollback Pods", name))
		if !restored {
			k.checkLocalCutover(ctx, t, svc, ready, minimum)
		}
	}
}

func checkAdoptedDestination(t *Task, ref *v.VersionRef, dep *obj) {
	r := res("Deployment", ref.Slot.Deployment)
	c.Ensure(unowned(dep, t.Target.App) && slices.Contains(ref.Adopted.Resources, managedBaseline(r, dep, t.Release.Autoscaling)) && depReady(dep),
		drift(r, "the adopted rollback destination changed or is not ready"))
}

func (k *Kubernetes) managedRoutingPods(ctx context.Context, t *Task, ref *v.VersionRef, dep *obj, selector M, restoring bool) map[string]string {
	cont := taskContainer(t, dep)
	verifyDeploymentPin(*ref, cont, dep, true)
	ready, pods, _ := k.selectedPods(ctx, t.Target, selector, uid(dep))
	verifyRunningArtifact(*ref, cont, dep, pods, nil)
	k.verifyTemplate(ctx, t.Target, *ref, cont, dep, pods, nil, nil)
	verifyRunningPin(*ref, cont, dep, pods, nil, true)
	if restoring {
		r := res("Deployment", ref.Slot.Deployment)
		verifyManagedRollbackSpec(t, ref, dep)
		c.Ensure(depReady(dep), v.Err(409, "INSUFFICIENT_BACKENDS", "rollback Deployment %s is not ready", r.Name))
	} else {
		verifyManagedReferences(t, ref, dep)
	}
	k.verifyDeploymentConfig(ctx, t.Target, ref)
	return ready
}

// The Deployment and its Pods can agree with each other while both have
// acquired a new envFrom between the deployment write and the ready step.
func verifyManagedReferences(t *Task, ref *v.VersionRef, dep *obj) {
	if ref.Adopted != nil || t.Expected == nil {
		return
	}
	if i := workflow.Index(t.Expected.Plan, "candidate"); i >= 0 {
		a := t.Expected.Plan.Steps[i].Action
		a.ConfigMap = ref.ConfigMap
		ct := container(dep, a.Container, true)
		c.Ensure(inheritedEnvFromDigest(ct, ref.ConfigMap, a.Secret) == ref.InheritedEnvFromDigest &&
			(a.Secret == "" || v.JSONEqual(ct["envFrom"], references(dep, a))),
			drift(res("Deployment", dep.GetName()), "inherited or declared configuration changed"))
	}
}

// The old slot was not written by the release being undone. Rebuild its
// managed fields from that release's topology and the prior artifact.
func verifyManagedRollbackSpec(t *Task, ref *v.VersionRef, dep *obj) {
	r := res("Deployment", ref.Slot.Deployment)
	plan := c.Deref(t.Expected).Plan
	i := workflow.Index(plan, "candidate")
	c.Ensure(i >= 0 && plan.Steps[i].Action.Type == "deploy", drift(r, "missing deployment plan for rollback"))
	a := plan.Steps[i].Action
	a.Name, a.Track, a.Image, a.Replicas, a.ConfigMap = ref.Slot.Deployment, ref.Slot.Track, ref.Image, &ref.Replicas, ref.ConfigMap
	a.VersionEnv, a.VersionPin, a.InitContainer = ref.VersionEnv, ref.VersionPin, ref.InitContainer
	want := desired(dep, t.Target, a, "", false, "")
	if t.Release.Autoscaling != nil {
		delete(want, "replicas")
		validateSlotCapacity(dep, requiredReady(t, ""), t.Release.Risk.MaxReplicas)
	}
	compare(dep, a.Container, want)
	c.Ensure(inheritedEnvFromDigest(container(dep, a.Container, true), ref.ConfigMap, a.Secret) == ref.InheritedEnvFromDigest,
		drift(r, "inherited rollback configuration changed"))
}

func podContainer(pod *obj, name string, path ...string) M {
	var found M
	for _, raw := range sliceAt(pod, path...) {
		if ct := c.As[M](raw); ct["name"] == name {
			if found != nil {
				return nil
			}
			found = ct
		}
	}
	return found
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
