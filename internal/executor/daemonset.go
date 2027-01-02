package executor

import (
	"cmp"
	"context"
	"maps"
	"math"
	"slices"
	"strconv"
	"time"

	v "agentcd/api/v1alpha1"
	c "agentcd/internal/contract"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

func daemonStrategyType(o *obj) string {
	if t := textAt(o, "spec", "updateStrategy", "type"); t != "" {
		return t
	}
	return "RollingUpdate"
}

func daemonStableReady(o *obj) bool {
	if o == nil || del(o) {
		return false
	}
	obsGen := integer(o, "status", "observedGeneration")
	if o.GetGeneration() > 0 && obsGen < o.GetGeneration() {
		return false
	}
	desired := integer(o, "status", "desiredNumberScheduled")
	return daemonScheduled(o) &&
		integer(o, "status", "updatedNumberScheduled") == desired &&
		integer(o, "status", "numberReady") == desired &&
		daemonUnavailable(o) == 0
}

func daemonScheduled(ds *obj) bool {
	return integer(ds, "status", "numberMisscheduled") == 0 &&
		integer(ds, "status", "currentNumberScheduled") == integer(ds, "status", "desiredNumberScheduled")
}

func daemonUnavailable(ds *obj) int {
	want := integer(ds, "status", "desiredNumberScheduled")
	n := max(integer(ds, "status", "numberUnavailable"), want-integer(ds, "status", "numberReady"))
	if integer(ds, "spec", "minReadySeconds") > 0 || field(ds, "status", "numberAvailable") != nil {
		n = max(n, want-integer(ds, "status", "numberAvailable"))
	}
	return int(n)
}

func daemonPodAvailable(pod *obj, minReadySeconds int64, now time.Time) bool {
	if !podReady(pod) {
		return false
	}
	if minReadySeconds == 0 {
		return true
	}
	for _, raw := range sliceAt(pod, "status", "conditions") {
		cond := c.As[M](raw)
		if cond["type"] == "Ready" && cond["status"] == "True" {
			since, err := time.Parse(time.RFC3339, at[string](cond, "lastTransitionTime"))
			return err == nil && !since.IsZero() && !now.Before(since.Add(time.Duration(minReadySeconds)*time.Second))
		}
	}
	return false
}

func daemonFacts(o *obj) M {
	list := sliceAt(o, "spec", "template", "spec", "containers")
	containers := make([]M, len(list))
	for i, item := range list {
		ct := c.As[M](item)
		containers[i] = M{"name": ct["name"], "image": ct["image"], "envFrom": ct["envFrom"]}
	}
	return M{
		"name":                   o.GetName(),
		"uid":                    uid(o),
		"generation":             o.GetGeneration(),
		"observedGeneration":     integer(o, "status", "observedGeneration"),
		"desiredNumberScheduled": integer(o, "status", "desiredNumberScheduled"),
		"currentNumberScheduled": integer(o, "status", "currentNumberScheduled"),
		"updatedNumberScheduled": integer(o, "status", "updatedNumberScheduled"),
		"numberReady":            integer(o, "status", "numberReady"),
		"updateStrategy":         daemonStrategyType(o),
		"containers":             containers,
		"ready":                  daemonStableReady(o),
	}
}

func desiredDaemon(o *obj, a v.Action) v.Patch {
	c.Ensure(a.Type == "daemonPatch", v.Err(422, "INVALID_ACTION", "unsupported DaemonSet patch operation"))
	p := v.Patch{
		"updateStrategy": M{"type": "OnDelete"},
		"image":          a.Image,
	}
	c.DoIf(a.ConfigMap != "" || a.Secret != "", func() { p["envFrom"] = references(o, a) })
	return p
}

// daemonPods lists all Pods controlled by the given DaemonSet.
func (k *Kubernetes) daemonPods(ctx context.Context, t v.Target, ds *obj) []obj {
	var opts metav1.ListOptions
	if matchLabels := mapAt(ds, "spec", "selector", "matchLabels"); len(matchLabels) > 0 {
		sel := labels.Set{}
		for key, val := range matchLabels {
			if s, ok := val.(string); ok {
				sel[key] = s
			}
		}
		if len(sel) > 0 {
			opts.LabelSelector = sel.String()
		}
	}
	list := c.Must(k.client(t, "Pod").List(ctx, opts))
	dsUID := uid(ds)
	out := make([]obj, 0, len(list.Items))
	for i := range list.Items {
		pod := &list.Items[i]
		if owner(pod, "DaemonSet") == dsUID {
			if phase := textAt(pod, "status", "phase"); phase == "Failed" || phase == "Succeeded" {
				continue
			}
			out = append(out, *pod)
		}
	}
	return out
}

func (k *Kubernetes) matchingNodes(ctx context.Context, selector map[string]string) map[string]bool {
	sel := labels.Set{}
	for key, val := range selector {
		sel[key] = val
	}
	list := c.Must(k.Client.Resource(schema.GroupVersionResource{Version: "v1", Resource: "nodes"}).List(ctx, metav1.ListOptions{
		LabelSelector: sel.AsSelector().String(),
	}))
	out := make(map[string]bool, len(list.Items))
	for i := range list.Items {
		out[list.Items[i].GetName()] = true
	}
	return out
}

type daemonPodTarget struct {
	container, image, revision, generation string
	envFrom                                any
	minReadySeconds                        int64
}

func daemonTarget(ds *obj, name string, restoring bool) daemonPodTarget {
	ct := container(ds, name, true)
	target := daemonPodTarget{
		container:       at[string](ct, "name"),
		image:           at[string](ct, "image"),
		envFrom:         ct["envFrom"],
		revision:        cmp.Or(textAt(ds, "status", "updateRevision"), ds.GetAnnotations()["agentcd.io/target-revision"]),
		minReadySeconds: integer(ds, "spec", "minReadySeconds"),
	}
	// Restoring a previous template creates a new generation. Untouched
	// Pods already running that template still have their original number.
	// On real Kubernetes, pod-template-generation tracks the template-only
	// counter (deprecated.daemonset.template.generation), which diverges from
	// metadata.generation whenever non-template spec fields (like updateStrategy)
	// change.
	if !restoring {
		if tgen := ds.GetAnnotations()["deprecated.daemonset.template.generation"]; tgen != "" {
			target.generation = tgen
		} else if ds.GetGeneration() > 0 {
			target.generation = strconv.FormatInt(ds.GetGeneration(), 10)
		}
	}
	return target
}

func (target daemonPodTarget) matches(pod *obj) bool {
	if pod == nil || del(pod) {
		return false
	}
	ct := podContainer(pod, target.container, "spec", "containers")
	if ct == nil || at[string](ct, "image") != target.image {
		return false
	}
	if !v.JSONEqual(ct["envFrom"], target.envFrom) {
		return false
	}
	labels := pod.GetLabels()
	if target.revision != "" && labels["controller-revision-hash"] != target.revision {
		return false
	}
	gen := labels["pod-template-generation"]
	return gen == "" || target.generation == "" || gen == target.generation
}

// A starting Pod already consumes a wave slot but must not count as ready
// until its running container matches the template.
func (target daemonPodTarget) ready(pod *obj, now time.Time) bool {
	return daemonPodAvailable(pod, target.minReadySeconds, now) && target.matches(pod) && verifyPodRuntimeImage(pod, target.container, target.image)
}

func daemonWaveResult(waveName string, targetNodes, upgraded int, failed []string) M {
	slices.Sort(failed)
	failed = slices.Compact(failed)
	truncated := len(failed) > v.MaxFailedWaveNodes
	if truncated {
		failed = failed[:v.MaxFailedWaveNodes]
	}
	res := M{
		"wave":        waveName,
		"targetNodes": targetNodes,
		"upgraded":    upgraded,
	}
	if len(failed) > 0 {
		res["failedNodes"] = failed
	}
	if truncated {
		res["failedNodesTruncated"] = true
	}
	return res
}

func (k *Kubernetes) prepareDaemonWave(ctx context.Context, t *Task) {
	a := t.Action
	c.Ensure(a.Wave != nil, v.Err(422, "INVALID_ACTION", "daemonWave requires wave specification"))
	r := res("DaemonSet", a.Name)
	ds := k.mustGet(ctx, t.Target, r)
	c.Ensure(!del(ds), drift(r, "DaemonSet is being deleted"))
	c.Ensure(daemonStrategyType(ds) == "OnDelete" || t.InRestore && daemonStrategyType(ds) == "RollingUpdate", v.Err(409, v.CodeUnsupportedResource, "DaemonSet updateStrategy.type must be OnDelete before wave rollout"))
	verifyExpected(ds, r, t.Expected)
	waveName := cmp.Or(a.Wave.Name, "wave")
	contName := cmp.Or(a.Container, t.ApplicationContainer)
	if contName == "" && t.Expected != nil {
		for _, step := range t.Expected.Plan.Steps {
			if step.Action.Type == "daemonPatch" && step.Action.Name == a.Name && step.Action.Container != "" {
				contName = step.Action.Container
				break
			}
		}
	}
	t.Op.ObservedUID = uid(ds)
	t.Op.Change = &v.Change{
		Resource:  r,
		UID:       uid(ds),
		Container: contName,
		Marker:    t.Op.ID,
		Before:    v.Patch{"wave": waveName},
		After:     v.Patch{"wave": waveName},
	}
}

// execDaemonWave executes one aggregate wave step on an OnDelete DaemonSet:
//  1. Selects wave nodes by nodeSelector and/or percent deterministically.
//  2. Deletes old controller-revision-hash Pods respecting maxUnavailable.
//  3. Waits for replacement Pods on those nodes to be Ready on the target revision/image.
//  4. Returns a compact summary ({wave, targetNodes, upgraded, failedNodes<=16}) well under 780 KiB.
func (k *Kubernetes) execDaemonWave(ctx context.Context, t *Task) {
	a := t.Action
	c.Ensure(a.Wave != nil, v.Err(422, "INVALID_ACTION", "daemonWave requires wave specification"))
	r := res("DaemonSet", a.Name)
	ds := k.mustGet(ctx, t.Target, r)
	c.Ensure(!del(ds), drift(r, "DaemonSet is being deleted"))
	c.Ensure(t.Op.ObservedUID == "" || uid(ds) == t.Op.ObservedUID, drift(r, "DaemonSet UID changed"))
	rollingRestore := t.InRestore && daemonStrategyType(ds) == "RollingUpdate"
	c.Ensure(daemonStrategyType(ds) == "OnDelete" || rollingRestore, drift(r, "DaemonSet updateStrategy.type is no longer OnDelete"))
	verifyExpected(ds, r, t.Expected)

	contName := cmp.Or(a.Container, t.ApplicationContainer)
	if contName == "" && t.Op.Change != nil {
		contName = t.Op.Change.Container
	}
	if contName == "" && t.Expected != nil {
		for _, step := range t.Expected.Plan.Steps {
			if step.Action.Type == "daemonPatch" && step.Action.Name == a.Name && step.Action.Container != "" {
				contName = step.Action.Container
				break
			}
		}
	}
	target := daemonTarget(ds, contName, t.InRestore)
	c.Ensure(t.InRestore || a.Image == "" || a.Image == target.image, drift(r, "DaemonSet template image changed before wave rollout"))
	generation := ds.GetGeneration()
	wave := *a.Wave
	maxUnavail := max(1, wave.MaxUnavailable)

	pollInterval := k.wavePollInterval()
	podsByNode := func() map[string][]*obj {
		pods := k.daemonPods(ctx, t.Target, ds)
		out := map[string][]*obj{}
		for i := range pods {
			if node := textAt(&pods[i], "spec", "nodeName"); node != "" {
				out[node] = append(out[node], &pods[i])
			}
		}
		return out
	}
	byNode := podsByNode()
	refresh := func() {
		ds = k.mustGet(ctx, t.Target, r)
		c.Ensure(!del(ds) && (t.Op.ObservedUID == "" || uid(ds) == t.Op.ObservedUID), drift(r, "DaemonSet changed during wave rollout"))
		c.Ensure(ds.GetGeneration() == generation, drift(r, "DaemonSet template changed during wave rollout"))
		c.Ensure(daemonStrategyType(ds) == "OnDelete" || rollingRestore && daemonStrategyType(ds) == "RollingUpdate", drift(r, "DaemonSet updateStrategy changed during wave rollout"))
		byNode = podsByNode()
	}
	// A misscheduled Pod can mask a missing node in the raw Pod count.
	// Never choose a wave or spend disruption budget on that inventory.
	settled := func() bool {
		return daemonScheduled(ds) && len(byNode) == int(integer(ds, "status", "desiredNumberScheduled"))
	}
	for !settled() {
		ensureUnk(!t.ProbeOnly, "DaemonSet wave cannot be verified while scheduling is unsettled")
		if !until(ctx, pollInterval) {
			c.Check(ctx.Err())
		}
		refresh()
	}

	var allowedNodes map[string]bool
	if !t.InRestore && len(wave.NodeSelector) > 0 {
		allowedNodes = k.matchingNodes(ctx, wave.NodeSelector)
	}

	candidates := make([]string, 0, len(byNode))
	for node := range byNode {
		if allowedNodes == nil || allowedNodes[node] {
			candidates = append(candidates, node)
		}
	}
	slices.Sort(candidates)

	nodeUpgraded := func(node string, oldUID string) bool {
		// A Pod changed in place may already carry the target revision.
		// Its replacement needs a new UID and the actual target container.
		for _, p := range byNode[node] {
			if oldUID != "" && uid(p) == oldUID {
				continue
			}
			if target.ready(p, k.now()) {
				return true
			}
		}
		return false
	}

	if !t.InRestore && t.Expected != nil {
		// The previous votes can predate a restart or a Pod replacement.
		// Check their evidence again before this wave can delete any Pod.
		ready := make(map[string]bool, len(byNode))
		for node := range byNode {
			if nodeUpgraded(node, "") {
				ready[node] = true
			}
		}
		k.checkCompletedWaves(ctx, t.Expected, ds, ready)
	}
	targetNodes := candidates
	// Percent is a cumulative forward target. During rollback, Pods that
	// never changed must not consume the quota and hide upgraded nodes.
	if !t.InRestore && wave.Percent > 0 && wave.Percent < 100 && len(candidates) > 0 {
		var alreadyUp, starting, needUp []string
		for _, node := range candidates {
			switch {
			case nodeUpgraded(node, ""):
				alreadyUp = append(alreadyUp, node)
			case slices.ContainsFunc(byNode[node], func(p *obj) bool { return target.matches(p) || del(p) }):
				// A replacement still starting after a restart occupies a
				// slot, but cannot complete the wave until it is Ready.
				starting = append(starting, node)
			default:
				needUp = append(needUp, node)
			}
		}
		wantCount := max(1, int(math.Ceil(float64(len(candidates))*float64(wave.Percent)/100.0)))
		targetNodes = slices.Concat(alreadyUp, starting, needUp)[:min(wantCount, len(candidates))]
		slices.Sort(targetNodes)
	}

	if len(targetNodes) == 0 {
		// A workload with no scheduled nodes has nothing to roll. A missed
		// selector on an active fleet cannot count as a healthy canary.
		c.Ensure(t.InRestore || len(byNode) == 0, v.Err(409, "NOT_READY", "DaemonSet wave selector has no matching Pods"))
		Succeed(&t.Op, daemonWaveResult(wave.Name, 0, 0, nil))
		return
	}

	upgraded := map[string]bool{}
	pending := make([]string, 0, len(targetNodes))
	for _, n := range targetNodes {
		if nodeUpgraded(n, "") {
			upgraded[n] = true
		} else {
			pending = append(pending, n)
		}
	}

	// A probe may confirm completion from the current snapshot. Only the
	// worker may wait for replacements or start additional Pod deletions.
	ensureUnk(!t.ProbeOnly || len(pending) == 0, "DaemonSet wave Pods are not yet ready on the target template")
	inFlight := map[string]string{}
	failed := map[string]bool{}
	completed := false
	defer func() {
		if !completed && t.Op.Result == nil {
			allFailed := slices.Collect(maps.Keys(failed))
			allFailed = append(allFailed, pending...)
			for n := range inFlight {
				allFailed = append(allFailed, n)
			}
			t.Op.Result = daemonWaveResult(wave.Name, len(targetNodes), len(upgraded), allFailed)
		}
	}()

	if rollingRestore {
		for len(pending) > 0 {
			if !until(ctx, pollInterval) {
				c.Check(ctx.Err())
			}
			refresh()
			nextPending := pending[:0]
			for _, n := range pending {
				if nodeUpgraded(n, "") {
					upgraded[n] = true
				} else {
					nextPending = append(nextPending, n)
				}
			}
			pending = nextPending
		}
		completed = true
		Succeed(&t.Op, daemonWaveResult(wave.Name, len(targetNodes), len(upgraded), nil))
		return
	}

	for first := true; len(pending) > 0 || len(inFlight) > 0; first = false {
		if !first {
			refresh()
			if !settled() {
				if !until(ctx, pollInterval) {
					c.Check(ctx.Err())
				}
				continue
			}
			for node, oldUID := range inFlight {
				if nodeUpgraded(node, oldUID) {
					upgraded[node] = true
					delete(inFlight, node)
				}
			}
		}

		// Either observation can lag: count disruptions visible to the
		// controller as well as the Pods and our outstanding deletions.
		ready := func(node string) bool {
			return slices.ContainsFunc(byNode[node], func(p *obj) bool {
				ct := podContainer(p, target.container, "spec", "containers")
				return daemonPodAvailable(p, target.minReadySeconds, k.now()) && verifyPodRuntimeImage(p, target.container, at[string](ct, "image"))
			})
		}
		unavailable := 0
		for node := range byNode {
			if _, replacing := inFlight[node]; replacing || !ready(node) {
				unavailable++
			}
		}
		unavailable = max(unavailable, daemonUnavailable(ds))
		dispatched := false
		for len(pending) > 0 && len(inFlight) < maxUnavail {
			if unavailable >= maxUnavail {
				// Replacing a failed old Pod can heal it. A Ready Pod still
				// serving its minReadySeconds must be allowed to stabilize.
				i := slices.IndexFunc(pending, func(node string) bool { return !slices.ContainsFunc(byNode[node], podReady) })
				if i < 0 {
					break
				}
				pending[0], pending[i] = pending[i], pending[0]
			}
			node := pending[0]
			pending = pending[1:]
			if nodeUpgraded(node, "") {
				upgraded[node] = true
				continue
			}
			// Find the old Pod on this node to delete.
			var oldPod *obj
			for _, p := range byNode[node] {
				if !del(p) && !target.matches(p) {
					oldPod = p
					break
				}
			}
			if oldPod == nil {
				// Pod may already be deleting or recreating; track in-flight to await readiness.
				inFlight[node] = ""
				dispatched = true
				continue
			}
			c.Ensure(!isProtectedKindOrResource(oldPod.GetKind(), ""), v.Err(403, v.CodeProtectedResource, "refusing to delete protected resource"))
			wasReady := ready(node)
			if wasReady {
				unavailable++
			}
			oldUID := uid(oldPod)
			derr := k.client(t.Target, "Pod").Delete(ctx, oldPod.GetName(), metav1.DeleteOptions{
				Preconditions: &metav1.Preconditions{UID: new(oldPod.GetUID())},
			})
			if derr != nil && !apierrors.IsNotFound(derr) {
				if !apierrors.IsConflict(derr) && definitive(derr) {
					failed[node] = true
					allFailed := slices.Collect(maps.Keys(failed))
					allFailed = append(allFailed, pending...)
					for n := range inFlight {
						allFailed = append(allFailed, n)
					}
					t.Op.Result = daemonWaveResult(wave.Name, len(targetNodes), len(upgraded), allFailed)
					c.Check(derr)
				}
				// Transient or 409 Conflict delete failure: re-queue the node
				// and refresh Pod state on the next poll instead of marking it
				// in-flight (which would deadlock an OnDelete DaemonSet).
				if wasReady {
					unavailable--
				}
				pending = append([]string{node}, pending...)
				break
			}
			inFlight[node] = oldUID
			dispatched = true
		}

		if len(pending) == 0 && len(inFlight) == 0 {
			break
		}
		if dispatched && len(inFlight) > 0 {
			// Immediately give the scheduler/controller one poll tick before checking readiness.
			if !until(ctx, pollInterval) {
				allFailed := slices.Collect(maps.Keys(failed))
				allFailed = append(allFailed, pending...)
				for n := range inFlight {
					allFailed = append(allFailed, n)
				}
				t.Op.Result = daemonWaveResult(wave.Name, len(targetNodes), len(upgraded), allFailed)
				c.Check(ctx.Err())
			}
			continue
		}
		if !until(ctx, pollInterval) {
			allFailed := slices.Collect(maps.Keys(failed))
			allFailed = append(allFailed, pending...)
			for n := range inFlight {
				allFailed = append(allFailed, n)
			}
			t.Op.Result = daemonWaveResult(wave.Name, len(targetNodes), len(upgraded), allFailed)
			c.Check(ctx.Err())
		}
	}

	completed = true
	Succeed(&t.Op, daemonWaveResult(wave.Name, len(targetNodes), len(upgraded), nil))
}

func (k *Kubernetes) wavePollInterval() time.Duration {
	if k.PollInterval > 0 {
		return k.PollInterval
	}
	return 200 * time.Millisecond
}

func (k *Kubernetes) daemonAdoptionCandidate(ctx context.Context, app v.Application) (*v.AdoptionCandidate, error) {
	dsName := app.WorkloadName()
	ds := k.getOpt(ctx, app.Target, res("DaemonSet", dsName))
	if !unowned(ds, app.Target.App) {
		return nil, nil
	}
	ct := container(ds, app.Container, false)
	if ct == nil {
		return nil, nil
	}
	return &v.AdoptionCandidate{
		Slot:     v.Slot{Deployment: dsName, Track: "daemon"},
		UID:      uid(ds),
		Image:    at[string](ct, "image"),
		Replicas: int(integer(ds, "status", "desiredNumberScheduled")),
		Ready:    daemonStrategyType(ds) == "OnDelete" && daemonStableReady(ds),
	}, nil
}

func (k *Kubernetes) inspectDaemonAdoption(ctx context.Context, app v.Application, version string) (ref v.VersionRef) {
	t := app.Target
	dsName := app.WorkloadName()
	r := res("DaemonSet", dsName)
	ds := k.getOpt(ctx, t, r)
	c.Ensure(unowned(ds, t.App) && uid(ds) != "", adoptErr(r, "DaemonSet is missing, deleting, foreign-owned or labelled for another target"))
	c.Ensure(daemonStrategyType(ds) == "OnDelete", adoptErr(r, "DaemonSet updateStrategy.type must be OnDelete before adoption"))
	c.Ensure(daemonStableReady(ds), adoptErr(r, "DaemonSet must have all scheduled Pods ready before adoption"))

	ct := container(ds, app.Container, true)
	for _, art := range app.Versions {
		if (version == "" || art.Version == version) && ct["image"] == art.Image {
			c.Ensure(ref.Version == "", v.Err(409, "AMBIGUOUS_VERSION", "select the matching releaseVersion explicitly"))
			ref.Version, ref.Image, ref.Replicas, ref.ConfigMap, ref.ArtifactDigest, ref.ConfigDigest = art.Version, art.Image, cmp.Or(art.Replicas, int(integer(ds, "status", "desiredNumberScheduled"))), art.ConfigMap, v.Digest(art), c.Pick(art.ConfigMap != "", v.Digest(art.Config), "")
		}
	}
	c.Ensure(ref.Version != "", v.Err(409, "ARTIFACT_MISMATCH", "register a version matching the live DaemonSet image"))
	if ref.ConfigMap != "" {
		c.Ensure(unprefixedConfig(ct) == ref.ConfigMap, adoptErr(r, "DaemonSet container ConfigMap does not match declared version"))
	}
	if app.Secret != "" {
		c.Ensure(unprefixedSecret(ct) == app.Secret, adoptErr(r, "DaemonSet container Secret reference does not match application spec"))
	}

	pods := k.daemonPods(ctx, t, ds)
	issue := k.stablePodIssue(ds, pods, app, ref)
	c.Ensure(issue == "", adoptErr(r, issue))

	ref.Slot = v.Slot{Deployment: dsName, Track: "daemon"}
	state := &v.Adoption{Resources: []v.Baseline{baseline(r, ds)}}
	if ref.ConfigMap != "" {
		cr := res("ConfigMap", ref.ConfigMap)
		cfg := k.getOpt(ctx, t, cr)
		c.Ensure(unowned(cfg, t.App) && uid(cfg) != "" && matchesConfig(cfg, ref.ConfigDigest), adoptErr(cr, "need the matching immutable ConfigMap"))
		state.Resources = append(state.Resources, baseline(cr, cfg))
	}
	ref.Adopted = state
	return ref
}

func (k *workloadView) checkDaemonStable(ctx context.Context, app v.Application, ref v.VersionRef) {
	t := app.Target
	r := res("DaemonSet", app.WorkloadName())
	o, gerr := k.get(ctx, t, r)
	c.Ensure(!apierrors.IsNotFound(gerr), drift(r, "stable DaemonSet disappeared"))
	c.Check(gerr)
	k.owned(ctx, t, r, o)
	c.Ensure(unowned(o, t.App), drift(r, "DaemonSet has foreign controller or app label"))
	c.Ensure(daemonStrategyType(o) == "OnDelete", drift(r, "DaemonSet updateStrategy.type must be OnDelete"))
	ct := container(o, app.Container, true)
	c.Ensure(at[string](ct, "image") == ref.Image, drift(r, "DaemonSet image drifted"))
	if ref.ConfigMap != "" {
		c.Ensure(unprefixedConfig(ct) == ref.ConfigMap, drift(r, "DaemonSet ConfigMap reference drifted"))
		cmRes := res("ConfigMap", ref.ConfigMap)
		cfg, cerr := k.get(ctx, t, cmRes)
		c.Ensure(!apierrors.IsNotFound(cerr), drift(cmRes, "stable ConfigMap disappeared"))
		c.Check(cerr)
		k.owned(ctx, t, cmRes, cfg)
		c.Ensure(matchesConfig(cfg, ref.ConfigDigest), drift(cmRes, "stable ConfigMap changed"))
	}
	if app.Secret != "" {
		c.Ensure(unprefixedSecret(ct) == app.Secret, drift(r, "DaemonSet Secret reference drifted"))
	}
	c.Ensure(daemonStableReady(o), drift(r, "stable DaemonSet is not ready"))
	issue := k.stablePodIssue(o, k.daemonPods(ctx, t, o), app, ref)
	c.Ensure(issue == "", drift(r, issue))
}

func (k *Kubernetes) observeDaemonStable(ctx context.Context, app v.Application, ref v.VersionRef) stableCheck {
	x := stableCheck{k: k, app: app, ref: ref, Inspection: v.Inspection{Status: "Healthy", Health: "Healthy", Differences: []v.Difference{}}, gateway: true}
	r := res("DaemonSet", app.WorkloadName())
	o := x.load(ctx, r)
	if o == nil {
		x.Status = "Drifted"
		return x
	}
	desired := int(integer(o, "status", "desiredNumberScheduled"))
	x.ObservedReplicas = &desired
	x.ready = daemonStrategyType(o) == "OnDelete" && daemonStableReady(o)
	if ct := container(o, app.Container, false); ct != nil {
		img, cfg, sec := at[string](ct, "image"), unprefixedConfig(ct), unprefixedSecret(ct)
		x.ObservedImage, x.ObservedConfig = c.Pick(len(img) > 384, displayField("image", img), img), cfg
		x.ObservedVersion = c.Pick(img == ref.Image && (ref.ConfigMap == "" || cfg == ref.ConfigMap) && (app.Secret == "" || sec == app.Secret), ref.Version, "")
		x.diff(img != ref.Image, r, o, "image", ref.Image, img, false, false)
		if ref.ConfigMap != "" {
			x.diff(cfg != ref.ConfigMap, r, o, "configMap", ref.ConfigMap, cfg, false, false)
		}
		if app.Secret != "" && sec != app.Secret {
			x.diff(true, r, o, "extraConfiguration", app.Secret, sec, false, false)
			x.ObservedVersion, x.ready = "", false
		}
	} else {
		x.diff(true, r, o, "container", app.Container, "missing", false, false)
	}
	x.diff(daemonStrategyType(o) != "OnDelete", r, o, "updateStrategy", "OnDelete", daemonStrategyType(o), false, false)
	x.diff(!daemonStableReady(o), r, o, "readiness", "ready", "not ready", false, true)
	x.observeConfig(ctx)

	x.runningStatefulPods(r, o, k.daemonPods(ctx, app.Target, o))
	x.Status = c.Pick(x.Status == "Healthy", x.Health, x.Status)
	return x
}

func (k *Kubernetes) verifyDaemonGate(ctx context.Context, r *v.Run) {
	var latestWave *v.Attempt
	for i := len(r.Steps) - 1; i >= 0; i-- {
		if a := &r.Steps[i]; !a.Manual && a.UndoOf == "" && a.State == v.Succeeded && a.Type == "daemonWave" {
			latestWave = a
			break
		}
	}
	c.Ensure(latestWave != nil, v.Err(409, "NOT_READY", "DaemonSet wave completion evidence is missing"))
	idx := len(r.Plan.Steps) - 1
	for ; idx >= 0; idx-- {
		if r.Plan.Steps[idx].ID == latestWave.StepID {
			break
		}
	}
	c.Ensure(idx >= 0, v.Err(409, "NOT_READY", "DaemonSet wave step not found in plan"))
	act := r.Plan.Steps[idx].Action
	ds := k.mustGet(ctx, r.Target, act.Resource())
	c.Ensure(!del(ds) && daemonStrategyType(ds) == "OnDelete", drift(act.Resource(), "DaemonSet changed while waiting at wave gate"))
	c.Ensure(daemonScheduled(ds), v.Err(409, "NOT_READY", "DaemonSet scheduling changed while waiting at wave gate"))
	name := act.Container
	for _, step := range r.Plan.Steps[:idx] {
		if step.Action.Type == "daemonPatch" && step.Action.Name == act.Name {
			name = step.Action.Container
		}
	}
	target := daemonTarget(ds, name, false)
	ready := map[string]bool{}
	for _, pod := range k.daemonPods(ctx, r.Target, ds) {
		node := textAt(&pod, "spec", "nodeName")
		if node != "" && target.ready(&pod, k.now()) {
			ready[node] = true
		}
	}
	k.checkCompletedWaves(ctx, r, ds, ready)
}

func (k *Kubernetes) checkCompletedWaves(ctx context.Context, r *v.Run, ds *obj, ready map[string]bool) {
	for _, a := range r.Steps {
		if a.Manual || a.UndoOf != "" || a.State != v.Succeeded || a.Type != "daemonWave" {
			continue
		}
		i := slices.IndexFunc(r.Plan.Steps, func(s v.Step) bool { return s.ID == a.StepID })
		c.Ensure(i >= 0, v.Err(409, "NOT_READY", "DaemonSet wave step not found in plan"))
		act := r.Plan.Steps[i].Action
		c.Ensure(act.Name == ds.GetName() && (a.ObservedUID == "" || uid(ds) == a.ObservedUID), drift(act.Resource(), "DaemonSet changed while waiting at wave gate"))
		want, ok := c.ExactInt(a.Result["targetNodes"])
		c.Ensure(ok && want >= 0 && act.Wave != nil && valueInt(a.Result["upgraded"]) == want, v.Err(409, "NOT_READY", "DaemonSet wave completion evidence is incomplete"))
		var allowed map[string]bool
		if len(act.Wave.NodeSelector) > 0 {
			c.Ensure(want > 0 || integer(ds, "status", "desiredNumberScheduled") == 0, v.Err(409, "NOT_READY", "DaemonSet wave selector has no matching Pods"))
			allowed = k.matchingNodes(ctx, act.Wave.NodeSelector)
		} else if act.Wave.Percent == 100 {
			want = max(want, int(integer(ds, "status", "desiredNumberScheduled")))
			c.Ensure(daemonUnavailable(ds) == 0, v.Err(409, "NOT_READY", "DaemonSet has unavailable nodes at final wave gate"))
		}
		have := 0
		for node := range ready {
			if allowed == nil || allowed[node] {
				have++
			}
		}
		c.Ensure(have >= want, v.Err(409, "NOT_READY", "DaemonSet wave readiness changed while waiting"))
	}
}
