package executor

import (
	"cmp"
	"context"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	v "agentcd/api/v1alpha1"
	c "agentcd/internal/contract"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
)

// stsReplicas returns the effective replica count for a StatefulSet (Kubernetes defaults nil to 1).
func stsReplicas(o *obj) int64 {
	if o == nil {
		return 0
	}
	val, found, _ := unstructured.NestedInt64(o.Object, "spec", "replicas")
	if !found {
		return 1
	}
	return val
}

func effectiveUpdateStrategyType(o *obj) string {
	if t := textAt(o, "spec", "updateStrategy", "type"); t != "" {
		return t
	}
	return "RollingUpdate"
}

func effectivePartition(o *obj) int64 {
	if effectiveUpdateStrategyType(o) != "RollingUpdate" {
		return 0
	}
	return integer(o, "spec", "updateStrategy", "rollingUpdate", "partition")
}

func stsStableReady(o *obj) bool {
	if o == nil || del(o) {
		return false
	}
	replicas := stsReplicas(o)
	obsGen := integer(o, "status", "observedGeneration")
	if o.GetGeneration() > 0 && obsGen < o.GetGeneration() {
		return false
	}
	if integer(o, "status", "replicas") != replicas || integer(o, "status", "readyReplicas") != replicas {
		return false
	}
	if integer(o, "spec", "minReadySeconds") > 0 && integer(o, "status", "availableReplicas") != replicas {
		return false
	}
	curRev := textAt(o, "status", "currentRevision")
	updRev := textAt(o, "status", "updateRevision")
	if curRev != "" && updRev != "" && curRev != updRev {
		return false
	}
	if replicas > 0 && integer(o, "status", "updatedReplicas") != replicas && integer(o, "status", "currentReplicas") != replicas {
		return false
	}
	return true
}

func statefulFacts(o *obj) M {
	list := sliceAt(o, "spec", "template", "spec", "containers")
	containers := make([]M, len(list))
	for i, item := range list {
		ct := c.As[M](item)
		containers[i] = M{"name": ct["name"], "image": ct["image"], "envFrom": ct["envFrom"]}
	}
	return M{
		"name":               o.GetName(),
		"uid":                uid(o),
		"generation":         o.GetGeneration(),
		"observedGeneration": integer(o, "status", "observedGeneration"),
		"replicas":           stsReplicas(o),
		"readyReplicas":      integer(o, "status", "readyReplicas"),
		"updatedReplicas":    integer(o, "status", "updatedReplicas"),
		"currentReplicas":    integer(o, "status", "currentReplicas"),
		"updateStrategy":     effectiveUpdateStrategyType(o),
		"partition":          effectivePartition(o),
		"currentRevision":    textAt(o, "status", "currentRevision"),
		"updateRevision":     textAt(o, "status", "updateRevision"),
		"serviceName":        textAt(o, "spec", "serviceName"),
		"containers":         containers,
		"ready":              stsStableReady(o),
	}
}

func desiredStateful(o *obj, a v.Action) v.Patch {
	p := v.Patch{}
	switch a.Type {
	case "statefulPatch":
		c.Ensure(effectiveUpdateStrategyType(o) == "RollingUpdate", v.Err(409, v.CodeUnsupportedResource, "StatefulSet updateStrategy.type must be RollingUpdate"))
		liveReplicas := stsReplicas(o)
		if a.Replicas != nil {
			c.Ensure(int64(*a.Replicas) == liveReplicas, v.Err(409, "REPLICA_MISMATCH", "statefulPatch cannot change StatefulSet replicas from %d to %d", liveReplicas, *a.Replicas))
		}
		lockPartition := liveReplicas
		if a.Partition != nil {
			c.Ensure(int64(*a.Partition) >= liveReplicas, v.Err(422, "INVALID_ACTION", "statefulPatch partition (%d) must be >= replicas (%d) to prevent immediate Pod restarts", *a.Partition, liveReplicas))
			lockPartition = int64(*a.Partition)
		}
		p["updateStrategyType"] = "RollingUpdate"
		p["partition"] = lockPartition
		p["image"] = a.Image
		c.DoIf(a.ConfigMap != "" || a.Secret != "", func() { p["envFrom"] = references(o, a) })
	case "statefulPartition":
		c.Ensure(a.Partition != nil && *a.Partition >= 0, v.Err(422, "INVALID_ACTION", "statefulPartition requires a non-negative partition"))
		c.Ensure(effectiveUpdateStrategyType(o) == "RollingUpdate", v.Err(409, v.CodeUnsupportedResource, "StatefulSet updateStrategy.type must be RollingUpdate"))
		replicas := stsReplicas(o)
		c.Ensure(int64(*a.Partition) <= replicas, v.Err(422, "INVALID_ACTION", "partition %d exceeds StatefulSet replicas %d", *a.Partition, replicas))
		p["partition"] = int64(*a.Partition)
	default:
		c.Ensure(false, v.Err(422, "INVALID_ACTION", "unsupported StatefulSet operation"))
	}
	return p
}

// verifyStatefulImmutableClaims enforces the hard invariant that volumeClaimTemplates
// are never modified on a StatefulSet write.
func verifyStatefulImmutableClaims(beforeDigest string, after *obj) {
	afterDigest := v.Digest(field(after, "spec", "volumeClaimTemplates"))
	c.Ensure(beforeDigest == afterDigest, v.Err(403, v.CodeProtectedResource, "modifying StatefulSet volumeClaimTemplates is permanently prohibited"))
}

// statefulPods lists Pods owned by the given StatefulSet.
func (k *Kubernetes) statefulPods(ctx context.Context, t v.Target, sts *obj) []obj {
	var opts metav1.ListOptions
	if matchLabels := mapAt(sts, "spec", "selector", "matchLabels"); len(matchLabels) > 0 {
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
	stsUID := uid(sts)
	out := make([]obj, 0, len(list.Items))
	for i := range list.Items {
		pod := &list.Items[i]
		if owner(pod, "StatefulSet") == stsUID {
			out = append(out, *pod)
		}
	}
	return out
}

func statefulPodOrdinal(stsName, podName string) (int64, bool) {
	prefix := stsName + "-"
	if !strings.HasPrefix(podName, prefix) {
		return 0, false
	}
	n, err := strconv.ParseInt(strings.TrimPrefix(podName, prefix), 10, 64)
	if err != nil || n < 0 {
		return 0, false
	}
	return n, true
}

func podMatchesVersion(pod *obj, name, image, config string) bool {
	ct := podContainer(pod, name, "spec", "containers")
	return ct != nil && at[string](ct, "image") == image && (config == "" || unprefixedConfig(ct) == config) && verifyPodRuntimeImage(pod, name, image)
}

// Workload status can lag a Pod deletion or restart. Count each expected
// ordinal or scheduled node once, using the Pods owned by this workload UID.
func (k *Kubernetes) workloadPodIssue(workload *obj, pods []obj) string {
	daemon := workload.GetKind() == "DaemonSet"
	want, revision := stsReplicas(workload), textAt(workload, "status", "currentRevision")
	if daemon {
		want, revision = integer(workload, "status", "desiredNumberScheduled"), textAt(workload, "status", "updateRevision")
	}
	if int64(len(pods)) != want {
		return fmt.Sprintf("expected %d Pods, found %d", want, len(pods))
	}
	start := integer(workload, "spec", "ordinals", "start")
	now := k.now()
	seen := make(map[string]bool, len(pods))
	for i := range pods {
		pod := &pods[i]
		key := pod.GetName()
		if daemon {
			key = textAt(pod, "spec", "nodeName")
			if !daemonPodAvailable(pod, integer(workload, "spec", "minReadySeconds"), now) {
				return "unavailable DaemonSet Pod " + pod.GetName()
			}
		} else if ordinal, ok := statefulPodOrdinal(workload.GetName(), key); !ok || ordinal < start || ordinal >= start+want {
			return "unexpected StatefulSet ordinal for Pod " + key
		}
		if key == "" || seen[key] || !podReady(pod) {
			return "missing, duplicate or unready Pod placement: " + pod.GetName()
		}
		seen[key] = true
		if revision != "" && pod.GetLabels()["controller-revision-hash"] != revision {
			return "unexpected revision on Pod " + pod.GetName()
		}
	}
	return ""
}

func (k *Kubernetes) stablePodIssue(workload *obj, pods []obj, app v.Application, ref v.VersionRef) string {
	if issue := k.workloadPodIssue(workload, pods); issue != "" {
		return issue
	}
	main := container(workload, app.Container, false)
	for i := range pods {
		pod := &pods[i]
		if !podMatchesVersion(pod, app.Container, ref.Image, ref.ConfigMap) {
			return "image or configuration mismatch on Pod " + pod.GetName()
		}
		podCt := podContainer(pod, app.Container, "spec", "containers")
		if app.Secret != "" && unprefixedSecret(podCt) != app.Secret {
			return "secret reference mismatch on Pod " + pod.GetName()
		}
		if main != nil && !v.JSONEqual(podCt["envFrom"], main["envFrom"]) {
			return "envFrom mismatch on Pod " + pod.GetName()
		}
	}
	return ""
}

// checkStatefulPartitionReady verifies both sides of the partition.
// Kubernetes partitions count positions relative to spec.ordinals.start.
// Pod names and PVC names use absolute ordinals.
func (k *Kubernetes) checkStatefulPartitionReady(ctx context.Context, t *Task, o *obj) (M, bool) {
	r := res("StatefulSet", o.GetName())
	c.Ensure(!del(o), drift(r, "StatefulSet is being deleted"))
	replicas := stsReplicas(o)
	if t.Action.Replicas != nil {
		c.Ensure(replicas == int64(*t.Action.Replicas), drift(r, "StatefulSet replicas changed during rollout"))
	}
	c.Ensure(t.Action.Partition != nil && *t.Action.Partition >= 0, v.Err(422, "INVALID_ACTION", "statefulReady requires partition"))
	p := int64(*t.Action.Partition)
	c.Ensure(effectiveUpdateStrategyType(o) == "RollingUpdate" && effectivePartition(o) == p, drift(r, "StatefulSet updateStrategy or partition drifted"))

	obsGen := integer(o, "status", "observedGeneration")
	updateRev := textAt(o, "status", "updateRevision")
	currentRev := textAt(o, "status", "currentRevision")
	expectedUpdated := max(int64(0), replicas-p)
	expectedUntouched := min(replicas, p)

	pods := k.statefulPods(ctx, t.Target, o)
	byOrdinal := make(map[int64]*obj, len(pods))
	for i := range pods {
		if ord, ok := statefulPodOrdinal(o.GetName(), pods[i].GetName()); ok {
			byOrdinal[ord] = &pods[i]
		}
	}

	contName := cmp.Or(t.Action.Container, t.ApplicationContainer)
	wantSecret := t.Action.Secret
	// The persisted statefulReady action does not include the container or secret.
	// Recover them from the approved patch, including for pre-upgrade plans.
	if (contName == "" || wantSecret == "") && t.Expected != nil {
		for _, step := range t.Expected.Plan.Steps {
			if step.Action.Type == "statefulPatch" && step.Action.Name == o.GetName() {
				contName = cmp.Or(contName, step.Action.Container)
				wantSecret = cmp.Or(wantSecret, step.Action.Secret)
				break
			}
		}
	}
	ct := container(o, contName, true)
	contName = at[string](ct, "name")
	wantImg, wantCfg := cmp.Or(t.Action.Image, at[string](ct, "image")), t.Action.ConfigMap
	if t.Release != nil {
		wantCfg = t.Release.Candidate.ConfigMap
		if t.InRestore && t.Release.Stable != nil {
			wantCfg = t.Release.Stable.ConfigMap
		}
	}

	var updatedReady, untouchedReady int64
	start := integer(o, "spec", "ordinals", "start")
	for index := range replicas {
		pod := byOrdinal[start+index]
		if pod == nil || del(pod) {
			continue
		}
		rev := pod.GetLabels()["controller-revision-hash"]
		podCt := podContainer(pod, contName, "spec", "containers")
		if index < p {
			// Hard partition isolation check: untouched ordinals MUST NOT receive updateRevision.
			if currentRev != "" && updateRev != "" && currentRev != updateRev && rev == updateRev {
				c.Check(drift(r, fmt.Sprintf("partition isolation violated: pod %s (index %d < partition %d) moved to updateRevision %s", pod.GetName(), index, p, updateRev)))
			}
			revOK := currentRev == "" || rev == currentRev
			if t.Release != nil && t.Release.Stable != nil {
				stable := t.Release.Stable
				revOK = revOK && podMatchesVersion(pod, contName, stable.Image, stable.ConfigMap)
			}
			if wantSecret != "" {
				revOK = revOK && podCt != nil && unprefixedSecret(podCt) == wantSecret
			}
			if podReady(pod) && revOK {
				untouchedReady++
			}
		} else {
			revOK := updateRev != "" && rev == updateRev
			envOK := podCt != nil && v.JSONEqual(podCt["envFrom"], ct["envFrom"]) && (wantSecret == "" || unprefixedSecret(podCt) == wantSecret)
			if podReady(pod) && revOK && envOK && podMatchesVersion(pod, contName, wantImg, wantCfg) {
				updatedReady++
			}
		}
	}

	genOK := o.GetGeneration() == 0 || obsGen >= o.GetGeneration()
	statusReplicasOK := integer(o, "status", "replicas") == replicas && integer(o, "status", "readyReplicas") == replicas &&
		(integer(o, "spec", "minReadySeconds") == 0 || integer(o, "status", "availableReplicas") == replicas)
	updCount := integer(o, "status", "updatedReplicas")
	statusUpdatedOK := updCount == expectedUpdated || (currentRev == updateRev && updCount == replicas)
	if p == 0 && updateRev != "" && currentRev != "" && currentRev != updateRev {
		statusUpdatedOK = false
	}
	ready := genOK && updateRev != "" && statusReplicasOK && statusUpdatedOK && int64(len(pods)) == replicas && updatedReady == expectedUpdated && untouchedReady == expectedUntouched
	if ready {
		k.verifyStatefulPVCs(ctx, t, o, pods)
	}

	facts := M{
		"name":               o.GetName(),
		"uid":                uid(o),
		"generation":         o.GetGeneration(),
		"observedGeneration": obsGen,
		"replicas":           replicas,
		"readyReplicas":      integer(o, "status", "readyReplicas"),
		"updatedReplicas":    integer(o, "status", "updatedReplicas"),
		"partition":          p,
		"currentRevision":    currentRev,
		"updateRevision":     updateRev,
		"updatedOrdinals":    updatedReady,
		"untouchedOrdinals":  untouchedReady,
		"ready":              ready,
	}
	return facts, ready
}

// An approval may outlive the Pod evidence it was based on. Recheck the
// previous partition before changing which ordinals Kubernetes can restart.
func (k *Kubernetes) verifyStatefulAdvance(ctx context.Context, t *Task, o *obj) {
	r := t.Action.Resource()
	verifyExpected(o, r, t.Expected)
	if t.Release == nil || t.Expected == nil {
		return
	}
	partition := int(effectivePartition(o))
	if partition >= int(stsReplicas(o)) {
		// The initial template lock does not roll any Pods. Its generation
		// need not have reached status yet, but the original Pods must be ready.
		if ref := t.Release.Stable; ref != nil {
			contName := cmp.Or(t.Action.Container, t.ApplicationContainer)
			wantSecret := t.Action.Secret
			if contName == "" || wantSecret == "" {
				for _, step := range t.Expected.Plan.Steps {
					if step.Action.Type == "statefulPatch" && step.Action.Name == o.GetName() {
						contName = cmp.Or(contName, step.Action.Container)
						wantSecret = cmp.Or(wantSecret, step.Action.Secret)
						break
					}
				}
			}
			stableWorkload := o
			for i := len(t.Expected.Steps) - 1; i >= 0; i-- {
				st := &t.Expected.Steps[i]
				if st.Type == "statefulPatch" && st.State == v.Succeeded && st.UndoOf == "" && st.Change != nil && st.Change.Resource == r {
					contName = cmp.Or(contName, st.Change.Container)
					if rawEnv, hasEnv := st.Change.Before["envFrom"]; hasEnv {
						stableWorkload = o.DeepCopy()
						if ct := container(stableWorkload, contName, false); ct != nil {
							if rawEnv == nil {
								delete(ct, "envFrom")
							} else {
								ct["envFrom"] = rawEnv
							}
						}
					}
					break
				}
			}
			app := v.Application{Container: contName, Secret: wantSecret}
			pods := k.statefulPods(ctx, t.Target, o)
			k.verifyStatefulPVCs(ctx, t, o, pods)
			issue := k.stablePodIssue(stableWorkload, pods, app, *ref)
			c.Ensure(issue == "", drift(r, issue))
		}
		return
	}
	candidate := t.Release.Candidate
	check := *t
	check.Action = v.Action{Type: "statefulReady", Name: r.Name, Image: candidate.Image, Replicas: &candidate.Replicas, Partition: &partition}
	_, ok := k.checkStatefulPartitionReady(ctx, &check, o)
	c.Ensure(ok, v.Err(409, "NOT_READY", "previous StatefulSet partition is no longer ready"))
}

func (k *Kubernetes) execStatefulReady(ctx context.Context, t *Task) {
	r := t.Action.Resource()
	var result M
	poll(ctx, 500*time.Millisecond, &t.Op.Result, &result, func() bool {
		o := k.mustGet(ctx, t.Target, r)
		c.Ensure(t.Op.ObservedUID == "" || uid(o) == t.Op.ObservedUID, drift(r, "UID changed during readiness observation"))
		verifyExpected(o, r, t.Expected)
		var ok bool
		result, ok = k.checkStatefulPartitionReady(ctx, t, o)
		return ok
	})
	Succeed(&t.Op, result)
}

// Only claims referenced by this StatefulSet's active ordinals and volumes
// participate. Retained claims from scaled-down ordinals are unrelated.
func (k *Kubernetes) listStatefulPVCs(ctx context.Context, t v.Target, sts *obj, pods []obj) ([]string, string) {
	claims := map[string]string{}
	replicas := stsReplicas(sts)
	start := integer(sts, "spec", "ordinals", "start")
	stsName := sts.GetName()
	for _, raw := range sliceAt(sts, "spec", "volumeClaimTemplates") {
		if tpl := c.As[M](raw); tpl != nil {
			if tplName := at[string](at[M](tpl, "metadata"), "name"); tplName != "" {
				for index := range replicas {
					claims[fmt.Sprintf("%s-%s-%d", tplName, stsName, start+index)] = ""
				}
			}
		}
	}
	collect := func(volumes []any) {
		for _, raw := range volumes {
			if pvc := at[M](c.As[M](raw), "persistentVolumeClaim"); pvc != nil {
				if claim := at[string](pvc, "claimName"); claim != "" {
					claims[claim] = ""
				}
			}
		}
	}
	collect(sliceAt(sts, "spec", "template", "spec", "volumes"))
	for i := range pods {
		collect(sliceAt(&pods[i], "spec", "volumes"))
	}
	if len(claims) == 0 {
		return nil, v.Digest(claims)
	}
	if len(claims) <= 32 {
		pvcClient := k.client(t, "PersistentVolumeClaim")
		for name := range claims {
			pvc, err := pvcClient.Get(ctx, name, metav1.GetOptions{})
			if apierrors.IsNotFound(err) {
				continue
			}
			c.Check(err)
			if !del(pvc) {
				claims[name] = uid(pvc)
			}
		}
	} else {
		opts := metav1.ListOptions{Limit: 128}
		for {
			list := c.Must(k.client(t, "PersistentVolumeClaim").List(ctx, opts))
			for i := range list.Items {
				pvc := &list.Items[i]
				if _, expected := claims[pvc.GetName()]; expected && !del(pvc) {
					claims[pvc.GetName()] = uid(pvc)
				}
			}
			if opts.Continue = list.GetContinue(); opts.Continue == "" {
				break
			}
		}
	}
	for _, id := range claims {
		if id == "" {
			return nil, ""
		}
	}
	return slices.Sorted(maps.Keys(claims)), v.Digest(claims)
}

func (k *Kubernetes) pinStatefulPVCs(ctx context.Context, p *v.Preview, sts *obj) {
	_, digest := k.listStatefulPVCs(ctx, p.Target, sts, k.statefulPods(ctx, p.Target, sts))
	stable := p.Release.Stable
	c.Ensure(digest != "" && (stable == nil || stable.PVCIdentityDigest == "" || stable.PVCIdentityDigest == digest), drift(res("StatefulSet", sts.GetName()), "PVC missing, deleting or replaced"))
	p.Release.Candidate.PVCIdentityDigest = digest
	if stable != nil && stable.PVCIdentityDigest == "" {
		// An older record has no historical proof. Bind the reviewed live
		// identities for this release and its undo, leaving the source intact.
		previous := *stable
		previous.PVCIdentityDigest = digest
		p.Release.Stable = &previous
	}
}

func (k *Kubernetes) verifyStatefulPVCs(ctx context.Context, t *Task, sts *obj, pods []obj) {
	if t.Release == nil {
		return
	}
	want := t.Release.Candidate.PVCIdentityDigest
	if t.Release.Stable != nil && t.Release.Stable.PVCIdentityDigest != "" {
		want = t.Release.Stable.PVCIdentityDigest
	}
	if want == "" {
		return // In-flight release persisted before PVC identity tracking.
	}
	if pods == nil {
		pods = k.statefulPods(ctx, t.Target, sts)
	}
	_, got := k.listStatefulPVCs(ctx, t.Target, sts, pods)
	c.Ensure(got == want, drift(res("StatefulSet", sts.GetName()), "PVC missing, deleting or replaced"))
}

func (k *Kubernetes) statefulAdoptionCandidate(ctx context.Context, app v.Application) (*v.AdoptionCandidate, error) {
	stsName := app.WorkloadName()
	sts := k.getOpt(ctx, app.Target, res("StatefulSet", stsName))
	if !unowned(sts, app.Target.App) {
		return nil, nil
	}
	ct := container(sts, app.Container, false)
	if ct == nil {
		return nil, nil
	}
	return &v.AdoptionCandidate{
		Slot:     v.Slot{Deployment: stsName, Track: "stateful"},
		UID:      uid(sts),
		Image:    at[string](ct, "image"),
		Replicas: int(stsReplicas(sts)),
		Ready:    effectiveUpdateStrategyType(sts) == "RollingUpdate" && effectivePartition(sts) == 0 && stsStableReady(sts),
	}, nil
}

func (k *Kubernetes) inspectStatefulAdoption(ctx context.Context, app v.Application, version string) (ref v.VersionRef) {
	t := app.Target
	stsName := app.WorkloadName()
	r := res("StatefulSet", stsName)
	sts := k.getOpt(ctx, t, r)
	c.Ensure(unowned(sts, t.App) && uid(sts) != "", adoptErr(r, "StatefulSet is missing, deleting, foreign-owned or labelled for another target"))
	c.Ensure(effectiveUpdateStrategyType(sts) == "RollingUpdate", adoptErr(r, "StatefulSet updateStrategy.type must be RollingUpdate"))
	c.Ensure(effectivePartition(sts) == 0, adoptErr(r, "StatefulSet rollingUpdate.partition must be 0 before adoption"))
	c.Ensure(stsStableReady(sts), adoptErr(r, "StatefulSet must have all replicas ready on a single revision"))

	wantSvc := ""
	if app.Workload != nil {
		wantSvc = app.Workload.ServiceName
	}
	if wantSvc != "" {
		c.Ensure(textAt(sts, "spec", "serviceName") == wantSvc, adoptErr(r, "StatefulSet spec.serviceName does not match workload.serviceName"))
	}

	ct := container(sts, app.Container, true)
	replicas := stsReplicas(sts)
	for _, art := range app.Versions {
		if (version == "" || art.Version == version) && ct["image"] == art.Image && int64(art.Replicas) == replicas {
			c.Ensure(ref.Version == "", v.Err(409, "AMBIGUOUS_VERSION", "select the matching releaseVersion explicitly"))
			ref.Version, ref.Image, ref.Replicas, ref.ConfigMap, ref.ArtifactDigest, ref.ConfigDigest = art.Version, art.Image, art.Replicas, art.ConfigMap, v.Digest(art), c.Pick(art.ConfigMap != "", v.Digest(art.Config), "")
		}
	}
	c.Ensure(ref.Version != "", v.Err(409, "ARTIFACT_MISMATCH", "register a version matching the live StatefulSet image and replica count"))
	c.Ensure(app.Risk.MaxReplicas == 0 || ref.Replicas <= app.Risk.MaxReplicas, v.Err(409, "REPLICA_LIMIT", "live replica count exceeds the application limit"))
	if ref.ConfigMap != "" {
		c.Ensure(unprefixedConfig(ct) == ref.ConfigMap, adoptErr(r, "StatefulSet container ConfigMap does not match declared version"))
	}
	if app.Secret != "" {
		c.Ensure(unprefixedSecret(ct) == app.Secret, adoptErr(r, "StatefulSet container Secret reference does not match application spec"))
	}

	ref.Slot = v.Slot{Deployment: stsName, Track: "stateful"}
	state := &v.Adoption{Resources: []v.Baseline{baseline(r, sts)}}

	svcName := cmp.Or(wantSvc, app.Service)
	if svcName != "" {
		sr := res("Service", svcName)
		svc := k.getOpt(ctx, t, sr)
		c.Ensure(unowned(svc, t.App) && uid(svc) != "", adoptErr(sr, "associated Service is missing, deleting, foreign-owned or labelled for another target"))
		state.Resources = append(state.Resources, baseline(sr, svc))
	}
	if ref.ConfigMap != "" {
		cr := res("ConfigMap", ref.ConfigMap)
		cfg := k.getOpt(ctx, t, cr)
		c.Ensure(unowned(cfg, t.App) && uid(cfg) != "" && matchesConfig(cfg, ref.ConfigDigest), adoptErr(cr, "need the matching immutable ConfigMap"))
		state.Resources = append(state.Resources, baseline(cr, cfg))
	}

	pods := k.statefulPods(ctx, t, sts)
	issue := k.stablePodIssue(sts, pods, app, ref)
	c.Ensure(issue == "", adoptErr(r, issue))

	// Strictly read-only PVC inventory (never mutated or deleted).
	state.ReadOnlyPVCs, ref.PVCIdentityDigest = k.listStatefulPVCs(ctx, t, sts, pods)
	c.Ensure(ref.PVCIdentityDigest != "", adoptErr(r, "expected PVC missing or deleting"))
	ref.Adopted = state
	return ref
}

func (k *workloadView) checkStatefulStable(ctx context.Context, app v.Application, ref v.VersionRef) {
	t := app.Target
	stsName := app.WorkloadName()
	r := res("StatefulSet", stsName)
	o, gerr := k.get(ctx, t, r)
	c.Ensure(!apierrors.IsNotFound(gerr), drift(r, "stable StatefulSet disappeared"))
	c.Check(gerr)
	k.owned(ctx, t, r, o)
	c.Ensure(unowned(o, t.App), drift(r, "StatefulSet has foreign controller or app label"))
	c.Ensure(effectiveUpdateStrategyType(o) == "RollingUpdate", drift(r, "StatefulSet updateStrategy.type must be RollingUpdate"))
	c.Ensure(effectivePartition(o) == 0, drift(r, "StatefulSet partition must be 0 in stable state"))
	c.Ensure(stsReplicas(o) == int64(ref.Replicas), drift(r, "StatefulSet replicas drifted"))
	ct := container(o, app.Container, true)
	c.Ensure(at[string](ct, "image") == ref.Image, drift(r, "StatefulSet image drifted"))
	if ref.ConfigMap != "" {
		c.Ensure(unprefixedConfig(ct) == ref.ConfigMap, drift(r, "StatefulSet ConfigMap reference drifted"))
		cmRes := res("ConfigMap", ref.ConfigMap)
		cfg, cerr := k.get(ctx, t, cmRes)
		c.Ensure(!apierrors.IsNotFound(cerr), drift(cmRes, "stable ConfigMap disappeared"))
		c.Check(cerr)
		k.owned(ctx, t, cmRes, cfg)
		c.Ensure(matchesConfig(cfg, ref.ConfigDigest), drift(cmRes, "stable ConfigMap changed"))
	}
	if app.Secret != "" {
		c.Ensure(unprefixedSecret(ct) == app.Secret, drift(r, "StatefulSet Secret reference drifted"))
	}
	if app.Workload != nil && app.Workload.ServiceName != "" {
		c.Ensure(textAt(o, "spec", "serviceName") == app.Workload.ServiceName, drift(r, "StatefulSet serviceName drifted"))
	}
	c.Ensure(stsStableReady(o), drift(r, "stable StatefulSet is not ready"))
	pods := k.statefulPods(ctx, t, o)
	if ref.PVCIdentityDigest != "" {
		_, digest := k.listStatefulPVCs(ctx, t, o, pods)
		c.Ensure(digest == ref.PVCIdentityDigest, drift(r, "PVC missing, deleting or replaced"))
	}
	issue := k.stablePodIssue(o, pods, app, ref)
	c.Ensure(issue == "", drift(r, issue))
}

func (k *Kubernetes) observeStatefulStable(ctx context.Context, app v.Application, ref v.VersionRef) stableCheck {
	x := stableCheck{k: k, app: app, ref: ref, Inspection: v.Inspection{Status: "Healthy", Health: "Healthy", Differences: []v.Difference{}}, gateway: true}
	r := res("StatefulSet", app.WorkloadName())
	o := x.load(ctx, r)
	if o == nil {
		x.Status = "Drifted"
		return x
	}
	replicas := int(stsReplicas(o))
	x.ObservedReplicas = &replicas
	ready := stsStableReady(o) && effectiveUpdateStrategyType(o) == "RollingUpdate" && effectivePartition(o) == 0
	x.ready = ready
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
	x.diff(replicas != ref.Replicas, r, o, "replicas", ref.Replicas, replicas, false, false)
	x.diff(effectiveUpdateStrategyType(o) != "RollingUpdate", r, o, "updateStrategyType", "RollingUpdate", effectiveUpdateStrategyType(o), false, false)
	x.diff(effectivePartition(o) != 0, r, o, "partition", 0, effectivePartition(o), false, false)
	x.diff(!stsStableReady(o), r, o, "readiness", "ready", "not ready", false, true)
	x.observeConfig(ctx)

	pods := k.statefulPods(ctx, app.Target, o)
	x.runningStatefulPods(r, o, pods)
	if ref.PVCIdentityDigest != "" {
		if _, digest := k.listStatefulPVCs(ctx, app.Target, o, pods); digest != ref.PVCIdentityDigest {
			x.diff(true, r, o, "pvcIdentity", ref.PVCIdentityDigest, digest, false, false)
			x.ObservedVersion, x.Health, x.ready = "", "Unhealthy", false
		}
	}
	x.Status = c.Pick(x.Status == "Healthy", x.Health, x.Status)
	return x
}

func (x *stableCheck) runningStatefulPods(r v.Resource, workload *obj, pods []obj) {
	if issue := x.k.workloadPodIssue(workload, pods); issue != "" {
		x.diff(true, r, workload, "runningPodReadiness", "all expected Pods ready", issue, false, true)
		x.ready = false
	}
	type rev struct {
		image, config string
		unverified    bool
	}
	counts, mismatched, runtimeMismatch := map[rev]v.PodVersion{}, 0, 0
	main := container(workload, x.app.Container, false)
	for i := range pods {
		if p := &pods[i]; !del(p) {
			var g rev
			if ct := podContainer(p, x.app.Container, "spec", "containers"); ct != nil {
				g.image, g.config = at[string](ct, "image"), unprefixedConfig(ct)
				g.unverified = (main != nil && !v.JSONEqual(ct["envFrom"], main["envFrom"])) || (x.app.Secret != "" && unprefixedSecret(ct) != x.app.Secret)
			}
			mismatched += c.Pick(g.image != x.ref.Image || (x.ref.ConfigMap != "" && g.config != x.ref.ConfigMap) || g.unverified, 1, 0)
			ready := podReady(p)
			if ready && !verifyPodRuntimeImage(p, x.app.Container, g.image) {
				runtimeMismatch++
				ready = false
			}
			pv := counts[g]
			pv.Unverified = g.unverified
			pv.Image, pv.ConfigMap, pv.Replicas, pv.Ready = displayField("image", g.image), g.config, pv.Replicas+1, pv.Ready+c.Pick(ready, 1, 0)
			counts[g] = pv
		}
	}
	x.Running = slices.SortedFunc(maps.Values(counts), func(a, b v.PodVersion) int {
		return cmp.Or(strings.Compare(a.Image, b.Image), strings.Compare(a.ConfigMap, b.ConfigMap), cmp.Compare(c.Pick(a.Unverified, 1, 0), c.Pick(b.Unverified, 1, 0)))
	})
	if len(x.Running) > 8 {
		others := v.PodVersion{Image: "[other revisions]"}
		c.Each(x.Running[7:], func(rv v.PodVersion) {
			others.Replicas, others.Ready = others.Replicas+rv.Replicas, others.Ready+rv.Ready
		})
		x.Running = append(x.Running[:7], others)
	}
	c.DoIf(mismatched > 0, func() {
		x.diff(true, r, workload, "runningPodMismatch", 0, mismatched, false, !x.ready || x.ObservedImage != x.ref.Image)
		x.ObservedVersion, x.Health, x.ready = "", "Unhealthy", false
	})
	if runtimeMismatch > 0 {
		x.diff(true, r, workload, "runningPodRuntime", 0, runtimeMismatch, false, true)
		x.ObservedVersion, x.ready = "", false
	}
}

func (k *Kubernetes) verifyStatefulGate(ctx context.Context, r *v.Run) {
	var latestReady *v.Attempt
	for i := len(r.Steps) - 1; i >= 0; i-- {
		if a := &r.Steps[i]; !a.Manual && a.UndoOf == "" && a.State == v.Succeeded && a.Type == "statefulReady" {
			latestReady = a
			break
		}
	}
	c.Ensure(latestReady != nil, v.Err(409, "NOT_READY", "StatefulSet partition readiness evidence is missing"))
	idx := len(r.Plan.Steps) - 1
	for ; idx >= 0; idx-- {
		if r.Plan.Steps[idx].ID == latestReady.StepID {
			break
		}
	}
	c.Ensure(idx >= 0, v.Err(409, "NOT_READY", "StatefulSet readiness step not found in plan"))
	act := r.Plan.Steps[idx].Action
	o := k.mustGet(ctx, r.Target, act.Resource())
	wantUID := at[string](latestReady.Result, "uid")
	c.Ensure(wantUID == "" || uid(o) == wantUID, drift(act.Resource(), "StatefulSet UID changed while waiting at gate"))
	_, ok := k.checkStatefulPartitionReady(ctx, &Task{Target: r.Target, Action: act, Release: r.Release, Expected: r}, o)
	c.Ensure(ok, v.Err(409, "NOT_READY", "StatefulSet partition readiness changed while waiting"))
}
