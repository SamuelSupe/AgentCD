package executor

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/store"
	"agentcd/internal/workflow"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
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
	x.Differences = append(x.Differences, v.Difference{Resource: res, UID: uid, Field: key, Expected: displayField(key, want), Actual: displayField(key, got), Fingerprint: v.Digest([]any{want, got}), Repairable: repairable, HealthOnly: health})
	if health {
		x.Health = "Unhealthy"
	} else {
		x.Status = "Drifted"
	}
}
func (x *observation) flag(bad bool, res v.Resource, o *obj, key string, want, got any, health bool) {
	if bad {
		x.add(res, o, key, want, got, false, health)
	}
}
func displayField(field string, value any) string {
	if value == nil {
		return "absent"
	}
	switch field {
	case "envFrom":
		var names []string
		for _, raw := range as[[]any](value) {
			m := as[M](raw)
			if ref := at[M](m, "configMapRef"); ref != nil {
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
		for _, raw := range as[[]any](value) {
			for _, b := range at[[]any](as[M](raw), "backendRefs") {
				ref := as[M](b)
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
func unprefixedConfig(container M) (name string) {
	for _, raw := range at[[]any](container, "envFrom") {
		if e := as[M](raw); e["prefix"] == nil || e["prefix"] == "" {
			if ref := at[M](e, "configMapRef"); ref != nil {
				if name != "" {
					return "[multiple]"
				}
				name = at[string](ref, "name")
			}
		}
	}
	return name
}
func (x *observation) runningPods(app v.Application, ref v.VersionRef, ready map[string]bool, pods []obj) {
	type rev struct{ image, config string }
	counts, mismatched := map[rev]v.PodVersion{}, 0
	for i := range pods {
		if p := &pods[i]; p.GetDeletionTimestamp() == nil {
			var group rev
			for _, item := range sliceAt(p, "spec", "containers") {
				if c := as[M](item); c["name"] == app.Container {
					group.image, group.config = at[string](c, "image"), unprefixedConfig(c)
					break
				}
			}
			if group.image != ref.Image || group.config != ref.ConfigMap {
				mismatched++
			}
			count := counts[group]
			count.Image, count.ConfigMap, count.Replicas = displayField("image", group.image), group.config, count.Replicas+1
			if ready[string(p.GetUID())] {
				count.Ready++
			}
			counts[group] = count
		}
	}
	x.Running = slices.SortedFunc(maps.Values(counts), func(a, b v.PodVersion) int {
		return cmp.Or(strings.Compare(a.Image, b.Image), strings.Compare(a.ConfigMap, b.ConfigMap))
	})
	if len(x.Running) > 8 {
		others := v.PodVersion{Image: "[other revisions]"}
		for _, r := range x.Running[7:] {
			others.Replicas, others.Ready = others.Replicas+r.Replicas, others.Ready+r.Ready
		}
		x.Running = append(x.Running[:7], others)
	}
	if mismatched > 0 {
		x.add(v.Resource{Kind: "Deployment", Name: ref.Slot.Deployment}, x.deployment, "runningPodMismatch", 0, mismatched, false, !x.ready || x.ObservedImage != ref.Image || x.ObservedConfig != ref.ConfigMap)
		x.Health, x.ready = "Unhealthy", false
	}
}
func (k *Kubernetes) ObserveStable(ctx context.Context, app v.Application, ref v.VersionRef) (v.Inspection, error) {
	x, err := k.observeStable(ctx, app, ref)
	return x.Inspection, err
}

type stableCheck struct {
	k   *Kubernetes
	app v.Application
	ref v.VersionRef
	observation
}

func (k *Kubernetes) observeStable(ctx context.Context, app v.Application, ref v.VersionRef) (out observation, err error) {
	defer catch(&err)
	x := stableCheck{k: k, app: app, ref: ref, observation: observation{Inspection: v.Inspection{Status: "Healthy", Health: "Healthy", Differences: []v.Difference{}}, gateway: true}}
	if ref.ConfigMap != "" {
		res := v.Resource{Kind: "ConfigMap", Name: ref.ConfigMap}
		if cfg := must(x.load(ctx, res)); cfg != nil {
			x.flag(cfg.Object["immutable"] != true, res, cfg, "immutable", true, false, false)
			d := v.Digest(pick[any](cfg.Object["binaryData"] != nil, []any{cfg.Object["data"], cfg.Object["binaryData"]}, cfg.Object["data"]))
			x.flag(d != ref.ConfigDigest, res, cfg, "configDigest", ref.ConfigDigest, d, false)
		}
	}
	for _, a := range workflow.StableActions(app, ref) {
		if o := must(x.load(ctx, a.Resource())); o != nil {
			check(x.checkAction(ctx, a, o))
		}
	}
	if x.Status == "Healthy" && x.Health != "Healthy" {
		x.Status = x.Health
	}
	return x.observation, nil
}
func (x *stableCheck) load(ctx context.Context, res v.Resource) (*obj, error) {
	t := x.app.Target
	live, err := x.k.get(ctx, t, res)
	if apierrors.IsNotFound(err) {
		x.add(res, nil, "presence", "present", "missing", false, false)
		x.Health = "Unhealthy"
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if err = x.k.owned(ctx, t, res, live); err != nil {
		if !isFault(err, "RESOURCE_DRIFT") {
			return nil, err
		}
		x.add(res, live, "ownership", "bound UID", "missing or replaced", false, false)
		x.Health = "Unhealthy"
		return nil, nil
	}
	x.flag(metav1.GetControllerOf(live) != nil || live.GetLabels()[appLabel] != "" && live.GetLabels()[appLabel] != t.App, res, live, "ownership", "managed", "foreign controller or label", false)
	if x.ref.Adopted != nil {
		cur := baseline(res, live)
		x.flag(!slices.Contains(x.ref.Adopted.Resources, cur), res, live, "adoptedFingerprint", "confirmed baseline", cur.Digest, false)
	}
	return live, nil
}
func (x *stableCheck) checkAction(ctx context.Context, a v.Action, o *obj) error {
	app, ref, res := x.app, x.ref, a.Resource()
	switch a.Type {
	case "deploy":
		x.deployment = o
		replicas := int(integer(o, "spec", "replicas"))
		x.ObservedReplicas = &replicas
		if c, err := containerMap(o, a.Container); err == nil {
			x.ObservedImage, x.ObservedConfig = at[string](c, "image"), unprefixedConfig(c)
			if len(x.ObservedImage) > 384 {
				x.ObservedImage = displayField("image", x.ObservedImage)
			}
			if x.ObservedImage == ref.Image && x.ObservedConfig == ref.ConfigMap {
				x.ObservedVersion = ref.Version
			}
			x.flag(ref.Adopted == nil && slices.ContainsFunc(at[[]any](c, "envFrom"), func(raw any) bool {
				e := as[M](raw)
				return e["configMapRef"] != nil && ref.ConfigMap == "" || e["secretRef"] != nil && app.Secret == ""
			}), res, o, "extraConfiguration", "none", "unmanaged reference", false)
		}
		x.ready = deploymentFacts(o)["ready"] == true && field(o, "spec", "paused") != true && integer(o, "spec", "replicas") >= int64(app.MinReady)
		x.flag(!x.ready, res, o, "readiness", "ready", "not ready", true)
		x.flag(field(o, "spec", "paused") == true, res, o, "paused", false, true, false)
	case "service":
		if ref.Adopted != nil {
			if err := x.k.checkOriginal(ctx, app, ref, &x.observation); err == nil {
				x.serving = true
			} else if isFault(err) || apierrors.IsNotFound(err) {
				x.add(res, o, "adoptedReadiness", "confirmed", "unverified", false, true)
			} else {
				return err
			}
			return nil
		}
		x.flag(!isClusterIP(o), res, o, "routing", "ready ClusterIP", "unsupported service", false)
	case "traffic":
		x.flag(!routeAccepted(o), res, o, "accepted", true, false, true)
		if err := x.k.gatewayReady(ctx, app.Target, app.Route.Gateway); err != nil {
			if !isFault(err) {
				return err
			}
			x.gateway = false
			x.add(v.Resource{Kind: "Gateway", Name: app.Route.Gateway}, nil, "programmed", true, false, false, true)
		}
	}
	want, err := desired(o, app.Target, a, "", a.Type == "traffic")
	if err != nil {
		x.add(res, o, "definition", "stable fields", "ambiguous or unsupported", false, false)
		return nil
	}
	if ref.Adopted != nil && a.Type == "deploy" {
		delete(want, "track")
		delete(want, "application")
	}
	got, err := values(o, a.Container, want)
	if err != nil {
		x.add(res, o, "definition", "stable fields", "unsupported structure", false, false)
		return nil
	}
	if a.Type == "traffic" && sameBaseline(got, want) {
		return nil
	}
	changed := v.Patch{}
	for _, key := range differentFields(want, got) {
		x.add(res, o, key, want[key], got[key], ref.Adopted == nil && key != "hostnames" && key != "parentRefs" && key != "application" && (key != "rules" || dedicatedRoute(o, a)), false)
		changed[key] = want[key]
	}
	if len(changed) > 0 {
		x.changes = append(x.changes, correction{o, a, changed})
	}
	if a.Type == "service" {
		if x.deployment != nil {
			pods, live, err := x.k.selectedPods(ctx, app.Target, as[M](want["selector"]), string(x.deployment.GetUID()))
			if err == nil {
				x.runningPods(app, ref, pods, live)
				if len(changed) == 0 {
					err = x.k.verifyEndpoints(ctx, app.Target, o, app.MinReady, pods, app.Port)
				}
			}
			if err != nil {
				if !isFault(err) {
					return err
				}
				x.flag(isFault(err, "FOREIGN_BACKEND"), res, o, "backendOwnership", "stable deployment", "unverified owners or ports", false)
			} else if len(changed) == 0 {
				x.serving = true
			}
		}
		x.flag(!x.serving, res, o, "endpoints", "ready stable backends", "unverified", true)
	}
	return nil
}
func (k *Kubernetes) RepairStable(ctx context.Context, app v.Application, ref v.VersionRef, preview v.Inspection, marker string, beforeWrite func() error) (out *v.Inspection, err error) {
	defer catch(&err)
	x := must(k.observeStable(ctx, app, ref))
	for _, diff := range x.Differences {
		ensure(diff.HealthOnly || diff.Repairable && slices.Contains(preview.Differences, diff), v.Err(409, "PREVIEW_STALE", "drift changed during repair"))
	}
	if len(x.changes) == 0 {
		if x.Status != "Healthy" {
			return nil, nil
		}
		check(k.CheckStable(ctx, app, ref))
		return &x.Inspection, nil
	}
	c := x.changes[0]
	if c.action.Type != "deploy" && !x.ready || c.action.Type == "traffic" && (!x.serving || !x.gateway) ||
		c.action.Type == "service" && len(must(k.podsForSelector(ctx, app.Target, M{appLabel: app.Target.App, trackLabel: ref.Slot.Track}, string(x.deployment.GetUID())))) < app.MinReady {
		return nil, nil
	}
	ensure(marker != "" && token(c.live) != marker, v.Err(409, "REPAIR_CONFLICT", "the resource drifted again after a repair attempt"))
	obj := c.live.DeepCopy()
	check(apply(obj, c.action.Container, c.patch))
	ensure(obj.GetResourceVersion() != "" && obj.GetUID() != "", drift(c.action.Resource(), "unversioned object"))
	check(beforeWrite())
	setMarker(obj, marker)
	if _, uerr := k.client(app.Target, c.action.Resource().Kind).Update(ctx, obj, metav1.UpdateOptions{FieldManager: "agentcd"}); uerr != nil && definitive(uerr) && !apierrors.IsConflict(uerr) {
		return nil, v.Err(409, "REPAIR_REJECTED", "Kubernetes rejected the stable correction")
	}
	return nil, nil
}

type projection struct {
	k         *Kubernetes
	report    *v.Preview
	live      map[v.Resource]*obj
	bindings  map[v.Resource]v.BindingState
	conflicts map[v.Resource]bool
	services  []string
}

func (k *Kubernetes) Preview(ctx context.Context, p *v.Preview) (err error) {
	defer catch(&err)
	x := projection{k: k, report: p, live: map[v.Resource]*obj{}, bindings: map[v.Resource]v.BindingState{}, conflicts: map[v.Resource]bool{}}
	services := map[string]bool{}
	check(store.Walk(ctx, k.DB, store.Bindings, func(row store.Record) error {
		var b v.Binding
		var s v.BindingState
		if err := row.Decode(&b, &s); err != nil || b.Target.Namespace != p.Target.Namespace {
			return err
		}
		if b.Target != p.Target {
			x.conflicts[b.Resource] = true
			return nil
		}
		x.bindings[b.Resource] = s
		if b.Resource.Kind == "Service" && s.UID != "" {
			services[b.Resource.Name] = true
		}
		return nil
	}))
	if guard := p.Plan.Protect; guard != nil {
		services[guard.Service] = true
		r := v.Resource{Kind: "Service", Name: guard.Service}
		svc, lerr := x.load(ctx, r)
		if lerr == nil && svc == nil {
			lerr = v.Err(409, "MISSING_BASELINE", "protected Service %s must already exist", r.Name)
		}
		if lerr == nil {
			lerr = k.readyService(ctx, p.Target, svc, guard.MinReady)
		}
		check(x.block("", lerr))
	}
	x.services = slices.Sorted(maps.Keys(services))
	for i, s := range p.Plan.Steps {
		check(x.block(s.ID, x.step(ctx, s, &p.Impacts[i])))
	}
	return nil
}
func (x *projection) block(id string, err error) error {
	if err == nil {
		return nil
	}
	var f *v.Error
	switch {
	case errors.As(err, &f) && f.Status < 500:
		x.report.Add(id, "block", f.Code, f.Message)
	case apierrors.IsNotFound(err):
		x.report.Add(id, "block", "NOT_FOUND", "resource not found")
	case apierrors.IsForbidden(err):
		x.report.Add(id, "block", "FORBIDDEN", "Kubernetes denied access to the referenced resource")
	default:
		return err
	}
	return nil
}
func (x *projection) load(ctx context.Context, r v.Resource) (*obj, error) {
	if o, ok := x.live[r]; ok {
		return o, nil
	}
	if x.conflicts[r] {
		return nil, v.Err(409, "OWNERSHIP_CONFLICT", "%s is bound to another application", r)
	}
	o, err := x.k.get(ctx, x.report.Target, r)
	if apierrors.IsNotFound(err) {
		o, err = nil, nil
	}
	if err != nil {
		return nil, err
	}
	if s := x.bindings[r]; s.UID != "" && (o == nil || string(o.GetUID()) != s.UID) || o != nil && s.RetiredUID != "" {
		return nil, drift(r, "resource was removed or replaced")
	}
	p := x.report.Plan
	if p.Protect != nil && r.Kind == "Service" && p.Protect.Service == r.Name || slices.ContainsFunc(p.Steps, func(s v.Step) bool { return referencesObject(s.Action, r) }) {
		x.report.Baselines = append(x.report.Baselines, baseline(r, o))
	}
	x.live[r] = o
	return o, nil
}
func (x *projection) step(ctx context.Context, s v.Step, im *v.Impact) (err error) {
	defer catch(&err)
	a, r, p := s.Action, s.Action.Resource(), x.report
	if r.Kind == "" {
		return nil
	}
	if a.ConfigMap != "" {
		ref := v.Resource{Kind: "ConfigMap", Name: a.ConfigMap}
		cfg := must(x.load(ctx, ref))
		ensure(cfg != nil, v.Err(409, "MISSING_CONFIG", "%s must exist before the workload references it", ref))
		im.ConfigDigest = v.Digest(cfg.Object["data"])
	}
	if a.Traffic != nil {
		must(x.load(ctx, v.Resource{Kind: "Gateway", Name: a.Traffic.Gateway}))
		check(x.k.gatewayReady(ctx, p.Target, a.Traffic.Gateway))
	}
	o := must(x.load(ctx, r))
	if p.Release != nil && !a.ReadOnly() && o != nil && token(o) != "<preview>" {
		check(x.k.owned(ctx, p.Target, r, o))
	}
	if a.ReadOnly() {
		ensure(o != nil, v.Err(404, "NOT_FOUND", "%s is not present at this step", r))
		im.UID = string(o.GetUID())
		return nil
	}
	task := &Task{Target: p.Target, Release: p.Release, Action: a, Op: v.Operation{ID: "<operation-id>"}}
	live, missing := o, o == nil
	if missing {
		o = must(x.k.newObject(ctx, task))
	}
	c := must(propose(task, r, o, missing))
	im.Effect, im.Recovery, im.Before, im.After, im.UID = "update", "restoreFields", c.Before, c.After, c.UID
	if c.Created {
		im.Effect, im.Recovery = "create", pick(r.Kind == "ConfigMap", "retained", "removeIfUnchanged")
	}
	switch r.Kind {
	case "Deployment":
		check(x.workload(ctx, s, im, live))
	case "Service":
		im.AffectedServices = []string{r.Name}
		if !slices.Contains(x.services, r.Name) {
			x.services = append(x.services, r.Name)
			slices.Sort(x.services)
		}
	case "Ingress":
		im.AffectedServices = []string{a.Service}
		if old := as[string](c.Before["service"]); old != "" && old != a.Service {
			im.AffectedServices = append(im.AffectedServices, old)
		}
		if c.Before != nil && (a.Host != c.Before["host"] || a.Path != c.Before["path"]) {
			p.Add(s.ID, "warning", "ENTRYPOINT_CHANGED", "existing clients may lose access to the previous host or path")
		}
	case "HTTPRoute":
		check(x.route(ctx, a, im, live, c))
	}
	if !c.Created {
		o = o.DeepCopy()
	}
	check(apply(o, c.Container, c.After))
	setMarker(o, "<preview>")
	x.live[r] = o
	return nil
}
func (x *projection) route(ctx context.Context, a v.Action, im *v.Impact, o *obj, c *v.Change) (err error) {
	defer catch(&err)
	p, tr := x.report, a.Traffic
	im.AffectedServices = []string{tr.StableService, tr.CandidateService}
	if p.Plan.Protect != nil {
		ensure(!c.Created, v.Err(409, "MISSING_BASELINE", "establish the stable HTTPRoute before a protected canary"))
		if token(o) != "<preview>" {
			stable, base, initAct := 0, *tr, a
			base.Header, base.Percent = nil, &stable
			initAct.Traffic = &base
			want := must(routePatch(nil, initAct, true))
			ensure(routeAccepted(o) && sameBaseline(c.Before, want), v.Err(409, "UNSAFE_BASELINE", "expected an accepted stable-only HTTPRoute"))
		}
	}
	for _, name := range im.AffectedServices {
		if name == tr.CandidateService && *tr.Percent == 0 && tr.Header == nil {
			continue
		}
		svc := must(x.load(ctx, v.Resource{Kind: "Service", Name: name}))
		ensure(svc != nil, v.Err(409, "MISSING_BACKEND", "Service %s must exist before switching", name))
		check(x.k.serviceBackend(ctx, svc, p.Target, a.Port))
	}
	return nil
}
func sameBaseline(got, want v.Patch) bool {
	if jsonEqual(got, want) {
		return true
	}
	m := canonical(got).(M)
	rule, err := one(m, "rules")
	if err != nil {
		return false
	}
	ref, err := one(rule, "backendRefs")
	if err != nil || valueInt(ref["weight"]) < 1 {
		return false
	}
	ref["weight"] = int64(100)
	return jsonEqual(m, want)
}
func (x *projection) workload(ctx context.Context, s v.Step, im *v.Impact, dep *obj) (err error) {
	defer catch(&err)
	p := x.report
	for _, name := range x.services {
		svc := must(x.load(ctx, v.Resource{Kind: "Service", Name: name}))
		if svc == nil {
			continue
		}
		sel := mapAt(svc, "spec", "selector")
		if len(sel) == 0 {
			continue
		}
		var adoptedUID string
		if orig := x.bindings[v.Resource{Kind: "Service", Name: name}].Original; orig != nil {
			adoptedUID = orig.DeploymentUID
		}
		managedSel := sel[appLabel] == p.Target.App && sel[trackLabel] != nil
		if !managedSel && adoptedUID == "" && (p.Plan.Protect == nil || p.Plan.Protect.Service != name) {
			continue
		}
		serving := dep != nil && (adoptedUID != "" && string(dep.GetUID()) == adoptedUID || matchesSelector(sel, mapAt(dep, "spec", "template", "metadata", "labels")))
		joining := managedSel && im.After["track"] == sel[trackLabel]
		if !serving && !joining {
			continue
		}
		im.AffectedServices = append(im.AffectedServices, name)
		minReady, severity := 1, "warning"
		if p.Plan.Protect != nil && p.Plan.Protect.Service == name {
			minReady, severity = p.Plan.Protect.MinReady, "block"
		}
		if dep != nil && threatens(sel, dep, im.After, minReady, adoptedUID) {
			p.Add(s.ID, severity, "AVAILABILITY_RISK", fmt.Sprintf("%s may lose its serving backends before Service/%s switches. Keep the serving Deployment and create a separate candidate", im.Resource, name))
		} else if joining && severity == "block" && s.Action.Type == "deploy" {
			p.Add(s.ID, severity, "TRACK_ALREADY_LIVE", "candidate track already receives requests from "+name)
		} else if serving && s.Action.Type != "scale" {
			p.Add(s.ID, "warning", "LIVE_ROLLOUT", "the workload currently serves "+name+". Verify continuous traffic during replacement")
		}
	}
	return nil
}
