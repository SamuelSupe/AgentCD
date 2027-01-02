// Package executor dispatches one durable attempt. A recovered attempt with
// Sent=true must only be observed, never blindly issued again.
package executor

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	v "agentcd/api/v1alpha1"
	c "agentcd/internal/contract"
	"agentcd/internal/policy"
	"agentcd/internal/store"
	"agentcd/internal/workflow"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	kjson "sigs.k8s.io/json"
)

const (
	opAnnotation, appLabel, trackLabel, instanceLabel, restartAnnotation, gatewayGroup = "agentcd.io/operation", "agentcd.io/app", "agentcd.io/track", "agentcd.io/workload", "agentcd.io/restarted-by", "gateway.networking.k8s.io"
	runLabel, hookLabel, HookOutputPath, HookExitInconclusive                          = "agentcd.io/run", "agentcd.io/hook", "/dev/termination-log", 75
	maxHookRawBytes, maxHookEvidenceBytes, maxHookSummaryBytes                         = 4096, 2048, 256
	maxHookMetrics, maxHookEvidenceRefs                                                = 16, 4
)

type (
	obj             = unstructured.Unstructured
	M               = map[string]any
	HookTaskContext struct {
		Cluster            string
		RunID              string
		Stage              string
		StepID             string
		Attempt            int
		Strategy           string
		Bootstrap          bool
		TargetVersion      string
		TargetImage        string
		TargetDeployment   string
		TargetTrack        string
		StableVersion      string
		StableDeployment   string
		StableTrack        string
		ProductionService  string
		ProductionServices []string
		PreviewService     string
		ServicePort        int
		Ports              []v.PortSpec
		StageReadyAt       string
		BaselineJSON       string
	}
	hookOutputPayload struct {
		Status       string             `json:"status"`
		Code         string             `json:"code,omitempty"`
		Summary      string             `json:"summary,omitempty"`
		Metrics      map[string]float64 `json:"metrics,omitempty"`
		Baseline     map[string]float64 `json:"baseline,omitempty"`
		EvidenceRefs []string           `json:"evidenceRefs,omitempty"`
		RunID        string             `json:"runId,omitempty"`
		Stage        string             `json:"stage,omitempty"`
		AttemptID    string             `json:"attemptId,omitempty"`
	}
	Task struct {
		ApplicationContainer string
		legacyTargetName     string

		Release              *v.ReleaseRecord
		Baselines            []v.Baseline
		Target               v.Target
		Actor                string
		Action               v.Action
		Undo                 *v.Change
		InRestore            bool
		Hook                 *HookTaskContext
		DrainRoutes          []*v.Change
		DrainPorts           map[string][]v.PortSpec
		Expected             *v.Run
		Protect              *v.Availability
		Grant                policy.Grant
		Op                   v.Operation
		ProbeOnly            bool
		Bundle               *v.ManifestBundle
		BundleObjects        []*unstructured.Unstructured
		BundlePruneList      []v.BundleResourceDiff
		BundleExpected       []v.BundleManifestDigest
		AppliedBundle        []v.BundleManifestDigest
		BundlePrevious       []v.BundleManifestDigest
		BundlePreviousDigest string
		Checkpoint           func(v.Operation) (bool, error)
		discard              func(context.Context) error
	}
	localExpectation struct {
		mode          string
		oldNodes      map[string]bool
		minLocalNodes int
	}
	BoundResource struct {
		v.Binding
		UID       string
		GVK       v.GVK
		Namespace string
	}
	Inspection interface {
		Live() any
		Verify(context.Context, *v.Run) error
		CheckStable(context.Context, v.Application, v.VersionRef) error
	}
	Driver interface {
		Prepare(context.Context, *Task) error
		Execute(context.Context, *Task, bool)
		Observe(context.Context, v.Target, []BoundResource) (Inspection, error)
		Stopped(context.Context, v.Target, v.Operation) (bool, error)
		Verify(context.Context, *v.Run) error
	}
	Kubernetes struct {
		Client       dynamic.Interface
		DB           store.Store
		JobTTL       int
		Clock        func() time.Time
		Mapper       meta.RESTMapper
		PollInterval time.Duration
	}
	unknownErr string
	snapshot   struct {
		uid     string
		values  v.Patch
		removed bool
	}
	managedKey struct {
		resource  v.Resource
		container string
	}
	observedObject struct {
		obj *obj
		uid string
		err error
	}
	workloadView struct {
		*Kubernetes
		target    v.Target
		objects   map[v.Resource]observedObject
		boundUIDs map[v.Resource]string
		live      M
	}
	correction struct {
		live   *obj
		action v.Action
		patch  v.Patch
	}
	stableCheck struct {
		k   *Kubernetes
		app v.Application
		ref v.VersionRef
		v.Inspection
		changes                 []correction
		dep                     *obj
		ready, serving, gateway bool
	}
	projection struct {
		k         *Kubernetes
		report    *v.Preview
		live      map[v.Resource]*obj
		bindings  map[v.Resource]v.BindingState
		conflicts map[v.Resource]bool
		services  []string
	}
)

var (
	resources    = map[string]schema.GroupVersionResource{"Deployment": {Group: "apps", Version: "v1", Resource: "deployments"}, "StatefulSet": {Group: "apps", Version: "v1", Resource: "statefulsets"}, "DaemonSet": {Group: "apps", Version: "v1", Resource: "daemonsets"}, "PersistentVolumeClaim": {Version: "v1", Resource: "persistentvolumeclaims"}, "ConfigMap": {Version: "v1", Resource: "configmaps"}, "Service": {Version: "v1", Resource: "services"}, "HTTPRoute": {Group: gatewayGroup, Version: "v1", Resource: "httproutes"}, "Gateway": {Group: gatewayGroup, Version: "v1", Resource: "gateways"}, "Ingress": {Group: "networking.k8s.io", Version: "v1", Resource: "ingresses"}, "Job": {Group: "batch", Version: "v1", Resource: "jobs"}, "Pod": {Version: "v1", Resource: "pods"}, "ReplicaSet": {Group: "apps", Version: "v1", Resource: "replicasets"}, "EndpointSlice": {Group: "discovery.k8s.io", Version: "v1", Resource: "endpointslices"}}
	hookCodeRe   = regexp.MustCompile(`^[A-Z0-9_]{1,64}$`)
	hookMetricRe = regexp.MustCompile(`^[a-zA-Z0-9_.-]{1,64}$`)
	hookSecretRe = regexp.MustCompile(`(?i)(?:(?:^|[^a-z0-9])(?:bearer|basic)(?:\s|%20|\+)+\S|-----begin\s|eyJ[A-Za-z0-9_-]{4,}\.eyJ[A-Za-z0-9_-]{4,}|(?:token|secret|password|passwd|apikey|api_key|api-key|authorization|access_key|private_key)\s*[=:]\s*\S|gh[pousr]_[A-Za-z0-9]{10,}|sk-[A-Za-z0-9]{10,}|AKIA[0-9A-Z]{16}|xox[baprs]-[A-Za-z0-9-]{10,})`)
)

func (k *Kubernetes) now() time.Time {
	if k.Clock != nil {
		return k.Clock().UTC()
	}
	return time.Now().UTC()
}

func (t *Task) Abandon(ctx context.Context) {
	if t.discard != nil {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		c.DoIf(t.discard(cleanup) != nil, func() { slog.Warn("unused resource claim retained", "operation", t.Op.ID) })
		t.discard = nil
	}
}
func ensureUnk(ok bool, m string)      { c.DoIf(!ok, func() { panic(unknownErr(m)) }) }
func at[T any](m M, k string) T        { return c.As[T](m[k]) }
func res(kind, name string) v.Resource { return v.Resource{Kind: kind, Name: name} }
func uid(o *obj) string {
	if o == nil {
		return ""
	}
	return string(o.GetUID())
}
func del(o *obj) bool                       { return o != nil && o.GetDeletionTimestamp() != nil }
func token(o *obj) string                   { return o.GetAnnotations()[opAnnotation] }
func drift(r v.Resource, s string) error    { return v.Err(409, "RESOURCE_DRIFT", "%s: %s", r, s) }
func adoptErr(r v.Resource, s string) error { return v.Err(409, "ADOPTION_CONFLICT", "%s: %s", r, s) }
func unowned(o *obj, app string) bool {
	return o != nil && !del(o) && metav1.GetControllerOf(o) == nil && (o.GetLabels()[appLabel] == "" || o.GetLabels()[appLabel] == app)
}
func isFault(err error, codes ...string) bool {
	f, ok := errors.AsType[*v.Error](err)
	return ok && (len(codes) == 0 || slices.Contains(codes, f.Code))
}
func Fail(op *v.Operation, err error) {
	op.State, op.Code, op.Message, op.Retryable = v.Failed, "EXECUTOR_UNAVAILABLE", "executor unavailable", true
	if f, ok := errors.AsType[*v.Error](err); ok {
		op.Code, op.Message, op.Retryable = f.Code, f.Message, f.Retryable
		return
	}
	switch {
	case errors.Is(err, context.Canceled):
		op.State, op.Code, op.Message, op.Retryable = v.Cancelled, "CANCELLED", "operation cancelled", false
	case errors.Is(err, context.DeadlineExceeded):
		op.Code, op.Message = "TIMEOUT", "operation deadline exceeded"
	case apierrors.IsNotFound(err):
		op.Code, op.Message = "NOT_FOUND", "resource not found"
	case apierrors.IsForbidden(err) || apierrors.IsUnauthorized(err):
		op.Code, op.Message, op.Retryable = "FORBIDDEN", "Kubernetes denied the operation", false
	case apierrors.IsConflict(err) || apierrors.IsAlreadyExists(err):
		op.Code, op.Message, op.Retryable = "RESOURCE_CONFLICT", "resource changed concurrently", false
	case apierrors.IsInvalid(err) || apierrors.IsBadRequest(err):
		op.Code, op.Message, op.Retryable = "INVALID_RESOURCE", "Kubernetes rejected the resource definition", false
	}
}
func Unknown(op *v.Operation, r string) {
	op.State, op.Code, op.Message, op.Retryable = v.Unknown, "RESULT_UNKNOWN", r, false
}
func Succeed(op *v.Operation, f M) {
	op.State, op.Code, op.Message, op.Retryable, op.Result = v.Succeeded, "", "", false, f
}
func definitive(err error) bool {
	return apierrors.IsConflict(err) || apierrors.IsInvalid(err) || apierrors.IsAlreadyExists(err) || apierrors.IsForbidden(err) || apierrors.IsUnauthorized(err) || apierrors.IsBadRequest(err) || apierrors.IsNotFound(err) || apierrors.IsTooManyRequests(err)
}
func until(ctx context.Context, d time.Duration) bool {
	select {
	case <-ctx.Done():
		return false
	case <-time.After(d):
		return true
	}
}
func poll(ctx context.Context, d time.Duration, dst, facts *M, fn func() bool) {
	for !fn() {
		if !until(ctx, d) {
			c.DoIf(dst != nil, func() { *dst = *facts })
			c.Check(ctx.Err())
		}
	}
}
func execTask(ctx context.Context, t *Task, fn func()) {
	defer func() {
		if r := recover(); r != nil {
			u, ok := r.(unknownErr)
			c.DoIf(!ok, func() { panic(r) })
			Unknown(&t.Op, string(u))
		}
	}()
	if err := c.Try(fn); err != nil {
		t.Abandon(ctx)
		Fail(&t.Op, err)
	}
}
func (k *Kubernetes) client(t v.Target, kind string) dynamic.ResourceInterface {
	return k.Client.Resource(resources[kind]).Namespace(t.Namespace)
}
func (k *Kubernetes) get(ctx context.Context, t v.Target, r v.Resource) (*obj, error) {
	return k.client(t, r.Kind).Get(ctx, r.Name, metav1.GetOptions{})
}
func (k *Kubernetes) mustGet(ctx context.Context, t v.Target, r v.Resource) *obj {
	return c.Must(k.get(ctx, t, r))
}
func (k *Kubernetes) getOpt(ctx context.Context, t v.Target, r v.Resource) *obj {
	if o, err := k.get(ctx, t, r); !apierrors.IsNotFound(err) {
		return c.Must(o, err)
	}
	return nil
}
func field(o *obj, path ...string) any {
	val, _, _ := unstructured.NestedFieldNoCopy(o.Object, path...)
	return val
}
func integer(o *obj, path ...string) int64 {
	val, _, _ := unstructured.NestedInt64(o.Object, path...)
	return val
}
func textAt(o *obj, path ...string) string { return c.As[string](field(o, path...)) }
func mapAt(o *obj, path ...string) M       { return c.As[M](field(o, path...)) }
func sliceAt(o *obj, path ...string) []any { return c.As[[]any](field(o, path...)) }
func setMarker(o *obj, id string) {
	a := c.Pick(o.GetAnnotations() != nil, o.GetAnnotations(), map[string]string{})
	a[opAnnotation] = id
	o.SetAnnotations(a)
}
func valueInt(x any) int {
	n, _ := c.ExactInt(x)
	return n
}
func canonical(value any) any {
	switch x := value.(type) {
	case nil, string, bool, int64, float64:
		return x
	case int:
		return int64(x)
	case v.Patch:
		return canonical(M(x))
	case M:
		if x == nil {
			return nil
		}
		out := make(M, len(x))
		c.EachMap(x, func(k string, val any) { out[k] = canonical(val) })
		return out
	case []any:
		if x == nil {
			return nil
		}
		out := make([]any, len(x))
		for i, val := range x {
			out[i] = canonical(val)
		}
		return out
	}
	b, _ := json.Marshal(value)
	var x any
	_ = kjson.UnmarshalCaseSensitivePreserveInts(b, &x)
	return x
}
func (k *Kubernetes) bindingOf(ctx context.Context, t v.Target, r v.Resource) (rec store.Record, s v.BindingState, ok bool) {
	var b v.Binding
	rec, err := k.DB.Get(ctx, store.Bindings, r.BindingName(t.Namespace))
	if errors.Is(err, store.NotFound) {
		return rec, s, false
	}
	c.Check(err)
	c.Check(rec.Decode(&b, &s))
	return rec, s, b.Target == t && b.Resource == r
}
func binding(ctx context.Context, db store.Store, t v.Target, ch *v.Change, confirmed bool, proof *v.ConfigProof) (rec store.Record, state v.BindingState) {
	r, id := ch.Resource, ch.UID
	rec = c.Must(store.Ensure(ctx, db, store.Bindings, r.BindingName(t.Namespace), v.Binding{Target: t, Resource: r}))
	c.Check(rec.Decode(nil, &state))
	c.Ensure((state.UID == "" || state.UID == id) && (state.RetiredUID == "" || id == "" || ch.Created), v.Err(409, "UID_CHANGED", "%s was removed or replaced", r))
	c.DoIf(confirmed && id != "" && state.UID == "", func() {
		rec = c.Must(db.Update(ctx, store.Bindings, rec, v.BindingState{UID: id, Config: proof, Created: ch.Created && ch.CreatedDigest != ""}))
	})
	return rec, state
}
func (k *Kubernetes) Prepare(ctx context.Context, t *Task) (err error) {
	defer c.Catch(&err)
	if a := t.Action; c.OneOf(a.Type, "ready", "routeReady", "statefulReady", "endpoints") {
		t.Op.ObservedUID = uid(k.mustGet(ctx, t.Target, a.Resource()))
	} else if a.Type == "crReady" {
		gvk := c.Must(parseCRGVK(a.APIVersion, a.ResourceKind))
		t.Op.ObservedUID = uid(c.Must(k.getGVK(ctx, gvk, t.Target.Namespace, a.Name)))
	} else if a.Type == "crPatch" {
		k.prepareCRPatch(ctx, t)
	} else if a.Type == "daemonWave" {
		k.prepareDaemonWave(ctx, t)
	} else if a.Type == "bundleApply" {
		k.prepareBundleApply(ctx, t)
	} else if a.Type == "job" {
		j := t.Grant.Job
		c.Ensure(j != nil && j.Name == a.Template, v.Err(403, "FORBIDDEN", "missing Job template grant"))
		js := &v.JobStatus{Effect: policy.JobEffect(*j), Name: "ac-" + t.Op.ID, Image: j.Image, ScriptDigest: v.Hash(j.Script), SecretRefs: slices.Clone(j.SecretRefs), Identity: j.ServiceAccount, Template: j.Name, Interpreter: j.Interpreter, Direct: j.Direct, RequireEvidence: t.Grant.RequireEvidence}
		if t.Hook != nil {
			env := buildJobEnv(t)
			dig, _ := hashJobEnv(env)
			js.EnvDigest = dig
		}
		t.Op.Job = js
	} else if !a.ReadOnly() {
		r := c.Pick(t.Undo != nil, c.Deref(t.Undo).Resource, a.Resource())
		c.Ensure(r.Kind != "", v.Err(422, "INVALID_ACTION", "unknown resource"))
		c.Ensure(!isProtectedKindOrResource(r.Kind, ""), v.Err(403, v.CodeProtectedResource, "%s is protected/read-only and cannot be mutated", r.Kind))
		if t.Undo != nil {
			c.Ensure(!(r.Kind == "DaemonSet" && t.Undo.After["wave"] != nil), v.Err(422, "INVALID_ACTION", "daemonWave undo requires original daemonWave action"))
			c.Ensure(r.Kind != "ManifestBundle", v.Err(422, "INVALID_ACTION", "bundleApply undo requires original bundleApply action and bundle objects"))
			_, known := resources[r.Kind]
			c.Ensure(known && !isCRPatch(t.Undo.After), v.Err(422, "INVALID_ACTION", "CustomResource undo requires original crPatch action with apiVersion and managedFields"))
		}
		o := k.getOpt(ctx, t.Target, r)
		missing := o == nil
		c.DoIf(missing, func() { o = k.newObject(ctx, t) })
		if !missing && t.Undo == nil && t.Release != nil && a.Type == "service" && a.Port != 0 &&
			(at[string](one(mapAt(o, "spec"), "ports", false), "targetPort") != "" || len(t.Protect.AllServices()) > 1) {
			dep := k.mustGet(ctx, t.Target, res("Deployment", t.Release.Candidate.Slot.Deployment))
			t.legacyTargetName = containerPortName(dep, t.ApplicationContainer, cmp.Or(a.TargetPort, a.Port))
		}
		if t.InRestore && t.Undo == nil && a.Type == "scale" && t.Release != nil && t.Release.Stable != nil {
			c.Ensure(!missing, drift(r, "rollback stable Deployment disappeared"))
			k.owned(ctx, t.Target, r, o)
		}
		k.verifyDeploymentTemplate(ctx, t, o)
		t.Op.Change = propose(t, r, o, missing)
		k.checkRouting(ctx, t, t.Op.Change)
		claim, state := binding(ctx, k.DB, t.Target, t.Op.Change, false, nil)
		c.SetIf(&t.discard, state.UID == "" && state.RetiredUID == "", func(ctx context.Context) error { return k.DB.Delete(ctx, store.Bindings, claim) })
	}
	return nil
}
func propose(t *Task, r v.Resource, o *obj, missing bool) *v.Change {
	a := t.Action
	c.Ensure(!isProtectedKindOrResource(r.Kind, ""), v.Err(403, v.CodeProtectedResource, "%s is protected and cannot be mutated or removed", r.Kind))
	ch := &v.Change{Resource: r, Marker: t.Op.ID, Container: a.Container, Created: missing, Drain: c.Pick(a.DrainSeconds > 0, &v.Drain{Seconds: a.DrainSeconds}, nil)}
	ch.DynamicReplicas = r.Kind == "Deployment" && t.Release != nil && t.Release.Autoscaling != nil
	if a.Type == v.RetargetAutoscaler {
		validateRetarget(t, o)
	}
	if missing {
		c.Ensure(t.Undo == nil, drift(r, "object no longer exists"))
		c.Ensure(c.OneOf(a.Type, "deploy", "config", "service", "ingress", "traffic"), apierrors.NewNotFound(resources[r.Kind].GroupResource(), r.Name))
	} else {
		ch.UID, ch.ResourceVersion = uid(o), o.GetResourceVersion()
		c.Ensure(!del(o), drift(r, "deletion in progress"))
		c.Ensure(o.GetLabels()[appLabel] == "" || o.GetLabels()[appLabel] == t.Target.App, v.Err(409, "OWNERSHIP_CONFLICT", "%s is labelled for a different app", r))
	}
	if old := t.Undo; old != nil {
		ch.Container, ch.Before, ch.After = old.Container, old.After, old.Before
		if old.DynamicReplicas {
			ch.Before = maps.Clone(old.After)
			delete(ch.Before, "replicas")
		}
		c.Ensure(old.UID == ch.UID, drift(r, "UID changed"))
		compare(o, old.Container, ch.Before)
		c.DoIf(old.Created, func() {
			ch.After = nil
			c.Ensure(r.Kind != "StatefulSet" && r.Kind != "DaemonSet" && !isProtectedKindOrResource(r.Kind, ""), v.Err(403, v.CodeProtectedResource, "removal of %s is prohibited", r.Kind))
			c.Ensure(r.Kind == "ConfigMap" || old.CreatedDigest != "" && changeDigest(o, old) == old.CreatedDigest, drift(r, "created object changed, refusing removal"))
			c.DoIf(r.Kind != "ConfigMap", func() { ch.CreatedDigest, ch.Remove = old.CreatedDigest, true })
		})
	} else {
		c.Ensure(t.Release != nil || a.VersionEnv == "" && a.VersionPin == "" && a.InitContainer == "", v.Err(422, "INVALID_PLAN", "managed version pins require a managed release"))
		c.DoIf(c.OneOf(a.Type, "image", "deploy", "configure", "statefulPatch", "daemonPatch"), func() { ch.Container = at[string](container(o, a.Container, true), "name") })
		ch.After = desired(o, t.Target, a, t.Op.ID, missing, t.legacyTargetName)
		if ch.DynamicReplicas && !missing {
			validateSlotCapacity(o, requiredReady(t, ""), t.Release.Risk.MaxReplicas)
			delete(ch.After, "replicas")
		}
		if a.Type == "deploy" && t.Release != nil {
			if b := t.Release.Candidate.Template; b != nil && b.PodTemplate != nil {
				c.Ensure(t.Release.ApprovalPolicy.Required() > 0 && workflow.SHA256Digest(b.ReviewedDigest),
					templateConflict("a reviewed Pod template and independent approval are required"))
				ch.After["podTemplate"] = artifactPodFields(o, a.Container, b.PodTemplate)
			}
		}
		if !missing {
			ch.Before = values(o, a.Container, ch.After)
		} else if a.Type == "deploy" && a.VersionEnv != "" {
			pinKeys := v.Patch{"versionPin": ch.After["versionPin"]}
			c.PutIf(pinKeys, ch.After["initVersionPin"] != nil, "initVersionPin", ch.After["initVersionPin"])
			ch.Before = values(o, a.Container, pinKeys)
			if t.Release != nil && t.Release.Stable != nil && t.Release.Stable.VersionPin != "" {
				wantBefore := v.Patch{"versionPin": M{"env": a.VersionEnv, "value": t.Release.Stable.VersionPin}}
				if a.InitContainer != "" {
					wantBefore["initVersionPin"] = M{"container": a.InitContainer, "env": a.VersionEnv, "value": t.Release.Stable.VersionPin}
				}
				c.Ensure(v.JSONEqual(ch.Before, wantBefore), drift(r, "adopted baseline version pin changed"))
			}
			if a.InitContainer != "" {
				c.Ensure(at[string](c.As[M](ch.Before["versionPin"]), "value") == at[string](c.As[M](ch.Before["initVersionPin"]), "value"),
					v.Err(409, "ARTIFACT_MISMATCH", "adopted main and init container pins must match"))
			}
			if t.Release != nil && t.Release.Stable != nil && a.Image == t.Release.Stable.Image && a.ConfigMap == t.Release.Stable.ConfigMap {
				c.Ensure(!v.JSONEqual(ch.Before["versionPin"], ch.After["versionPin"]) &&
					(a.InitContainer == "" || !v.JSONEqual(ch.Before["initVersionPin"], ch.After["initVersionPin"])),
					v.Err(409, "ARTIFACT_MISMATCH", "distinct version pin is required for candidate deployment"))
			}
		}
	}
	c.Ensure(v.Size(ch) <= v.MaxSnapshot, v.Err(422, "SNAPSHOT_TOO_LARGE", "managed fields of %s exceed %d bytes", r, v.MaxSnapshot))
	return ch
}
func (k *Kubernetes) Execute(ctx context.Context, t *Task, recovering bool) {
	switch t.Action.Type {
	case "job":
		k.job(ctx, t, recovering)
	case "drain":
		k.drain(ctx, t)
	case "routeReady":
		k.routeReady(ctx, t)
	default:
		execTask(ctx, t, func() {
			r := t.Action.Resource()
			switch t.Action.Type {
			case "ready", "observe":
				var result M
				poll(ctx, 500*time.Millisecond, &t.Op.Result, &result, func() bool {
					o := k.mustGet(ctx, t.Target, r)
					c.Ensure(t.Op.ObservedUID == "" || uid(o) == t.Op.ObservedUID, drift(r, "UID changed during readiness observation"))
					verifyExpected(o, r, t.Expected)
					if t.InRestore && r.Kind == "DaemonSet" {
						c.Ensure(t.Release != nil && t.Release.Stable != nil, drift(r, "missing stable DaemonSet release"))
						c.Ensure(daemonStrategyType(o) == "OnDelete", drift(r, "DaemonSet updateStrategy changed during rollback"))
						result = daemonFacts(o)
						delete(result, "containers")
						return daemonStableReady(o) && k.stablePodIssue(o, k.daemonPods(ctx, t.Target, o), v.Application{Container: t.Action.Container}, *t.Release.Stable) == ""
					}
					result = deploymentFacts(o)
					if t.Release != nil && t.Release.Autoscaling != nil {
						result["definition"] = objectDigest(withoutScale(o, t.Release.Autoscaling))
					}
					restore := t.Expected != nil && t.Expected.Restore != nil
					c.DoIf(restore || t.Action.Type == "ready" && v.Size(result) > v.MaxResult, func() { delete(result, "containers") }, func() { c.PutIf(result, !restore, "containersOmitted", true) })
					if t.Action.Type != "ready" {
						return true
					}
					if result["ready"] != true {
						return false
					}
					return k.verifyReadyPods(ctx, t, o)
				})
				Succeed(&t.Op, result)
			case "endpoints":
				cur := k.mustGet(ctx, t.Target, r)
				c.Ensure(!del(cur) && (t.Op.ObservedUID == "" || uid(cur) == t.Op.ObservedUID), drift(r, "Service removed or replaced"))
				verifyExpected(cur, r, t.Expected)
				svc, facts := cur, k.endpoints(ctx, t.Target, cur)
				c.DoIf(t.Action.MinReady > 0, func() {
					ports := t.Action.EffectivePorts()
					poll(ctx, 250*time.Millisecond, &t.Op.Result, &facts, func() bool {
						c.DoIf(cur == nil, func() {
							cur = k.mustGet(ctx, t.Target, r)
							c.Ensure(!del(cur) && cur.GetUID() == svc.GetUID() && v.JSONEqual(field(cur, "spec", "selector"), field(svc, "spec", "selector")), drift(r, "Service changed during endpoint verification"))
							verifyExpected(cur, r, t.Expected)
							facts = k.endpoints(ctx, t.Target, cur)
						})
						rerr := c.Try(func() {
							if t.Release != nil {
								k.verifyReleaseEndpoints(ctx, t, cur, t.Action.MinReady, ports)
							} else {
								k.readyService(ctx, t.Target, cur, t.Action.MinReady, ports, nil)
							}
						})
						cur = nil
						c.Ensure(rerr == nil || isFault(rerr, "BACKENDS_CONVERGING", "INSUFFICIENT_BACKENDS", "INSUFFICIENT_LOCAL_BACKENDS"), rerr)
						return rerr == nil
					})
				})
				Succeed(&t.Op, facts)
			case "statefulReady":
				k.execStatefulReady(ctx, t)
			case "crPatch":
				Succeed(&t.Op, k.execCRPatch(ctx, t, recovering))
			case "crReady":
				k.execCRReady(ctx, t)
			case "daemonWave":
				k.execDaemonWave(ctx, t)
			case "bundleApply":
				k.execBundleApply(ctx, t, recovering)
			default:
				Succeed(&t.Op, k.execWrite(ctx, t, recovering))
			}
		})
	}
}
func (k *Kubernetes) execWrite(ctx context.Context, t *Task, recovering bool) M {
	ch := t.Op.Change
	ensureUnk(ch != nil, "missing durable change record")
	c.Ensure(!isProtectedKindOrResource(ch.Resource.Kind, ""), v.Err(403, v.CodeProtectedResource, "%s is protected and cannot be mutated or deleted", ch.Resource))
	c.Ensure(!(ch.Resource.Kind == "DaemonSet" && ch.After["wave"] != nil), v.Err(422, "INVALID_ACTION", "daemonWave must execute via action type daemonWave"))
	c.Ensure(ch.Resource.Kind != "ManifestBundle", v.Err(422, "INVALID_ACTION", "bundleApply must execute via action type bundleApply"))
	_, knownKind := resources[ch.Resource.Kind]
	c.Ensure(knownKind && !isCRPatch(ch.After), v.Err(422, "INVALID_ACTION", "unsupported resource kind %q for generic write (use crPatch)", ch.Resource.Kind))
	if ch.Remove {
		c.Ensure(ch.Resource.Kind != "StatefulSet" && ch.Resource.Kind != "DaemonSet", v.Err(403, v.CodeProtectedResource, "removal of %s is prohibited", ch.Resource))
		c.Ensure(t.Undo != nil && t.Undo.Created && t.Undo.UID != "" && ch.CreatedDigest != "" && t.Undo.UID == ch.UID, drift(ch.Resource, "no complete creation proof"))
		ctx, cancel := context.WithTimeout(ctx, 90*time.Second)
		defer cancel()
		c.DoIf(!recovering, func() {
			o := k.mustGet(ctx, t.Target, ch.Resource)
			c.Ensure(uid(o) == ch.UID && changeDigest(o, ch) == ch.CreatedDigest, drift(ch.Resource, "UID or definition changed before removal"))
			k.checkRouting(ctx, t, ch)
			derr := k.client(t.Target, ch.Resource.Kind).Delete(ctx, ch.Resource.Name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: new(o.GetUID()), ResourceVersion: new(o.GetResourceVersion())}, PropagationPolicy: new(metav1.DeletePropagationForeground)})
			c.Ensure(derr == nil || !definitive(derr) || apierrors.IsNotFound(derr), derr)
		})
		err := c.Try(func() {
			poll(ctx, 300*time.Millisecond, nil, nil, func() bool {
				o, gerr := k.get(ctx, t.Target, ch.Resource)
				ensureUnk(apierrors.IsNotFound(gerr) || gerr == nil && uid(o) == ch.UID && del(o) && !t.ProbeOnly, "unable to confirm termination of the created resource")
				return apierrors.IsNotFound(gerr)
			})
		})
		ensureUnk(!errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded), "object deletion is still pending")
		c.Check(err)
		ensureUnk(c.Try(func() {
			rec, state, ok := k.bindingOf(ctx, t.Target, ch.Resource)
			c.Ensure(ok && (state.UID == ch.UID || state.RetiredUID == ch.UID), errors.New(""))
			c.DoIf(state.UID == ch.UID, func() { c.Must(k.DB.Update(ctx, store.Bindings, rec, v.BindingState{RetiredUID: ch.UID})) })
		}) == nil, "resource absent, binding cannot be verified or updated")
		return M{"removed": true, "uid": ch.UID, "resource": ch.Resource.String()}
	} else if t.Undo != nil && t.Undo.Created {
		return M{"retained": true, "resource": ch.Resource.String(), "uid": ch.UID}
	}
	o, err, reconcile := (*obj)(nil), error(nil), recovering
	if !recovering {
		if ch.Created {
			o = k.newObject(ctx, t)
		} else {
			o = k.mustGet(ctx, t.Target, ch.Resource)
			c.Ensure(uid(o) == ch.UID && !del(o), drift(ch.Resource, "UID changed or deletion in progress"))
			compare(o, ch.Container, ch.Before)
			if t.Action.Type == "statefulPartition" && !t.InRestore {
				k.verifyStatefulAdvance(ctx, t, o)
			} else if ch.Resource.Kind == "StatefulSet" && t.Release != nil {
				k.verifyStatefulPVCs(ctx, t, o, nil)
			}
		}
		api, retryStatusOnly := k.client(t.Target, ch.Resource.Kind), !ch.Created && c.OneOf(ch.Resource.Kind, "Deployment", "Service", "StatefulSet", "DaemonSet", v.HorizontalPodAutoscaler, v.ScaledObject)
		for tries := 1; ; tries++ {
			before := o
			if ch.DynamicReplicas && !ch.Created && t.Undo == nil {
				validateSlotCapacity(before, requiredReady(t, ""), t.Release.Risk.MaxReplicas)
			}
			if t.Action.Type == v.RetargetAutoscaler {
				validateRetarget(t, before)
			}
			c.DoIf(retryStatusOnly, func() { o = before.DeepCopy() })
			var vctBefore string
			if ch.Resource.Kind == "StatefulSet" {
				vctBefore = v.Digest(field(o, "spec", "volumeClaimTemplates"))
			}
			apply(o, ch.Container, ch.After)
			if ch.Resource.Kind == "StatefulSet" {
				verifyStatefulImmutableClaims(vctBefore, o)
			}
			k.verifyDeploymentTemplate(ctx, t, o)
			k.checkRouting(ctx, t, ch)
			c.DoIf(t.Expected != nil && c.OneOf(ch.Resource.Kind, "Ingress", "Service", "HTTPRoute"), func() {
				c.Pick(t.Expected.Restore != nil, func() { c.Check(k.Verify(ctx, t.Expected)) }, func() { k.verifyReadiness(ctx, t.Expected) })()
			})
			setMarker(o, t.Op.ID)
			switch {
			case ch.Created:
				o, err = api.Create(ctx, o, metav1.CreateOptions{FieldManager: "agentcd"})
			case t.Action.Type == v.RetargetAutoscaler:
				o, err = patchScaler(ctx, api, o)
			default:
				o, err = api.Update(ctx, o, metav1.UpdateOptions{FieldManager: "agentcd"})
			}
			if !retryStatusOnly || !apierrors.IsConflict(err) || tries >= 3 {
				break
			}
			latest, rerr := k.get(ctx, t.Target, ch.Resource)
			if rerr != nil || del(latest) || latest.GetUID() != before.GetUID() || latest.GetResourceVersion() == before.GetResourceVersion() || latest.GetGeneration() != before.GetGeneration() || token(latest) != token(before) || objectDigest(latest) != objectDigest(before) {
				break
			}
			o = latest
		}
		c.Ensure(err == nil || !definitive(err), err)
		reconcile = err != nil
		c.DoIf(err == nil && ch.Created, func() { ch.CreatedDigest = changeDigest(o, ch) })
	}
	t.discard = nil
	c.DoIf(reconcile, func() {
		o, err = k.get(ctx, t.Target, ch.Resource)
		ensureUnk(err == nil && ch.Marker != "" && ch.Marker == t.Op.ID && !del(o) && token(o) == ch.Marker && (ch.UID == "" || uid(o) == ch.UID), "cannot verify the original write by operation marker and UID")
	})
	ch.UID = uid(o)
	ensureUnk(token(o) == ch.Marker && c.Try(func() { compare(o, ch.Container, ch.After) }) == nil, "the observed fields or operation marker differ after write")
	var proof *v.ConfigProof
	c.DoIf(t.Release != nil && ch.Resource.Kind == "ConfigMap" && ch.Created && ch.CreatedDigest != "" && t.Release.Candidate.ConfigMap == ch.Resource.Name && o.Object["immutable"] == true && token(o) != "", func() {
		proof = &v.ConfigProof{RunID: t.Release.Candidate.RunID, Marker: ch.Marker, Digest: configProofDigest(o), Created: o.GetCreationTimestamp().Time}
	})
	ensureUnk(c.Try(func() { binding(ctx, k.DB, t.Target, ch, true, proof) }) == nil, "write observed, resource binding not confirmed")
	if t.Action.Type == v.RetargetAutoscaler && ch.Resource.Kind == v.ScaledObject {
		k.waitScalerChild(ctx, t, o)
	}
	out := M{"uid": ch.UID, "resourceVersion": o.GetResourceVersion(), "generation": o.GetGeneration(), "resource": ch.Resource.String()}
	c.DoIf(ch.Resource.Kind == "HTTPRoute" && t.Action.Traffic != nil, func() {
		out["requestedPercent"], out["gateway"], out["headerOverride"] = *t.Action.Traffic.Percent, t.Action.Traffic.Gateway, t.Action.Traffic.Header != nil
	})
	c.DoIf(ch.Resource.Kind == "Deployment", func() {
		out["replicas"], out["available"] = integer(o, "spec", "replicas"), integer(o, "status", "availableReplicas")
	})
	c.DoIf(ch.Resource.Kind == "StatefulSet", func() {
		out["replicas"], out["readyReplicas"], out["updatedReplicas"], out["partition"], out["currentRevision"], out["updateRevision"] = stsReplicas(o), integer(o, "status", "readyReplicas"), integer(o, "status", "updatedReplicas"), effectivePartition(o), textAt(o, "status", "currentRevision"), textAt(o, "status", "updateRevision")
	})
	c.DoIf(ch.Resource.Kind == "DaemonSet", func() {
		out["desiredNumberScheduled"], out["currentNumberScheduled"], out["numberReady"], out["updatedNumberScheduled"], out["updateStrategy"] = integer(o, "status", "desiredNumberScheduled"), integer(o, "status", "currentNumberScheduled"), integer(o, "status", "numberReady"), integer(o, "status", "updatedNumberScheduled"), daemonStrategyType(o)
	})
	return out
}
func objectDigest(o *obj) string {
	a := maps.Clone(o.GetAnnotations())
	delete(a, opAnnotation)
	delete(a, c.Pick(o.GetKind() == "Deployment", "deployment.kubernetes.io/revision", opAnnotation))
	if len(a) == 0 {
		a = nil
	}
	lbls := o.GetLabels()
	if len(lbls) == 0 {
		lbls = nil
	}
	return v.Digest(M{"spec": o.Object["spec"], "labels": lbls, "annotations": a, "ownerReferences": o.GetOwnerReferences(), "finalizers": o.GetFinalizers()})
}
func isCRPatch(p v.Patch) bool {
	for k := range p {
		if strings.HasPrefix(k, ".") || strings.HasPrefix(k, "spec.") {
			return true
		}
	}
	return false
}
func verifyExpected(o *obj, r v.Resource, expected *v.Run) {
	if expected != nil {
		for idx, s := range managedFields(expected) {
			if idx.resource == r {
				c.Ensure(!s.removed && !del(o) && uid(o) == s.uid, drift(idx.resource, "object removed, deleting or UID changed"))
				if isCRPatch(s.values) {
					compareCR(o, s.values)
				} else {
					compare(o, idx.container, s.values)
				}
			}
		}
	}
}
func (k *Kubernetes) verifyReadiness(ctx context.Context, expected *v.Run) {
	for _, gate := range expected.Steps {
		name, id := at[string](gate.Result, "name"), at[string](gate.Result, "uid")
		r := res("Deployment", name)
		c.Ensure(name != "" && id != "" && gate.Result["generation"] != nil, drift(r, "missing readiness evidence for "+gate.StepID))
		o := k.getOpt(ctx, expected.Target, r)
		same := o != nil && v.JSONEqual(o.GetGeneration(), gate.Result["generation"])
		if digest := at[string](gate.Result, "definition"); digest != "" && o != nil {
			same = digest == objectDigest(withoutScale(o, &v.Autoscaling{}))
		}
		c.Ensure(uid(o) == id && same && deploymentFacts(o)["ready"] == true, drift(r, "workload missing, changed or unready after "+gate.StepID))
	}
}

// A selector-only switch does not record unchanged ports in Change.After.
// EndpointSlices report backend ports, not the Service's public port.
func (k *Kubernetes) verifyReleaseEndpoints(ctx context.Context, t *Task, svc *obj, minimum int, ports []v.PortSpec) {
	r := res("Service", svc.GetName())
	c.Ensure(isSupportedService(svc, true), drift(r, "unsupported Service type or readiness policy"))
	if len(ports) == 0 && t.Expected != nil {
		ports = planServicePorts(t.Expected.Plan)[r.Name]
	}
	if len(ports) > 0 {
		var legacy string
		if len(ports) == 1 && ports[0].TargetPortName == "" && at[string](one(mapAt(svc, "spec"), "ports", false), "targetPort") != "" {
			slot := t.Release.Candidate.Slot
			if t.InRestore && t.Release.Stable != nil && t.Protect.Contains(r.Name) {
				slot = t.Release.Stable.Slot
			}
			dep := k.mustGet(ctx, t.Target, res("Deployment", slot.Deployment))
			legacy = containerPortName(dep, taskContainer(t, dep), ports[0].ContainerPort)
		}
		c.Ensure(matchServicePorts(svc, ports, legacy), drift(r, "Service ports do not match the release plan"))
	}
	pods := k.routingPods(ctx, t, r, uid(svc), mapAt(svc, "spec", "selector"))
	k.verifyEndpoints(ctx, t.Target, svc, minimum, pods, ports, nil)
}
func (k *Kubernetes) routeReadyNow(ctx context.Context, t *Task) bool {
	if len(t.DrainRoutes) == 0 {
		return true
	}
	for _, ch := range t.DrainRoutes {
		if ch == nil {
			continue
		}
		o := k.mustGet(ctx, t.Target, ch.Resource)
		c.Ensure(uid(o) == ch.UID && !del(o), drift(ch.Resource, "serving route was replaced"))
		compare(o, ch.Container, ch.After)
		c.Ensure(ch.Resource.Kind == "HTTPRoute" || ch.Resource.Kind == "Service", drift(ch.Resource, "unexpected routing resource"))
		if ch.Resource.Kind == "HTTPRoute" && !routeAccepted(o) {
			return false
		}
		ports := t.DrainPorts[ch.Resource.Name]
		if len(ports) == 0 && t.Action.Name == ch.Resource.Name {
			ports = t.Action.EffectivePorts()
		}
		rerr := c.Try(func() {
			c.Pick(ch.Resource.Kind == "HTTPRoute", func() { k.checkRouting(ctx, t, ch) }, func() {
				if t.Release != nil {
					k.verifyReleaseEndpoints(ctx, t, o, requiredReady(t, o.GetName()), ports)
				} else {
					k.readyService(ctx, t.Target, o, requiredReady(t, o.GetName()), ports, nil)
				}
			})()
		})
		c.Ensure(rerr == nil || isFault(rerr, "BACKENDS_CONVERGING", "INSUFFICIENT_BACKENDS", "INSUFFICIENT_LOCAL_BACKENDS", "GATEWAY_NOT_READY"), rerr)
		if rerr != nil {
			return false
		}
	}
	return true
}
func (k *Kubernetes) drain(ctx context.Context, t *Task) {
	execTask(ctx, t, func() {
		since, wait := time.Time{}, time.Duration(t.Action.Seconds)*time.Second
		poll(ctx, 250*time.Millisecond, nil, nil, func() bool {
			if ready, now := k.routeReadyNow(ctx, t), time.Now().UTC(); !ready {
				since = time.Time{}
			} else if since.IsZero() {
				since = now
			} else if now.Sub(since) >= wait {
				Succeed(&t.Op, M{"track": t.Action.Track, "seconds": t.Action.Seconds, "method": "gracePeriod", "verifiedRoute": len(t.DrainRoutes) > 0, "windowStart": since.Format(time.RFC3339Nano), "windowEnd": now.Format(time.RFC3339Nano)})
				return true
			}
			return false
		})
	})
}
func jobTerminal(o *obj) string {
	for _, x := range sliceAt(o, "status", "conditions") {
		if cond := c.As[M](x); cond["status"] == "True" && (cond["type"] == "Complete" || cond["type"] == "Failed") {
			return c.Pick(cond["type"] == "Complete", v.Succeeded, c.Pick(cond["reason"] == "DeadlineExceeded", "Timeout", v.Failed))
		}
	}
	return ""
}
func (k *Kubernetes) jobPods(ctx context.Context, t v.Target, name, id string) ([]obj, error) {
	l, err := k.client(t, "Pod").List(ctx, metav1.ListOptions{LabelSelector: "batch.kubernetes.io/job-name=" + name})
	if err != nil {
		return nil, err
	}
	return slices.DeleteFunc(l.Items, func(p obj) bool { return owner(&p, "Job") != id }), nil
}
func buildJobEnv(t *Task) []any {
	env := []any{
		M{"name": "AGENTCD_OPERATION_ID", "value": t.Op.ID},
		M{"name": "AGENTCD_APP", "value": t.Target.App},
		M{"name": "AGENTCD_NAMESPACE", "value": t.Target.Namespace},
		M{"name": "HOME", "value": "/tmp"},
	}
	h := t.Hook
	if h == nil {
		return env
	}
	add := func(k, val string) {
		env = append(env, M{"name": k, "value": val})
	}
	addOpt := func(k, val string) {
		if val != "" {
			add(k, val)
		}
	}
	addOpt("AGENTCD_CLUSTER", h.Cluster)
	add("AGENTCD_RUN_ID", h.RunID)
	add("AGENTCD_HOOK_STAGE", h.Stage)
	add("AGENTCD_STEP_ID", h.StepID)
	add("AGENTCD_ATTEMPT", strconv.Itoa(max(1, h.Attempt)))
	add("AGENTCD_ATTEMPT_ID", t.Op.ID)
	add("AGENTCD_STRATEGY", h.Strategy)
	add("AGENTCD_BOOTSTRAP", strconv.FormatBool(h.Bootstrap))
	addOpt("AGENTCD_TARGET_VERSION", h.TargetVersion)
	addOpt("AGENTCD_TARGET_IMAGE", h.TargetImage)
	addOpt("AGENTCD_TARGET_DEPLOYMENT", h.TargetDeployment)
	addOpt("AGENTCD_TARGET_TRACK", h.TargetTrack)
	if h.StableVersion != "" {
		add("AGENTCD_STABLE_VERSION", h.StableVersion)
		addOpt("AGENTCD_STABLE_DEPLOYMENT", h.StableDeployment)
		addOpt("AGENTCD_STABLE_TRACK", h.StableTrack)
	}
	if h.ProductionService != "" {
		add("AGENTCD_PRODUCTION_SERVICE", h.ProductionService)
		add("AGENTCD_PRODUCTION_SERVICE_HOST", fmt.Sprintf("%s.%s.svc", h.ProductionService, t.Target.Namespace))
		if h.ServicePort > 0 {
			add("AGENTCD_PRODUCTION_SERVICE_PORT", strconv.Itoa(h.ServicePort))
		}
	}
	if len(h.ProductionServices) > 1 {
		if b, err := json.Marshal(h.ProductionServices); err == nil {
			add("AGENTCD_PRODUCTION_SERVICES_JSON", string(b))
		}
	}
	if h.PreviewService != "" {
		add("AGENTCD_PREVIEW_SERVICE", h.PreviewService)
		add("AGENTCD_PREVIEW_SERVICE_HOST", fmt.Sprintf("%s.%s.svc", h.PreviewService, t.Target.Namespace))
		if h.ServicePort > 0 {
			add("AGENTCD_PREVIEW_SERVICE_PORT", strconv.Itoa(h.ServicePort))
		}
	}
	if len(h.Ports) > 1 {
		if b, err := json.Marshal(h.Ports); err == nil {
			add("AGENTCD_PORTS_JSON", string(b))
		}
	}
	addOpt("AGENTCD_STAGE_READY_AT", h.StageReadyAt)
	addOpt("AGENTCD_BASELINE_JSON", h.BaselineJSON)
	add("AGENTCD_OUTPUT_PATH", HookOutputPath)
	add("AGENTCD_EXIT_INCONCLUSIVE", strconv.Itoa(HookExitInconclusive))
	return env
}
func hashJobEnv(env []any) (string, bool) {
	type kv struct {
		Name  string `json:"name"`
		Value string `json:"value"`
	}
	pairs := make([]kv, 0, len(env))
	for _, raw := range env {
		m := c.As[M](raw)
		name, okN := m["name"].(string)
		val, okV := m["value"].(string)
		if !okN || name == "" || !okV || m["valueFrom"] != nil || len(m) > 2 {
			return "", false
		}
		pairs = append(pairs, kv{Name: name, Value: val})
	}
	return v.Digest(pairs), true
}
func matchesSecretRefs(envFrom []any, want []string) bool {
	if len(envFrom) != len(want) {
		return false
	}
	for i, raw := range envFrom {
		m := c.As[M](raw)
		sr := c.As[M](m["secretRef"])
		if m["configMapRef"] != nil || m["prefix"] != nil || sr == nil || at[string](sr, "name") != want[i] {
			return false
		}
	}
	return true
}
func matchesJob(o *obj, t *Task, j *v.JobStatus) bool {
	if j.Template != t.Action.Template || o.GetUID() == "" || token(o) != t.Op.ID || (j.UID != "" && uid(o) != j.UID) || o.GetLabels()["agentcd.io/script"] != t.Op.ID || o.GetLabels()[appLabel] != t.Target.App || field(o, "spec", "template", "spec", "automountServiceAccountToken") != j.Direct || textAt(o, "spec", "template", "spec", "serviceAccountName") != j.Identity {
		return false
	}
	if t.Hook != nil && (o.GetLabels()[runLabel] != t.Hook.RunID || o.GetLabels()[hookLabel] != t.Hook.Stage) {
		return false
	}
	return slices.ContainsFunc(sliceAt(o, "spec", "template", "spec", "containers"), func(value any) bool {
		ct := c.As[M](value)
		cmd := at[[]any](ct, "command")
		if ct["name"] != "script" || len(at[[]any](ct, "args")) != 0 || ct["image"] != j.Image || len(cmd) != 3 || cmd[0] != j.Interpreter || cmd[1] != "-c" || v.Hash(c.As[string](cmd[2])) != j.ScriptDigest {
			return false
		}
		if !matchesSecretRefs(at[[]any](ct, "envFrom"), j.SecretRefs) {
			return false
		}
		if t.Hook != nil || j.EnvDigest != "" {
			tp := at[string](ct, "terminationMessagePath")
			if ct["terminationMessagePolicy"] != "File" || (tp != "" && tp != HookOutputPath) {
				return false
			}
			dig, ok := hashJobEnv(at[[]any](ct, "env"))
			if !ok || dig != j.EnvDigest {
				return false
			}
		}
		return true
	})
}
func sanitizeHookSummary(raw string) (string, bool, bool) {
	if len(raw) > maxHookSummaryBytes {
		if hookSecretRe.MatchString(raw) {
			return "[redacted]", false, true
		}
		return "", false, false
	}
	if hookSecretRe.MatchString(raw) {
		return "[redacted]", false, true
	}
	var b strings.Builder
	b.Grow(len(raw))
	for i := 0; i < len(raw); i++ {
		ch := raw[i]
		if ch == '\r' || ch == '\n' || ch == '\t' {
			b.WriteByte(' ')
		} else if ch >= 0x20 && ch != 0x7f {
			b.WriteByte(ch)
		}
	}
	clean := strings.TrimSpace(b.String())
	if hookSecretRe.MatchString(clean) {
		return "[redacted]", false, true
	}
	return clean, true, false
}
func validEvidenceRef(ref string) bool {
	if len(ref) == 0 || len(ref) > 256 || hookSecretRe.MatchString(ref) {
		return false
	}
	for i := 0; i < len(ref); i++ {
		ch := ref[i]
		if ch <= ' ' || ch > '~' || ch == '?' || ch == '#' {
			return false
		}
	}
	if strings.Contains(ref, "://") {
		u, err := url.Parse(ref)
		if err != nil || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
			return false
		}
	} else if idx := strings.IndexByte(ref, '@'); idx >= 0 {
		slash := strings.IndexByte(ref, '/')
		if (slash < 0 || idx < slash) && strings.Contains(ref[:idx], ":") {
			return false
		}
	}
	return true
}
func validateHookMetrics(m map[string]float64) (map[string]float64, bool) {
	if len(m) == 0 {
		return nil, true
	}
	if len(m) > maxHookMetrics {
		return nil, false
	}
	out := make(map[string]float64, len(m))
	for k, val := range m {
		if !hookMetricRe.MatchString(k) || math.IsNaN(val) || math.IsInf(val, 0) {
			return nil, false
		}
		out[k] = val
	}
	return out, true
}
func ParseHookEvidence(terminal string, exitCode *int, rawMsg, expectedRunID, stage, expectedAttemptID string) v.HookEvidence {
	ev := v.HookEvidence{Stage: stage}
	if terminal == "Timeout" {
		ev.Outcome, ev.Code = "Timeout", "HOOK_TIMEOUT"
		return ev
	}
	if terminal != v.Succeeded && terminal != v.Failed {
		ev.Outcome, ev.Code = "Unknown", "RESULT_UNKNOWN"
		return ev
	}
	// A completed Job can outlive its Pod. The missing termination message may
	// have reported a failed check even when the container exited successfully.
	if terminal == v.Succeeded && exitCode == nil {
		ev.Outcome, ev.Code, ev.OutputInvalid = "Inconclusive", "INVALID_HOOK_OUTPUT", true
		return ev
	}
	exitOK := terminal == v.Succeeded && *exitCode == 0
	exitInconclusive := terminal == v.Failed && exitCode != nil && *exitCode == HookExitInconclusive
	exitFailed := !exitOK && !exitInconclusive

	if len(rawMsg) > maxHookRawBytes {
		ev.OutputInvalid = true
		if exitFailed {
			ev.Outcome, ev.Code = "Failed", "HOOK_FAILED"
		} else {
			ev.Outcome, ev.Code = "Inconclusive", "INVALID_HOOK_OUTPUT"
		}
		return ev
	}
	trimmed := strings.TrimSpace(rawMsg)
	if trimmed == "" {
		switch {
		case exitOK:
			ev.Outcome = "Passed"
		case exitInconclusive:
			ev.Outcome, ev.Code = "Inconclusive", "HOOK_INCONCLUSIVE"
		default:
			ev.Outcome, ev.Code = "Failed", "HOOK_FAILED"
		}
		return ev
	}
	var payload hookOutputPayload
	if err := c.Strict([]byte(trimmed), &payload); err != nil {
		ev.OutputInvalid = true
		if hookSecretRe.MatchString(trimmed) {
			ev.Summary = "[redacted]"
		}
		if exitFailed {
			ev.Outcome, ev.Code = "Failed", "HOOK_FAILED"
		} else {
			ev.Outcome, ev.Code = "Inconclusive", "INVALID_HOOK_OUTPUT"
		}
		return ev
	}
	if (payload.RunID != "" && expectedRunID != "" && payload.RunID != expectedRunID) || (payload.Stage != "" && stage != "" && payload.Stage != stage) || (payload.AttemptID != "" && expectedAttemptID != "" && payload.AttemptID != expectedAttemptID) {
		ev.OutputInvalid = true
		ev.Outcome, ev.Code = c.Pick(exitFailed, "Failed", "Inconclusive"), "STALE_HOOK_RESULT"
		return ev
	}
	invalid := !c.OneOf(payload.Status, "passed", "failed", "inconclusive") || (payload.Code != "" && !hookCodeRe.MatchString(payload.Code))
	summary, sumOK, redacted := sanitizeHookSummary(payload.Summary)
	invalid = invalid || !sumOK
	metrics, mOK := validateHookMetrics(payload.Metrics)
	baseline, bOK := validateHookMetrics(payload.Baseline)
	invalid = invalid || !mOK || !bOK
	refsOK := len(payload.EvidenceRefs) <= maxHookEvidenceRefs
	for _, ref := range payload.EvidenceRefs {
		if !validEvidenceRef(ref) {
			refsOK = false
			if hookSecretRe.MatchString(ref) {
				redacted = true
			}
			break
		}
	}
	invalid = invalid || !refsOK
	if invalid {
		ev.OutputInvalid = true
		if redacted {
			ev.Summary = "[redacted]"
		}
		if exitFailed {
			ev.Outcome, ev.Code = "Failed", "HOOK_FAILED"
		} else {
			ev.Outcome, ev.Code = "Inconclusive", "INVALID_HOOK_OUTPUT"
		}
		return ev
	}
	ev.Summary, ev.Metrics, ev.Baseline = summary, metrics, baseline
	if len(payload.EvidenceRefs) > 0 {
		ev.EvidenceRefs = slices.Clone(payload.EvidenceRefs)
	}
	switch {
	case exitFailed:
		ev.Outcome, ev.Code = "Failed", cmp.Or(payload.Code, "HOOK_FAILED")
	case exitInconclusive:
		if payload.Status == "failed" {
			ev.Outcome, ev.Code = "Failed", cmp.Or(payload.Code, "HOOK_FAILED")
		} else {
			ev.Outcome, ev.Code = "Inconclusive", cmp.Or(payload.Code, "HOOK_INCONCLUSIVE")
			ev.OutputInvalid = payload.Status == "passed"
		}
	default:
		switch payload.Status {
		case "passed":
			ev.Outcome, ev.Code = "Passed", payload.Code
		case "inconclusive":
			ev.Outcome, ev.Code = "Inconclusive", cmp.Or(payload.Code, "HOOK_INCONCLUSIVE")
		default:
			ev.Outcome, ev.Code = "Failed", cmp.Or(payload.Code, "HOOK_FAILED")
		}
	}
	if v.Size(ev) > maxHookEvidenceBytes {
		ev.Metrics, ev.Baseline, ev.EvidenceRefs = nil, nil, nil
		if ev.Summary != "[redacted]" {
			ev.Summary = ""
		}
		ev.OutputInvalid = true
		if ev.Outcome == "Passed" {
			ev.Outcome, ev.Code = "Inconclusive", "INVALID_HOOK_OUTPUT"
		}
	}
	return ev
}
func podStatus(j *v.JobStatus, pods []obj) (termMsg string, observedExit *int) {
	if len(pods) > 0 {
		chosen := slices.MaxFunc(pods, func(a, b obj) int {
			return cmp.Or(a.GetCreationTimestamp().Compare(b.GetCreationTimestamp().Time), strings.Compare(a.GetName(), b.GetName()))
		})
		j.ExitCode, j.Pod, j.PodUID = c.Pick(j.PodUID != uid(&chosen), nil, j.ExitCode), chosen.GetName(), uid(&chosen)
		for _, x := range sliceAt(&chosen, "status", "containerStatuses") {
			if ctr := c.As[M](x); ctr["name"] == "script" {
				code, ok, _ := unstructured.NestedInt64(ctr, "state", "terminated", "exitCode")
				if ok {
					j.ExitCode = new(int(code))
					termMsg, _, _ = unstructured.NestedString(ctr, "state", "terminated", "message")
					return termMsg, j.ExitCode
				}
			}
		}
	}
	return "", nil
}
func stoppedJob(o *obj, pods []obj) bool {
	return jobTerminal(o) != "" && integer(o, "status", "active") == 0 && integer(o, "status", "terminating") == 0 && !slices.ContainsFunc(pods, func(p obj) bool {
		return textAt(&p, "status", "phase") != "Failed" && textAt(&p, "status", "phase") != "Succeeded"
	})
}
func finishJob(op *v.Operation) {
	j := op.Job
	if j.Hook != nil {
		if j.CancelRequested && j.Terminal == "Timeout" {
			op.State, op.Code, op.Message = v.Cancelled, "CANCELLED", "Job terminated after cancellation"
			return
		}
		res := M{"job": j.Name, "podsObserved": j.PodsObserved, "hook": j.Hook}
		switch j.Hook.Outcome {
		case "Passed":
			Succeed(op, res)
		case "Inconclusive":
			op.State, op.Code, op.Message, op.Result = v.Failed, c.Pick(c.OneOf(j.Hook.Code, "INVALID_HOOK_OUTPUT", "STALE_HOOK_RESULT"), j.Hook.Code, "HOOK_INCONCLUSIVE"), cmp.Or(j.Hook.Summary, "lifecycle hook result inconclusive"), res
		case "Timeout":
			op.State, op.Code, op.Message, op.Result = v.Failed, "HOOK_TIMEOUT", "lifecycle hook exceeded its deadline", res
		case "Failed":
			op.State, op.Code, op.Message, op.Result = v.Failed, c.Pick(j.Hook.Code == "STALE_HOOK_RESULT", "STALE_HOOK_RESULT", "HOOK_FAILED"), cmp.Or(j.Hook.Summary, "lifecycle hook reported failure"), res
		default:
			Unknown(op, "incomplete hook terminal evidence")
		}
		return
	}
	if j.RequireEvidence {
		Unknown(op, "Job stopped, external effects require an authorized completion receipt")
		op.Code, op.Result = "EVIDENCE_REQUIRED", M{"jobState": j.Terminal}
	} else if j.Terminal == v.Succeeded {
		Succeed(op, M{"job": j.Name, "podsObserved": j.PodsObserved})
	} else if j.CancelRequested && j.Terminal == "Timeout" {
		op.State, op.Code, op.Message = v.Cancelled, "CANCELLED", "Job terminated after cancellation"
	} else if j.Terminal == "Timeout" || j.Terminal == v.Failed {
		op.State, op.Code, op.Message = v.Failed, c.Pick(j.Terminal == "Timeout", "TIMEOUT", "JOB_FAILED"), c.Pick(j.Terminal == "Timeout", "Job exceeded its deadline", "Kubernetes Job reported failure")
	} else {
		Unknown(op, "incomplete Job terminal evidence")
	}
}
func (k *Kubernetes) job(ctx context.Context, t *Task, recovering bool) {
	execTask(ctx, t, func() {
		j, jobs := t.Op.Job, k.client(t.Target, "Job")
		ensureUnk(j != nil, "missing persisted Job identity")
		if recovering && j.Stopped && j.UID != "" && j.Terminal != "" && (t.Hook == nil || j.Hook != nil) {
			finishJob(&t.Op)
			return
		}
		if !recovering {
			gt, lbls, dur, cctx, cancel := t.Grant.Job, M{appLabel: t.Target.App, "agentcd.io/script": t.Op.ID}, int64(300), ctx, context.CancelFunc(func() {})
			if t.Hook != nil {
				lbls[runLabel], lbls[hookLabel] = t.Hook.RunID, t.Hook.Stage
			}
			if t.Op.Deadline != nil {
				rem := t.Op.Deadline.Sub(k.now())
				c.DoIf(rem <= 0, func() { t.Op.Sent, t.Op.Job = false, nil }, func() { c.Check(context.DeadlineExceeded) })
				dur = int64((rem + time.Second - 1) / time.Second)
				cctx, cancel = context.WithTimeout(ctx, rem)
			}
			ctr := M{"name": "script", "image": gt.Image, "imagePullPolicy": "IfNotPresent", "command": []any{gt.Interpreter, "-c", gt.Script}, "env": buildJobEnv(t), "terminationMessagePath": HookOutputPath, "terminationMessagePolicy": "File", "securityContext": M{"allowPrivilegeEscalation": false, "readOnlyRootFilesystem": true, "capabilities": M{"drop": []any{"ALL"}}}, "resources": M{"limits": M{"cpu": "500m", "memory": "256Mi", "ephemeral-storage": "64Mi"}, "requests": M{"cpu": "10m", "memory": "16Mi"}}, "volumeMounts": []any{M{"name": "tmp", "mountPath": "/tmp"}}}
			if len(gt.SecretRefs) > 0 {
				envFrom := make([]any, len(gt.SecretRefs))
				for i, s := range gt.SecretRefs {
					envFrom[i] = M{"secretRef": M{"name": s}}
				}
				ctr["envFrom"] = envFrom
			}
			spec := M{"backoffLimit": int64(0), "completions": int64(1), "parallelism": int64(1), "activeDeadlineSeconds": dur, "template": M{"metadata": M{"labels": lbls}, "spec": M{"serviceAccountName": gt.ServiceAccount, "automountServiceAccountToken": gt.Direct, "restartPolicy": "Never", "terminationGracePeriodSeconds": int64(10), "enableServiceLinks": false, "securityContext": M{"runAsNonRoot": true, "runAsUser": int64(65532), "runAsGroup": int64(65532), "seccompProfile": M{"type": "RuntimeDefault"}}, "volumes": []any{M{"name": "tmp", "emptyDir": M{"sizeLimit": "32Mi"}}}, "containers": []any{ctr}}}}
			c.PutIf(spec, k.JobTTL > 0, "ttlSecondsAfterFinished", any(int64(k.JobTTL)))
			o, err := jobs.Create(cctx, &obj{Object: M{"apiVersion": "batch/v1", "kind": "Job", "metadata": M{"name": j.Name, "namespace": t.Target.Namespace, "labels": lbls, "annotations": M{opAnnotation: t.Op.ID}}, "spec": spec}}, metav1.CreateOptions{FieldManager: "agentcd"})
			cancel()
			c.Ensure(err == nil || !definitive(err) || apierrors.IsAlreadyExists(err), err)
			c.DoIf(err == nil, func() { j.UID = uid(o) })
		}
		for failures := 0; ctx.Err() == nil; {
			o, err := jobs.Get(ctx, j.Name, metav1.GetOptions{})
			ensureUnk(!apierrors.IsNotFound(err), "Job not found, terminal evidence unavailable")
			msg, pods := "Job observation interrupted", []obj(nil)
			if err == nil {
				ensureUnk(matchesJob(o, t, j), "Job name was reused or operation marker differs")
				j.UID, msg = uid(o), "cannot verify Job Pod termination"
				pods, err = k.jobPods(ctx, t.Target, j.Name, j.UID)
			}
			if err != nil {
				failures++
				ensureUnk(!t.ProbeOnly && failures < 6, msg)
				if !until(ctx, time.Second) {
					return
				}
				continue
			}
			failures = 0
			termMsg, observedExit := podStatus(j, pods)
			observed := k.now()
			now := observed.Truncate(time.Second)
			j.Stopped = stoppedJob(o, pods)
			c.DoIf(j.Stopped, func() {
				j.LastObserved, j.Terminal, j.PodsObserved = &now, jobTerminal(o), len(pods)
				if t.Hook != nil {
					ev := ParseHookEvidence(j.Terminal, observedExit, termMsg, t.Hook.RunID, t.Hook.Stage, t.Op.ID)
					j.Hook = &ev
				}
			})
			c.SetIf(&j.LastObserved, !j.Stopped && (j.LastObserved == nil || now.Sub(*j.LastObserved) >= 5*time.Second), &now)
			if t.ProbeOnly {
				c.Call1(j.Stopped, finishJob, &t.Op)
				return
			} else if cancel, err := t.Checkpoint(t.Op); err != nil || j.Stopped {
				c.Call1(err == nil, finishJob, &t.Op)
				return
			} else if cancel && !j.CancelRequested {
				j.CancelRequested = true
				if _, err = t.Checkpoint(t.Op); err != nil {
					return
				}
			}
			if (j.CancelRequested || t.Op.Deadline != nil && !observed.Before(*t.Op.Deadline)) && integer(o, "spec", "activeDeadlineSeconds") != 1 {
				_ = unstructured.SetNestedField(o.Object, int64(1), "spec", "activeDeadlineSeconds")
				_, uerr := jobs.Update(ctx, o, metav1.UpdateOptions{})
				j.CancelError = c.Pick(uerr == nil, "", c.Pick(apierrors.IsForbidden(uerr) || apierrors.IsUnauthorized(uerr), "deadline update denied, waiting for terminal evidence", "deadline update not confirmed, will retry"))
			}
			if !until(ctx, 700*time.Millisecond) {
				return
			}
		}
	})
	if t.Hook != nil && t.Op.State == v.Failed && t.Op.Code == "TIMEOUT" {
		t.Op.Code, t.Op.Message = "HOOK_TIMEOUT", "lifecycle hook exceeded its deadline"
	}
}
func configProofDigest(o *obj) string {
	return v.Digest([]any{objectDigest(o), o.Object["data"], o.Object["binaryData"], o.Object["immutable"]})
}
func collectConfigRefs(value any, names map[string]bool) {
	switch x := value.(type) {
	case []any:
		c.Each(x, func(part any) { collectConfigRefs(part, names) })
	case M:
		for k, part := range x {
			c.PutIf(names, c.OneOf(k, "configMap", "configMapKeyRef", "configMapRef") && at[string](c.As[M](part), "name") != "", at[string](c.As[M](part), "name"), true)
			collectConfigRefs(part, names)
		}
	}
}
func (k *Kubernetes) ConfigUsers(ctx context.Context, t v.Target) (map[string]bool, error) {
	return k.configUsersExcept(ctx, t, nil)
}

func (k *Kubernetes) configUsersExcept(ctx context.Context, t v.Target, exclude func(*obj) bool) (names map[string]bool, err error) {
	defer c.Catch(&err)
	names = map[string]bool{}
	// Visit controllers before their children to resolve the uninstall inventory by UID.
	for _, gvr := range []schema.GroupVersionResource{resources["Deployment"], resources["ReplicaSet"], resources["Pod"], resources["Job"], {Version: "v1", Resource: "replicationcontrollers"}, {Version: "v1", Resource: "podtemplates"}, {Group: "apps", Version: "v1", Resource: "daemonsets"}, {Group: "apps", Version: "v1", Resource: "statefulsets"}, {Group: "batch", Version: "v1", Resource: "cronjobs"}} {
		for opts := (metav1.ListOptions{Limit: 128}); ; {
			batch := c.Must(k.Client.Resource(gvr).Namespace(t.Namespace).List(ctx, opts))
			for i := range batch.Items {
				if exclude != nil && exclude(&batch.Items[i]) {
					continue
				}
				collectConfigRefs(batch.Items[i].Object["spec"], names)
				collectConfigRefs(batch.Items[i].Object["template"], names)
			}
			if batch.GetContinue() == "" {
				break
			}
			c.Ensure(batch.GetContinue() != opts.Continue, errors.New("incomplete workload reference inventory"))
			opts.Continue = batch.GetContinue()
		}
	}
	return names, nil
}
func (k *Kubernetes) RetireBinding(ctx context.Context, b v.Binding, state v.BindingState) (ok bool, err error) {
	defer c.Catch(&err)
	r := b.Resource
	if isProtectedKindOrResource(r.Kind, "") {
		return false, nil
	}
	if _, known := resources[r.Kind]; !known {
		return false, nil
	} else if o := k.getOpt(ctx, b.Target, r); o == nil {
		return state.RetiredUID != "" || state.Config != nil && !state.Config.CleanupAfter.IsZero(), nil
	} else if p := state.Config; r.Kind != "ConfigMap" || state.UID == "" || state.UID != uid(o) || o.GetResourceVersion() == "" || p == nil || p.CleanupAfter.IsZero() || p.RunID == "" || p.Marker == "" || token(o) != p.Marker || o.Object["immutable"] != true || o.GetLabels()[appLabel] != b.Target.App || del(o) || len(o.GetFinalizers()) != 0 || len(o.GetOwnerReferences()) != 0 || configProofDigest(o) != p.Digest || c.Try(func() { k.owned(ctx, b.Target, r, o) }) != nil {
		return false, nil
	} else {
		err = k.client(b.Target, r.Kind).Delete(ctx, r.Name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: new(o.GetUID()), ResourceVersion: new(o.GetResourceVersion())}})
		c.Ensure(err == nil || apierrors.IsNotFound(err), err)
	}
	return k.getOpt(ctx, b.Target, r) == nil, nil
}
func initial(t v.Target, a v.Action) *obj {
	r := a.Resource()
	o := &obj{Object: M{"apiVersion": resources[r.Kind].GroupVersion().String(), "kind": r.Kind, "metadata": M{"name": r.Name, "namespace": t.Namespace, "labels": M{appLabel: t.App}}}}
	switch a.Type {
	case "deploy":
		var ports []any
		var probePort any
		if len(a.Ports) > 0 {
			ports = make([]any, len(a.Ports))
			for i, ps := range a.Ports {
				entry := M{"containerPort": int64(ps.ContainerPort), "protocol": "TCP"}
				if name := cmp.Or(ps.TargetPortName, ps.Name); name != "" {
					entry["name"] = name
				}
				ports[i] = entry
			}
			if name := cmp.Or(a.Ports[0].TargetPortName, a.Ports[0].Name); name != "" {
				probePort = name
			} else {
				probePort = int64(a.Ports[0].ContainerPort)
			}
		} else {
			ports = []any{M{"name": "http", "containerPort": int64(a.Port), "protocol": "TCP"}}
			probePort = "http"
		}
		o.Object["spec"] = M{"selector": M{"matchLabels": M{appLabel: t.App, instanceLabel: a.Name}}, "template": M{"metadata": M{"labels": M{appLabel: t.App, instanceLabel: a.Name}}, "spec": M{"automountServiceAccountToken": false, "securityContext": M{"runAsNonRoot": true, "seccompProfile": M{"type": "RuntimeDefault"}}, "containers": []any{M{"name": cmp.Or(a.Container, "app"), "imagePullPolicy": "IfNotPresent", "securityContext": M{"allowPrivilegeEscalation": false, "capabilities": M{"drop": []any{"ALL"}}}, "ports": ports, "readinessProbe": M{"tcpSocket": M{"port": probePort}, "periodSeconds": int64(2), "timeoutSeconds": int64(1)}}}}}}
	case "traffic":
		o.Object["spec"] = M{}
	case "service":
		if len(a.Ports) > 0 {
			o.Object["spec"] = M{"type": "ClusterIP", "ports": desiredServicePorts(nil, a.Ports)}
		} else {
			o.Object["spec"] = M{"type": "ClusterIP", "ports": []any{M{"name": "http", "protocol": "TCP"}}}
		}
	case "ingress":
		o.Object["spec"] = M{"rules": []any{M{"http": M{"paths": []any{M{"pathType": "Prefix", "backend": M{"service": M{"port": M{}}}}}}}}}
	case "config":
		o.Object["immutable"], o.Object["data"] = true, canonical(a.Data)
	}
	return o
}
func desiredServicePorts(o *obj, ports []v.PortSpec) []any {
	appProto := map[string]string{}
	if o != nil {
		for _, raw := range sliceAt(o, "spec", "ports") {
			if m := c.As[M](raw); at[string](m, "name") != "" && at[string](m, "appProtocol") != "" {
				appProto[at[string](m, "name")] = at[string](m, "appProtocol")
			}
		}
	}
	out := make([]any, len(ports))
	for i, ps := range ports {
		entry := M{"protocol": "TCP", "port": int64(ps.Port)}
		if ps.Name != "" {
			entry["name"] = ps.Name
		} else if len(ports) == 1 {
			entry["name"] = "http"
		}
		if ps.TargetPortName != "" {
			entry["targetPort"] = ps.TargetPortName
		} else {
			entry["targetPort"] = int64(ps.ContainerPort)
		}
		if ap := appProto[ps.Name]; ap != "" {
			entry["appProtocol"] = ap
		}
		out[i] = entry
	}
	return out
}

// A legacy application declares a number. Accept a named target only if the
// selected workload container resolves it to that TCP port, never a sidecar.
func containerPortName(dep *obj, name string, port int) string {
	if dep == nil || name == "" || port == 0 {
		return ""
	}
	cp := one(container(dep, name, false), "ports", false)
	if cp["protocol"] != "TCP" || valueInt(cp["containerPort"]) != port {
		return ""
	}
	return at[string](cp, "name")
}
func matchServicePorts(svc *obj, want []v.PortSpec, allowLegacyNamed string) bool {
	svcPorts := sliceAt(svc, "spec", "ports")
	if len(want) == 0 || len(svcPorts) != len(want) {
		return false
	}
	used := make([]bool, len(svcPorts))
	for _, p := range want {
		matched := false
		for j, raw := range svcPorts {
			if used[j] {
				continue
			}
			m := c.As[M](raw)
			if m == nil {
				continue
			}
			if proto := at[string](m, "protocol"); proto != "" && proto != "TCP" {
				continue
			}
			if (len(want) > 1 || p.Name != "") && at[string](m, "name") != p.Name {
				continue
			}
			if valueInt(m["port"]) != p.Port {
				continue
			}
			tp := m["targetPort"]
			var tpOK bool
			if p.TargetPortName != "" {
				s, ok := tp.(string)
				tpOK = ok && s == p.TargetPortName
			} else {
				tpOK = valueInt(tp) == p.ContainerPort || (tp == nil && p.Port == p.ContainerPort)
				if !tpOK && allowLegacyNamed != "" {
					s, ok := tp.(string)
					tpOK = ok && s == allowLegacyNamed
				}
			}
			if tpOK {
				used[j], matched = true, true
				break
			}
		}
		if !matched {
			return false
		}
	}
	return true
}
func mergeContainerPorts(o *obj, cont string, ports []v.PortSpec) []any {
	raw := at[[]any](container(o, cont, true), "ports")
	out := make([]any, 0, len(raw)+len(ports))
	for _, item := range raw {
		out = append(out, canonical(item))
	}
	for _, ps := range ports {
		wantName := cmp.Or(ps.TargetPortName, ps.Name)
		idx := -1
		for i, item := range out {
			m := c.As[M](item)
			proto := at[string](m, "protocol")
			if (proto == "" || proto == "TCP") && valueInt(m["containerPort"]) == ps.ContainerPort && (wantName == "" || at[string](m, "name") == wantName) {
				idx = i
				break
			}
		}
		if idx < 0 && wantName != "" {
			for i, item := range out {
				if at[string](c.As[M](item), "name") == wantName {
					idx = i
					break
				}
			}
		}
		if idx < 0 {
			for i, item := range out {
				m := c.As[M](item)
				proto := at[string](m, "protocol")
				if (proto == "" || proto == "TCP") && valueInt(m["containerPort"]) == ps.ContainerPort {
					idx = i
					break
				}
			}
		}
		if idx >= 0 {
			m := c.As[M](out[idx])
			if proto := at[string](m, "protocol"); proto != "" && proto != "TCP" {
				m["protocol"] = "TCP"
			}
			m["containerPort"] = int64(ps.ContainerPort)
			if wantName != "" {
				m["name"] = wantName
			}
		} else {
			entry := M{"containerPort": int64(ps.ContainerPort), "protocol": "TCP"}
			if wantName != "" {
				entry["name"] = wantName
			}
			out = append(out, entry)
		}
	}
	return out
}
func desired(o *obj, t v.Target, a v.Action, id string, creating bool, legacyTargetName string) v.Patch {
	p := v.Patch{}
	switch a.Type {
	case v.RetargetAutoscaler:
		p["scaleTarget"] = a.ScaleTarget
	case "deploy":
		p["track"], p["application"], p["image"], p["replicas"] = a.Track, t.App, a.Image, int64(*a.Replicas)
		if len(a.Ports) > 0 {
			p["containerPorts"] = mergeContainerPorts(o, a.Container, a.Ports)
		} else {
			p["containerPort"] = int64(a.Port)
		}
		c.DoIf(a.ConfigMap != "" || a.Secret != "", func() { p["envFrom"] = references(o, a) })
		if a.VersionEnv != "" || a.VersionPin != "" || a.InitContainer != "" {
			c.Ensure(a.VersionEnv != "" && a.VersionPin != "", v.Err(409, "ARTIFACT_MISMATCH", "managed version pin requires both variable name and value"))
			inspectManagedPins(mapAt(o, "spec", "template", "spec"), a.Container, a.InitContainer, a.VersionEnv)
			p["versionPin"] = M{"env": a.VersionEnv, "value": a.VersionPin}
			if a.InitContainer != "" {
				p["initVersionPin"] = M{"container": a.InitContainer, "env": a.VersionEnv, "value": a.VersionPin}
			}
		}
	case "configure":
		p["envFrom"] = references(o, a)
	case "scale":
		p["replicas"] = int64(*a.Replicas)
	case "image", "restart":
		p[a.Type] = c.Pick(a.Type == "image", a.Image, id)
	case "config":
		c.Ensure(creating, v.Err(409, "CONFIG_VERSION_EXISTS", "use a new versioned ConfigMap name"))
		p["configDigest"] = v.Digest(a.Data)
	case "service":
		if creating {
			c.Ensure(textAt(o, "spec", "type") == "" || textAt(o, "spec", "type") == "ClusterIP", v.Err(422, "UNSUPPORTED_RESOURCE", "service must be ClusterIP"))
			p["selector"] = M{appLabel: t.App, trackLabel: a.Track}
			if len(a.Ports) > 0 {
				p["ports"] = desiredServicePorts(o, a.Ports)
			} else {
				p["port"], p["targetPort"] = int64(a.Port), int64(cmp.Or(a.TargetPort, a.Port))
			}
		} else {
			c.Ensure(isSupportedService(o, true), v.Err(422, "UNSUPPORTED_RESOURCE", "service must be ClusterIP or LoadBalancer"))
			p["selector"] = M{appLabel: t.App, trackLabel: a.Track}
			if !matchServicePorts(o, a.EffectivePorts(), legacyTargetName) {
				c.Ensure(textAt(o, "spec", "type") != "LoadBalancer", drift(res("Service", o.GetName()), "LoadBalancer Service ports do not match declaration; reconcile ports out-of-band to preserve allocated nodePorts"))
				if len(a.Ports) > 0 {
					p["ports"] = desiredServicePorts(o, a.Ports)
				} else {
					p["port"], p["targetPort"] = int64(a.Port), int64(cmp.Or(a.TargetPort, a.Port))
				}
			}
		}
	case "traffic":
		return routePatch(o, a, creating)
	case "ingress":
		p["host"], p["path"], p["service"], p["backendPort"] = a.Host, a.Path, a.Service, int64(a.Port)
		c.PutIf(p, a.Class != "", "class", any(a.Class))
	case "statefulPatch", "statefulPartition":
		return desiredStateful(o, a)
	case "daemonPatch":
		return desiredDaemon(o, a)
	default:
		c.Ensure(false, v.Err(422, "INVALID_ACTION", "unsupported resource operation"))
	}
	return p
}
func container(o *obj, name string, req bool) M {
	cs := sliceAt(o, "spec", "template", "spec", "containers")
	if i := slices.IndexFunc(cs, func(x any) bool { return name == "" && len(cs) == 1 || name != "" && c.As[M](x)["name"] == name }); i >= 0 {
		return c.As[M](cs[i])
	}
	c.Ensure(!req, v.Err(422, "INVALID_CONTAINER", "specify an existing container on %s", o.GetName()))
	return nil
}
func references(o *obj, a v.Action) []any {
	refs := append([]any(nil), at[[]any](container(o, a.Container, true), "envFrom")...)
	for _, src := range [2][2]string{{"configMapRef", a.ConfigMap}, {"secretRef", a.Secret}} {
		if src[1] != "" {
			idx := -1
			for i, f := range refs {
				if m := c.As[M](f); m[src[0]] != nil && (m["prefix"] == nil || m["prefix"] == "") {
					c.Ensure(idx < 0, v.Err(422, "AMBIGUOUS_REFERENCE", "multiple unprefixed %s entries", src[0]))
					idx = i
				}
			}
			if idx == -1 {
				refs = append(refs, M{src[0]: M{"name": src[1]}})
			} else {
				entry := canonical(refs[idx]).(M)
				ref := at[M](entry, src[0])
				c.Ensure(ref != nil, v.Err(422, "INVALID_REFERENCE", "malformed %s", src[0]))
				ref["name"], refs[idx] = src[1], entry
			}
		}
	}
	return refs
}
func one(m M, key string, req bool) M {
	if l := at[[]any](m, key); len(l) == 1 && c.As[M](l[0]) != nil {
		return c.As[M](l[0])
	}
	c.Ensure(!req, v.Err(422, "UNSUPPORTED_RESOURCE", "expected a single valid %s entry", key))
	return nil
}
func ensureMap(m M, k string, write bool) M {
	if d := at[M](m, k); d != nil || !write || m == nil {
		return d
	}
	m[k] = M{}
	return m[k].(M)
}
func slot(o *obj, cont, key string, write bool) (M, string) {
	spec := at[M](o.Object, "spec")
	c.Ensure(spec != nil, v.Err(422, "UNSUPPORTED_RESOURCE", "missing spec"))
	switch key {
	case "scaleTarget":
		return ensureMap(spec, "scaleTargetRef", write), "name"
	case "track", "application", "restart":
		return ensureMap(ensureMap(ensureMap(spec, "template", write), "metadata", write), c.Pick(key == "restart", "annotations", "labels"), write), c.Pick(key == "restart", restartAnnotation, c.Pick(key == "track", trackLabel, appLabel))
	case "image", "envFrom":
		return container(o, cont, true), key
	case "containerPorts":
		return container(o, cont, true), "ports"
	case "containerPort":
		return one(container(o, cont, true), "ports", true), key
	case "replicas", "selector", "ports", "rules", "parentRefs", "hostnames", "class":
		return spec, c.Pick(key == "class", "ingressClassName", key)
	case "port", "targetPort":
		return one(spec, "ports", true), key
	case "host", "path", "service", "backendPort":
		if rule := one(spec, "rules", true); key == "host" {
			return rule, key
		} else if p := one(at[M](rule, "http"), "paths", true); key == "path" {
			return p, key
		} else {
			svc := at[M](at[M](p, "backend"), "service")
			port := at[M](svc, "port")
			c.Ensure(svc != nil && port != nil && port["name"] == nil, v.Err(422, "UNSUPPORTED_RESOURCE", "Ingress must use a numbered Service backend"))
			return c.Pick(key == "service", svc, port), c.Pick(key == "service", "name", "number")
		}
	}
	c.Ensuref(false, "unrecognized managed field %s", key)
	return nil, ""
}
func values(o *obj, cont string, keys v.Patch) v.Patch {
	out := v.Patch{}
	hasMain, hasInit, envName, initName := pinPatchSpec(keys)
	if hasMain || hasInit {
		mainPin, initPin, _, _ := inspectManagedPins(mapAt(o, "spec", "template", "spec"), cont, initName, envName)
		if hasMain {
			out["versionPin"] = M{"env": envName, "value": at[string](mainPin, "value")}
		}
		if hasInit {
			out["initVersionPin"] = M{"container": initName, "env": envName, "value": at[string](initPin, "value")}
		}
	}
	for key := range keys {
		switch key {
		case "versionPin", "initVersionPin":
		case "podTemplate":
			out[key] = artifactPodValues(o, cont, c.As[M](keys[key]))
		case "configDigest":
			out[key] = v.Digest(o.Object["data"])
		case "updateStrategyType":
			out[key] = effectiveUpdateStrategyType(o)
		case "partition":
			if effectiveUpdateStrategyType(o) == "OnDelete" {
				out[key] = nil
			} else {
				out[key] = effectivePartition(o)
			}
		case "updateStrategy":
			if us := mapAt(o, "spec", "updateStrategy"); us != nil {
				out[key] = canonical(us)
			} else {
				out[key] = M{"type": "RollingUpdate"}
			}
		default:
			m, name := slot(o, cont, key, false)
			out[key] = m[name]
		}
	}
	return out
}
func apply(o *obj, cont string, patch v.Patch) {
	hasMain, hasInit, envName, initName := pinPatchSpec(patch)
	if hasMain || hasInit {
		mainPin, initPin, _, _ := inspectManagedPins(mapAt(o, "spec", "template", "spec"), cont, initName, envName)
		if hasMain {
			val := at[string](c.As[M](patch["versionPin"]), "value")
			c.Ensure(val != "", v.Err(409, "ARTIFACT_MISMATCH", "versionPin requires a non-empty literal value"))
			mainPin["value"] = val
		}
		if hasInit {
			val := at[string](c.As[M](patch["initVersionPin"]), "value")
			c.Ensure(val != "", v.Err(409, "ARTIFACT_MISMATCH", "initVersionPin requires a non-empty literal value"))
			initPin["value"] = val
		}
	}
	if ust, has := patch["updateStrategyType"]; has {
		spec := at[M](o.Object, "spec")
		c.Ensure(spec != nil, v.Err(422, "UNSUPPORTED_RESOURCE", "missing spec"))
		us := ensureMap(spec, "updateStrategy", true)
		if ust == nil {
			delete(us, "type")
		} else {
			us["type"] = canonical(ust)
			if ust == "OnDelete" {
				delete(us, "rollingUpdate")
			}
		}
	}
	for k, val := range patch {
		switch k {
		case "configDigest", "updateStrategyType", "versionPin", "initVersionPin":
		case "podTemplate":
			applyArtifactPodFields(o, cont, c.As[M](val))
		case "partition":
			spec := at[M](o.Object, "spec")
			c.Ensure(spec != nil, v.Err(422, "UNSUPPORTED_RESOURCE", "missing spec"))
			if val == nil {
				if us := at[M](spec, "updateStrategy"); us != nil {
					delete(us, "rollingUpdate")
				}
			} else {
				us := ensureMap(spec, "updateStrategy", true)
				ru := ensureMap(us, "rollingUpdate", true)
				ru["partition"] = canonical(val)
			}
		case "updateStrategy":
			spec := at[M](o.Object, "spec")
			c.Ensure(spec != nil, v.Err(422, "UNSUPPORTED_RESOURCE", "missing spec"))
			if val == nil {
				delete(spec, "updateStrategy")
			} else {
				spec["updateStrategy"] = canonical(val)
			}
		default:
			if m, name := slot(o, cont, k, true); val == nil {
				delete(m, name)
			} else {
				m[name] = canonical(val)
			}
		}
	}
}
func routePatch(o *obj, a v.Action, creating bool) v.Patch {
	tr := a.Traffic
	patch := v.Patch{"hostnames": []any{a.Host}, "parentRefs": []any{M{"name": tr.Gateway, "group": gatewayGroup, "kind": "Gateway"}}}
	if !creating {
		compare(o, "", patch)
		c.Ensure(dedicatedRoute(o, a), v.Err(422, "UNSUPPORTED_RESOURCE", "expected a dedicated HTTPRoute for these Services, host and path"))
	}
	mkRule := func(h *v.HeaderMatch, w int) any {
		match, refs := M{"path": M{"type": "PathPrefix", "value": a.Path}}, []any(nil)
		c.PutIf(match, h != nil, "headers", any([]any{M{"type": "Exact", "name": c.Deref(h).Name, "value": c.Deref(h).Value}}))
		c.AddIf(&refs, w < 100, any(M{"group": "", "kind": "Service", "name": tr.StableService, "port": int64(a.Port), "weight": int64(100 - w)}))
		c.AddIf(&refs, w > 0, any(M{"group": "", "kind": "Service", "name": tr.CandidateService, "port": int64(a.Port), "weight": int64(w)}))
		return M{"matches": []any{match}, "backendRefs": refs}
	}
	var rules []any
	c.DoIf(tr.Header != nil, func() { rules = []any{mkRule(tr.Header, 100)} })
	patch["rules"] = append(rules, mkRule(nil, *tr.Percent))
	return patch
}
func dedicatedRoute(o *obj, a v.Action) bool {
	rules := sliceAt(o, "spec", "rules")
	if len(rules) < 1 || len(rules) > 2 {
		return false
	}
	for i, entry := range rules {
		rule := c.As[M](entry)
		match, last := one(rule, "matches", false), i == len(rules)-1
		h, refs := one(match, "headers", false), at[[]any](rule, "backendRefs")
		if match == nil || len(rule) != 2 || at[M](match, "path")["type"] != "PathPrefix" || at[M](match, "path")["value"] != a.Path || last && len(match) != 1 || !last && (h == nil || h["type"] != "Exact" || len(match) != 2) || len(refs) == 0 || len(refs) > 2 || slices.ContainsFunc(refs, func(raw any) bool {
			ref := c.As[M](raw)
			return len(ref) != 5 || ref["kind"] != "Service" || ref["group"] != "" || valueInt(ref["port"]) != a.Port || ref["weight"] == nil || ref["name"] != a.Traffic.StableService && ref["name"] != a.Traffic.CandidateService
		}) {
			return false
		}
	}
	return true
}
func generationCondition(conditions any, kind string, generation int64) bool {
	return slices.ContainsFunc(c.As[[]any](conditions), func(item any) bool {
		m := c.As[M](item)
		return m["type"] == kind && m["status"] == "True" && m["observedGeneration"] == generation
	})
}
func routeAccepted(o *obj) bool {
	ref := one(mapAt(o, "spec"), "parentRefs", false)
	return ref != nil && !del(o) && slices.ContainsFunc(sliceAt(o, "status", "parents"), func(raw any) bool {
		st := c.As[M](raw)
		p := at[M](st, "parentRef")
		return p["name"] == ref["name"] && (p["namespace"] == nil || p["namespace"] == o.GetNamespace()) && generationCondition(st["conditions"], "Accepted", o.GetGeneration()) && generationCondition(st["conditions"], "ResolvedRefs", o.GetGeneration())
	})
}
func (k *Kubernetes) GatewayStatus(ctx context.Context, t v.Target, name string) error {
	_, err := k.programmedGateway(ctx, t, name)
	return err
}
func (k *Kubernetes) programmedGateway(ctx context.Context, t v.Target, name string) (*obj, error) {
	o, err := k.get(ctx, t, res("Gateway", name))
	if apierrors.IsNotFound(err) || apierrors.IsForbidden(err) {
		return nil, v.Err(422, "GATEWAY_UNAVAILABLE", "authorized Gateway %s and Gateway API v1 are required for weighted routing", name)
	} else if err == nil && (del(o) || !generationCondition(field(o, "status", "conditions"), "Programmed", o.GetGeneration())) {
		return nil, v.Err(409, "GATEWAY_NOT_READY", "Gateway %s has not programmed its current generation", name)
	}
	return o, err
}
func (k *Kubernetes) routeReady(ctx context.Context, t *Task) {
	execTask(ctx, t, func() {
		r, bootstrap, confirmedGen := t.Action.Resource(), t.Release != nil && t.Release.Stable == nil && t.Release.Strategy == "canary", int64(0)
		poll(ctx, 200*time.Millisecond, nil, nil, func() bool {
			o := k.mustGet(ctx, t.Target, r)
			c.Ensure(t.Op.ObservedUID == "" || t.Op.ObservedUID == uid(o), drift(r, "route was replaced"))
			verifyExpected(o, r, t.Expected)
			if !routeAccepted(o) {
				confirmedGen = 0
				return false
			} else if bootstrap && confirmedGen != o.GetGeneration() {
				confirmedGen = o.GetGeneration()
				c.Ensure(until(ctx, 800*time.Millisecond), ctx.Err())
				return false
			}
			Succeed(&t.Op, M{"accepted": true, "resolvedRefs": true, "generation": o.GetGeneration(), "name": o.GetName(), "uid": uid(o)})
			return true
		})
	})
}
func requiredReady(t *Task, svcName string) int {
	return max(1, t.Action.MinReady, c.Pick(t.Protect != nil && (svcName == "" || t.Protect.Contains(svcName)), c.Deref(t.Protect).MinReady, 0))
}
func (k *Kubernetes) checkLocalCutover(ctx context.Context, t *Task, svc *obj, newPods map[string]string, minimum int) {
	if !isLocalTraffic(svc) {
		return
	}
	name := svc.GetName()
	mode := cmp.Or(t.Action.LocalTrafficMode, t.Protect.LocalTrafficModeFor(name))
	if t.Undo != nil && mode == "preserveNodes" {
		mode = "requireOverlap"
	}
	var oldNodes map[string]bool
	if t.Undo == nil && t.Protect.Contains(name) {
		oldNodes = podNodes(k.servicePods(ctx, t.Target, res("Service", name), uid(svc), mapAt(svc, "spec", "selector")))
	} else if err := c.Try(func() {
		oldNodes = podNodes(k.servicePods(ctx, t.Target, res("Service", name), uid(svc), mapAt(svc, "spec", "selector")))
	}); err != nil {
		if !isFault(err, "INVALID_BACKEND") {
			c.Check(err)
		}
	}
	checkLocalNodes(name, podNodes(newPods), minimum, &localExpectation{mode: mode, oldNodes: oldNodes})
}
func (k *Kubernetes) checkRouting(ctx context.Context, t *Task, ch *v.Change) {
	if t.InRestore && t.Undo == nil && t.Action.Type == "scale" && t.Release != nil {
		ref := t.Release.Stable
		c.Ensure(ref != nil && ch.Resource == res("Deployment", ref.Slot.Deployment) && valueInt(ch.After["replicas"]) == ref.Replicas,
			drift(ch.Resource, "missing cold rollback destination"))
		live, exists, err := k.InspectRollbackSlot(ctx, t.Target, ref.Slot, t.Protect.AllServices())
		c.Check(err)
		c.Ensure(exists && live < ref.Replicas && live == valueInt(ch.Before["replicas"]), drift(ch.Resource, "cold rollback can only increase unchanged idle capacity"))
	}
	if t.Undo == nil && t.Action.Type == "deploy" && t.Release != nil {
		k.verifyDeploymentConfig(ctx, t.Target, &t.Release.Candidate)
	}
	if rel := t.Release; t.Undo != nil && rel != nil && rel.Stable != nil &&
		(t.Action.Type == v.RetargetAutoscaler || ch.Resource.Kind == "Service" && t.Protect.Contains(ch.Resource.Name) && !ch.Remove) {
		k.preflightRollbackRouting(ctx, t)
	}
	if rel := t.Release; rel != nil && rel.Autoscaling != nil && c.OneOf(ch.Resource.Kind, "Deployment", "Service", v.HorizontalPodAutoscaler, v.ScaledObject) {
		scaler := *rel.Autoscaling
		live := k.getOpt(ctx, t.Target, scaler.Resource())
		expected := scalerBefore(rel)
		if t.Undo != nil && t.Action.Type == v.RetargetAutoscaler {
			expected = rel.Candidate.Slot.Deployment
		}
		validateScaler(t.Target, scaler, live, expected, requiredReady(t, ""), rel.Risk.MaxReplicas)
		if rel.Stable != nil {
			k.owned(ctx, t.Target, scaler.Resource(), live)
		}
		k.checkScalerPeers(ctx, t.Target, scaler, live, scalerBefore(rel), rel.Candidate.Slot.Deployment)
		if ch.Resource == scaler.Resource() && t.Undo == nil {
			// Endpoint checks may predate a worker restart. Confirm every
			// official switch again before transferring capacity control.
			c.Ensure(t.Expected != nil, drift(ch.Resource, "missing route evidence for autoscaling"))
			k.verifyDeploymentRoutes(ctx, &v.Run{Target: t.Target, Plan: t.Expected.Plan, Steps: t.Expected.Steps, Release: rel})
		}
		if ch.Resource == scaler.Resource() || ch.Resource.Kind == "Service" && !ch.Remove {
			destination := &rel.Candidate
			if t.Undo != nil {
				destination = rel.Stable
			}
			if destination != nil {
				r := res("Deployment", destination.Slot.Deployment)
				dep := k.mustGet(ctx, t.Target, r)
				k.owned(ctx, t.Target, r, dep)
				validateSlotCapacity(dep, requiredReady(t, ""), rel.Risk.MaxReplicas)
			}
		}
	}
	var scaler *v.Autoscaling
	if t.Release != nil {
		scaler = t.Release.Autoscaling
	}
	for _, b := range t.Baselines {
		if r := b.Resource; r.Kind == "Service" && t.Protect.Contains(r.Name) || referencesObject(t.Action, r) {
			o := k.getOpt(ctx, t.Target, r)
			c.Ensure(!(o == nil && b.UID != "" || o != nil && (del(o) || managedBaseline(r, o, scaler) != b)), drift(r, "resource changed or disappeared since preview"))
		}
	}
	if t.Protect != nil && ch.Resource.Kind == "Deployment" {
		for _, svcName := range t.Protect.AllServices() {
			svcRes := res("Service", svcName)
			svc := k.mustGet(ctx, t.Target, svcRes)
			sel := mapAt(svc, "spec", "selector")
			c.Ensure(t.Action.Type != "deploy" || sel[trackLabel] == nil || t.Action.Track != sel[trackLabel], v.Err(409, "TRACK_ALREADY_LIVE", "candidate track already receives requests from the protected Service"))
			if !ch.Created {
				o, adoptedUID := k.mustGet(ctx, t.Target, ch.Resource), ""
				c.DoIf(sel[appLabel] != t.Target.App || sel[trackLabel] == nil, func() { _ = c.Try(func() { adoptedUID = k.originalOwner(ctx, t.Target, svcRes, uid(svc), sel) }) })
				c.Ensure(!threatens(sel, o, c.Pick(ch.Remove, v.Patch{"replicas": 0}, ch.After), t.Protect.MinReady, adoptedUID), v.Err(409, "AVAILABILITY_RISK", "cannot remove the protected Service's serving track or scale below the required capacity"))
			}
			c.DoIf(ch.Remove || t.Undo == nil && !t.InRestore, func() { k.readyService(ctx, t.Target, svc, t.Protect.MinReady, t.DrainPorts[svcName], nil) })
		}
	}
	if ch.Remove {
		return
	} else if ch.Resource.Kind == "HTTPRoute" {
		parents, checked := c.As[[]any](ch.After["parentRefs"]), map[string]bool{}
		c.Ensure(len(parents) == 1, drift(ch.Resource, "missing Gateway parent"))
		c.Check(k.GatewayStatus(ctx, t.Target, at[string](c.As[M](parents[0]), "name")))
		for _, entry := range c.As[[]any](ch.After["rules"]) {
			for _, raw := range at[[]any](c.As[M](entry), "backendRefs") {
				if ref, name := c.As[M](raw), at[string](c.As[M](raw), "name"); !checked[name] {
					checked[name] = true
					svc := k.mustGet(ctx, t.Target, res("Service", name))
					k.serviceBackend(ctx, svc, t.Target, valueInt(ref["port"]))
					pods := k.routingPods(ctx, t, res("Service", name), uid(svc), mapAt(svc, "spec", "selector"))
					k.verifyEndpoints(ctx, t.Target, svc, requiredReady(t, name), pods, nil, nil)
				}
			}
		}
		c.Ensure(len(checked) > 0, drift(ch.Resource, "missing Service backends"))
	} else if ch.Resource.Kind == "Service" {
		minR := max(t.Action.MinReady, c.Pick(t.Undo != nil && t.Undo.Drain != nil, 1, 0), c.Pick(t.Protect.Contains(ch.Resource.Name), c.Deref(t.Protect).MinReady, 0))
		targetSel := c.As[M](ch.After["selector"])
		var newPods map[string]string
		if minR > 0 {
			newPods = k.routingPods(ctx, t, ch.Resource, ch.UID, targetSel)
			c.Ensure(len(newPods) >= minR, v.Err(409, "INSUFFICIENT_BACKENDS", "Service %s lacks %d ready Pods", ch.Resource.Name, minR))
		}
		if !ch.Created && minR > 0 {
			k.checkLocalCutover(ctx, t, k.mustGet(ctx, t.Target, ch.Resource), newPods, minR)
		}
		if t.Undo == nil && t.Protect != nil && len(t.Protect.AllServices()) > 1 && t.Protect.Contains(ch.Resource.Name) && len(targetSel) > 0 {
			for _, otherName := range t.Protect.AllServices() {
				if otherName == ch.Resource.Name {
					continue
				}
				otherRes := res("Service", otherName)
				otherSvc := k.mustGet(ctx, t.Target, otherRes)
				c.Ensure(!del(otherSvc) && isSupportedService(otherSvc, true), drift(otherRes, "protected Service is deleting or unsupported"))
				if wantPorts := t.DrainPorts[otherName]; len(wantPorts) > 0 {
					c.Ensure(matchServicePorts(otherSvc, wantPorts, t.legacyTargetName), drift(otherRes, "protected Service ports do not match declaration"))
				}
				if isLocalTraffic(otherSvc) && minR > 0 {
					otherNew := k.servicePods(ctx, t.Target, otherRes, uid(otherSvc), targetSel)
					c.Ensure(len(otherNew) >= t.Protect.MinReady, v.Err(409, "INSUFFICIENT_BACKENDS", "Service %s lacks %d ready Pods", otherName, t.Protect.MinReady))
					otherOldNodes := podNodes(k.servicePods(ctx, t.Target, otherRes, uid(otherSvc), mapAt(otherSvc, "spec", "selector")))
					checkLocalNodes(otherName, podNodes(otherNew), t.Protect.MinReady, &localExpectation{mode: t.Protect.LocalTrafficModeFor(otherName), oldNodes: otherOldNodes})
				}
			}
		}
	}
}
func referencesObject(a v.Action, r v.Resource) bool {
	return a.Resource() == r || r.Kind == "ConfigMap" && a.ConfigMap == r.Name || r.Kind == "Service" && (a.Service == r.Name || a.Traffic != nil && (a.Traffic.StableService == r.Name || a.Traffic.CandidateService == r.Name)) || r.Kind == "Gateway" && a.Traffic != nil && a.Traffic.Gateway == r.Name
}
func baseline(r v.Resource, o *obj) v.Baseline {
	if o == nil {
		return v.Baseline{Resource: r}
	}
	return v.Baseline{Resource: r, UID: uid(o), Digest: v.Digest([]any{o.Object["spec"], o.Object["data"], o.Object["binaryData"], o.Object["immutable"], o.GetLabels()[appLabel]})}
}
func PendingBaselines(r *v.Run) (pending []v.Baseline) {
	if r.Restore == nil && len(r.Baselines) > 0 {
		written := map[v.Resource]bool{}
		c.EachPtr(r.Steps, func(a *v.Attempt) {
			c.PutIf(written, a.State == v.Succeeded && a.Change != nil, c.Deref(a.Change).Resource, true)
		})
		c.Each(r.Baselines, func(b v.Baseline) { c.AddIf(&pending, !written[b.Resource], b) })
	}
	return pending
}
func differentFields(expected, got v.Patch) (changed []string) {
	for key, want := range expected {
		if !v.JSONEqual(want, got[key]) {
			changed = append(changed, key)
		}
	}
	slices.Sort(changed)
	return changed
}
func compare(o *obj, cont string, expected v.Patch) {
	changed := differentFields(expected, values(o, cont, expected))
	c.Ensure(len(changed) == 0, drift(res(o.GetKind(), o.GetName()), "different managed fields: "+strings.Join(changed, ", ")))
}
func fieldKey(ch *v.Change, name string) managedKey {
	return c.Pick(name == "image" || name == "envFrom" || name == "containerPort" || name == "containerPorts" || name == "versionPin" || name == "initVersionPin" || name == "podTemplate", managedKey{ch.Resource, ch.Container}, managedKey{resource: ch.Resource})
}
func managedFields(r *v.Run) map[managedKey]snapshot {
	last := map[managedKey]snapshot{}
	for i := range r.Steps {
		if op := &r.Steps[i].Operation; op.State == v.Succeeded && op.Change != nil {
			if ch := op.Change; ch.Remove {
				maps.DeleteFunc(last, func(idx managedKey, _ snapshot) bool { return idx.resource == ch.Resource })
				last[managedKey{resource: ch.Resource}] = snapshot{uid: ch.UID, removed: true}
			} else {
				c.DoIf(ch.Created, func() { delete(last, managedKey{resource: ch.Resource}) })
				for name, value := range ch.After {
					if ch.DynamicReplicas && name == "replicas" {
						continue
					}
					if ch.Resource.Kind == "DaemonSet" && name == "wave" {
						continue
					}
					idx := fieldKey(ch, name)
					item := last[idx]
					item.uid, item.values = ch.UID, c.Pick(item.values != nil, item.values, v.Patch{})
					item.values[name], last[idx] = value, item
				}
			}
		}
	}
	return last
}
func CheckPreimage(r *v.Run, ch *v.Change) error {
	if ch == nil || ch.Created || len(ch.Before) == 0 || ch.Resource.Kind == "ManifestBundle" {
		return nil
	}
	for name, current := range ch.Before {
		if ch.Resource.Kind == "DaemonSet" && name == "wave" {
			continue
		}
		wantKey, seen := fieldKey(ch, name), false
		for i := len(r.Steps) - 1; i >= 0; i-- {
			op := &r.Steps[i].Operation
			if op.State != v.Succeeded || op.Change == nil || op.Change.Resource != ch.Resource {
				continue
			}
			oc := op.Change
			if oc.Remove {
				if !seen && wantKey.container == "" && oc.UID != ch.UID {
					return drift(ch.Resource, "UID changed between steps")
				}
				break
			}
			if prev, found := oc.After[name]; found && fieldKey(oc, name) == wantKey {
				if !seen && oc.UID != ch.UID {
					return drift(ch.Resource, "UID changed between steps")
				} else if !v.JSONEqual(prev, current) {
					return drift(ch.Resource, "changed between steps: "+name)
				}
				break
			}
			if !seen && slices.ContainsFunc(slices.Collect(maps.Keys(oc.After)), func(k string) bool { return fieldKey(oc, k) == wantKey }) {
				if oc.UID != ch.UID {
					return drift(ch.Resource, "UID changed between steps")
				}
				seen = true
			}
			if oc.Created && wantKey.container == "" {
				break
			}
		}
	}
	return nil
}
func (k *Kubernetes) Verify(ctx context.Context, r *v.Run) error {
	return (&workloadView{Kubernetes: k}).Verify(ctx, r)
}
func (k *workloadView) Verify(ctx context.Context, r *v.Run) (err error) {
	defer c.Catch(&err)
	ready := map[string]bool{}
	c.DoIf(r.Restore != nil && r.Restore.State == v.Running, func() {
		c.Each(r.Steps, func(a v.Attempt) {
			c.PutIf(ready, a.State == v.Succeeded && (strings.HasPrefix(a.UndoOf, "ready:") || strings.HasPrefix(a.UndoOf, "readyStable:")) && at[string](a.Result, "uid") != "", at[string](a.Result, "uid"), true)
		})
	})
	crGVKs := map[v.Resource]schema.GroupVersionKind{}
	for _, st := range r.Plan.Steps {
		if st.Action.APIVersion != "" && st.Action.ResourceKind != "" {
			if gvk, err := parseCRGVK(st.Action.APIVersion, st.Action.ResourceKind); err == nil {
				crGVKs[st.Action.Resource()] = gvk
			}
		}
	}
	for idx, s := range managedFields(r) {
		if idx.resource.Kind == "ManifestBundle" {
			continue
		}
		gvk, isCR := crGVKs[idx.resource]
		if !isCR && isCRPatch(s.values) {
			if apiVer := at[string](s.values, "apiVersion"); apiVer != "" {
				if parsed, err := parseCRGVK(apiVer, idx.resource.Kind); err == nil {
					gvk, isCR = parsed, true
				}
			}
		}
		if isCR {
			o, gerr := k.getGVK(ctx, gvk, r.Target.Namespace, idx.resource.Name)
			if apierrors.IsNotFound(gerr) {
				c.Ensure(s.removed, drift(idx.resource, "object missing"))
			} else {
				c.Check(gerr)
				c.Ensure(!s.removed && !del(o) && uid(o) == s.uid, drift(idx.resource, "object removed, deleting or UID changed"))
				compareCR(o, s.values)
			}
			continue
		}
		if o, gerr := k.get(ctx, r.Target, idx.resource); apierrors.IsNotFound(gerr) {
			c.Ensure(s.removed, drift(idx.resource, "object missing"))
		} else {
			c.Check(gerr)
			c.Ensure(!s.removed && !del(o) && uid(o) == s.uid, drift(idx.resource, "object removed, deleting or UID changed"))
			compare(o, idx.container, s.values)
			isReady := deploymentFacts(o)["ready"] == true
			switch o.GetKind() {
			case "StatefulSet":
				isReady = stsStableReady(o)
			case "DaemonSet":
				isReady = daemonStableReady(o)
			}
			c.Ensure(!ready[s.uid] || isReady, drift(idx.resource, "restored workload is no longer ready"))
		}
	}
	return nil
}
func isSupportedService(s *obj, allowLB bool) bool {
	if field(s, "spec", "publishNotReadyAddresses") == true {
		return false
	}
	switch textAt(s, "spec", "type") {
	case "", "ClusterIP":
		return textAt(s, "spec", "clusterIP") != "None"
	case "LoadBalancer":
		return allowLB && len(mapAt(s, "spec", "selector")) > 0
	default:
		return false
	}
}
func isLocalTraffic(s *obj) bool {
	return textAt(s, "spec", "externalTrafficPolicy") == "Local"
}
func podNodes(pods map[string]string) map[string]bool {
	out := map[string]bool{}
	for _, n := range pods {
		if n != "" {
			out[n] = true
		}
	}
	return out
}
func checkLocalNodes(svcName string, localNodes map[string]bool, minimum int, lc *localExpectation) {
	minLocal := 1
	if lc != nil && lc.minLocalNodes > minLocal {
		minLocal = lc.minLocalNodes
	}
	c.Ensure(len(localNodes) >= minLocal, v.Err(409, "INSUFFICIENT_LOCAL_BACKENDS", "Service %s has %d locally healthy nodes across all ports, need %d", svcName, len(localNodes), minLocal))
	if lc == nil || len(lc.oldNodes) == 0 {
		return
	}
	switch cmp.Or(lc.mode, "requireOverlap") {
	case "preserveNodes":
		for n := range lc.oldNodes {
			c.Ensure(localNodes[n], v.Err(409, "LOCAL_NODE_COVERAGE", "Service %s candidate misses currently serving local node %s", svcName, n))
		}
	case "requireOverlap":
		need := min(len(lc.oldNodes), max(1, minimum))
		c.Ensure(len(localNodes) >= need, v.Err(409, "LOCAL_NODE_COVERAGE", "Service %s candidate spans %d local nodes, need at least %d", svcName, len(localNodes), need))
		overlap := false
		for n := range lc.oldNodes {
			if localNodes[n] {
				overlap = true
				break
			}
		}
		c.Ensure(overlap, v.Err(409, "LOCAL_NODE_COVERAGE", "Service %s candidate shares no local nodes with currently serving backends", svcName))
	case "anyNode":
		need := min(len(lc.oldNodes), max(1, minimum))
		c.Ensure(len(localNodes) >= need, v.Err(409, "LOCAL_NODE_COVERAGE", "Service %s candidate spans %d local nodes, need at least %d", svcName, len(localNodes), need))
	}
}
func servicePortsFromSvc(svc *obj) []v.PortSpec {
	raw := sliceAt(svc, "spec", "ports")
	out := make([]v.PortSpec, 0, len(raw))
	for _, item := range raw {
		m := c.As[M](item)
		if m == nil {
			continue
		}
		p := v.PortSpec{Name: at[string](m, "name"), Port: valueInt(m["port"])}
		if s, ok := m["targetPort"].(string); ok {
			p.TargetPortName = s
		} else {
			p.ContainerPort = cmp.Or(valueInt(m["targetPort"]), p.Port)
		}
		out = append(out, p)
	}
	return out
}
func matchEndpointPort(epPort M, expected []v.PortSpec) (string, bool) {
	if epPort == nil || epPort["protocol"] != "TCP" {
		return "", false
	}
	portNum := valueInt(epPort["port"])
	if portNum <= 0 {
		return "", false
	}
	epName := at[string](epPort, "name")
	for _, p := range expected {
		if p.ContainerPort != 0 && portNum != p.ContainerPort {
			continue
		}
		if p.Name != "" && epName != p.Name {
			continue
		}
		return p.Key(), true
	}
	return "", false
}
func planServicePorts(plan v.Plan) map[string][]v.PortSpec {
	var out map[string][]v.PortSpec
	for i := range plan.Steps {
		if a := plan.Steps[i].Action; a.Type == "service" {
			if ports := a.EffectivePorts(); len(ports) > 0 {
				if out == nil {
					out = map[string][]v.PortSpec{}
				}
				out[a.Name] = ports
			}
		}
	}
	return out
}
func matchesSelector(sel, podLabels M) bool {
	ok := len(sel) > 0
	c.EachMap(sel, func(k string, val any) { ok = ok && podLabels[k] == val })
	return ok
}
func threatens(sel M, dep *obj, after v.Patch, minimum int, adoptedUID string) bool {
	if (adoptedUID == "" || uid(dep) != adoptedUID) && !matchesSelector(sel, mapAt(dep, "spec", "template", "metadata", "labels")) {
		return false
	}
	for _, p := range [2][2]string{{"track", trackLabel}, {"application", appLabel}} {
		if val, ok := after[p[0]]; ok && sel[p[1]] != nil && val != sel[p[1]] {
			return true
		}
	}
	val, hasRep := after["replicas"]
	return hasRep && c.Pick(val != nil, valueInt(val), 1) < minimum
}
func (k *Kubernetes) serviceBackend(ctx context.Context, svc *obj, t v.Target, port int) {
	p := one(mapAt(svc, "spec"), "ports", false)
	c.Ensure(!del(svc) && isSupportedService(svc, true) && p != nil && valueInt(p["port"]) == port, v.Err(422, "INVALID_BACKEND", "Service %s must select this application and expose the requested port", svc.GetName()))
	c.DoIf(textAt(svc, "spec", "selector", appLabel) != t.App, func() {
		k.originalOwner(ctx, t, res("Service", svc.GetName()), uid(svc), mapAt(svc, "spec", "selector"))
	})
}
func podReady(o *obj) bool {
	return !del(o) && slices.ContainsFunc(sliceAt(o, "status", "conditions"), func(raw any) bool { return c.As[M](raw)["type"] == "Ready" && c.As[M](raw)["status"] == "True" })
}
func depReady(o *obj) bool {
	d := integer(o, "spec", "replicas")
	return !del(o) && field(o, "spec", "paused") != true && integer(o, "status", "observedGeneration") >= o.GetGeneration() && integer(o, "status", "availableReplicas") == d && integer(o, "status", "updatedReplicas") == d && integer(o, "status", "replicas") == d
}
func (k *Kubernetes) podsForSelector(ctx context.Context, t v.Target, sel M, depUID string) (ready map[string]string, err error) {
	defer c.Catch(&err)
	ready, _, _ = k.selectedPods(ctx, t, sel, depUID)
	return ready, nil
}
func (k *Kubernetes) selectedPods(ctx context.Context, t v.Target, selector M, depUID string) (map[string]string, []obj, map[string]*obj) {
	sel := labels.Set{}
	for key, val := range selector {
		s, ok := val.(string)
		c.Ensure(ok, v.Err(409, "INVALID_BACKEND", "malformed Service selector"))
		sel[key] = s
	}
	c.Ensure(len(sel) > 0, v.Err(409, "INVALID_BACKEND", "empty Service selector"))
	rawItems, ready, selected, setName := c.Must(k.client(t, "Pod").List(ctx, metav1.ListOptions{LabelSelector: sel.String()})).Items, map[string]string{}, map[string]bool{}, ""
	items := make([]obj, 0, len(rawItems))
	for i := range rawItems {
		if phase := textAt(&rawItems[i], "status", "phase"); phase == "Failed" || phase == "Succeeded" {
			continue
		}
		items = append(items, rawItems[i])
		p := &items[len(items)-1]
		if depUID != "" {
			ref := ownerRef(p, "ReplicaSet")
			selected[string(ref.UID)], setName = true, ref.Name
		}
		c.PutIf(ready, podReady(p), uid(p), textAt(p, "spec", "nodeName"))
	}
	var owners map[string]*obj
	if len(selected) > 0 {
		owners = k.podOwners(ctx, t, map[string]bool{depUID: true}, c.Pick(len(selected) > 1, "", setName))
		c.EachMap(selected, func(id string, _ bool) {
			c.Ensure(owners[id] != nil, v.Err(409, "FOREIGN_BACKEND", "Service selects Pods outside the expected Deployment"))
		})
	}
	return ready, items, owners
}
func (k *Kubernetes) readyService(ctx context.Context, t v.Target, s *obj, m int, expectedPorts []v.PortSpec, lc *localExpectation) {
	k.verifyEndpoints(ctx, t, s, m, k.servicePods(ctx, t, res("Service", s.GetName()), uid(s), mapAt(s, "spec", "selector")), expectedPorts, lc)
}
func (k *Kubernetes) walkEndpoints(ctx context.Context, t v.Target, svc *obj, fn func(*obj, string, []any)) {
	for i, l := 0, c.Must(k.client(t, "EndpointSlice").List(ctx, metav1.ListOptions{LabelSelector: "kubernetes.io/service-name=" + svc.GetName()})); i < len(l.Items); i++ {
		if s := &l.Items[i]; !del(s) {
			fn(s, owner(s, "Service"), sliceAt(s, "endpoints"))
		}
	}
}
func (k *Kubernetes) verifyEndpoints(ctx context.Context, t v.Target, svc *obj, minimum int, pods map[string]string, expectedPorts []v.PortSpec, lc *localExpectation) {
	k.checkEndpoints(ctx, t, svc, minimum, pods, expectedPorts, lc, nil)
}
func (k *Kubernetes) checkEndpoints(ctx context.Context, t v.Target, svc *obj, minimum int, pods map[string]string, expectedPorts []v.PortSpec, lc *localExpectation, proof *rebaselineCheck) {
	isLocal := isLocalTraffic(svc)
	if len(expectedPorts) == 0 && len(sliceAt(svc, "spec", "ports")) > 1 {
		expectedPorts = servicePortsFromSvc(svc)
	}
	seenAll, localAll := map[string]bool{}, map[string]bool{}
	seenByPort, nodesByPort := make(map[string]map[string]bool, len(expectedPorts)), make(map[string]map[string]bool, len(expectedPorts))
	for _, p := range expectedPorts {
		pk := p.Key()
		seenByPort[pk], nodesByPort[pk] = map[string]bool{}, map[string]bool{}
	}
	k.walkEndpoints(ctx, t, svc, func(s *obj, id string, eps []any) {
		owned := id == uid(svc)
		if proof != nil {
			proof.endpoints(svc, s, owned, eps)
		}
		var matchedKeys []string
		if len(eps) > 0 {
			c.Ensure(owned, v.Err(409, "FOREIGN_BACKEND", "Service %s has an unverified EndpointSlice or backend port", svc.GetName()))
		}
		if len(expectedPorts) > 0 && len(eps) > 0 {
			epPorts := sliceAt(s, "ports")
			c.Ensure(len(epPorts) > 0, v.Err(409, "FOREIGN_BACKEND", "Service %s has an unverified EndpointSlice or backend port", svc.GetName()))
			for _, rawP := range epPorts {
				pk, ok := matchEndpointPort(c.As[M](rawP), expectedPorts)
				c.Ensure(ok, v.Err(409, "FOREIGN_BACKEND", "Service %s has an unverified EndpointSlice or backend port", svc.GetName()))
				matchedKeys = append(matchedKeys, pk)
			}
		}
		for _, raw := range c.Pick(owned, eps, nil) {
			item := c.As[M](raw)
			cond := at[M](item, "conditions")
			if cond["ready"] != true || cond["terminating"] == true || cond["serving"] == false {
				continue
			}
			podUID := at[string](at[M](item, "targetRef"), "uid")
			podNode, ok := pods[podUID]
			c.Ensure(ok, v.Err(409, "BACKENDS_CONVERGING", "Service %s still includes a stale backend", svc.GetName()))
			epNode := at[string](item, "nodeName")
			if isLocal {
				c.Ensure(epNode != "" && podNode != "" && epNode == podNode, v.Err(409, "BACKENDS_CONVERGING", "Service %s EndpointSlice missing or mismatched nodeName for externalTrafficPolicy Local", svc.GetName()))
				localAll[epNode] = true
			}
			seenAll[podUID] = true
			for _, pk := range matchedKeys {
				seenByPort[pk][podUID] = true
				if isLocal {
					nodesByPort[pk][epNode] = true
				}
			}
		}
	})
	if len(expectedPorts) > 0 {
		for _, p := range expectedPorts {
			pk := p.Key()
			c.Ensure(len(seenByPort[pk]) >= minimum, v.Err(409, "INSUFFICIENT_BACKENDS", "Service %s port %s has %d verified backends, need %d", svc.GetName(), cmp.Or(p.Name, fmt.Sprint(p.Port)), len(seenByPort[pk]), minimum))
		}
		if isLocal {
			localNodes := map[string]bool{}
			for n := range nodesByPort[expectedPorts[0].Key()] {
				all := true
				for _, p := range expectedPorts[1:] {
					if !nodesByPort[p.Key()][n] {
						all = false
						break
					}
				}
				c.PutIf(localNodes, all, n, true)
			}
			checkLocalNodes(svc.GetName(), localNodes, minimum, lc)
		}
	} else {
		c.Ensure(len(seenAll) >= minimum, v.Err(409, "INSUFFICIENT_BACKENDS", "Service %s has %d verified backends, need %d", svc.GetName(), len(seenAll), minimum))
		if isLocal {
			checkLocalNodes(svc.GetName(), localAll, minimum, lc)
		}
	}
}
func deploymentFacts(o *obj) M {
	list := sliceAt(o, "spec", "template", "spec", "containers")
	containers := make([]M, len(list))
	for i, item := range list {
		ct := c.As[M](item)
		containers[i] = M{"name": ct["name"], "image": ct["image"], "envFrom": ct["envFrom"]}
	}
	return M{"name": o.GetName(), "uid": uid(o), "generation": o.GetGeneration(), "observedGeneration": integer(o, "status", "observedGeneration"), "replicas": integer(o, "spec", "replicas"), "updated": integer(o, "status", "updatedReplicas"), "available": integer(o, "status", "availableReplicas"), "containers": containers, "ready": depReady(o), "track": field(o, "spec", "template", "metadata", "labels", trackLabel)}
}
func (k *Kubernetes) endpoints(ctx context.Context, t v.Target, svc *obj) M {
	c.Ensure(!del(svc), drift(res("Service", svc.GetName()), "deletion in progress"))
	backends, count, ready := []M{}, 0, 0
	k.walkEndpoints(ctx, t, svc, func(_ *obj, id string, eps []any) {
		for _, item := range c.Pick(id == "" || id == uid(svc), eps, nil) {
			ep, cond := c.As[M](item), at[M](c.As[M](item), "conditions")
			count, ready = count+1, ready+c.Pick(cond["ready"] == true, 1, 0)
			c.AddIf(&backends, len(backends) < 24, M{"addresses": ep["addresses"], "pod": at[M](ep, "targetRef")["name"], "ready": cond["ready"]})
		}
	})
	return M{"service": svc.GetName(), "uid": uid(svc), "count": count, "ready": ready, "backends": backends, "truncated": count > len(backends)}
}
func owner(o *obj, kind string) string { return string(ownerRef(o, kind).UID) }
func ownerRef(o *obj, kind string) metav1.OwnerReference {
	refs := o.GetOwnerReferences()
	if i := slices.IndexFunc(refs, func(r metav1.OwnerReference) bool { return r.Controller != nil && *r.Controller && r.Kind == kind }); i >= 0 {
		return refs[i]
	}
	return metav1.OwnerReference{}
}
func (k *Kubernetes) podOwners(ctx context.Context, t v.Target, allowed map[string]bool, name string) map[string]*obj {
	opts := metav1.ListOptions{
		FieldSelector: c.Pick(name != "", fields.OneTermEqualSelector("metadata.name", name).String(), ""),
		Limit:         128,
	}
	out := map[string]*obj{}
	for {
		sets := c.Must(k.client(t, "ReplicaSet").List(ctx, opts))
		for i := range sets.Items {
			s := sets.Items[i]
			c.PutIf(out, s.GetUID() != "" && allowed[owner(&s, "Deployment")], uid(&s), &s)
		}
		if opts.Continue = sets.GetContinue(); opts.Continue == "" {
			break
		}
	}
	return out
}
func (view *workloadView) Live() any { return view.live }
func (view *workloadView) get(ctx context.Context, t v.Target, r v.Resource) (*obj, error) {
	if seen, ok := view.objects[r]; ok && t == view.target {
		return seen.obj, seen.err
	}
	return view.Kubernetes.get(ctx, t, r)
}
func (view *workloadView) owned(ctx context.Context, t v.Target, r v.Resource, o *obj) {
	if view.objects == nil || t != view.target {
		view.Kubernetes.owned(ctx, t, r, o)
	} else {
		expected := view.objects[r].uid
		if expected == "" {
			expected = view.boundUIDs[r]
		}
		c.Ensure(expected != "" && expected == uid(o) && !del(o), drift(r, "object is not the original managed resource"))
	}
}
func (k *Kubernetes) Observe(ctx context.Context, t v.Target, bindings []BoundResource) (out Inspection, err error) {
	defer c.Catch(&err)
	view, objects, pods := &workloadView{Kubernetes: k, target: t, objects: make(map[v.Resource]observedObject, len(bindings)), boundUIDs: make(map[v.Resource]string, len(bindings))}, []M{}, []M{}
	owners, hasDeployment := map[string]map[string]bool{}, map[string]bool{}
	bundle := false
	for _, b := range bindings {
		if b.Target == t {
			r, scope := b.Resource, t
			view.boundUIDs[r] = b.UID
			facts := M{"resource": r.String(), "expectedUid": b.UID}
			objects = append(objects, facts)
			var o *obj
			var gerr error
			if b.GVK.Kind != "" {
				bundle, scope.Namespace = true, b.Namespace
				facts["gvk"], facts["namespace"] = b.GVK, b.Namespace
				o, gerr = k.getBundleObject(ctx, schemaFromGVK(b.GVK), b.Namespace, r.Name)
			} else {
				if _, known := resources[r.Kind]; !known {
					continue
				}
				o, gerr = k.get(ctx, t, r)
				view.objects[r] = observedObject{o, b.UID, gerr}
			}
			if apierrors.IsNotFound(gerr) || o == nil && gerr == nil {
				facts["missing"] = true
			} else if c.Check(gerr); b.UID == "" || uid(o) != b.UID {
				facts["uidChanged"] = true
			} else {
				facts["uid"], facts["resourceVersion"] = b.UID, o.GetResourceVersion()
				if b.GVK.Kind != "" {
					facts["manifestDigest"] = bundleObjectDigest(o)
					if native, ok := resources[r.Kind]; !ok || native.Group != b.GVK.Group {
						continue
					}
				}
				if c.OneOf(r.Kind, "Deployment", "StatefulSet", "DaemonSet") {
					if owners[scope.Namespace] == nil {
						owners[scope.Namespace] = map[string]bool{}
					}
					owners[scope.Namespace][b.UID] = true
				}
				switch r.Kind {
				case v.HorizontalPodAutoscaler, v.ScaledObject:
					facts["scaleTarget"] = textAt(o, "spec", "scaleTargetRef", "name")
				case "Deployment":
					hasDeployment[scope.Namespace] = true
					facts["status"] = deploymentFacts(o)
				case "StatefulSet":
					facts["status"] = statefulFacts(o)
				case "DaemonSet":
					facts["status"] = daemonFacts(o)
				case "ConfigMap":
					facts["digest"] = v.Digest(o.Object["data"])
				case "Service":
					facts["selector"], facts["ports"], facts["endpoints"] = field(o, "spec", "selector"), field(o, "spec", "ports"), k.endpoints(ctx, scope, o)
				case "HTTPRoute":
					facts["rules"], facts["hostnames"], facts["parentRefs"], facts["accepted"] = field(o, "spec", "rules"), field(o, "spec", "hostnames"), field(o, "spec", "parentRefs"), routeAccepted(o)
				case "Ingress":
					facts["rules"], facts["class"] = field(o, "spec", "rules"), field(o, "spec", "ingressClassName")
				}
			}
		}
	}
	for _, ns := range slices.Sorted(maps.Keys(owners)) {
		if len(pods) >= 100 {
			break
		}
		scope, allowed := t, owners[ns]
		scope.Namespace = ns
		var sets map[string]*obj
		if hasDeployment[ns] {
			sets = k.podOwners(ctx, scope, allowed, "")
		}
		opts := metav1.ListOptions{Limit: 128}
		for len(pods) < 100 {
			list := c.Must(k.client(scope, "Pod").List(ctx, opts))
			for i := 0; i < len(list.Items) && len(pods) < 100; i++ {
				if o := &list.Items[i]; sets[owner(o, "ReplicaSet")] != nil || allowed[owner(o, "StatefulSet")] || allowed[owner(o, "DaemonSet")] {
					facts := M{"name": o.GetName(), "phase": field(o, "status", "phase"), "ready": podReady(o), "ip": field(o, "status", "podIP")}
					c.PutIf(facts, bundle, "namespace", any(ns))
					pods = append(pods, facts)
				}
			}
			if opts.Continue = list.GetContinue(); opts.Continue == "" {
				break
			}
		}
	}
	view.live = M{"resources": objects, "pods": pods, "podLimit": 100}
	return view, nil
}
func (k *Kubernetes) Stopped(ctx context.Context, t v.Target, op v.Operation) (ok bool, err error) {
	defer c.Catch(&err)
	if ch := op.Change; ch != nil && ch.Remove {
		o := k.getOpt(ctx, t, ch.Resource)
		return ch.UID != "" && uid(o) == ch.UID && !del(o), nil
	} else if j := op.Job; j == nil {
		return true, nil
	} else if o := k.getOpt(ctx, t, res("Job", j.Name)); o == nil {
		return j.Stopped && j.UID != "", nil
	} else {
		c.Ensure((j.UID == "" || uid(o) == j.UID) && token(o) == op.ID, v.Err(409, "UID_CHANGED", "Job UID or marker changed"))
		return stoppedJob(o, c.Must(k.jobPods(ctx, t, j.Name, uid(o)))), nil
	}
}
func (k *Kubernetes) AdoptionCandidate(ctx context.Context, app v.Application, slot v.Slot) (out *v.AdoptionCandidate, err error) {
	defer c.Catch(&err)
	switch app.EffectiveWorkloadKind() {
	case v.WorkloadStatefulSet:
		return k.statefulAdoptionCandidate(ctx, app)
	case v.WorkloadCustomResource:
		return k.crAdoptionCandidate(ctx, app)
	case v.WorkloadDaemonSet:
		return k.daemonAdoptionCandidate(ctx, app)
	}
	if dep := k.getOpt(ctx, app.Target, res("Deployment", slot.Deployment)); unowned(dep, app.Target.App) {
		if ct := container(dep, app.Container, false); ct != nil {
			return &v.AdoptionCandidate{Slot: slot, UID: uid(dep), Image: at[string](ct, "image"), Replicas: int(integer(dep, "spec", "replicas")), Ready: depReady(dep)}, nil
		}
	}
	return nil, nil
}
func (k *Kubernetes) InspectAdoption(ctx context.Context, app v.Application, version string) (ref v.VersionRef, err error) {
	defer c.Catch(&err)
	switch app.EffectiveWorkloadKind() {
	case v.WorkloadStatefulSet:
		return k.inspectStatefulAdoption(ctx, app, version), nil
	case v.WorkloadCustomResource:
		return k.inspectCRAdoption(ctx, app, version), nil
	case v.WorkloadDaemonSet:
		return k.inspectDaemonAdoption(ctx, app, version), nil
	}
	return k.inspectAdoption(ctx, app, version, nil), nil
}
func (k *Kubernetes) inspectAdoption(ctx context.Context, app v.Application, version string, proof *rebaselineCheck) (ref v.VersionRef) {
	var dep *obj
	for _, slot := range app.Slots {
		if o := k.getOpt(ctx, app.Target, res("Deployment", slot.Deployment)); o != nil {
			c.Ensure(dep == nil, adoptErr(res("Deployment", slot.Deployment), "the other slot must be empty"))
			dep, ref.Slot = o, slot
		}
	}
	c.Ensure(dep != nil, v.Err(409, "ADOPTION_CONFLICT", "expected one live Deployment in a declared slot"))
	c.Ensure(k.getOpt(ctx, app.Target, res("Service", app.PreviewService)) == nil, adoptErr(res("Service", app.PreviewService), "preview Service must be absent"))
	ct := container(dep, app.Container, true)
	for _, art := range app.Versions {
		if art.PodTemplate != nil {
			// Adoption and rebaseline do not authorize or apply a template overlay.
			continue
		}
		if (version == "" || art.Version == version) && ct["image"] == art.Image && (app.Autoscaling != nil || int64(art.Replicas) == integer(dep, "spec", "replicas")) {
			c.Ensure(ref.Version == "", v.Err(409, "AMBIGUOUS_VERSION", "select the matching releaseVersion explicitly"))
			ref.Version, ref.Image, ref.Replicas, ref.ConfigMap, ref.ArtifactDigest, ref.ConfigDigest = art.Version, art.Image, art.Replicas, art.ConfigMap, v.Digest(art), c.Pick(art.ConfigMap != "", v.Digest(art.Config), "")
		}
	}
	c.Ensure(ref.Version != "", v.Err(409, "ARTIFACT_MISMATCH", "register a version matching the live image and replica count"))
	c.Ensure(ref.Replicas <= app.Risk.MaxReplicas, v.Err(409, "REPLICA_LIMIT", "live replica count exceeds the application limit"))
	if cfg := app.Rebaseline; proof == nil && cfg != nil && (cfg.InitContainer != "" || cfg.Managed) {
		ref.InitContainer, ref.VersionEnv, ref.VersionPin = cfg.InitContainer, cfg.VersionEnv, cfg.Pin(ref.Version)
		if cfg.InitContainer != "" {
			sharedPins(mapAt(dep, "spec", "template", "spec"), app.Container, ref)
		} else {
			singleManagedPin(mapAt(dep, "spec", "template", "spec"), app.Container, ref)
		}
	}
	ref.InheritedEnvFromDigest = inheritedEnvFromDigest(ct, ref.ConfigMap, app.Secret)
	ref.Adopted = k.inspectOriginal(ctx, app, ref, dep, nil, proof)
	return ref
}
func (k *Kubernetes) checkOriginal(ctx context.Context, app v.Application, ref v.VersionRef, report *stableCheck) {
	for _, b := range ref.Adopted.Resources {
		_, state, ok := k.bindingOf(ctx, app.Target, b.Resource)
		c.Ensure(ok && state.UID == b.UID, drift(b.Resource, "adopted resource ownership changed"))
	}
	got := k.inspectOriginal(ctx, app, ref, k.mustGet(ctx, app.Target, res("Deployment", ref.Slot.Deployment)), report, nil)
	if ref.Adopted.CoreDigest == "" {
		got.CoreDigest = ""
	}
	c.Ensure(v.Digest(got) == v.Digest(ref.Adopted), v.Err(409, "RESOURCE_DRIFT", "adopted resources changed since confirmation"))
}
func (k *Kubernetes) inspectOriginal(ctx context.Context, app v.Application, ref v.VersionRef, dep *obj, report *stableCheck, proof *rebaselineCheck) *v.Adoption {
	t, state := app.Target, &v.Adoption{}
	add := func(r v.Resource, o *obj) *obj {
		c.Ensure(unowned(o, t.App) && o.GetUID() != "", adoptErr(r, "resource is missing, deleting, foreign-owned or labelled for another target"))
		if proof != nil {
			proof.track(o)
		}
		state.Resources = append(state.Resources, managedBaseline(r, o, app.Autoscaling))
		return o
	}
	load := func(kind, name string) *obj { return add(res(kind, name), k.getOpt(ctx, t, res(kind, name))) }
	d := res("Deployment", ref.Slot.Deployment)
	add(d, dep)
	c.Ensure(depReady(dep), adoptErr(d, "Deployment must be ready and unpaused"))
	if proof != nil {
		proof.deployment(app, ref, dep)
	}
	if scaler := app.Autoscaling; scaler != nil {
		target := load(scaler.Kind, scaler.Name)
		validateScaler(t, *scaler, target, d.Name, app.MinReady, app.Risk.MaxReplicas)
		k.checkScalerPeers(ctx, t, *scaler, target, app.Slots[0].Deployment, app.Slots[1].Deployment)
		ref.Replicas = int(integer(dep, "spec", "replicas"))
		c.Ensure(ref.Replicas >= app.MinReady && ref.Replicas <= app.Risk.MaxReplicas, adoptErr(d, "live capacity outside application limits"))
	}
	coreVersionEnv := ref.VersionEnv
	if proof != nil {
		coreVersionEnv = proof.Proposed.VersionEnv
	}
	if coreDig, err := deploymentCoreDigest(withoutScale(dep, app.Autoscaling), app.Container, coreVersionEnv); err == nil {
		state.CoreDigest = coreDig
	}
	for key, want := range map[string]string{appLabel: t.App, trackLabel: ref.Slot.Track, instanceLabel: d.Name} {
		label := textAt(dep, "spec", "template", "metadata", "labels", key)
		c.Ensure(label == "" || label == want, adoptErr(d, "Pod labels conflict with the declared slot"))
	}
	depAct := v.Action{Type: "deploy", Name: d.Name, Image: ref.Image, Container: app.Container, Replicas: &ref.Replicas, Track: ref.Slot.Track, ConfigMap: ref.ConfigMap, Secret: app.Secret}
	if len(app.Ports) > 0 {
		depAct.Ports = app.Ports
	} else {
		depAct.Port = app.Port
	}
	fields := desired(dep, t, depAct, "", false, "")
	delete(fields, "track")
	delete(fields, "application")
	c.Ensure(c.Try(func() { compare(dep, app.Container, fields) }) == nil, adoptErr(d, "container, port or configuration differs from the selected version"))
	var legacyNamed string
	if len(app.Ports) == 0 {
		cp := one(container(dep, app.Container, false), "ports", false)
		c.Ensure(cp != nil && cp["protocol"] == "TCP", adoptErr(d, "container port must be TCP"))
		legacyNamed = at[string](cp, "name")
	}
	svcsSpec := app.EffectiveServices()
	svcs := make([]*obj, 0, len(svcsSpec))
	for _, svcSpec := range svcsSpec {
		svc, sr := load("Service", svcSpec.Name), res("Service", svcSpec.Name)
		sel, wantPorts := mapAt(svc, "spec", "selector"), app.ServicePorts(svcSpec.Name)
		c.Ensure(len(sel) > 0 && isSupportedService(svc, true) && matchServicePorts(svc, wantPorts, legacyNamed), adoptErr(sr, "Service selector, type or port does not match the application"))
		pods, selected, owners := k.selectedPods(ctx, t, sel, uid(dep))
		c.DoIf(report != nil && len(svcs) == 0, func() { report.runningPods(dep, pods, selected) })
		confirmed := ref
		if proof != nil {
			confirmed = proof.Proposed
		}
		k.verifyTemplate(ctx, t, confirmed, app.Container, dep, selected, report, proof)
		verifyRunningArtifact(confirmed, app.Container, dep, selected, proof)
		verifyRunningPin(ref, app.Container, dep, selected, report, strictVersionPin(app, ref))
		c.Ensure(len(pods) == ref.Replicas, adoptErr(sr, "Service does not exclusively select all replicas"))
		if proof != nil {
			proof.backend(app, ref, svc, pods, selected, owners)
		}
		k.checkEndpoints(ctx, t, svc, ref.Replicas, pods, wantPorts, nil, proof)
		if len(svcsSpec) == 1 && len(app.Services) == 0 {
			state.ServiceSelectorDigest = v.Digest(sel)
		} else {
			if state.ServiceSelectors == nil {
				state.ServiceSelectors = make(map[string]string, len(svcsSpec))
			}
			state.ServiceSelectors[svcSpec.Name] = v.Digest(sel)
			if len(svcsSpec) == 1 {
				state.ServiceSelectorDigest = v.Digest(sel)
			}
		}
		svcs = append(svcs, svc)
	}
	c.Ensure(ref.ConfigMap == "" || matchesConfig(load("ConfigMap", ref.ConfigMap), ref.ConfigDigest), adoptErr(d, "need the matching immutable ConfigMap"))
	c.DoIf(app.Route != nil, func() {
		route := load("HTTPRoute", app.Route.Name)
		gateway := c.Must(k.programmedGateway(ctx, t, app.Route.Gateway))
		if proof != nil {
			proof.track(gateway)
		}
		stableRoute(app, route)
	})
	slot := c.Pick(app.Slots[0] == ref.Slot, app.Slots[1], app.Slots[0])
	cloneAct := v.Action{Type: "deploy", Name: slot.Deployment, Track: slot.Track, Container: app.Container}
	if len(app.Ports) > 0 {
		cloneAct.Ports = app.Ports
	} else {
		cloneAct.Port = app.Port
	}
	cloneSlot(dep, svcs, t, cloneAct)
	return state
}
func cloneSlot(dep *obj, svcs []*obj, t v.Target, a v.Action) *obj {
	r, selector := res("Deployment", dep.GetName()), metav1.LabelSelector{}
	c.Ensure(runtime.DefaultUnstructuredConverter.FromUnstructured(mapAt(dep, "spec", "selector"), &selector) == nil && len(selector.MatchLabels) > 0 && len(selector.MatchExpressions) == 0, adoptErr(r, "only matchLabels Deployment selectors are supported"))
	rawTemplate, found, terr := unstructured.NestedMap(dep.Object, "spec", "template")
	c.Ensure(terr == nil && found, adoptErr(r, "missing Pod template or shared persistent/host volumes"))
	template := runtime.DeepCopyJSON(rawTemplate)
	vols, _, _ := unstructured.NestedSlice(template, "spec", "volumes")
	c.Ensure(!slices.ContainsFunc(vols, func(raw any) bool {
		return c.As[M](raw)["persistentVolumeClaim"] != nil || c.As[M](raw)["hostPath"] != nil
	}), adoptErr(r, "missing Pod template or shared persistent/host volumes"))
	labelsMap, _, _ := unstructured.NestedStringMap(template, "metadata", "labels")
	c.Ensure(len(svcs) > 0 && len(labelsMap) > 0, adoptErr(r, "missing Service selector or Pod labels"))
	stripKeys := make(map[string]bool, len(selector.MatchLabels)+len(svcs)*2)
	for k := range selector.MatchLabels {
		stripKeys[k] = true
	}
	svcSels := make([]map[string]string, 0, len(svcs))
	for _, svc := range svcs {
		svcLabels, ok, _ := unstructured.NestedStringMap(svc.Object, "spec", "selector")
		c.Ensure(ok && len(svcLabels) > 0, adoptErr(r, "missing Service selector or Pod labels"))
		for k := range svcLabels {
			stripKeys[k] = true
		}
		svcSels = append(svcSels, svcLabels)
	}
	maps.DeleteFunc(labelsMap, func(k, _ string) bool { return stripKeys[k] })
	labelsMap[appLabel], labelsMap[trackLabel], labelsMap[instanceLabel] = t.App, a.Track, a.Name
	c.Ensure(!labels.SelectorFromSet(selector.MatchLabels).Matches(labels.Set(labelsMap)), adoptErr(r, "candidate would overlap the live selectors"))
	for _, svcLabels := range svcSels {
		c.Ensure(!labels.SelectorFromSet(svcLabels).Matches(labels.Set(labelsMap)), adoptErr(r, "candidate would overlap the live selectors"))
	}
	c.Check(unstructured.SetNestedStringMap(template, labelsMap, "metadata", "labels"))
	next := initial(t, a)
	next.Object["spec"].(M)["template"] = template
	if minReady, ok := c.ExactInt(mapAt(dep, "spec")["minReadySeconds"]); ok && minReady > 0 {
		next.Object["spec"].(M)["minReadySeconds"] = int64(minReady)
	}
	return next
}
func (k *Kubernetes) newObject(ctx context.Context, t *Task) *obj {
	if t.Action.Type != "deploy" || t.Release == nil || t.Release.Stable == nil || t.Release.Stable.Adopted == nil {
		return initial(t.Target, t.Action)
	}
	var dep *obj
	var svcs []*obj
	for _, b := range t.Release.Stable.Adopted.Resources {
		if b.Resource.Kind == "Deployment" || b.Resource.Kind == "Service" {
			o := k.mustGet(ctx, t.Target, b.Resource)
			c.Ensure(managedBaseline(b.Resource, o, t.Release.Autoscaling) == b && !del(o) && metav1.GetControllerOf(o) == nil, drift(b.Resource, "adoption baseline changed"))
			k.owned(ctx, t.Target, b.Resource, o)
			if b.Resource.Kind == "Deployment" {
				dep = o
			} else {
				svcs = append(svcs, o)
			}
		}
	}
	c.Ensure(dep != nil && len(svcs) > 0, errors.New("missing adoption baseline"))
	return cloneSlot(dep, svcs, t.Target, t.Action)
}

// The binding survives a switch so rollback can restore the original selector.
// Only that selector makes the adoption record evidence of current traffic.
func originalDeploymentUID(s v.BindingState, id string, sel M) string {
	if id != "" && len(sel) > 0 && s.UID == id && s.Original != nil && s.Original.SelectorDigest == v.Digest(sel) {
		return s.Original.DeploymentUID
	}
	return ""
}
func (k *Kubernetes) originalOwner(ctx context.Context, t v.Target, r v.Resource, id string, sel M) string {
	if _, s, ok := k.bindingOf(ctx, t, r); ok {
		if dep := originalDeploymentUID(s, id, sel); dep != "" {
			return dep
		}
	}
	c.Ensure(false, v.Err(409, "INVALID_BACKEND", "expected the managed or the verified original selector for this Service"))
	return ""
}
func (k *Kubernetes) servicePods(ctx context.Context, t v.Target, r v.Resource, id string, sel M) map[string]string {
	ownerUID := ""
	c.DoIf(sel[appLabel] != t.App || sel[trackLabel] == nil, func() { ownerUID = k.originalOwner(ctx, t, r, id, sel) })
	ready, _, _ := k.selectedPods(ctx, t, sel, ownerUID)
	return ready
}
func (k *Kubernetes) verifyReadyPods(ctx context.Context, t *Task, dep *obj) bool {
	if t.Release == nil {
		return true
	}
	ref := &t.Release.Candidate
	if t.InRestore {
		ref = t.Release.Stable
	}
	if ref == nil || ref.Slot.Deployment != dep.GetName() {
		return true
	}
	cont := taskContainer(t, dep)
	strict := !t.InRestore || t.Release.Candidate.VersionEnv != "" || ref.Adopted == nil
	verifyDeploymentPin(*ref, cont, dep, strict)
	verifyManagedReferences(t, ref, dep)
	sel := mapAt(dep, "spec", "selector", "matchLabels")
	c.Ensure(len(sel) > 0, drift(res("Deployment", dep.GetName()), "missing Deployment matchLabels selector"))
	ready, pods, _ := k.selectedPods(ctx, t.Target, sel, uid(dep))
	want := int(integer(dep, "spec", "replicas"))
	// A completed Deployment may still select terminating Pods from the
	// previous ReplicaSet. Wait for them to leave before checking the new
	// settings and switching the Service. Ownership was checked above.
	if len(pods) != want || len(ready) != want {
		return false
	}
	verifyRunningArtifact(*ref, cont, dep, pods, nil)
	verifyRunningPin(*ref, cont, dep, pods, nil, strict)
	k.verifyTemplate(ctx, t.Target, *ref, cont, dep, pods, nil, nil)
	k.verifyDeploymentConfig(ctx, t.Target, ref)
	return true
}
func (k *Kubernetes) VerifyGate(ctx context.Context, r *v.Run) (err error) {
	defer c.Catch(&err)
	if r.Release != nil {
		switch {
		case r.Release.WorkloadKind == v.WorkloadStatefulSet || r.Release.Strategy == v.StrategyPartition:
			k.verifyStatefulGate(ctx, r)
			return nil
		case r.Release.WorkloadKind == v.WorkloadCustomResource || r.Release.Strategy == v.StrategyOperator:
			k.verifyCRGate(ctx, r)
			return nil
		case r.Release.WorkloadKind == v.WorkloadDaemonSet || r.Release.Strategy == v.StrategyWave:
			k.verifyDaemonGate(ctx, r)
			return nil
		}
	}
	if rel := r.Release; rel != nil && rel.Autoscaling != nil {
		scaler := *rel.Autoscaling
		observed := k.mustGet(ctx, r.Target, scaler.Resource())
		k.owned(ctx, r.Target, scaler.Resource(), observed)
		minimum := c.Deref(r.Plan.Protect).MinReady
		if i := workflow.Index(r.Plan, "autoscaling"); i >= 0 {
			minimum = r.Plan.Steps[i].Action.MinReady
		}
		validateScaler(r.Target, scaler, observed, rel.Candidate.Slot.Deployment, minimum, rel.Risk.MaxReplicas)
		k.checkScalerPeers(ctx, r.Target, scaler, observed, scalerBefore(rel), rel.Candidate.Slot.Deployment)
		validateSlotCapacity(k.mustGet(ctx, r.Target, res("Deployment", rel.Candidate.Slot.Deployment)), minimum, rel.Risk.MaxReplicas)
	}
	k.verifyDeploymentRoutes(ctx, r)
	return nil
}
func (k *Kubernetes) verifyDeploymentRoutes(ctx context.Context, r *v.Run) {
	ready := workflow.Latest(r, "ready")
	c.Ensure(workflow.Done(ready), v.Err(409, "NOT_READY", "candidate readiness is missing"))
	k.verifyReadiness(ctx, &v.Run{Target: r.Target, Steps: []v.Attempt{*ready}})
	var appContainer string
	if i := workflow.Index(r.Plan, "candidate"); i >= 0 {
		appContainer = r.Plan.Steps[i].Action.Container
	}
	if r.Release != nil && hasVersionPin(&r.Release.Candidate) {
		dep := k.mustGet(ctx, r.Target, res("Deployment", r.Release.Candidate.Slot.Deployment))
		c.Ensure(k.verifyReadyPods(ctx, &Task{Target: r.Target, Release: r.Release, Expected: r, ApplicationContainer: appContainer}, dep),
			v.Err(409, "NOT_READY", "candidate Pods do not match the confirmed version pin"))
	}
	pending := PendingBaselines(r)
	var switches []*v.Attempt
	seenSvc := map[string]bool{}
	for i := len(r.Steps) - 1; i >= 0; i-- {
		if a := &r.Steps[i]; !a.Manual && a.UndoOf == "" && a.State == v.Succeeded {
			if a.Type == "traffic" {
				j := workflow.Index(r.Plan, a.StepID)
				c.Ensure(j >= 0 && a.Change != nil && k.routeReadyNow(ctx, &Task{Target: r.Target, Release: r.Release, Expected: r, ApplicationContainer: appContainer, Action: r.Plan.Steps[j].Action, DrainRoutes: []*v.Change{a.Change}, Protect: r.Plan.Protect, Baselines: pending}), v.Err(409, "NOT_READY", "routing or backend readiness changed while waiting"))
				return
			}
			if (a.StepID == "switch" || strings.HasPrefix(a.StepID, "switch-")) && a.Change != nil && !seenSvc[a.Change.Resource.Name] {
				seenSvc[a.Change.Resource.Name] = true
				switches = append(switches, a)
			}
		}
	}
	c.Ensure(len(switches) > 0, v.Err(409, "NOT_READY", "no applied route for the waiting decision"))
	for _, svc := range r.Plan.Protect.AllServices() {
		c.Ensure(seenSvc[svc], v.Err(409, "NOT_READY", "missing applied switch for protected Service %s", svc))
	}
	for _, a := range switches {
		j := workflow.Index(r.Plan, a.StepID)
		c.Ensure(j >= 0 && a.Change != nil && k.routeReadyNow(ctx, &Task{Target: r.Target, Release: r.Release, Expected: r, ApplicationContainer: appContainer, Action: r.Plan.Steps[j].Action, DrainRoutes: []*v.Change{a.Change}, Protect: r.Plan.Protect, Baselines: pending}), v.Err(409, "NOT_READY", "routing or backend readiness changed while waiting"))
	}
}
func (k *Kubernetes) owned(ctx context.Context, t v.Target, r v.Resource, o *obj) {
	_, s, ok := k.bindingOf(ctx, t, r)
	c.Ensure(ok && s.UID != "" && s.UID == uid(o) && !del(o), drift(r, "object is not the original managed resource"))
}
func matchesConfig(o *obj, d string) bool {
	return o.Object["immutable"] == true && o.Object["binaryData"] == nil && v.Digest(o.Object["data"]) == d
}
func (k *Kubernetes) VerifyConfig(ctx context.Context, t v.Target, ref v.VersionRef) string {
	r := res("ConfigMap", ref.ConfigMap)
	if o, err := k.get(ctx, t, r); err != nil {
		return c.Pick(apierrors.IsNotFound(err), "CONFIG_MISSING", "CONFIG_UNAVAILABLE")
	} else if c.Try(func() { k.owned(ctx, t, r, o) }) != nil {
		return "CONFIG_OWNERSHIP_CHANGED"
	} else {
		return c.Pick(matchesConfig(o, ref.ConfigDigest), "Available", "CONFIG_MISMATCH")
	}
}
func (k *Kubernetes) ReuseConfig(ctx context.Context, t v.Target, art v.Artifact) (ok bool, err error) {
	defer c.Catch(&err)
	if art.ConfigMap != "" {
		if r, o := res("ConfigMap", art.ConfigMap), k.getOpt(ctx, t, res("ConfigMap", art.ConfigMap)); o != nil {
			k.owned(ctx, t, r, o)
			c.Ensure(matchesConfig(o, v.Digest(art.Config)), drift(r, "registered config differs from the retained immutable version"))
			return true, nil
		}
	}
	return false, nil
}
func (k *Kubernetes) CheckStable(ctx context.Context, a v.Application, r v.VersionRef) error {
	return (&workloadView{Kubernetes: k}).CheckStable(ctx, a, r)
}
func (k *Kubernetes) idleSlotDeployment(ctx context.Context, app v.Application, stable v.VersionRef, idle v.Slot) (*obj, bool) {
	c.Ensure(idle.Deployment != "" && idle.Deployment != stable.Slot.Deployment, v.Err(409, "INVALID_SLOT", "idle slot matches active stable slot"))
	c.Check(k.CheckStable(ctx, app, stable))
	return k.offlineDeployment(ctx, app.Target, idle, app.ServiceNames())
}

func (k *Kubernetes) boundIdleDeployment(ctx context.Context, t v.Target, idle v.Slot) *obj {
	r := res("Deployment", idle.Deployment)
	dep := k.getOpt(ctx, t, r)
	if dep != nil {
		k.owned(ctx, t, r, dep)
	}
	return dep
}
func (k *Kubernetes) IdleSlotCapacity(ctx context.Context, t v.Target, idle v.Slot) (replicas int, exists bool, err error) {
	defer c.Catch(&err)
	dep := k.boundIdleDeployment(ctx, t, idle)
	if dep == nil {
		return 0, false, nil
	}
	return int(integer(dep, "spec", "replicas")), true, nil
}

// Recovery must work when the current production Pods are down. Check the
// destination's ownership and consumers without requiring healthy production.
func (k *Kubernetes) offlineDeployment(ctx context.Context, t v.Target, idle v.Slot, services []string) (*obj, bool) {
	r := res("Deployment", idle.Deployment)
	c.Ensure(len(services) > 0, drift(r, "missing protected Services for idle slot"))
	dep := k.boundIdleDeployment(ctx, t, idle)
	if dep == nil {
		return nil, false
	}
	podLabels := mapAt(dep, "spec", "template", "metadata", "labels")
	for _, name := range services {
		svcRes := res("Service", name)
		svc := k.mustGet(ctx, t, svcRes)
		k.owned(ctx, t, svcRes, svc)
		sel := mapAt(svc, "spec", "selector")
		c.Ensure(len(sel) > 0 && !matchesSelector(sel, podLabels), v.Err(409, "AVAILABILITY_RISK", "cannot confirm idle Deployment is outside Service %s", name))
	}
	serr := c.Try(func() {
		k.walkScalers(ctx, t, false, func(kind string, scaler *obj) {
			ref := mapAt(scaler, "spec", "scaleTargetRef")
			if at[string](ref, "name") == idle.Deployment && c.OneOf(at[string](ref, "kind"), "", "Deployment") {
				c.Check(v.Err(409, "AUTOSCALER_ACTIVE", "%s/%s still targets idle Deployment/%s", kind, scaler.GetName(), idle.Deployment))
			}
		})
	})
	if apierrors.IsForbidden(serr) {
		c.Check(v.Err(403, "FORBIDDEN", "idleSlot requires listing autoscalers. Check the agentcd-environment-inspection RoleBinding"))
	}
	c.Check(serr)
	return dep, true
}
func (k *Kubernetes) InspectRollbackSlot(ctx context.Context, t v.Target, idle v.Slot, services []string) (replicas int, exists bool, err error) {
	defer c.Catch(&err)
	dep, ok := k.offlineDeployment(ctx, t, idle, services)
	if !ok {
		return 0, false, nil
	}
	return int(integer(dep, "spec", "replicas")), true, nil
}
func (k *Kubernetes) InspectIdleSlot(ctx context.Context, app v.Application, stable v.VersionRef, idle v.Slot) (replicas int, exists bool, err error) {
	defer c.Catch(&err)
	dep, ok := k.idleSlotDeployment(ctx, app, stable, idle)
	if !ok {
		return 0, false, nil
	}
	return int(integer(dep, "spec", "replicas")), true, nil
}
func (k *Kubernetes) ScaleIdleSlot(ctx context.Context, app v.Application, stable v.VersionRef, idle v.Slot, replicas int, marker string) (scaled bool, err error) {
	defer c.Catch(&err)
	c.Ensure(replicas >= 0 && replicas <= 10000, v.Err(422, "INVALID_ARGUMENT", "invalid idle slot replicas"))
	dep, ok := k.idleSlotDeployment(ctx, app, stable, idle)
	if !ok {
		return false, v.Err(409, "IDLE_SLOT_MISSING", "idle Deployment/%s disappeared before scale-down", idle.Deployment)
	}
	if integer(dep, "spec", "replicas") <= int64(replicas) {
		return false, nil
	}
	next := dep.DeepCopy()
	ensureMap(next.Object, "spec", true)["replicas"] = int64(replicas)
	if marker != "" {
		setMarker(next, marker)
	}
	_, uerr := k.client(app.Target, "Deployment").Update(ctx, next, metav1.UpdateOptions{})
	c.Check(uerr)
	return true, nil
}
func (k *workloadView) CheckStable(ctx context.Context, app v.Application, ref v.VersionRef) (err error) {
	defer c.Catch(&err)
	switch app.EffectiveWorkloadKind() {
	case v.WorkloadStatefulSet:
		k.checkStatefulStable(ctx, app, ref)
		return nil
	case v.WorkloadCustomResource:
		k.checkCRStable(ctx, app, ref)
		return nil
	case v.WorkloadDaemonSet:
		k.checkDaemonStable(ctx, app, ref)
		return nil
	}
	if ref.Adopted != nil {
		k.Kubernetes.checkOriginal(ctx, app, ref, nil)
		return nil
	}
	t := app.Target
	load := func(r v.Resource) *obj {
		o, gerr := k.get(ctx, t, r)
		c.Ensure(!apierrors.IsNotFound(gerr), drift(r, "stable resource disappeared"))
		c.Check(gerr)
		k.owned(ctx, t, r, o)
		return o
	}
	var legacyTargetName string
	var dep *obj
	for _, a := range workflow.StableActions(app, ref) {
		if a.Type == "traffic" {
			continue
		}
		o := load(a.Resource())
		if a.Type == "deploy" {
			dep = o
			legacyTargetName = containerPortName(o, app.Container, app.Port)
		}
		if cerr := c.Try(func() {
			want := desired(o, t, a, "", false, legacyTargetName)
			if app.Autoscaling != nil && a.Type == "deploy" {
				delete(want, "replicas")
				n := int(integer(o, "spec", "replicas"))
				c.Ensure(n >= app.MinReady && n <= app.Risk.MaxReplicas, drift(a.Resource(), "live capacity outside application limits"))
			}
			compare(o, a.Container, want)
		}); cerr != nil {
			if isFault(cerr, "ARTIFACT_MISMATCH", "AMBIGUOUS_VERSION") {
				c.Check(drift(a.Resource(), cerr.Error()))
			}
			c.Check(cerr)
		}
		if a.Type == "deploy" {
			c.Ensure(depReady(o), drift(a.Resource(), "stable Deployment is not ready"))
			c.Ensure(inheritedEnvFromDigest(container(o, app.Container, true), ref.ConfigMap, app.Secret) == ref.InheritedEnvFromDigest,
				drift(a.Resource(), "inherited configuration changed"))
		} else {
			ready, selected, _ := k.selectedPods(ctx, t, mapAt(o, "spec", "selector"), uid(dep))
			verifyRunningArtifact(ref, app.Container, dep, selected, nil)
			k.verifyTemplate(ctx, t, ref, app.Container, dep, selected, nil, nil)
			verifyRunningPin(ref, app.Container, dep, selected, nil, strictVersionPin(app, ref))
			k.verifyEndpoints(ctx, t, o, app.MinReady, ready, a.EffectivePorts(), nil)
		}
	}
	c.Ensure(ref.ConfigMap == "" || matchesConfig(load(res("ConfigMap", ref.ConfigMap)), ref.ConfigDigest), drift(res("ConfigMap", ref.ConfigMap), "stable configuration changed"))
	if scaler := app.Autoscaling; scaler != nil {
		o := load(scaler.Resource())
		validateScaler(t, *scaler, o, ref.Slot.Deployment, app.MinReady, app.Risk.MaxReplicas)
		k.checkScalerPeers(ctx, t, *scaler, o, app.Slots[0].Deployment, app.Slots[1].Deployment)
	}
	c.DoIf(app.Route != nil, func() { stableRoute(app, load(res("HTTPRoute", app.Route.Name))) })
	return nil
}
func stableRoute(app v.Application, route *obj) {
	rt := app.Route
	want := routePatch(nil, v.Action{Type: "traffic", Name: rt.Name, Port: app.PublicPort(), Host: rt.Host, Path: rt.Path, Traffic: &v.Traffic{Gateway: rt.Gateway, StableService: app.PrimaryService(), CandidateService: app.PreviewService, Percent: new(0)}}, true)
	c.Ensure(routeAccepted(route) && sameBaseline(values(route, "", want), want), drift(res("HTTPRoute", rt.Name), "expected an accepted route to the official Service"))
}
func (x *stableCheck) diff(bad bool, r v.Resource, o *obj, key string, want, got any, repairable, health bool) {
	if bad {
		x.Differences = append(x.Differences, v.Difference{Resource: r, UID: uid(o), Field: key, Expected: displayField(key, want), Actual: displayField(key, got), Fingerprint: v.Digest([]any{want, got}), Repairable: repairable, HealthOnly: health})
		c.SetIf(&x.Health, health, "Unhealthy")
		c.SetIf(&x.Status, !health, "Drifted")
	}
}
func displayField(field string, value any) string {
	if value == nil {
		return "absent"
	}
	switch field {
	case "envFrom":
		var names []string
		for _, raw := range c.As[[]any](value) {
			m := c.As[M](raw)
			c.AddIf(&names, m["configMapRef"] != nil, fmt.Sprint(at[M](m, "configMapRef")["name"]))
			c.AddIf(&names, m["configMapRef"] == nil && m["secretRef"] != nil, "[secret reference]")
		}
		value = c.Pick(len(names) == 0, "none", strings.Join(names, ","))
	case "selector":
		sel, ok := value.(M)
		c.SetIf(&value, ok && len(sel) == 2 && sel[appLabel] != nil && sel[trackLabel] != nil, any(fmt.Sprintf("%v/%v", sel[appLabel], sel[trackLabel])))
	case "rules":
		var refs []string
		for _, raw := range c.As[[]any](value) {
			for _, b := range at[[]any](c.As[M](raw), "backendRefs") {
				ref := c.As[M](b)
				refs = append(refs, fmt.Sprintf("%v:%v weight=%v", ref["name"], ref["port"], ref["weight"]))
			}
		}
		value = c.Pick(len(refs) > 0, any(strings.Join(refs, ",")), value)
	}
	switch value.(type) {
	case string, int, int32, int64, bool:
		if text := fmt.Sprint(value); len(text) <= 384 {
			return text
		}
	}
	return "sha256:" + v.Digest(value)
}
func unprefixedConfig(ct M) (name string) {
	for _, raw := range at[[]any](ct, "envFrom") {
		if e := c.As[M](raw); (e["prefix"] == nil || e["prefix"] == "") && e["configMapRef"] != nil {
			if name != "" {
				return "[multiple]"
			}
			name = at[string](at[M](e, "configMapRef"), "name")
		}
	}
	return name
}
func unprefixedSecret(ct M) (name string) {
	for _, raw := range at[[]any](ct, "envFrom") {
		if e := c.As[M](raw); (e["prefix"] == nil || e["prefix"] == "") && e["secretRef"] != nil {
			if name != "" {
				return "[multiple]"
			}
			name = at[string](at[M](e, "secretRef"), "name")
		}
	}
	return name
}
func (x *stableCheck) runningPods(dep *obj, ready map[string]string, pods []obj) {
	type rev struct {
		image, config string
		unverified    bool
	}
	counts, mismatched, stale, app, ref := map[rev]v.PodVersion{}, 0, 0, x.app, x.ref
	main := container(dep, app.Container, false)
	for i := range pods {
		if p := &pods[i]; !del(p) {
			ct := podContainer(p, app.Container, "spec", "containers")
			g := rev{at[string](ct, "image"), x.artifactConfig(ct), !v.JSONEqual(ct["envFrom"], main["envFrom"])}
			mismatched += c.Pick(g.image != ref.Image || g.config != ref.ConfigMap || g.unverified, 1, 0)
			pv := counts[g]
			pv.Unverified = g.unverified
			_, isReady := ready[uid(p)]
			if isReady && !verifyPodRuntimeImage(p, app.Container, g.image) {
				stale++
				isReady = false
			}
			pv.Image, pv.ConfigMap, pv.Replicas, pv.Ready = displayField("image", g.image), g.config, pv.Replicas+1, pv.Ready+c.Pick(isReady, 1, 0)
			counts[g] = pv
		}
	}
	x.Running = slices.SortedFunc(maps.Values(counts), func(a, b v.PodVersion) int {
		return cmp.Or(strings.Compare(a.Image, b.Image), strings.Compare(a.ConfigMap, b.ConfigMap), cmp.Compare(c.Pick(a.Unverified, 1, 0), c.Pick(b.Unverified, 1, 0)))
	})
	if len(x.Running) > 8 {
		others := v.PodVersion{Image: "[other revisions]"}
		c.Each(x.Running[7:], func(r v.PodVersion) { others.Replicas, others.Ready = others.Replicas+r.Replicas, others.Ready+r.Ready })
		x.Running = append(x.Running[:7], others)
	}
	c.DoIf(mismatched > 0, func() {
		x.diff(true, res("Deployment", ref.Slot.Deployment), x.dep, "runningPodMismatch", 0, mismatched, false, !x.ready || x.ObservedImage != ref.Image || x.ObservedConfig != ref.ConfigMap)
		x.Health, x.ready = "Unhealthy", false
	})
	if stale > 0 {
		x.diff(true, res("Deployment", ref.Slot.Deployment), x.dep, "runningPodRuntime", 0, stale, false, false)
		x.Health, x.ready, x.ObservedVersion = "Unhealthy", false, ""
	}
}

// Shared references are not versioned artifacts. Older adoptions retain a
// fingerprint of the entire original Deployment in lieu of a separate digest.
func (x *stableCheck) artifactConfig(ct M) string {
	if x.ref.ConfigMap == "" && (x.ref.Adopted != nil || inheritedEnvFromDigest(ct, "", x.app.Secret) == x.ref.InheritedEnvFromDigest) {
		return ""
	}
	return unprefixedConfig(ct)
}
func (k *Kubernetes) ObserveStable(ctx context.Context, app v.Application, ref v.VersionRef) (out v.Inspection, err error) {
	defer c.Catch(&err)
	return k.observeStable(ctx, app, ref).Inspection, nil
}
func (k *Kubernetes) observeStable(ctx context.Context, app v.Application, ref v.VersionRef) stableCheck {
	switch app.EffectiveWorkloadKind() {
	case v.WorkloadStatefulSet:
		return k.observeStatefulStable(ctx, app, ref)
	case v.WorkloadCustomResource:
		return k.observeCRStable(ctx, app, ref)
	case v.WorkloadDaemonSet:
		return k.observeDaemonStable(ctx, app, ref)
	}
	x := stableCheck{k: k, app: app, ref: ref, Inspection: v.Inspection{Status: "Healthy", Health: "Healthy", Differences: []v.Difference{}}, gateway: true}
	if scaler := app.Autoscaling; scaler != nil {
		if o := x.load(ctx, scaler.Resource()); o != nil {
			err := c.Try(func() {
				validateScaler(app.Target, *scaler, o, ref.Slot.Deployment, app.MinReady, app.Risk.MaxReplicas)
				k.checkScalerPeers(ctx, app.Target, *scaler, o, app.Slots[0].Deployment, app.Slots[1].Deployment)
			})
			c.Ensure(err == nil || isFault(err), err)
			if err != nil {
				x.diff(true, scaler.Resource(), o, "autoscaling", ref.Slot.Deployment, err.Error(), false, false)
			}
		}
	}
	adoptedChecked, adoptedErr := false, error(nil)
	allServing, seenService, podsReported := true, false, false
	for _, a := range workflow.StableActions(app, ref) {
		r, o := a.Resource(), x.load(ctx, a.Resource())
		if o == nil {
			if a.Type == "service" {
				allServing = false
			}
			continue
		}
		switch a.Type {
		case "deploy":
			replicas := int(integer(o, "spec", "replicas"))
			x.dep, x.ready, x.ObservedReplicas = o, depReady(o) && replicas >= app.MinReady, &replicas
			if ct := container(o, a.Container, false); ct != nil {
				img, cfg := at[string](ct, "image"), x.artifactConfig(ct)
				x.ObservedImage, x.ObservedConfig = c.Pick(len(img) > 384, displayField("image", img), img), cfg
				extra := ref.Adopted == nil && inheritedEnvFromDigest(ct, ref.ConfigMap, app.Secret) != ref.InheritedEnvFromDigest
				x.ObservedVersion = c.Pick(!extra && x.ObservedImage == ref.Image && cfg == ref.ConfigMap, ref.Version, "")
				x.diff(extra, r, o, "extraConfiguration", "confirmed references", "changed references", false, false)
			}
			x.diff(!x.ready, r, o, "readiness", "ready", "not ready", false, true)
			x.diff(field(o, "spec", "paused") == true, r, o, "paused", false, true, false, false)
		case "service":
			seenService = true
			if ref.Adopted != nil {
				if !adoptedChecked {
					adoptedChecked = true
					adoptedErr = c.Try(func() { x.k.checkOriginal(ctx, app, ref, &x) })
					c.Ensure(adoptedErr == nil || isFault(adoptedErr) || apierrors.IsNotFound(adoptedErr), adoptedErr)
				}
				allServing = allServing && adoptedErr == nil
				x.diff(adoptedErr != nil, r, o, "adoptedReadiness", "confirmed", "unverified", false, true)
				continue
			}
			x.diff(!isSupportedService(o, true), r, o, "routing", "ready ClusterIP or LoadBalancer", "unsupported service", false, false)
		case "traffic":
			x.diff(!routeAccepted(o), r, o, "accepted", true, false, false, true)
			if app.Route != nil {
				if err := x.k.GatewayStatus(ctx, app.Target, app.Route.Gateway); err != nil {
					c.Ensure(isFault(err), err)
					x.gateway = false
					x.diff(true, res("Gateway", app.Route.Gateway), nil, "programmed", true, false, false, true)
				}
			}
		}
		var want, got v.Patch
		if c.Try(func() {
			want = desired(o, app.Target, a, "", a.Type == "traffic", containerPortName(x.dep, app.Container, app.Port))
			if app.Autoscaling != nil && a.Type == "deploy" {
				delete(want, "replicas")
				x.diff(*x.ObservedReplicas > app.Risk.MaxReplicas, r, o, "maxReplicas", app.Risk.MaxReplicas, *x.ObservedReplicas, false, false)
			}
			c.DoIf(ref.Adopted != nil && a.Type == "deploy", func() { delete(want, "track") }, func() { delete(want, "application") })
			got = values(o, a.Container, want)
		}) != nil {
			x.diff(true, r, o, "definition", "stable fields", "unsupported structure", false, false)
			if a.Type == "deploy" && hasVersionPin(&ref) {
				x.ObservedVersion = ""
			}
			if a.Type == "service" {
				allServing = false
			}
			continue
		} else if a.Type == "traffic" && sameBaseline(got, want) {
			continue
		}
		changed := v.Patch{}
		for _, key := range differentFields(want, got) {
			x.diff(true, r, o, key, want[key], got[key], ref.Adopted == nil && !c.OneOf(key, "hostnames", "parentRefs", "application") && (key != "rules" || dedicatedRoute(o, a)), false)
			changed[key] = want[key]
			if key == "versionPin" || key == "initVersionPin" {
				x.ObservedVersion = ""
			}
		}
		if want["versionPin"] != nil && want["initVersionPin"] != nil && (changed["versionPin"] != nil || changed["initVersionPin"] != nil) {
			changed["versionPin"], changed["initVersionPin"] = want["versionPin"], want["initVersionPin"]
		}
		c.AddIf(&x.changes, len(changed) > 0, correction{o, a, changed})
		if a.Type == "service" {
			svcOK := false
			if x.dep != nil {
				serr := c.Try(func() {
					pods, live, _ := x.k.selectedPods(ctx, app.Target, c.As[M](want["selector"]), uid(x.dep))
					if !podsReported {
						podsReported = true
						x.runningPods(x.dep, pods, live)
					}
					x.k.verifyTemplate(ctx, app.Target, ref, app.Container, x.dep, live, &x, nil)
					verifyRunningPin(ref, app.Container, x.dep, live, &x, strictVersionPin(app, ref))
					c.DoIf(len(changed) == 0, func() { x.k.verifyEndpoints(ctx, app.Target, o, app.MinReady, pods, a.EffectivePorts(), nil) })
				})
				c.Ensure(serr == nil || isFault(serr), serr)
				x.diff(isFault(serr, "FOREIGN_BACKEND"), r, o, "backendOwnership", "stable deployment", "unverified owners or ports", false, false)
				svcOK = serr == nil && len(changed) == 0
			}
			allServing = allServing && svcOK
			x.diff(!svcOK, r, o, "endpoints", "ready stable backends", "unverified", false, true)
		}
	}
	x.serving = seenService && allServing
	// A matching reference in the template cannot establish the ConfigMap's
	// identity. Invalidate the inferred version if the live check fails.
	x.observeConfig(ctx)
	x.Status = c.Pick(x.Status == "Healthy", x.Health, x.Status)
	return x
}
func (x *stableCheck) observeConfig(ctx context.Context) {
	if x.ref.ConfigMap == "" {
		return
	}
	before := len(x.Differences)
	r := res("ConfigMap", x.ref.ConfigMap)
	if cfg := x.load(ctx, r); cfg != nil {
		x.diff(cfg.Object["immutable"] != true, r, cfg, "immutable", true, false, false, false)
		d := v.Digest(c.Pick[any](cfg.Object["binaryData"] != nil, []any{cfg.Object["data"], cfg.Object["binaryData"]}, cfg.Object["data"]))
		x.diff(d != x.ref.ConfigDigest, r, cfg, "configDigest", x.ref.ConfigDigest, d, false, false)
	}
	if len(x.Differences) != before {
		x.ObservedVersion = ""
	}
}

func (x *stableCheck) load(ctx context.Context, r v.Resource) *obj {
	t, live := x.app.Target, x.k.getOpt(ctx, x.app.Target, r)
	if live == nil {
		x.diff(true, r, nil, "presence", "present", "missing", false, false)
		x.Health = "Unhealthy"
		return nil
	} else if err := c.Try(func() { x.k.owned(ctx, t, r, live) }); err != nil {
		c.Ensure(isFault(err, "RESOURCE_DRIFT"), err)
		x.diff(true, r, live, "ownership", "bound UID", "missing or replaced", false, false)
		x.Health = "Unhealthy"
		return nil
	}
	x.diff(!unowned(live, t.App), r, live, "ownership", "managed", "foreign controller or label", false, false)
	if x.ref.Adopted != nil {
		cur := managedBaseline(r, live, x.app.Autoscaling)
		x.diff(!slices.Contains(x.ref.Adopted.Resources, cur), r, live, "adoptedFingerprint", "confirmed baseline", cur.Digest, false, false)
	}
	return live
}
func (k *Kubernetes) RepairStable(ctx context.Context, app v.Application, ref v.VersionRef, preview v.Inspection, marker string, beforeWrite func() error) (out *v.Inspection, err error) {
	defer c.Catch(&err)
	x := k.observeStable(ctx, app, ref)
	c.Each(x.Differences, func(diff v.Difference) {
		c.Ensure(diff.HealthOnly || diff.Repairable && slices.Contains(preview.Differences, diff), v.Err(409, "PREVIEW_STALE", "drift changed during repair"))
	})
	if len(x.changes) == 0 {
		c.DoIf(x.Status == "Healthy", func() { c.Check(k.CheckStable(ctx, app, ref)) })
		return c.Pick(x.Status == "Healthy", &x.Inspection, nil), nil
	}
	ch := x.changes[0]
	if ch.action.Type == "service" {
		targetPods := c.Must(k.podsForSelector(ctx, app.Target, M{appLabel: app.Target.App, trackLabel: ref.Slot.Track}, uid(x.dep)))
		if !x.ready || len(targetPods) < app.MinReady || isLocalTraffic(ch.live) && len(podNodes(targetPods)) < 1 {
			return nil, nil
		}
	} else if ch.action.Type != "deploy" && !x.ready || ch.action.Type == "traffic" && (!x.serving || !x.gateway) {
		return nil, nil
	}
	c.Ensure(marker != "" && token(ch.live) != marker, v.Err(409, "REPAIR_CONFLICT", "the resource drifted again after a repair attempt"))
	o := ch.live.DeepCopy()
	apply(o, ch.action.Container, ch.patch)
	c.Ensure(o.GetResourceVersion() != "" && o.GetUID() != "", drift(ch.action.Resource(), "unversioned object"))
	c.Check(beforeWrite())
	setMarker(o, marker)
	if _, uerr := k.client(app.Target, ch.action.Resource().Kind).Update(ctx, o, metav1.UpdateOptions{FieldManager: "agentcd"}); uerr != nil && definitive(uerr) && !apierrors.IsConflict(uerr) {
		return nil, v.Err(409, "REPAIR_REJECTED", "Kubernetes rejected the stable correction")
	}
	return nil, nil
}
func (k *Kubernetes) Preview(ctx context.Context, p *v.Preview) (err error) {
	defer c.Catch(&err)
	x, services := projection{k, p, map[v.Resource]*obj{}, map[v.Resource]v.BindingState{}, map[v.Resource]bool{}, nil}, map[string]bool{}
	c.Check(store.Walk(ctx, k.DB, store.Bindings, func(row store.Record) error {
		b, s := v.Binding{}, v.BindingState{}
		if err := row.Decode(&b, &s); err != nil || row.Name != b.Resource.BindingName(p.Target.Namespace) {
			return err
		} else if b.Target != p.Target {
			x.conflicts[b.Resource] = true
		} else {
			x.bindings[b.Resource] = s
			c.PutIf(services, b.Resource.Kind == "Service" && s.UID != "", b.Resource.Name, true)
		}
		return nil
	}))
	planPorts := planServicePorts(p.Plan)
	if g := p.Plan.Protect; g != nil {
		for _, svcName := range g.AllServices() {
			services[svcName] = true
			x.try("", func() {
				svc := x.load(ctx, res("Service", svcName))
				c.Ensure(svc != nil, v.Err(409, "MISSING_BASELINE", "protected Service %s must already exist", svcName))
				k.readyService(ctx, p.Target, svc, g.MinReady, planPorts[svcName], nil)
			})
		}
	}
	x.services = slices.Sorted(maps.Keys(services))
	for i, s := range p.Plan.Steps {
		x.try(s.ID, func() { x.step(ctx, s, &p.Impacts[i]) })
	}
	return nil
}
func (x *projection) try(id string, fn func()) {
	err := c.Try(fn)
	f, isV := errors.AsType[*v.Error](err)
	switch {
	case err == nil:
	case isV && f.Status < 500:
		x.report.Add(id, "block", f.Code, f.Message)
	case apierrors.IsNotFound(err):
		x.report.Add(id, "block", "NOT_FOUND", "resource not found")
	case apierrors.IsForbidden(err):
		x.report.Add(id, "block", "FORBIDDEN", "Kubernetes denied access to the referenced resource")
	default:
		c.Check(err)
	}
}
func (x *projection) load(ctx context.Context, r v.Resource) *obj {
	if o, ok := x.live[r]; ok {
		return o
	}
	c.Ensure(!x.conflicts[r], v.Err(409, "OWNERSHIP_CONFLICT", "%s is bound to another application", r))
	o := x.k.getOpt(ctx, x.report.Target, r)
	c.Ensure(!(x.bindings[r].UID != "" && uid(o) != x.bindings[r].UID || o != nil && x.bindings[r].RetiredUID != ""), drift(r, "resource was removed or replaced"))
	var scaler *v.Autoscaling
	if x.report.Release != nil {
		scaler = x.report.Release.Autoscaling
	}
	c.DoIf(r.Kind == "Service" && x.report.Plan.Protect.Contains(r.Name) || slices.ContainsFunc(x.report.Plan.Steps, func(s v.Step) bool { return referencesObject(s.Action, r) }), func() {
		x.report.Baselines = append(x.report.Baselines, managedBaseline(r, o, scaler))
	})
	x.live[r] = o
	return o
}
func sameBaseline(got, want v.Patch) bool {
	if v.JSONEqual(got, want) {
		return true
	}
	m := canonical(got).(M)
	if ref := one(one(m, "rules", false), "backendRefs", false); ref != nil && valueInt(ref["weight"]) >= 1 {
		ref["weight"] = int64(100)
		return v.JSONEqual(m, want)
	}
	return false
}
func (x *projection) step(ctx context.Context, s v.Step, im *v.Impact) {
	a, r, p := s.Action, s.Action.Resource(), x.report
	if r.Kind == "" {
		return
	}
	if a.Type == "bundleApply" {
		im.Effect, im.Recovery = "ssa", "reverseBundleApply"
		return
	}
	if a.Type == "crPatch" || a.Type == "crReady" {
		gvk := c.Must(parseCRGVK(a.APIVersion, a.ResourceKind))
		c.Ensure(!x.conflicts[r], v.Err(409, v.CodeOwnershipConflict, "%s is bound to another application", r))
		o, ok := x.live[r]
		if !ok {
			var gerr error
			o, gerr = x.k.getGVK(ctx, gvk, p.Target.Namespace, a.Name)
			c.Ensure(!apierrors.IsNotFound(gerr), v.Err(404, "NOT_FOUND", "%s is not present at this step", r))
			c.Check(gerr)
			c.Ensure(!(x.bindings[r].UID != "" && uid(o) != x.bindings[r].UID || o != nil && x.bindings[r].RetiredUID != ""), drift(r, "resource was removed or replaced"))
			p.Baselines = append(p.Baselines, baseline(r, o))
			x.live[r] = o
		}
		if a.Type == "crReady" {
			c.Ensure(o != nil, v.Err(404, "NOT_FOUND", "%s is not present at this step", r))
			im.UID = uid(o)
			return
		}
		c.Ensure(o != nil && !del(o), drift(r, "CustomResource missing or deleting"))
		c.Ensure(o.GetLabels()[appLabel] == "" || o.GetLabels()[appLabel] == p.Target.App, v.Err(409, v.CodeOwnershipConflict, "%s is labelled for a different app", r))
		allowedPaths := allowedCRWritePaths(a.ManagedFields)
		primary := a.ManagedFields.PrimaryPath()
		after := v.Patch{primary: a.Image}
		before := v.Patch{primary: readCRPath(o, primary)}
		mapPathSet := map[string]bool{}
		if a.ManagedFields.ConfigPath != "" && len(a.Data) > 0 {
			mapPathSet[a.ManagedFields.ConfigPath] = true
			after[a.ManagedFields.ConfigPath] = canonical(a.Data)
			liveCfg := c.As[M](readCRPath(o, a.ManagedFields.ConfigPath))
			beforeCfg := make(M, len(a.Data))
			for key := range a.Data {
				if liveCfg != nil {
					beforeCfg[key] = liveCfg[key]
				} else {
					beforeCfg[key] = nil
				}
			}
			before[a.ManagedFields.ConfigPath] = beforeCfg
		}
		if len(a.Fields) > 0 {
			ruleTypes := make(map[string]string, len(a.ManagedFields.Fields))
			for _, rf := range a.ManagedFields.Fields {
				ruleTypes[rf.Path] = cmp.Or(rf.Type, "scalar")
			}
			for path, rawVal := range a.Fields {
				typ, ok := ruleTypes[path]
				c.Ensure(ok, v.Err(403, v.CodeUnsupportedResource, "field path %q is not in whitelisted managedFields.fields", path))
				val := canonical(rawVal)
				if typ == "map" {
					mval, isMap := val.(M)
					c.Ensure(isMap && len(mval) > 0, v.Err(422, "INVALID_ACTION", "CustomResource map field %q requires a non-empty object", path))
					mapPathSet[path] = true
					after[path] = mval
					liveMap := c.As[M](readCRPath(o, path))
					beforeMap := make(M, len(mval))
					for key := range mval {
						if liveMap != nil {
							beforeMap[key] = liveMap[key]
						} else {
							beforeMap[key] = nil
						}
					}
					before[path] = beforeMap
				} else {
					after[path] = val
					before[path] = readCRPath(o, path)
				}
			}
		}
		im.Effect, im.Recovery, im.Before, im.After, im.UID = "ssa", "restoreFields", before, after, uid(o)
		next := o.DeepCopy()
		for path, val := range after {
			if mapPathSet[path] {
				if mval := c.As[M](val); mval != nil {
					merged := maps.Clone(c.As[M](readCRPath(next, path)))
					if merged == nil {
						merged = make(M, len(mval))
					}
					maps.Copy(merged, mval)
					setNestedWritePath(next.Object, allowedPaths[path], merged)
					continue
				}
			}
			setNestedWritePath(next.Object, allowedPaths[path], val)
		}
		setMarker(next, "<preview>")
		x.live[r] = next
		return
	}
	if a.Type == "daemonWave" {
		o := x.load(ctx, r)
		c.Ensure(o != nil && !del(o), v.Err(404, "NOT_FOUND", "%s is not present at this step", r))
		c.Ensure(daemonStrategyType(o) == "OnDelete", v.Err(409, v.CodeUnsupportedResource, "DaemonSet updateStrategy.type must be OnDelete before wave rollout"))
		im.Effect, im.Recovery, im.UID = "wave", "restoreTemplateAndWaves", uid(o)
		return
	}
	c.DoIf(a.ConfigMap != "", func() {
		cfg := x.load(ctx, res("ConfigMap", a.ConfigMap))
		c.Ensure(cfg != nil, v.Err(409, "MISSING_CONFIG", "%s must exist before the workload references it", res("ConfigMap", a.ConfigMap)))
		im.ConfigDigest = v.Digest(cfg.Object["data"])
	})
	c.DoIf(a.Traffic != nil, func() { x.load(ctx, res("Gateway", a.Traffic.Gateway)) }, func() { c.Check(x.k.GatewayStatus(ctx, p.Target, a.Traffic.Gateway)) })
	o := x.load(ctx, r)
	if a.Type == v.RetargetAutoscaler && p.Release != nil && p.Release.Autoscaling != nil {
		c.Ensure(o != nil, drift(r, "autoscaler must already exist"))
		x.k.checkScalerPeers(ctx, p.Target, *p.Release.Autoscaling, o, scalerBefore(p.Release), p.Release.Candidate.Slot.Deployment)
	}
	c.DoIf(p.Release != nil && !a.ReadOnly() && o != nil && token(o) != "<preview>" && (a.Type != v.RetargetAutoscaler || p.Release.Stable != nil), func() { x.k.owned(ctx, p.Target, r, o) })
	if a.ReadOnly() {
		c.Ensure(o != nil, v.Err(404, "NOT_FOUND", "%s is not present at this step", r))
		im.UID = uid(o)
		return
	}
	task, live, missing := &Task{Target: p.Target, Release: p.Release, Protect: p.Plan.Protect, Action: a, Op: v.Operation{ID: "<operation-id>"}}, o, o == nil
	if a.Type == "statefulPatch" && p.Release != nil && !missing {
		x.k.pinStatefulPVCs(ctx, p, o)
	}
	c.DoIf(missing, func() { o = x.k.newObject(ctx, task) })
	if missing && a.Type == "deploy" && p.Release != nil && p.Release.Stable != nil && p.Release.Stable.Adopted != nil && p.Release.Stable.InheritedEnvFromDigest == "" {
		// newObject proved the original Deployment fingerprint before cloning.
		p.Release.Candidate.InheritedEnvFromDigest = inheritedEnvFromDigest(container(o, a.Container, true), a.ConfigMap, a.Secret)
	}
	x.k.reviewArtifactPod(ctx, task, o)
	x.k.verifyDeploymentTemplate(ctx, task, o)
	if !missing && p.Release != nil && a.Type == "service" && a.Port != 0 {
		if i := workflow.Index(p.Plan, "candidate"); i >= 0 {
			candidate := p.Plan.Steps[i].Action
			task.legacyTargetName = containerPortName(x.live[candidate.Resource()], candidate.Container, cmp.Or(a.TargetPort, a.Port))
		}
	}
	ch := propose(task, r, o, missing)
	im.Effect, im.Recovery, im.Before, im.After, im.UID = c.Pick(ch.Created, "create", "update"), c.Pick(ch.Created, c.Pick(r.Kind == "ConfigMap", "retained", "removeIfUnchanged"), "restoreFields"), ch.Before, ch.After, ch.UID
	switch r.Kind {
	case "Deployment":
		for _, name := range x.services {
			svc := x.load(ctx, res("Service", name))
			if svc == nil || len(mapAt(svc, "spec", "selector")) == 0 {
				continue
			}
			sel := mapAt(svc, "spec", "selector")
			adoptedUID := originalDeploymentUID(x.bindings[res("Service", name)], uid(svc), sel)
			prot, managedSel := p.Plan.Protect.Contains(name), sel[appLabel] == p.Target.App && sel[trackLabel] != nil
			serving, joining := live != nil && (adoptedUID != "" && uid(live) == adoptedUID || matchesSelector(sel, mapAt(live, "spec", "template", "metadata", "labels"))), managedSel && im.After["track"] == sel[trackLabel]
			if !managedSel && adoptedUID == "" && !prot || !serving && !joining {
				continue
			}
			im.AffectedServices = append(im.AffectedServices, name)
			minReady, sev := c.Pick(prot, c.Deref(p.Plan.Protect).MinReady, 1), c.Pick(prot, "block", "warning")
			if live != nil && threatens(sel, live, im.After, minReady, adoptedUID) {
				p.Add(s.ID, sev, "AVAILABILITY_RISK", fmt.Sprintf("%s may lose its serving backends before Service/%s switches. Keep the serving Deployment and create a separate candidate", im.Resource, name))
			} else if joining && prot && a.Type == "deploy" {
				p.Add(s.ID, sev, "TRACK_ALREADY_LIVE", "candidate track already receives requests from "+name)
			} else if serving && a.Type != "scale" {
				p.Add(s.ID, "warning", "LIVE_ROLLOUT", "the workload currently serves "+name+". Verify continuous traffic during replacement")
			}
		}
	case "Service":
		im.AffectedServices = []string{r.Name}
		if !ch.Created && live != nil && isLocalTraffic(live) {
			var nodes []string
			_ = c.Try(func() {
				nodes = slices.Sorted(maps.Keys(podNodes(x.k.servicePods(ctx, p.Target, r, uid(live), mapAt(live, "spec", "selector")))))
			})
			p.Add(s.ID, "info", "LOCAL_TRAFFIC_POLICY", fmt.Sprintf("Service/%s uses externalTrafficPolicy: Local (healthCheckNodePort=%d, servingNodes=%v); ensure drainSeconds covers load balancer health-check convergence", r.Name, integer(live, "spec", "healthCheckNodePort"), nodes))
		}
		c.DoIf(!slices.Contains(x.services, r.Name), func() { x.services = append(x.services, r.Name) }, func() { slices.Sort(x.services) })
	case "Ingress":
		im.AffectedServices = []string{a.Service}
		old := c.As[string](ch.Before["service"])
		c.AddIf(&im.AffectedServices, old != "" && old != a.Service, old)
		c.DoIf(ch.Before != nil && (a.Host != ch.Before["host"] || a.Path != ch.Before["path"]), func() {
			p.Add(s.ID, "warning", "ENTRYPOINT_CHANGED", "existing clients may lose access to the previous host or path")
		})
	case "HTTPRoute":
		tr := a.Traffic
		im.AffectedServices = []string{tr.StableService, tr.CandidateService}
		if p.Plan.Protect != nil {
			c.Ensure(!ch.Created, v.Err(409, "MISSING_BASELINE", "establish the stable HTTPRoute before a protected canary"))
			if token(live) != "<preview>" {
				base, initAct := *tr, a
				base.Header, base.Percent, initAct.Traffic = nil, new(0), &base
				c.Ensure(routeAccepted(live) && sameBaseline(ch.Before, routePatch(nil, initAct, true)), v.Err(409, "UNSAFE_BASELINE", "expected an accepted stable-only HTTPRoute"))
			}
		}
		for _, name := range im.AffectedServices {
			if name != tr.CandidateService || *tr.Percent != 0 || tr.Header != nil {
				svc := x.load(ctx, res("Service", name))
				c.Ensure(svc != nil, v.Err(409, "MISSING_BACKEND", "Service %s must exist before switching", name))
				x.k.serviceBackend(ctx, svc, p.Target, a.Port)
			}
		}
	}
	c.DoIf(!ch.Created, func() { o = o.DeepCopy() })
	apply(o, ch.Container, ch.After)
	setMarker(o, "<preview>")
	x.live[r] = o
}
