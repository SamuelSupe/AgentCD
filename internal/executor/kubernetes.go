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
	"reflect"
	"slices"
	"strings"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/policy"
	"agentcd/internal/store"
	"agentcd/internal/workflow"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	kjson "sigs.k8s.io/json"
)

const opAnnotation, appLabel, trackLabel, instanceLabel, restartAnnotation, gatewayGroup = "agentcd.io/operation", "agentcd.io/app", "agentcd.io/track", "agentcd.io/workload", "agentcd.io/restarted-by", "gateway.networking.k8s.io"

type (
	obj  = unstructured.Unstructured
	M    = map[string]any
	Task struct {
		Release          *v.ReleaseRecord
		Baselines        []v.Baseline
		Target           v.Target
		Actor            string
		Action           v.Action
		Undo, DrainRoute *v.Change
		Expected         *v.Run
		Protect          *v.Availability
		Grant            policy.Grant
		Op               v.Operation
		ProbeOnly        bool
		Checkpoint       func(v.Operation) (bool, error)
		discard          func(context.Context) error
	}
	BoundResource struct {
		v.Binding
		UID string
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
		Client dynamic.Interface
		DB     store.Store
		JobTTL int
	}
	failErr    struct{ err error }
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
		target  v.Target
		objects map[v.Resource]observedObject
		live    M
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

var resources = map[string]schema.GroupVersionResource{"Deployment": {Group: "apps", Version: "v1", Resource: "deployments"}, "ConfigMap": {Version: "v1", Resource: "configmaps"}, "Service": {Version: "v1", Resource: "services"}, "HTTPRoute": {Group: gatewayGroup, Version: "v1", Resource: "httproutes"}, "Gateway": {Group: gatewayGroup, Version: "v1", Resource: "gateways"}, "Ingress": {Group: "networking.k8s.io", Version: "v1", Resource: "ingresses"}, "Job": {Group: "batch", Version: "v1", Resource: "jobs"}, "Pod": {Version: "v1", Resource: "pods"}, "ReplicaSet": {Group: "apps", Version: "v1", Resource: "replicasets"}, "EndpointSlice": {Group: "discovery.k8s.io", Version: "v1", Resource: "endpointslices"}}

func (t *Task) Abandon(ctx context.Context) {
	if t.discard != nil {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if t.discard(cleanup) != nil {
			slog.Warn("unused resource claim retained", "operation", t.Op.ID)
		}
		t.discard = nil
	}
}
func catch(err *error) {
	if r := recover(); r != nil {
		if f, ok := r.(failErr); ok {
			*err = f.err
		} else {
			panic(r)
		}
	}
}
func tryErr(fn func()) (err error) {
	defer catch(&err)
	fn()
	return nil
}
func must[T any](x T, err error) T {
	if err != nil {
		panic(failErr{err})
	}
	return x
}
func check(err error) { must(0, err) }
func ensure(ok bool, err error) {
	if !ok {
		panic(failErr{err})
	}
}
func ensureUnk(ok bool, m string) {
	if !ok {
		panic(unknownErr(m))
	}
}
func pick[T any](c bool, a, b T) T {
	if c {
		return a
	}
	return b
}
func putIf[K comparable, V any](m map[K]V, c bool, k K, v V) {
	if c {
		m[k] = v
	}
}
func as[T any](x any) (z T) {
	z, _ = x.(T)
	return z
}
func at[T any](m M, k string) T        { return as[T](m[k]) }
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
	var f *v.Error
	return errors.As(err, &f) && (len(codes) == 0 || slices.Contains(codes, f.Code))
}
func Fail(op *v.Operation, err error) {
	var f *v.Error
	op.State, op.Code, op.Message, op.Retryable = v.Failed, "EXECUTOR_UNAVAILABLE", "executor unavailable", true
	switch {
	case errors.As(err, &f):
		op.Code, op.Message, op.Retryable = f.Code, f.Message, f.Retryable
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
			if dst != nil {
				*dst = *facts
			}
			check(ctx.Err())
		}
	}
}
func execTask(ctx context.Context, t *Task, fn func()) {
	defer func() {
		switch r := recover().(type) {
		case nil:
		case unknownErr:
			Unknown(&t.Op, string(r))
		case failErr:
			t.Abandon(ctx)
			Fail(&t.Op, r.err)
		default:
			panic(r)
		}
	}()
	fn()
}
func (k *Kubernetes) client(t v.Target, kind string) dynamic.ResourceInterface {
	return k.Client.Resource(resources[kind]).Namespace(t.Namespace)
}
func (k *Kubernetes) get(c context.Context, t v.Target, r v.Resource) (*obj, error) {
	return k.client(t, r.Kind).Get(c, r.Name, metav1.GetOptions{})
}
func (k *Kubernetes) mustGet(c context.Context, t v.Target, r v.Resource) *obj {
	return must(k.get(c, t, r))
}
func (k *Kubernetes) getOpt(c context.Context, t v.Target, r v.Resource) *obj {
	if o, err := k.get(c, t, r); !apierrors.IsNotFound(err) {
		return must(o, err)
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
func textAt(o *obj, path ...string) string { return as[string](field(o, path...)) }
func mapAt(o *obj, path ...string) M       { return as[M](field(o, path...)) }
func sliceAt(o *obj, path ...string) []any { return as[[]any](field(o, path...)) }
func setMarker(o *obj, id string) {
	a := o.GetAnnotations()
	if a == nil {
		a = map[string]string{}
	}
	a[opAnnotation] = id
	o.SetAnnotations(a)
}
func valueInt(x any) int {
	switch n := x.(type) {
	case float64:
		return pick(n >= 0 && n <= 1<<31-1 && float64(int32(n)) == n, int(n), 0)
	case json.Number:
		i, err := n.Int64()
		return pick(err == nil && i >= 0 && i <= 1<<31-1, int(i), 0)
	}
	if rv := reflect.ValueOf(x); rv.CanInt() {
		return pick(rv.Int() >= 0 && rv.Int() <= 1<<31-1, int(rv.Int()), 0)
	} else if rv.CanUint() {
		return pick(rv.Uint() <= 1<<31-1, int(rv.Uint()), 0)
	}
	return 0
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
		for k, val := range x {
			out[k] = canonical(val)
		}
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
	var err error
	if rec, err = k.DB.Get(ctx, store.Bindings, r.BindingName(t.Namespace)); errors.Is(err, store.NotFound) {
		return rec, s, false
	}
	check(err)
	check(rec.Decode(&b, &s))
	return rec, s, b.Target == t && b.Resource == r
}
func binding(ctx context.Context, db store.Store, t v.Target, c *v.Change, confirmed bool, proof *v.ConfigProof) (rec store.Record, state v.BindingState) {
	r, id := c.Resource, c.UID
	rec = must(store.Ensure(ctx, db, store.Bindings, r.BindingName(t.Namespace), v.Binding{Target: t, Resource: r}))
	check(rec.Decode(nil, &state))
	ensure((state.UID == "" || state.UID == id) && (state.RetiredUID == "" || id == "" || c.Created), v.Err(409, "UID_CHANGED", "%s was removed or replaced", r))
	if confirmed && id != "" && state.UID == "" {
		rec = must(db.Update(ctx, store.Bindings, rec, v.BindingState{UID: id, Config: proof}))
	}
	return rec, state
}
func (k *Kubernetes) Prepare(ctx context.Context, t *Task) (err error) {
	defer catch(&err)
	if a := t.Action; a.Type == "ready" || a.Type == "routeReady" {
		t.Op.ObservedUID = uid(k.mustGet(ctx, t.Target, a.Resource()))
	} else if a.Type == "job" {
		j := t.Grant.Job
		ensure(j != nil && j.Name == a.Template, v.Err(403, "FORBIDDEN", "missing Job template grant"))
		t.Op.Job = &v.JobStatus{Effect: policy.JobEffect(*j), Name: "ac-" + t.Op.ID, Image: j.Image, ScriptDigest: v.Hash(j.Script), Identity: j.ServiceAccount, Template: j.Name, Interpreter: j.Interpreter, Direct: j.Direct, RequireEvidence: t.Grant.RequireEvidence}
	} else if !a.ReadOnly() {
		r := a.Resource()
		if t.Undo != nil {
			r = t.Undo.Resource
		}
		ensure(r.Kind != "", v.Err(422, "INVALID_ACTION", "unknown resource"))
		o := k.getOpt(ctx, t.Target, r)
		missing := o == nil
		if missing {
			o = k.newObject(ctx, t)
		}
		t.Op.Change = propose(t, r, o, missing)
		k.checkRouting(ctx, t, t.Op.Change)
		if claim, state := binding(ctx, k.DB, t.Target, t.Op.Change, false, nil); state.UID == "" && state.RetiredUID == "" {
			t.discard = func(ctx context.Context) error { return k.DB.Delete(ctx, store.Bindings, claim) }
		}
	}
	return nil
}
func propose(t *Task, r v.Resource, o *obj, missing bool) *v.Change {
	a := t.Action
	c := &v.Change{Resource: r, Marker: t.Op.ID, Container: a.Container, Created: missing, Drain: pick(a.DrainSeconds > 0, &v.Drain{Seconds: a.DrainSeconds}, nil)}
	if missing {
		ensure(t.Undo == nil, drift(r, "object no longer exists"))
		ensure(slices.Contains([]string{"deploy", "config", "service", "ingress", "traffic"}, a.Type), apierrors.NewNotFound(resources[r.Kind].GroupResource(), r.Name))
	} else {
		c.UID, c.ResourceVersion = uid(o), o.GetResourceVersion()
		ensure(!del(o), drift(r, "deletion in progress"))
		ensure(o.GetLabels()[appLabel] == "" || o.GetLabels()[appLabel] == t.Target.App, v.Err(409, "OWNERSHIP_CONFLICT", "%s is labelled for a different app", r))
	}
	if old := t.Undo; old != nil {
		c.Container, c.Before, c.After = old.Container, old.After, old.Before
		ensure(old.UID == c.UID, drift(r, "UID changed"))
		compare(o, old.Container, old.After)
		if old.Created {
			c.After = nil
			ensure(r.Kind == "ConfigMap" || old.CreatedDigest != "" && objectDigest(o) == old.CreatedDigest, drift(r, "created object changed, refusing removal"))
			if r.Kind != "ConfigMap" {
				c.CreatedDigest, c.Remove = old.CreatedDigest, true
			}
		}
	} else {
		if a.Type == "image" || a.Type == "deploy" || a.Type == "configure" {
			c.Container = at[string](container(o, a.Container, true), "name")
		}
		if c.After = desired(o, t.Target, a, t.Op.ID, missing); !missing {
			c.Before = values(o, a.Container, c.After)
		}
	}
	ensure(v.Size(c) <= v.MaxSnapshot, v.Err(422, "SNAPSHOT_TOO_LARGE", "managed fields of %s exceed %d bytes", r, v.MaxSnapshot))
	return c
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
					ensure(t.Op.ObservedUID == "" || uid(o) == t.Op.ObservedUID, drift(r, "UID changed during readiness observation"))
					verifyExpected(o, r, t.Expected)
					result = deploymentFacts(o)
					if restore := t.Expected != nil && t.Expected.Restore != nil; restore || t.Action.Type == "ready" && v.Size(result) > v.MaxResult {
						delete(result, "containers")
						putIf(result, !restore, "containersOmitted", true)
					}
					return t.Action.Type != "ready" || result["ready"] == true
				})
				Succeed(&t.Op, result)
			case "endpoints":
				cur := k.mustGet(ctx, t.Target, r)
				svc, facts := cur, k.endpoints(ctx, t.Target, cur)
				if t.Action.MinReady > 0 {
					poll(ctx, 250*time.Millisecond, &t.Op.Result, &facts, func() bool {
						if cur == nil {
							cur = k.mustGet(ctx, t.Target, r)
							ensure(cur.GetUID() == svc.GetUID() && v.JSONEqual(field(cur, "spec", "selector"), field(svc, "spec", "selector")), drift(r, "Service changed during endpoint verification"))
							facts = k.endpoints(ctx, t.Target, cur)
						}
						rerr := tryErr(func() { k.readyService(ctx, t.Target, cur, t.Action.MinReady) })
						cur = nil
						ensure(rerr == nil || isFault(rerr, "BACKENDS_CONVERGING", "INSUFFICIENT_BACKENDS"), rerr)
						return rerr == nil
					})
				}
				Succeed(&t.Op, facts)
			default:
				Succeed(&t.Op, k.execWrite(ctx, t, recovering))
			}
		})
	}
}
func (k *Kubernetes) execWrite(ctx context.Context, t *Task, recovering bool) M {
	c := t.Op.Change
	ensureUnk(c != nil, "missing durable change record")
	if c.Remove {
		ensure(t.Undo != nil && t.Undo.Created && t.Undo.UID != "" && c.CreatedDigest != "" && t.Undo.UID == c.UID, drift(c.Resource, "no complete creation proof"))
		ctx, cancel := context.WithTimeout(ctx, 90*time.Second)
		defer cancel()
		if !recovering {
			o := k.mustGet(ctx, t.Target, c.Resource)
			ensure(uid(o) == c.UID && objectDigest(o) == c.CreatedDigest, drift(c.Resource, "UID or definition changed before removal"))
			k.checkRouting(ctx, t, c)
			u, rv, mode := o.GetUID(), o.GetResourceVersion(), metav1.DeletePropagationForeground
			derr := k.client(t.Target, c.Resource.Kind).Delete(ctx, c.Resource.Name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &u, ResourceVersion: &rv}, PropagationPolicy: &mode})
			ensure(derr == nil || !definitive(derr) || apierrors.IsNotFound(derr), derr)
		}
		if err := tryErr(func() {
			poll(ctx, 300*time.Millisecond, nil, nil, func() bool {
				if o, gerr := k.get(ctx, t.Target, c.Resource); apierrors.IsNotFound(gerr) {
					return true
				} else {
					ensureUnk(gerr == nil && uid(o) == c.UID && del(o) && !t.ProbeOnly, "unable to confirm termination of the created resource")
					return false
				}
			})
		}); err != nil {
			ensureUnk(!errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded), "object deletion is still pending")
			check(err)
		}
		ensureUnk(tryErr(func() {
			rec, state, ok := k.bindingOf(ctx, t.Target, c.Resource)
			ensure(ok && (state.UID == c.UID || state.RetiredUID == c.UID), errors.New(""))
			if state.UID == c.UID {
				must(k.DB.Update(ctx, store.Bindings, rec, v.BindingState{RetiredUID: c.UID}))
			}
		}) == nil, "resource absent, binding cannot be verified or updated")
		return M{"removed": true, "uid": c.UID, "resource": c.Resource.String()}
	} else if t.Undo != nil && t.Undo.Created {
		return M{"retained": true, "resource": c.Resource.String(), "uid": c.UID}
	}
	o, err, reconcile := (*obj)(nil), error(nil), recovering
	if !recovering {
		if c.Created {
			o = k.newObject(ctx, t)
		} else {
			o = k.mustGet(ctx, t.Target, c.Resource)
			ensure(uid(o) == c.UID && !del(o), drift(c.Resource, "UID changed or deletion in progress"))
			compare(o, c.Container, c.Before)
		}
		api, retryDep := k.client(t.Target, c.Resource.Kind), !c.Created && c.Resource.Kind == "Deployment"
		for tries := 1; ; tries++ {
			before := o
			if retryDep {
				o = before.DeepCopy()
			}
			apply(o, c.Container, c.After)
			k.checkRouting(ctx, t, c)
			if t.Expected != nil && slices.Contains([]string{"Ingress", "Service", "HTTPRoute"}, c.Resource.Kind) {
				if t.Expected.Restore != nil {
					check(k.Verify(ctx, t.Expected))
				} else {
					k.verifyReadiness(ctx, t.Expected)
				}
			}
			setMarker(o, t.Op.ID)
			if c.Created {
				o, err = api.Create(ctx, o, metav1.CreateOptions{FieldManager: "agentcd"})
			} else {
				o, err = api.Update(ctx, o, metav1.UpdateOptions{FieldManager: "agentcd"})
			}
			if !retryDep || !apierrors.IsConflict(err) || tries >= 3 {
				break
			} else if latest, rerr := k.get(ctx, t.Target, c.Resource); rerr != nil || del(latest) || latest.GetUID() != before.GetUID() || latest.GetResourceVersion() == before.GetResourceVersion() || latest.GetGeneration() != before.GetGeneration() || token(latest) != token(before) || objectDigest(latest) != objectDigest(before) {
				break
			} else {
				o = latest
			}
		}
		if err != nil {
			ensure(!definitive(err), err)
			reconcile = true
		} else if c.Created {
			c.CreatedDigest = objectDigest(o)
		}
	}
	t.discard = nil
	if reconcile {
		o, err = k.get(ctx, t.Target, c.Resource)
		ensureUnk(err == nil && c.Marker != "" && c.Marker == t.Op.ID && !del(o) && token(o) == c.Marker && (c.UID == "" || uid(o) == c.UID), "cannot verify the original write by operation marker and UID")
	}
	c.UID = uid(o)
	ensureUnk(token(o) == c.Marker && tryErr(func() { compare(o, c.Container, c.After) }) == nil, "the observed fields or operation marker differ after write")
	var proof *v.ConfigProof
	if t.Release != nil && c.Resource.Kind == "ConfigMap" && c.Created && c.CreatedDigest != "" && t.Release.Candidate.ConfigMap == c.Resource.Name && o.Object["immutable"] == true && token(o) != "" {
		proof = &v.ConfigProof{RunID: t.Release.Candidate.RunID, Marker: c.Marker, Digest: configProofDigest(o), Created: o.GetCreationTimestamp().Time}
	}
	ensureUnk(tryErr(func() { binding(ctx, k.DB, t.Target, c, true, proof) }) == nil, "write observed, resource binding not confirmed")
	out := M{"uid": c.UID, "resourceVersion": o.GetResourceVersion(), "generation": o.GetGeneration(), "resource": c.Resource.String()}
	if c.Resource.Kind == "HTTPRoute" && t.Action.Traffic != nil {
		out["requestedPercent"], out["gateway"], out["headerOverride"] = *t.Action.Traffic.Percent, t.Action.Traffic.Gateway, t.Action.Traffic.Header != nil
	} else if c.Resource.Kind == "Deployment" {
		out["replicas"], out["available"] = integer(o, "spec", "replicas"), integer(o, "status", "availableReplicas")
	}
	return out
}
func objectDigest(o *obj) string {
	a := o.GetAnnotations()
	delete(a, opAnnotation)
	delete(a, pick(o.GetKind() == "Deployment", "deployment.kubernetes.io/revision", opAnnotation))
	return v.Digest(M{"spec": o.Object["spec"], "labels": o.GetLabels(), "annotations": a, "ownerReferences": o.GetOwnerReferences(), "finalizers": o.GetFinalizers()})
}
func verifyExpected(o *obj, r v.Resource, expected *v.Run) {
	if expected != nil {
		for idx, s := range managedFields(expected) {
			if idx.resource == r {
				ensure(!s.removed && !del(o) && uid(o) == s.uid, drift(idx.resource, "object removed, deleting or UID changed"))
				compare(o, idx.container, s.values)
			}
		}
	}
}
func (k *Kubernetes) verifyReadiness(ctx context.Context, expected *v.Run) {
	for _, gate := range expected.Steps {
		name, id := at[string](gate.Result, "name"), at[string](gate.Result, "uid")
		r := res("Deployment", name)
		ensure(name != "" && id != "" && gate.Result["generation"] != nil, drift(r, "missing readiness evidence for "+gate.StepID))
		o := k.getOpt(ctx, expected.Target, r)
		ensure(uid(o) == id && v.JSONEqual(o.GetGeneration(), gate.Result["generation"]) && deploymentFacts(o)["ready"] == true, drift(r, "workload missing, changed or unready after "+gate.StepID))
	}
}
func (k *Kubernetes) routeReadyNow(ctx context.Context, t *Task) bool {
	c := t.DrainRoute
	if c == nil {
		return true
	}
	o := k.mustGet(ctx, t.Target, c.Resource)
	ensure(uid(o) == c.UID && !del(o), drift(c.Resource, "serving route was replaced"))
	compare(o, c.Container, c.After)
	ensure(c.Resource.Kind == "HTTPRoute" || c.Resource.Kind == "Service", drift(c.Resource, "unexpected routing resource"))
	if c.Resource.Kind == "HTTPRoute" && !routeAccepted(o) {
		return false
	}
	rerr := tryErr(func() {
		if c.Resource.Kind == "HTTPRoute" {
			k.checkRouting(ctx, t, c)
		} else {
			k.readyService(ctx, t.Target, o, requiredReady(t, o.GetName()))
		}
	})
	ensure(rerr == nil || isFault(rerr, "BACKENDS_CONVERGING", "INSUFFICIENT_BACKENDS", "GATEWAY_NOT_READY"), rerr)
	return rerr == nil
}
func (k *Kubernetes) drain(ctx context.Context, t *Task) {
	execTask(ctx, t, func() {
		var since time.Time
		wait := time.Duration(t.Action.Seconds) * time.Second
		poll(ctx, 250*time.Millisecond, nil, nil, func() bool {
			if ready, now := k.routeReadyNow(ctx, t), time.Now().UTC(); !ready {
				since = time.Time{}
			} else if since.IsZero() {
				since = now
			} else if now.Sub(since) >= wait {
				Succeed(&t.Op, M{"track": t.Action.Track, "seconds": t.Action.Seconds, "method": "gracePeriod", "verifiedRoute": t.DrainRoute != nil, "windowStart": since.Format(time.RFC3339Nano), "windowEnd": now.Format(time.RFC3339Nano)})
				return true
			}
			return false
		})
	})
}
func jobTerminal(o *obj) string {
	for _, c := range sliceAt(o, "status", "conditions") {
		if cond := as[M](c); cond["status"] == "True" && (cond["type"] == "Complete" || cond["type"] == "Failed") {
			return pick(cond["type"] == "Complete", v.Succeeded, pick(cond["reason"] == "DeadlineExceeded", "Timeout", v.Failed))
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
func podStatus(j *v.JobStatus, pods []obj) {
	if len(pods) > 0 {
		chosen := slices.MaxFunc(pods, func(a, b obj) int {
			return cmp.Or(a.GetCreationTimestamp().Compare(b.GetCreationTimestamp().Time), strings.Compare(a.GetName(), b.GetName()))
		})
		j.ExitCode, j.Pod, j.PodUID = pick(j.PodUID != uid(&chosen), nil, j.ExitCode), chosen.GetName(), uid(&chosen)
		for _, c := range sliceAt(&chosen, "status", "containerStatuses") {
			if ctr := as[M](c); ctr["name"] == "script" {
				if code, ok, _ := unstructured.NestedInt64(ctr, "state", "terminated", "exitCode"); ok {
					n := int(code)
					j.ExitCode = &n
				}
			}
		}
	}
}
func stoppedJob(o *obj, pods []obj) bool {
	return jobTerminal(o) != "" && integer(o, "status", "active") == 0 && integer(o, "status", "terminating") == 0 && !slices.ContainsFunc(pods, func(p obj) bool {
		return textAt(&p, "status", "phase") != "Failed" && textAt(&p, "status", "phase") != "Succeeded"
	})
}
func finishJob(op *v.Operation) {
	if j := op.Job; j.RequireEvidence {
		Unknown(op, "Job stopped, external effects require an authorized completion receipt")
		op.Code, op.Result = "EVIDENCE_REQUIRED", M{"jobState": j.Terminal}
	} else if j.Terminal == v.Succeeded {
		Succeed(op, M{"job": j.Name, "podsObserved": j.PodsObserved})
	} else if j.CancelRequested && j.Terminal == "Timeout" {
		op.State, op.Code, op.Message = v.Cancelled, "CANCELLED", "Job terminated after cancellation"
	} else if j.Terminal == "Timeout" || j.Terminal == v.Failed {
		op.State, op.Code, op.Message = v.Failed, pick(j.Terminal == "Timeout", "TIMEOUT", "JOB_FAILED"), pick(j.Terminal == "Timeout", "Job exceeded its deadline", "Kubernetes Job reported failure")
	} else {
		Unknown(op, "incomplete Job terminal evidence")
	}
}
func (k *Kubernetes) job(ctx context.Context, t *Task, recovering bool) {
	execTask(ctx, t, func() {
		j, jobs := t.Op.Job, k.client(t.Target, "Job")
		ensureUnk(j != nil, "missing persisted Job identity")
		if recovering && j.Stopped && j.UID != "" && j.Terminal != "" {
			finishJob(&t.Op)
			return
		}
		if !recovering {
			gt, labels, dur, cctx, cancel := t.Grant.Job, M{appLabel: t.Target.App, "agentcd.io/script": t.Op.ID}, int64(300), ctx, context.CancelFunc(func() {})
			if t.Op.Deadline != nil {
				if rem := time.Until(*t.Op.Deadline); rem <= 0 {
					t.Op.Sent, t.Op.Job = false, nil
					check(context.DeadlineExceeded)
				} else {
					dur = int64((rem + time.Second - 1) / time.Second)
					cctx, cancel = context.WithDeadline(ctx, *t.Op.Deadline)
				}
			}
			spec := M{"backoffLimit": int64(0), "completions": int64(1), "parallelism": int64(1), "activeDeadlineSeconds": dur, "template": M{"metadata": M{"labels": labels}, "spec": M{"serviceAccountName": gt.ServiceAccount, "automountServiceAccountToken": gt.Direct, "restartPolicy": "Never", "terminationGracePeriodSeconds": int64(10), "enableServiceLinks": false, "securityContext": M{"runAsNonRoot": true, "runAsUser": int64(65532), "runAsGroup": int64(65532), "seccompProfile": M{"type": "RuntimeDefault"}}, "volumes": []any{M{"name": "tmp", "emptyDir": M{"sizeLimit": "32Mi"}}}, "containers": []any{M{"name": "script", "image": gt.Image, "imagePullPolicy": "IfNotPresent", "command": []any{gt.Interpreter, "-c", gt.Script}, "env": []any{M{"name": "AGENTCD_OPERATION_ID", "value": t.Op.ID}, M{"name": "AGENTCD_APP", "value": t.Target.App}, M{"name": "AGENTCD_NAMESPACE", "value": t.Target.Namespace}, M{"name": "HOME", "value": "/tmp"}}, "securityContext": M{"allowPrivilegeEscalation": false, "readOnlyRootFilesystem": true, "capabilities": M{"drop": []any{"ALL"}}}, "resources": M{"limits": M{"cpu": "500m", "memory": "256Mi", "ephemeral-storage": "64Mi"}, "requests": M{"cpu": "10m", "memory": "16Mi"}}, "volumeMounts": []any{M{"name": "tmp", "mountPath": "/tmp"}}}}}}}
			putIf(spec, k.JobTTL > 0, "ttlSecondsAfterFinished", any(int64(k.JobTTL)))
			o, err := jobs.Create(cctx, &obj{Object: M{"apiVersion": "batch/v1", "kind": "Job", "metadata": M{"name": j.Name, "namespace": t.Target.Namespace, "labels": labels, "annotations": M{opAnnotation: t.Op.ID}}, "spec": spec}}, metav1.CreateOptions{FieldManager: "agentcd"})
			cancel()
			if err == nil {
				j.UID = uid(o)
			} else {
				ensure(!definitive(err) || apierrors.IsAlreadyExists(err), err)
			}
		}
		for failures := 0; ctx.Err() == nil; {
			o, err := jobs.Get(ctx, j.Name, metav1.GetOptions{})
			ensureUnk(!apierrors.IsNotFound(err), "Job not found, terminal evidence unavailable")
			msg, pods := "Job observation interrupted", []obj(nil)
			if err == nil {
				ensureUnk(j.Template == t.Action.Template && o.GetUID() != "" && token(o) == t.Op.ID && (j.UID == "" || uid(o) == j.UID) && o.GetLabels()["agentcd.io/script"] == t.Op.ID && o.GetLabels()[appLabel] == t.Target.App && field(o, "spec", "template", "spec", "automountServiceAccountToken") == j.Direct && textAt(o, "spec", "template", "spec", "serviceAccountName") == j.Identity && slices.ContainsFunc(sliceAt(o, "spec", "template", "spec", "containers"), func(value any) bool {
					c := as[M](value)
					cmd := at[[]any](c, "command")
					return c["name"] == "script" && len(at[[]any](c, "args")) == 0 && c["image"] == j.Image && len(cmd) == 3 && cmd[0] == j.Interpreter && cmd[1] == "-c" && v.Hash(as[string](cmd[2])) == j.ScriptDigest
				}), "Job name was reused or operation marker differs")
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
			podStatus(j, pods)
			observed := time.Now().UTC()
			now := observed.Truncate(time.Second)
			if j.Stopped = stoppedJob(o, pods); j.Stopped {
				j.LastObserved, j.Terminal, j.PodsObserved = &now, jobTerminal(o), len(pods)
			} else if j.LastObserved == nil || now.Sub(*j.LastObserved) >= 5*time.Second {
				j.LastObserved = &now
			}
			if t.ProbeOnly {
				if j.Stopped {
					finishJob(&t.Op)
				}
				return
			} else if cancel, err := t.Checkpoint(t.Op); err != nil {
				return
			} else if j.Stopped {
				finishJob(&t.Op)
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
				j.CancelError = pick(uerr == nil, "", pick(apierrors.IsForbidden(uerr) || apierrors.IsUnauthorized(uerr), "deadline update denied, waiting for terminal evidence", "deadline update not confirmed, will retry"))
			}
			if !until(ctx, 700*time.Millisecond) {
				return
			}
		}
	})
}
func configProofDigest(o *obj) string {
	return v.Digest([]any{objectDigest(o), o.Object["data"], o.Object["binaryData"], o.Object["immutable"]})
}
func collectConfigRefs(value any, names map[string]bool) {
	switch x := value.(type) {
	case []any:
		for _, part := range x {
			collectConfigRefs(part, names)
		}
	case M:
		for k, part := range x {
			putIf(names, (k == "configMap" || k == "configMapKeyRef" || k == "configMapRef") && at[string](as[M](part), "name") != "", at[string](as[M](part), "name"), true)
			collectConfigRefs(part, names)
		}
	}
}
func (k *Kubernetes) ConfigUsers(ctx context.Context, t v.Target) (names map[string]bool, err error) {
	defer catch(&err)
	names = map[string]bool{}
	for _, gvr := range []schema.GroupVersionResource{resources["Pod"], resources["Deployment"], resources["ReplicaSet"], resources["Job"], {Version: "v1", Resource: "replicationcontrollers"}, {Version: "v1", Resource: "podtemplates"}, {Group: "apps", Version: "v1", Resource: "daemonsets"}, {Group: "apps", Version: "v1", Resource: "statefulsets"}, {Group: "batch", Version: "v1", Resource: "cronjobs"}} {
		for opts := (metav1.ListOptions{Limit: 128}); ; {
			batch := must(k.Client.Resource(gvr).Namespace(t.Namespace).List(ctx, opts))
			for i := range batch.Items {
				collectConfigRefs(batch.Items[i].Object["spec"], names)
				collectConfigRefs(batch.Items[i].Object["template"], names)
			}
			if batch.GetContinue() == "" {
				break
			}
			ensure(batch.GetContinue() != opts.Continue, errors.New("incomplete workload reference inventory"))
			opts.Continue = batch.GetContinue()
		}
	}
	return names, nil
}
func (k *Kubernetes) RetireBinding(ctx context.Context, b v.Binding, state v.BindingState) (ok bool, err error) {
	defer catch(&err)
	r := b.Resource
	if _, known := resources[r.Kind]; !known {
		return false, nil
	} else if o := k.getOpt(ctx, b.Target, r); o == nil {
		return state.RetiredUID != "" || state.Config != nil && !state.Config.CleanupAfter.IsZero(), nil
	} else if p := state.Config; r.Kind != "ConfigMap" || state.UID == "" || state.UID != uid(o) || o.GetResourceVersion() == "" || p == nil || p.CleanupAfter.IsZero() || p.RunID == "" || p.Marker == "" || token(o) != p.Marker || o.Object["immutable"] != true || o.GetLabels()[appLabel] != b.Target.App || del(o) || len(o.GetFinalizers()) != 0 || len(o.GetOwnerReferences()) != 0 || configProofDigest(o) != p.Digest || tryErr(func() { k.owned(ctx, b.Target, r, o) }) != nil {
		return false, nil
	} else {
		u, rv := o.GetUID(), o.GetResourceVersion()
		if err = k.client(b.Target, r.Kind).Delete(ctx, r.Name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &u, ResourceVersion: &rv}}); err != nil && !apierrors.IsNotFound(err) {
			return false, err
		}
	}
	return k.getOpt(ctx, b.Target, r) == nil, nil
}
func initial(t v.Target, a v.Action) *obj {
	r := a.Resource()
	o := &obj{Object: M{"apiVersion": resources[r.Kind].GroupVersion().String(), "kind": r.Kind, "metadata": M{"name": r.Name, "namespace": t.Namespace, "labels": M{appLabel: t.App}}}}
	switch a.Type {
	case "deploy":
		o.Object["spec"] = M{"selector": M{"matchLabels": M{appLabel: t.App, instanceLabel: a.Name}}, "template": M{"metadata": M{"labels": M{appLabel: t.App, instanceLabel: a.Name}}, "spec": M{"automountServiceAccountToken": false, "securityContext": M{"runAsNonRoot": true, "seccompProfile": M{"type": "RuntimeDefault"}}, "containers": []any{M{"name": cmp.Or(a.Container, "app"), "imagePullPolicy": "IfNotPresent", "securityContext": M{"allowPrivilegeEscalation": false, "capabilities": M{"drop": []any{"ALL"}}}, "ports": []any{M{"name": "http", "containerPort": int64(a.Port), "protocol": "TCP"}}, "readinessProbe": M{"tcpSocket": M{"port": "http"}, "periodSeconds": int64(2), "timeoutSeconds": int64(1)}}}}}}
	case "traffic":
		o.Object["spec"] = M{}
	case "service":
		o.Object["spec"] = M{"type": "ClusterIP", "ports": []any{M{"name": "http", "protocol": "TCP"}}}
	case "ingress":
		o.Object["spec"] = M{"rules": []any{M{"http": M{"paths": []any{M{"pathType": "Prefix", "backend": M{"service": M{"port": M{}}}}}}}}}
	case "config":
		o.Object["immutable"], o.Object["data"] = true, canonical(a.Data)
	}
	return o
}
func desired(o *obj, t v.Target, a v.Action, id string, creating bool) v.Patch {
	p := v.Patch{}
	switch a.Type {
	case "deploy":
		p["track"], p["application"], p["image"], p["replicas"], p["containerPort"] = a.Track, t.App, a.Image, int64(*a.Replicas), int64(a.Port)
		if a.ConfigMap != "" || a.Secret != "" {
			p["envFrom"] = references(o, a)
		}
	case "configure":
		p["envFrom"] = references(o, a)
	case "scale":
		p["replicas"] = int64(*a.Replicas)
	case "image", "restart":
		p[a.Type] = pick(a.Type == "image", a.Image, id)
	case "config":
		ensure(creating, v.Err(409, "CONFIG_VERSION_EXISTS", "use a new versioned ConfigMap name"))
		p["configDigest"] = v.Digest(a.Data)
	case "service":
		ensure(textAt(o, "spec", "type") == "" || textAt(o, "spec", "type") == "ClusterIP", v.Err(422, "UNSUPPORTED_RESOURCE", "service must be ClusterIP"))
		p["selector"], p["port"], p["targetPort"] = M{appLabel: t.App, trackLabel: a.Track}, int64(a.Port), int64(cmp.Or(a.TargetPort, a.Port))
	case "traffic":
		return routePatch(o, a, creating)
	case "ingress":
		p["host"], p["path"], p["service"], p["backendPort"] = a.Host, a.Path, a.Service, int64(a.Port)
		putIf(p, a.Class != "", "class", any(a.Class))
	default:
		ensure(false, v.Err(422, "INVALID_ACTION", "unsupported resource operation"))
	}
	return p
}
func container(o *obj, name string, req bool) M {
	cs := sliceAt(o, "spec", "template", "spec", "containers")
	if i := slices.IndexFunc(cs, func(c any) bool { return name == "" && len(cs) == 1 || name != "" && as[M](c)["name"] == name }); i >= 0 {
		return as[M](cs[i])
	}
	ensure(!req, v.Err(422, "INVALID_CONTAINER", "specify an existing container on %s", o.GetName()))
	return nil
}
func references(o *obj, a v.Action) []any {
	refs := append([]any(nil), at[[]any](container(o, a.Container, true), "envFrom")...)
	for _, src := range [2][2]string{{"configMapRef", a.ConfigMap}, {"secretRef", a.Secret}} {
		if src[1] != "" {
			idx := -1
			for i, f := range refs {
				if m := as[M](f); m[src[0]] != nil && (m["prefix"] == nil || m["prefix"] == "") {
					ensure(idx < 0, v.Err(422, "AMBIGUOUS_REFERENCE", "multiple unprefixed %s entries", src[0]))
					idx = i
				}
			}
			if idx == -1 {
				refs = append(refs, M{src[0]: M{"name": src[1]}})
			} else {
				entry := canonical(refs[idx]).(M)
				ref := at[M](entry, src[0])
				ensure(ref != nil, v.Err(422, "INVALID_REFERENCE", "malformed %s", src[0]))
				ref["name"], refs[idx] = src[1], entry
			}
		}
	}
	return refs
}
func one(m M, key string, req bool) M {
	if l := at[[]any](m, key); len(l) == 1 && as[M](l[0]) != nil {
		return as[M](l[0])
	}
	ensure(!req, v.Err(422, "UNSUPPORTED_RESOURCE", "expected a single valid %s entry", key))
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
	ensure(spec != nil, v.Err(422, "UNSUPPORTED_RESOURCE", "missing spec"))
	switch key {
	case "track", "application", "restart":
		mk := map[string][2]string{"track": {"labels", trackLabel}, "application": {"labels", appLabel}, "restart": {"annotations", restartAnnotation}}[key]
		return ensureMap(ensureMap(ensureMap(spec, "template", write), "metadata", write), mk[0], write), mk[1]
	case "image", "envFrom":
		return container(o, cont, true), key
	case "containerPort":
		return one(container(o, cont, true), "ports", true), key
	case "replicas", "selector", "rules", "parentRefs", "hostnames", "class":
		return spec, pick(key == "class", "ingressClassName", key)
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
			ensure(svc != nil && port != nil && port["name"] == nil, v.Err(422, "UNSUPPORTED_RESOURCE", "Ingress must use a numbered Service backend"))
			return pick(key == "service", svc, port), pick(key == "service", "name", "number")
		}
	}
	ensure(false, fmt.Errorf("unrecognized managed field %s", key))
	return nil, ""
}
func values(o *obj, cont string, keys v.Patch) v.Patch {
	out := v.Patch{}
	for key := range keys {
		if key == "configDigest" {
			out[key] = v.Digest(o.Object["data"])
		} else {
			m, name := slot(o, cont, key, false)
			out[key] = m[name]
		}
	}
	return out
}
func apply(o *obj, cont string, patch v.Patch) {
	for k, val := range patch {
		if k != "configDigest" {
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
		ensure(dedicatedRoute(o, a), v.Err(422, "UNSUPPORTED_RESOURCE", "expected a dedicated HTTPRoute for these Services, host and path"))
	}
	mkRule := func(h *v.HeaderMatch, w int) any {
		match, refs := M{"path": M{"type": "PathPrefix", "value": a.Path}}, []any(nil)
		if h != nil {
			match["headers"] = []any{M{"type": "Exact", "name": h.Name, "value": h.Value}}
		}
		if w < 100 {
			refs = append(refs, M{"group": "", "kind": "Service", "name": tr.StableService, "port": int64(a.Port), "weight": int64(100 - w)})
		}
		if w > 0 {
			refs = append(refs, M{"group": "", "kind": "Service", "name": tr.CandidateService, "port": int64(a.Port), "weight": int64(w)})
		}
		return M{"matches": []any{match}, "backendRefs": refs}
	}
	var rules []any
	if tr.Header != nil {
		rules = []any{mkRule(tr.Header, 100)}
	}
	patch["rules"] = append(rules, mkRule(nil, *tr.Percent))
	return patch
}
func dedicatedRoute(o *obj, a v.Action) bool {
	rules := sliceAt(o, "spec", "rules")
	if len(rules) < 1 || len(rules) > 2 {
		return false
	}
	for i, entry := range rules {
		rule := as[M](entry)
		match, last := one(rule, "matches", false), i == len(rules)-1
		h, refs := one(match, "headers", false), at[[]any](rule, "backendRefs")
		if match == nil || len(rule) != 2 || at[M](match, "path")["type"] != "PathPrefix" || at[M](match, "path")["value"] != a.Path || last && len(match) != 1 || !last && (h == nil || h["type"] != "Exact" || len(match) != 2) || len(refs) == 0 || len(refs) > 2 || slices.ContainsFunc(refs, func(raw any) bool {
			ref := as[M](raw)
			return len(ref) != 5 || ref["kind"] != "Service" || ref["group"] != "" || valueInt(ref["port"]) != a.Port || ref["weight"] == nil || ref["name"] != a.Traffic.StableService && ref["name"] != a.Traffic.CandidateService
		}) {
			return false
		}
	}
	return true
}
func generationCondition(conditions any, kind string, generation int64) bool {
	return slices.ContainsFunc(as[[]any](conditions), func(item any) bool {
		c := as[M](item)
		return c["type"] == kind && c["status"] == "True" && c["observedGeneration"] == generation
	})
}
func routeAccepted(o *obj) bool {
	ref := one(mapAt(o, "spec"), "parentRefs", false)
	return ref != nil && !del(o) && slices.ContainsFunc(sliceAt(o, "status", "parents"), func(raw any) bool {
		st := as[M](raw)
		p := at[M](st, "parentRef")
		return p["name"] == ref["name"] && (p["namespace"] == nil || p["namespace"] == o.GetNamespace()) && generationCondition(st["conditions"], "Accepted", o.GetGeneration()) && generationCondition(st["conditions"], "ResolvedRefs", o.GetGeneration())
	})
}
func (k *Kubernetes) GatewayStatus(ctx context.Context, t v.Target, name string) error {
	o, err := k.get(ctx, t, res("Gateway", name))
	if apierrors.IsNotFound(err) || apierrors.IsForbidden(err) {
		return v.Err(422, "GATEWAY_UNAVAILABLE", "authorized Gateway %s and Gateway API v1 are required for weighted routing", name)
	} else if err == nil && (del(o) || !generationCondition(field(o, "status", "conditions"), "Programmed", o.GetGeneration())) {
		return v.Err(409, "GATEWAY_NOT_READY", "Gateway %s has not programmed its current generation", name)
	}
	return err
}
func (k *Kubernetes) routeReady(ctx context.Context, t *Task) {
	execTask(ctx, t, func() {
		r, bootstrap, confirmedGen := t.Action.Resource(), t.Release != nil && t.Release.Stable == nil && t.Release.Strategy == "canary", int64(0)
		poll(ctx, 200*time.Millisecond, nil, nil, func() bool {
			o := k.mustGet(ctx, t.Target, r)
			ensure(t.Op.ObservedUID == "" || t.Op.ObservedUID == uid(o), drift(r, "route was replaced"))
			verifyExpected(o, r, t.Expected)
			if !routeAccepted(o) {
				confirmedGen = 0
				return false
			} else if bootstrap && confirmedGen != o.GetGeneration() {
				confirmedGen = o.GetGeneration()
				ensure(until(ctx, 800*time.Millisecond), ctx.Err())
				return false
			}
			Succeed(&t.Op, M{"accepted": true, "resolvedRefs": true, "generation": o.GetGeneration(), "name": o.GetName(), "uid": uid(o)})
			return true
		})
	})
}
func requiredReady(t *Task, svcName string) int {
	if t.Protect != nil && (svcName == "" || t.Protect.Service == svcName) {
		return max(1, t.Action.MinReady, t.Protect.MinReady)
	}
	return max(1, t.Action.MinReady)
}
func (k *Kubernetes) checkRouting(ctx context.Context, t *Task, c *v.Change) {
	for _, b := range t.Baselines {
		if r := b.Resource; t.Protect != nil && r.Kind == "Service" && r.Name == t.Protect.Service || referencesObject(t.Action, r) {
			o := k.getOpt(ctx, t.Target, r)
			ensure(!(o == nil && b.UID != "" || o != nil && (del(o) || baseline(r, o) != b)), drift(r, "resource changed or disappeared since preview"))
		}
	}
	if t.Protect != nil && c.Resource.Kind == "Deployment" {
		svcRes := res("Service", t.Protect.Service)
		svc := k.mustGet(ctx, t.Target, svcRes)
		sel := mapAt(svc, "spec", "selector")
		ensure(t.Action.Type != "deploy" || sel[trackLabel] == nil || t.Action.Track != sel[trackLabel], v.Err(409, "TRACK_ALREADY_LIVE", "candidate track already receives requests from the protected Service"))
		if !c.Created {
			o, adoptedUID := k.mustGet(ctx, t.Target, c.Resource), ""
			if sel[appLabel] != t.Target.App || sel[trackLabel] == nil {
				_ = tryErr(func() { adoptedUID = k.originalOwner(ctx, t.Target, svcRes, uid(svc), sel) })
			}
			ensure(!threatens(sel, o, pick(c.Remove, v.Patch{"replicas": 0}, c.After), t.Protect.MinReady, adoptedUID), v.Err(409, "AVAILABILITY_RISK", "cannot remove the protected Service's serving track or scale below the required capacity"))
		}
		if c.Remove || t.Undo == nil {
			k.readyService(ctx, t.Target, svc, t.Protect.MinReady)
		}
	}
	if c.Remove {
		return
	} else if c.Resource.Kind == "HTTPRoute" {
		parents := as[[]any](c.After["parentRefs"])
		ensure(len(parents) == 1, drift(c.Resource, "missing Gateway parent"))
		check(k.GatewayStatus(ctx, t.Target, at[string](as[M](parents[0]), "name")))
		checked := map[string]bool{}
		for _, entry := range as[[]any](c.After["rules"]) {
			for _, raw := range at[[]any](as[M](entry), "backendRefs") {
				if ref, name := as[M](raw), at[string](as[M](raw), "name"); !checked[name] {
					checked[name] = true
					svc := k.mustGet(ctx, t.Target, res("Service", name))
					k.serviceBackend(ctx, svc, t.Target, valueInt(ref["port"]))
					k.readyService(ctx, t.Target, svc, requiredReady(t, name))
				}
			}
		}
		ensure(len(checked) > 0, drift(c.Resource, "missing Service backends"))
	} else if c.Resource.Kind == "Service" {
		minR := max(t.Action.MinReady, pick(t.Undo != nil && t.Undo.Drain != nil, 1, 0))
		if t.Protect != nil && t.Protect.Service == c.Resource.Name {
			minR = max(minR, t.Protect.MinReady)
		}
		ensure(minR == 0 || len(k.servicePods(ctx, t.Target, c.Resource, c.UID, as[M](c.After["selector"]))) >= minR, v.Err(409, "INSUFFICIENT_BACKENDS", "Service %s lacks %d ready Pods", c.Resource.Name, minR))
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
		for i := range r.Steps {
			if op := &r.Steps[i].Operation; op.State == v.Succeeded && op.Change != nil {
				written[op.Change.Resource] = true
			}
		}
		for _, b := range r.Baselines {
			if !written[b.Resource] {
				pending = append(pending, b)
			}
		}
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
	if changed := differentFields(expected, values(o, cont, expected)); len(changed) > 0 {
		ensure(false, drift(res(o.GetKind(), o.GetName()), "different managed fields: "+strings.Join(changed, ", ")))
	}
}
func fieldKey(c *v.Change, name string) managedKey {
	return pick(name == "image" || name == "envFrom" || name == "containerPort", managedKey{c.Resource, c.Container}, managedKey{resource: c.Resource})
}
func managedFields(r *v.Run) map[managedKey]snapshot {
	last := map[managedKey]snapshot{}
	for i := range r.Steps {
		if op := &r.Steps[i].Operation; op.State == v.Succeeded && op.Change != nil {
			if c := op.Change; c.Remove {
				maps.DeleteFunc(last, func(idx managedKey, _ snapshot) bool { return idx.resource == c.Resource })
				last[managedKey{resource: c.Resource}] = snapshot{uid: c.UID, removed: true}
			} else {
				if c.Created {
					delete(last, managedKey{resource: c.Resource})
				}
				for name, value := range c.After {
					idx := fieldKey(c, name)
					item := last[idx]
					item.uid, item.values = c.UID, pick(item.values != nil, item.values, v.Patch{})
					item.values[name], last[idx] = value, item
				}
			}
		}
	}
	return last
}
func CheckPreimage(r *v.Run, c *v.Change) error {
	if c == nil || c.Created || len(c.Before) == 0 {
		return nil
	}
	for name, current := range c.Before {
		wantKey, seen := fieldKey(c, name), false
		for i := len(r.Steps) - 1; i >= 0; i-- {
			op := &r.Steps[i].Operation
			if op.State != v.Succeeded || op.Change == nil || op.Change.Resource != c.Resource {
				continue
			}
			if ch := op.Change; ch.Remove {
				if !seen && wantKey.container == "" && ch.UID != c.UID {
					return drift(c.Resource, "UID changed between steps")
				}
				break
			} else if prev, found := ch.After[name]; found && fieldKey(ch, name) == wantKey {
				if !seen && ch.UID != c.UID {
					return drift(c.Resource, "UID changed between steps")
				} else if !v.JSONEqual(prev, current) {
					return drift(c.Resource, "changed between steps: "+name)
				}
				break
			} else if !seen {
				for k := range ch.After {
					if fieldKey(ch, k) == wantKey {
						if ch.UID != c.UID {
							return drift(c.Resource, "UID changed between steps")
						}
						seen = true
						break
					}
				}
			}
			if op.Change.Created && wantKey.container == "" {
				break
			}
		}
	}
	return nil
}
func (k *Kubernetes) Verify(c context.Context, r *v.Run) error {
	return (&workloadView{Kubernetes: k}).Verify(c, r)
}
func (k *workloadView) Verify(ctx context.Context, r *v.Run) (err error) {
	defer catch(&err)
	ready := map[string]bool{}
	if r.Restore != nil && r.Restore.State == v.Running {
		for _, a := range r.Steps {
			putIf(ready, a.State == v.Succeeded && strings.HasPrefix(a.UndoOf, "ready:") && at[string](a.Result, "uid") != "", at[string](a.Result, "uid"), true)
		}
	}
	for idx, s := range managedFields(r) {
		if o, gerr := k.get(ctx, r.Target, idx.resource); apierrors.IsNotFound(gerr) {
			ensure(s.removed, drift(idx.resource, "object missing"))
		} else {
			check(gerr)
			ensure(!s.removed && !del(o) && uid(o) == s.uid, drift(idx.resource, "object removed, deleting or UID changed"))
			compare(o, idx.container, s.values)
			ensure(!ready[s.uid] || deploymentFacts(o)["ready"] == true, drift(idx.resource, "restored workload is no longer ready"))
		}
	}
	return nil
}
func isClusterIP(s *obj) bool {
	return textAt(s, "spec", "type") == "ClusterIP" && textAt(s, "spec", "clusterIP") != "None" && field(s, "spec", "publishNotReadyAddresses") != true
}
func matchesSelector(sel, podLabels M) bool {
	ok := len(sel) > 0
	for k, val := range sel {
		ok = ok && podLabels[k] == val
	}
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
	return hasRep && pick(val != nil, valueInt(val), 1) < minimum
}
func (k *Kubernetes) serviceBackend(ctx context.Context, svc *obj, t v.Target, port int) {
	p := one(mapAt(svc, "spec"), "ports", false)
	ensure(!del(svc) && textAt(svc, "spec", "type") == "ClusterIP" && p != nil && valueInt(p["port"]) == port, v.Err(422, "INVALID_BACKEND", "Service %s must select this application and expose the requested port", svc.GetName()))
	if textAt(svc, "spec", "selector", appLabel) != t.App {
		k.originalOwner(ctx, t, res("Service", svc.GetName()), uid(svc), mapAt(svc, "spec", "selector"))
	}
}
func podReady(o *obj) bool {
	return !del(o) && slices.ContainsFunc(sliceAt(o, "status", "conditions"), func(raw any) bool { return as[M](raw)["type"] == "Ready" && as[M](raw)["status"] == "True" })
}
func depReady(o *obj) bool {
	d := integer(o, "spec", "replicas")
	return !del(o) && integer(o, "status", "observedGeneration") >= o.GetGeneration() && integer(o, "status", "availableReplicas") == d && integer(o, "status", "updatedReplicas") == d && integer(o, "status", "replicas") == d
}
func (k *Kubernetes) podsForSelector(ctx context.Context, t v.Target, sel M, depUID string) (ready map[string]bool, err error) {
	defer catch(&err)
	ready, _ = k.selectedPods(ctx, t, sel, depUID)
	return ready, nil
}
func (k *Kubernetes) selectedPods(ctx context.Context, t v.Target, selector M, depUID string) (map[string]bool, []obj) {
	sel := labels.Set{}
	for key, val := range selector {
		s, ok := val.(string)
		ensure(ok, v.Err(409, "INVALID_BACKEND", "malformed Service selector"))
		sel[key] = s
	}
	ensure(len(sel) > 0, v.Err(409, "INVALID_BACKEND", "empty Service selector"))
	items, ready, selected, setName := must(k.client(t, "Pod").List(ctx, metav1.ListOptions{LabelSelector: sel.String()})).Items, map[string]bool{}, map[string]bool{}, ""
	for i := range items {
		if depUID != "" {
			ref := ownerRef(&items[i], "ReplicaSet")
			selected[string(ref.UID)], setName = true, ref.Name
		}
		putIf(ready, podReady(&items[i]), uid(&items[i]), true)
	}
	if len(selected) > 0 {
		owners := k.podOwners(ctx, t, map[string]bool{depUID: true}, pick(len(selected) > 1, "", setName))
		for id := range selected {
			ensure(owners[id], v.Err(409, "FOREIGN_BACKEND", "Service also selects Pods outside the adopted Deployment"))
		}
	}
	return ready, items
}
func (k *Kubernetes) readyService(c context.Context, t v.Target, s *obj, m int) {
	k.verifyEndpoints(c, t, s, m, k.servicePods(c, t, res("Service", s.GetName()), uid(s), mapAt(s, "spec", "selector")), 0)
}
func (k *Kubernetes) walkEndpoints(ctx context.Context, t v.Target, svc *obj, fn func(*obj, string, []any)) {
	for i, l := 0, must(k.client(t, "EndpointSlice").List(ctx, metav1.ListOptions{LabelSelector: "kubernetes.io/service-name=" + svc.GetName()})); i < len(l.Items); i++ {
		if s := &l.Items[i]; !del(s) {
			fn(s, owner(s, "Service"), sliceAt(s, "endpoints"))
		}
	}
}
func (k *Kubernetes) verifyEndpoints(ctx context.Context, t v.Target, svc *obj, minimum int, pods map[string]bool, adoptionPort int) {
	seen := map[string]bool{}
	k.walkEndpoints(ctx, t, svc, func(s *obj, id string, eps []any) {
		owned := id == uid(svc)
		if adoptionPort != 0 && len(eps) > 0 {
			port := one(s.Object, "ports", false)
			ensure(owned && port != nil && port["protocol"] == "TCP" && valueInt(port["port"]) == adoptionPort, v.Err(409, "FOREIGN_BACKEND", "Service %s has an unverified EndpointSlice or backend port", svc.GetName()))
		}
		for _, raw := range pick(owned, eps, nil) {
			if item := as[M](raw); at[M](item, "conditions")["ready"] == true {
				podUID := at[string](at[M](item, "targetRef"), "uid")
				ensure(pods[podUID], v.Err(409, "BACKENDS_CONVERGING", "Service %s still includes a stale backend", svc.GetName()))
				seen[podUID] = true
			}
		}
	})
	ensure(len(seen) >= minimum, v.Err(409, "INSUFFICIENT_BACKENDS", "Service %s has %d verified backends, need %d", svc.GetName(), len(seen), minimum))
}
func deploymentFacts(o *obj) M {
	list := sliceAt(o, "spec", "template", "spec", "containers")
	containers := make([]M, len(list))
	for i, item := range list {
		c := as[M](item)
		containers[i] = M{"name": c["name"], "image": c["image"], "envFrom": c["envFrom"]}
	}
	return M{"name": o.GetName(), "uid": uid(o), "generation": o.GetGeneration(), "observedGeneration": integer(o, "status", "observedGeneration"), "replicas": integer(o, "spec", "replicas"), "updated": integer(o, "status", "updatedReplicas"), "available": integer(o, "status", "availableReplicas"), "containers": containers, "ready": depReady(o), "track": field(o, "spec", "template", "metadata", "labels", trackLabel)}
}
func (k *Kubernetes) endpoints(ctx context.Context, t v.Target, svc *obj) M {
	ensure(!del(svc), drift(res("Service", svc.GetName()), "deletion in progress"))
	backends, count, ready := []M{}, 0, 0
	k.walkEndpoints(ctx, t, svc, func(_ *obj, id string, eps []any) {
		for _, item := range pick(id == "" || id == uid(svc), eps, nil) {
			ep, cond := as[M](item), at[M](as[M](item), "conditions")
			count, ready = count+1, ready+pick(cond["ready"] == true, 1, 0)
			if len(backends) < 24 {
				backends = append(backends, M{"addresses": ep["addresses"], "pod": at[M](ep, "targetRef")["name"], "ready": cond["ready"]})
			}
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
func (k *Kubernetes) podOwners(ctx context.Context, t v.Target, allowed map[string]bool, name string) map[string]bool {
	opts := metav1.ListOptions{FieldSelector: pick(name != "", fields.OneTermEqualSelector("metadata.name", name).String(), "")}
	sets, out := must(k.client(t, "ReplicaSet").List(ctx, opts)), map[string]bool{}
	for i := range sets.Items {
		putIf(out, sets.Items[i].GetUID() != "" && allowed[owner(&sets.Items[i], "Deployment")], uid(&sets.Items[i]), true)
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
		ensure(view.objects[r].uid != "" && view.objects[r].uid == uid(o) && !del(o), drift(r, "object is not the original managed resource"))
	}
}
func (k *Kubernetes) Observe(ctx context.Context, t v.Target, bindings []BoundResource) (out Inspection, err error) {
	defer catch(&err)
	view, objects, pods, allowed := &workloadView{Kubernetes: k, target: t, objects: make(map[v.Resource]observedObject, len(bindings))}, []M{}, []M{}, map[string]bool{}
	for _, b := range bindings {
		if b.Target == t {
			r := b.Resource
			o, gerr := k.get(ctx, t, r)
			view.objects[r] = observedObject{o, b.UID, gerr}
			facts := M{"resource": r.String(), "expectedUid": b.UID}
			objects = append(objects, facts)
			if apierrors.IsNotFound(gerr) {
				facts["missing"] = true
			} else if check(gerr); b.UID == "" || uid(o) != b.UID {
				facts["uidChanged"] = true
			} else {
				facts["uid"], facts["resourceVersion"], allowed[b.UID] = b.UID, o.GetResourceVersion(), true
				switch r.Kind {
				case "Deployment":
					facts["status"] = deploymentFacts(o)
				case "ConfigMap":
					facts["digest"] = v.Digest(o.Object["data"])
				case "Service":
					facts["selector"], facts["ports"], facts["endpoints"] = field(o, "spec", "selector"), field(o, "spec", "ports"), k.endpoints(ctx, t, o)
				case "HTTPRoute":
					facts["rules"], facts["hostnames"], facts["parentRefs"], facts["accepted"] = field(o, "spec", "rules"), field(o, "spec", "hostnames"), field(o, "spec", "parentRefs"), routeAccepted(o)
				case "Ingress":
					facts["rules"], facts["class"] = field(o, "spec", "rules"), field(o, "spec", "ingressClassName")
				}
			}
		}
	}
	sets := k.podOwners(ctx, t, allowed, "")
	for i, list := 0, must(k.client(t, "Pod").List(ctx, metav1.ListOptions{})); i < len(list.Items) && len(pods) < 100; i++ {
		if o := &list.Items[i]; sets[owner(o, "ReplicaSet")] {
			pods = append(pods, M{"name": o.GetName(), "phase": field(o, "status", "phase"), "ready": podReady(o), "ip": field(o, "status", "podIP")})
		}
	}
	view.live = M{"resources": objects, "pods": pods, "podLimit": 100}
	return view, nil
}
func (k *Kubernetes) Stopped(ctx context.Context, t v.Target, op v.Operation) (ok bool, err error) {
	defer catch(&err)
	if c := op.Change; c != nil && c.Remove {
		o := k.getOpt(ctx, t, c.Resource)
		return c.UID != "" && uid(o) == c.UID && !del(o), nil
	} else if j := op.Job; j == nil {
		return true, nil
	} else if o := k.getOpt(ctx, t, res("Job", j.Name)); o == nil {
		return j.Stopped && j.UID != "", nil
	} else {
		ensure(uid(o) == j.UID && token(o) == op.ID, v.Err(409, "UID_CHANGED", "Job UID or marker changed"))
		return stoppedJob(o, must(k.jobPods(ctx, t, j.Name, j.UID))), nil
	}
}
func (k *Kubernetes) AdoptionCandidate(ctx context.Context, app v.Application, slot v.Slot) (out *v.AdoptionCandidate, err error) {
	defer catch(&err)
	if dep := k.getOpt(ctx, app.Target, res("Deployment", slot.Deployment)); unowned(dep, app.Target.App) {
		if c := container(dep, app.Container, false); c != nil {
			return &v.AdoptionCandidate{Slot: slot, UID: uid(dep), Image: at[string](c, "image"), Replicas: int(integer(dep, "spec", "replicas")), Ready: depReady(dep) && field(dep, "spec", "paused") != true}, nil
		}
	}
	return nil, nil
}
func (k *Kubernetes) InspectAdoption(ctx context.Context, app v.Application, version string) (ref v.VersionRef, err error) {
	defer catch(&err)
	var dep *obj
	for _, slot := range app.Slots {
		if o := k.getOpt(ctx, app.Target, res("Deployment", slot.Deployment)); o != nil {
			ensure(dep == nil, adoptErr(res("Deployment", slot.Deployment), "the other slot must be empty"))
			dep, ref.Slot = o, slot
		}
	}
	ensure(dep != nil, v.Err(409, "ADOPTION_CONFLICT", "expected one live Deployment in a declared slot"))
	ensure(k.getOpt(ctx, app.Target, res("Service", app.PreviewService)) == nil, adoptErr(res("Service", app.PreviewService), "preview Service must be absent"))
	c := container(dep, app.Container, true)
	for _, art := range app.Versions {
		if (version == "" || art.Version == version) && c["image"] == art.Image && int64(art.Replicas) == integer(dep, "spec", "replicas") {
			ensure(ref.Version == "", v.Err(409, "AMBIGUOUS_VERSION", "select the matching releaseVersion explicitly"))
			ref.Version, ref.Image, ref.Replicas, ref.ConfigMap, ref.ArtifactDigest, ref.ConfigDigest = art.Version, art.Image, art.Replicas, art.ConfigMap, v.Digest(art), pick(art.ConfigMap != "", v.Digest(art.Config), "")
		}
	}
	ensure(ref.Version != "", v.Err(409, "ARTIFACT_MISMATCH", "register a version matching the live image and replica count"))
	ensure(ref.Replicas <= app.Risk.MaxReplicas, v.Err(409, "REPLICA_LIMIT", "live replica count exceeds the application limit"))
	ref.Adopted = k.inspectOriginal(ctx, app, ref, dep, nil)
	return ref, nil
}
func (k *Kubernetes) checkOriginal(ctx context.Context, app v.Application, ref v.VersionRef, report *stableCheck) {
	for _, b := range ref.Adopted.Resources {
		_, state, ok := k.bindingOf(ctx, app.Target, b.Resource)
		ensure(ok && state.UID == b.UID, drift(b.Resource, "adopted resource ownership changed"))
	}
	ensure(v.Digest(k.inspectOriginal(ctx, app, ref, k.mustGet(ctx, app.Target, res("Deployment", ref.Slot.Deployment)), report)) == v.Digest(ref.Adopted), v.Err(409, "RESOURCE_DRIFT", "adopted resources changed since confirmation"))
}
func (k *Kubernetes) inspectOriginal(ctx context.Context, app v.Application, ref v.VersionRef, dep *obj, report *stableCheck) *v.Adoption {
	t, state := app.Target, &v.Adoption{}
	add := func(r v.Resource, o *obj) *obj {
		ensure(unowned(o, t.App) && o.GetUID() != "", adoptErr(r, "resource is missing, deleting, foreign-owned or labelled for another target"))
		state.Resources = append(state.Resources, baseline(r, o))
		return o
	}
	load := func(kind, name string) *obj { return add(res(kind, name), k.getOpt(ctx, t, res(kind, name))) }
	d := res("Deployment", ref.Slot.Deployment)
	add(d, dep)
	ensure(depReady(dep) && field(dep, "spec", "paused") != true, adoptErr(d, "Deployment must be ready and unpaused"))
	for key, want := range map[string]string{appLabel: t.App, trackLabel: ref.Slot.Track, instanceLabel: d.Name} {
		label := textAt(dep, "spec", "template", "metadata", "labels", key)
		ensure(label == "" || label == want, adoptErr(d, "Pod labels conflict with the declared slot"))
	}
	fields := desired(dep, t, v.Action{Type: "deploy", Name: d.Name, Image: ref.Image, Container: app.Container, Replicas: &ref.Replicas, Port: app.Port, Track: ref.Slot.Track, ConfigMap: ref.ConfigMap, Secret: app.Secret}, "", false)
	delete(fields, "track")
	delete(fields, "application")
	ensure(tryErr(func() { compare(dep, app.Container, fields) }) == nil, adoptErr(d, "container, port or configuration differs from the selected version"))
	svc, sr := load("Service", app.Service), res("Service", app.Service)
	sel, port, cp := mapAt(svc, "spec", "selector"), one(mapAt(svc, "spec"), "ports", false), one(container(dep, app.Container, false), "ports", false)
	ensure(len(sel) > 0 && isClusterIP(svc) && port != nil && cp != nil && port["protocol"] == "TCP" && cp["protocol"] == "TCP" && valueInt(port["port"]) == app.PublicPort() && (port["targetPort"] != nil && port["targetPort"] == cp["name"] || valueInt(port["targetPort"]) == app.Port), adoptErr(sr, "Service selector, type or port does not match the application"))
	pods, selected := k.selectedPods(ctx, t, sel, uid(dep))
	if report != nil {
		report.runningPods(pods, selected)
	}
	ensure(len(pods) == ref.Replicas, adoptErr(sr, "Service does not exclusively select all replicas"))
	k.verifyEndpoints(ctx, t, svc, ref.Replicas, pods, app.Port)
	state.ServiceSelectorDigest = v.Digest(sel)
	ensure(ref.ConfigMap == "" || matchesConfig(load("ConfigMap", ref.ConfigMap), ref.ConfigDigest), adoptErr(d, "need the matching immutable ConfigMap"))
	if rt := app.Route; rt != nil {
		route := load("HTTPRoute", rt.Name)
		check(k.GatewayStatus(ctx, t, rt.Gateway))
		stableRoute(app, route)
	}
	slot := pick(app.Slots[0] == ref.Slot, app.Slots[1], app.Slots[0])
	cloneSlot(dep, svc, t, v.Action{Type: "deploy", Name: slot.Deployment, Track: slot.Track, Container: app.Container, Port: app.Port})
	return state
}
func cloneSlot(dep, svc *obj, t v.Target, a v.Action) *obj {
	r := res("Deployment", dep.GetName())
	var selector metav1.LabelSelector
	ensure(runtime.DefaultUnstructuredConverter.FromUnstructured(mapAt(dep, "spec", "selector"), &selector) == nil && len(selector.MatchLabels) > 0 && len(selector.MatchExpressions) == 0, adoptErr(r, "only matchLabels Deployment selectors are supported"))
	template, found, terr := unstructured.NestedMap(dep.Object, "spec", "template")
	vols, _, _ := unstructured.NestedSlice(template, "spec", "volumes")
	ensure(terr == nil && found && !slices.ContainsFunc(vols, func(raw any) bool { return as[M](raw)["persistentVolumeClaim"] != nil || as[M](raw)["hostPath"] != nil }), adoptErr(r, "missing Pod template or shared persistent/host volumes"))
	svcLabels, ok, _ := unstructured.NestedStringMap(svc.Object, "spec", "selector")
	labelsMap, _, _ := unstructured.NestedStringMap(template, "metadata", "labels")
	ensure(ok && len(svcLabels) > 0 && len(labelsMap) > 0, adoptErr(r, "missing Service selector or Pod labels"))
	maps.DeleteFunc(labelsMap, func(k, _ string) bool {
		_, a := selector.MatchLabels[k]
		_, b := svcLabels[k]
		return a || b
	})
	labelsMap[appLabel], labelsMap[trackLabel], labelsMap[instanceLabel] = t.App, a.Track, a.Name
	ensure(!labels.SelectorFromSet(selector.MatchLabels).Matches(labels.Set(labelsMap)) && !labels.SelectorFromSet(svcLabels).Matches(labels.Set(labelsMap)), adoptErr(r, "candidate would overlap the live selectors"))
	check(unstructured.SetNestedStringMap(template, labelsMap, "metadata", "labels"))
	next := initial(t, a)
	next.Object["spec"].(M)["template"] = template
	return next
}
func (k *Kubernetes) newObject(ctx context.Context, t *Task) *obj {
	if t.Action.Type != "deploy" || t.Release == nil || t.Release.Stable == nil || t.Release.Stable.Adopted == nil {
		return initial(t.Target, t.Action)
	}
	found := map[string]*obj{}
	for _, b := range t.Release.Stable.Adopted.Resources {
		if b.Resource.Kind == "Deployment" || b.Resource.Kind == "Service" {
			o := k.mustGet(ctx, t.Target, b.Resource)
			ensure(baseline(b.Resource, o) == b && !del(o) && metav1.GetControllerOf(o) == nil, drift(b.Resource, "adoption baseline changed"))
			k.owned(ctx, t.Target, b.Resource, o)
			found[b.Resource.Kind] = o
		}
	}
	ensure(found["Deployment"] != nil && found["Service"] != nil, errors.New("missing adoption baseline"))
	return cloneSlot(found["Deployment"], found["Service"], t.Target, t.Action)
}
func (k *Kubernetes) originalOwner(ctx context.Context, t v.Target, r v.Resource, id string, sel M) string {
	if _, s, ok := k.bindingOf(ctx, t, r); ok && id != "" && len(sel) > 0 && s.UID == id && s.Original != nil && s.Original.SelectorDigest == v.Digest(sel) && s.Original.DeploymentUID != "" {
		return s.Original.DeploymentUID
	}
	ensure(false, v.Err(409, "INVALID_BACKEND", "expected the managed or the verified original selector for this Service"))
	return ""
}
func (k *Kubernetes) servicePods(ctx context.Context, t v.Target, r v.Resource, id string, sel M) map[string]bool {
	ownerUID := ""
	if sel[appLabel] != t.App || sel[trackLabel] == nil {
		ownerUID = k.originalOwner(ctx, t, r, id, sel)
	}
	ready, _ := k.selectedPods(ctx, t, sel, ownerUID)
	return ready
}
func (k *Kubernetes) VerifyGate(ctx context.Context, r *v.Run) (err error) {
	defer catch(&err)
	ready := workflow.Latest(r, "ready")
	ensure(workflow.Done(ready), v.Err(409, "NOT_READY", "candidate readiness is missing"))
	k.verifyReadiness(ctx, &v.Run{Target: r.Target, Steps: []v.Attempt{*ready}})
	for i := len(r.Steps) - 1; i >= 0; i-- {
		if a := &r.Steps[i]; !a.Manual && a.UndoOf == "" && a.State == v.Succeeded && (a.Type == "traffic" || a.StepID == "switch") {
			j := workflow.Index(r.Plan, a.StepID)
			ensure(j >= 0 && a.Change != nil && k.routeReadyNow(ctx, &Task{Target: r.Target, Action: r.Plan.Steps[j].Action, DrainRoute: a.Change, Protect: r.Plan.Protect, Baselines: PendingBaselines(r)}), v.Err(409, "NOT_READY", "routing or backend readiness changed while waiting"))
			return nil
		}
	}
	return v.Err(409, "NOT_READY", "no applied route for the waiting decision")
}
func (k *Kubernetes) owned(ctx context.Context, t v.Target, r v.Resource, o *obj) {
	_, s, ok := k.bindingOf(ctx, t, r)
	ensure(ok && s.UID != "" && s.UID == uid(o) && !del(o), drift(r, "object is not the original managed resource"))
}
func matchesConfig(o *obj, d string) bool {
	return o.Object["immutable"] == true && o.Object["binaryData"] == nil && v.Digest(o.Object["data"]) == d
}
func (k *Kubernetes) VerifyConfig(ctx context.Context, t v.Target, ref v.VersionRef) string {
	r := res("ConfigMap", ref.ConfigMap)
	if o, err := k.get(ctx, t, r); err != nil {
		return pick(apierrors.IsNotFound(err), "CONFIG_MISSING", "CONFIG_UNAVAILABLE")
	} else if tryErr(func() { k.owned(ctx, t, r, o) }) != nil {
		return "CONFIG_OWNERSHIP_CHANGED"
	} else {
		return pick(matchesConfig(o, ref.ConfigDigest), "Available", "CONFIG_MISMATCH")
	}
}
func (k *Kubernetes) ReuseConfig(ctx context.Context, t v.Target, art v.Artifact) (ok bool, err error) {
	defer catch(&err)
	if art.ConfigMap != "" {
		if r, o := res("ConfigMap", art.ConfigMap), k.getOpt(ctx, t, res("ConfigMap", art.ConfigMap)); o != nil {
			k.owned(ctx, t, r, o)
			ensure(matchesConfig(o, v.Digest(art.Config)), drift(r, "registered config differs from the retained immutable version"))
			return true, nil
		}
	}
	return false, nil
}
func (k *Kubernetes) CheckStable(c context.Context, a v.Application, r v.VersionRef) error {
	return (&workloadView{Kubernetes: k}).CheckStable(c, a, r)
}
func (k *workloadView) CheckStable(ctx context.Context, app v.Application, ref v.VersionRef) (err error) {
	defer catch(&err)
	if ref.Adopted != nil {
		k.Kubernetes.checkOriginal(ctx, app, ref, nil)
		return nil
	}
	t := app.Target
	load := func(r v.Resource) *obj {
		o, gerr := k.get(ctx, t, r)
		ensure(!apierrors.IsNotFound(gerr), drift(r, "stable resource disappeared"))
		check(gerr)
		k.owned(ctx, t, r, o)
		return o
	}
	for _, a := range workflow.StableActions(app, ref)[:2] {
		o := load(a.Resource())
		compare(o, a.Container, desired(o, t, a, "", false))
		if a.Type == "deploy" {
			ensure(depReady(o), drift(a.Resource(), "stable Deployment is not ready"))
		} else {
			k.readyService(ctx, t, o, app.MinReady)
		}
	}
	ensure(ref.ConfigMap == "" || matchesConfig(load(res("ConfigMap", ref.ConfigMap)), ref.ConfigDigest), drift(res("ConfigMap", ref.ConfigMap), "stable configuration changed"))
	if rt := app.Route; rt != nil {
		stableRoute(app, load(res("HTTPRoute", rt.Name)))
	}
	return nil
}
func stableRoute(app v.Application, route *obj) {
	rt, zero := app.Route, 0
	want := routePatch(nil, v.Action{Type: "traffic", Name: rt.Name, Port: app.PublicPort(), Host: rt.Host, Path: rt.Path, Traffic: &v.Traffic{Gateway: rt.Gateway, StableService: app.Service, CandidateService: app.PreviewService, Percent: &zero}}, true)
	ensure(routeAccepted(route) && sameBaseline(values(route, "", want), want), drift(res("HTTPRoute", rt.Name), "expected an accepted route to the official Service"))
}
func (x *stableCheck) diff(bad bool, r v.Resource, o *obj, key string, want, got any, repairable, health bool) {
	if bad {
		x.Differences = append(x.Differences, v.Difference{Resource: r, UID: uid(o), Field: key, Expected: displayField(key, want), Actual: displayField(key, got), Fingerprint: v.Digest([]any{want, got}), Repairable: repairable, HealthOnly: health})
		if health {
			x.Health = "Unhealthy"
		} else {
			x.Status = "Drifted"
		}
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
			if m := as[M](raw); m["configMapRef"] != nil {
				names = append(names, fmt.Sprint(at[M](m, "configMapRef")["name"]))
			} else if m["secretRef"] != nil {
				names = append(names, "[secret reference]")
			}
		}
		value = pick(len(names) == 0, "none", strings.Join(names, ","))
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
		value = pick(len(refs) > 0, any(strings.Join(refs, ",")), value)
	}
	switch value.(type) {
	case string, int, int32, int64, bool:
		if text := fmt.Sprint(value); len(text) <= 384 {
			return text
		}
	}
	return "sha256:" + v.Digest(value)
}
func unprefixedConfig(c M) (name string) {
	for _, raw := range at[[]any](c, "envFrom") {
		if e := as[M](raw); (e["prefix"] == nil || e["prefix"] == "") && e["configMapRef"] != nil {
			if name != "" {
				return "[multiple]"
			}
			name = at[string](at[M](e, "configMapRef"), "name")
		}
	}
	return name
}
func (x *stableCheck) runningPods(ready map[string]bool, pods []obj) {
	type rev struct{ image, config string }
	counts, mismatched, app, ref := map[rev]v.PodVersion{}, 0, x.app, x.ref
	for i := range pods {
		if p := &pods[i]; !del(p) {
			var g rev
			if cs := sliceAt(p, "spec", "containers"); len(cs) > 0 {
				if idx := slices.IndexFunc(cs, func(item any) bool { return as[M](item)["name"] == app.Container }); idx >= 0 {
					c := as[M](cs[idx])
					g.image, g.config = at[string](c, "image"), unprefixedConfig(c)
				}
			}
			mismatched += pick(g.image != ref.Image || g.config != ref.ConfigMap, 1, 0)
			c := counts[g]
			c.Image, c.ConfigMap, c.Replicas, c.Ready = displayField("image", g.image), g.config, c.Replicas+1, c.Ready+pick(ready[uid(p)], 1, 0)
			counts[g] = c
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
		x.diff(true, res("Deployment", ref.Slot.Deployment), x.dep, "runningPodMismatch", 0, mismatched, false, !x.ready || x.ObservedImage != ref.Image || x.ObservedConfig != ref.ConfigMap)
		x.Health, x.ready = "Unhealthy", false
	}
}
func (k *Kubernetes) ObserveStable(ctx context.Context, app v.Application, ref v.VersionRef) (out v.Inspection, err error) {
	defer catch(&err)
	return k.observeStable(ctx, app, ref).Inspection, nil
}
func (k *Kubernetes) observeStable(ctx context.Context, app v.Application, ref v.VersionRef) stableCheck {
	x := stableCheck{k: k, app: app, ref: ref, Inspection: v.Inspection{Status: "Healthy", Health: "Healthy", Differences: []v.Difference{}}, gateway: true}
	if ref.ConfigMap != "" {
		if r, cfg := res("ConfigMap", ref.ConfigMap), x.load(ctx, res("ConfigMap", ref.ConfigMap)); cfg != nil {
			x.diff(cfg.Object["immutable"] != true, r, cfg, "immutable", true, false, false, false)
			d := v.Digest(pick[any](cfg.Object["binaryData"] != nil, []any{cfg.Object["data"], cfg.Object["binaryData"]}, cfg.Object["data"]))
			x.diff(d != ref.ConfigDigest, r, cfg, "configDigest", ref.ConfigDigest, d, false, false)
		}
	}
	for _, a := range workflow.StableActions(app, ref) {
		r := a.Resource()
		o := x.load(ctx, r)
		if o == nil {
			continue
		}
		switch a.Type {
		case "deploy":
			replicas := int(integer(o, "spec", "replicas"))
			x.dep, x.ready, x.ObservedReplicas = o, depReady(o) && field(o, "spec", "paused") != true && replicas >= app.MinReady, &replicas
			if c := container(o, a.Container, false); c != nil {
				img, cfg := at[string](c, "image"), unprefixedConfig(c)
				x.ObservedImage, x.ObservedConfig = pick(len(img) > 384, displayField("image", img), img), cfg
				x.ObservedVersion = pick(x.ObservedImage == ref.Image && cfg == ref.ConfigMap, ref.Version, "")
				x.diff(ref.Adopted == nil && slices.ContainsFunc(at[[]any](c, "envFrom"), func(raw any) bool {
					e := as[M](raw)
					return e["configMapRef"] != nil && ref.ConfigMap == "" || e["secretRef"] != nil && app.Secret == ""
				}), r, o, "extraConfiguration", "none", "unmanaged reference", false, false)
			}
			x.diff(!x.ready, r, o, "readiness", "ready", "not ready", false, true)
			x.diff(field(o, "spec", "paused") == true, r, o, "paused", false, true, false, false)
		case "service":
			if ref.Adopted != nil {
				if err := tryErr(func() { x.k.checkOriginal(ctx, app, ref, &x) }); err == nil {
					x.serving = true
				} else {
					ensure(isFault(err) || apierrors.IsNotFound(err), err)
					x.diff(true, r, o, "adoptedReadiness", "confirmed", "unverified", false, true)
				}
				continue
			}
			x.diff(!isClusterIP(o), r, o, "routing", "ready ClusterIP", "unsupported service", false, false)
		case "traffic":
			x.diff(!routeAccepted(o), r, o, "accepted", true, false, false, true)
			if err := x.k.GatewayStatus(ctx, app.Target, app.Route.Gateway); err != nil {
				ensure(isFault(err), err)
				x.gateway = false
				x.diff(true, res("Gateway", app.Route.Gateway), nil, "programmed", true, false, false, true)
			}
		}
		var want, got v.Patch
		if tryErr(func() {
			want = desired(o, app.Target, a, "", a.Type == "traffic")
			if ref.Adopted != nil && a.Type == "deploy" {
				delete(want, "track")
				delete(want, "application")
			}
			got = values(o, a.Container, want)
		}) != nil {
			x.diff(true, r, o, "definition", "stable fields", "unsupported structure", false, false)
			continue
		} else if a.Type == "traffic" && sameBaseline(got, want) {
			continue
		}
		changed := v.Patch{}
		for _, key := range differentFields(want, got) {
			x.diff(true, r, o, key, want[key], got[key], ref.Adopted == nil && key != "hostnames" && key != "parentRefs" && key != "application" && (key != "rules" || dedicatedRoute(o, a)), false)
			changed[key] = want[key]
		}
		if len(changed) > 0 {
			x.changes = append(x.changes, correction{o, a, changed})
		}
		if a.Type == "service" {
			if x.dep != nil {
				serr := tryErr(func() {
					pods, live := x.k.selectedPods(ctx, app.Target, as[M](want["selector"]), uid(x.dep))
					x.runningPods(pods, live)
					if len(changed) == 0 {
						x.k.verifyEndpoints(ctx, app.Target, o, app.MinReady, pods, app.Port)
					}
				})
				ensure(serr == nil || isFault(serr), serr)
				x.diff(isFault(serr, "FOREIGN_BACKEND"), r, o, "backendOwnership", "stable deployment", "unverified owners or ports", false, false)
				x.serving = serr == nil && len(changed) == 0
			}
			x.diff(!x.serving, r, o, "endpoints", "ready stable backends", "unverified", false, true)
		}
	}
	x.Status = pick(x.Status == "Healthy", x.Health, x.Status)
	return x
}
func (x *stableCheck) load(ctx context.Context, r v.Resource) *obj {
	t, live := x.app.Target, x.k.getOpt(ctx, x.app.Target, r)
	if live == nil {
		x.diff(true, r, nil, "presence", "present", "missing", false, false)
		x.Health = "Unhealthy"
		return nil
	} else if err := tryErr(func() { x.k.owned(ctx, t, r, live) }); err != nil {
		ensure(isFault(err, "RESOURCE_DRIFT"), err)
		x.diff(true, r, live, "ownership", "bound UID", "missing or replaced", false, false)
		x.Health = "Unhealthy"
		return nil
	}
	x.diff(!unowned(live, t.App), r, live, "ownership", "managed", "foreign controller or label", false, false)
	if x.ref.Adopted != nil {
		cur := baseline(r, live)
		x.diff(!slices.Contains(x.ref.Adopted.Resources, cur), r, live, "adoptedFingerprint", "confirmed baseline", cur.Digest, false, false)
	}
	return live
}
func (k *Kubernetes) RepairStable(ctx context.Context, app v.Application, ref v.VersionRef, preview v.Inspection, marker string, beforeWrite func() error) (out *v.Inspection, err error) {
	defer catch(&err)
	x := k.observeStable(ctx, app, ref)
	for _, diff := range x.Differences {
		ensure(diff.HealthOnly || diff.Repairable && slices.Contains(preview.Differences, diff), v.Err(409, "PREVIEW_STALE", "drift changed during repair"))
	}
	if len(x.changes) == 0 {
		if x.Status == "Healthy" {
			check(k.CheckStable(ctx, app, ref))
			return &x.Inspection, nil
		}
		return nil, nil
	}
	c := x.changes[0]
	if c.action.Type != "deploy" && !x.ready || c.action.Type == "traffic" && (!x.serving || !x.gateway) || c.action.Type == "service" && len(must(k.podsForSelector(ctx, app.Target, M{appLabel: app.Target.App, trackLabel: ref.Slot.Track}, uid(x.dep)))) < app.MinReady {
		return nil, nil
	}
	ensure(marker != "" && token(c.live) != marker, v.Err(409, "REPAIR_CONFLICT", "the resource drifted again after a repair attempt"))
	o := c.live.DeepCopy()
	apply(o, c.action.Container, c.patch)
	ensure(o.GetResourceVersion() != "" && o.GetUID() != "", drift(c.action.Resource(), "unversioned object"))
	check(beforeWrite())
	setMarker(o, marker)
	if _, uerr := k.client(app.Target, c.action.Resource().Kind).Update(ctx, o, metav1.UpdateOptions{FieldManager: "agentcd"}); uerr != nil && definitive(uerr) && !apierrors.IsConflict(uerr) {
		return nil, v.Err(409, "REPAIR_REJECTED", "Kubernetes rejected the stable correction")
	}
	return nil, nil
}
func (k *Kubernetes) Preview(ctx context.Context, p *v.Preview) (err error) {
	defer catch(&err)
	x, services := projection{k, p, map[v.Resource]*obj{}, map[v.Resource]v.BindingState{}, map[v.Resource]bool{}, nil}, map[string]bool{}
	check(store.Walk(ctx, k.DB, store.Bindings, func(row store.Record) error {
		var b v.Binding
		var s v.BindingState
		if err := row.Decode(&b, &s); err != nil || b.Target.Namespace != p.Target.Namespace {
			return err
		} else if b.Target != p.Target {
			x.conflicts[b.Resource] = true
		} else {
			x.bindings[b.Resource] = s
			putIf(services, b.Resource.Kind == "Service" && s.UID != "", b.Resource.Name, true)
		}
		return nil
	}))
	if g := p.Plan.Protect; g != nil {
		services[g.Service] = true
		x.try("", func() {
			svc := x.load(ctx, res("Service", g.Service))
			ensure(svc != nil, v.Err(409, "MISSING_BASELINE", "protected Service %s must already exist", g.Service))
			k.readyService(ctx, p.Target, svc, g.MinReady)
		})
	}
	x.services = slices.Sorted(maps.Keys(services))
	for i, s := range p.Plan.Steps {
		x.try(s.ID, func() { x.step(ctx, s, &p.Impacts[i]) })
	}
	return nil
}
func (x *projection) try(id string, fn func()) {
	err := tryErr(fn)
	var f *v.Error
	switch {
	case err == nil:
	case errors.As(err, &f) && f.Status < 500:
		x.report.Add(id, "block", f.Code, f.Message)
	case apierrors.IsNotFound(err):
		x.report.Add(id, "block", "NOT_FOUND", "resource not found")
	case apierrors.IsForbidden(err):
		x.report.Add(id, "block", "FORBIDDEN", "Kubernetes denied access to the referenced resource")
	default:
		check(err)
	}
}
func (x *projection) load(ctx context.Context, r v.Resource) *obj {
	if o, ok := x.live[r]; ok {
		return o
	}
	ensure(!x.conflicts[r], v.Err(409, "OWNERSHIP_CONFLICT", "%s is bound to another application", r))
	o := x.k.getOpt(ctx, x.report.Target, r)
	ensure(!(x.bindings[r].UID != "" && uid(o) != x.bindings[r].UID || o != nil && x.bindings[r].RetiredUID != ""), drift(r, "resource was removed or replaced"))
	if p := x.report.Plan; p.Protect != nil && r.Kind == "Service" && p.Protect.Service == r.Name || slices.ContainsFunc(p.Steps, func(s v.Step) bool { return referencesObject(s.Action, r) }) {
		x.report.Baselines = append(x.report.Baselines, baseline(r, o))
	}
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
	if a.ConfigMap != "" {
		cfg := x.load(ctx, res("ConfigMap", a.ConfigMap))
		ensure(cfg != nil, v.Err(409, "MISSING_CONFIG", "%s must exist before the workload references it", res("ConfigMap", a.ConfigMap)))
		im.ConfigDigest = v.Digest(cfg.Object["data"])
	}
	if a.Traffic != nil {
		x.load(ctx, res("Gateway", a.Traffic.Gateway))
		check(x.k.GatewayStatus(ctx, p.Target, a.Traffic.Gateway))
	}
	o := x.load(ctx, r)
	if p.Release != nil && !a.ReadOnly() && o != nil && token(o) != "<preview>" {
		x.k.owned(ctx, p.Target, r, o)
	}
	if a.ReadOnly() {
		ensure(o != nil, v.Err(404, "NOT_FOUND", "%s is not present at this step", r))
		im.UID = uid(o)
		return
	}
	task, live, missing := &Task{Target: p.Target, Release: p.Release, Action: a, Op: v.Operation{ID: "<operation-id>"}}, o, o == nil
	if missing {
		o = x.k.newObject(ctx, task)
	}
	c := propose(task, r, o, missing)
	im.Effect, im.Recovery, im.Before, im.After, im.UID = pick(c.Created, "create", "update"), pick(c.Created, pick(r.Kind == "ConfigMap", "retained", "removeIfUnchanged"), "restoreFields"), c.Before, c.After, c.UID
	switch r.Kind {
	case "Deployment":
		for _, name := range x.services {
			svc := x.load(ctx, res("Service", name))
			if svc == nil || len(mapAt(svc, "spec", "selector")) == 0 {
				continue
			}
			sel, adoptedUID := mapAt(svc, "spec", "selector"), ""
			if orig := x.bindings[res("Service", name)].Original; orig != nil {
				adoptedUID = orig.DeploymentUID
			}
			prot, managedSel := p.Plan.Protect != nil && p.Plan.Protect.Service == name, sel[appLabel] == p.Target.App && sel[trackLabel] != nil
			serving, joining := live != nil && (adoptedUID != "" && uid(live) == adoptedUID || matchesSelector(sel, mapAt(live, "spec", "template", "metadata", "labels"))), managedSel && im.After["track"] == sel[trackLabel]
			if !managedSel && adoptedUID == "" && !prot || !serving && !joining {
				continue
			}
			im.AffectedServices = append(im.AffectedServices, name)
			minReady, sev := 1, pick(prot, "block", "warning")
			if prot {
				minReady = p.Plan.Protect.MinReady
			}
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
		tr := a.Traffic
		im.AffectedServices = []string{tr.StableService, tr.CandidateService}
		if p.Plan.Protect != nil {
			ensure(!c.Created, v.Err(409, "MISSING_BASELINE", "establish the stable HTTPRoute before a protected canary"))
			if token(live) != "<preview>" {
				zero, base, initAct := 0, *tr, a
				base.Header, base.Percent, initAct.Traffic = nil, &zero, &base
				ensure(routeAccepted(live) && sameBaseline(c.Before, routePatch(nil, initAct, true)), v.Err(409, "UNSAFE_BASELINE", "expected an accepted stable-only HTTPRoute"))
			}
		}
		for _, name := range im.AffectedServices {
			if name != tr.CandidateService || *tr.Percent != 0 || tr.Header != nil {
				svc := x.load(ctx, res("Service", name))
				ensure(svc != nil, v.Err(409, "MISSING_BACKEND", "Service %s must exist before switching", name))
				x.k.serviceBackend(ctx, svc, p.Target, a.Port)
			}
		}
	}
	if !c.Created {
		o = o.DeepCopy()
	}
	apply(o, c.Container, c.After)
	setMarker(o, "<preview>")
	x.live[r] = o
}
