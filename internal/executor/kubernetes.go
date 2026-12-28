// Package executor dispatches one durable attempt. A recovered attempt with
// Sent=true must only be observed, never blindly issued again.
package executor

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"math"
	"reflect"
	"slices"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/policy"
	"agentcd/internal/store"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	kjson "sigs.k8s.io/json"
)

const opAnnotation, appLabel, trackLabel, instanceLabel, restartAnnotation = "agentcd.io/operation", "agentcd.io/app", "agentcd.io/track", "agentcd.io/workload", "agentcd.io/restarted-by"

type (
	obj  = unstructured.Unstructured
	M    = map[string]any
	Task struct {
		Release    *v.ReleaseRecord
		Baselines  []v.Baseline
		Target     v.Target
		Actor      string
		Action     v.Action
		Undo       *v.Change
		Expected   *v.Run
		Protect    *v.Availability
		DrainRoute *v.Change
		Grant      policy.Grant
		Op         v.Operation
		ProbeOnly  bool
		Checkpoint func(v.Operation) (bool, error)
		discard    func(context.Context) error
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
	abandonErr struct{ err error }
	partialErr struct {
		err   error
		facts M
	}
)

var resources = map[string]schema.GroupVersionResource{
	"Deployment":    {Group: "apps", Version: "v1", Resource: "deployments"},
	"ConfigMap":     {Version: "v1", Resource: "configmaps"},
	"Service":       {Version: "v1", Resource: "services"},
	"HTTPRoute":     {Group: "gateway.networking.k8s.io", Version: "v1", Resource: "httproutes"},
	"Gateway":       {Group: "gateway.networking.k8s.io", Version: "v1", Resource: "gateways"},
	"Ingress":       {Group: "networking.k8s.io", Version: "v1", Resource: "ingresses"},
	"Job":           {Group: "batch", Version: "v1", Resource: "jobs"},
	"Pod":           {Version: "v1", Resource: "pods"},
	"ReplicaSet":    {Group: "apps", Version: "v1", Resource: "replicasets"},
	"EndpointSlice": {Group: "discovery.k8s.io", Version: "v1", Resource: "endpointslices"},
}

func (t *Task) Abandon(ctx context.Context) {
	if t.discard == nil {
		return
	}
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	if t.discard(cleanup) != nil {
		slog.Warn("unused resource claim retained", "operation", t.Op.ID)
	}
	t.discard = nil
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
func must[T any](x T, err error) T {
	if err != nil {
		panic(failErr{err})
	}
	return x
}
func check(err error) {
	if err != nil {
		panic(failErr{err})
	}
}
func ensure(ok bool, err error) {
	if !ok {
		panic(failErr{err})
	}
}
func ensureUnk(ok bool, msg string) {
	if !ok {
		panic(unknownErr(msg))
	}
}
func pick[T any](c bool, a, b T) T {
	if c {
		return a
	}
	return b
}
func as[T any](x any) (z T) { z, _ = x.(T); return z }
func at[T any](m M, k string) (z T) {
	if m != nil {
		z, _ = m[k].(T)
	}
	return z
}
func isFault(err error, codes ...string) bool {
	var f *v.Error
	return errors.As(err, &f) && (len(codes) == 0 || slices.Contains(codes, f.Code))
}
func isCtxErr(err error) bool {
	return errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
}
func Fail(op *v.Operation, err error) {
	op.State, op.Retryable = v.Failed, false
	var f *v.Error
	switch {
	case errors.As(err, &f):
		op.Code, op.Message, op.Retryable = f.Code, f.Message, f.Retryable
	case errors.Is(err, context.Canceled):
		op.State, op.Code, op.Message = v.Cancelled, "CANCELLED", "operation cancelled"
	case errors.Is(err, context.DeadlineExceeded):
		op.Code, op.Message, op.Retryable = "TIMEOUT", "operation deadline exceeded", true
	case apierrors.IsNotFound(err):
		op.Code, op.Message, op.Retryable = "NOT_FOUND", "resource not found", true
	case apierrors.IsForbidden(err), apierrors.IsUnauthorized(err):
		op.Code, op.Message = "FORBIDDEN", "Kubernetes denied the operation"
	case apierrors.IsConflict(err), apierrors.IsAlreadyExists(err):
		op.Code, op.Message = "RESOURCE_CONFLICT", "resource changed concurrently"
	case apierrors.IsInvalid(err), apierrors.IsBadRequest(err):
		op.Code, op.Message = "INVALID_RESOURCE", "Kubernetes rejected the resource definition"
	default:
		op.Code, op.Message, op.Retryable = "EXECUTOR_UNAVAILABLE", "executor unavailable", true
	}
}
func Unknown(op *v.Operation, reason string) {
	op.State, op.Code, op.Message, op.Retryable = v.Unknown, "RESULT_UNKNOWN", reason, false
}
func Succeed(op *v.Operation, facts map[string]any) {
	op.State, op.Code, op.Message, op.Retryable, op.Result = v.Succeeded, "", "", false, facts
}
func definitive(err error) bool {
	return apierrors.IsConflict(err) || apierrors.IsInvalid(err) || apierrors.IsAlreadyExists(err) || apierrors.IsForbidden(err) ||
		apierrors.IsUnauthorized(err) || apierrors.IsBadRequest(err) || apierrors.IsNotFound(err) || apierrors.IsTooManyRequests(err)
}
func until(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}
func poll(ctx context.Context, interval time.Duration, fn func() (bool, error)) error {
	for {
		if done, err := fn(); done || err != nil {
			return err
		}
		if !until(ctx, interval) {
			return ctx.Err()
		}
	}
}
func runExec(ctx context.Context, t *Task, fn func() M) {
	defer func() {
		switch r := recover().(type) {
		case nil:
		case unknownErr:
			Unknown(&t.Op, string(r))
		case abandonErr:
			t.Abandon(ctx)
			Fail(&t.Op, r.err)
		case partialErr:
			Fail(&t.Op, r.err)
			t.Op.Result = r.facts
		case failErr:
			Fail(&t.Op, r.err)
		default:
			panic(r)
		}
	}()
	Succeed(&t.Op, fn())
}
func (k *Kubernetes) client(t v.Target, kind string) dynamic.ResourceInterface {
	return k.Client.Resource(resources[kind]).Namespace(t.Namespace)
}
func (k *Kubernetes) get(ctx context.Context, t v.Target, r v.Resource) (*obj, error) {
	return k.client(t, r.Kind).Get(ctx, r.Name, metav1.GetOptions{})
}
func field(o *obj, path ...string) any {
	val, _, _ := unstructured.NestedFieldNoCopy(o.Object, path...)
	return val
}
func integer(o *obj, path ...string) int64 {
	val, _, _ := unstructured.NestedInt64(o.Object, path...)
	return val
}
func textAt(o *obj, path ...string) string {
	val, _, _ := unstructured.NestedString(o.Object, path...)
	return val
}
func mapAt(o *obj, path ...string) M       { return as[M](field(o, path...)) }
func sliceAt(o *obj, path ...string) []any { return as[[]any](field(o, path...)) }
func token(o *obj) string                  { return o.GetAnnotations()[opAnnotation] }
func setMarker(o *obj, id string) {
	a := o.GetAnnotations()
	if a == nil {
		a = map[string]string{}
	}
	a[opAnnotation] = id
	o.SetAnnotations(a)
}
func toInt64(x any) (int64, bool) {
	switch n := x.(type) {
	case int64:
		return n, true
	case int:
		return int64(n), true
	case float64:
		return int64(n), !math.IsNaN(n) && !math.IsInf(n, 0) && math.Trunc(n) == n && n >= math.MinInt64 && n < 9223372036854775808
	case json.Number:
		i, err := n.Int64()
		return i, err == nil
	}
	if rv := reflect.ValueOf(x); rv.CanInt() {
		return rv.Int(), true
	} else if rv.CanUint() {
		u := rv.Uint()
		return int64(u), u <= math.MaxInt64
	}
	return 0, false
}
func valueInt(x any) int {
	if n, ok := toInt64(x); ok && n >= 0 && n <= math.MaxInt32 {
		return int(n)
	}
	return 0
}
func canonical(value any) any {
	if p, ok := value.(v.Patch); ok {
		value = M(p)
	}
	switch x := value.(type) {
	case nil, string, bool, int64, float64:
		return x
	case int:
		return int64(x)
	case int32:
		return int64(x)
	case M:
		if x == nil {
			return nil
		}
		out := make(M, len(x))
		for k, val := range x {
			out[k] = canonical(val)
		}
		return out
	case map[string]string:
		if x == nil {
			return nil
		}
		out := make(M, len(x))
		for k, val := range x {
			out[k] = val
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
func isNilVal(x any) bool {
	if x == nil {
		return true
	}
	if m, ok := x.(M); ok {
		return m == nil
	}
	s, ok := x.([]any)
	return ok && s == nil
}
func jsonEqual(a, b any) bool {
	if p, ok := a.(v.Patch); ok {
		a = M(p)
	}
	if p, ok := b.(v.Patch); ok {
		b = M(p)
	}
	if isNilVal(a) || isNilVal(b) {
		return isNilVal(a) && isNilVal(b)
	}
	switch x := a.(type) {
	case string, bool:
		return a == b
	case M:
		y, ok := b.(M)
		if !ok || len(x) != len(y) {
			return false
		}
		for k, v1 := range x {
			if v2, ok := y[k]; !ok || !jsonEqual(v1, v2) {
				return false
			}
		}
		return true
	case []any:
		y, ok := b.([]any)
		if !ok || len(x) != len(y) {
			return false
		}
		for i := range x {
			if !jsonEqual(x[i], y[i]) {
				return false
			}
		}
		return true
	}
	if i1, ok := toInt64(a); ok {
		i2, ok2 := toInt64(b)
		return ok2 && i1 == i2
	}
	if f1, ok := a.(float64); ok {
		f2, ok2 := b.(float64)
		return ok2 && f1 == f2
	}
	return v.Digest(a) == v.Digest(b)
}
func decodeBinding(ctx context.Context, db store.Store, t v.Target, r v.Resource) (rec store.Record, b v.Binding, s v.BindingState, err error) {
	if rec, err = db.Get(ctx, store.Bindings, r.BindingName(t.Namespace)); err == nil {
		err = rec.Decode(&b, &s)
	}
	return rec, b, s, err
}
func binding(ctx context.Context, db store.Store, t v.Target, c *v.Change, confirmed bool, proof *v.ConfigProof) (rec store.Record, err error) {
	defer catch(&err)
	r, uid := c.Resource, c.UID
	rec = must(store.Ensure(ctx, db, store.Bindings, r.BindingName(t.Namespace), v.Binding{Target: t, Resource: r}))
	var state v.BindingState
	check(rec.Decode(nil, &state))
	ensure((state.UID == "" || state.UID == uid) && (state.RetiredUID == "" || uid == "" || c.Created), v.Err(409, "UID_CHANGED", "%s was removed or replaced", r))
	if confirmed && uid != "" && state.UID == "" {
		rec = must(db.Update(ctx, store.Bindings, rec, v.BindingState{UID: uid, Config: proof}))
	}
	return rec, nil
}
func (k *Kubernetes) Prepare(ctx context.Context, t *Task) (err error) {
	defer catch(&err)
	a := t.Action
	if a.Type == "ready" || a.Type == "routeReady" {
		t.Op.ObservedUID = string(must(k.get(ctx, t.Target, a.Resource())).GetUID())
		return nil
	}
	if a.ReadOnly() {
		return nil
	}
	if a.Type == "job" {
		j := t.Grant.Job
		ensure(j != nil && j.Name == a.Template, v.Err(403, "FORBIDDEN", "missing Job template grant"))
		t.Op.Job = &v.JobStatus{Effect: policy.JobEffect(*j), Name: "ac-" + t.Op.ID, Image: j.Image, ScriptDigest: v.Hash(j.Script), Identity: j.ServiceAccount, Template: j.Name, Interpreter: j.Interpreter, Direct: j.Direct, RequireEvidence: t.Grant.RequireEvidence}
		return nil
	}
	r := a.Resource()
	if t.Undo != nil {
		r = t.Undo.Resource
	}
	ensure(r.Kind != "", v.Err(422, "INVALID_ACTION", "unknown resource"))
	o, gerr := k.get(ctx, t.Target, r)
	missing := apierrors.IsNotFound(gerr)
	if missing {
		o = must(k.newObject(ctx, t))
	} else {
		check(gerr)
	}
	change := must(propose(t, r, o, missing))
	check(k.checkRouting(ctx, t, change))
	claim := must(binding(ctx, k.DB, t.Target, change, false, nil))
	var state v.BindingState
	check(claim.Decode(nil, &state))
	if state.UID == "" && state.RetiredUID == "" {
		t.discard = func(ctx context.Context) error { return k.DB.Delete(ctx, store.Bindings, claim) }
	}
	t.Op.Change = change
	return nil
}
func propose(t *Task, r v.Resource, o *obj, missing bool) (change *v.Change, err error) {
	defer catch(&err)
	a := t.Action
	change = &v.Change{Resource: r, Marker: t.Op.ID, Container: a.Container, Created: missing}
	if a.DrainSeconds > 0 {
		change.Drain = &v.Drain{Seconds: a.DrainSeconds}
	}
	if missing {
		ensure(t.Undo == nil, drift(r, "object no longer exists"))
		ensure(slices.Contains([]string{"deploy", "config", "service", "ingress", "traffic"}, a.Type), apierrors.NewNotFound(resources[r.Kind].GroupResource(), r.Name))
	} else {
		ensure(o.GetDeletionTimestamp() == nil, drift(r, "deletion in progress"))
		change.UID, change.ResourceVersion = string(o.GetUID()), o.GetResourceVersion()
		ensure(o.GetLabels()[appLabel] == "" || o.GetLabels()[appLabel] == t.Target.App, v.Err(409, "OWNERSHIP_CONFLICT", "%s is labelled for a different app", r))
	}
	if old := t.Undo; old != nil {
		change.Container, change.Before, change.After = old.Container, old.After, old.Before
		ensure(old.UID == change.UID, drift(r, "UID changed"))
		check(compare(o, old.Container, old.After))
		if old.Created {
			change.After = nil
			if r.Kind != "ConfigMap" {
				ensure(old.CreatedDigest != "" && objectDigest(o) == old.CreatedDigest, drift(r, "created object changed, refusing removal"))
				change.CreatedDigest, change.Remove = old.CreatedDigest, true
			}
		}
	} else {
		if a.Type == "image" || a.Type == "deploy" || a.Type == "configure" {
			change.Container = at[string](must(containerMap(o, a.Container)), "name")
		}
		change.After = must(desired(o, t.Target, a, t.Op.ID, missing))
		if !missing {
			change.Before = must(values(o, a.Container, change.After))
		}
	}
	ensure(v.Size(change) <= v.MaxSnapshot, v.Err(422, "SNAPSHOT_TOO_LARGE", "managed fields of %s exceed %d bytes", r, v.MaxSnapshot))
	return change, nil
}
func (k *Kubernetes) Execute(ctx context.Context, t *Task, recovering bool) {
	switch t.Action.Type {
	case "job":
		k.job(ctx, t, recovering)
	case "drain":
		k.drain(ctx, t)
	case "routeReady":
		k.routeReady(ctx, t)
	case "ready", "observe":
		runExec(ctx, t, func() M { return k.execReadDeployment(ctx, t) })
	case "endpoints":
		runExec(ctx, t, func() M { return k.execReadEndpoints(ctx, t) })
	default:
		runExec(ctx, t, func() M { return k.execWrite(ctx, t, recovering) })
	}
}
func (k *Kubernetes) execWrite(ctx context.Context, t *Task, recovering bool) M {
	c := t.Op.Change
	ensureUnk(c != nil, "missing durable change record")
	if c.Remove {
		return k.execRemove(ctx, t, recovering)
	}
	if t.Undo != nil && t.Undo.Created {
		return M{"retained": true, "resource": c.Resource.String(), "uid": c.UID}
	}
	if recovering {
		return k.reconcile(ctx, t)
	}
	var o *obj
	var err error
	if c.Created {
		o, err = k.newObject(ctx, t)
	} else if o, err = k.get(ctx, t.Target, c.Resource); err == nil {
		if string(o.GetUID()) != c.UID || o.GetDeletionTimestamp() != nil {
			err = drift(c.Resource, "UID changed or deletion in progress")
		} else {
			err = compare(o, c.Container, c.Before)
		}
	}
	if err != nil {
		panic(abandonErr{err})
	}
	api, retryDep := k.client(t.Target, c.Resource.Kind), !c.Created && c.Resource.Kind == "Deployment"
	for tries := 1; ; tries++ {
		before := o
		if retryDep {
			o = before.DeepCopy()
		}
		if err = apply(o, c.Container, c.After); err == nil {
			err = k.checkRouting(ctx, t, c)
		}
		if err == nil && t.Expected != nil && (c.Resource.Kind == "Ingress" || c.Resource.Kind == "Service" || c.Resource.Kind == "HTTPRoute") {
			err = pick(t.Expected.Restore != nil, k.Verify, k.verifyReadiness)(ctx, t.Expected)
		}
		if err != nil {
			panic(abandonErr{err})
		}
		setMarker(o, t.Op.ID)
		if c.Created {
			o, err = api.Create(ctx, o, metav1.CreateOptions{FieldManager: "agentcd"})
		} else {
			o, err = api.Update(ctx, o, metav1.UpdateOptions{FieldManager: "agentcd"})
		}
		if !retryDep || !apierrors.IsConflict(err) || tries >= 3 {
			break
		}
		latest, rerr := k.get(ctx, t.Target, c.Resource)
		if rerr != nil || latest.GetDeletionTimestamp() != nil || latest.GetUID() != before.GetUID() || latest.GetResourceVersion() == before.GetResourceVersion() ||
			latest.GetGeneration() != before.GetGeneration() || token(latest) != token(before) || objectDigest(latest) != objectDigest(before) {
			break
		}
		o = latest
	}
	if err != nil {
		if definitive(err) {
			panic(abandonErr{err})
		}
		return k.reconcile(ctx, t)
	}
	if c.Created {
		c.CreatedDigest = objectDigest(o)
	}
	return k.written(ctx, t, o)
}
func (k *Kubernetes) reconcile(ctx context.Context, t *Task) M {
	c := t.Op.Change
	o, err := k.get(ctx, t.Target, c.Resource)
	ensureUnk(err == nil && c.Marker != "" && c.Marker == t.Op.ID && o.GetDeletionTimestamp() == nil && token(o) == c.Marker && (c.UID == "" || string(o.GetUID()) == c.UID), "cannot verify the original write by operation marker and UID")
	return k.written(ctx, t, o)
}
func (k *Kubernetes) written(ctx context.Context, t *Task, o *obj) M {
	c := t.Op.Change
	c.UID = string(o.GetUID())
	ensureUnk(token(o) == c.Marker && compare(o, c.Container, c.After) == nil, "the observed fields or operation marker differ after write")
	var proof *v.ConfigProof
	if t.Release != nil && c.Resource.Kind == "ConfigMap" && c.Created && c.CreatedDigest != "" && t.Release.Candidate.ConfigMap == c.Resource.Name && o.Object["immutable"] == true && token(o) != "" {
		proof = &v.ConfigProof{RunID: t.Release.Candidate.RunID, Marker: c.Marker, Digest: configProofDigest(o), Created: o.GetCreationTimestamp().Time}
	}
	_, err := binding(ctx, k.DB, t.Target, c, true, proof)
	ensureUnk(err == nil, "write observed, resource binding not confirmed")
	res := M{"uid": c.UID, "resourceVersion": o.GetResourceVersion(), "generation": o.GetGeneration(), "resource": c.Resource.String()}
	if c.Resource.Kind == "HTTPRoute" && t.Action.Traffic != nil {
		res["requestedPercent"], res["gateway"], res["headerOverride"] = *t.Action.Traffic.Percent, t.Action.Traffic.Gateway, t.Action.Traffic.Header != nil
	}
	if c.Resource.Kind == "Deployment" {
		res["replicas"], res["available"] = integer(o, "spec", "replicas"), integer(o, "status", "availableReplicas")
	}
	return res
}
func objectDigest(o *obj) string {
	a := o.GetAnnotations()
	delete(a, opAnnotation)
	if o.GetKind() == "Deployment" {
		delete(a, "deployment.kubernetes.io/revision")
	}
	return v.Digest(M{"spec": o.Object["spec"], "labels": o.GetLabels(), "annotations": a, "ownerReferences": o.GetOwnerReferences(), "finalizers": o.GetFinalizers()})
}
func (k *Kubernetes) execRemove(ctx context.Context, t *Task, recovering bool) M {
	c := t.Op.Change
	ensure(t.Undo != nil && t.Undo.Created && t.Undo.UID != "" && c.CreatedDigest != "" && t.Undo.UID == c.UID, drift(c.Resource, "no complete creation proof"))
	ctx, cancel := context.WithTimeout(ctx, 90*time.Second)
	defer cancel()
	if !recovering {
		o := must(k.get(ctx, t.Target, c.Resource))
		ensure(string(o.GetUID()) == c.UID && objectDigest(o) == c.CreatedDigest, drift(c.Resource, "UID or definition changed before removal"))
		check(k.checkRouting(ctx, t, c))
		uid, rv, mode := o.GetUID(), o.GetResourceVersion(), metav1.DeletePropagationForeground
		if derr := k.client(t.Target, c.Resource.Kind).Delete(ctx, c.Resource.Name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &uid, ResourceVersion: &rv}, PropagationPolicy: &mode}); derr != nil && definitive(derr) && !apierrors.IsNotFound(derr) {
			check(derr)
		}
	}
	if perr := poll(ctx, 300*time.Millisecond, func() (bool, error) {
		o, gerr := k.get(ctx, t.Target, c.Resource)
		if apierrors.IsNotFound(gerr) {
			return true, nil
		}
		ensureUnk(gerr == nil && string(o.GetUID()) == c.UID && o.GetDeletionTimestamp() != nil, "unable to confirm termination of the created resource")
		ensureUnk(!t.ProbeOnly, "object deletion is still pending")
		return false, nil
	}); perr != nil {
		ensureUnk(!isCtxErr(perr), "object deletion is still pending")
		check(perr)
	}
	rec, spec, state, berr := decodeBinding(ctx, k.DB, t.Target, c.Resource)
	ensureUnk(berr == nil && spec.Target == t.Target && spec.Resource == c.Resource, "resource absent, binding cannot be verified")
	if state.UID == c.UID {
		_, uerr := k.DB.Update(ctx, store.Bindings, rec, v.BindingState{RetiredUID: c.UID})
		ensureUnk(uerr == nil, "resource absent, binding update unconfirmed")
	} else {
		ensureUnk(state.RetiredUID == c.UID, "resource absent, binding UID changed")
	}
	return M{"removed": true, "uid": c.UID, "resource": c.Resource.String()}
}
func pollFacts(ctx context.Context, interval time.Duration, facts *M, fn func() (bool, error)) {
	if err := poll(ctx, interval, fn); err != nil {
		if isCtxErr(err) {
			panic(partialErr{err, *facts})
		}
		check(err)
	}
}
func (k *Kubernetes) execReadEndpoints(ctx context.Context, t *Task) M {
	r := t.Action.Resource()
	svc := must(k.get(ctx, t.Target, r))
	facts := must(k.endpoints(ctx, t.Target, svc))
	if t.Action.MinReady <= 0 {
		return facts
	}
	first := true
	pollFacts(ctx, 250*time.Millisecond, &facts, func() (bool, error) {
		cur := svc
		if !first {
			cur = must(k.get(ctx, t.Target, r))
			ensure(cur.GetUID() == svc.GetUID() && jsonEqual(field(cur, "spec", "selector"), field(svc, "spec", "selector")), drift(r, "Service changed during endpoint verification"))
			facts = must(k.endpoints(ctx, t.Target, cur))
		}
		first = false
		if rerr := k.readyService(ctx, t.Target, cur, t.Action.MinReady); rerr != nil {
			return false, pick[error](isFault(rerr, "BACKENDS_CONVERGING", "INSUFFICIENT_BACKENDS"), nil, rerr)
		}
		return true, nil
	})
	return facts
}
func verifyExpected(o *obj, r v.Resource, expected *v.Run) error {
	if expected != nil {
		for key, s := range managedFields(expected) {
			if key.resource == r {
				if err := verifyFields(o, key, s); err != nil {
					return err
				}
			}
		}
	}
	return nil
}
func (k *Kubernetes) execReadDeployment(ctx context.Context, t *Task) (result M) {
	r := t.Action.Resource()
	pollFacts(ctx, 500*time.Millisecond, &result, func() (bool, error) {
		o := must(k.get(ctx, t.Target, r))
		ensure(t.Op.ObservedUID == "" || string(o.GetUID()) == t.Op.ObservedUID, drift(r, "UID changed during readiness observation"))
		check(verifyExpected(o, r, t.Expected))
		result = deploymentFacts(o)
		if t.Expected != nil && t.Expected.Restore != nil {
			delete(result, "containers")
		} else if t.Action.Type == "ready" && v.Size(result) > v.MaxResult {
			delete(result, "containers")
			result["containersOmitted"] = true
		}
		return t.Action.Type != "ready" || result["ready"] == true, nil
	})
	return result
}
func (k *Kubernetes) verifyReadiness(ctx context.Context, expected *v.Run) (err error) {
	defer catch(&err)
	for _, gate := range expected.Steps {
		name, uid := at[string](gate.Result, "name"), at[string](gate.Result, "uid")
		r := v.Resource{Kind: "Deployment", Name: name}
		ensure(name != "" && uid != "" && gate.Result["generation"] != nil, drift(r, "missing readiness evidence for "+gate.StepID))
		o, gerr := k.get(ctx, expected.Target, r)
		ensure(!apierrors.IsNotFound(gerr), drift(r, "workload missing after readiness check"))
		check(gerr)
		ensure(string(o.GetUID()) == uid && jsonEqual(o.GetGeneration(), gate.Result["generation"]) && deploymentFacts(o)["ready"] == true, drift(r, "workload changed or lost readiness after "+gate.StepID))
	}
	return nil
}
func (k *Kubernetes) routeReadyNow(ctx context.Context, t *Task) (ok bool, err error) {
	defer catch(&err)
	c := t.DrainRoute
	if c == nil {
		return true, nil
	}
	o := must(k.get(ctx, t.Target, c.Resource))
	ensure(string(o.GetUID()) == c.UID && o.GetDeletionTimestamp() == nil, drift(c.Resource, "serving route was replaced"))
	check(compare(o, c.Container, c.After))
	var rerr error
	switch c.Resource.Kind {
	case "HTTPRoute":
		if !routeAccepted(o) {
			return false, nil
		}
		rerr = k.checkRouting(ctx, t, c)
	case "Service":
		rerr = k.readyService(ctx, t.Target, o, requiredReady(t, o.GetName()))
	default:
		return false, drift(c.Resource, "unexpected routing resource")
	}
	return rerr == nil, pick[error](isFault(rerr, "BACKENDS_CONVERGING", "INSUFFICIENT_BACKENDS", "GATEWAY_NOT_READY"), nil, rerr)
}
func (k *Kubernetes) drain(ctx context.Context, t *Task) {
	runExec(ctx, t, func() (facts M) {
		var since time.Time
		wait := time.Duration(t.Action.Seconds) * time.Second
		check(poll(ctx, 250*time.Millisecond, func() (bool, error) {
			ready := must(k.routeReadyNow(ctx, t))
			now := time.Now().UTC()
			if !ready {
				since = time.Time{}
			} else if since.IsZero() {
				since = now
			} else if now.Sub(since) >= wait {
				facts = M{"track": t.Action.Track, "seconds": t.Action.Seconds, "method": "gracePeriod", "verifiedRoute": t.DrainRoute != nil, "windowStart": since.Format(time.RFC3339Nano), "windowEnd": now.Format(time.RFC3339Nano)}
				return true, nil
			}
			return false, nil
		}))
		return facts
	})
}
func (k *Kubernetes) jobObject(t *Task) *obj {
	j, labels, duration := t.Grant.Job, M{appLabel: t.Target.App, "agentcd.io/script": t.Op.ID}, int64(300)
	if t.Op.Deadline != nil {
		if duration = int64(math.Ceil(time.Until(*t.Op.Deadline).Seconds())); duration <= 0 {
			return nil
		}
	}
	spec := M{
		"backoffLimit": int64(0), "completions": int64(1), "parallelism": int64(1), "activeDeadlineSeconds": duration,
		"template": M{"metadata": M{"labels": labels}, "spec": M{
			"serviceAccountName": j.ServiceAccount, "automountServiceAccountToken": j.Direct, "restartPolicy": "Never", "terminationGracePeriodSeconds": int64(10), "enableServiceLinks": false,
			"securityContext": M{"runAsNonRoot": true, "runAsUser": int64(65532), "runAsGroup": int64(65532), "seccompProfile": M{"type": "RuntimeDefault"}},
			"containers": []any{M{
				"name": "script", "image": j.Image, "imagePullPolicy": "IfNotPresent", "command": []any{j.Interpreter, "-c", j.Script},
				"env":             []any{M{"name": "AGENTCD_OPERATION_ID", "value": t.Op.ID}, M{"name": "AGENTCD_APP", "value": t.Target.App}, M{"name": "AGENTCD_NAMESPACE", "value": t.Target.Namespace}, M{"name": "HOME", "value": "/tmp"}},
				"securityContext": M{"allowPrivilegeEscalation": false, "readOnlyRootFilesystem": true, "capabilities": M{"drop": []any{"ALL"}}},
				"resources":       M{"limits": M{"cpu": "500m", "memory": "256Mi", "ephemeral-storage": "64Mi"}, "requests": M{"cpu": "10m", "memory": "16Mi"}},
				"volumeMounts":    []any{M{"name": "tmp", "mountPath": "/tmp"}},
			}},
			"volumes": []any{M{"name": "tmp", "emptyDir": M{"sizeLimit": "32Mi"}}},
		}},
	}
	if k.JobTTL > 0 {
		spec["ttlSecondsAfterFinished"] = int64(k.JobTTL)
	}
	o := &obj{Object: M{"apiVersion": "batch/v1", "kind": "Job", "metadata": M{"name": t.Op.Job.Name, "namespace": t.Target.Namespace, "labels": labels}, "spec": spec}}
	setMarker(o, t.Op.ID)
	return o
}
func jobTerminal(o *obj) string {
	for _, c := range sliceAt(o, "status", "conditions") {
		if cond := as[M](c); cond["status"] == "True" && (cond["type"] == "Complete" || cond["type"] == "Failed") {
			return pick(cond["type"] == "Complete", v.Succeeded, pick(cond["reason"] == "DeadlineExceeded", "Timeout", v.Failed))
		}
	}
	return ""
}
func (k *Kubernetes) jobPods(ctx context.Context, t v.Target, name, uid string) ([]obj, error) {
	l, err := k.client(t, "Pod").List(ctx, metav1.ListOptions{LabelSelector: "batch.kubernetes.io/job-name=" + name})
	if err != nil {
		return nil, err
	}
	return slices.DeleteFunc(l.Items, func(p obj) bool { return owner(&p, "Job") != uid }), nil
}
func podStatus(j *v.JobStatus, pods []obj) {
	if len(pods) == 0 {
		return
	}
	chosen := &pods[0]
	for i := 1; i < len(pods); i++ {
		if next, a, b := &pods[i], pods[i].GetCreationTimestamp(), chosen.GetCreationTimestamp(); a.After(b.Time) || a.Equal(&b) && next.GetName() > chosen.GetName() {
			chosen = next
		}
	}
	if j.PodUID != string(chosen.GetUID()) {
		j.ExitCode = nil
	}
	j.Pod, j.PodUID = chosen.GetName(), string(chosen.GetUID())
	for _, c := range sliceAt(chosen, "status", "containerStatuses") {
		if ctr := as[M](c); ctr["name"] == "script" {
			if code, ok, _ := unstructured.NestedInt64(ctr, "state", "terminated", "exitCode"); ok {
				n := int(code)
				j.ExitCode = &n
			}
		}
	}
}
func stoppedJob(o *obj, pods []obj) bool {
	return jobTerminal(o) != "" && integer(o, "status", "active") == 0 && integer(o, "status", "terminating") == 0 &&
		!slices.ContainsFunc(pods, func(p obj) bool { ph := textAt(&p, "status", "phase"); return ph != "Failed" && ph != "Succeeded" })
}
func finishJob(op *v.Operation) {
	j := op.Job
	if j.RequireEvidence {
		Unknown(op, "Job stopped, external effects require an authorized completion receipt")
		op.Code, op.Result = "EVIDENCE_REQUIRED", M{"jobState": j.Terminal}
		return
	}
	switch {
	case j.Terminal == v.Succeeded:
		Succeed(op, M{"job": j.Name, "podsObserved": j.PodsObserved})
	case j.CancelRequested && j.Terminal == "Timeout":
		op.State, op.Code, op.Message = v.Cancelled, "CANCELLED", "Job terminated after cancellation"
	case j.Terminal == "Timeout":
		op.State, op.Code, op.Message = v.Failed, "TIMEOUT", "Job exceeded its deadline"
	case j.Terminal == v.Failed:
		op.State, op.Code, op.Message = v.Failed, "JOB_FAILED", "Kubernetes Job reported failure"
	default:
		Unknown(op, "incomplete Job terminal evidence")
	}
}
func (k *Kubernetes) job(ctx context.Context, t *Task, recovering bool) {
	j, jobs := t.Op.Job, k.client(t.Target, "Job")
	if j == nil {
		Unknown(&t.Op, "missing persisted Job identity")
		return
	}
	if recovering && j.Stopped && j.UID != "" && j.Terminal != "" {
		finishJob(&t.Op)
		return
	}
	if !recovering {
		payload := k.jobObject(t)
		if payload == nil {
			t.Op.Sent, t.Op.Job = false, nil
			Fail(&t.Op, context.DeadlineExceeded)
			return
		}
		cctx, cancel := ctx, func() {}
		if t.Op.Deadline != nil {
			cctx, cancel = context.WithDeadline(ctx, *t.Op.Deadline)
		}
		o, err := jobs.Create(cctx, payload, metav1.CreateOptions{FieldManager: "agentcd"})
		cancel()
		if err == nil {
			j.UID = string(o.GetUID())
		} else if definitive(err) && !apierrors.IsAlreadyExists(err) {
			Fail(&t.Op, err)
			return
		}
	}
	for failures := 0; ctx.Err() == nil; {
		o, err := jobs.Get(ctx, j.Name, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			Unknown(&t.Op, "Job not found, terminal evidence unavailable")
			return
		}
		var pods []obj
		msg := "Job observation interrupted"
		if err == nil {
			if !matchesJob(o, t) {
				Unknown(&t.Op, "Job name was reused or operation marker differs")
				return
			}
			j.UID, msg = string(o.GetUID()), "cannot verify Job Pod termination"
			pods, err = k.jobPods(ctx, t.Target, j.Name, j.UID)
		}
		if err != nil {
			if failures++; t.ProbeOnly || failures >= 6 {
				Unknown(&t.Op, msg)
				return
			}
			if !until(ctx, time.Second) {
				return
			}
			continue
		}
		failures = 0
		podStatus(j, pods)
		observed := time.Now().UTC()
		now := observed.Truncate(time.Second)
		if j.LastObserved == nil || now.Sub(*j.LastObserved) >= 5*time.Second {
			j.LastObserved = &now
		}
		if j.Stopped = stoppedJob(o, pods); j.Stopped {
			j.LastObserved, j.Terminal, j.PodsObserved = &now, jobTerminal(o), len(pods)
		}
		var cancel bool
		if !t.ProbeOnly {
			if cancel, err = t.Checkpoint(t.Op); err != nil {
				return
			}
		} else if !j.Stopped {
			return
		}
		if j.Stopped {
			finishJob(&t.Op)
			return
		}
		if cancel || j.CancelRequested || t.Op.Deadline != nil && !observed.Before(*t.Op.Deadline) {
			if cancel && !j.CancelRequested {
				j.CancelRequested = true
				if _, err = t.Checkpoint(t.Op); err != nil {
					return
				}
			}
			if integer(o, "spec", "activeDeadlineSeconds") != 1 {
				_ = unstructured.SetNestedField(o.Object, int64(1), "spec", "activeDeadlineSeconds")
				_, uerr := jobs.Update(ctx, o, metav1.UpdateOptions{})
				j.CancelError = pick(uerr == nil, "", pick(apierrors.IsForbidden(uerr) || apierrors.IsUnauthorized(uerr), "deadline update denied, waiting for terminal evidence", "deadline update not confirmed, will retry"))
			}
		}
		if !until(ctx, 700*time.Millisecond) {
			return
		}
	}
}
func matchesJob(o *obj, t *Task) bool {
	j := t.Op.Job
	return j != nil && j.Template == t.Action.Template && o.GetUID() != "" && token(o) == t.Op.ID && (j.UID == "" || string(o.GetUID()) == j.UID) &&
		o.GetLabels()["agentcd.io/script"] == t.Op.ID && o.GetLabels()[appLabel] == t.Target.App &&
		field(o, "spec", "template", "spec", "automountServiceAccountToken") == j.Direct && textAt(o, "spec", "template", "spec", "serviceAccountName") == j.Identity &&
		slices.ContainsFunc(sliceAt(o, "spec", "template", "spec", "containers"), func(value any) bool {
			c := as[M](value)
			cmd, args := at[[]any](c, "command"), at[[]any](c, "args")
			return c["name"] == "script" && len(args) == 0 && c["image"] == j.Image && len(cmd) == 3 && cmd[0] == j.Interpreter && cmd[1] == "-c" && v.Hash(as[string](cmd[2])) == j.ScriptDigest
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
	case map[string]any:
		for k, part := range x {
			if k == "configMap" || k == "configMapKeyRef" || k == "configMapRef" {
				if name := at[string](as[M](part), "name"); name != "" {
					names[name] = true
				}
			}
			collectConfigRefs(part, names)
		}
	}
}
func (k *Kubernetes) ConfigUsers(ctx context.Context, t v.Target) (names map[string]bool, err error) {
	defer catch(&err)
	names = map[string]bool{}
	for _, gvr := range []schema.GroupVersionResource{
		resources["Pod"], resources["Deployment"], resources["ReplicaSet"], resources["Job"],
		{Version: "v1", Resource: "replicationcontrollers"}, {Version: "v1", Resource: "podtemplates"},
		{Group: "apps", Version: "v1", Resource: "daemonsets"}, {Group: "apps", Version: "v1", Resource: "statefulsets"}, {Group: "batch", Version: "v1", Resource: "cronjobs"},
	} {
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
func (k *Kubernetes) RetireBinding(ctx context.Context, b v.Binding, state v.BindingState) (bool, error) {
	res := b.Resource
	if _, ok := resources[res.Kind]; !ok {
		return false, nil
	}
	o, err := k.get(ctx, b.Target, res)
	if apierrors.IsNotFound(err) {
		return state.RetiredUID != "" || state.Config != nil && !state.Config.CleanupAfter.IsZero(), nil
	}
	if err != nil {
		return false, err
	}
	proof := state.Config
	if res.Kind != "ConfigMap" || state.UID == "" || state.UID != string(o.GetUID()) || o.GetResourceVersion() == "" ||
		proof == nil || proof.CleanupAfter.IsZero() || proof.RunID == "" || proof.Marker == "" || token(o) != proof.Marker ||
		o.Object["immutable"] != true || o.GetLabels()[appLabel] != b.Target.App || o.GetDeletionTimestamp() != nil ||
		len(o.GetFinalizers()) != 0 || len(o.GetOwnerReferences()) != 0 || configProofDigest(o) != proof.Digest || k.owned(ctx, b.Target, res, o) != nil {
		return false, nil
	}
	uid, rv := o.GetUID(), o.GetResourceVersion()
	if err = k.client(b.Target, res.Kind).Delete(ctx, res.Name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &uid, ResourceVersion: &rv}}); err != nil && !apierrors.IsNotFound(err) {
		return false, err
	}
	_, err = k.get(ctx, b.Target, res)
	return apierrors.IsNotFound(err), pick[error](apierrors.IsNotFound(err), nil, err)
}
