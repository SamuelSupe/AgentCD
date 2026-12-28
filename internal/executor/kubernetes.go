package executor

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strconv"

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

const (
	opAnnotation      = "agentcd.io/operation"
	appLabel          = "agentcd.io/app"
	trackLabel        = "agentcd.io/track"
	instanceLabel     = "agentcd.io/workload"
	restartAnnotation = "agentcd.io/restarted-by"
)

type Kubernetes struct {
	Client dynamic.Interface
	DB     store.Store
	JobTTL int
}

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

func (k *Kubernetes) client(t v.Target, kind string) dynamic.ResourceInterface {
	return k.Client.Resource(resources[kind]).Namespace(t.Namespace)
}

type obj = unstructured.Unstructured
type M = map[string]any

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
func token(obj *obj) string { return obj.GetAnnotations()[opAnnotation] }
func setMarker(o *obj, id string) {
	a := o.GetAnnotations()
	if a == nil {
		a = map[string]string{}
	}
	a[opAnnotation] = id
	o.SetAnnotations(a)
}

func canonical(value any) any {
	b, _ := json.Marshal(value)
	var x any
	_ = kjson.UnmarshalCaseSensitivePreserveInts(b, &x)
	return x
}

func binding(ctx context.Context, db store.Store, t v.Target, c *v.Change, confirmed bool, proof *v.ConfigProof) (store.Record, error) {
	r, uid := c.Resource, c.UID
	name := r.BindingName(t.Namespace)
	rec, err := store.Ensure(ctx, db, store.Bindings, name, v.Binding{Target: t, Resource: r})
	if err != nil {
		return rec, err
	}
	var state v.BindingState
	if err = rec.Decode(nil, &state); err != nil {
		return rec, err
	}
	if (state.UID != "" && state.UID != uid) || (state.RetiredUID != "" && uid != "" && !c.Created) {
		return rec, v.Err(409, "UID_CHANGED", "%s was removed or replaced", r)
	}
	// Reading an existing UID during prepare only reserves the name. Publish
	// ownership after the actual write, including a proven lost response.
	if confirmed && uid != "" && state.UID == "" {
		rec, err = db.Update(ctx, store.Bindings, rec, v.BindingState{UID: uid, Config: proof})
	}
	return rec, err
}

func (k *Kubernetes) Prepare(ctx context.Context, t *Task) error {
	a := t.Action
	if a.Type == "ready" || a.Type == "routeReady" {
		o, err := k.get(ctx, t.Target, a.Resource())
		if err != nil {
			return err
		}
		t.Op.ObservedUID = string(o.GetUID())
		return nil
	}
	if a.ReadOnly() {
		return nil
	}
	if a.Type == "job" {
		j := t.Grant.Job
		if j == nil || j.Name != a.Template {
			return v.Err(403, "FORBIDDEN", "missing Job template grant")
		}
		t.Op.Job = &v.JobStatus{Effect: policy.JobEffect(*j), Name: "ac-" + t.Op.ID, Image: j.Image, ScriptDigest: v.Hash(j.Script), Identity: j.ServiceAccount, Template: j.Name, Interpreter: j.Interpreter, Direct: j.Direct, RequireEvidence: t.Grant.RequireEvidence}
		return nil
	}
	r := a.Resource()
	if t.Undo != nil {
		r = t.Undo.Resource
	}
	if r.Kind == "" {
		return v.Err(422, "INVALID_ACTION", "unknown resource")
	}
	o, err := k.get(ctx, t.Target, r)
	missing := apierrors.IsNotFound(err)
	if err != nil && !missing {
		return err
	}
	if missing {
		o, err = k.newObject(ctx, t)
		if err != nil {
			return err
		}
	}
	change, err := propose(t, r, o, missing)
	if err != nil {
		return err
	}
	if err = k.checkRouting(ctx, t, change); err != nil {
		return err
	}
	return k.reserve(ctx, t, change)
}

// propose projects the same managed fields for a live operation and a read-only preview.
// It never creates a claim, changes the supplied object or sends a Kubernetes write.
func propose(t *Task, r v.Resource, o *obj, missing bool) (*v.Change, error) {
	a := t.Action
	var err error
	change := &v.Change{Resource: r, Marker: t.Op.ID, Container: a.Container, Created: missing}
	if a.DrainSeconds > 0 {
		change.Drain = &v.Drain{Seconds: a.DrainSeconds}
	}
	if missing {
		if t.Undo != nil {
			return nil, drift(r, "object no longer exists")
		}
		if !slices.Contains([]string{"deploy", "config", "service", "ingress", "traffic"}, a.Type) {
			return nil, apierrors.NewNotFound(resources[r.Kind].GroupResource(), r.Name)
		}
	} else {
		if o.GetDeletionTimestamp() != nil {
			return nil, drift(r, "deletion in progress")
		}
		change.UID = string(o.GetUID())
		change.ResourceVersion = o.GetResourceVersion()
		if owner := o.GetLabels()[appLabel]; owner != "" && owner != t.Target.App {
			return nil, v.Err(409, "OWNERSHIP_CONFLICT", "%s is labelled for a different app", r)
		}
	}
	if t.Undo != nil {
		old := t.Undo
		change.Container = old.Container
		if old.UID != change.UID {
			return nil, drift(r, "UID changed")
		}
		if err := compare(o, old.Container, old.After); err != nil {
			return nil, err
		}
		change.Before = old.After
		change.After = old.Before
		if old.Created {
			change.After = nil
			if r.Kind != "ConfigMap" {
				if old.CreatedDigest == "" || objectDigest(o) != old.CreatedDigest {
					return nil, drift(r, "created object changed, refusing removal")
				}
				change.CreatedDigest = old.CreatedDigest
				change.Remove = true
			}
		}
	} else {
		if a.Type == "image" || a.Type == "deploy" || a.Type == "configure" {
			container, err := containerMap(o, a.Container)
			if err != nil {
				return nil, err
			}
			change.Container, _ = container["name"].(string)
		}
		change.After, err = desired(o, t.Target, a, t.Op.ID, missing)
		if err != nil {
			return nil, err
		}
		if !missing {
			change.Before, err = values(o, a.Container, change.After)
			if err != nil {
				return nil, err
			}
		}
	}
	if v.Size(change) > v.MaxSnapshot {
		return nil, v.Err(422, "SNAPSHOT_TOO_LARGE", "managed fields of %s exceed %d bytes", r, v.MaxSnapshot)
	}
	return change, nil
}
func (k *Kubernetes) reserve(ctx context.Context, t *Task, change *v.Change) error {
	claim, err := binding(ctx, k.DB, t.Target, change, false, nil)
	if err != nil {
		return err
	}
	var state v.BindingState
	if err = claim.Decode(nil, &state); err != nil {
		return err
	}
	// Preserve previously established ownership, even after rollback
	// retired the old UID. Delete only the exact unused claim version.
	if state.UID == "" && state.RetiredUID == "" {
		t.discard = func(ctx context.Context) error { return k.DB.Delete(ctx, store.Bindings, claim) }
	}
	t.Op.Change = change
	return nil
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
		k.readDeployment(ctx, t)
	case "endpoints":
		k.readEndpoints(ctx, t)
	default:
		k.write(ctx, t, recovering)
	}
}

func valueInt(v any) int { n, _ := strconv.Atoi(fmt.Sprint(v)); return n }
