// Package store provides namespaced, create-only specs and conditional status updates.
package store

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/contract"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/util/flowcontrol"
	kjson "sigs.k8s.io/json"
)

const Targets, Bindings, Runs, Revisions, Requests, Policies, NotificationPolicies, Applications, Bundles, Notices, NotificationDeliveries, Archives = "releasetargets", "resourcebindings", "workflowruns", "workflowrevisions", "changerequests", "releasepolicies", "notificationpolicies", "deliveryapplications", "manifestbundles", "incidentnotifications", "notificationdeliveries", "deliveryarchives"

var (
	Kinds              = map[string]string{Targets: "ReleaseTarget", Bindings: "ResourceBinding", Runs: "WorkflowRun", Revisions: "WorkflowRevision", Requests: "ChangeRequest", Policies: "ReleasePolicy", NotificationPolicies: "NotificationPolicy", Applications: "DeliveryApplication", Bundles: "ManifestBundle", Notices: "IncidentNotification", NotificationDeliveries: "NotificationDelivery", Archives: "DeliveryArchive"}
	NotFound, Conflict = errors.New("record not found"), errors.New("resource version conflict")
)

type (
	Record struct {
		Name, Version, UID string
		Spec, Status       json.RawMessage
		DeletionBlocked    bool
	}
	Store interface {
		Get(context.Context, string, string) (Record, error)
		List(context.Context, string) ([]Record, error)
		Create(context.Context, string, string, any) (Record, error)
		Update(context.Context, string, Record, any) (Record, error)
		Delete(context.Context, string, Record) error
	}
	TargetIndex struct {
		Versions map[string]Record
		Complete bool
	}
	pollKey     struct{}
	fairLimiter struct {
		flowcontrol.RateLimiter
		polls flowcontrol.RateLimiter
	}
	Kube struct {
		Client    dynamic.Interface
		api       rest.Interface
		namespace string
	}
	rawRef   []byte
	metadata struct {
		Name              string                  `json:"name"`
		Namespace         string                  `json:"namespace"`
		Version           string                  `json:"resourceVersion,omitempty"`
		UID               string                  `json:"uid,omitempty"`
		Continue          string                  `json:"continue,omitempty"`
		DeletionTimestamp string                  `json:"deletionTimestamp,omitempty"`
		Finalizers        []string                `json:"finalizers,omitempty"`
		OwnerReferences   []metav1.OwnerReference `json:"ownerReferences,omitempty"`
	}
	object struct {
		Metadata metadata `json:"metadata"`
		Spec     rawRef   `json:"spec"`
		Status   rawRef   `json:"status"`
		Items    []object `json:"items"`
	}
)

func (r *rawRef) UnmarshalJSON(b []byte) error {
	*r = b[:len(b):len(b)]
	return nil
}
func (r Record) Decode(spec, status any) error {
	if spec != nil {
		if err := json.Unmarshal(r.Spec, spec); err != nil {
			return fmt.Errorf("%s spec: %w", r.Name, err)
		}
	}
	if status != nil && len(r.Status) > 0 {
		if err := json.Unmarshal(r.Status, status); err != nil {
			return fmt.Errorf("%s status: %w", r.Name, err)
		}
	}
	return nil
}
func IndexTargets(ctx context.Context, db Store, names []string) (idx TargetIndex) {
	if b, ok := db.(interface {
		TargetVersions(context.Context, []string) (TargetIndex, error)
	}); ok && len(names) >= 16 {
		idx, _ = b.TargetVersions(ctx, names)
	}
	return idx
}
func Walk(ctx context.Context, s Store, kind string, visit func(Record) error) error {
	if p, ok := s.(interface {
		Walk(context.Context, string, func(Record) error) error
	}); ok {
		return p.Walk(ctx, kind, visit)
	}
	rows, err := s.List(ctx, kind)
	for i := 0; err == nil && i < len(rows); i++ {
		err = visit(rows[i])
	}
	return err
}
func Ensure(ctx context.Context, s Store, kind, name string, spec any) (r Record, err error) {
	if r, err = s.Create(ctx, kind, name, spec); !errors.Is(err, Conflict) {
		return r, err
	}
	defer contract.Catch(&err)
	raw, r := contract.Must(json.Marshal(spec)), contract.Must(s.Get(ctx, kind, name))
	var a, b any
	contract.Check(kjson.UnmarshalCaseSensitivePreserveInts(r.Spec, &a))
	contract.Check(kjson.UnmarshalCaseSensitivePreserveInts(raw, &b))
	contract.Ensure(v.JSONEqual(a, b), v.Err(409, "OWNERSHIP_CONFLICT", "%s %s already has a different owner or definition", strings.TrimSuffix(kind, "s"), name))
	return r, nil
}
func Polling(ctx context.Context) context.Context { return context.WithValue(ctx, pollKey{}, true) }
func (l fairLimiter) Wait(ctx context.Context) error {
	if ctx.Value(pollKey{}) == true {
		if l.TryAccept() {
			return nil
		} else if err := l.polls.Wait(ctx); err != nil {
			return err
		}
	}
	return l.RateLimiter.Wait(ctx)
}
func NewKube(cfg *rest.Config, namespace string) (Kube, error) {
	c := dynamic.ConfigFor(cfg)
	if c.RateLimiter == nil && c.QPS > 0 && c.Burst > 0 {
		c.RateLimiter = fairLimiter{flowcontrol.NewTokenBucketRateLimiter(c.QPS, c.Burst), flowcontrol.NewTokenBucketRateLimiter(c.QPS/3, max(1, c.Burst/10))}
	}
	c.GroupVersion, c.ContentType, c.AcceptContentTypes = nil, "application/json", "application/json"
	client, err := rest.UnversionedRESTClientFor(c)
	return Kube{dynamic.New(client), client, namespace}, err
}
func (s Kube) req(verb, kind, name string) *rest.Request {
	r := s.api.Verb(verb).AbsPath("apis", v.Group, v.Version).Namespace(s.namespace).Resource(kind)
	contract.DoIf(name != "", func() { r.Name(name) })
	return r
}
func translate(err error) error {
	return contract.Pick(apierrors.IsAlreadyExists(err) || apierrors.IsConflict(err), Conflict, contract.Pick(apierrors.IsNotFound(err), NotFound, err))
}
func (o object) record() Record {
	m := o.Metadata
	contract.Ensure(m.Name != "" && m.UID != "" && m.Version != "" && len(o.Spec) > 0, errors.New("incomplete Kubernetes record"))
	return Record{Name: m.Name, Version: m.Version, UID: m.UID, Spec: json.RawMessage(o.Spec), Status: json.RawMessage(o.Status),
		DeletionBlocked: m.DeletionTimestamp != "" || len(m.Finalizers) > 0 || len(m.OwnerReferences) > 0}
}
func readJSON(ctx context.Context, req *rest.Request, hint int, into any) {
	rc, err := req.Stream(ctx)
	contract.Ensure(err == nil, translate(err))
	defer rc.Close()
	buf := bytes.NewBuffer(make([]byte, 0, hint))
	contract.Must(buf.ReadFrom(rc))
	contract.Check(json.Unmarshal(buf.Bytes(), into))
}
func (s Kube) one(ctx context.Context, req *rest.Request, name string) (r Record, err error) {
	defer contract.Catch(&err)
	var o object
	readJSON(ctx, req, 40<<10, &o)
	contract.Ensuref(o.Metadata.Name == name, "expected record %q, received %q", name, o.Metadata.Name)
	return o.record(), nil
}
func (s Kube) Get(c context.Context, k, n string) (Record, error) {
	return s.one(c, s.req("GET", k, n), n)
}
func (s Kube) List(ctx context.Context, kind string) (out []Record, err error) {
	return out, s.Walk(ctx, kind, func(r Record) error {
		out = append(out, r)
		return nil
	})
}
func (s Kube) paginate(ctx context.Context, kind, limit, accept string, maxPages, hint int, onPage func([]object, string) bool) (err error) {
	defer contract.Catch(&err)
	for token, left := "", maxPages; left != 0; left-- {
		req := s.req("GET", kind, "").Param("limit", limit).SetHeader("Accept", accept)
		contract.DoIf(token != "", func() { req.Param("continue", token) })
		var page object
		readJSON(ctx, req, hint, &page)
		next := page.Metadata.Continue
		contract.Ensure(page.Items != nil && (next == "" || next != token), errors.New("incomplete or stalled Kubernetes list"))
		if onPage(page.Items, next) || next == "" {
			return nil
		}
		token = next
	}
	return nil
}
func (s Kube) TargetVersions(ctx context.Context, names []string) (out TargetIndex, err error) {
	want, valid := make(map[string]bool, len(names)), true
	contract.Each(names, func(n string) { want[n] = true })
	out.Versions = make(map[string]Record, len(want))
	err = s.paginate(ctx, Targets, "256", "application/json;as=PartialObjectMetadataList;g=meta.k8s.io;v=v1", max(2, (len(names)+7)/8), 32<<10, func(items []object, next string) bool {
		for _, it := range items {
			if m := it.Metadata; m.Name == "" || m.UID == "" || m.Version == "" {
				valid = false
			} else if want[m.Name] {
				out.Versions[m.Name] = Record{Name: m.Name, UID: m.UID, Version: m.Version}
			}
		}
		out.Complete = next == "" && valid
		return len(out.Versions) == len(want)
	})
	return contract.Pick(err == nil, out, TargetIndex{}), err
}
func (s Kube) Walk(ctx context.Context, kind string, visit func(Record) error) error {
	return s.paginate(ctx, kind, contract.Pick(kind == Targets || kind == Runs || kind == NotificationDeliveries, "16", "100"), "application/json", -1, 300<<10, func(items []object, _ string) bool {
		contract.Each(items, func(o object) { contract.Check(visit(o.record())) })
		return false
	})
}
func (s Kube) write(ctx context.Context, verb, kind string, m metadata, key string, val any) (r Record, err error) {
	defer contract.Catch(&err)
	contract.Ensure(verb != "PUT" || m.Version != "" && m.UID != "", errors.New("missing precondition"))
	m.Namespace = s.namespace
	req := s.req(verb, kind, contract.Pick(key == "status", m.Name, ""))
	contract.DoIf(key == "status", func() { req.SubResource("status") })
	mb := contract.Must(json.Marshal(m))
	raw, ok := val.(json.RawMessage)
	contract.DoIf(!ok && val != nil, func() { raw = contract.Must(json.Marshal(val)) })
	data := append(append(make([]byte, 0, len(mb)+len(raw)+96), `{"apiVersion":"`+v.Group+"/"+v.Version+`","kind":"`+Kinds[kind]+`","metadata":`...), mb...)
	contract.DoIf(len(raw) > 0, func() { data = append(append(data, `,"`+key+`":`...), raw...) })
	return s.one(ctx, req.Body(append(data, '}')), m.Name)
}
func (s Kube) Create(c context.Context, k, n string, x any) (Record, error) {
	return s.write(c, "POST", k, metadata{Name: n}, "spec", x)
}

// PreviewApplication verifies the optional Role and CRD admission before
// persisting a request or removing any workload resources.
func (s Kube) PreviewApplication(ctx context.Context, name string, spec json.RawMessage, old Record) error {
	var req *rest.Request
	if spec != nil {
		data, err := json.Marshal(map[string]any{"apiVersion": v.Group + "/" + v.Version, "kind": Kinds[Applications],
			"metadata": metadata{Name: name, Namespace: s.namespace}, "spec": spec})
		if err != nil {
			return err
		}
		req = s.req("POST", Applications, "").Param("fieldValidation", "Strict").Body(data)
	} else {
		if old.UID == "" || old.Version == "" {
			return errors.New("missing application precondition")
		}
		// The API server decodes DELETE options from the body when one is supplied.
		req = s.req("DELETE", Applications, name).Body(&metav1.DeleteOptions{DryRun: []string{metav1.DryRunAll}, Preconditions: &metav1.Preconditions{UID: new(types.UID(old.UID)), ResourceVersion: &old.Version}})
	}
	err := req.Param("dryRun", metav1.DryRunAll).Do(ctx).Error()
	switch {
	case apierrors.IsForbidden(err):
		return v.Err(403, "FORBIDDEN", "application admission denied. Check the optional agentcd-environments RoleBinding")
	case apierrors.IsInvalid(err) || apierrors.IsBadRequest(err):
		return v.Err(422, "INVALID_APPLICATION", "the API server rejected the environment declaration")
	case apierrors.IsConflict(err) || apierrors.IsAlreadyExists(err) || apierrors.IsNotFound(err):
		return v.Err(409, "PREVIEW_STALE", "application changed during preview")
	}
	return err
}
func (s Kube) PreviewBundleRemoval(ctx context.Context, old Record) error {
	if old.UID == "" || old.Version == "" {
		return errors.New("missing bundle precondition")
	}
	opts := metav1.DeleteOptions{DryRun: []string{metav1.DryRunAll}, Preconditions: &metav1.Preconditions{UID: new(types.UID(old.UID)), ResourceVersion: &old.Version}}
	err := s.req("DELETE", Bundles, old.Name).Param("dryRun", metav1.DryRunAll).Body(&opts).Do(ctx).Error()
	switch {
	case apierrors.IsForbidden(err):
		return v.Err(403, "FORBIDDEN", "check the optional agentcd-bundle-retirement RoleBinding")
	case apierrors.IsInvalid(err) || apierrors.IsBadRequest(err):
		return v.Err(422, "INVALID_BUNDLE", "the API server rejected the bundle removal preview")
	case apierrors.IsConflict(err) || apierrors.IsAlreadyExists(err) || apierrors.IsNotFound(err):
		return v.Err(409, "PREVIEW_STALE", "manifest bundle changed during preview")
	}
	return translate(err)
}
func (s Kube) Update(c context.Context, k string, o Record, x any) (Record, error) {
	return s.write(c, "PUT", k, metadata{Name: o.Name, Version: o.Version, UID: o.UID}, "status", x)
}
func (s Kube) Delete(ctx context.Context, kind string, old Record) error {
	if old.Version == "" || old.UID == "" {
		return errors.New("missing precondition")
	}
	return translate(s.req("DELETE", kind, old.Name).Body(&metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: new(types.UID(old.UID)), ResourceVersion: &old.Version}}).Do(ctx).Error())
}
